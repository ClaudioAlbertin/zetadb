// A tour of the client library, used by docs/client-go.md, and the
// counterpart of the Rust client's. Run it against a server on the default
// port:
//
//	cargo run --release -p zeta-server -- --data /tmp/zeta-tour
//	cd clients/go && go run ./examples/tour
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
)

func main() {
	addr := "127.0.0.1:7400"
	if len(os.Args) > 1 {
		addr = os.Args[1]
	}
	if err := tour(context.Background(), addr); err != nil {
		log.Fatal(err)
	}
}

func tour(ctx context.Context, addr string) error {
	// --- Connecting -------------------------------------------------------
	// Any nodes of the cluster; the client finds each range's leader.
	db, err := zeta.Connect(ctx, addr)
	if err != nil {
		return err
	}
	defer db.Close()
	// Every call has a deadline (5 s unless set), and ends with its context.
	db = db.WithTimeout(2 * time.Second)

	// --- Schema -----------------------------------------------------------
	// Creating a keyspace that exists with the same definition succeeds, so
	// startup code can simply create what it needs.
	if err := errors.Join(
		db.CreateKeyspace(ctx, "users", zeta.IndexDef{Name: "by_email", Unique: true}),
		db.CreateKeyspace(ctx, "orders", zeta.IndexDef{Name: "by_user"}),
		db.CreateKeyspace(ctx, "stock"),
	); err != nil {
		return err
	}

	// --- Writing a record with secondary keys -------------------------------
	// The value is opaque bytes; the application keeps the index keys in step
	// with it, in the same atomic write.
	alice := zeta.Tuple{uint64(1)}
	out, err := db.Write(ctx, zeta.Put{
		Keyspace: "users",
		PK:       alice,
		Value:    []byte(`{"name":"Alice"}`),
		Keys:     zeta.Keys(zeta.IndexKey{Index: "by_email", Key: zeta.Tuple{"alice@example.com"}}),
		Cond:     zeta.NotExists(), // Only if new: a second run finds it there.
	})
	switch {
	case err == nil:
		fmt.Println("alice created, version", out.Version)
	case errors.Is(err, zeta.ErrConditionFailed):
		fmt.Println("alice was already there")
	default:
		return err
	}

	// --- Reading ------------------------------------------------------------
	user, err := db.GetBy(ctx, "users", "by_email", zeta.Tuple{"alice@example.com"})
	if err != nil {
		return err
	}
	if user != nil { // Nil: no such record.
		fmt.Printf("found %s\n", user.Value)
	}

	// --- Compare-and-set ------------------------------------------------------
	// Read, change, write back only if nobody wrote in between.
	for {
		user, err := db.Get(ctx, "users", alice)
		if err != nil {
			return err
		}
		if user == nil {
			break
		}
		_, err = db.Write(ctx, zeta.Put{
			Keyspace: "users",
			PK:       alice,
			Value:    []byte(`{"name":"Alice B."}`),
			Cond:     zeta.VersionIs(user.Version), // Keys unset: left as they are.
		})
		if errors.Is(err, zeta.ErrConditionFailed) {
			continue // Lost the race: again.
		}
		if err != nil {
			return err
		}
		break
	}

	// --- Atomic add -------------------------------------------------------------
	// Here the stock is kept from going below zero.
	widget := zeta.Tuple{"widget"}
	if _, _, err := db.Add(ctx, "stock", widget, 10, nil, nil); err != nil {
		return err
	}
	_, left, err := db.Add(ctx, "stock", widget, -3, new(int64(0)), nil)
	if err != nil {
		return err
	}
	fmt.Println("widgets left:", left)

	// --- A transaction ------------------------------------------------------------
	// All or nothing, across keyspaces and ranges: place an order if the user
	// exists and stock lasts.
	_, err = db.Txn(ctx, zeta.Txn{
		Conditions: []zeta.TxnCondition{{Keyspace: "users", PK: alice, Cond: zeta.Exists()}},
		Ops: []zeta.WriteOp{
			zeta.Add{Keyspace: "stock", PK: widget, Delta: -1, Min: new(int64(0))},
			zeta.Put{
				Keyspace: "orders",
				PK:       zeta.Tuple{uint64(1), uint64(1001)},
				Value:    []byte(`{"item":"widget"}`),
				Keys:     zeta.Keys(zeta.IndexKey{Index: "by_user", Key: zeta.Tuple{uint64(1)}}),
				Cond:     zeta.NotExists(),
			},
		},
	})
	var aborted *zeta.AbortedError
	switch {
	case err == nil:
		fmt.Println("order placed")
	case errors.As(err, &aborted):
		fmt.Println("order refused:", aborted)
	default:
		return err
	}

	// --- Scanning, a page at a time -------------------------------------------------
	// Alice's orders, through the non-unique index; prefix bounds.
	req := zeta.ScanPrefix("orders", "by_user", zeta.Tuple{uint64(1)}, 100)
	for {
		page, err := db.Scan(ctx, req)
		if err != nil {
			return err
		}
		for _, item := range page.Items {
			fmt.Println("order", item.Record.PK)
		}
		if page.Cursor == nil {
			break
		}
		req.Cursor = page.Cursor
	}

	// --- Read modes -------------------------------------------------------------------
	// Strong by default. Other modes may be served by any replica.
	session := db.WithReadMode(zeta.ReadSession()) // Sees this client's writes.
	if _, err := session.Get(ctx, "users", alice); err != nil {
		return err
	}
	relaxed := db.WithReadMode(zeta.ReadBounded(5 * time.Second))
	if _, err := relaxed.Get(ctx, "stock", widget); err != nil {
		return err
	}

	// --- Change data capture ------------------------------------------------------------
	// Every live record, then every change; a watermark says the consumer now
	// holds the keyspaces exactly as they were at that timestamp.
	sub, err := db.Subscribe(ctx, zeta.SubscribeRequest{
		Keyspaces: []string{"orders", "stock"},
		From:      zeta.FromBeginning(),
	})
	if err != nil {
		return err
	}
	for {
		ev, err := sub.Next(ctx)
		if err != nil {
			return err // Calling Next again would pick up where it was.
		}
		switch ev := ev.(type) {
		case *zeta.Change:
			fmt.Println(ev.Keyspace, ev.PK, "->", ev.Record != nil)
		case *zeta.Watermark:
			// Save ev.Cursor() with what was built from the events, to resume
			// with FromCursor after a restart.
			fmt.Printf("consistent as of %v (%d byte cursor)\n", ev.TS.Time(), len(ev.Cursor()))
			return nil
		}
	}
}
