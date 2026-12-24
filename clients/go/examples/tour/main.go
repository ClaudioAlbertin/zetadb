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
	// A call ends with its context, or after 5 seconds unless set otherwise.
	db = db.WithTimeout(2 * time.Second)

	// --- Schema -----------------------------------------------------------
	// A record has a primary key, and more keys in the indexes named here.
	// Creating a keyspace that exists with the same definition succeeds, so
	// startup code can simply create what it needs.
	if err := errors.Join(
		db.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email")),
		db.CreateKeyspace(ctx, "orders", zeta.Index("status")),
		db.CreateKeyspace(ctx, "stock"),
	); err != nil {
		return err
	}

	// --- Writing ------------------------------------------------------------
	// The value is opaque bytes; the application keeps the index keys in step
	// with it, in the same atomic write.
	alice := zeta.Key(1)
	version, err := db.Insert(ctx, "users", alice, []byte(`{"name":"Alice"}`),
		zeta.IndexKey("email", "alice@example.com"),
	)
	switch {
	case err == nil:
		fmt.Println("alice created, version", version)
	case errors.Is(err, zeta.ErrAlreadyExists): // On a second run.
		fmt.Println("alice was already there")
	default:
		return err
	}

	// --- Reading ------------------------------------------------------------
	// By primary key, or by a key in a unique index.
	user, err := db.Get(ctx, "users", zeta.IndexKey("email", "alice@example.com"))
	switch {
	case err == nil:
		fmt.Printf("found %s\n", user.Value)
	case errors.Is(err, zeta.ErrNotFound):
		fmt.Println("no such user")
	default:
		return err
	}

	// --- Compare-and-set ------------------------------------------------------
	// Read, change, write back only if nobody wrote in between.
	for {
		user, err := db.Get(ctx, "users", alice)
		if err != nil {
			return err
		}
		// Update keeps the index keys; Put would remove them.
		_, err = db.Update(ctx, "users", alice, []byte(`{"name":"Alice B."}`), zeta.IfVersion(user.Version))
		if errors.Is(err, zeta.ErrConditionFailed) {
			continue // Lost the race: again.
		}
		if err != nil {
			return err
		}
		break
	}

	// --- Numbers ----------------------------------------------------------------
	// Here the stock is kept from going below zero.
	widget := zeta.Key("widget")
	if _, err := db.Increment(ctx, "stock", widget, 10); err != nil {
		return err
	}
	left, err := db.Increment(ctx, "stock", widget, -3, zeta.Min(0))
	if err != nil {
		return err
	}
	fmt.Println("widgets left:", left)

	// --- A transaction ------------------------------------------------------------
	// All or nothing, across keyspaces and ranges: place an order if the user
	// exists and stock lasts.
	_, err = db.Txn(ctx,
		zeta.Require("users", alice, zeta.IfExists()),
		zeta.IncrementOp("stock", widget, -1, zeta.Min(0)),
		zeta.InsertOp("orders", zeta.Key(1, 1001), []byte(`{"item":"widget"}`),
			zeta.IndexKey("status", "open"),
		),
	)
	var aborted *zeta.AbortedError
	switch {
	case err == nil:
		fmt.Println("order placed")
	case errors.As(err, &aborted):
		fmt.Println("order refused:", aborted)
	default:
		return err
	}

	// --- Scanning -------------------------------------------------------------------
	// By primary key: Alice's orders, the last first. Through an index: the
	// open ones, of anyone.
	for item, err := range db.Scan(ctx, "orders", zeta.KeyPrefix(1), zeta.Reverse(), zeta.Limit(10)) {
		if err != nil {
			return err
		}
		fmt.Println("alice's order", item.Record.PK)
	}
	for item, err := range db.Scan(ctx, "orders", zeta.IndexPrefix("status", "open")) {
		if err != nil {
			return err
		}
		fmt.Println("open order", item.Record.PK)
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
	sub := db.Subscribe(ctx, []string{"orders", "stock"}, zeta.FromBeginning())
	for ev, err := range sub.Events(ctx) {
		if err != nil {
			return err
		}
		switch ev := ev.(type) {
		case *zeta.Change:
			fmt.Println(ev.Keyspace, ev.PK, "->", ev.Record != nil)
		case *zeta.Watermark:
			// Save ev.Cursor with what was built from the events, to resume
			// with FromCursor after a restart.
			fmt.Printf("consistent as of %v (%d byte cursor)\n", ev.TS.Time(), len(ev.Cursor))
			return nil
		}
	}
	return nil
}
