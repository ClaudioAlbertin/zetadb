package zeta_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
)

// These examples appear in the package's reference, on pkg.go.dev too. They
// are compiled, but not run, as they need a server.

func Example() {
	ctx := context.Background()
	db, err := zeta.Connect(ctx, "127.0.0.1:7400")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Safe to run on every start: an identical keyspace already there is fine.
	err = db.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email"))
	if err != nil {
		log.Fatal(err)
	}
	_, err = db.Put(ctx, "users", zeta.Key(1), []byte(`{"name":"Ada"}`),
		zeta.IndexKey("email", "ada@example.com"),
	)
	if err != nil {
		log.Fatal(err)
	}
	ada, err := db.Get(ctx, "users", zeta.IndexKey("email", "ada@example.com"))
	if err != nil {
		log.Fatal(err) // zeta.ErrNotFound if there is no such user.
	}
	fmt.Println(string(ada.Value))
}

// Change a record that others may be changing too: read it, and write it back
// only if it is still the same.
func ExampleClient_Update() {
	ctx := context.Background()
	db, err := zeta.Connect(ctx, "127.0.0.1:7400")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	for {
		user, err := db.Get(ctx, "users", zeta.Key(1))
		if err != nil {
			log.Fatal(err)
		}
		changed := append(user.Value, '!')
		_, err = db.Update(ctx, "users", zeta.Key(1), changed, zeta.IfVersion(user.Version))
		if errors.Is(err, zeta.ErrConditionFailed) {
			continue // Someone else wrote in between: start over.
		}
		if err != nil {
			log.Fatal(err)
		}
		break
	}
}

// Place an order if the user exists and the stock lasts.
func ExampleClient_Txn() {
	ctx := context.Background()
	db, err := zeta.Connect(ctx, "127.0.0.1:7400")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	outcomes, err := db.Txn(ctx,
		zeta.Require("users", zeta.Key(1), zeta.IfExists()),
		zeta.IncrementOp("stock", zeta.Key("widget"), -1, zeta.Min(0)),
		zeta.InsertOp("orders", zeta.Key(1, 1001), []byte(`{"item":"widget"}`),
			zeta.IndexKey("status", "open"),
		),
	)
	var aborted *zeta.AbortedError
	switch {
	case err == nil:
		fmt.Println("widgets left:", outcomes[0].Value)
	case errors.Is(err, zeta.ErrOutOfRange):
		fmt.Println("out of stock")
	case errors.As(err, &aborted):
		fmt.Println("refused:", aborted.Failed)
	default:
		log.Fatal(err)
	}
}

// Read a user's orders, the last first, two pages of 50.
func ExampleClient_ScanPage() {
	ctx := context.Background()
	db, err := zeta.Connect(ctx, "127.0.0.1:7400")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	orders := zeta.KeyPrefix(1)
	page, err := db.ScanPage(ctx, "orders", orders, nil, zeta.Reverse(), zeta.Limit(50))
	if err != nil {
		log.Fatal(err)
	}
	for _, item := range page.Items {
		fmt.Println(item.Record.PK)
	}
	if page.Cursor == nil {
		return // That was all of them.
	}
	// The cursor is bytes, which a web page can send back for the next page.
	page, err = db.ScanPage(ctx, "orders", orders, page.Cursor, zeta.Reverse(), zeta.Limit(50))
	if err != nil {
		log.Fatal(err)
	}
	for _, item := range page.Items {
		fmt.Println(item.Record.PK)
	}
}

// Keep a copy of a keyspace in step, and resume where it stopped.
func ExampleClient_Subscribe() {
	ctx := context.Background()
	db, err := zeta.Connect(ctx, "127.0.0.1:7400")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	orders := map[string][]byte{}
	var saved zeta.Cursor // Kept with the copy; nil the first time.

	from := zeta.FromBeginning()
	if saved != nil {
		from = zeta.FromCursor(saved)
	}
	sub := db.Subscribe(ctx, []string{"orders"}, from)
	for ev, err := range sub.Events(ctx) {
		if err != nil {
			log.Fatal(err) // After zeta.ErrCursorExpired, start over with an empty copy.
		}
		switch ev := ev.(type) {
		case *zeta.Change:
			if ev.Record == nil {
				delete(orders, fmt.Sprint(ev.PK))
			} else {
				orders[fmt.Sprint(ev.PK)] = ev.Record.Value
			}
		case *zeta.Watermark:
			saved = ev.Cursor
			fmt.Println(len(orders), "orders as of", ev.TS.Time())
		}
	}
}

// The kind of an error says what happened, and an Error has the details.
func ExampleError() {
	ctx := context.Background()
	db, err := zeta.Connect(ctx, "127.0.0.1:7400")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	_, err = db.Increment(ctx, "stock", zeta.Key("widget"), -3, zeta.Min(0))
	var e *zeta.Error
	if errors.Is(err, zeta.ErrOutOfRange) && errors.As(err, &e) {
		fmt.Printf("only %d left\n", e.Value)
	}
}
