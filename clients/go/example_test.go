package zeta_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
)

// The examples of the package's reference. TestMain connects db and stores
// what they read. Each keeps to records of its own if it writes, so that they
// can run in any order, and more than once.

var (
	ctx = context.Background()
	db  *zeta.Client
)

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
	_, err = db.Put(ctx, "users", zeta.Key(1), []byte("Ada"),
		zeta.IndexKey("email", "ada@example.com"),
	)
	if err != nil {
		log.Fatal(err)
	}
	user, err := db.Get(ctx, "users", zeta.IndexKey("email", "ada@example.com"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", user.Value)
}

func ExampleClient_CreateKeyspace() {
	// Startup code can simply create what it needs: creating a keyspace again
	// with the same definition succeeds.
	for range 2 {
		err := db.CreateKeyspace(ctx, "accounts", zeta.UniqueIndex("email"), zeta.Index("status"))
		if err != nil {
			log.Fatal(err)
		}
	}
	// With another definition, it does not.
	err := db.CreateKeyspace(ctx, "accounts")
	fmt.Println(errors.Is(err, zeta.ErrAlreadyExists))
	// Output: true
}

func ExampleClient_Get() {
	// By primary key.
	user, err := db.Get(ctx, "users", zeta.Key(1))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", user.Value)

	// By a key in a unique index.
	user, err = db.Get(ctx, "users", zeta.IndexKey("email", "ada@example.com"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(user.PK)

	_, err = db.Get(ctx, "users", zeta.Key(99))
	if errors.Is(err, zeta.ErrNotFound) {
		fmt.Println("no such user")
	}
	// Output:
	// Ada
	// [1]
	// no such user
}

func ExampleClient_GetMany() {
	users, err := db.GetMany(ctx, "users", []zeta.Tuple{zeta.Key(1), zeta.Key(99), zeta.Key(2)})
	if err != nil {
		log.Fatal(err)
	}
	for _, user := range users {
		if user == nil {
			fmt.Println("no such user")
			continue
		}
		fmt.Printf("%s\n", user.Value)
	}
	// Output:
	// Ada
	// no such user
	// Grace
}

func ExampleClient_Insert() {
	// The address is taken: Ada has it.
	_, err := db.Insert(ctx, "users", zeta.Key(3), []byte("Eve"),
		zeta.IndexKey("email", "ada@example.com"),
	)
	switch {
	case err == nil:
		fmt.Println("welcome")
	case errors.Is(err, zeta.ErrAlreadyExists):
		fmt.Println("there is a user 3")
	case errors.Is(err, zeta.ErrUniqueViolation):
		fmt.Println("that address is taken")
	default:
		log.Fatal(err)
	}
	// Output: that address is taken
}

// Change a record that others may be changing too: read it, and write it back
// only if it is still the same.
func ExampleClient_Update() {
	for {
		note, err := db.Get(ctx, "notes", zeta.Key("todo"))
		if err != nil {
			log.Fatal(err)
		}
		_, err = db.Update(ctx, "notes", zeta.Key("todo"), bytes.ToUpper(note.Value),
			zeta.IfVersion(note.Version),
		)
		if errors.Is(err, zeta.ErrConditionFailed) {
			continue // Someone else wrote in between: start over.
		}
		if err != nil {
			log.Fatal(err)
		}
		break
	}

	note, err := db.Get(ctx, "notes", zeta.Key("todo"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", note.Value)
	// Output: BUY MILK
}

// Place an order if the user exists and the stock lasts.
func ExampleClient_Txn() {
	user, order := 2, time.Now().UnixMicro()
	_, err := db.Txn(ctx,
		zeta.Require("users", zeta.Key(user), zeta.IfExists()),
		zeta.IncrementOp("stock", zeta.Key("rug"), -1, zeta.Min(0)),
		zeta.InsertOp("orders", zeta.Key(user, order), []byte("rug"),
			zeta.IndexKey("status", "open"),
		),
	)
	var aborted *zeta.AbortedError
	switch {
	case err == nil:
		fmt.Println("order placed")
	case errors.Is(err, zeta.ErrOutOfRange):
		fmt.Println("out of stock")
	case errors.As(err, &aborted): // Nothing was applied.
		fmt.Println("refused:", aborted.Failed)
	default:
		log.Fatal(err)
	}
	// Output: order placed
}

func ExampleClient_Batch() {
	results := db.Batch(ctx,
		zeta.GetOp("users", zeta.Key(1)),
		zeta.GetOp("users", zeta.Key(99)),
		zeta.PutOp("carts", zeta.Key(1, "lamp"), []byte("2")),
	)
	// Each has its own result: one that fails does not affect the others.
	for i, r := range results {
		switch {
		case r.Err != nil:
			fmt.Println(i, "failed:", errors.Is(r.Err, zeta.ErrNotFound))
		case r.Record != nil:
			fmt.Printf("%d found %s\n", i, r.Record.Value)
		default:
			fmt.Println(i, "written")
		}
	}
	// Output:
	// 0 found Ada
	// 1 failed: true
	// 2 written
}

func ExampleClient_DeleteRange() {
	for _, item := range []string{"desk", "lamp"} {
		if _, err := db.Put(ctx, "carts", zeta.Key(42, item), []byte("1")); err != nil {
			log.Fatal(err)
		}
	}
	// Everything in the cart of user 42.
	deleted, err := db.DeleteRange(ctx, "carts", zeta.KeyPrefix(42))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(deleted, "deleted")
	// Output: 2 deleted
}

// The two latest orders of user 1.
func ExampleClient_Scan() {
	for item, err := range db.Scan(ctx, "orders", zeta.KeyPrefix(1), zeta.Reverse(), zeta.Limit(2)) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%v %s\n", item.Record.PK, item.Record.Value)
	}
	// Output:
	// [1 1003] rug
	// [1 1002] desk
}

// Every order with a status, of any user.
func ExampleClient_Scan_index() {
	for item, err := range db.Scan(ctx, "orders", zeta.IndexPrefix("status", "shipped")) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%v %s\n", item.Record.PK, item.Record.Value)
	}
	// Output:
	// [1 1001] lamp
	// [1 1003] rug
}

// User 1's orders with a status.
func ExampleWhere() {
	shipped := zeta.Where(zeta.IndexPrefix("status", "shipped"))
	for item, err := range db.Scan(ctx, "orders", zeta.KeyPrefix(1), shipped, zeta.Reverse()) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%v %s\n", item.Record.PK, item.Record.Value)
	}
	// Output:
	// [1 1003] rug
	// [1 1001] lamp
}

func ExampleClient_ScanPage() {
	var cursor zeta.ScanCursor // Bytes, which a web page can send back.
	for {
		page, err := db.ScanPage(ctx, "orders", zeta.KeyPrefix(1), cursor, zeta.Limit(2))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("page:")
		for _, item := range page.Items {
			fmt.Println(item.Record.PK)
		}
		if page.Cursor == nil {
			break
		}
		cursor = page.Cursor
	}
	// Output:
	// page:
	// [1 1001]
	// [1 1002]
	// page:
	// [1 1003]
}

func ExampleClient_WithReadMode() {
	// Any replica that is at most 5 seconds behind can answer.
	relaxed := db.WithReadMode(zeta.ReadBounded(5 * time.Second))
	user, err := relaxed.Get(ctx, "users", zeta.Key(1))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", user.Value)
	// Output: Ada
}

// Stop following a keyspace, and later resume where it stopped.
func ExampleClient_Subscribe() {
	var saved zeta.Cursor
	for ev, err := range db.Subscribe(ctx, []string{"prices"}, zeta.FromBeginning()).Events(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		if w, ok := ev.(*zeta.Watermark); ok {
			saved = w.Cursor // Store it with what was built from the events.
			break
		}
	}

	if _, err := db.Put(ctx, "prices", zeta.Key("lamp"), []byte("89")); err != nil {
		log.Fatal(err)
	}

	for ev, err := range db.Subscribe(ctx, []string{"prices"}, zeta.FromCursor(saved)).Events(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		if c, ok := ev.(*zeta.Change); ok {
			fmt.Printf("%v is now %s\n", c.PK, c.Record.Value)
			break
		}
	}
	// Output: [lamp] is now 89
}

// Build a copy of a keyspace. Without the return, the loop would go on to keep
// it in step.
func ExampleSubscription_Events() {
	users := map[string]string{}
	sub := db.Subscribe(ctx, []string{"users"}, zeta.FromBeginning())
	for ev, err := range sub.Events(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		switch ev := ev.(type) {
		case *zeta.Change:
			if ev.Record == nil {
				delete(users, fmt.Sprint(ev.PK))
			} else {
				users[fmt.Sprint(ev.PK)] = string(ev.Record.Value)
			}
		case *zeta.Watermark: // The copy is exact as of ev.TS.
			fmt.Println(users)
			return
		}
	}
	// Output: map[[1]:Ada [2]:Grace]
}

// The kind of an error says what happened, and an Error has the details.
func ExampleError() {
	_, err := db.Increment(ctx, "stock", zeta.Key("lamp"), -5, zeta.Min(0))
	var e *zeta.Error
	if errors.Is(err, zeta.ErrOutOfRange) && errors.As(err, &e) {
		fmt.Println("only", e.Value, "left")
	}
	// Output: only 3 left
}
