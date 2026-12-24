# Using the Go client

This guide is for application developers who want to store and read data in
Zeta from Go. It shows how each part of the API looks in Go. What the parts
mean (keys, indexes, conditions, read modes, change feeds) is the same in
every client, and [the Rust client's guide](client.md) explains it in full;
each section links there.

## Contents

- [Setting up](#setting-up)
- [A first program](#a-first-program)
- [Connecting, contexts and deadlines](#connecting-contexts-and-deadlines)
- [Keys](#keys)
- [Keyspaces and indexes](#keyspaces-and-indexes)
- [Writing](#writing)
- [Reading](#reading)
- [Transactions](#transactions)
- [Read modes](#read-modes)
- [Change feeds](#change-feeds)
- [Bulk operations](#bulk-operations)
- [Managing nodes](#managing-nodes)
- [Errors](#errors)
- [Where it differs from the Rust client](#where-it-differs-from-the-rust-client)

## Setting up

The module lives in this repository and needs Go 1.26 or later:

```bash
go get github.com/ClaudioAlbertin/zetadb/clients/go
```

The package is called `zeta`:

```go
import zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
```

## A first program

Start a single local server:

```bash
cargo run --release -p zeta-server -- --data /tmp/zeta-tour
```

Then this program creates a keyspace, stores a user and reads it back:

```go
package main

import (
	"context"
	"fmt"
	"log"

	zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
)

func main() {
	ctx := context.Background()
	db, err := zeta.Connect(ctx, "127.0.0.1:7400")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Safe to run on every start: an identical keyspace already there is fine.
	err = db.CreateKeyspace(ctx, "users", zeta.IndexDef{Name: "by_email", Unique: true})
	if err != nil {
		log.Fatal(err)
	}
	version, err := db.Put(ctx, "users", zeta.Tuple{uint64(1)}, []byte(`{"name":"Alice"}`))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("stored at version", version)

	user, err := db.Get(ctx, "users", zeta.Tuple{uint64(1)})
	if err != nil {
		log.Fatal(err)
	}
	if user != nil {
		fmt.Println(string(user.Value))
	}
}
```

A longer tour that uses most of this guide is
[`clients/go/examples/tour`](../clients/go/examples/tour/main.go). Run it from
`clients/go`, against the server above:

```bash
go run ./examples/tour
```

## Connecting, contexts and deadlines

```go
db, err := zeta.Connect(ctx, "10.0.0.1:7400", "10.0.0.2:7400")
```

The addresses are any of the cluster's nodes; one that can be reached is
enough. Make one `Client` and share it: any number of goroutines can use it
at once, over one connection per node. `Close` it when done. See
[Connecting](client.md#connecting) for what it does behind the scenes, and
for Kubernetes.

Every call has a deadline, retries included: 5 seconds, unless you choose
another.

```go
quick := db.WithTimeout(500 * time.Millisecond)
```

The context can end a call sooner, never later: for a call that may take
longer than 5 seconds, use `WithTimeout`. `WithTimeout` and `WithReadMode`
return new handles that share the original's connections and session; they
are cheap.

Ending a write early, by its context or its deadline, does not undo it. If
it may already have reached a node, the call fails with `ErrUnknownOutcome`:
it may or may not have been applied. After any other error it was not, except
in part by `Load`, `DeleteRange` and `DeletePrefix`. See
[unknown outcomes](client.md#retries-sessions-and-unknown-outcomes).

## Keys

Every key is a `Tuple` of typed components:

```go
user := zeta.Tuple{uint64(1)}
order := zeta.Tuple{uint64(42), uint64(1001)} // tenant 42, order 1001
email := zeta.Tuple{"alice@example.com"}
```

| Go type | Component |
|---|---|
| `nil` | null |
| `[]byte` | bytes |
| `string` (valid UTF-8) | string |
| `int64`, `int32`, `int` | i64 |
| `uint64`, `uint32`, `uint` | u64 |
| `float64` | f64 |
| `bool` | bool |
| `zeta.UUID` | UUID; convert from another package's type: `zeta.UUID(id)` |
| `time.Time` | timestamp, to the microsecond |

Any other type fails with `ErrInvalidArgument`. Types are part of the key:
a plain `1` is an `int`, so `Tuple{1}` and `Tuple{uint64(1)}` are different
keys. Pick one type for each position, or a lookup will quietly find
nothing. In keys that Zeta returns, integers are `int64` and `uint64`, and
times are in UTC.

[The data model](client.md#the-data-model) explains how keys sort, and how
to choose them.

## Keyspaces and indexes

```go
err := db.CreateKeyspace(ctx, "orders", zeta.IndexDef{Name: "by_user"}) // non-unique
err = db.CreateIndex(ctx, "orders", zeta.IndexDef{Name: "by_status"})
err = db.CreateKeyspaceWith(ctx, "sessions", nil, new(false)) // no change feed
```

Creating a keyspace again succeeds only with the same indexes in the same
order, so once `CreateIndex` has added one, the `CreateKeyspace` above fails
with `ErrAlreadyExists`. [Keyspaces and indexes](client.md#keyspaces-and-indexes)
shows how to add an index in a way that can run at every start: `CreateIndex`
first, ignoring `ErrKeyspaceNotFound`, then `CreateKeyspace` with all indexes.

## Writing

`Write` performs any single write, each of which is atomic, including its
changes to indexes:

| Operation | What it does | `WriteOutcome` field |
|---|---|---|
| `Put` | Inserts or replaces the value. | `Version` |
| `AddKeys`, `RemoveKeys` | Add or remove index keys of an existing record. | `Version` |
| `Delete` | Removes the record and its index entries. | `Existed` |
| `Add` | Adds to a value that holds a number. | `Version`, `Value` |
| `SetTTL` | Changes when an existing record expires, and nothing else. | `Version`, the one it had |

```go
_, err := db.Write(ctx, zeta.Put{
	Keyspace: "users",
	PK:       zeta.Tuple{uint64(1)},
	Value:    []byte(`{"name":"Alice"}`),
	Keys:     zeta.Keys(zeta.IndexKey{Index: "by_email", Key: zeta.Tuple{"alice@example.com"}}),
	Cond:     zeta.NotExists(),
	TTL:      time.Hour,
})
```

- **`Keys`** replaces the record's whole set of index keys. Unset, it leaves
  them as they are. `zeta.Keys()` is the empty set, and so is
  `zeta.Keys(ks...)` of an empty slice.
- **`Cond`** is `NotExists()`, `Exists()`, `VersionIs(v)` or `ValueIs(b)`;
  unset, none. If it does not hold, nothing changes and the call fails with
  `ErrConditionFailed`. See
  [conditions](client.md#conditions-insert-only-and-compare-and-set) and the
  compare-and-set loop in the tour.
- **`TTL`** makes the record expire, to the millisecond. Unset, it never
  does, even if it would have before. See
  [records that expire](client.md#records-that-expire).

The common cases have shorthands:

```go
version, err := db.Put(ctx, "users", pk, value)                // leaves index keys alone
version, err = db.PutWithTTL(ctx, "sessions", pk, value, ttl)  // ttl must be positive
version, err = db.SetTTL(ctx, "sessions", pk, ttl)             // the same; ErrNotFound if it is gone
version, left, err := db.Add(ctx, "stock", zeta.Tuple{"widget"}, -3, new(int64(0)), nil)
```

`SetTTL` counts from now and leaves the version as it is. `PutWithTTL` and
`SetTTL` refuse a time to live of zero, so that one that was computed and ran
out does not make the record permanent. To do that, write a `zeta.SetTTL` with
no `TTL`.

The last two arguments of `Add` are the least and the most the sum may be;
`nil` is no bound. `EncodeNumber` and `DecodeNumber` convert a number to and
from a value. See [atomic add](client.md#atomic-add).

## Reading

```go
user, err := db.Get(ctx, "users", zeta.Tuple{uint64(1)})
user, err = db.GetBy(ctx, "users", "by_email", zeta.Tuple{"alice@example.com"})
```

A missing record is `nil` with no error, so check for it before using the
result. A `Record` has `PK`, `Value`, `Version`, `Keys` and `ExpiresAt` (the
zero time: never). `GetBy` works only on a unique index.

A scan reads records in key order, a page at a time:

```go
req := zeta.ScanPrefix("orders", "by_user", zeta.Tuple{uint64(7)}, 100) // index "": the primary key
for {
	page, err := db.Scan(ctx, req)
	if err != nil {
		return err
	}
	for _, item := range page.Items {
		fmt.Println(item.Key, item.Record.PK) // the key that matched, and the record
	}
	if page.Cursor == nil {
		break // Only this ends a scan: a page may be short, or empty.
	}
	req.Cursor = page.Cursor
}
```

For a range, fill in a `ScanRequest` with the bounds `Included(t)`,
`Excluded(t)` or, unset, none:

```go
// Tenant 42's orders numbered 1000 up to, but not including, 2000, newest first.
req := zeta.ScanRequest{
	Keyspace: "orders",
	Start:    zeta.Included(zeta.Tuple{uint64(42), uint64(1000)}),
	End:      zeta.Excluded(zeta.Tuple{uint64(42), uint64(2000)}),
	Reverse:  true,
	Limit:    50,
}
```

See [Scans](client.md#scans) for how bounds act on prefixes, and how long a
scan can pause.

## Transactions

```go
outcomes, err := db.Txn(ctx, zeta.Txn{
	Conditions: []zeta.TxnCondition{
		{Keyspace: "users", PK: zeta.Tuple{uint64(1)}, Cond: zeta.Exists()},
		{Keyspace: "users", Cond: zeta.NotExists(),
			Unique: &zeta.IndexKey{Index: "by_email", Key: zeta.Tuple{"new@example.com"}}},
	},
	Ops: []zeta.WriteOp{
		zeta.Add{Keyspace: "stock", PK: zeta.Tuple{"widget"}, Delta: -1, Min: new(int64(0))},
		zeta.Put{Keyspace: "orders", PK: orderPK, Value: order, Cond: zeta.NotExists()},
	},
})
var aborted *zeta.AbortedError
switch {
case err == nil: // Applied, with one outcome per operation.
	fmt.Println("left:", outcomes[0].Value)
case errors.As(err, &aborted): // Nothing was applied.
	fmt.Println("refused:", aborted.Failed)
default: // It did not get an answer: see Errors.
	return err
}
```

A condition finds its record by `PK`, or by `Unique`, a key in a unique
index. An aborted transaction is an error, so that it cannot be missed.
`errors.Is(err, zeta.ErrOutOfRange)` and the like look at each part that
failed. See [Transactions](client.md#transactions).

## Read modes

```go
session := db.WithReadMode(zeta.ReadSession())
relaxed := db.WithReadMode(zeta.ReadBounded(5 * time.Second))
past := db.WithReadMode(zeta.ReadAsOf(ts))
```

The default is `ReadStrong()`. [Read modes](client.md#read-modes) says what
each guarantees.

- `ts` is a `Timestamp`, a point in the database's history. `db.SessionTS()`
  and a scan page's `TS` give one, `TimestampAt(t)` makes one of a
  `time.Time`, and `ts.Time()` goes back.
- `db.PreferZone(ctx, zone)` sends reads that are not strong to the nodes in
  the application's own zone, and returns how many there are.

## Change feeds

```go
sub, err := db.Subscribe(ctx, zeta.SubscribeRequest{
	Keyspaces: []string{"orders", "stock"},
	From:      zeta.FromBeginning(),
})
if err != nil {
	return err
}
for {
	ev, err := sub.Next(ctx)
	switch {
	case err == nil:
	case errors.Is(err, zeta.ErrCursorExpired):
		return resync() // Clear the copy, and subscribe from the beginning.
	case errors.Is(err, zeta.ErrUnavailable), errors.Is(err, zeta.ErrDeadlineExceeded),
		errors.Is(err, zeta.ErrOverloaded), errors.Is(err, zeta.ErrSnapshotExpired):
		if ctx.Err() != nil {
			return ctx.Err()
		}
		continue // The subscription is where it was.
	default:
		return err
	}
	switch ev := ev.(type) {
	case *zeta.Change: // ev.Record is nil once the record is deleted.
		store.Set(ev.Keyspace, ev.PK, ev.Record)
	case *zeta.Watermark: // The copy is exact as of ev.TS.
		store.Commit(ev.Cursor())
	}
}
```

(`store` and `resync` stand for your own code.)

- It starts `FromBeginning()`, `FromNow()`, `FromTimestamp(ts)` or
  `FromCursor(saved)`. A cursor resumes the same keyspaces with the same
  bounds. The Rust client's cursors work too.
- `Start` and `End` narrow it to a range of primary keys, as in a scan.
- A `Cursor` is bytes that you can store: `[]byte(ev.Cursor())`, and back
  with `zeta.FromCursor(saved)`. A `ScanCursor` is another type, so the
  compiler tells them apart.
- `Next` waits for an event for as long as its context lasts.
- One goroutine at a time may use a `Subscription`. It needs no closing.

[Change feeds](client.md#change-feeds) explains watermarks, resuming and
what to do about each error.

## Bulk operations

```go
records, err := db.GetMany(ctx, "users", pks)   // any number, at one snapshot; nil where missing
results, err := db.WriteMany(ctx, ops)          // any number, each with its own outcome or Err
written, err := db.Load(ctx, seq)               // any number, from an iter.Seq[zeta.WriteOp]
deleted, err := db.DeletePrefix(ctx, "orders", zeta.Tuple{uint64(42)})
deleted, err = db.DeleteRange(ctx, "orders", start, end)
```

All the writes of a `WriteMany` share one timeout; each request of a `GetMany`
(1000 keys) and each batch of a `Load` has its own. A `GetMany` that takes
longer than the history is kept fails with `ErrSnapshotExpired`.

None is atomic as a whole, and writes run in no particular order, not even
two of the same record. `WriteMany` returns an error itself only if it
sent nothing, so look at each result's `Err` too. After an error, `Load` and
the deletes also return how many writes they know were applied. The client's timeout
applies to each batch of a `Load` and each step of a delete, and the context
to the whole. `Load` works on several batches at once, so the values it is
given must not share a buffer that is used again. See [Bulk operations](client.md#bulk-operations).

## Managing nodes

`Nodes`, `RemoveNodes`, `AdmitNodes` and `EvacuateZone` do what
[Managing nodes](client.md#managing-nodes) describes.

## Errors

Compare with `errors.Is`, and use `errors.As` for the details:

```go
var e *zeta.Error
switch {
case errors.Is(err, zeta.ErrUniqueViolation):
	return errEmailTaken
case errors.Is(err, zeta.ErrOutOfRange) && errors.As(err, &e):
	return fmt.Errorf("only %d left", e.Value)
}
```

There is one `Err…` value for each error in
[the Rust guide's table](client.md#errors), which says what each means and
what to do. An `Error` carries `Message` (the keyspace, index or limit
concerned, or what went wrong) and, by kind, `CurrentVersion`, `Value` or
`RetryAfter`.

When the context ends a call:

| | Canceled | Deadline passed |
|---|---|---|
| A read, or a write that did not run | `context.Canceled` | `ErrDeadlineExceeded`, or `ErrUnavailable` if no node could be reached |
| A write that may have run | `ErrUnknownOutcome` | `ErrUnknownOutcome` |

`errors.Is(err, context.Canceled)`, or `context.DeadlineExceeded` when it was
the context's deadline that passed, holds in all four.

As in Rust, a transaction across ranges is given at most 8 seconds, and is
not sent again once it may have run: it then fails with `ErrUnknownOutcome`.
Read before trying again.

After `Close`, calls fail with `ErrClosed`.

The [limits](client.md#limits) are the server's, and the same for every
client.

## Where it differs from the Rust client

The two give the same guarantees, for the same operations but one. These are
the differences:

- An aborted transaction is an error, `*AbortedError`, not an outcome.
- Calls take a context, which can end them early.
- `Load`, `DeleteRange` and `DeletePrefix` return their count with an error
  too. In Rust an error comes without it.
- A client is closed with `Close`, not when its last handle goes.
- `ExpiresAt` of a record that lasts longer than a `time.Time` in
  milliseconds can say is the latest such time; in Rust it is the number
  itself.
- `TTL` is a `time.Duration`, and `ExpiresAt` and timestamps in keys are
  `time.Time`.
- There is no call for a single page of a change feed (`changes` in Rust):
  `Subscribe` covers it.
