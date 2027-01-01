# Using the Go client

This guide is for application developers who want to store and read data in
Zeta from Go. It shows how each part of the API looks in Go. What the parts
mean (keys, indexes, conditions, read modes, change feeds) is the same in
every client, and [the Rust client's guide](client-rust.md) explains it in full;
each section links there. Every type and function is described in the
[API reference](https://pkg.go.dev/github.com/ClaudioAlbertin/zetadb/clients/go).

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
- [Managing the cluster](#managing-the-cluster)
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
	err = db.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email"))
	if err != nil {
		log.Fatal(err)
	}
	version, err := db.Put(ctx, "users", zeta.Key(1), []byte(`{"name":"Alice"}`),
		zeta.IndexKey("email", "alice@example.com"),
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("stored at version", version)

	user, err := db.Get(ctx, "users", zeta.IndexKey("email", "alice@example.com"))
	if err != nil {
		log.Fatal(err) // zeta.ErrNotFound if there is no such user.
	}
	fmt.Println(string(user.Value))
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
[Connecting](client-rust.md#connecting) for what it does behind the scenes, and
for Kubernetes.

Every call ends with its context, retries included. If the context has no
deadline, the call ends after 5 seconds. `WithTimeout` sets another limit,
which holds beside the context's:

```go
quick := db.WithTimeout(500 * time.Millisecond)
```

`WithTimeout`, `WithReadMode`, `WithZone`, `WithRegion` and `WithTrace` return new handles that
share the original's connections and session; they are cheap.

`WithTrace` makes requests part of a trace of the application's. If it is sampled
and the cluster [exports traces](cluster.md#traces), each request appears in it,
with what it spent its time on. With `--log-level debug`, the nodes that a slow
request ran on also log where its time went, with the trace's id (see
[Logs](cluster.md#logs)). With OpenTelemetry, for example:

```go
of := trace.SpanContextFromContext(ctx)
traced := db.WithTrace(zeta.TraceContext{
	TraceID: of.TraceID(),
	SpanID:  of.SpanID(),
	Sampled: of.IsSampled(),
})
```

Ending a write early, by its context or its deadline, does not undo it. If
it may already have reached a node, the call fails with `ErrUnknownOutcome`:
it may or may not have been applied. After any other error it was not, except
in part by `DeleteRange`. See
[unknown outcomes](client-rust.md#retries-sessions-and-unknown-outcomes).

## Keys

`zeta.Key` makes a key from typed components. Its type is `Tuple`:

```go
user := zeta.Key(1)
order := zeta.Key(42, 1001) // tenant 42, order 1001
session := zeta.Key("s-81f2")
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
a plain `1` is an `int`, so `Key(1)` and `Key(uint64(1))` are different
keys. Pick one type for each position, or a lookup will quietly find
nothing. In keys that Zeta returns, integers are `int64` and `uint64`, and
times are in UTC. `a.Equal(b)` compares two keys as the database does.

[The data model](client-rust.md#the-data-model) explains how keys sort, and how
to choose them.

## Keyspaces and indexes

A record has one primary key, and any number of additional keys, each under a
name: `email` = `ada@example.com`, `status` = `open`. Such a name, with its
keys, is an index. The name says what the keys are, and keeps apart keys that
look alike but mean different things. A keyspace declares its indexes:

```go
err := db.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email"), zeta.Index("status"))
err = db.CreateKeyspace(ctx, "sessions", zeta.NoChangeFeed())
err = db.CreateIndex(ctx, "users", zeta.Index("country"))
```

In a `UniqueIndex` only one record can have a key, so the key finds that
record. In an `Index` any number can. A keyspace keeps a change feed unless the
cluster's default is not to, or `NoChangeFeed()` says so; `ChangeFeed()` asks
for one whatever the default. `Home("us-east-1")` has it led in
[that region](client-rust.md#keyspaces-and-indexes).

Creating a keyspace again succeeds only with the same indexes in the same
order, so once `CreateIndex` has added one, the first line above fails
with `ErrAlreadyExists`. [Keyspaces and indexes](client-rust.md#keyspaces-and-indexes)
shows how to add an index in a way that can run at every start: `CreateIndex`
first, ignoring `ErrKeyspaceNotFound`, then `CreateKeyspace` with all indexes.

## Writing

Each write is atomic, including its changes to indexes.

```go
v, err := db.Insert(ctx, "users", zeta.Key(1), ada,
	zeta.IndexKey("email", "ada@example.com"),
	zeta.IndexKey("status", "active"),
)
v, err = db.Update(ctx, "users", zeta.Key(1), renamed, zeta.IfVersion(v))
v, err = db.Put(ctx, "sessions", zeta.Key(token), data, zeta.TTL(time.Hour))
existed, err := db.Delete(ctx, "users", zeta.Key(1))
```

| Call | The record exists | It does not | Index keys |
|---|---|---|---|
| `Put` | It is replaced whole. | It is created. | Those given, **no others**. |
| `Insert` | `ErrAlreadyExists` | It is created. | Those given. |
| `Update` | Its value is replaced. | `ErrNotFound` | They stay. |

All three return the record's new version. The record then expires after the
`TTL` given, or never if there is none, even if it would have before.

The other writes change a part of a record:

| Call | What it does | Returns |
|---|---|---|
| `Increment` | Adds to a value that holds a number. | the sum |
| `AddIndexKeys`, `RemoveIndexKeys` | Add or remove index keys of an existing record. | its new version |
| `SetTTL` | Changes when an existing record expires, and nothing else. | its version, which stays |

```go
left, err := db.Increment(ctx, "stock", zeta.Key("widget"), -3, zeta.Min(0))
v, err = db.AddIndexKeys(ctx, "users", zeta.Key(1), zeta.IndexKey("email", "ada@work.example"))
v, err = db.SetTTL(ctx, "sessions", zeta.Key(token), 30*time.Minute)
v, err = db.SetTTL(ctx, "sessions", zeta.Key(token), zeta.NoTTL) // never expires
```

What follows the key and the value are options. A call takes only those that
mean something for it; others do not compile.

- **`IfVersion(v)`** and **`IfValue(b)`** make a write depend on the record's
  version or its whole value. All but `Insert` take them. If the condition
  does not hold, nothing changes and the call fails with `ErrConditionFailed`.
  This is how to change a record that others may be changing: read it, and
  `Update` it `IfVersion(user.Version)`; if that fails, start over. The tour
  has the loop. `Increment` also takes `IfExists()` and `IfNotExists()`. See
  [conditions](client-rust.md#conditions-insert-only-and-compare-and-set).
- **`TTL(d)`** counts from now, to the millisecond. It and `SetTTL` refuse a
  time under a millisecond, zero and negative ones included, so that one that
  was computed and has run out does not go unnoticed. See
  [records that expire](client-rust.md#records-that-expire).
- **`Min(n)`** and **`Max(n)`** bound the sum of an `Increment`, which
  otherwise fails with `ErrOutOfRange`. A missing record counts as zero.
  `EncodeNumber` and `DecodeNumber` convert a number to and from a value. See
  [atomic increment](client-rust.md#atomic-increment).

## Reading

```go
user, err := db.Get(ctx, "users", zeta.Key(1))
user, err = db.Get(ctx, "users", zeta.IndexKey("email", "ada@example.com"))
if errors.Is(err, zeta.ErrNotFound) {
	// There is no such record.
}
```

`Get` takes a primary key, or a key in a unique index. A `Record` has `PK`,
`Value`, `Version`, `IndexKeys` and `ExpiresAt` (the zero time: never).

`Scan` reads records in the order of their keys:

```go
// Tenant 42's 50 latest orders.
for item, err := range db.Scan(ctx, "orders", zeta.KeyPrefix(42), zeta.Reverse(), zeta.Limit(50)) {
	if err != nil {
		return err
	}
	fmt.Println(item.Record.PK, item.Record.Value)
}
```

What to scan is one argument:

| | Scans |
|---|---|
| `zeta.KeyPrefix(42)` | primary keys that begin with these components |
| `zeta.KeyRange(start, end)` | primary keys between two bounds |
| `zeta.IndexPrefix("status", "open")` | keys of that index that begin with these components |
| `zeta.IndexRange("status", start, end)` | keys of that index between two bounds |

A prefix is made of whole components: `"open"` is a prefix of the key
`("open", 7)`, but not of `("opened")`. With no components, it is one of every
key. A bound is `zeta.Included(key)`, `zeta.Excluded(key)` or
`zeta.Unbounded()`:

```go
// Tenant 42's orders numbered 1000 up to, but not including, 2000.
orders := zeta.KeyRange(zeta.Included(zeta.Key(42, 1000)), zeta.Excluded(zeta.Key(42, 2000)))
```

`Limit` is how many records the scan returns in all. The client fetches them a
page at a time as the loop goes on, all from one snapshot. `item.Key` is the
key that matched.

A filter leaves out records that are not in a second span as well. Here are user
7's open orders, the last first:

```go
orders := db.Scan(ctx, "orders", zeta.IndexPrefix("user", 7),
	zeta.Where(zeta.IndexPrefix("status", "open")),
	zeta.Reverse(),
)
```

| | Keeps the records |
|---|---|
| `zeta.Where(a, b)` | in all of these spans |
| `zeta.WhereAny(a, b)` | in at least one of them |
| `zeta.WhereNot(a)` | not in this one |

Given several times, all have to hold. See [Scans](client-rust.md#scans) for when a
record is in a span, and when an index on both keys is the better choice.

A web page that shows "the next 50" cannot keep a loop running between
requests. For that, `ScanPage` returns one page, with a cursor to send along
and continue from:

```go
page, err := db.ScanPage(ctx, "orders", zeta.KeyPrefix(42), nil, zeta.Limit(50))
next, err := db.ScanPage(ctx, "orders", zeta.KeyPrefix(42), page.Cursor, zeta.Limit(50))
```

A nil `Cursor` says that there is no more. See [Scans](client-rust.md#scans) for how
bounds act on prefixes, and how long a scan can pause before it fails with
`ErrSnapshotExpired`.

## Transactions

```go
outcomes, err := db.Txn(ctx,
	zeta.Require("users", zeta.Key(1), zeta.IfExists()),
	zeta.IncrementOp("stock", zeta.Key("widget"), -1, zeta.Min(0)),
	zeta.InsertOp("orders", zeta.Key(1, id), order, zeta.IndexKey("status", "open")),
)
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

- **`Require`** names a record, by primary key or by a key in a unique index,
  and a condition on it: `IfVersion`, `IfValue`, `IfExists` or `IfNotExists`.
  If it does not hold, nothing is applied. The transaction need not write that
  record.
- **An operation** is any of the writes above, with `Op` after its name and
  the same arguments but the context. They are applied in order.

An aborted transaction is an error, so that it cannot be missed.
`errors.Is(err, zeta.ErrOutOfRange)` and the like look at each part that
failed. See [Transactions](client-rust.md#transactions).

## Read modes

```go
session := db.WithReadMode(zeta.ReadSession())
relaxed := db.WithReadMode(zeta.ReadBounded(5 * time.Second))
past := db.WithReadMode(zeta.ReadAsOf(ts))
```

The default is `ReadStrong()`. [Read modes](client-rust.md#read-modes) says what
each guarantees.

- `ts` is a `Timestamp`, a point in the database's history. `db.SessionTS()`,
  a scan page's `TS` and a feed's events give one, `TimestampAt(t)` makes one of a
  `time.Time`, and `ts.Time()` goes back.
- `db.Get(ctx, "stock", key, zeta.WithTS(&ts))` sets `ts` to the timestamp of
  the snapshot read, also when it fails with `ErrNotFound`. `GetMany` takes it
  too, but not the reads of a `Batch`.
  [Sessions and timestamps](client-rust.md#sessions-and-timestamps) says how to
  tell the age of a read from it.
- `db.WithZone(zone)` returns a handle that sends scans, and reads that are not strong, to
  the nodes in the application's own zone, while a live one there holds the
  data. `db.WithRegion(region)` does the same for its region, for when none in the zone
  does, has the cluster report where requests come from, and saves transactions across regions a
  trip. Without them, the environment variables `ZETA_ZONE` and `ZETA_REGION` count, if
  set when the client connects. See
  [reading from your own zone or region](client-rust.md#reading-from-your-own-zone-or-region).

## Change feeds

```go
sub := db.Subscribe(ctx, []string{"orders", "stock"}, zeta.FromBeginning())
for ev, err := range sub.Events(ctx) {
	if errors.Is(err, zeta.ErrCursorExpired) {
		return resync() // Clear the copy, and subscribe from the beginning.
	}
	if err != nil {
		return err
	}
	switch ev := ev.(type) {
	case *zeta.Change: // ev.Record is nil once the record is deleted.
		store.Set(ev.Keyspace, ev.PK, ev.Record)
	case *zeta.Watermark: // The copy is exact as of ev.TS.
		store.Commit(ev.Cursor)
	}
}
```

(`store` and `resync` stand for your own code.)

- It starts `FromBeginning()`, `FromNow()`, `FromTimestamp(ts)` or
  `FromCursor(saved)`. A cursor resumes the same keyspaces with the same
  keys, and is refused for others. The Rust client's cursors work too.
- A `KeyPrefix` or `KeyRange` after that narrows it to those primary keys.
- A `Cursor` is bytes that you can store: `[]byte(ev.Cursor)`, and back
  with `zeta.FromCursor(saved)`. A `ScanCursor` is another type, so the
  compiler tells them apart.
- The loop waits for events until its context ends. It also waits while no
  node can be reached or the servers are busy. Only an error that needs you
  ends it. The loop also reports what was wrong with the call to
  `Subscribe`, which returns no error itself.
- A loop that was left can be started again, and goes on where it was. A
  request it waited for goes on meanwhile, so its context can end as soon as
  you like. That request ends by itself after the client's timeout, 5 seconds
  if unset, or once the `Subscription` is garbage collected.
- One goroutine at a time may use a `Subscription`. It needs no closing.

[Change feeds](client-rust.md#change-feeds) explains watermarks, resuming and
[what a subscription costs](client-rust.md#what-it-costs).

## Bulk operations

```go
// Any number of records, all at one snapshot; nil where one is missing.
records, err := db.GetMany(ctx, "users", pks)

// Any number of independent operations, each with its own result.
results := db.Batch(ctx,
	zeta.GetOp("users", zeta.Key(42)),
	zeta.PutOp("orders", zeta.Key(42, 1), order),
	zeta.DeleteOp("carts", zeta.Key(42)),
)

// Every order of tenant 42.
deleted, err := db.DeleteRange(ctx, "orders", zeta.KeyPrefix(42))
```

The writes are the operations of a transaction: `zeta.PutOp(…)` and so on.
None of these calls is atomic as a whole.

- The operations of a `Batch` are independent: each does what it would do
  alone. Look at each result's `Err`, as the call has none of its own; a
  `GetOp` of a missing record has `ErrNotFound`, like `Get`. A `GetOp`'s
  record is in `Record`, and what a write did in `Version`, `Existed` and
  `Value`. None is sure to see another's effect, and reads can see different
  moments: `GetMany` reads as of one. A list goes in as `ops...`, from a
  `[]zeta.BatchOp`.
- `DeleteRange` takes a `KeyPrefix` or `KeyRange`, as a scan does, but refuses
  an empty prefix; to delete everything, use
  `zeta.KeyRange(zeta.Unbounded(), zeta.Unbounded())`. It returns how many it
  knows were deleted, after an error too.

All the writes of a `Batch` share the client's timeout. Each request that
reads (1000 keys) and each step of a delete has it anew, and the context
applies to the whole. To write more than can be written in that time, use
several batches. A `GetMany` that takes longer
than the history is kept fails with `ErrSnapshotExpired`. See
[Bulk operations](client-rust.md#bulk-operations).

## Managing the cluster

`db.Admin()` has `Nodes`, `RemoveNodes`, `AdmitNodes`, `EvacuateZone`,
`EvacuateRegion`, `RegionRisks`,
`ReplicationFactor`, `SetReplicationFactor`, `Groups`, `SetGroups`, `Homes`, `SetHome`, `SetGroupHome`, `Shards`, `ShardReport` and
`MoveShard`, which do
what [Managing the cluster](client-rust.md#managing-the-cluster) describes.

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
[the Rust guide's table](client-rust.md#errors), which says what each means and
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

After `Close`, calls fail with `ErrClosed`.

The [limits](client-rust.md#limits) are the server's, and the same for every
client.

## Where it differs from the Rust client

The two have the same operations, under the same names, with the same
guarantees. Options are arguments here, and methods in Rust. Beyond that:

- A missing record is the error `ErrNotFound`, not `None`.
- `WithTS` sets a variable to a read's timestamp, where `with_ts` in Rust
  returns it along with the record.
- Calls take a context, which can end them early and gives a single call its
  timeout. In Rust that is the option `timeout`. Either limits the call as a
  whole. The one in Rust can also be longer than what `with_timeout` set, while
  a context cannot outlast `WithTimeout`.
- An error ends a loop over a scan, and looping again starts the scan anew.
  In Rust, `next` can be called again, and goes on where it was. To go on
  after an error in Go, use `ScanPage` and its cursor.
- `SetTTL` takes `NoTTL` to keep a record for good, not `None`.
- A client is closed with `Close`, not when its last handle goes.
- `ExpiresAt` and timestamps in keys are `time.Time`. A record that lasts
  longer than such a time in milliseconds can say has the latest one.
