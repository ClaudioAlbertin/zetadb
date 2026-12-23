# The client APIs, redesigned

2026-12-24. Asks the owner to approve one shape for the Rust and Go client
APIs before the first release fixes them. Builds on a review of both
clients as of E-0222 and on the examples on the website. Everything here is
**[analysis]**. Nothing here is implemented yet, and none of it changes the
server or the protocol.

## What is wrong today

- **A plain put is hard to predict.** It replaces the value and the expiry
  but keeps the index keys, so a record can stay findable under an email
  address its value no longer holds.
- **Common calls are the awkward ones.** Inserting a record, deleting one or
  giving it an index key needs `Write` with a struct. In Go a lower bound is
  a pointer: `Min: new(int64(0))`.
- **A scan is a loop the caller writes**, passing cursors along. Forgetting
  it loses records silently, as a page may be short or even empty.
- **Rust users need `zeta-core`**, the database's own library, for the types
  in the client's signatures.

## Writing a record

| Call | Record exists | Record is missing | Index keys | Expiry |
|---|---|---|---|---|
| `Put` | replaced | created | those given, no others | the TTL given, else never |
| `Insert` | `AlreadyExists` | created | those given | the TTL given, else never |
| `Update` | value replaced | `NotFound` | kept | the TTL given, else never |

All three are the put the server has today, with a condition or a set of
index keys filled in by the client. `Put` and `Update` also take a condition
on the version or the value. `Insert` takes none, since it is one.

`Put` without index keys therefore removes the record from its indexes. Code
that relies on today's behaviour must call `Update`; nothing will warn it.

The other writes each get a call: `Delete`, `Increment`,
`AddIndexKeys`, `RemoveIndexKeys` and `SetTTL`. `Increment` is today's `Add`,
which sounds like adding a record; a negative amount subtracts.

## Go and Rust side by side

Go uses functional options, as on the website. Rust uses builders that are
awaited. Each kind of call accepts only the options that apply to it, so
`Min` on a `Put` does not compile.

**Schema.** A record has one primary key and any number of additional keys,
each under a name: `email` = `ada@example.com`, `status` = `open`. Such a
name with its keys is an index. The name keeps apart keys that look alike
but mean different things, as the `status:` in a Redis key `status:open`
does. It also carries the uniqueness, and a misspelt one is an error. So
examples name an index after what its keys are (`email`), not after what it
is for (`by_email`).

```go
db, err := zeta.Connect(ctx, "zeta-0:7000", "zeta-1:7000")
err = db.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email"))
err = db.CreateKeyspace(ctx, "orders", zeta.Index("status"), zeta.ChangeFeed())
```

```rust
let db = Client::connect(["zeta-0:7000", "zeta-1:7000"]).await?;
db.create_keyspace("users").unique_index("email").await?;
db.create_keyspace("orders").index("status").change_feed(true).await?;
```

**Single writes**

```go
v, err := db.Insert(ctx, "users", zeta.Key(1), ada,
	zeta.IndexKey("email", "ada@example.com"))
v, err = db.Update(ctx, "users", zeta.Key(1), renamed, zeta.IfVersion(v))
v, err = db.Put(ctx, "sessions", zeta.Key(token), data, zeta.TTL(time.Hour))
left, err := db.Increment(ctx, "stock", zeta.Key(item), -3, zeta.Min(0))
v, err = db.SetTTL(ctx, "sessions", zeta.Key(token), zeta.NoTTL)
existed, err := db.Delete(ctx, "users", zeta.Key(1))
```

```rust
let v = db.insert("users", key![1], ada).index_key("email", key!["ada@example.com"]).await?;
let v = db.update("users", key![1], renamed).if_version(v).await?;
let v = db.put("sessions", key![token], data).ttl(HOUR).await?;
let left = db.increment("stock", key![item], -3).min(0).await?;
let v = db.set_ttl("sessions", key![token], None).await?;
let existed = db.delete("users", key![1]).await?;
```

**Transactions.** `Require` names a record and a condition on it; if that does
not hold, nothing is applied. An aborted one is an error in both, so that it cannot pass
for a commit.

```go
_, err = db.Txn(ctx,
	zeta.Require("carts", zeta.Key(user), zeta.IfVersion(cart.Version)),
	zeta.IncrementOp("credit", zeta.Key(user), -price, zeta.Min(0)),
	zeta.InsertOp("orders", zeta.Key(user, id), order))
```

```rust
db.txn()
    .require("carts", key![user], Condition::VersionIs(cart.version))
    .op(Op::increment("credit", key![user], -price).min(0))
    .op(Op::insert("orders", key![user, id], order))
    .await?;
```

The same operations go to `WriteMany` and `Load`.

**Reads.** `Get` takes a primary key or a key of a unique index, so there is
no `GetBy`; so does the `Require` of a transaction. Writes take a primary key
only, which the compiler enforces.

A scan's `Limit` is how many records it returns in all; the client fetches
pages as needed. What to scan comes first, as one argument that names the
key it applies to:

| Go | Scans |
|---|---|
| `zeta.KeyPrefix(customer)` | primary keys that begin with these components |
| `zeta.KeyRange(from, to)` | primary keys between two bounds |
| `zeta.IndexPrefix("status", "open")` | keys of that index that begin with these components |
| `zeta.IndexRange("status", from, to)` | keys of that index between two bounds |

A prefix is made of whole components: `"open"` matches the key
`("open", 7)`, not `("opened")`. Without components, as in
`zeta.IndexPrefix("status")`, it matches everything.

```go
rec, err := db.Get(ctx, "users", zeta.Key(1)) // zeta.ErrNotFound if missing
rec, err = db.Get(ctx, "users", zeta.IndexKey("email", "ada@example.com"))

open := db.Scan(ctx, "orders", zeta.IndexPrefix("status", "open"),
	zeta.Reverse(), zeta.Limit(50))
for item, err := range open {
}
```

```rust
let rec = db.get("users", key![1]).await?; // None if missing
let rec = db.get("users", index_key("email", key!["ada@example.com"])).await?;

let mut open = db.scan("orders").index_prefix("status", key!["open"]).reverse().limit(50);
while let Some(item) = open.next().await? {}
```

**Change feeds.** The loop ends only on an error that needs the caller. The
client waits out the others.

```go
sub := db.Subscribe(ctx, []string{"orders"}, zeta.FromBeginning())
for ev, err := range sub.Events(ctx) {
	if err != nil {
		return err // such as zeta.ErrCursorExpired: start again
	}
	switch ev := ev.(type) {
	case *zeta.Change:
		mirror.Set(ev.PK, ev.Record) // nil once deleted
	case *zeta.Watermark:
		mirror.Save(ev.Cursor)
	}
}
```

```rust
let mut sub = db.subscribe(["orders"], From::Beginning).await?;
loop {
    match sub.next().await? {
        Event::Change(c) => mirror.set(c.pk, c.record),
        Event::Watermark(w) => mirror.save(w.cursor),
    }
}
```

## Smaller changes, in both unless noted

- Users import `zeta_client` alone (Rust). Errors that never reach them and
  the raw `changes` call are hidden. Timestamps and cursors get types.
- Administration moves under `db.Admin()` / `db.admin()`: nodes and zones.
- The preferred zone is an option of `Connect`, and follows the cluster as
  nodes come and go. Relaxed reads reach every node, not only the seeds.
- `Load` reports which write failed, and how many succeeded. Range deletes
  report how many records they deleted before an error, in Rust too.
- In a Go `WriteMany`, a malformed write fails alone, as in Rust.
- A Go context may allow a call more than the default 5 seconds.
- `SetTTL` and `TTL` refuse zero and negative durations.
- A subscription's cursor remembers the bounds it was taken with, and is
  refused with others.
- `DeletePrefix` refuses an empty prefix, which would delete everything.
- Tuples can be compared, and hashed in Rust. A very long Rust timeout no
  longer panics.

## The website

Six things change. Indexes are named `email` and `status`. `Check` becomes
`Require`. `Add` becomes
`Increment`. `Put` with `IfNotExists` becomes `Insert`. The scans
use `KeyPrefix` and `IndexPrefix` instead of `Prefix` and `ByIndex`. The
feed loop gets an error and a type switch. The rest work as shown.

## Order of work

1. `Put`, `Insert` and `Update` in both clients at once, with the
   specification, since they change what a call does.
2. The new Go API, then the new Rust one with its re-exports, each with its
   guide. The rule that a change reaches both clients in one commit needs an
   exception for these two.
3. The website's examples.

The guides introduce indexes as additional keys under a name, and name them
as here, when they are rewritten for the new API.

## Questions for the owner

1. **Is this the API?** Approving it approves the order of work and its
   exception.
2. **Should reading one page at a time stay possible?** A web page that shows
   "next 50" cannot hold an iterator open between requests. Recommended: keep
   it as `ScanPage`, with a cursor, beside `Scan`.
