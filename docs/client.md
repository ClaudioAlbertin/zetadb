# Using the Rust client

This guide is for application developers who want to store and read data
in Zeta from Rust. (For Go, there is [a guide of its own](client-go.md).)
It starts with the ideas you need, then a small working program, then each
part of the API in turn: writing, reading, transactions, read modes, change
feeds, bulk operations and errors.

Zeta is a distributed key-value database. You store records under keys,
and Zeta spreads them over a cluster of nodes, keeps copies of each
record on several of them (three by default) and carries on when a node
fails. From the
application's side, it behaves like one database that never loses an
acknowledged write and, by default, never returns stale data. (A cluster
can be run to acknowledge writes from memory instead, for speed; then a
majority of its nodes failing at once, at least one of them by crashing
rather than stopping cleanly, can lose the last writes. See `--ack` in [running a Zeta cluster](cluster.md).)

## Contents

- [Concepts at a glance](#concepts-at-a-glance)
- [A first program](#a-first-program)
- [Setting up](#setting-up)
- [The data model](#the-data-model)
- [Connecting](#connecting)
- [Keyspaces and indexes](#keyspaces-and-indexes)
- [Writing](#writing)
- [Reading](#reading)
- [Transactions](#transactions)
- [Read modes](#read-modes)
- [Retries, sessions and unknown outcomes](#retries-sessions-and-unknown-outcomes)
- [Change feeds](#change-feeds)
- [Bulk operations](#bulk-operations)
- [Managing nodes](#managing-nodes)
- [Errors](#errors)
- [Limits](#limits)

## Concepts at a glance

| Term | What it is |
|---|---|
| Keyspace | A named collection of records, like a table. Declares its secondary indexes, and nothing else: there are no columns. |
| Record | One entry in a keyspace: a primary key, a value, a version and a set of index keys. |
| Primary key | A tuple such as `(tenant 42, order 1001)` that identifies the record. Records are kept sorted by it. |
| Value | Bytes. Zeta never looks inside; use JSON, protobuf, bincode or anything else. |
| Version | A number the server gives the record on every change to its value or keys. Use it to detect that someone else wrote in between. |
| Index | A second sorted order over a keyspace, such as users by email. Unique or not. |
| Index key | A tuple the application attaches to a record to place it in an index. |
| Condition | A check attached to a write: "only if new", "only if it exists", "only if the version is still 7". |
| Transaction | Several writes, with conditions, applied all together or not at all. |
| Read mode | How fresh a read must be, which decides which copy of the data may answer it. |
| Change feed | A stream of every record's current state, then of each change, for keeping a cache or a copy in step. |

## A first program

Start a single local server:

```bash
cargo run --release -p zeta-server -- --data /tmp/zeta-tour
```

Then this program creates a keyspace, stores a user and reads it back:

```rust
use zeta_client::{Client, tuple};
use zeta_core::{Error, IndexDef};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let db = Client::connect_cluster(&["127.0.0.1:7400".to_string()]).await?;

    // Safe to run on every start: an identical keyspace already there is fine.
    db.create_keyspace("users", &[IndexDef::new("by_email", true)]).await?;

    let version = db.put("users", tuple![1u64], r#"{"name":"Alice"}"#).await?;
    println!("stored at version {version}");

    if let Some(user) = db.get("users", &tuple![1u64]).await? {
        println!("{}", String::from_utf8_lossy(&user.value));
    }
    Ok(())
}
```

A longer tour that uses most of this guide is
[`clients/rust/examples/tour.rs`](../clients/rust/examples/tour.rs).
It compiles with the rest of the code; run it against the server above
with:

```bash
cargo run -p zeta-client --example tour
```

## Setting up

The client is async and runs on Tokio. The request types (`WriteOp`,
`Txn`, `ScanRequest`, `IndexDef` and the rest) and `Error` come from the
`zeta-core` crate, so an application depends on both. Neither is
published yet; take them from this repository:

```toml
[dependencies]
zeta-client = { git = "<this repository>" }
zeta-core = { git = "<this repository>" }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

The snippets below leave out their imports. Between them they use:

```rust
use std::ops::Bound;
use std::time::Duration;
use zeta_client::{Client, Event, ReadMode, SubscribeFrom, decode_number, encode_number, tuple};
use zeta_core::{Component, Condition, Error, IndexDef, IndexKey, Record, ScanRequest,
                Target, Txn, TxnCondition, TxnOutcome, TxnPart, WriteOp, WriteOutcome};
```

## The data model

### Records

A record has four parts, and may have an expiry:

```text
keyspace "users"
┌──────────────┬────────────────────────┬─────────┬───────────────────────────────────┐
│ primary key  │ value (bytes)          │ version │ index keys                        │
├──────────────┼────────────────────────┼─────────┼───────────────────────────────────┤
│ (1)          │ {"name":"Alice"}       │ 3       │ by_email: ("alice@example.com")   │
│ (2)          │ {"name":"Bob"}         │ 1       │ by_email: ("bob@example.com")     │
└──────────────┴────────────────────────┴─────────┴───────────────────────────────────┘
```

- The primary key is unique within the keyspace and never changes. To
  "rename" a key, delete the record and write a new one.
- The value is opaque bytes, up to 1 MiB unless the cluster is set to
  allow more or less.
- The version is assigned by the server and grows with every change to
  the record, whether to its value or to its index keys. A change of its
  time to live alone leaves it as it is. You never set it; you read it
  and hand it back in a condition.
- The index keys place the record in the keyspace's secondary indexes.
  A record can have several keys in the same index, for example one per
  tag.

- The expiry, if you gave the record a time to live, is when it is gone
  (see [Records that expire](#records-that-expire)).

A read returns a `Record` with these fields: `pk`, `value`, `version`,
`keys` and `expires_at_ms`.

### Keys are tuples

Every key, primary or secondary, is a tuple of one or more typed
components. You build one with the `tuple!` macro:

```rust
let user  = tuple![1u64];                          // one u64
let order = tuple![42u64, 1001u64];                // tenant 42, order 1001
let email = tuple!["alice@example.com"];           // one string
let mixed = tuple!["eu-west", -5i64, true, 2.5f64, b"raw".as_slice()];
```

The component types are `u64`, `i64`, `f64`, `bool`, strings, bytes,
UUIDs, timestamps and null. The macro converts `u64`, `u32`, `i64`,
`i32`, `f64`, `bool`, `&str`, `String`, `Vec<u8>` and `&[u8]`. For the
other three, write the `Component` yourself:

```rust
let k = tuple![Component::Uuid(*id.as_bytes()), Component::Timestamp(micros_since_epoch)];
let n = tuple![Component::Null];
```

Types are part of the key. `tuple![1u64]` and `tuple![1i64]` are two
different keys, and a plain `1` is an `i32`, which becomes an `i64`.
Pick one type for each position and use it everywhere, or a lookup will
quietly find nothing.

### How keys sort

Keys sort component by component: first by the first component, and
only when that is equal, by the second, and so on. A key that is a
prefix of another sorts just before it. Keys of different lengths can
live side by side:

```text
(42)
(42, 1)
(42, 1, "a")
(42, 2)
(43)
```

Within one type, numbers sort as numbers (negative before positive),
strings and bytes sort byte by byte, and floats sort in IEEE total
order. Components of different types never compare equal; they sort by
type, in the order null, bytes, string, i64, u64, f64, bool, uuid,
timestamp.

This order is what makes tuples useful. Everything that shares a prefix
sits together, so `tuple![tenant, order_id]` keeps each tenant's orders
in one contiguous run, in order, and one scan can fetch them. When you
design a key, put first what you will look up by, and then what you
will range over: `(tenant, created_at)` lets you ask for "tenant 42's
orders from last week", while `(created_at, tenant)` does not.

### Secondary indexes

A keyspace can have any number of secondary indexes, up to the format's
65,535. Each one is another sorted order over the same records, and adds
to the cost of a write.

- A unique index allows each key once in the whole keyspace, such as an
  email address. A write that would give a second record the same key
  fails with `UniqueViolation`. You can fetch a record by a unique key
  with `get_by`.
- A non-unique index allows any number of records per key, such as
  "orders by user". Its entries sort by index key, then by primary key.
  You read it with a scan.

Because Zeta never looks inside values, it cannot work out index keys
for you. Your application states them, in the same write as the value:

```rust
db.write(&WriteOp::Put {
    keyspace: "orders".into(),
    pk: tuple![42u64, 1001u64],
    value: order_json,
    keys: Some(vec![
        IndexKey::new("by_user", tuple![7u64]),
        IndexKey::new("by_status", tuple!["open", 1001u64]),
    ]),
    cond: None,
    ttl_ms: None,
})
.await?;
```

The record and its index entries change in one atomic step, even when
the entries live on other nodes, so an index never disagrees with its
records: a read through an index never sees a key the record no longer
has, and never misses one it does have. The server remembers each
record's index keys, so deleting a record removes its index entries
without you listing them.

```mermaid
flowchart LR
    subgraph orders["keyspace orders"]
        R1["record (42, 1001)<br/>value, version"]
        R2["record (42, 1002)<br/>value, version"]
    end
    subgraph by_user["index by_user (non-unique)"]
        E1["(7) → (42, 1001)"]
        E2["(7) → (42, 1002)"]
    end
    E1 --> R1
    E2 --> R2
```

## Connecting

```rust
let seeds = vec!["10.0.0.1:7400".to_string(), "10.0.0.2:7400".to_string()];
let db = Client::connect_cluster(&seeds).await?;
```

The seeds are any of the cluster's nodes; one reachable seed is enough.
`Client::connect(addr)` takes a single `SocketAddr` instead.

On Kubernetes, the chart's client Service is enough:
`<release>-zeta.<namespace>.svc:7400`, or `<release>.<namespace>.svc:7400`
if the release's name contains "zeta". For now the client must run in
the same Kubernetes namespace as the cluster: nodes tell it where each
range's leader is by the pods' short names, which resolve only there.

Behind the handle, the client:

- keeps one multiplexed connection per node, shared by every clone of
  the `Client`, so clone it freely across tasks instead of connecting
  again;
- sends each request to the node that leads the part of the cluster
  (the range) holding its keyspace, and follows the cluster through
  failovers by itself;
- retries reads, and retries writes safely, so that a retry after a lost
  answer is never applied twice; what cannot be sent again safely is not
  (see [Retries](#retries-sessions-and-unknown-outcomes)).

Every call has a deadline, 5 seconds unless you choose another. The
deadline covers the whole call, retries included:

```rust
let quick = db.with_timeout(Duration::from_millis(500));
```

`with_timeout` and `with_read_mode` return new handles that share the
original's connections and session; they are cheap.

## Keyspaces and indexes

```rust
db.create_keyspace("users", &[IndexDef::new("by_email", true)]).await?;   // unique
db.create_keyspace("orders", &[IndexDef::new("by_user", false)]).await?;  // non-unique
db.create_keyspace("stock", &[]).await?;                                   // no indexes
```

Creating a keyspace that already exists with the same definition
succeeds, so an application can simply create what it needs at startup.
One with a different definition (other indexes, or another change feed
choice) fails with `AlreadyExists`.

`create_index` adds an index to an existing keyspace:

```rust
db.create_index("orders", &IndexDef::new("by_status", false)).await?;
```

Repeating it is fine, but it changes the keyspace's definition: the
`create_keyspace` above now fails with `AlreadyExists`, as it names other
indexes. When a new version of your application needs another index, let it
add that index first, and then create the keyspace with all of them, the
new one last (the order counts). That works on a new database and on an
old one, however often it runs:

```rust
match db.create_index("orders", &IndexDef::new("by_status", false)).await {
    Ok(()) | Err(Error::KeyspaceNotFound(_)) => {} // a new database: created below
    Err(e) => return Err(e),
}
db.create_keyspace("orders", &[IndexDef::new("by_user", false), IndexDef::new("by_status", false)])
    .await?;
```

A new index starts empty. Records already in the keyspace are not in it
until you give them keys in it, with `AddKeys` (below). This is quick,
since it changes no value, and you can do it in the background with
`load`.

Each keyspace keeps a change feed unless created without one. A feed
costs each write about as much as one more index; a keyspace that
nobody will subscribe to can skip it:

```rust
db.create_keyspace_with("sessions", &[], Some(false)).await?;
```

`None` takes the cluster's default, which is on. The choice is fixed
when the keyspace is created.

## Writing

Every write is atomic: the record and all its index entries change
together, or nothing changes. `db.write(&WriteOp)` performs any single
write and returns a `WriteOutcome`:

| Operation | What it does | Outcome |
|---|---|---|
| `WriteOp::Put` | Inserts or replaces the value. `keys: Some(..)` replaces the record's whole set of index keys; `None` leaves them as they are (none, for a new record). | `Written { version }` |
| `WriteOp::AddKeys` | Adds index keys to an existing record, without touching its value. | `Written { version }` |
| `WriteOp::RemoveKeys` | Removes index keys from an existing record. | `Written { version }` |
| `WriteOp::Delete` | Removes the record and all its index entries. Deleting a missing record succeeds. | `Deleted { existed }` |
| `WriteOp::Add` | Adds to a value that holds a number (see [Atomic add](#atomic-add)). | `Added { version, value }` |
| `WriteOp::SetTtl` | Changes when an existing record expires, and nothing else (see [Records that expire](#records-that-expire)). | `Written { version }`, the version it had |

`AddKeys`, `RemoveKeys` and `SetTtl` fail with `NotFound` if the record
does not exist.

```rust
db.write(&WriteOp::Put {
    keyspace: "users".into(),
    pk: tuple![1u64],
    value: br#"{"name":"Alice"}"#.to_vec(),
    keys: Some(vec![IndexKey::new("by_email", tuple!["alice@example.com"])]),
    cond: Some(Condition::NotExists),
    ttl_ms: None,
})
.await?;

// Make Alice findable by a second, external id, without rewriting her value.
db.write(&WriteOp::AddKeys {
    keyspace: "users".into(),
    pk: tuple![1u64],
    keys: vec![IndexKey::new("by_external_id", tuple!["crm-8812"])],
    cond: None,
})
.await?;

db.write(&WriteOp::Delete { keyspace: "users".into(), pk: tuple![2u64], cond: None }).await?;
```

For the common case there is a shorthand: `db.put(keyspace, pk, value)`
writes the value unconditionally, leaves the index keys as they are and
returns the new version.

### Conditions: insert-only and compare-and-set

Every write can carry a condition, checked against the record as it is
when the write applies:

| Condition | Holds when |
|---|---|
| `Condition::NotExists` | There is no such record. Use it to insert without overwriting. |
| `Condition::Exists` | The record exists. Use it to update without creating. |
| `Condition::VersionIs(v)` | The record exists and its version is still `v`. |
| `Condition::ValueIs(v)` | The record exists and its whole value is `v`, byte for byte. Use it when you know the value to expect, and need no read first. |

If the condition does not hold, nothing is written and the call returns
`Error::ConditionFailed { current_version }`, with the record's version
now (`None` if it does not exist).

Reading a record, then writing it back on condition that its version
has not moved, is a compare-and-set. It is how you update a record
safely when several clients may change it at once, with no locks:

```rust
let alice = tuple![1u64];
loop {
    let Some(user) = db.get("users", &alice).await? else { break };
    let renamed = rename(&user.value); // your own logic
    let r = db.write(&WriteOp::Put {
        keyspace: "users".into(),
        pk: alice.clone(),
        value: renamed,
        keys: None, // keep the index keys
        cond: Some(Condition::VersionIs(user.version)),
        ttl_ms: None,
    }).await;
    match r {
        Ok(_) => break,
        Err(Error::ConditionFailed { .. }) => continue, // someone else wrote first: read again
        Err(e) => return Err(e),
    }
}
```

When you know what the value should be, `ValueIs` saves the read:

```rust
// Mark the order paid, only if it is still open.
db.write(&WriteOp::Put {
    keyspace: "order_status".into(),
    pk: tuple![1001u64],
    value: b"paid".to_vec(),
    keys: None,
    cond: Some(Condition::ValueIs(b"open".to_vec())),
    ttl_ms: None,
})
.await?;
```

It asks what the value is now, not whether it changed: a value that was
changed and changed back passes, as it would not with `VersionIs`.

### Atomic add

Counters, balances and stock levels change often and from many clients
at once. A compare-and-set loop on such a record keeps losing races.
`add` avoids the read entirely: the server adds to the number in place.

```rust
// add(keyspace, pk, delta, min, max) returns (version, new value)
db.add("stock", tuple!["widget"], 10, None, None).await?;
let (_, left) = db.add("stock", tuple!["widget"], -3, Some(0), None).await?;
println!("widgets left: {left}"); // 7
```

- The value must be a signed 64-bit integer stored as eight bytes,
  little-endian. `encode_number(n)` and `decode_number(&bytes)` convert
  for you; `db.put(ks, pk, encode_number(100))` sets a number outright.
- A missing record counts as zero, so the first `add` creates it (with
  no index keys).
- `min` and `max` are optional inclusive bounds. If the result would
  fall outside them, the add fails with `Error::OutOfRange { value }`,
  carrying the value it found, and changes nothing. `Some(0)` as the
  minimum is how you keep stock or a balance from going negative.
- An add on a value that is not eight bytes fails with
  `Error::InvalidArgument`, and changes nothing.

Keep a number in a record of its own, for example
`tuple![account, "balance"]`, beside the records that describe it.
`WriteOp::Add` does the same inside `write`, `write_many` and
transactions, where it can also carry a condition.

### Records that expire

Give a record a time to live and it is gone once that has passed.
Sessions, locks, caches and idempotency keys need no cleanup job then.

```rust
db.put_with_ttl("sessions", tuple!["s-81f2"], session_json, Duration::from_secs(1800)).await?;

let s = db.get("sessions", &tuple!["s-81f2"]).await?.unwrap();
println!("until {:?} (ms since 1970)", s.expires_at_ms); // Some(..); None: never
```

`put_with_ttl` is the shorthand. In a `WriteOp::Put`, set `ttl_ms`, for
example together with index keys, a condition, or in a transaction.

- **Gone means gone.** From its expiry on, no read, scan or index lookup
  returns the record, its unique keys are free, a condition such as
  `NotExists` holds again, and an `Add` starts from zero.
- **Timing.** The time is the cluster's: that of the leader's clock for a
  strong read or a write, which is as exact as the nodes' clocks agree.
  A read that is not strong goes by the time of the snapshot it reads, so
  one that is two seconds old can return a record that expired a second
  ago. A read under way when the record expires may still return it, and
  so may the later pages of a scan that began before.
- **Cost.** Expiries cost reads nothing that we could measure, with one
  exception: a strong read that comes upon a record which expired since
  the last write to its range, at most about a second ago, takes as long
  as a write. So may the first page of a scan.
- **The deletion follows.** The space is freed, and change feeds report a
  delete, some time later: normally within a second or so, longer if a
  great many records expire at once.
- **Changing it.** `set_ttl` changes when a record expires without
  sending its value again. The time counts from now, and may end sooner
  than before:

  ```rust
  // Keep the session for another half hour.
  db.set_ttl("sessions", tuple!["s-81f2"], Some(Duration::from_secs(1800))).await?;
  // Keep it for good.
  db.set_ttl("sessions", tuple!["s-81f2"], None).await?;
  ```

  A record that is missing or has expired is `NotFound`: nothing brings
  it back. The version stays as it is, so extending a record's life fails
  nobody's `VersionIs` condition, and such a condition does not notice it
  either. `WriteOp::SetTtl` does the same with a condition, in
  `write_many` or in a transaction. On disk the whole record is written
  again, so extend a large record's life now and then rather than on
  every use.
- **Every `put` sets the expiry anew.** A `put` without a time to live
  makes the record permanent. `AddKeys` and `RemoveKeys` leave the expiry
  alone.
- **`Add` starts a window.** With `ttl_ms`, an `Add` that creates the
  record sets its expiry, and later ones do not extend it. That is a
  counter per time window, as for limiting requests:

```rust
// At most 100 requests a minute: fails with OutOfRange past that.
db.write(&WriteOp::Add {
    keyspace: "limits".into(),
    pk: tuple!["user-7"],
    delta: 1,
    min: None,
    max: Some(100),
    cond: None,
    ttl_ms: Some(60_000),
})
.await?;
```

- **Locks.** A `Put` with `NotExists` and a time to live is a lock that
  frees itself if its holder dies. Count the time from before you sent
  the write, and stop work before it runs out. To keep the lock longer,
  send a `SetTtl`, and to release it a `Delete`, each on condition that
  its version is still yours.

## Reading

### By key

```rust
let user: Option<Record> = db.get("users", &tuple![1u64]).await?;
let same = db.get_by("users", "by_email", &tuple!["alice@example.com"]).await?;
```

A missing record is `Ok(None)`, not an error. `get_by` works only on a
unique index; on a non-unique one it fails with `InvalidArgument`. For
those, and for anything else that may match several records, scan.

### Scans

A scan returns records in key order, either by primary key or through
an index, between two bounds, one page at a time.

The easiest way to build one is by prefix. This fetches every order of
user 7 through the `by_user` index, 100 per page:

```rust
let mut req = ScanRequest::prefix("orders", Some("by_user"), tuple![7u64], 100);
loop {
    let page = db.scan(&req).await?;
    for item in &page.items {
        // item.key: the key that matched (here the index key)
        // item.record: the whole record, with its primary key in item.record.pk
    }
    match page.cursor {
        Some(c) => req.cursor = Some(c),
        None => break,
    }
}
```

Pass `None` as the index to scan by primary key. For a range, fill in a
`ScanRequest` yourself:

```rust
// Tenant 42's orders numbered 1000 up to, but not including, 2000, newest first.
let req = ScanRequest {
    keyspace: "orders".into(),
    index: None,
    start: Bound::Included(tuple![42u64, 1000u64]),
    end: Bound::Excluded(tuple![42u64, 2000u64]),
    reverse: true,
    limit: 50,
    cursor: None,
};
```

Bounds can be shorter than the keys they bound, and then they act on
prefixes:

| Bound | Admits |
|---|---|
| `start: Included(t)` | every key at or after `t`, including keys that extend `t` |
| `start: Excluded(t)` | every key after `t` and after all keys that extend `t` |
| `end: Included(t)` | every key at or before `t`, and every key that extends `t` |
| `end: Excluded(t)` | every key before `t` (so no key that extends `t`) |
| `Unbounded` | no limit on that side |

So `start: Included((42))`, `end: Included((42))` is "everything that
starts with 42", which is exactly what `ScanRequest::prefix` builds.

A few details:

- `limit` is the most records per page, at least 1. A page also
  stops at about 4 MiB or after 1000 expired records, and may hold fewer
  records than the limit, or none; only a missing `cursor` means the scan
  is done.
- Scanning a non-unique index returns one item per index entry, in
  order of index key, then primary key. A record with several keys in
  the range appears once for each.
- All pages of one scan read the same snapshot of the database, so the
  scan is consistent even when writes happen between pages: it never
  shows a mix of before and after. `page.ts` is that snapshot's
  timestamp.
- The node serving the pages keeps that snapshot while they come less
  than a minute apart, for up to an hour in all. A scan left idle
  longer, or whose node is lost partway, fails with `SnapshotExpired`;
  start it again from the beginning. The operator can change both times
  ([settings](cluster.md)).

## Transactions

A single write is already atomic. Reach for a transaction when several
records must change together: an order placed and stock taken, money
moved between two accounts, a record and a lookup record kept in step.

A transaction is a list of conditions and a list of writes, sent as one
request. If every condition holds, the writes are applied in order, all
together or not at all. It may span any keyspaces, including ones in
different ranges.

```rust
let order = Txn {
    conditions: vec![TxnCondition {
        keyspace: "users".into(),
        target: Target::Pk(tuple![1u64]),
        cond: Condition::Exists,
    }],
    ops: vec![
        WriteOp::Add { keyspace: "stock".into(), pk: tuple!["widget"],
                       delta: -1, min: Some(0), max: None, cond: None, ttl_ms: None },
        WriteOp::Put { keyspace: "orders".into(), pk: tuple![1u64, 1001u64],
                       value: order_json,
                       keys: Some(vec![IndexKey::new("by_user", tuple![1u64])]),
                       cond: Some(Condition::NotExists), ttl_ms: None },
    ],
};
match db.txn(&order).await? {
    TxnOutcome::Committed(outcomes) => { /* one WriteOutcome per op, in order */ }
    TxnOutcome::Aborted(failed) => {
        for (part, err) in failed {
            match part {
                TxnPart::Condition(i) => println!("condition {i} failed: {err}"),
                TxnPart::Op(i) => println!("operation {i} failed: {err}"),
            }
        }
    }
}
```

How it decides:

1. All conditions are checked first, against the state before the
   transaction. If any fails, the transaction aborts and lists every
   failed condition, each as `ConditionFailed` with the record's current
   version.
2. Otherwise the operations run in order, each seeing the effects of
   those before it, each with its own condition. If one fails (its
   condition, a unique index, an add out of bounds), the transaction
   aborts and names that operation and its error.
3. Otherwise everything is applied, and you get one outcome per
   operation.

An abort is a normal `Ok` result, not an error: nothing was applied,
and the result tells you why. A transaction of conditions alone is
allowed, and checks several records at one moment. An empty transaction
is refused.

Transactions are not interactive. You cannot read inside one and decide
what to write. Instead, read first, then send the transaction with
conditions saying that what you read has not changed, usually
`VersionIs` on each record you based a decision on. If one has changed,
the transaction aborts and you read again, as in the compare-and-set
loop above. A version does not cover the record's time to live. Nothing
is locked while your application thinks.

A condition can also find its record by a unique index key instead of
the primary key:

```rust
TxnCondition {
    keyspace: "users".into(),
    target: Target::Unique { index: "by_email".into(), key: tuple!["alice@example.com"] },
    cond: Condition::NotExists, // the email is still free
}
```

A transfer between two accounts needs no read at all: two `Add`
operations, the debit with `min: Some(0)`. Concurrent transfers on the
same account then never conflict.

Cost: a transaction within one range costs about as much as a single
write. One across ranges takes an extra round of messages between the
ranges, and is given at most 8 seconds, whatever its deadline: past that,
it ends with [`UnknownOutcome`](#retries-sessions-and-unknown-outcomes).
Keyspaces are placed in ranges by the cluster; you do not choose.

## Read modes

By default every read is strong: it sees every write acknowledged
before it began, whoever wrote it, and is served by the leader of the
record's range. That is the safe choice, and the right one unless you
have a reason to change it.

Other modes let any replica answer. That spreads the load over all
copies of the data and lets a read be served nearby, at the cost of
possibly not seeing the very latest writes. Every mode returns a
consistent snapshot: never half of a transaction, never a mix of
moments.

| Mode | Guarantee | Good for |
|---|---|---|
| `ReadMode::Strong` (default) | Sees every write acknowledged before the read began. Serializable; within one range, linearizable. | Anything where a stale answer would be wrong: balances before a payment, uniqueness checks, "did my order go through". |
| `ReadMode::Session` | Sees this client's own writes, and never goes back in time from what this client already read. | A user's own pages after they edit something, where other users' latest writes can lag a moment. |
| `ReadMode::Bounded(d)` | A consistent snapshot no older than `d`. | Dashboards, listings, recommendations: data that may be a few seconds old. |
| `ReadMode::AsOf(ts)` | A consistent snapshot at exactly timestamp `ts`. | Reading several things at one past moment, or repeating a read exactly. |

You pick a mode per handle:

```rust
let session = db.with_read_mode(ReadMode::Session);
let user = session.get("users", &alice).await?;

let relaxed = db.with_read_mode(ReadMode::Bounded(Duration::from_secs(5)));
let level = relaxed.get("stock", &tuple!["widget"]).await?;
```

The mode applies to `get`, `get_by`, `scan` and `get_many`. Writes are
unaffected.

```mermaid
flowchart LR
    App["Your application"]
    Leader["Range leader"]
    Replica["A replica<br/>(in your zone, with prefer_zone)"]
    App -- "Strong" --> Leader
    App -- "Session, Bounded, AsOf" --> Replica
    Replica -- "fresh enough: answers" --> App
    Replica -- "not fresh enough: passes it on" --> Leader
```

A read never fails because a replica is behind. If the replica it
reaches is not fresh enough, the read goes to the leader instead (or,
for `AsOf`, waits briefly), all within the call's deadline.

### Sessions and timestamps

"This client" in `Session` mode means the `Client` you connected and
every handle cloned from it: what any of them writes or reads, the
others' `Session` reads see. A separate `connect_cluster` call starts a
separate session. If two processes must see each other's writes, use
strong reads.

Each response carries the timestamp it was served at, and the client
tracks the latest one it has seen; `db.session_ts()` returns it. A scan
page reports its snapshot in `page.ts`. Either can go into `AsOf`.
Timestamps are 64 bits: wall-clock milliseconds in the high 48 bits and
a counter in the low 16, so `zeta_core::hlc::from_millis(ms)` turns a
wall-clock time into one. Recent history is kept for about 30 seconds, unless
the operator sets another time ([`--history`](cluster.md)); an `AsOf` read further back fails with `SnapshotExpired`.

### Reading from your own zone

Non-strong reads are spread over the seed nodes you connected with. To
send them to the nodes in the zone your application runs in instead,
which is cheaper and faster in most clouds, name the zone once:

```rust
let near = db.prefer_zone(&std::env::var("ZETA_ZONE").unwrap_or_default()).await?;
```

It returns how many live nodes it found in that zone. The list is taken
at that moment, so call it again after nodes join or leave. With an
empty zone, or no live node in it, reads go to any node. Strong reads
always go to the leader.

### The one anomaly across ranges

Within one range, Zeta behaves as if every operation happened one at a
time, in real-time order. Across ranges there is one permitted
exception. If two transactions touch different ranges, and neither
reads or checks anything the other writes, then a read running at the
same time as both may see the later one without the earlier one. A read
that starts after both were acknowledged sees both.

If the order matters to you, make the second transaction check a
record the first one wrote (an `Exists` or `VersionIs` condition). That
ties them together, and the anomaly cannot happen.

## Retries, sessions and unknown outcomes

Networks lose messages. When a write is sent and no answer comes back,
the write may have been applied or not, and blindly sending it again
could apply it twice: two orders, or an `add` counted twice.

The client handles this for you within a call. Each `Client` opens a
session with the cluster, and every write and transaction it sends
carries the session's id and a sequence number. The server remembers
the answer to each recent request in the session. When the client
sends the same request again after losing the answer, the server
recognises it and returns the remembered answer instead of applying it
a second time.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Range leader
    C->>L: write, session S, sequence 7
    Note over L: applies it, remembers the reply for (S, 7)
    L--xC: reply lost
    C->>L: same write again, session S, sequence 7
    Note over L: (S, 7) already done
    L->>C: the remembered reply
```

So failovers, redirects and lost answers inside the deadline never reach
your code, and each write takes effect exactly once. Transactions across
ranges (keyspaces that live in different ranges) are the exception for
now: the server does not remember their answers, so the client does not
send one again once it may have run. The same goes for one that names a
keyspace whose range the client cannot find out. If its answer is lost,
in a failover for example, you get `UnknownOutcome` at once. What can
reach your code:

- `UnknownOutcome` on a write: it was sent and no answer came, or a
  retry met a node with a lower limit on the size of values or requests,
  so it may or may not have been applied.
- Any other error on a single write or a transaction: it was not
  applied. With `DeadlineExceeded` and `Unavailable`, no attempt ran,
  and you can simply try again.

`load`, `delete_range` and `delete_prefix` make many writes, so after any
error some may have been applied. A range delete can simply be called
again.

After an `UnknownOutcome`, your own retry is a new request, which the
server cannot match to the old one. Make it safe with a condition: an
insert with `NotExists` fails harmlessly if the first attempt landed,
and an update with `VersionIs` does the same. Or read the record to find
out. A `set_ttl` can simply be sent again. Be careful with `add` here,
which is not naturally repeatable: read the record, or put the add in a
transaction with a condition that only the first attempt could satisfy.

## Change feeds

A change feed lets another system hold the same data as Zeta: a cache,
a search index, an analytics copy, a downstream service. You subscribe
to one or more keyspaces and receive, first, the state of every record
that exists, and then every change after that.

Each event carries a record's latest state, not a diff: the whole
record, or `None` once it is deleted. You apply an event by setting
your copy of that record to that state. Several quick changes to one
record between two watermarks may arrive as one event with the final
state.

```rust
let mut sub = db
    .subscribe(&["orders", "stock"], Bound::Unbounded, Bound::Unbounded,
               SubscribeFrom::Beginning)
    .await?;
loop {
    match sub.next().await {
        Ok(Event::Change { keyspace, pk, record, .. }) => match record {
            Some(r) => my_store.upsert(&keyspace, &pk, &r),
            None => my_store.delete(&keyspace, &pk),
        },
        Ok(Event::Watermark { ts, cursor }) => {
            // my_store now matches Zeta exactly as of ts.
            my_store.commit_with_cursor(&cursor);
        }
        Err(Error::CursorExpired) => {
            my_store.clear();
            sub = db.subscribe(&["orders", "stock"], Bound::Unbounded, Bound::Unbounded,
                               SubscribeFrom::Beginning).await?;
        }
        // next() resumes where it was.
        Err(Error::Unavailable(_) | Error::DeadlineExceeded | Error::Overloaded { .. }
            | Error::SnapshotExpired) => continue,
        Err(e) => return Err(e), // a bad request: the keyspace, the cursor
    }
}
```

(`my_store` stands for your own system.)

```mermaid
flowchart TD
    Start["subscribe: from Beginning,<br/>or from your saved cursor"] --> Next["sub.next()"]
    Next -- "Change" --> Apply["set the record to its new state<br/>(or delete it)"]
    Apply --> Next
    Next -- "Watermark" --> Save["your copy is exact as of ts:<br/>save the cursor with it"]
    Save --> Next
    Next -- "Unavailable, DeadlineExceeded,<br/>Overloaded or SnapshotExpired" --> Next
    Next -- "CursorExpired" --> Reset["clear your copy,<br/>subscribe from Beginning"]
    Reset --> Next
```

### Watermarks

From time to time a `Watermark { ts, cursor }` arrives. Once you have
applied every event before it, your copy holds the subscribed keyspaces
exactly as they were at timestamp `ts`, consistent across all of them,
even when a transaction wrote to several. Between watermarks your copy
may be part way through a change; at a watermark it is exact.

The delete of an [expired record](#records-that-expire) arrives some time
after its expiry. Until then your copy still holds the record. If that
matters, leave out the records whose `expires_at_ms` is at or before the
watermark's time in milliseconds, which is `ts >> 16`.

A change of a record's time to live arrives as a `Change` with the
version you already have and a new `expires_at_ms`. So do not skip a
change because its version is not new.

With `SubscribeFrom::Beginning`, the full current state arrives before
the first watermark. Until it arrives, your copy is incomplete.

### Where to start

| `SubscribeFrom` | Delivers |
|---|---|
| `Beginning` | Every live record, then every change. For building a copy from nothing. |
| `Now` | Only changes from now on. A watermark comes at once, marking the start; you hold nothing yet. |
| `Timestamp(ts)` | Every record whose state changed after `ts`, at its latest state, then every change. |
| `Cursor(bytes)` | Picks up just after the event or watermark that gave the cursor. |

`start` and `end` narrow the feed to a range of primary keys, with the
same prefix rules as a scan. To follow one tenant:

```rust
let t = tuple![42u64];
let sub = db.subscribe(&["orders"], Bound::Included(t.clone()), Bound::Included(t),
                       SubscribeFrom::Now).await?;
```

### Resuming after a restart

Every event has a cursor (`event.cursor()`). Store it together with
what the events built, in one transaction of your own store; saving it
at each watermark is the simplest. On restart, subscribe with
`SubscribeFrom::Cursor(saved)`, the same keyspaces and the same key
bounds. A cursor does not record the bounds, and other bounds would
miss what the first ones left out.

Delivery is at least once: after a resume, you may see some events
again. That is harmless when you apply events as "set this record to
this state", which is why events carry state and not diffs.

### Errors and expiry

- `next()` waits out overload by itself, for up to the client's timeout.
  After `Overloaded`, `Unavailable`, `DeadlineExceeded` or
  `SnapshotExpired`, call it again: the subscription is still where it
  was.
- Other errors are permanent: a keyspace that does not exist or keeps
  no change feed (`InvalidArgument`), or a cursor taken for other
  keyspaces.
- Deletions are remembered for a day by default (the operator can set
  another time, or a size). A consumer that falls
  further behind than that gets `CursorExpired`: it can no longer learn
  which records were deleted, so it must clear its copy and start again
  from `Beginning`.

### What it costs

The server keeps no state per subscriber. The client reads the feed a
page at a time from any replica and polls, waiting up to 200 ms between
polls while nothing changes, so a change arrives within about that
time. For full control, `db.changes(&ChangesRequest)` reads one page of
one keyspace's feed directly; `subscribe` is built on it.

## Bulk operations

Many operations in one call save round trips. None of them is atomic
as a whole; use a transaction for that.

```rust
// Any number of records of one keyspace, all at one snapshot, in the order
// asked; None where a record is missing. Uses the handle's read mode.
let users = db.get_many("users", &[tuple![1u64], tuple![2u64]]).await?;

// Any number of single writes, in any keyspaces, each with its own result.
let results = db.write_many(&ops).await?;
for r in results {
    r?; // a failed condition fails that write alone
}

// Any number of writes: batches of 1000, a few at once.
let written = db.load(rows.into_iter().map(|r| WriteOp::Put { /* ... */ })).await?;

// Every order of tenant 42.
let deleted = db.delete_prefix("orders", &tuple![42u64]).await?;
```

- `write_many` returns `Ok` with one `Result` per write, each with the
  meaning it has for a single write. The outer error is for a call that
  sent no write (no node to ask where a keyspace is).
  Each write in a batch is applied at most once, like a single write,
  even when the client sends the batch again. The writes run in no
  particular order, not even two of the same record. A batch may be of
  any size: the client splits it into several requests, which share the
  call's deadline. For very many writes use `load`, whose batches have a
  deadline each.
- `get_many` asks for 1000 records at a time, each time with the handle's
  timeout. All come from the first answer's snapshot, so one that takes
  longer than the history is kept (30 seconds by default) fails with
  `SnapshotExpired`.
- `load` stops at the first write that fails and returns its error. The
  writes before it, and some after it, may have been applied. On
  success it returns how many it wrote. Loaded records go through the
  same path as any write: indexes and change feeds see them as usual.
- `delete_range(keyspace, start, end)` takes the bounds of a scan;
  `delete_prefix` is the prefix case. They delete in steps of up to
  1000 records, so other writes are not held up, and return how many
  they deleted (too few if a step had to be tried again). Neither is
  atomic: a record written into the range while it runs may survive, and
  a reader may see part of the deletion.

## Managing nodes

| Call | What it does |
|---|---|
| `db.nodes()` | Lists the cluster's nodes: `slot`, `addr`, `zone`, and whether each is `removed`, a `member` and `live`. |
| `db.remove_nodes(&[slot])` | Takes nodes out for good. Their copies of the data move elsewhere, one change at a time. Refused if the nodes left would not hold a live majority. |
| `db.admit_nodes(&[slot])` | Lets removed nodes back in. They return with empty data, as new replicas. |
| `db.evacuate_zone(zone)` | Removes every node of a zone. |

Each returns the list of nodes after the change. A change is not sent
again once it may have been made: if its answer is lost, it fails with
`UnknownOutcome`, and `db.nodes()` shows what happened. The `zeta` command
does the same from a shell; see [running a Zeta cluster](cluster.md).

## Errors

Every call returns `Result<_, zeta_core::Error>`. The errors fall into
a few groups:

| Error | Meaning | What to do |
|---|---|---|
| `ConditionFailed { current_version }` | A condition did not hold. Nothing changed. | Application logic: read again and retry, or report a conflict. |
| `UniqueViolation { index }` | The write would give a second record the same key in a unique index. Nothing changed. | Application logic, e.g. "email already taken". |
| `OutOfRange { value }` | An `add` would leave its bounds. Carries the value before it. Nothing changed. | Application logic, e.g. "out of stock". |
| `NotFound` | `AddKeys`, `RemoveKeys` or `SetTtl` on a record that does not exist, or has expired. | Application logic. |
| `KeyspaceNotFound`, `IndexNotFound` | No keyspace or index of that name. | Create it, or fix the name. |
| `InvalidArgument`, `LimitExceeded(name)` | A malformed request, or one over a [limit](#limits), named in the error. | Fix the request. |
| `AlreadyExists` | A keyspace or index of that name exists with another definition. | Fix the schema. |
| `Overloaded { retry_after_ms }` | The node is shedding load; the request did not run. A node with too many requests in hand, or too many client connections, gives no `retry_after_ms`; pacing does. | Back off, for `retry_after_ms` if given, and retry. |
| `DeadlineExceeded` | The deadline passed. For a write, it was not applied. | Retry, perhaps with a longer deadline. |
| `Unavailable` | The cluster could not be reached in time. For a write, it was not applied. | Retry. |
| `UnknownOutcome` | A write was sent and no answer came: it may or may not have been applied. | See [unknown outcomes](#retries-sessions-and-unknown-outcomes): read to find out, or retry with a condition. |
| `Conflict` | A cross-range transaction gave way to another one and did nothing. Rare. | Retry; it is safe. |
| `SnapshotExpired` | A scan continued after sitting idle over a minute, after an hour in all (both by default), or on another node, or an `AsOf` read further back than history is kept. | Start the scan again; read at a later timestamp. |
| `CursorExpired` | A change feed cursor older than the deletions kept. | Clear the copy and subscribe from `Beginning`. |
| `Storage`, `Corruption` | A fault on the server. | Report it; the cluster should fail over. |

The first four are answers, not failures: the database did what you
asked and said no. Failovers, redirects, expired sessions and lost
answers within the deadline are handled by the client and never reach
your code. Overload does reach it: the client sends an overloaded
request again only when it is a write that may already have run, to
learn its outcome, one of a batch's writes, or a subscription's.

## Limits

Requests over a limit fail with `LimitExceeded`, naming the limit;
nothing is ever truncated.

| Limit | Value |
|---|---|
| Key size, primary or index, once encoded | 65,535 bytes |
| Value size, written or compared | 1 MiB; the operator can set it, up to 1000 MiB ([`--max-value-size`](cluster.md)) |
| One write, or one transaction with everything in it | 10 MiB (`request size`); if values may be over 4 MiB, twice their maximum size and 2 MiB |
| Indexes per keyspace | 65,535 |
| Index keys per record, all indexes together | 65,535, and 256 MiB, each counted with its index's name and the primary key |
| Conditions and operations in a transaction | as many as fit in a request; it may write 512 MiB besides the values it carries, and read 2 GiB |
| Keyspace and index names | 65,535 bytes |
| Client connections per node (a client keeps one to each) | 4096; the operator can set it |

Most of these are what the storage format can hold, not advice. Every key
is stored again in each index entry of its record, and a write to a record
writes all its index keys again, so short keys and few of them are faster.
Keys over 4 KiB also cost each node about their own size in memory.
`add_keys`, `remove_keys` and `set_ttl` write the whole record again, value
included, so a transaction can do only so many of them on large records: past
that it is aborted, with `LimitExceeded` (`transaction size`) for the
operation it got to.
