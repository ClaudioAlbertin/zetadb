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
- [Managing the cluster](#managing-the-cluster)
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
use zeta_client::{Client, Error, index_key, key};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let db = Client::connect(["127.0.0.1:7400"]).await?;

    // Safe to run on every start: an identical keyspace already there is fine.
    db.create_keyspace("users").unique_index("email").await?;

    let version = db
        .put("users", key![1], r#"{"name":"Alice"}"#)
        .index_key("email", key!["alice@example.com"])
        .await?;
    println!("stored at version {version}");

    let user = db.get("users", index_key("email", key!["alice@example.com"])).await?;
    if let Some(user) = user {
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

The client is async and runs on Tokio. It is not on crates.io yet; take it from
its repository. Building it needs Rust 1.100 or later, and `protoc`.

```toml
[dependencies]
zeta-client = { git = "https://github.com/ClaudioAlbertin/zetadb" }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
uuid = { version = "1", features = ["v7"] } # Only for UUIDs in keys.
```

Every type and method is described in the API reference, which Cargo builds
from the source, in your project or in this repository:

```bash
cargo doc -p zeta-client --no-deps --open
```

Everything an application needs is in `zeta_client`. The snippets below leave
out their imports. Between them they use:

```rust
use std::time::{Duration, SystemTime};
use zeta_client::{BatchOutcome, Client, Component, Condition, Error, Event, Op, ReadMode, Record,
                  SubscribeFrom, Timestamp, TxnPart, index_key, index_prefix, key};
```

Reads and writes are builders: their options are methods, and awaiting one runs
it. A builder that is never awaited does nothing, and the compiler warns about
it.

## The data model

### Records

A record has four parts, and may have an expiry:

```text
keyspace "users"
┌──────────────┬────────────────────────┬─────────┬───────────────────────────────────┐
│ primary key  │ value (bytes)          │ version │ index keys                        │
├──────────────┼────────────────────────┼─────────┼───────────────────────────────────┤
│ (1)          │ {"name":"Alice"}       │ 3       │ email: ("alice@example.com")      │
│ (2)          │ {"name":"Bob"}         │ 1       │ email: ("bob@example.com")        │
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
- The index keys are additional keys of the record, each under the name of an
  index. A record can have several in the same index, for example one per tag.
- The expiry, if you gave the record a time to live, is when it is gone
  (see [Records that expire](#records-that-expire)).

A read returns a `Record` with these fields: `pk`, `value`, `version`,
`index_keys` and `expires_at`.

### Keys are tuples

Every key, primary or secondary, is a tuple of one or more typed
components. You build one with the `key!` macro; its type is `Tuple`:

```rust
let user  = key![1];                       // one i64
let order = key![42, 1001];                // tenant 42, order 1001
let email = key!["alice@example.com"];     // one string
let mixed = key!["eu-west", 5u64, true, 2.5, b"raw".as_slice()];
```

The component types are `u64`, `i64`, `f64`, `bool`, strings, bytes,
UUIDs, timestamps and null. The macro converts `u64`, `u32`, `i64`,
`i32`, `f64`, `bool`, `&str`, `String`, `Vec<u8>`, `&[u8]` and
`uuid::Uuid`. For the other two, write the `Component` yourself:

```rust
let k = key![customer_id, Component::Timestamp(micros_since_epoch)]; // customer_id: uuid::Uuid
let n = key![Component::Null];
```

UUIDs sort by their bytes. A version 7 UUID starts with its creation
time, so keys made of them sort oldest first, which makes "newest first"
a reverse scan.

Types are part of the key. A plain `1` is an `i32`, which becomes an `i64`, so
`key![1]` and `key![1u64]` are two different keys.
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
sits together, so `key![tenant, order_id]` keeps each tenant's orders
in one contiguous run, in order, and one scan can fetch them. When you
design a key, put first what you will look up by, and then what you
will range over: `(tenant, created_at)` lets you ask for "tenant 42's
orders from last week", while `(created_at, tenant)` does not.

### Secondary indexes

A record has one primary key, and any number of additional keys, each under a
name: `email` = `ada@example.com`, `status` = `open`. Such a name, with its
keys, is an index: another sorted order over the same records. The name says
what the keys are, and keeps apart keys that look alike but mean different
things. A keyspace can have any number of indexes, up
to the format's 65,519, and each adds to the cost of a write.

- A unique index allows each key once in the whole keyspace, such as an
  email address. A write that would give a second record the same key
  fails with `UniqueViolation`. `get` finds a record by a key in a
  unique index.
- A non-unique index allows any number of records per key, such as
  "orders by user". Its entries sort by index key, then by primary key.
  You read it with a scan.

Because Zeta never looks inside values, it cannot work out index keys
for you. Your application states them, in the same write as the value:

```rust
db.put("orders", key![42, 1001], order_json)
    .index_key("user", key![7])
    .index_key("status", key!["open", 1001])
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
    subgraph user["index user (non-unique)"]
        E1["(7) → (42, 1001)"]
        E2["(7) → (42, 1002)"]
    end
    E1 --> R1
    E2 --> R2
```

## Connecting

```rust
let db = Client::connect(["10.0.0.1:7400", "10.0.0.2:7400"]).await?;
```

The seeds are any of the cluster's nodes, by address or host name; one
reachable seed is enough.

On Kubernetes, the chart's client Service is enough:
`<release>-zeta.<namespace>.svc:7400`, or `<release>.<namespace>.svc:7400`
if the release's name contains "zeta". For now the client must run in
the same Kubernetes namespace as the cluster: nodes tell it where each
group's leader is by the pods' short names, which resolve only there.

Behind the handle, the client:

- keeps one multiplexed connection per node, shared by every clone of
  the `Client`, so clone it freely across tasks instead of connecting
  again;
- sends each request to the node that leads the part of the cluster
  (the group) holding its keyspace, and follows the cluster through
  failovers by itself;
- gives a node up once that owes it an answer and has been silent for about a
  second, as when its machine is gone, and goes on with the others. A node that
  merely takes long still says that it is there;
- retries reads, and retries writes safely, so that a retry after a lost
  answer is never applied twice; what cannot be sent again safely is not
  (see [Retries](#retries-sessions-and-unknown-outcomes)).

Every call has a deadline, 5 seconds unless you choose another. The
deadline covers the whole call, retries included:

```rust
let user = db.get("users", key![1]).timeout(Duration::from_millis(500)).await?; // this call
let quick = db.with_timeout(Duration::from_millis(500)); // every call of this handle
```

Every call takes `timeout`, except scans, subscriptions and the calls of
`admin()`, which use their handle's. It limits the call as a whole. With a
handle's timeout, `get_many`, `delete_range` and the reads of a batch have it
for each request: see [bulk operations](#bulk-operations).

`with_timeout`, `with_read_mode`, `with_zone`, `with_region` and `with_trace` return new handles
that share the original's connections and session; they are cheap.

`with_trace` makes requests part of a trace of the application's. If it is
sampled and the cluster [exports traces](cluster.md#traces), each request appears
in it, with what it spent its time on. With `--log-level debug`, the nodes that a
slow request ran on also log where its time went, with the trace's id (see
[Logs](cluster.md#logs)).
With OpenTelemetry, for example:

```rust
let of = span.span_context();
let traced = db.with_trace(TraceContext {
    trace_id: of.trace_id().to_bytes(),
    span_id: of.span_id().to_bytes(),
    sampled: of.is_sampled(),
});
```

## Keyspaces and indexes

```rust
db.create_keyspace("users").unique_index("email").await?;
db.create_keyspace("orders").index("user").await?;
db.create_keyspace("stock").await?; // no indexes
```

In a `unique_index` only one record can have a key, so the key finds that
record. In an `index` any number can.

Creating a keyspace that already exists with the same definition
succeeds, so an application can simply create what it needs at startup.
One with a different definition (other indexes, or another change feed
choice) fails with `AlreadyExists`.

`create_index` adds an index to an existing keyspace:

```rust
db.create_index("orders", "status").await?; // .unique() before .await for a unique one
```

Repeating it is fine, but it changes the keyspace's definition: the
`create_keyspace` above now fails with `AlreadyExists`, as it names other
indexes. When a new version of your application needs another index, let it
add that index first, and then create the keyspace with all of them, the
new one last (the order counts). That works on a new database and on an
old one, however often it runs:

```rust
match db.create_index("orders", "status").await {
    Ok(()) | Err(Error::KeyspaceNotFound(_)) => {} // a new database: created below
    Err(e) => return Err(e),
}
db.create_keyspace("orders").index("user").index("status").await?;
```

A new index starts empty. Records already in the keyspace are not in it
until you give them keys in it, with `add_index_keys` (below). This is quick,
since it changes no value, and you can do it in the background with
batches.

Each keyspace keeps a change feed unless created without one. A feed
costs each write about as much as one more index; a keyspace that
nobody will subscribe to can skip it:

```rust
db.create_keyspace("sessions").change_feed(false).await?;
```

Without `change_feed`, the cluster's default decides, which is on. The choice
is fixed when the keyspace is created.

In a cluster over several regions, a keyspace that is mostly used in one of them can be led
there, so that its reads and writes are fast from there:

```rust
db.create_keyspace("orders_us").home("us-east-1").await?;
```

This needs a group whose home begins with that region, which an operator sets up
([regions](cluster.md#regions)), and fails with `InvalidArgument` without one. Leave `home` out and the
keyspace is led where the cluster's operator wants most to be. It says nothing about a
keyspace that exists already. A transaction over keyspaces with different homes has to wait
for both regions.

## Writing

Every write is atomic: the record and all its index entries change
together, or nothing changes.

```rust
let v = db
    .insert("users", key![1], ada)
    .index_key("email", key!["ada@example.com"])
    .index_key("status", key!["active"])
    .await?;
let v = db.update("users", key![1], renamed).if_version(v).await?;
db.put("sessions", key![token], data).ttl(Duration::from_secs(3600)).await?;
let existed = db.delete("users", key![1]).await?;
```

| Call | The record exists | It does not | Index keys |
|---|---|---|---|
| `put` | It is replaced whole. | It is created. | Those given, **no others**. |
| `insert` | `Error::AlreadyExists` | It is created. | Those given. |
| `update` | Its value is replaced. | `Error::NotFound` | They stay. |

All three return the record's new version. The record then expires after the
`ttl` given, or never if there is none, even if it would have before.
`delete` removes the record and all its index entries, and returns whether
there was one.

The other writes change a part of a record:

| Call | What it does | Returns |
|---|---|---|
| `increment` | Adds to a value that holds a number (see [Atomic increment](#atomic-increment)). | the sum |
| `add_index_keys`, `remove_index_keys` | Add or remove index keys of an existing record, without touching its value. | its new version |
| `set_ttl` | Changes when an existing record expires, and nothing else (see [Records that expire](#records-that-expire)). | its version, which stays |

The last three fail with `NotFound` if the record does not exist.

```rust
// Make Ada findable by a second address, without rewriting her value.
db.add_index_keys("users", key![1]).index_key("email", key!["ada@work.example"]).await?;
```

A write has only the options that mean something for it; others do not
compile:

| Option | For |
|---|---|
| `index_key(index, key)`, once per key | `put`, `insert`, `add_index_keys`, `remove_index_keys` |
| `ttl(duration)` | `put`, `insert`, `update`, `increment` |
| `if_version(v)`, `if_value(bytes)` | all but `insert` |
| `min(n)`, `max(n)`, `if_exists()`, `if_not_exists()` | `increment` |

### Conditions: insert-only and compare-and-set

`insert` creates a record without overwriting one, and `update` changes one
without creating it. Two more conditions, checked against the record as it is
when the write applies, make a write depend on what the record holds:

| Condition | Holds when |
|---|---|
| `if_version(v)` | The record exists and its version is still `v`. |
| `if_value(v)` | The record exists and its whole value is `v`, byte for byte. Use it when you know the value to expect, and need no read first. |

If the condition does not hold, nothing is written and the call returns
`Error::ConditionFailed { current_version }`, with the record's version
now (`None` if it does not exist). A write takes one condition: the last one
it is given.

Reading a record, then writing it back on condition that its version
has not moved, is a compare-and-set. It is how you update a record
safely when several clients may change it at once, with no locks:

```rust
while let Some(user) = db.get("users", key![1]).await? {
    let renamed = rename(&user.value); // your own logic
    match db.update("users", key![1], renamed).if_version(user.version).await {
        Ok(_) => break,
        Err(Error::ConditionFailed { .. }) => continue, // someone else wrote first: read again
        Err(e) => return Err(e),
    }
}
```

When you know what the value should be, `if_value` saves the read:

```rust
// Mark the order paid, only if it is still open.
db.update("order_status", key![1001], "paid").if_value("open").await?;
```

It asks what the value is now, not whether it changed: a value that was
changed and changed back passes, as it would not with `if_version`.

### Atomic increment

Counters, balances and stock levels change often and from many clients
at once. A compare-and-set loop on such a record keeps losing races.
`increment` avoids the read entirely: the server adds to the number in place.

```rust
db.increment("stock", key!["widget"], 10).await?;
let left = db.increment("stock", key!["widget"], -3).min(0).await?;
println!("widgets left: {left}"); // 7
```

- The value must be a signed 64-bit integer stored as eight bytes,
  little-endian. `encode_number(n)` and `decode_number(&bytes)` convert
  for you; `db.put(ks, pk, encode_number(100))` sets a number outright.
- A missing record counts as zero, so the first increment creates it (with
  no index keys).
- `min` and `max` are optional inclusive bounds. If the result would
  fall outside them, the increment fails with `Error::OutOfRange { value }`,
  carrying the value it found, and changes nothing. `min(0)` is how you keep stock or a balance from going negative.
- An increment of a value that is not eight bytes fails with
  `Error::InvalidArgument`, and changes nothing.

Keep a number in a record of its own, for example
`key![account, "balance"]`, beside the records that describe it.

### Records that expire

Give a record a time to live and it is gone once that has passed.
Sessions, locks, caches and idempotency keys need no cleanup job then.

```rust
db.put("sessions", key!["s-81f2"], session_json).ttl(Duration::from_secs(1800)).await?;

if let Some(s) = db.get("sessions", key!["s-81f2"]).await? {
    println!("until {:?}", s.expires_at); // Some(SystemTime); None: never
}
```

The time counts from now, to the millisecond. One under a millisecond is
refused, so that a time that was computed and has run out does not go
unnoticed.

- **Gone means gone.** From its expiry on, no read, scan or index lookup
  returns the record, its unique keys are free, a condition such as
  `NotExists` holds again, and an increment starts from zero.
- **Timing.** The time is the cluster's: that of the leader's clock for a
  strong read or a write, which is as exact as the nodes' clocks agree.
  A read that is not strong goes by the time of the snapshot it reads, so
  one that is two seconds old can return a record that expired a second
  ago. A read under way when the record expires may still return it, and
  so may the later pages of a scan that began before.
- **Cost.** Expiries cost reads nothing that we could measure, with one
  exception: a strong read that comes upon a record which expired since
  the last write to its group, at most about a second ago, takes as long
  as a write. So may the first page of a scan.
- **The deletion follows.** The space is freed, and change feeds report a
  delete, some time later: normally within a second or so, longer if a
  great many records expire at once.
- **Changing it.** `set_ttl` changes when a record expires without
  sending its value again. The time counts from now, and may end sooner
  than before:

  ```rust
  // Keep the session for another half hour.
  db.set_ttl("sessions", key!["s-81f2"], Duration::from_secs(1800)).await?;
  // Keep it for good.
  db.set_ttl("sessions", key!["s-81f2"], None).await?;
  ```

  A record that is missing or has expired is `NotFound`: nothing brings
  it back. The version stays as it is, so extending a record's life fails
  nobody's `if_version`, and such a condition does not notice it
  either. On disk the whole record is written
  again, so extend a large record's life now and then rather than on
  every use.
- **Writing the value sets the expiry anew.** A `put` or `update` without a
  time to live makes the record permanent. Changes to index keys leave the
  expiry alone.
- **An increment starts a window.** With `ttl`, one that creates the
  record sets its expiry, and later ones do not extend it. That is a
  counter per time window, as for limiting requests:

```rust
// At most 100 requests a minute: fails with OutOfRange past that.
db.increment("limits", key!["user-7"], 1)
    .max(100)
    .ttl(Duration::from_secs(60))
    .await?;
```

- **Locks.** An `insert` with a time to live is a lock that
  frees itself if its holder dies. Count the time from before you sent
  the write, and stop work before it runs out. To keep the lock longer,
  use `set_ttl`, and to release it `delete`, each with `if_version` and the
  version that is yours.

## Reading

### By key

```rust
let user: Option<Record> = db.get("users", key![1]).await?;
let same = db.get("users", index_key("email", key!["ada@example.com"])).await?;
```

A missing record is `Ok(None)`, not an error. An `index_key` must be of a
unique index; for a non-unique one it fails with `InvalidArgument`. For
those, and for anything else that may match several records, scan.

### Scans

A scan returns records in key order, either by primary key or through
an index, all from one snapshot. This reads user 7's orders:

```rust
let mut orders = db.scan("orders").index_prefix("user", key![7]);
while let Some(item) = orders.next().await? {
    // item.key: the key that matched (here the index key)
    // item.record: the whole record, with its primary key in item.record.pk
}
```

What to scan is one of these; with none of them, it is the whole keyspace:

| | Scans |
|---|---|
| `key_prefix(key![42])` | primary keys that begin with these components |
| `key_range(start..end)` | primary keys within a range |
| `index_prefix("status", key!["open"])` | keys of that index that begin with these components |
| `index_range("status", start..end)` | keys of that index within a range |

A prefix is made of whole components: `key!["open"]` is a prefix of
`key!["open", 7]`, but not of `key!["opened"]`. A range is any of Rust's, such
as `a..b`, `a..=b`, `a..`, or a pair of `Bound`s. `reverse()` goes from the
last key to the first, and `limit(n)` ends the scan after `n` records:

```rust
// Tenant 42's orders numbered 1000 up to, but not including, 2000: the last 50.
let orders = db.scan("orders").key_range(key![42, 1000]..key![42, 2000]).reverse().limit(50);
```

A **filter** leaves out records that are not in a second span as well:

```rust
// User 7's open orders, the last first.
let orders = db
    .scan("orders")
    .index_prefix("user", key![7])
    .filter(index_prefix("status", key!["open"]))
    .reverse();
```

`index_prefix`, `index_range`, `key_prefix` and `key_range` name the span, as
above. A record passes if scanning that span would return it. If it has several
keys in the index, such as one for each tag, one of them is enough.

| | Keeps the records |
|---|---|
| `filter(a)` | in `a` |
| `filter(a).filter(b)` | in both |
| `filter_any([a, b])` | in at least one of them |
| `filter_not(a)` | not in `a` |

Zeta does not look into values, so what you filter on must be in a key. The
scan's own span alone decides the order, and how much is read: the scan above
visits all of user 7's orders, open or not. That is fine if many of them are
open. If few are, give the orders an index on both, `key![user, status]`, and
scan its prefix. `limit` counts the records you get, not those visited.

A web page that shows "the next 50" cannot keep a scan between requests. For
that, `page` returns one page, with a cursor to send along and continue from:

```rust
let orders = db.scan("orders").key_prefix(key![42]).limit(50);
let first = orders.page(None).await?;
let next = orders.page(first.cursor).await?;
```

A `cursor` of `None` says that there is no more. `cursor.as_bytes()` gives the
bytes to store, and `ScanCursor::from(bytes)` takes them back. The scan that
continues must ask for the same as the one that began.

Bounds can be shorter than the keys they bound, and then they act on
prefixes:

| Bound | Admits |
|---|---|
| from `Included(t)`: `t..` | every key at or after `t`, including keys that extend `t` |
| from `Excluded(t)` | every key after `t` and after all keys that extend `t` |
| to `Included(t)`: `..=t` | every key at or before `t`, and every key that extends `t` |
| to `Excluded(t)`: `..t` | every key before `t` (so no key that extends `t`) |
| `Unbounded`: `..` | no limit on that side |

So `key![42]..=key![42]` is "everything that starts with 42", which is exactly
what `key_prefix(key![42])` means.

A few details:

- `next` fetches records a page at a time, as they are asked for. After an
  error it can be called again, and goes on where it was. The client's timeout
  is for each fetch, not for the scan.
- A page from `page` holds `limit` records, 100 if unset, and fewer only if it
  is the last.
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
  start it again from the beginning. So may one that is not strong if a load
  balancer sends its pages to different nodes and it takes longer than the
  history is kept (30 seconds by default). The operator can change both times
  ([settings](cluster.md)).

## Transactions

A single write is already atomic. Reach for a transaction when several
records must change together: an order placed and stock taken, money
moved between two accounts, a record and a lookup record kept in step.

A transaction is a list of requirements and a list of writes, sent as one
request. If every requirement holds, the writes are applied in order, all
together or not at all. It may span any keyspaces, including ones in
different groups.

```rust
let order = db
    .txn()
    .require("users", key![1], Condition::Exists)
    .op(Op::increment("stock", key!["widget"], -1).min(0))
    .op(Op::insert("orders", key![1, 1001], order_json).index_key("user", key![1]))
    .await;
match order {
    Ok(outcomes) => { /* one WriteOutcome per op, in order */ }
    Err(Error::Aborted(failed)) => {
        for f in failed {
            match f.part {
                TxnPart::Requirement(i) => println!("requirement {i} failed: {}", f.error),
                TxnPart::Op(i) => println!("operation {i} failed: {}", f.error),
            }
        }
    }
    Err(e) => return Err(e), // it did not get an answer: see Errors
}
```

- **`require`** names a record, by primary key or by an `index_key` in a unique
  index, and a `Condition` on it: `VersionIs(v)`, `ValueIs(bytes)`, `Exists` or
  `NotExists`. The transaction need not write that record.
- **`op`** takes any of the [writes](#writing), made with `Op` in place of `db`
  and with the same options. They are applied in the order they are added.

How it decides:

1. All requirements are checked first, against the state before the
   transaction. If any fails, the transaction aborts and lists every
   failed one, each as `ConditionFailed` with the record's current
   version.
2. Otherwise the operations run in order, each seeing the effects of
   those before it, each with its own condition. If one fails (its
   condition, a unique index, an increment out of bounds), the transaction
   aborts and names that operation and its error.
3. Otherwise everything is applied, and you get one outcome per
   operation.

An abort is an error, `Error::Aborted`, so that it cannot be missed: nothing
was applied, and it tells you why. A transaction of requirements alone is
allowed, and checks several records at one moment. An empty transaction
is refused.

Transactions are not interactive. You cannot read inside one and decide
what to write. Instead, read first, then send the transaction with
requirements saying that what you read has not changed, usually
`VersionIs` on each record you based a decision on. If one has changed,
the transaction aborts and you read again, as in the compare-and-set
loop above. A version does not cover the record's time to live. Nothing
is locked while your application thinks.

A requirement can also find its record by a key in a unique index:

```rust
// The email is still free.
.require("users", index_key("email", key!["ada@example.com"]), Condition::NotExists)
```

A transfer between two accounts needs no read at all: two increments, the
debit with `min(0)`. Concurrent transfers on the
same account then never conflict.

Cost: a transaction within one group costs about as much as a single
write. One across groups takes an extra round of messages between the
groups.
Keyspaces are placed in groups by the cluster; you choose at most the
[region](#keyspaces-and-indexes). A cluster has as
many groups as it was created with nodes unless told otherwise, so with three nodes
two keyspaces are often in different ones. An operator can bring them together
([running a Zeta cluster](cluster.md#routine-operations)).

## Read modes

By default every read is strong: it sees every write acknowledged
before it began, whoever wrote it. The leader of the record's group
serves it, or, for a scan, any node that holds the data. That is the safe choice, and the right one unless you
have a reason to change it.

Other modes let any replica answer. That spreads the load over all
copies of the data and lets a read be served nearby, at the cost of
possibly not seeing the very latest writes. Every mode returns a
consistent snapshot: never half of a transaction, never a mix of
moments.

| Mode | Guarantee | Good for |
|---|---|---|
| `ReadMode::Strong` (default) | Sees every write acknowledged before the read began. Serializable; within one group, linearizable. | Anything where a stale answer would be wrong: balances before a payment, uniqueness checks, "did my order go through". |
| `ReadMode::Session` | Sees this client's own writes, and never goes back in time from what this client already read. | A user's own pages after they edit something, where other users' latest writes can lag a moment. |
| `ReadMode::Bounded(d)` | A consistent snapshot no older than `d`. | Dashboards, listings, recommendations: data that may be a few seconds old. |
| `ReadMode::AsOf(ts)` | A consistent snapshot at exactly timestamp `ts`. | Reading several things at one past moment, or repeating a read exactly. |

You pick a mode per handle:

```rust
let session = db.with_read_mode(ReadMode::Session);
let user = session.get("users", key![1]).await?;

let relaxed = db.with_read_mode(ReadMode::Bounded(Duration::from_secs(5)));
let level = relaxed.get("stock", key!["widget"]).await?;
```

The mode applies to `get`, `scan` and `get_many`. Writes are
unaffected.

```mermaid
flowchart LR
    App["Your application"]
    Leader["Group leader"]
    Replica["A replica<br/>(in your zone or region, if the client knows it)"]
    App -- "Strong get" --> Leader
    App -- "Session, Bounded, AsOf, and all scans" --> Replica
    Replica -- "fresh enough: answers" --> App
    Replica -- "not fresh enough: passes it on" --> Leader
```

A read never fails because a replica is behind. If the replica it
reaches is not fresh enough, the read goes to the leader instead (or,
for `AsOf`, waits briefly), all within the call's deadline. For a scan it
first asks the leader what it is missing and catches up, which costs one
trip between nodes. A `get` therefore finds one record sooner than a scan
that is limited to it. Many short scans at once are not slower for it, but
one alone is: use `Session` for it where that suffices.

### Sessions and timestamps

"This client" in `Session` mode means the `Client` you connected and
every handle cloned from it: what any of them writes or reads, the
others' `Session` reads see. A separate `connect` call starts a
separate session. If two processes must see each other's writes, use
strong reads.

Each response carries the timestamp it was served at, and the client
tracks the latest one it has seen; `db.session_ts()` returns it. A scan
page reports its snapshot in `page.ts`, and a `get` or `get_many` returns its
own with `with_ts()`, also when there is no such record. Each can go into
`AsOf`, to read on at the same moment:

```rust
let (level, ts) = relaxed.get("stock", key!["widget"]).with_ts().await?;
let then = db.with_read_mode(ReadMode::AsOf(ts));
let price = then.get("prices", key!["widget"]).await?;
```

What was read is at most as old as `ts.time()` says, give or take the
difference between the clocks. A strong read has about the time at which it
ran, and so has a `Bounded` one that the leader had to serve. It can be up to 5 s earlier
if nothing that it could have seen changed in between. The reads of a
[batch](#bulk-operations) do not report theirs.

A `Timestamp` is a wall-clock time in milliseconds with a counter within the
millisecond: `Timestamp::at(system_time)` makes one of a `SystemTime`, and
`ts.time()` goes back. To store one, convert it to and from a `u64`. Recent
history is kept for about 30 seconds, unless the operator sets another time
([`--history`](cluster.md)); an `AsOf` read further back fails with `SnapshotExpired`.

<a id="reading-from-your-own-zone"></a>
### Reading from your own zone or region

Scans, and reads that are not strong, are spread over the live nodes that hold
the data. To send
them to those in the zone your application runs in instead, which is cheaper and
faster in most clouds, set the environment variable `ZETA_ZONE` to that zone.
The client reads it when it connects. Kubernetes 1.35 and later can fill it in, in
the manifest of your application:

```yaml
env:
  - name: ZETA_ZONE
    valueFrom:
      fieldRef:
        fieldPath: metadata.labels['topology.kubernetes.io/zone']
  - name: ZETA_REGION
    valueFrom:
      fieldRef:
        fieldPath: metadata.labels['topology.kubernetes.io/region']
```

`ZETA_REGION` counts in a cluster over several [regions](cluster.md#regions). The nodes also
use it to [report](cluster.md#routine-operations) which keyspaces are led far from where they are used. Such reads
then stay in your region while a node there has the data, though not in your zone. A
strong scan still asks the leader once up to where it has to read, but the records come from
nearby. If your region has no copy, or you leave it out, reads go to the region that the
group is led in. A transaction across groups that are led in several regions goes to the
leader in yours, if there is one, which saves a trip between regions.

Or name the zone in the code, which goes before the variable:

```rust
let db = db.with_zone("eu-west-1a").with_region("eu-west-1");
```

The client follows the cluster: while it sends such reads or transactions, it lists the nodes
again every 10 seconds, so a node that joins, leaves or fails is noticed
within about that time. If the nodes name no regions, reads go to any live node that
has the data while none in your zone does. Strong reads of single records
always go to the leader.

### The one anomaly across groups

Within one group, Zeta behaves as if every operation happened one at a
time, in real-time order. Across groups there is one permitted
exception. If two transactions touch different groups, and neither
reads or checks anything the other writes, then a read running at the
same time as both may see the later one without the earlier one. A read
that starts after both were acknowledged sees both.

If the order matters to you, make the second transaction check a
record the first one wrote (an `Exists` or `VersionIs` condition). That
ties them together, and the anomaly cannot happen.

## Retries, sessions and unknown outcomes

Networks lose messages. When a write is sent and no answer comes back,
the write may have been applied or not, and blindly sending it again
could apply it twice: two orders, or an increment counted twice.

The client handles this for you within a call. Each `Client` opens a
session for every keyspace it writes to, and every write and transaction it
sends carries a session's id and a sequence number. The server remembers
the answer to each recent request in the session. When the client
sends the same request again after losing the answer, the server
recognises it and returns the remembered answer instead of applying it
a second time.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Group leader
    C->>L: write, session S, sequence 7
    Note over L: applies it, remembers the reply for (S, 7)
    L--xC: reply lost
    C->>L: same write again, session S, sequence 7
    Note over L: (S, 7) already done
    L->>C: the remembered reply
```

So failovers, redirects and lost answers inside the deadline never reach
your code, and each write takes effect exactly once. That goes for
transactions on several keyspaces too, wherever those are. What can
reach your code:

- `UnknownOutcome` on a write: it was sent and no answer came, or a
  retry met a node with a lower limit on the size of keys, values or
  requests,
  so it may or may not have been applied.
- Any other error on a single write or a transaction: it was not
  applied. With `DeadlineExceeded` and `Unavailable`, no attempt ran,
  and you can simply try again.

`delete_range` deletes in steps, so after any error some records may be
gone. It can simply be called again. The writes of a `batch` each have their
own outcome.

After an `UnknownOutcome`, your own retry is a new request, which the
server cannot match to the old one. Make it safe with a condition: an
`insert` fails harmlessly if the first attempt landed,
and an `update` with `if_version` does the same. Or read the record to find
out. A `set_ttl` can simply be sent again. Be careful with `increment`
here, which is not naturally repeatable: read the record, or put it in a
transaction with a requirement that only the first attempt could satisfy.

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
let mut sub = db.subscribe(["orders", "stock"], SubscribeFrom::Beginning).await?;
loop {
    match sub.next().await {
        Ok(Event::Change(c)) => match c.record {
            Some(r) => my_store.upsert(&c.keyspace, &c.pk, &r),
            None => my_store.delete(&c.keyspace, &c.pk),
        },
        Ok(Event::Watermark(w)) => {
            // my_store now matches Zeta exactly as of w.ts.
            my_store.commit_with_cursor(w.cursor.as_bytes());
        }
        Err(Error::CursorExpired) => {
            my_store.clear();
            sub = db.subscribe(["orders", "stock"], SubscribeFrom::Beginning).await?;
        }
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
    Next -- "CursorExpired" --> Reset["clear your copy,<br/>subscribe from Beginning"]
    Reset --> Next
```

### Watermarks

From time to time a `Watermark` arrives, with a timestamp `ts`. Once you have
applied every event before it, your copy holds the subscribed keyspaces
exactly as they were at timestamp `ts`, consistent across all of them,
even when a transaction wrote to several. Between watermarks your copy
may be part way through a change; at a watermark it is exact.

The delete of an [expired record](#records-that-expire) arrives some time
after its expiry. Until then your copy still holds the record. If that
matters, leave out the records whose `expires_at` is at or before the
watermark's time, which is `w.ts.time()`.

A change of a record's time to live arrives as a `Change` with the
version you already have and a new `expires_at`. So do not skip a
change because its version is not new.

With `SubscribeFrom::Beginning`, the full current state arrives before
the first watermark. Until it arrives, your copy is incomplete.

### Where to start

| `SubscribeFrom` | Delivers |
|---|---|
| `Beginning` | Every live record, then every change. For building a copy from nothing. |
| `Now` | Only changes from now on. A watermark comes at once, marking the start; you hold nothing yet. |
| `Timestamp(ts)` | Every record whose state changed after `ts`, at its latest state, then every change. |
| `Cursor(cursor)` | Picks up just after the event or watermark that gave the cursor. |

`key_prefix` and `key_range` narrow the feed to some primary keys, with the
same rules as in a scan. To follow one tenant:

```rust
let sub = db.subscribe(["orders"], SubscribeFrom::Now).key_prefix(key![42]).await?;
```

### Resuming after a restart

Every event has a `cursor`, which is bytes that you can store:
`cursor.as_bytes()`, and back with `Cursor::from(bytes)`. Store it together with
what the events built, in one transaction of your own store; saving it
at each watermark is the simplest. On restart, subscribe with
`SubscribeFrom::Cursor(saved)`, the same keyspaces and the same primary
keys. With others, which would miss what the first left out, it fails with
`InvalidArgument`: subscribe to those from the beginning.

Delivery is at least once: after a resume, you may see some events
again. That is harmless when you apply events as "set this record to
this state", which is why events carry state and not diffs.

### Errors and expiry

- `next()` waits for an event however long it takes, also while no node can be
  reached or the servers are busy. To wait less, put it in
  `tokio::time::timeout`, as short as you like: ending it early loses no event.
  The request it waited for goes on, and the next call takes its answer. That
  request ends after the client's timeout, or when the `Subscription` is
  dropped.
- The errors it returns need you: a keyspace that does not exist or keeps
  no change feed (`InvalidArgument`), or a cursor taken for other
  keyspaces or primary keys.
- Deletions are remembered for a day by default (the operator can set
  another time, or a size). A consumer that falls
  further behind than that gets `CursorExpired`: it can no longer learn
  which records were deleted, so it must clear its copy and start again
  from `Beginning`.

### What it costs

The server keeps no state per subscriber. The client reads the feed a
page at a time from any replica.

- **One keyspace.** While nothing changes, the client has one request open,
  which the node answers as soon as there is a change, or after a second with
  a new watermark. A change arrives at once, or up to about 10 ms later if
  other keyspaces are busy. If too many requests wait at a node, the client
  asks every 200 ms instead.
- **Several keyspaces.** The client asks for each in turn. After a round in
  which nothing changed it pauses, for up to 200 ms, so a change arrives within
  about that time. It can take about a second if another of the keyspaces is in
  a group without writes, which says only once a second how far it is. If you
  need no watermarks across them, a subscription for each is quicker.

## Bulk operations

Many operations in one call save round trips. None of them is atomic
as a whole; use a [transaction](#transactions) for that:

| | Transaction | `batch` |
|---|---|---|
| Holds | writes, and conditions on other records | reads and writes |
| If one fails | Nothing is applied. | It fails alone. |
| Order | As given; each write sees those before it. | None. |
| Size | One request: 10 MiB, unless values may be larger. | Any. |
| Returns | One outcome for all | A result for each |

```rust
// Any number of records of one keyspace, all at one snapshot, in the order
// asked; None where a record is missing. Uses the handle's read mode.
let users = db.get_many("users", &[key![1], key![2]]).await?;

// Any number of independent operations, each with its own result.
let results = db
    .batch()
    .op(Op::get("users", key![42]))
    .op(Op::put("orders", key![42, 1], order))
    .op(Op::delete("carts", key![42]))
    .await;
for r in results {
    match r? { // an operation that failed did so alone
        BatchOutcome::Read(user) => {}       // an Option<Record>, as from `get`
        BatchOutcome::Write(outcome) => {}   // a WriteOutcome: the version, …
    }
}

// Every order of tenant 42.
let deleted = db.delete_range("orders").key_prefix(key![42]).await?;
```

The writes are those of a transaction: `Op::put(…)` and so on.
`batch().ops(list)` adds a whole list. To mix kinds in one list, turn each
into an `Op`, as in `Op::from(Op::delete("orders", key![1]))`, or into a
`BatchOp` if there are reads among them.

- The operations of a `batch` are independent: each does what it would do
  alone, and has its own result. The batch has no error of its own, so look
  at each. None waits for another or is sure to see its effect, not even one of
  the same record, and reads can see different moments: `get_many` reads as of
  one. A batch may be of any size. The client sends it in as few
  requests as it fits in, to all nodes concerned at once. The writes share the
  client's timeout, and each request that reads has it. To write more
  than can be written in that time, use several batches.
- `get_many` asks for 1000 records at a time, each time with the handle's
  timeout. All come from the first answer's snapshot, so one that takes
  longer than the history is kept (30 seconds by default) fails with
  `SnapshotExpired`.
- `delete_range(keyspace)` takes a `key_prefix` or `key_range`, as a scan
  does. It refuses to run without one, or with an empty prefix; to delete
  everything, use `key_range(..)`. It deletes in steps of up to
  1000 records, so other writes are not held up, and returns how many
  it deleted (too few if a step had to be tried again), also in the
  `DeleteError` it fails with. It is not
  atomic: a record written into the range while it runs may survive, and
  a reader may see part of the deletion.

## Managing the cluster

`db.admin()` manages the cluster rather than its data:

| Call | What it does |
|---|---|
| `nodes()` | Lists the cluster's nodes: `slot`, `addr`, `zone`, `region`, how many `replicas` each has, and whether it is `removed`, a `member` and `live`. |
| `remove_nodes(&[slot])` | Takes nodes out for good. Their replicas move to other nodes, one at a time; a node is out, and may be stopped, once it is no `member` any more. Refused if the nodes left would not hold a live majority of the cluster, or of the nodes that vote in the meta group. |
| `admit_nodes(&[slot])` | Takes a removal back. A node that was out already returns with empty data, as a new replica. |
| `evacuate_zone(zone)`, `evacuate_region(region)` | Removes every node of a zone, or of a region. |
| `region_risks()` | In a cluster over several regions, those whose loss would stop groups: each `region` with the `groups`, where 0 is the group that manages the cluster. Empty if there are none, or if a node with replicas did not say its region. |
| `replication_factor()` | On how many nodes each group is kept, or on all of them if there are fewer. |
| `set_replication_factor(n)` | Changes that. Returns once it is decided; the groups then get replicas, or give them up, one after the other. |
| `shards()` | Lists every `keyspace` with the `group` that has it, and the one it is `moving_to`, if any. |
| `shard_report()` | Says what the keyspaces are used for: what each group has to do, which `together` in transactions, which `moves` would help, and `from` which regions each is used. |
| `groups()` | In how many groups the keyspaces are, or are to be. |
| `set_groups(n)` | Changes that. Returns once it is decided: groups that are missing then begin, empty, and the keyspaces of those after the `n`th go to the others. |
| `homes()` | In which regions the groups are led: the `cluster`'s list, best first, and those of the `groups` that have one of their own. |
| `set_home(&[region])` | Changes the cluster's list, or with none, spreads leaders over all nodes. Returns once it is decided; leaders then go there. See [regions](cluster.md#regions). |
| `set_group_home(group, &[region])` | The same for one group, which with no region has the cluster's list again. |
| `move_shard(keyspace, group)` | Moves a keyspace to another group, and returns once it is there. The keyspace stays in use. If the deadline comes first, it fails with `UnknownOutcome`, and the move goes on; `shards()` shows where the keyspace is. When that helps, and how long it takes, is in [running a Zeta cluster](cluster.md#routine-operations). |

Those that change nodes return the list of nodes after the change. A change is not sent
again once it may have been made: if its answer is lost, it fails with
`UnknownOutcome`, and `nodes()` shows what happened. A move of a shard is sent again
until the deadline, since moving what is there already does nothing. The `zeta` command
does the same from a shell; see [running a Zeta cluster](cluster.md).

## Errors

Calls fail with `zeta_client::Error`. (`delete_range` has an error
of its own, which holds one; `?` turns it into it.) They fall into a few
groups:

| Error | Meaning | What to do |
|---|---|---|
| `ConditionFailed { current_version }` | A condition did not hold. Nothing changed. | Application logic: read again and retry, or report a conflict. |
| `UniqueViolation { index }` | The write would give a second record the same key in a unique index. Nothing changed. | Application logic, e.g. "email already taken". |
| `Aborted(failed)` | A transaction did nothing, because of the parts listed. | Look at each part's `error`. |
| `OutOfRange { value }` | An `increment` would leave its bounds. Carries the value before it. Nothing changed. | Application logic, e.g. "out of stock". |
| `NotFound` | `update`, `add_index_keys`, `remove_index_keys` or `set_ttl` on a record that does not exist, or has expired. | Application logic. |
| `KeyspaceNotFound`, `IndexNotFound` | No keyspace or index of that name. | Create it, or fix the name. |
| `InvalidArgument`, `LimitExceeded(name)` | A malformed request, or one over a [limit](#limits), named in the error. | Fix the request. |
| `AlreadyExists` | A keyspace or index of that name exists with another definition, or `insert` found a record. | Fix the schema; for a record, application logic. |
| `Overloaded { retry_after }` | The node is shedding load; the request did not run. A node with too many requests in hand, too many client connections, too many transactions across groups under way, or a group with too many waiting for one another, or a connection on which too many answers wait to be read, gives no `retry_after`; pacing does. It may come only after half of the time the call has, if storage falls further behind while a write waits. | Back off, for `retry_after` if given, and retry. |
| `DeadlineExceeded` | The deadline passed. For a write, it was not applied. | Retry, perhaps with a longer deadline. |
| `Unavailable` | The cluster could not be reached in time. For a write, it was not applied. | Retry. |
| `UnknownOutcome` | A write was sent and no answer came: it may or may not have been applied. | See [unknown outcomes](#retries-sessions-and-unknown-outcomes): read to find out, or retry with a condition. |
| `SnapshotExpired` | A scan continued after sitting idle over a minute, after an hour in all (both by default), or on another node, or an `AsOf` read further back than history is kept, or from before its keyspace moved to another group. | Start the scan again; read at a later timestamp. |
| `CursorExpired` | A change feed cursor older than the deletions kept. | Clear the copy and subscribe from `Beginning`. |
| `Storage`, `Corruption` | A fault on the server. | Report it; the cluster should fail over. |

The first five are answers, not failures: the database did what you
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
| Key size, primary or index, once encoded | 1 KiB each; the operator can set it, up to 65,535 bytes ([`--max-key-size`](cluster.md)) |
| Value size, written or compared | 1 MiB; the operator can set it, up to 1000 MiB ([`--max-value-size`](cluster.md)) |
| One write, or one transaction with everything in it | 10 MiB (`request size`); if values may be over 4 MiB, twice their maximum size and 2 MiB |
| Indexes per keyspace | 65,519 |
| Index keys per record, all indexes together | 65,535, and 256 MiB, each counted with its index's name and the primary key |
| Conditions and operations in a transaction | as many as fit in a request; it may write 512 MiB besides the values it carries, and read 2 GiB |
| Keyspace and index names | 65,535 bytes |
| Client connections per node (a client keeps one to each) | 4096; the operator can set it |

Most of these are what the storage format can hold, not advice. Every key
is stored again in each index entry of its record, and a write to a record
writes all its index keys again, so short keys and few of them are faster.
Keys over 4 KiB also cost each node about their own size in memory.
`add_index_keys`, `remove_index_keys` and `set_ttl` write the whole record again, value
included, so a transaction can do only so many of them on large records: past
that it is aborted, with `LimitExceeded` (`transaction size`) for the
operation it got to.
