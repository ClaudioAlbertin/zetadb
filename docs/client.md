# Using the Rust client

Zeta's client library is the `zeta-client` crate. This guide shows how an
application uses it: connecting, defining keyspaces, writing and reading
records, transactions, read modes and change feeds. Every snippet comes
from [`crates/zeta-client/examples/tour.rs`](../crates/zeta-client/examples/tour.rs),
which compiles with the rest of the code and runs against a local server:

```bash
cargo run --release -p zeta-server -- --data /tmp/zeta-tour
```

```bash
cargo run -p zeta-client --example tour
```

The client is async, on Tokio. The request types (`WriteOp`, `Txn`,
`ScanRequest`, `IndexDef` and the rest) and `Error` come from
`zeta-core`, so an application depends on both crates. They are not
published yet; take them from this repository:

```toml
[dependencies]
zeta-client = { git = "<this repository>" }
zeta-core = { git = "<this repository>" }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

The snippets below leave out their imports and some variables; the
example program has them all:

```rust
use std::ops::Bound;
use zeta_client::{Client, Event, ReadMode, SubscribeFrom, decode_number, encode_number};
use zeta_core::{Condition, Error, IndexDef, IndexKey, ScanRequest,
                Target, Txn, TxnCondition, TxnOutcome, WriteOp, tuple};
```

## The data model in brief

- A **keyspace** is a set of records, like a table, with secondary
  indexes defined when it is created.
- A **record** has a **primary key**, a **value** of opaque bytes, a
  **version** that grows on every write, and its **index keys**.
- Keys are **tuples** of typed components (`u64`, `i64`, strings, bytes,
  booleans, floats, UUIDs, timestamps), built with `tuple![...]`. They
  sort component by component, so `tuple![tenant, order_id]` keeps a
  tenant's orders together and in order.
- Zeta does not look inside values. The application writes a record's
  index keys itself, in the same atomic write as the value, so an index
  is never out of step with its records.

## Connecting

```rust
let seeds = vec!["10.0.0.1:7400".to_string(), "10.0.0.2:7400".to_string()];
let db = Client::connect_cluster(&seeds).await?;
```

The seeds are any of the cluster's nodes. On Kubernetes, the chart's
client Service is enough: `<release>-zeta.<namespace>.svc:7400`, or
`<release>.<namespace>.svc:7400` if the release's name contains "zeta".
For now the client must run in the same Kubernetes namespace as the
cluster: nodes tell it where each range's leader is by the pods' short
names, which resolve only there. The client:

- keeps one multiplexed connection per node, shared by every clone of
  the `Client` handle, so clone it freely across tasks rather than
  connecting again;
- sends each request to the leader of the range holding its keyspace,
  and follows the cluster through failovers by itself;
- retries reads, and retries writes and transactions exactly once in
  effect: each write carries a session and sequence number, so a retry
  after a lost answer is recognized and not applied twice.

Every request has a deadline, 5 seconds unless set with
`db.with_timeout(Duration)`. The deadline bounds the whole call,
retries included.

## Keyspaces and indexes

```rust
db.create_keyspace("users", &[IndexDef::new("by_email", true)]).await?;
db.create_keyspace("orders", &[IndexDef::new("by_user", false)]).await?;
```

A unique index refuses a second record with the same key
(`UniqueViolation`). Creating a keyspace that already exists with the
same definition succeeds, so an application can create what it needs
at startup; one with a different definition (other indexes, or another
change-feed choice) fails with `AlreadyExists`. `create_index` adds an
index later.

Each keyspace keeps a change feed unless created without one:
`create_keyspace_with(name, indexes, Some(false))`. A feed costs each
write about as much as one more index.

## Writing

`db.write(&WriteOp)` performs one atomic write: a record and all its
index entries, or nothing.

```rust
db.write(&WriteOp::Put {
    keyspace: "users".into(),
    pk: tuple![1u64],
    value: br#"{"name":"Alice"}"#.to_vec(),
    keys: Some(vec![IndexKey::new("by_email", tuple!["alice@example.com"])]),
    cond: Some(Condition::NotExists),
})
.await?;
```

- **`Put`** inserts or replaces the value. `keys: Some(...)` replaces the
  record's whole set of index keys; `None` leaves them as they are.
- **`AddKeys`** and **`RemoveKeys`** change some index keys of an
  existing record.
- **`Delete`** removes the record and its index entries.
- **`Add`** adds to a value that is a number (below).

`db.put(keyspace, pk, value)` is a shorthand for an unconditional put.

### Conditions: insert-only and compare-and-set

Each write may carry a condition: `NotExists` (insert only), `Exists`,
or `VersionIs(v)`. If it does not hold, nothing is written and the call
returns `Error::ConditionFailed` with the record's current version. A
read, then a write conditioned on the version read, is a compare-and-set:

```rust
loop {
    let Some(user) = db.get("users", &alice).await? else { break };
    let r = db.write(&WriteOp::Put {
        keyspace: "users".into(),
        pk: alice.clone(),
        value: renamed.clone(),
        keys: None,
        cond: Some(Condition::VersionIs(user.version)),
    }).await;
    match r {
        Ok(_) => break,
        Err(Error::ConditionFailed { .. }) => continue, // someone else wrote first
        Err(e) => return Err(e),
    }
}
```

### Atomic add

A record whose value is a signed 64-bit integer, eight bytes
little-endian, can be added to atomically, with optional bounds, so
concurrent increments need no compare-and-set loop. A missing record
counts as zero, so the first `add` creates it. `encode_number` and
`decode_number` convert between numbers and values; `put` with
`encode_number(n)` sets a number outright.

```rust
// add(keyspace, pk, delta, min, max) → (version, new value)
let (_, left) = db.add("stock", tuple!["widget"], -3, Some(0), None).await?;
```

An add whose result would leave its bounds fails with
`Error::OutOfRange`, carrying the value it found; one on a value that is
not eight bytes fails with `Error::InvalidArgument`. Either way the
record is unchanged. Keep a number in a record of its own, for example
`tuple![account, "balance"]`, beside the records that describe it.

## Reading

```rust
let by_pk = db.get("users", &tuple![1u64]).await?;                   // Option<Record>
let by_email = db.get_by("users", "by_email", &tuple!["alice@example.com"]).await?;
```

`get_by` works on a unique index. For anything else, scan.

### Scans

A scan returns records in key order, on the primary key or an index,
between two bounds, a page at a time. Bounds are tuples with prefix
semantics: `ScanRequest::prefix` gives every key that starts with a
tuple. A page holds at most `limit` records (at most 1000) and 4 MiB. A
cursor continues it.

```rust
let mut req = ScanRequest::prefix("orders", Some("by_user"), tuple![1u64], 100);
loop {
    let page = db.scan(&req).await?;
    for item in &page.items { /* item.key, item.record */ }
    match page.cursor {
        Some(c) => req.cursor = Some(c),
        None => break,
    }
}
```

All pages of one scan read the same snapshot, so a scan is consistent
even across pages. The node serving the pages keeps the snapshot while
they come less than a minute apart, for up to an hour; a scan left idle
longer, or one whose node is lost partway, fails with `SnapshotExpired`
and starts again.
`reverse: true` scans backwards.

## Transactions

A transaction is a list of conditions and a list of writes, applied all
together or not at all. It may span any keyspaces, including ones in
different ranges. It is not interactive: the application reads first,
then sends the transaction, with conditions that check that what it
read has not changed.

```rust
let order = Txn {
    conditions: vec![TxnCondition {
        keyspace: "users".into(),
        target: Target::Pk(alice.clone()),
        cond: Condition::Exists,
    }],
    ops: vec![
        WriteOp::Add { keyspace: "stock".into(), pk: tuple!["widget"],
                       delta: -1, min: Some(0), max: None, cond: None },
        WriteOp::Put { keyspace: "orders".into(), pk: tuple![1u64, 1001u64],
                       value: order_json,
                       keys: Some(vec![IndexKey::new("by_user", tuple![1u64])]),
                       cond: Some(Condition::NotExists) },
    ],
};
match db.txn(&order).await? {
    TxnOutcome::Committed(outcomes) => { /* one outcome per op */ }
    TxnOutcome::Aborted(failed) => { /* which conditions or op failed, and why */ }
}
```

An aborted transaction is a normal `Ok` result that names what failed.
A condition can also target a record by a unique index key
(`Target::Unique`). A transaction within one range costs no more than
a single write. One across ranges takes an extra round of messages
between the ranges.

## Read modes

Reads are **strong** by default: they see every write acknowledged
before they began, and are served by the range's leader. Other modes
let any replica serve the read, which spreads load and can be closer:

| Mode | Guarantee |
|---|---|
| `ReadMode::Strong` | Serializable, and never stale: sees every write acknowledged before the read began. Within one range, linearizable. |
| `ReadMode::Session` | Sees this client's own writes, and never goes back in time from what it has already read. |
| `ReadMode::Bounded(d)` | A consistent snapshot no older than `d`. |
| `ReadMode::AsOf(ts)` | A consistent snapshot at exactly commit timestamp `ts`. |

```rust
let session = db.with_read_mode(ReadMode::Session);
let user = session.get("users", &alice).await?;
```

Across ranges there is one permitted anomaly (SPEC R-CONS-7): if two
transactions touch different ranges and neither reads what the other
writes, a read running at the same time as both may see the later one
without the earlier one. A read that starts after both were
acknowledged sees both.

`with_read_mode` returns a handle sharing the same connections and
session. A read never fails because a replica is behind: it goes to one
that is fresh enough, or to the leader.

Such reads go to each node in turn. To keep them in the client's own
zone, name it once; the nodes there are listed then, so call it again
after nodes join or leave:

```rust
db.prefer_zone(&std::env::var("ZETA_ZONE").unwrap_or_default()).await?;
``` `db.session_ts()` is the latest
timestamp this client has seen, usable with `AsOf`. A scan page reports
its snapshot's timestamp in `page.ts`.

## Change feeds

A subscription streams the changes of one or more keyspaces: first
every live record, then each change. Each event carries a record's
latest state (`None` once deleted), not a diff. From time to time a
**watermark** arrives. Once the consumer has applied every event before
it, it holds the subscribed keyspaces exactly as they were at the
watermark's timestamp, consistent across all of them, even when a
transaction wrote to several. That makes feeds suitable for keeping a
cache, a search index or a copy elsewhere in step.

```rust
let mut sub = db
    .subscribe(&["orders", "stock"], Bound::Unbounded, Bound::Unbounded,
               SubscribeFrom::Beginning)
    .await?;
loop {
    match sub.next().await {
        Ok(Event::Change { keyspace, pk, record, .. }) => { /* upsert or delete */ }
        Ok(Event::Watermark { ts, cursor }) => { /* consistent as of ts: save cursor */ }
        Err(Error::CursorExpired) => { /* resubscribe from the beginning */ }
        Err(Error::Unavailable(_) | Error::DeadlineExceeded) => { /* call next() again */ }
        Err(e) => return Err(e), // a bad request: the keyspace, the cursor
    }
}
```

- **Starting points:** `Beginning` (a full copy, then changes), `Now`,
  `Timestamp(ts)`, or `Cursor(bytes)`.
- **Resuming:** every event has a cursor (`event.cursor()`). Store it
  together with what the events built, in one transaction of your own
  store, and resume with `SubscribeFrom::Cursor`. Delivery is at least
  once, so applying an event twice must be harmless, which it is when
  events are applied as "set this record to this state". A cursor
  resumes the same keyspaces with the same key bounds.
- **Errors:** `next` retries overload by itself. After `Unavailable` or
  `DeadlineExceeded`, calling it again carries on where it was. Other
  errors are permanent: a keyspace that does not exist or keeps no
  change feed (`InvalidArgument`), or a cursor for other keyspaces.
- **Expiry:** deletions are kept for a day. A consumer that falls
  further behind gets `CursorExpired` and must start again from
  `Beginning`.
- **Cost:** the server keeps no state per subscriber. The client reads
  pages from any replica and polls, waiting up to 200 ms between polls
  while nothing changes, so a change arrives within about that time.

## Managing nodes

`nodes()` lists the cluster's nodes, `remove_nodes(&[slot])` takes nodes
out for good, `admit_nodes(&[slot])` lets removed ones back in (with
empty data), and `evacuate_zone(zone)` removes every node of a zone.
Each returns the nodes after the change. The `zeta` command does the
same from a shell; see [operations](operations.md).

## Errors

| Error | Meaning | What to do |
|---|---|---|
| `ConditionFailed`, `UniqueViolation`, `OutOfRange`, `NotFound` | The request was refused; nothing changed. | Application logic. |
| `KeyspaceNotFound`, `IndexNotFound`, `InvalidArgument`, `LimitExceeded` | A bad request. | Fix the request. |
| `AlreadyExists` | A keyspace or index of that name exists with another definition. | Fix the schema. |
| `Overloaded` | The node is shedding load; the request did not run. | Back off and retry. |
| `DeadlineExceeded`, `Unavailable` | No answer in time. For a write, it may or may not have been applied. | Read to find out, or retry with a condition that makes the retry safe. |
| `SnapshotExpired` | A scan continued after sitting idle over a minute (or after an hour, or on another node), or an `AsOf` read older than about 30 s. | Start the scan again. |
| `CursorExpired` | A change feed cursor older than the deletions kept. | Subscribe again from the beginning. |
| `Storage`, `Corruption` | A server-side fault. | Report it; the cluster should fail over. |

Failovers, redirects and lost answers within the deadline are handled
by the client and never reach the application. Overload does: the
client retries it only for a write that may already have run.

## Bulk operations

Many operations in one call save round trips. None of them is atomic
as a whole; use a transaction for that.

```rust
// Up to 1000 records at one snapshot, in order; None where missing.
let users = db.get_many("users", &[tuple![1u64], tuple![2u64]]).await?;

// Up to 1000 single writes in any keyspaces, each with its own result.
let results = db.write_many(&ops).await?;
for r in results {
    r?; // a failed condition fails that write alone
}

// Any number of writes, in batches of 1000, a few at once.
let written = db.load(rows.into_iter().map(|r| WriteOp::Put { /* ... */ })).await?;

// Every record whose primary key starts with (tenant 42), in steps of
// up to 1000 records; writes in between are not held up.
let deleted = db.delete_prefix("orders", &tuple![42u64]).await?;
```

`delete_range(keyspace, start, end)` takes the bounds of a scan. A
record written into the range while it runs may survive it, and a
reader may see part of the deletion. Each write in a batch is applied
at most once, as a single write is, even when the client sends the
batch again.

## Limits

Keys at most 1 KiB, values at most 1 MiB, at most 32 indexes per
keyspace and 64 index keys per record, names of at most 128 bytes, at
most 256 conditions and operations together per transaction, scan
pages of at most 1000 records or 4 MiB, and at most 1000 records or
operations per `get_many` or `write_many`.
