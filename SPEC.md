# Zeta — Specification

> **This document is the source of truth for what Zeta is.** If the code and this
> spec disagree, one of them is a bug, and the spec wins until it is deliberately
> changed. The goal: delete every line of code, hand this spec plus the
> conformance suite (§10) to a capable engineer or agent, and get back a database
> that behaves the same — the same API semantics, guarantees, on-disk and wire
> formats, and latency profile — even if the code differs.
>
> *Why* things are the way they are lives in [EVOLUTION.md](EVOLUTION.md), and
> *how* they are built lives in [ARCHITECTURE.md](ARCHITECTURE.md). This file
> says only *what*.

## 0. Conventions

- **MUST / MUST NOT / SHOULD / MAY** are used as in RFC 2119.
- Each requirement has a stable ID like `R-DATA-3`. IDs are never reused or
  renumbered. Deleted requirements stay as `~~R-X-N~~ (removed YYYY-MM-DD, see
  E-NNNN)`. Tests cite the IDs they check.
- Every requirement and design section carries a status:
  - **[DECIDED]**: agreed by the project owner; code must conform.
  - **[PROPOSED]**: the current best answer; build towards it, but it may change.
  - **[OPEN]**: not settled; see the options listed. Code MUST NOT quietly bake
    in an answer.
- Numbers marked *(tbd)* are placeholders to be set from benchmarks.
- **Decisions are provisional.** [DECIDED] means "build on this", not "this
  is permanent". Each decision is validated during development, through
  benchmarks, profiling, simulation and real use. When evidence shows a
  decision is wrong, it is changed openly: a Reversal entry in EVOLUTION.md
  records why, and the spec is updated. Agents surface such evidence as soon as
  they find it, but do not reverse a decision on their own.

---

## 1. Positioning and goals

### 1.1 North star and positioning [DECIDED]

**North star.** Zeta aims to be the default system of record for modern
distributed applications of every kind, including those with the strictest
correctness requirements. In the long run it should
be a credible alternative to Postgres as the default choice for new systems.
It must be practical in two ways:
1. **self-hosted**, easy to deploy and operate;
2. **managed**, suitable for cloud providers to offer as a service.

Few distributed key-value databases are available as a managed service.
Decisions that would rule out either path need explicit sign-off.

Zeta replaces Postgres or DynamoDB as the primary production database for
applications that **know their access patterns**, at tens to hundreds of
thousands of writes per second. It deliberately drops the dynamic parts of a
relational database (SQL, the query planner, columns, queries without an index).
Most applications don't use them, and they cause most production incidents.
Applications already enforce their schema in code, so Zeta stores opaque values
and gives the application explicit control over how each value can be found.

### 1.2 Goals, in priority order

1. **Correctness.** No acknowledged write is ever lost or reordered while the
   failure model (§6.1) holds. Corruption is detected, never returned.
2. **Predictable latency.** Tail latency is bounded and stable. There are no
   background jobs, plan changes or maintenance tasks that cause latency spikes.
   When there is a trade-off, a stable p99.9 beats a better median.
3. **Speed and scale.** Beat Postgres on equivalent hardware and durability
   (§4.1). Throughput scales horizontally, and every node serves traffic; there
   is no single leader for the whole cluster. Over several regions, those nodes
   lead that are near the application (R-PART-9).
4. **Operational simplicity.** It deploys onto Kubernetes as one chart, with
   close to zero required configuration, and recovers from node and zone loss
   by itself.
5. **Many zones and regions.** Zeta runs across availability zones as its
   normal deployment: losing a zone loses no acknowledged write and recovers
   in seconds (§6.4). It also supports deployments across regions, where it
   may give up a little on these numbers but stays at least on par with the
   best managed relational offerings: losing a whole region loses at most
   about a second of writes, and service resumes in another region within
   about a minute (R-HA-6).

### 1.3 Non-goals (v1)

- SQL, a query language, a query planner or optimizer, ad-hoc queries.
- Looking inside values. Values are opaque bytes; the database never parses them.
  The one exception is `increment` (R-API-7), which reads a value as a 64-bit
  integer for that operation alone; no schema says which values are numbers.
- Server-side scripting or stored procedures.
- Interactive transactions that hold locks across client round trips (§3.3).
- Multi-tenancy and per-tenant quotas. The design MUST NOT rule them out,
  because managed offerings need them (Q-20).

### 1.4 Principles [DECIDED]

These apply to every design and implementation decision. When two of them
conflict, the goal order in §1.2 settles it.

1. **Keep it simple.** Simplicity and elegance are how Zeta wins, not a
   price it pays: fewer moving parts mean fewer stalls, fewer bugs and less
   to tune, and in the end the best performance and reliability. Choose the
   simplest design that meets the requirements. Complexity has to earn its
   place with a measured need, not an anticipated one. When in doubt, leave
   it out.
2. **Measure before optimizing.** Start with the straightforward approach,
   including existing libraries. Replace it only when benchmarks or
   profiling show it is the bottleneck or the cause of tail latency.
3. **Prefer proven over novel.** Use well-understood techniques and
   battle-tested components. Go beyond the state of the art only where it
   clearly pays for itself in the goals of §1.2.
4. **Predictable over peak.** A stable p99.9 beats a faster median. There is
   no hidden or unbounded work.
5. **Bounded everything.** Every queue, buffer, budget and retry has a limit.
   Overload is rejected quickly; it is never absorbed.
6. **Explicit over magic.** Clients state their access path, consistency mode
   and transaction scope. The server does not guess.
7. **No configuration required.** Safe defaults, so that nothing has to be
   set up. What an operator may well want to change is a setting, plainly
   named; settings stay few, and every knob must justify itself.
8. **Testable by construction.** Everything can run under deterministic
   simulation. Code that can't be tested deterministically isn't done.
9. **Performance without compromise.** Speed is a core feature, never an
   afterthought. Every layer is designed for it from the start: data layout,
   copies, allocations, round trips and fsyncs. A known, avoidable slowdown
   is a defect, not a later optimization. Principle 2 decides where effort
   goes; this one decides that effort goes there.
10. **Lightweight.** A small footprint that is easy to deploy: one binary,
    modest memory and CPU when idle, a fast start, and nothing else to run
    alongside it (no external coordinator, runtime or sidecar). Zeta should
    be as comfortable on a laptop or in CI as in a large cluster.
11. **Built for zones and regions.** Every design assumes its nodes are
    spread across availability zones, and possibly regions, with the
    latency that brings. Nothing may depend on a single fast local network,
    and nothing may rule out the deployments of §1.2 goal 5.

---

## 2. Data model

### 2.1 Keyspaces, records, keys [PROPOSED]

- **R-DATA-1** Data lives in named **keyspaces** (roughly a table). A keyspace
  defines its **indexes**, and whether it keeps a change feed (R-CDC-5).
  That is the only schema there is.
- **R-DATA-2** A **record** has:
  - exactly one **primary key**, unique within the keyspace and never changed;
  - a **value**: an opaque byte blob;
  - a **key set**: zero or more secondary keys, each belonging to one of the
    keyspace's indexes. A record MAY have several keys in the same index
    (e.g. one per tag);
  - a **version**: a 64-bit number assigned by the server, which increases
    strictly with every change to the record, whether to its value or its
    keys, but not with one of its expiry alone (R-API-10);
  - optionally an **expiry**: when the record deletes itself (R-API-9).
- **R-DATA-3** Values are opaque, so the **client supplies the secondary keys**.
  The server stores each record's key set next to the record. Deleting a record
  therefore removes all of its index entries without the client listing them.
- **R-DATA-9** **Keys can be added to or removed from an existing record at any
  time**, without rewriting its value (`add_keys` and `remove_keys`, §3.1).
  This is how a record becomes findable in new ways: by ID, by tenant range,
  by external reference, and so on.
- **R-DATA-10** Index entries are **strongly consistent** with their records.
  A read through an index never sees an entry for a key the record no longer
  has, and never misses one the record does have, even when the index entry
  and the record live on different nodes. This is unlike DynamoDB's global
  secondary indexes, which are only eventually consistent.
  - [OPEN] **Deferred indexes (Q-25).** Some indexes do not need to be
    readable at once: a poller that looks for work, a report, a search by
    status. For those, keeping every write atomic with its index entries,
    often a cross-group transaction (R-API-2), costs write throughput for
    nothing. An index could instead be declared **deferred**: the write is
    acknowledged once the record commits, and its entries in that index are
    filled in afterwards, with a bounded and observable lag. Questions to
    settle: what a read through a deferred index may return (entries that
    are stale or missing, or entries checked against the record so that
    only missing ones remain); whether a client can wait for the index to
    catch up with its own writes; how the lag is bounded under load
    (R-LAT-3); and how it relates to CDC (§3.5), which already produces the
    stream such an index would be built from. A unique index cannot be
    deferred, because its check must happen at write time.

### 2.2 Keys: typed tuples in an order-preserving encoding [PROPOSED]

- **R-DATA-4** Every key (primary or secondary) is a **tuple** of 1..N
  components. Each component is one of: `bytes`, `string` (UTF-8), `i64`, `u64`,
  `f64` (total order), `bool`, `uuid`, `timestamp`, `null`.
- **R-DATA-5** Tuples are encoded into bytes with a **self-describing,
  order-preserving encoding**: comparing the encoded bytes with memcmp gives the
  same order as comparing the tuples component by component. Index components
  therefore need no declared types.
- **R-DATA-6** Ordering is lexicographic by component. Supported access
  patterns for any key:
  - **exact** match on the full tuple;
  - **prefix** match on the first k components;
  - **range** on component k+1 after an exact prefix of k components;
  - **range** over full tuples (from/to bounds, either inclusive or exclusive);
  - forward and reverse iteration, with a limit and a resumable cursor.
- **R-DATA-7** Index definition: `{ name, unique: bool }`. Creating an index
  only changes metadata, so it takes effect immediately. A new index starts
  empty, and clients populate it with `add_keys`. Dropping an index removes its
  entries through paced background work (R-LAT-3). A unique index rejects a
  write that would create a duplicate index key. A non-unique index stores
  entries as `(index_key, primary_key)`, so duplicates sort next to each other
  in primary-key order.

- **R-DATA-11** [PROPOSED] **Versions.** Every successful `put`, `add_keys`
  and `remove_keys` gives the record a new version: the commit timestamp of the
  transaction it is part of (R-TXN-10). So versions also order writes across
  records and groups, and records that a transaction writes together have the
  same. Deletes, expiries, `set_ttl` and failed operations give none.

There is no need to declare which keys are exact and which are range. Every
index is ordered and supports both. What the client chooses is the **order of
components** in a composite key, because that order decides which ranges are
contiguous. See E-0002.

### 2.3 Limits [PROPOSED]

What applications store is limited only by what the formats can hold
(E-0224), except for the sizes of a key and of a value. A large value holds
up what comes behind it, and a long key is repeated in every index entry of
its record, so the operator says how large they may be. Requests follow the
value size.

| Limit | Value |
|---|---|
| Max encoded key size, primary or index | 1 KiB *(tbd)*, a setting (R-K8S-4) up to 65,535 bytes: records store the length in two bytes (E-0238) |
| Max length of a name | 65,535 bytes: catalogs store the length in two bytes |
| Max value size | 1 MiB *(tbd)*, a setting (R-K8S-4) up to 1000 MiB, which is what a protobuf message allows (E-0219) |
| Max size of a request, such as a transaction with everything in it | 10 MiB *(tbd)* (R-WIRE-1), or if more, twice the max value size and 2 MiB |
| Max indexes per keyspace | 65,519, the ids there are for them; their names together at most 256 MiB |
| Max keyspaces | about 4 billion, the numbers there are for shards (R-PART-1) |
| Max groups that hold keyspaces | 1,022: the times they reserve say which group they are from (R-TXN-6) |
| Max keys per record (all indexes together) | 65,535, a count of two bytes; together at most 256 MiB, each counted with its index's name and the primary key, so that the record still fits in a message |
| Work of one transaction in one group | writes at most 512 MiB *(tbd)* besides the values it carries, and reads at most 2 GiB *(tbd)* |
| Page of a scan, a `get_many` or a change feed | the limit asked for, or about 4 MiB *(tbd)* with keys, whichever comes first; a scan's never ends for its size at a first record that it passes over |
| Max client sessions (R-API-6), per shard | 16,384 *(tbd)* |
| Sequence numbers in flight per session | 1,024 *(tbd)* |
| Time to live of a record (R-API-9) | at least 1 ms; one that ends past the last timestamp never does |

- **R-DATA-8** Requests over any limit are rejected with an error, never
  truncated. A request over the size limit is the exception: a node closes
  the connection (R-WIRE-1), so clients check it before they send. Every
  node takes 10 MiB, and tells its own limit with the topology. Nodes may
  differ in it, so a client takes only the leader's limit as final, and goes
  on to the leader from another node.
  - [PROPOSED] A limit that is a setting (E-0218) is checked by the node
    that runs the request, before it reaches the log, never as the log is
    applied: replicas must decide alike, and nodes differ in a setting
    while it is being changed. Lowering one leaves what is stored as it is.
    The key size is checked for the keys a write names and may store, so
    records with longer ones can still be read, given another time to live
    and deleted, and a write that keeps a record's index keys keeps long
    ones too.
    A retry may meet a lower limit than the attempt that was applied, and
    is then refused although a reply is remembered (R-API-6): its client
    reports an unknown outcome (R-API-5).

### ~~2.4 Changing indexes~~

Resolved by R-DATA-7 and R-DATA-9 (E-0010).

---

## 3. API

### 3.1 Operations [PROPOSED]

| Op | Semantics |
|---|---|
| `put(ks, pk, value, keys?, cond?, ttl?)` | Insert or replace the value. If `keys` is given, it replaces the record's whole key set; otherwise the key set is unchanged. With `ttl`, the record expires that long after (R-API-9); without, it never does. |
| `add_keys(ks, pk, keys, cond?)` | Add secondary keys to an existing record. |
| `remove_keys(ks, pk, keys, cond?)` | Remove secondary keys from a record. |
| `delete(ks, pk, cond?)` | Removes the record and all its index entries. |
| `increment(ks, pk, delta, min?, max?, cond?, ttl?)` | Add a signed amount to a record whose value is a 64-bit integer, within bounds (R-API-7). If it creates the record, `ttl` sets its expiry (R-API-9). |
| `set_ttl(ks, pk, ttl?, cond?)` | Set an existing record's time to live, or without `ttl` take it away, leaving value, keys and version as they are (R-API-10). |
| `get(ks, pk)` | Returns `{value, version, keys, expiry?}` or not-found. |
| `get_by(ks, index, key)` | Exact lookup on a unique index. |
| `scan(ks, index_or_primary, range, dir, limit, cursor?, filters?)` | Ordered iteration (R-DATA-6), without the records that a filter leaves out (R-API-12). Returns records plus a cursor. |
| `txn(conds[], ops[])` | Atomic multi-record transaction (§3.3). |
| `get_many(ks, pks[])` | Many records at one snapshot (R-API-8). |
| `batch(ops[])` | Many independent operations, reads and writes, each with its own result (R-API-8). |
| `delete_range(ks, start, end)` | Delete every record in a primary-key range or prefix, in bounded steps (R-API-8). |
| `subscribe(...)` | Change data capture stream (§3.5). |

- **R-API-4** **Operation semantics** that the reference model (R-VER-1) pins
  down:
  - **Order of checks.** An operation is checked in this order, and the first
    failure is returned:
    1. keyspace, keys and limits;
    2. the condition;
    3. whether the record exists, for `add_keys`, `remove_keys` and
       `set_ttl`, which fail with `NotFound` if it does not;
    4. the key-count limit after merging, or for `increment` that the value is a
       number and the result within its bounds;
    5. unique constraints.

    A failed operation changes nothing.
  - **Deleting a missing record** succeeds and reports `existed: false`.
  - **Scanning a non-unique index** returns one item per matching index entry,
    ordered by (index key, primary key). A record with several keys in the
    range appears once for each key.
  - **`create_keyspace` and `create_index`** are idempotent when the definition
    is identical, and fail with `AlreadyExists` when it differs.
- **R-API-1** `cond` is an optional precondition: `version == v`,
  `value == v`, `exists`, or `not_exists`. This makes compare-and-set
  possible without a transaction.
  - [PROPOSED] **`value == v`** (E-0215) holds if the record exists and its
    whole value is `v`, byte for byte. `v` may be as long as a value
    (§2.3). A condition that fails reports the record's current version,
    not its value.
- **R-API-11** [PROPOSED] **Put, insert and update** (E-0230). Client
  libraries offer the `put` of §3.1 as three calls, whose names say what
  becomes of a record that exists:
  - `put` replaces it whole: the value, the index keys, of which it keeps
    none it is not given, and the expiry. It creates a missing record.
  - `insert` creates a record, and fails with `ALREADY_EXISTS` if it exists.
  - `update` replaces the value and keeps the index keys. It fails with
    `NOT_FOUND` if the record does not exist. The expiry is set anew, as by
    any put.
- **R-API-2** Every single operation is **atomic**, including all of its
  index-entry changes, even when those entries live in other partitions.
- **R-API-3** Every request has a client deadline. The server MUST drop work
  whose deadline has passed rather than finish it.
  - [PROPOSED] (E-0225) A request that brings none is refused: the server
    has no default of its own. Client libraries send one with each request,
    5 seconds *(tbd)* unless the application chooses.
- **R-API-5** **Redirects and safe retries.** A node that cannot serve a
  request because it is not the leader answers `NOT_LEADER`, with the
  leader's address when it knows it. `NOT_LEADER` guarantees that the request
  **was not executed** and never will be, so the client may retry it
  anywhere. Clients follow redirects within the request deadline. They retry
  reads after any connection failure, but a write whose connection failed
  after it was sent has an **unknown outcome**, and is never retried
  silently unless that is safe: because it belongs to a session (R-API-6),
  or because repeating it changes nothing, as with `create_keyspace` and
  `create_index` (R-API-4).
  - [PROPOSED] **Told apart** (E-0222). A client library reports an
    unknown outcome with an error of its own. After any other error,
    `UNAVAILABLE` and `DEADLINE_EXCEEDED` included, a single write or a
    transaction was not applied. A range delete, which makes many writes,
    may have been applied in part after any error. A creation sent again answers `ALREADY_EXISTS` if what it
    created was changed since. A server answers a write `UNAVAILABLE`
    when it does not know its outcome, so to a client that answer means
    unknown.
- **R-API-6** [PROPOSED] **Idempotent writes** (closes Q-21, E-0075).
  - **Sessions.** A client may open a session: a 128-bit id it draws at
    random and registers once. Registering is idempotent. Reads need no
    session.
  - **Sequence numbers.** Every write and transaction sent in a session
    carries the session id and a sequence number, new for each request
    and reused only to retry that same request, unchanged.
  - **Remembered replies.** The replicated state keeps the reply to each
    of the last 1,024 sequence numbers of a session, in slot `seq mod
    1024`. It becomes durable together with the request's effects if one group
    has them all, so that a crash keeps both or neither. A request
    whose reply is remembered is not executed again; the remembered reply
    is returned, whatever the retry contains, except that one it cannot
    answer is refused as an invalid argument, such as a single write
    after a transaction of several. So a client may retry a
    write with an unknown outcome, within its deadline, and it takes
    effect exactly once. Only writes and transactions carry an origin; any
    other request that carries one is refused as an invalid argument.
    Remembered replies are replicated state like records: at most sessions
    times 1,024 of them, each no larger than the reply it holds.
  - **In flight.** A client never sends sequence number `s + 1024` while
    it may still retry `s`, so the reply to a request it may still retry
    is never overwritten. A retry whose slot holds a newer request is
    answered `UNAVAILABLE`: its outcome is unknown.
  - **Per keyspace.** A session belongs to one keyspace, and is part of its
    shard (R-PART-1): each shard has its own, up to the limit. A client
    registers one for each keyspace it writes to, and sends a transaction in
    that of the first keyspace it names, which is that of its first condition
    or else of its first operation.
  - **Across groups.** A transaction whose keyspaces lie in several groups is
    executed once as well. The reply is kept with the session, in the group of
    the first keyspace. It is written once every group's part has been decided,
    so not in the same commit as the effects: a retry before that does not
    run, and is answered once the outcome is known. A transaction that came to
    nothing has no reply, and a retry may run: its groups could not agree on a
    place for it, or one of them did not have a keyspace yet (R-PART-6).
  - **Eviction.** The number of sessions is bounded (§2.3). Registering
    one more evicts the session used least recently, by a counter in the
    replicated state, so every replica evicts the same one. A request in
    an unknown or evicted session is refused with `SESSION_EXPIRED` and
    not executed. The client then looks up the keyspace's group again if it
    was not known before (R-PART-6), and registers a new session;
    requests it sent in the old one keep an unknown outcome.
  - **Retries.** A client retries reads, registrations and writes in a
    session after a failure whose outcome is unknown. Any other write it
    does not retry after it may have been sent: its outcome is
    reported unknown (R-API-5). If its deadline passes after any attempt
    may have run, a write's outcome is reported unknown, never `DEADLINE_EXCEEDED`.

- **R-API-7** [PROPOSED] **Atomic increment** (P7, E-0076).
  - **The operation.** `increment` reads the record's value as a signed 64-bit
    integer, eight bytes little-endian, adds a signed `delta` and writes the
    sum back as the value. The sum must lie in `[min, max]`, inclusive; a
    missing bound is the end of the 64-bit range, so arithmetic never wraps.
    If `min` exceeds `max` the request is refused as an invalid argument.
  - **A missing record** counts as zero: `increment` creates it, with no secondary
    keys. A condition (R-API-1) can require the record to exist.
  - **Not a number.** If the record's value is not exactly eight bytes, the
    operation fails as an invalid argument and changes nothing.
  - **Out of range.** If the sum would fall outside the bounds, the
    operation fails with `OUT_OF_RANGE`, carrying the value before it, and
    changes nothing.
  - **Outcome.** On success the record gets a new version, keeps its keys,
    and the outcome carries the new value as a number.
  - **Otherwise a value like any other.** `put` sets a number by writing its
    eight bytes, reads return the bytes, and nothing else treats the value
    as a number.
  - **Transfers.** In a transaction a failed `increment` aborts it (R-TXN-8). A
    transfer is a transaction of two increments on two records, with `min: 0` on
    the debit: it needs no read and no version condition, so concurrent
    transfers on a hot account never conflict with each other.
- **R-API-8** [PROPOSED] **Bulk operations** (E-0157). Many operations in
  one request, to save round trips and to write or delete much data without
  holding up other traffic (R-LAT-3).
  - **Batched reads.** `get_many(ks, pks[])` reads records of one
    keyspace, in any read mode (R-CONS-3), all at one snapshot. The client
    asks for any number in requests of up to 1000 *(tbd)*. The results come in the order of `pks`, each the record or
    not-found.
  - **Batches.** `batch(ops[])` runs any number of single operations, reads
    (`get`, `get_by`) and writes (`put`, `add_keys`, `remove_keys`, `delete`,
    `increment`, `set_ttl`), on any records in any keyspaces. Each does what it
    would do alone, and succeeds or fails on its own: it has its own result,
    in the order of `ops`. The operations run in no particular order and
    share neither a snapshot nor an outcome; the group is not atomic, which
    is what `txn` is for. Each write is idempotent within the session of its
    keyspace (R-API-6). The client sends the batch to every group concerned
    at once, with the writes for a group in one request, or in several where
    one would be too large (R-WIRE-1) or have more than 1,024 writes.
  - **Range delete.** `delete_range(ks, start, end)` deletes the records
    whose primary keys fall within the bounds, with the prefix semantics
    of `scan` (R-DATA-6), so a prefix deletes every key that starts with
    it. It runs in steps: each step, on the group's leader, picks at most
    1000 records as a strong read would see them, deletes each like a
    `delete`, with its index entries and change feed entries, and reports
    how many it deleted and where the next step starts. Neither a step
    nor the whole is atomic: a record written into the bounds behind the
    steps survives, and a reader may see part of the deletion. The client
    runs the steps one after another until none remain.
- **R-API-9** [PROPOSED] **Expiry** (E-0209, E-0212, E-0213). A record can be given
  a time to live, after which it is gone without a request, for sessions,
  locks, caches, idempotency keys and counters over a window.
  - **Setting it.** `put`, `increment` and `set_ttl` take an optional time to live in
    milliseconds. The record's expiry is the wall-clock part of the
    write's commit timestamp (R-TXN-10), plus the time to live. A time to
    live of zero is an invalid argument; one that ends after the last
    timestamp there is never ends.
  - **Changing it.** `put` replaces the expiry along with the value:
    without a time to live, the record never expires. `increment` sets one only
    if it creates the record, so a counter's window starts with its first
    `increment` and later ones do not extend it. `add_keys` and `remove_keys`
    leave it as it is. `set_ttl` changes nothing else (R-API-10). Reads
    return it, as milliseconds since the Unix epoch.
  - **An expired record does not exist.** At a timestamp whose wall-clock
    part has reached a record's expiry, the record is gone: no read
    returns it, no scan or index lookup finds it, `not_exists` holds,
    `increment` starts from zero, and its unique keys are free. The timestamp is
    the one the operation takes effect at, never a replica's own clock, so
    every replica and every retry agrees:
    - for a write or transaction, across groups too, its commit timestamp;
    - for any read, the timestamp it reads at.
  - **Strong reads are up to date.** A `strong` read is at a timestamp no
    earlier than the leader's clock, unless no record of its group has expired
    since (R-TXN-7), so once a record's expiry has
    passed there, no `strong` read that begins then returns it, and none
    ever returns it again, whichever node leads next. Clocks that disagree
    between nodes can shift an expiry by as much.
  - **Deletion follows in the background** (R-LAT-3). As a group's resolved
    timestamp (R-TXN-10) moves up, the records that expired by then are
    deleted, the earliest first, and a transaction deletes the expired records in its
    way. Such a deletion is a `delete` in every way, at the moment the record
    expired. It changes no answer; it frees the space, and change feeds
    report it (R-CDC-2). At most 1000 *(tbd)* are deleted at once, or 4 MiB
    *(tbd)*, keys included. The resolved timestamp does not pass a record that
    is yet to be deleted, so it lags while more expire than that.
  - **Scans** pass over expired records not yet deleted. A page ends after
    passing 1000 of them, so it can hold fewer records than asked for, or
    none, and still have a cursor: only a page without one is the last.
- **R-API-10** [PROPOSED] **Changing a time to live** (E-0214). `set_ttl`
  replaces the expiry of an existing record, for sessions kept alive by
  use, renewed locks, and records made permanent after all.
  - **With a time to live,** the record expires that long after the
    write, by the rules of R-API-9, whether it had an expiry before or
    not. The new expiry may be earlier than the old one. **Without one,**
    the record never expires.
  - **It never brings a record back.** On a missing record, and so on an
    expired one, it fails with `NotFound`.
  - **The version stays,** as do the value and the keys. So a conditional
    write based on an earlier read still succeeds after another client
    extended the record's life. It also means that `version == v` says
    nothing about the expiry. The result reports the version.
  - **In every other way it is a write**: it takes a condition, works in
    transactions and batches, is idempotent within a session
    (R-API-6), and counts as a change of the record's state to change
    feeds (R-CDC-1), unless the expiry is the same as before. Several in
    one entry are changes even if the last restores what the first found:
    a change feed may then deliver the same state again.

- **R-API-12** [PROPOSED] **Filters on scans** (E-0344). A scan may carry
  filters, which only cut down what its index and bounds find.
  - **A filter names spans,** each made like a scan's own: an index, or the
    primary key, with bounds. A record is in a span if scanning that span
    would return it. So of several keys in one index, one within the bounds
    is enough.
  - A filter lets through the records in **at least one** of its spans, or if
    it is negated those in **none**. Several filters must **all** let a record
    through.
  - **Values are opaque** (R-DATA-3), so what is to be filtered on must be in
    a key. The order, and what is visited, depend on the scan's index and
    bounds alone; the server chooses no other index (R-DATA-6).
  - **The limit** counts the records returned, not those visited.
  - **Bounded work.** A page ends after passing 1000 records that it does not
    return, expired ones (R-API-9) included, or once it has read 4 MiB, them
    included. So it may be short or empty and still have a cursor. Client
    libraries fetch on until they have what was asked for.
  - A filter is decided before the value is fetched, if that is kept apart
    from the tree (E-0102), so what it leaves out costs no read of a value.
  - An unknown index fails with `IndexNotFound`, and a filter without a span
    with `InvalidArgument`.

### 3.2 Consistency [PROPOSED]

- **R-CONS-1** [DECIDED] **The default guarantee: serializable, with no stale reads.**
  This needs no special clocks and adds no latency (R-TXN-7).
  - **Serializable.** Every execution is equivalent to running all transactions
    one at a time, in commit-timestamp order. This holds across all groups.
  - **No stale reads.** A read sees every write that was acknowledged before
    the read began, for every key it reads. It makes no difference which
    client wrote, which node served the read, or how word of the write reached
    the reader (including channels outside Zeta).
  - **Strictly serializable within a group.** Operations and transactions
    that touch only one group are linearizable.
- **R-CONS-7** [DECIDED] **The one permitted anomaly.** Suppose:
  - transaction T1 is acknowledged before transaction T2 starts;
  - T1 and T2 touch disjoint sets of groups;
  - and neither reads nor conditions on anything the other writes.

  Then T2 MAY receive a lower commit timestamp than T1. A reader that runs
  **concurrently with both** may then observe T2's effects without T1's. Any
  read that starts after both are acknowledged sees both.
  - **The way around it.** If the order matters, T2 includes a condition on a
    record that T1 wrote, such as `exists` or `version`. T2 then touches T1's
    group and is ordered after T1 (R-TXN-7).
  - **Why it is allowed.** Removing this anomaly requires either a trusted
    bound on clock error (Spanner's commit-wait) or a central timestamp
    oracle (TiDB). Both conflict with the goals (E-0024).
- **R-CONS-2** A multi-page scan reads from a **consistent snapshot**. The
  cursor carries the snapshot timestamp, and a snapshot stays readable for at
  least `snapshot_retention` (`--history`, default 30 s *(tbd)*). A cursor older than that
  fails with `SnapshotExpired`. It never returns a mix of states.
  - [PROPOSED] **Held snapshots** (E-0152). Each page holds the scan's
    snapshot on the node that serves it for 60 s more
    (`--scan-idle-timeout`), so a scan runs as long as its pages come less
    than a minute apart, up to an hour in all (`--scan-max-age`).
    The client sends every page of a scan to the node it sent the first to,
    which its cursor names, while that node is live. A node holds at most 4096 snapshots; a scan
    it cannot hold, or whose node is lost, has only the history window. A
    snapshot nobody holds costs no history beyond the window.
- **R-CONS-3** **Read modes.** Every read (`get`, `get_by`, `scan`) takes a
  read mode. Consistent reads are the default. The other modes trade freshness
  for latency and spread the read load over every replica.

  | Mode | Guarantee | Served by |
  |---|---|---|
  | `strong` (default) | R-CONS-1: serializable, and sees every write acknowledged before the read began. | The group's leaseholder (R-HA-2); a scan by any replica (R-HA-7). |
  | `session` | Read-your-writes and monotonic reads within a client session. | Any replica that has applied the session's latest commit timestamp. |
  | `bounded(max_staleness)` | A consistent snapshot no older than `max_staleness`. | The nearest replica that is fresh enough. |
  | `as_of(ts)` | A consistent snapshot at exactly `ts`. | Any replica that has closed `ts`. |

  - [PROPOSED] **Nearest** (E-0155). A client sends scans, and reads in every
    mode but `strong`, to the live nodes, as the meta group's leader lists them
    (R-K8S-3), that hold the group (R-WIRE-2), in turn: to those in its zone;
    if there are none, to those in its region; if there are none either, to those in
    the leader's region, or to all where nodes name no region. So a strong scan
    crosses between regions as often as if it went to the leader, but for a replica
    that has not caught up (R-HA-7). The application or else the environment variables
    `ZETA_ZONE` and `ZETA_REGION` say where the client runs. While no
    live node is known to hold the group, any will do. It lists the nodes
    again every 10 s while it sends such reads, and uses its seeds until it
    has the first list. One it cannot reach gets none until it lists them
    again. A node that is not fresh enough, or does not hold
    the group, sends the read on to the leader.

- **R-CONS-4** **Non-strong reads are always consistent snapshots.** They are
  never torn or partially applied, even across groups. Staleness is always
  explicit and bounded; it is never silent or unbounded, as it is with
  Postgres read replicas. Each leader regularly publishes a **closed
  timestamp**, a promise that no new write will commit below it. A follower
  uses that timestamp to know which snapshots it can serve. A response reports
  the timestamp it was served at.
- **R-CONS-5** **Never fail because of freshness.** If no nearby replica is
  fresh enough for a `session` or `bounded` read, the read is sent to the
  leaseholder, or waits briefly within its deadline. It never returns an
  error or older data.
- **R-CONS-6** The client library tracks the session's latest commit timestamp
  automatically. The application only has to choose `session` mode.
  - **On the wire** (E-0139). A read request carries its mode; a
    `session` read carries the session's latest timestamp, the highest
    any of its responses reported. Every response reports a timestamp: a
    read's snapshot, or for a write the commit timestamp or a later one
    of its group. Any replica serves a non-strong read from a snapshot at
    or below its resolved timestamp: `session` and `bounded` at the
    resolved timestamp itself, if fresh enough. One that cannot serves a scan
    as R-HA-7 says, and sends any other read to the leader as R-WIRE-2 does
    any request (a redirect or a forward). The leader serves a `session` or `bounded` read it is not
    fresh enough for as a strong read, and makes an `as_of` read wait
    until its timestamp is resolved. A `session` or `as_of` timestamp more
    than twice the clock bound (R-TXN-7) ahead of the serving node's
    clock is refused as `INVALID_ARGUMENT`: no node gives one out, and no
    wait would resolve it.
  - **In the API** [PROPOSED]. A client reports the timestamp of the snapshot
    read with each scan page, and on request with each single `get` and
    `get_many`, also when there is no such record; not with the reads of a
    `batch`. An `as_of` read at it sees the same state. What was read is at
    most as old as its timestamp says, but for clock skew, and can be more
    recent: a leader that serves a read as a strong one reports the timestamp
    it read at (R-TXN-7), which can be behind its clock, and the data is current
    until the read ends.

### 3.3 Transactions [PROPOSED]

The model is "Redis MULTI/EXEC with WATCH", but it works across partitions and
keeps the guarantee of R-CONS-1.

- **R-TXN-1** A transaction is **non-interactive**. It is sent as one
  request: a list of **conditions** (R-API-1 conditions on any record, by
  primary key or unique-index key) and a list of **operations** (put,
  add_keys, remove_keys, delete, add, set_ttl) across any keyspaces and partitions. It
  commits all or nothing.
- **R-TXN-2** Nothing ever waits for a client in the middle of a transaction,
  as each arrives whole (R-TXN-1), and no transaction is refused or started
  again because it competes with another one. This removes the main cause of
  tail latency in interactive databases. A transaction waits only for those
  ordered before it on the same records (R-TXN-6).
- **R-TXN-3** A transaction whose records all live in one partition commits in
  **one consensus round**. A cross-partition transaction SHOULD also commit in
  one consensus round on the fast path (§6.3), and MUST commit within a bounded
  number of rounds.
- **R-TXN-4** Read-modify-write patterns are done optimistically. The client
  reads the records with their versions, then sends a `txn` whose conditions
  are those versions. If a condition fails, the result says which ones.
- **R-TXN-8** [PROPOSED] **Outcome.** The conditions are checked first,
  against the state before the transaction. If any fails, the result lists
  every failed condition with the record's current version, and nothing is
  applied. Otherwise the operations apply in order, each seeing the effects
  of those before it, and each with its own conditions; if one fails, the
  result names that operation and its error, and nothing is applied. An
  aborted transaction is a result, not a request error. A committed one
  returns the outcome of each operation. A transaction that is empty, or
  holds a value over the size limit, is refused as a request error. One that
  would make its group write or read too much (§2.3) is aborted at the
  condition or operation that goes past it, with `LimitExceeded`: a small
  request can rewrite many large records, and every replica does so in one
  commit. A transaction of conditions alone checks several
  records at once.
- **R-TXN-5** [OPEN, later] Optimistic interactive transactions, in the style
  of FoundationDB: read at a snapshot, buffer writes, and validate the read set
  at commit, with a bounded duration. They are not needed for v1.

### 3.4 Wire protocol and clients [PROPOSED]

- **R-WIRE-1** **Native protocol: protobuf throughout.**
  - **Transport.** TCP, with TLS optional. The exact frame and message
    definitions are `crates/zeta-proto/proto/zeta/v1/zeta.proto`, which is
    normative.
  - **Framing.** Each direction of a connection is one endless protobuf
    message, `Stream { repeated Frame frame = 1; }`: every frame is the
    byte 0x0A (field 1, length-delimited), its length as a varint, then
    one `Frame`, whose `oneof` holds a request or a response. A request carries its own `id`, which its response
    echoes. The id 0 is for what nobody waits for: a client's question whether the node is there, and a node's word that it is (R-HA-3). Frames are multiplexed and pipelined over one connection, and
    responses may arrive out of order. A frame is refused from its
    length and its first byte (the tag of the field its `oneof` holds),
    before the rest of its body is read, by closing the connection: a
    client's request over the limit of §2.3, a replica message before the
    hello, a hello or probe over 1 KiB, anything over 2 GiB. The settings
    of nodes may differ for a while, so what one sends another after the
    hello is only limited by what the highest settings allow. So is a frame that does not
    decode. A `Frame` has one field, so a conforming encoder writes that
    field's tag first.

    ```text
    0x0A | varint length | Frame { request | response }
    ```
  - **Bodies.** Every message body is **standard protobuf (proto3)**, defined
    in `.proto` files that are the published API schema. Any protobuf tool can
    decode the messages, and clients in any language get generated code.
  - **Large blobs.** Values are carried as protobuf `bytes` fields. The server
    reads them in place from the receive buffer and never copies them.
  - **Hand-written code.** On the hot path the server MAY use a decoder or an
    encoder that is hand-written or generated for zero allocation, provided it
    accepts exactly the protobuf wire format, or writes the very bytes that a
    generated encoder would (R-EXEC-2). It encodes the records of a scan so.
  - **Evolution.** The protocol evolves by protobuf's own rules: field numbers
    are never reused, and unknown fields are ignored.
  - **Between nodes.** Nodes read and write the same stream, with frames
    of `zeta.internal.v1.NodeFrame`, a superset of `Frame` that adds a
    replica message, a hello, a probe and a probe reply in fields the
    public `Frame` reserves. A replica message names its group, carries
    the sender's HLC (R-TXN-7) and holds either a Raft message (raft-rs's
    own encoding, as `bytes`) or one of Zeta's replication messages. A
    node opens each connection to a peer with a hello, sent at once; the
    peer closes one that sends replica messages before a hello. A probe
    comes alone on a connection of its own, and is answered with one
    probe reply, after which the connection closes.
- **R-WIRE-5** **gRPC gateway.** Each node also exposes the same `.proto`
  services over gRPC. It is for tooling (`grpcurl`, Postman, service meshes)
  and for languages that have no native client yet. It has the same semantics
  and is slower. It is on by default and has no configuration of its own.
- **R-WIRE-2** **Smart clients.** A client caches the partition map and sends
  each request straight to a node that can serve it, which saves a network
  hop. Any node also accepts any request and forwards it, so a simple client
  works too, and a stale map costs a redirect, never a wrong answer.
  - A request with `no_forward` set is answered
    `NOT_LEADER` with the leader's address instead, so a smart client
    learns where to go. A node forwarding a request sets it, so a
    request is forwarded at most once.
  - Every node knows where to forward, whether it holds a replica of the
    group or not: each leader tells all nodes which groups it leads, on
    each change and once a second (E-0256). About a keyspace it does not
    know, it asks the meta group's leader where that is, and forwards the
    request there.
  - `NOT_LEADER` also names the group that the request is for. A keyspace
    may have moved since the client learned where it is (R-PART-8); the client
    then goes on with that group. In a batch, this concerns single writes.
  - A transaction across groups may go to any node, which sends each group its
    part. A client that knows its region sends it to a leader there if one of
    the groups is led there, and otherwise to the first group's. That saves a trip between
    regions. It goes by the last list of nodes, and no transaction waits for one. After
    one that failed at such a leader, they go to the first group's until the next list.
  - A node also tells clients which nodes hold each group, as the leaders
    announce it (E-0258). A client sends what any replica may serve (scans,
    reads that need not be strong, change feeds) to a live one of those, near
    it if it can (R-CONS-3). One that knows less sends it to any live node,
    which serves it or passes it on.
  - A forwarded request keeps its deadline and its origin (R-API-6). If
    the forwarding node loses its connection to the leader after sending,
    the outcome is unknown, as for any request (R-API-5). One that cannot
    be queued for the leader at once is refused as `OVERLOADED`
    (R-LAT-2).
- **R-WIRE-3** There is a small HTTP endpoint for admin, health and metrics.
  It is never on the data path.
  - [PROPOSED] It listens on its own port: the client port plus 1000
    (8400 by default), or where `--admin` says (`off`: none). It answers `GET
    /healthz` (liveness), `/readyz` (readiness, R-K8S-5), `/metrics`
    (Prometheus's text format, R-OBS-1) and `/status` (plain text,
    R-OBS-3). A node that cannot open it still serves data.
- **R-WIRE-4** [OPEN] Which client languages, and in what order. Rust and Go
  exist (E-0221); then likely TypeScript, Java and Python.
- **R-WIRE-6** [PROPOSED] **Every client library is complete.** Each offers
  every operation of §3 meant for applications, with the same guarantees,
  retries and errors (R-API-5, R-API-6, R-CONS-3..6, R-CDC-1..4), in the form
  its language's users expect. A change to one, or to what they rely on,
  reaches all in the same commit.

### 3.5 Change data capture [PROPOSED]

CDC lets a consumer hold the same state as the database: the current state
first, then incremental changes (E-0131, `proposals/cdc.md`). It
delivers each record's latest state, not necessarily every intermediate
version.

- **R-CDC-1** `subscribe(keyspaces[], filter?, from)` streams the state of the
  chosen keyspaces. `filter` can narrow it to a primary-key prefix or range.
  `from` is `beginning` (every live record, then changes), `now`, a
  timestamp, or a cursor. After a cursor, it delivers every record whose
  state changed since, at its latest state; a record changed several times
  between two watermarks may be delivered once.
- **R-CDC-2** Each event carries: keyspace, primary key, kind (`put` or
  `delete`), and for a `put` the record's value, key set, version and
  expiry; and the commit timestamp of that state. Events carry no
  transaction id and no previous value. After a `set_ttl` (R-API-10) an
  event repeats the version of an earlier one, with a new expiry.
- **R-CDC-3** **Ordering and watermarks.** Events for one record arrive in
  commit order. The stream regularly emits **resolved-timestamp
  watermarks**: once a consumer has applied every event before watermark T,
  its state for the subscribed keyspaces and filter equals the database's
  at T. A consumer can therefore build a transactionally consistent view as
  of each watermark.
  - [PROPOSED] **Expired records** (R-API-9). An expiry is reported as a
    `delete` when the record is deleted, which is some time later. Until
    then the consumer holds the record with its expiry, and leaves out of
    its view at T those whose expiry T has reached.
  - **Across groups** (E-0140). A group's feed is exact only at its own
    watermarks, and holds each record's latest state rather than older
    ones. A subscription over several groups therefore ends their rounds
    at one timestamp, and emits a watermark only when all of them have
    reached it.
- **R-CDC-4** **Resume without gaps.** Every event and watermark carries an
  opaque cursor. Reconnecting with a cursor continues from that point:
  delivery is at least once, and no change of state is missed. A client's
  cursor over several keyspaces records them and its key bounds, and is
  refused for others, which would miss what the first subscription left out.
- **R-CDC-5** **Retention.** Live records need none. Deletions are kept as
  markers for `cdc_retention` (default 24 h *(tbd)*), or as many as a size
  allows. If a cursor is older than the oldest marker kept, the subscription
  fails with `CursorExpired`, and the consumer subscribes again from
  `beginning`.
  - [PROPOSED] (E-0141, E-0153, E-0228) Two node settings, either or both:
    `--cdc-retention`, how long, at least a minute, and
    `--cdc-retention-size`, about how much all markers may take on a node,
    before compression. Whichever keeps less applies. With neither, a day;
    with a size alone, there is no limit in time. The oldest go first,
    across all of a node's keyspaces, but the last minute is always kept.
    Each log entry carries the retention its leader arrived at, and every
    replica purges by the entry's value, so replicas keep the same markers
    even while nodes differ. Each group purges older markers about once a
    second, a bounded number at a time. While some are left it goes on in
    each batch of writes, faster than batches add new ones, and an idle
    group's leader proposes entries for it. A round reads the
    markers as of its own watermark, so it expires only once that falls out
    of the history kept. A cursor expires once it is below how far the purge
    has gone, whether or not a deletion it needed was purged.
  - **Switching it off** (E-0132). A change feed costs each write about as
    much as one more secondary index. `create_keyspace` takes an optional
    `changes` flag saying whether the keyspace keeps one; unset, the
    cluster's default applies, which is on. It is fixed when the keyspace
    is created. A keyspace without a feed cannot be subscribed to.
- **R-CDC-6** CDC MUST NOT affect foreground latency (R-LAT-1). Subscriptions
  are served from followers where possible and run on a budget.
  - (E-0140) Any replica serves a page of a feed from what it has
    resolved, and sends one it cannot to the leader as R-WIRE-2 does. A
    node reads a bounded number of pages at once and refuses others as
    `OVERLOADED`. A page is bounded in entries and in bytes (§2.3).
  - [PROPOSED] (E-0339) A request may let the node **wait for a change**, up
    to a time it gives, which the node limits. The answer then holds the first changes to come, or
    none and the latest watermark. Only this request waits: the node remembers
    nothing once it has answered (R-CDC-7). A bounded number wait at once, and
    others are answered at once. A subscription to one keyspace asks this way
    once nothing is new, so that a change arrives within some 10 ms
    *(tbd)*. One to several polls, at most 200 ms apart *(tbd)*, since its
    watermarks need all of them at one timestamp.
- **R-CDC-7** [DECIDED] **Clients keep their cursors** (E-0122). The server
  stays stateless: it keeps no subscriptions and no consumer positions, and a
  consumer resumes by presenting the last cursor it processed. Durable named
  subscriptions with consumer groups, if ever needed, are built on top of
  `subscribe` rather than in the core. Adapters that forward changes to Kafka,
  NATS or webhooks are built outside the core, on top of `subscribe`.

---

## 4. Performance and latency predictability

### 4.1 Targets [DECIDED: beat Postgres; numbers tbd]

- **R-PERF-1** **The Postgres baseline.** Compare against Postgres on the same
  hardware with **equivalent durability**: `synchronous_commit=on` and a
  synchronous standby in another zone, which gives RPO 0. For every standard
  workload below, Zeta MUST beat Postgres, measured as R-PERF-5 says: a higher
  throughput in every setup that runs the workload, and a lower p99 in the
  typical setup (E-0306).
- **R-PERF-2** **Scale.** A reference cluster *(tbd: e.g. 9 nodes × 8 vCPU,
  NVMe, 3 zones)* sustains **≥ 100k writes/s** of workload W2. Throughput grows
  roughly linearly as nodes are added.
- **R-PERF-3** **Accelerated soak.** Run a steady W5 load for 1 h *(tbd)* on a
  small dataset, so that the dataset is overwritten at least 10× *(tbd)*. That
  drives compaction, garbage collection and old-version cleanup into steady
  state much faster than real time would. The p99.9 of the last 10 minutes MUST
  stay within 1.5× *(tbd)* of the p99.9 of the first 10 minutes after warm-up.
  Postgres typically fails this as autovacuum, bloat and checkpoints set in.
  It is in the **extended** tier and runs only on explicit request (§10.1). A
  24 h soak is the eventual target, once the infrastructure exists.
- **R-PERF-4** [PROPOSED] **Scale up with cores.** A node uses the cores it
  is given. On a load spread over its groups, a node's throughput grows
  roughly linearly from 2 to 64 cores *(tbd: the slope and the reference
  workloads)*, and more cores never lower throughput or raise p99. Threads
  share as little as possible on the request path: no lock, queue or
  structure that every write passes through, unless a benchmark shows it
  costs nothing at the core counts measured. How is open: thread-per-core
  with nothing shared (R-EXEC-1), replica threads that each run several groups, a
  pipeline split across threads, or parallel execution within a group
  (E-0098, T-040). Today a node runs replica threads that each run several groups
  (E-0103); the others stay open.
- **R-PERF-5** [PROPOSED] **How databases are compared.** By a closed loop:
  a fixed number of requests is out at all times, each followed by the next
  once it is answered. There are four setups:

  | Setup | Connections × requests in flight on each | Values | Workloads |
  |---|---|---|---|
  | typical | 32 × 1 | 1 KiB | all |
  | busy | 32 × 64 | 1 KiB | all |
  | small values | 32 × 64 | 128 B | W1–W5, W9 |
  | large values | 32 × 64 | 16 KiB | W1–W5, W9 |

  - **Data larger than memory** is a setup of its own, for Zeta alone:
    4,000,000 records of 1 KiB on nodes of 1 GiB, 32 × 64.
  - **Connections** are network connections to the whole database, not client
    objects, and about as many for each. They are counted during the run and
    recorded with the result. A database whose client library decides the number
    itself is noted with the results.
  - **Two rounds**, in which the databases take turns. Results give the
    median and the range. Where the two disagree, more are needed before anything
    follows from them. Results of a database that has not changed may be
    kept and shown beside newer ones of Zeta from the same machine, if both are
    dated. If more than 0.1% of the requests fail in a round,
    the result does not count.
  - **At least 20 s per measurement**, so that every database also does work it
    puts off, such as checkpoints and compaction (E-0332, E-0333). A comparison may leave
    out the setups for small and large values, and says so.
  - **In Docker**, the servers and the load generator, with the same limits on
    CPU and memory for each database. A native run is never compared with one
    in Docker.
  - **What it cost** is recorded with each result: the CPU time, the memory
    held and the bytes written to and read from the disk, of every database
    node over the measured time, and the CPU time of the load generator. All
    are the kernel's counts for the container, so they mean the same for every
    database. Runs on several machines do not record them yet.
  - **On an SSD.** A RAM disk may serve to try something out while optimizing,
    but only a run on an SSD decides.
  - **What the latencies leave out.** While a server stalls, a closed loop
    sends it nothing, so its latencies understate what an application
    would see. At 32 × 64 they also include waiting in line, above all
    where a database runs one request at a time per connection. Results say so.
  - **A fixed rate** is for Zeta alone: whether its latency is steady,
    what it does under overload (R-LAT-2) and during failover. Requests fall due
    on schedule whatever happened to earlier ones, and each one's latency
    counts from when it fell due.

Standard workloads (1 KiB values unless stated otherwise):

| ID | Workload |
|---|---|
| W1 | Point read by primary key |
| W2 | Insert with 2 secondary keys |
| W3 | Update value (key set unchanged) |
| W4 | Index range scan, 100 records; 10 with 16 KiB values, as 2,048 answers of 100 would take over 3 GB at once |
| W5 | Mixed: 70% W1, 20% W3, 5% W2, 5% W4 |
| W7 | Ledger transfer: move an amount between two accounts and record the transfer, all or nothing, never overdrawing; afterwards the balances must sum to what they started at. A database without transactions across records (ScyllaDB) does this and W8 step by step, undoing on failure, and results say so (E-0306) |
| W7z | W7 with the accounts drawn from a Zipf distribution, so a few are hot; on request |
| W8 [PROPOSED] | Place an order: read the prices of 1–5 items, check their stock and the customer's credit, take the stock, charge the customer and record the order and its lines, all or nothing. Items are drawn from a Zipf distribution, so a few are hot. Each system places it the way an application on it is normally written; for Postgres and MariaDB that is an interactive transaction that locks the rows it changes. Afterwards the stock taken and the credit spent must match the orders (E-0161) |
| W9 [PROPOSED] | Filtered index scan: of a tenant's 100 tasks, read the 10 in one status, with an index on the tenant and none on both. The tasks are records of their own, as many as the others and loaded only when W9 begins, so the workloads before it run on the same data as without it. A database that filters does so itself; for one that does not (TiKV, FoundationDB), the client keeps the status in the index entry and reads only the tasks that match (E-0344) |

W6 was never built. W7 with its accounts and transfers in several groups
takes its place.

The other value sizes [PROPOSED] show the per-request overhead that dominates
small values, and the bandwidth and compaction cost of large ones. The data is
held near the same size at every value size (200 MiB, as 200,000 records of
1 KiB), so that a run measures the value size and not a dataset that outgrows
the cache. W7 and W8 keep their own row shapes (E-0191).

Latency targets, measured at the server and excluding the client's network hop:

| Metric | Target |
|---|---|
| Point read (on the serving replica), p99 / p99.9 | ≤ 0.5 ms / ≤ 1 ms *(tbd)* |
| Single-partition write, p99 | ≤ cross-zone RTT + fsync + 0.5 ms *(tbd)* |
| p99.99 / p50 ratio, any op | ≤ 10× *(tbd)* |

- **R-LAT-1** Those targets MUST hold **at all times** at up to 80% of the
  throughput measured in the busy setup (R-PERF-5). That includes compaction,
  garbage collection, snapshotting, follower catch-up, CDC, node joins, splits and rebalancing. The only
  exception is node or zone failure, which is covered by R-HA-3.
- **R-LAT-2** Above capacity, the server MUST **shed load with a fast error**
  (`Overloaded`, with a retry hint) instead of queueing without bound. Every
  queue is bounded. The hint, `retry_after_ms`, is given when the server
  knows the wait: a write refused by pacing (R-LAT-4) is told when the
  writes admitted before it will have gone. A full queue gives no hint.
  A node also limits its client connections: past the limit, a new one's
  first request is answered `Overloaded` and the connection closed.
  Connections between nodes are never refused.

### 4.2 Eliminated latency hazards [DECIDED in principle]

| Hazard (as seen in e.g. Postgres) | How Zeta removes it |
|---|---|
| Query plan changes | There is no planner. Every request names its access path explicitly (R-DATA-6). |
| Queries without an index | Impossible: every read goes through the primary key or a declared index. |
| Autovacuum / GC debt | Old versions are reclaimed by **paced** work tied to the write rate. Debt cannot build up silently. |
| Checkpoint I/O storms | Flushes and compaction run on a fixed I/O and CPU budget per unit of foreground work. |
| LSM write stalls | Writes are slowed smoothly to the rate storage absorbs (R-LAT-4), and compaction is paced deterministically, so it never falls behind far enough to stall (see §5). |
| Lock waits behind slow clients | Transactions are non-interactive (R-TXN-2). |
| Lock contention | Partitions use a single writer, and threads are pinned per core with shared-nothing state (§4.3). |
| GC pauses | Rust; no runtime garbage collection. |
| Allocator stalls / OOM | Memory is bounded and allocated up front (§4.3). |
| Unbounded queueing | Bounded queues, deadlines (R-API-3), load shedding (R-LAT-2). |
| Hot partition | The report names it (R-OBS-7), and an operator splits or moves shards (R-PART-2). |

- **R-LAT-3** Every background activity MUST have an explicit, bounded budget
  and MUST be scheduled on the same deterministic scheduler as foreground work.
  "Run when idle, catch up when behind" is forbidden.
- **R-LAT-4** [PROPOSED] Writes are not admitted faster than storage
  absorbs them for long. When storage falls behind (more memtables or level-0
  runs than normal work leaves, or, with `--ack memory`, a log more than
  half its bound of batches ahead of its fsyncs, E-0188), on the leader or on
  enough followers that no quorum keeps up, the leader slows the
  writes it admits smoothly: to the rate of the last seconds, times what is
  left before the hard limit, where writes stop, over what is used of it. So a
  small debt hardly slows anybody, and a large one is not left to reach the
  limit (E-0345). Writes that wait follow the debt as it changes. One that
  cannot be admitted in time to commit before its deadline is rejected with
  `Overloaded`, unexecuted: at once if that can be told when it arrives, else
  when half of its time is over (R-LAT-2,
  R-API-5), and a rejected write does not delay later ones. A transaction
  across groups is paced once, by the node that coordinates it, before any
  group hears of it (R-TXN-6). The hard
  limits remain only as a backstop. The pacing is deterministic: it
  depends only on the debts, times and write sizes it is given (E-0071).
  With several times more writes than storage absorbs, the debt can still
  meet the hard limits for moments.

### 4.3 Execution model [PROPOSED]

- **R-EXEC-1** **Thread-per-core** and shared-nothing. Each core owns its
  partitions, its I/O queue and its memory. Cores exchange messages; they do not
  take shared locks on hot paths.
  - [PROPOSED] A read that has to wait for the disk does so on a thread for
    that, of which there is a bounded number, not on one that serves other
    requests (R-LAT-1, E-0337).
- **R-EXEC-2** Memory is allocated **at startup**, sized from configured
  limits. No allocation on the hot path after startup. Exceeding capacity
  sheds load (R-LAT-2); it does not grow memory.
- **R-EXEC-3** All I/O, time, randomness and networking go through interfaces
  that can be swapped for a deterministic simulator (§10.2). On Linux the
  production I/O backend SHOULD use io_uring with O_DIRECT.

---

## 5. Storage engine [DECIDED]

Requirements, whatever the design:
- **R-STOR-1** Every on-disk structure is checksummed. Any corruption that is
  detected is reported and repaired from a replica. Corrupt data MUST NOT be
  served.
- **R-STOR-2** The on-disk format is versioned. A new version reads data
  written by version N-1.
- **R-STOR-3** Writes are durable once they are acknowledged: fsync or
  O_DIRECT+FUA, with group commit. By default an acknowledged write is on
  stable storage on a majority of replicas (E-0051).
  - [PROPOSED; design OPEN, Q-26] **Relaxed durability**, by explicit
    choice only: a write is acknowledged once it is held in memory, and
    reaches the disk in the background within a stated bound. It MUST
    state exactly what a crash can lose (for example, the writes of the
    last few milliseconds if a majority of replicas lose power at once),
    report how far the disk lags, and never be the default. Open: a
    majority in memory or the leader alone, the bound on the lag, and how
    the mode is chosen without adding configuration (R-K8S-4) (E-0070).
    Proposed (E-0183, proposals/durability-modes.md): one setting, `ack`,
    says what a write waits for (E-0187). `disk`, the default, is the
    rule above. The others are opt-in: `memory`, acknowledged once in
    the process memory of a majority and fsynced as soon as each node's
    log writer can (E-0189), losing writes only if a majority fails at
    once, at least one of them stopping uncleanly; `leader`,
    acknowledged by the leader under its lease, losing the writes no
    follower had if the leader fails, with reads still seeing only
    majority-committed state. Raft's term and vote are fsynced in every
    mode. An entirely ephemeral cluster for caches, writing nothing to
    disk, not even the Raft log, is deferred. `memory` exists as a
    provisional node-wide setting (`--ack memory`, E-0185) until a
    keyspace can choose it.
    A graceful stop makes the log durable before the process exits and
    records that it did. A node that starts without that record (a
    crash, an OOM kill, a power loss) neither votes nor campaigns until
    it has caught up: it asks the leader how far the group has committed,
    the leader answers once a majority confirmed that it still leads, and
    the node's log has to be committed that far. When asked, the leader
    stops counting what the node had acknowledged before (E-0257). Having heard from
    no leader for ten election timeouts, it votes anyway;
    until either it is not ready. A node's log is at most about 1280 log
    batches ahead of its disk (a queue of 1024 and the batch being
    written), whose bytes `zeta_log_unsynced_bytes` reports. What a failure can
    lose is the writes acknowledged but not yet on disk, when a majority
    fails at once, counting nodes that are down, stalled or cut off while
    another recovers: in a three-node group, one node stopping uncleanly
    while another is down.
- **R-STOR-4** It supports snapshot reads at a timestamp (MVCC), as R-CONS-2,
  R-CONS-3 and R-CDC-3 require.
  - [PROPOSED] Every version carries its commit timestamp (R-TXN-10). Storage
    keeps every version newer than `snapshot_retention` (R-CONS-2) behind the
    group's last commit timestamp, plus each key's newest version older than that. A replica
    serves a read at a timestamp only from its history floor on, and fails
    it with `SnapshotExpired` below. The floor is that horizon, or the
    group's last commit timestamp if earlier (a group that has not
    committed since lost no history), but never below the commit timestamp
    of the group snapshot it last installed.
- **R-STOR-5** One node hosts thousands of partition replicas. They share one
  storage engine and one write-ahead log per node, with no per-partition files
  and no per-partition fsync.

Options:
- (a) **LSM with deterministically paced compaction**, as in TigerBeetle:
  compaction work is spread evenly over each batch of writes, so debt is
  bounded by construction. Writes are fast and MVCC fits naturally.
- (b) **Copy-on-write B+tree**, as in LMDB: very predictable reads, but higher
  write amplification and a single writer.
- (c) **Bw-tree or B^ε-tree** variants: more complexity.

Decided (E-0046): (a), as Zeta's own engine, and **the replication log
doubles as the storage WAL**: the engine has no log of its own, records
the log index each commit applies, and after a crash holds exactly the
state at its last durable index; the log replays the rest. Compaction is
leveled, as in RocksDB (E-0057); pacing it deterministically per batch of
writes, as in (a), is still to do (ROADMAP).

[PROPOSED] **Large values are kept apart from the tree** (E-0102): values
of 512 bytes or more, a setting, are written once to a blob file when their memtable
is flushed, and the tree holds a checksummed pointer, so compaction moves
keys and pointers rather than large values. Only the value goes there: a record's
version, index keys and expiry stay in the tree, so a write that replaces or
deletes a record, or checks its version, does not read the old value. Values are never rewritten for
order (E-0172, reversing E-0165): each file holds its values in key
order, so a scan reads the values a file holds for its next keys
together, in a few kilobytes at a time, rather than one read per value.
Garbage in blob files is collected
by compaction: a compaction copies the live values out of files at least
half garbage, within a bounded budget, and a file nothing points to is
removed once a durable manifest no longer names it. The threshold is a setting
(R-K8S-4, E-0340), as what it trades depends on the workload: a larger one keeps
values beside their neighbours, which scans read faster, and has compaction
rewrite them. A change applies to what is flushed from then on.

---

## 6. Distribution and high availability

### 6.1 Failure model [PROPOSED]

The system tolerates, with no data loss:
- the loss of any single **availability zone** (all of its nodes and disks);
- the loss of any single node or disk, crash-stop;
- silent disk corruption on a minority of replicas (R-STOR-1);
- network partitions, message loss, reordering and duplication;
- clock skew of any size. **Correctness MUST NOT depend on clock accuracy.**
  Clock quality may affect only freshness and lag: how fresh follower reads
  can be (R-CONS-4), and how quickly CDC watermarks advance (R-CDC-3).
  Leaseholder leases rely on a bounded clock *rate* drift, which ordinary
  hardware provides. If that bound is broken, they MUST fall back safely
  (R-HA-2).

### 6.2 Partitioning [DECIDED: partitioned, no single leader; details PROPOSED]

- **R-PART-1** Every record and index entry lives in **one ordered keyspace**
  (`shard | index_id | key…`). This keyspace is divided into contiguous
  **shards**. Each shard belongs to a **group**, which replicates its shards
  independently of the other groups. A shard's number is its own and says
  nothing about its group, and all that is stored for the shard lies under it
  (E-0319), so it can be given to another group (R-PART-8). Until R-PART-2
  exists, a shard is a whole keyspace. A secondary index is
  therefore **global**: its entries are spread across shards by index key, not
  kept next to their records.
- **R-PART-2** Shards can be **split and merged**, and moved between groups
  (R-PART-8). Zeta reports what would help (R-OBS-7), and an operator
  decides: nothing is split, merged or moved by itself because of its size or
  load, as that changes performance when nobody expects it (E-0327).
  - Replicas and leadership are **spread automatically** over the nodes
    there are (R-PART-7), which depends on their number and not on use.
  - All of this is paced (R-LAT-3).
  - **Later option.** [OPEN, later] Splitting, merging and moving
    automatically. The design MUST NOT rule it out: whoever decides, the steps
    are the same.
- **R-PART-3** **Every node is active.** Write coordination for groups is
  spread evenly across nodes and zones, or if they have a home, over the nodes
  there (R-PART-9). Losing one node affects only the
  groups it coordinated, about 1/N of them. No component is a cluster-wide
  single leader or a throughput bottleneck. This includes metadata: the
  partition map is itself a replicated group that clients cache (R-WIRE-2).
- **R-PART-4** [OPEN] **Co-located indexes**, an optional optimization: an index
  declared as co-located stores its entries under the record's own key prefix
  (e.g. by tenant). Writes then stay in a single partition, at the cost of a
  hot tenant being unable to split past its prefix. Revisit after
  benchmarks of W7 across groups.
- **R-PART-5** [PROPOSED] **As many groups as are asked for** (E-0323; step M2 of
  `proposals/multi-raft.md`, E-0084). Until R-PART-2:
  - **Count.** A cluster has a number of groups **in use**, the groups 1 to N,
    which keyspaces are in, and the meta group beside them (R-PART-6). It is
    created with as many as the nodes that found it, unless told otherwise, one for each
    to lead: more would only make more transactions cross groups (E-0322).
    An operator changes it at any time (`zeta groups N`), and nothing else does.
    Each group is its own Raft log, on as many nodes as the replication factor
    says (R-HA-1).
  - **More.** Groups that are missing begin, each on as many nodes as the
    factor says, or as there are if they are fewer, and only once that many are up.
    They begin empty: new keyspaces go there first, and an operator moves
    others (R-PART-8).
  - **Fewer.** The keyspaces of the groups after the Nth go to those in use, all
    of a group to the same one, as some may be used together. A
    group that was emptied stays, as a **spare**: it takes no keyspaces until
    it is to be in use again. No group ever ends, so a number means the same log
    for good.
  - **Nodes learn of groups** from the table of placements (R-PART-7), as clients
    do from any answer that names one. Neither has to be told how many there are,
    and no node has to be restarted.
  - **First replicas** (E-0259). Group r is founded on consecutive nodes,
    in the order of their slots, starting with the one at place r modulo
    their number. The nodes that found a cluster do not know each other's
    zones yet: replicas then move to where R-HA-1's rule about zones holds
    (R-PART-7).
  - **Placement.** A keyspace lives wholly in one group, which the meta
    group chooses when the keyspace is created (R-PART-6), and which changes
    only if an operator says so (R-PART-8). Its records,
    index entries and catalog entry are in that group, so a write never
    spans groups because of an index.
  - **Routing.** A request goes to the leader of its keyspace's group. A
    node that does not lead that group forwards the request there, or
    answers `NOT_LEADER` with that group's leader if the request asks
    not to be forwarded (R-WIRE-2). A client learns how many groups the node knows, the
    leaders a node knows of, the groups the node leads itself, those of the
    keyspaces it names, and the largest request the node takes (§2.3), with
    a topology request, and caches the keyspaces' groups.
  - **Transactions.** A transaction whose keyspaces lie in different
    groups goes to the group of its first condition or else of its first
    operation, or to a nearer leader of another one (R-WIRE-2), and the node that receives it coordinates
    it across the groups (R-TXN-6). It is sent in a session as any other
    (R-API-6).
  - **Versions** are commit timestamps (R-DATA-11), comparable across groups.
  - **Leaders.** A group is to be led by the first of its voters that can take
    over, in the order in which the table of placements names its replicas. The
    table orders them by the group's home (R-PART-9) and makes every
    node the first of about as many groups (R-PART-3, R-PART-7). The meta group's
    come in the order of its home, and then of their slots.
    A leader that has held a group for three election timeouts hands it
    to a voter before it on that list. A voter can take over if it answered
    within the last two heartbeats and has all that the log held one heartbeat
    before: it gets the rest during the transfer, while the group takes no
    writes. Having the whole log would be too much to ask, as under constant
    writes a distant voter never has it. A leader does not hand over to a node
    whose table of placements is newer than its own, as that node may
    hand the group back. A node that stops, or whose
    replica is to go, hands over in the same order, but to the most caught-up
    voter if none can take over at once. A transfer that failed is not tried
    again for three election timeouts, unless the node is stopping, and the leader
    first has itself elected for a new term, as it may have no lease in the old one
    (R-HA-2a). Replicas on removed nodes are last on every list. Zones are not
    considered for leaders.
- **R-PART-6** [DECIDED by the owner, 2026-12-19, changed 2026-12-24]
  **The meta group** (step M3 of `proposals/multi-raft.md`, E-0144,
  E-0250). Group 0 is the meta group. It holds the **directory**: every
  keyspace's definition, which is its id (its shard's number), its indexes,
  its change-feed setting, the group that owns it and, while it moves, the
  one it goes to. It never holds a
  keyspace itself. There is one meta group, and it never splits.
  - **Members** (E-0259). Every node has a replica of the meta group. Up to
    five of them vote, or as many as the replication factor if that is more;
    the others are learners. A lower factor takes no vote away. One of those becomes a voter when there are too
    few, but none if that made an even number of three or more: it would
    only make each majority larger. A removal can leave an even number. Votes
    are spread over regions and zones as replicas are (R-PART-9): the best placed
    learner is first to get one, and once enough vote, one that is better placed
    than a voter changes places with it, in one step, while both are up.
  - **Schema changes** go to the meta group, and nowhere else. Creating
    a keyspace places it in the group that holds the fewest keyspaces,
    the lowest-numbered on a tie, of those with the home it asks for
    (R-PART-9), and gives it the next number, which no other ever gets.
  - **Installing.** Every other group installs the definitions of its own
    keyspaces from the directory, as a command in its own log, so that
    its replicas apply writes against the same definitions in the same
    order. Its leader proposes the install once its replica of the meta
    group shows the group behind. An install applies only after as many
    installs as it names, so one computed before another applied changes
    nothing, and never replaces a definition with an older one.
  - **Answers.** A schema change is answered once the keyspace's group
    has installed it, so a request after it finds it in place. A request
    for a keyspace the directory holds but its group has not installed
    yet waits for the install, up to its deadline. A request for a
    keyspace a node's directory does not hold goes where the meta group's
    leader says it is (R-WIRE-2). It is answered `KEYSPACE_NOT_FOUND` only
    on that leader's word, given once its directory holds every committed
    change and still lacks it; with no such leader, `NOT_LEADER`.

- **R-PART-7** [PROPOSED] **Placement** (E-0262, E-0263, E-0265). The meta group holds
  the **table of placements**: the replication factor, how many groups are in use (R-PART-5) and, for each other group,
  the replicas it is to have, on which nodes, those that are to leave, and
  whether the group has carried that out. Its
  leader decides what the table says; the groups carry it out. The meta group
  itself is on every node and not in the table (R-PART-6).
  - **Identities.** The table gives each new replica its id, one that no
    replica of the group had on that node. A replica belongs to a node's data:
    if the node loses it, the replica is gone, and its place gets a new one.
  - **Carrying it out.** Each group's leader moves the group's members towards
    the table, one change at a time (R-REPL-4): it adds what is missing, and
    once that is caught up, puts it in the place of a replica that is to go.
    If there is none to go, it only promotes it, and if there is none to add, it
    removes what is to go once all replicas the table names vote. So a group has no fewer replicas with its
    data while it moves than before. A node takes up the replicas the table gives it,
    and deletes one (R-REPL-4c) only once the table no longer names it, which
    is after the group does without it for good.
  - **A group begins** when the table first names it. Each of its first
    replicas founds it with all of them as its members, as the nodes of a new cluster do with
    its first groups, and none of them is given up before the group
    has carried that out.
  - **A move that fails is undone.** If a new replica's node is lost before the
    group has carried out its entry, or a replica's node loses its data
    meanwhile, a replica that was leaving stays instead, if its node has it.
    Only without one does the group get another new replica, or, if there is no
    node for that, make do with one fewer.
  - **Old copies.** Nodes act on their own copy of the table, which may be old.
    A group's members therefore record the version of the table they follow, and
    no leader with an older one changes them. A node deletes no replica by a
    copy older than the replica.
  - **What it aims for**, in this order: no replica on a node that was removed
    or that lost its data; each group on as many nodes as the factor, or on all
    if there are fewer; the replicas of a group in different zones, as far as
    there are enough; every node with as many replicas as the others, give or
    take one; every node the preferred leader of as many groups, or of as many as the
    others in its region if they have a home (R-PART-3, R-PART-9). In several
    regions, R-PART-9 says how they are shared out first, and zones count within
    each. Spare groups do not count for the last three. The order of a group's replicas follows its home
    before all else, as that moves none, once none of its shards is on its way.
  - **What it leaves alone.** A node that is only down keeps its replicas
    (R-HA-5) and gets no new ones. A group moves one replica at a time, and a
    node takes up one at a time, except for those it lost with its data and
    those that a move cannot go on without. Moves for balance wait until no
    group lacks a replica.

- **R-PART-8** [PROPOSED] **Moving a shard** (E-0321,
  `proposals/shards-and-groups.md`). An operator can move a keyspace's shard to
  another group (`zeta shards move`). Nothing moves by itself because of how it
  is used.
  - **Between which groups.** Between any two in use. If both have their
    replicas on the same nodes, no data is copied. If not, the shard goes to a
    spare group on its own nodes, that group's replicas move to the others' nodes
    (R-PART-7), and the shard goes on from there: its data is copied once to each
    new node. While a shard changes hands, the replicas of both groups stay where
    they are. Several shards may be on their way at once, and those that
    go the same way go together. A move to where the shard is does nothing.
  - **Nothing changes for clients** but the time it takes. Every guarantee of
    this document holds across a move: the order of transactions (R-TXN-6),
    what a session remembers (R-API-6), change feeds and their cursors
    (R-CDC-1), expiry (R-API-9) and reads in every mode (R-CONS-3), except that
    history from before the move may be gone sooner, which is refused as
    `SNAPSHOT_EXPIRED`.
  - **Requests wait** while the shard changes hands, and then go to the group
    that has it (R-WIRE-2). They do not wait for a node that is down: a group
    that cannot give the shard within a few seconds goes on with it, and the move
    is tried again once all of the group's nodes are up.
  - **A move goes on** until the shard is there or is sent elsewhere, whoever
    leads and whether or not the operator still waits. An operator whose time is up is told
    that it goes on.
  - **One owner at a time.** At every point of the order of transactions, one
    group has the shard. What it had before that point is complete before
    the next group changes it, on every node, also one that lags, crashes, or
    goes on from a snapshot.
- **R-PART-9** [PROPOSED] **Homes** (approved by the owner on 2026-12-31,
  E-0350). Where nodes are far apart, requests are fast only if the leader is near
  the application. An operator therefore names regions (R-K8S-3).
  - **The home** is a list of regions, best first. The cluster has one for all its
    groups, the meta group included, and a group can have its own instead.
    `zeta home` shows and changes them. Without a home, leaders are spread over
    all nodes, and a cluster in one region needs none.
  - **What it says.** A group is led by a replica in the first region of its list
    that has one which can take over. Regions that are not on the list come last.
    Among replicas in one region, leaders are spread over the nodes, for each place
    on the list on its own, so that they are also spread once a region is lost.
  - **Leaders return** by themselves once a better place can lead again
    (R-PART-5). To keep them where they are, an operator changes the list.
  - **Copies by region.** No region holds more replicas of a group than it can
    lose, one of three or two of five, if there are regions enough for that. So
    no loss of one region stops a group. The regions on the group's list are filled
    first, in their order, then the others by zone and load. With too few regions
    the first ones on the list get more. The meta group's votes go the same way.
  - **Nodes that did not say their region** (R-K8S-3) take no replica while those
    that hold replicas all did, as nobody could tell what is lost with them. If one that
    holds any did not, regions do not count until it does.
  - **What a lost region would stop** is reported, by where the replicas are and which
    are up: `zeta nodes` names the region and the groups, and
    `zeta_group_survives_region` is for alerts.
  - **What is refused:** a region that no node reported, a list that names one
    twice, and a single region if the nodes are in three or more: the second one
    decides how long writes take, so it is not guessed. Also what would leave no
    group in use with the cluster's home.
  - **Keyspaces.** One can name a region when it is created. It then goes to a group
    whose list begins with that region, and creating it fails if there is none.
    One that names none goes to a group with the cluster's home. Moving it to
    another group changes its home (R-PART-8). If there are to be fewer groups, a
    keyspace goes to one with the same home, and the change is refused if none
    would be left.

### 6.3 Replication and transaction protocol [DECIDED: Multi-Raft]

- **R-HA-1** Replication factor 3 by default (`--replication-factor`), or a
  replica on every node of a smaller cluster. The cluster is created with that
  one, and `zeta replication N` changes it at any time after (E-0266): the table of
  placements holds it, and the settings nodes are started with later do not
  count. Placed so that **every zone
  holds at most one replica** of each group, if there are as many zones
  (R-PART-7), and over several regions, so that none holds a majority
  (R-PART-9). A write is acknowledged only after
  a majority of replicas has made it durable. Losing one zone therefore loses
  no acknowledged write: **RPO = 0**. (The opt-in relaxed durability of
  R-STOR-3 states its own loss window.)
- **R-REPL-2** **Multi-Raft.** There are several Raft groups, each with its own log and leader. Pre-vote and
  check-quorum are enabled. Leaders are spread evenly across nodes and zones
  (R-PART-3), or over the nodes of their home (R-PART-9). Heartbeats are coalesced per node pair rather than sent per
  group. All of a node's groups share one write-ahead log (R-STOR-5).
- **R-REPL-3** [PROPOSED] **The configuration is data** (E-0110). A
  group's voters and learners are recorded in its log when the group is
  created, and later only through the log: a configuration change, or a
  snapshot that carries one. A node takes them from its own data on every
  start, never from its arguments, which only say how to reach its peers.
  A log written before configurations were recorded adopts, once, the
  voters it is next opened with.
  Each recorded configuration names the configuration change it results
  from, so a restart never applies that change twice, and the version of the
  table of placements that it follows (R-PART-7). A group created
  with voters starts after an empty snapshot at index 1, so a replica
  that joins it later always catches up from a snapshot, which carries
  the configuration, and never from the log's first entries alone.
- **R-REPL-4** [PROPOSED] **Membership changes** (E-0113). A group's
  leader changes its members one at a time, each change adding a
  learner, making a learner a voter, removing a member, putting a learner
  in the place of a voter, or only recording
  the version of the table that the members follow. Putting one in the place
  of another, or having a voter and a learner change places (R-PART-6), changes two
  voters, so it goes through a joint configuration
  (E-0267): until the leader ends it, which it does at once, whatever needs a
  majority needs one of the voters before and one of those after. So a group
  that moves a replica survives what it survives at rest: with a voter more
  for a moment instead, losing the two nodes of one zone could stop it. A
  replica that restarts with a change in its log that another one follows takes it as
  final, whatever it remembers of what was committed, and one that knows of a
  final change that it has not carried out neither stands for election nor starts
  another, though it votes (E-0269): otherwise the members from before could elect a second
  leader. A leader removes a voter only after a majority of those that stay has
  answered it since it was to do so, and has a voter and a learner change places
  only while all voters are up and a majority of those that vote then has
  answered in the same way: one that answered shortly before may be lost
  by now, and the group would be left without a majority for good.
  A learner becomes a voter only once it has nearly
  caught up with the leader's log, and never while it holds nothing, however
  short that log is. A replica whose data was lost never rejoins under its
  old identity: having forgotten its votes and its log, it could elect
  a second leader in a term or let a write that it had acknowledged be
  lost. It comes back as a new replica with a new identity, joins as a
  learner, and once caught up takes the vote of the replica it replaces,
  in one step.
  - **R-REPL-4a** [PROPOSED] **Identities and joining** (E-0114). A
    replica's identity is its node's slot (the node's place among its
    peers, by which they reach it) plus an incarnation: 0 for the nodes
    that create the cluster, a random one for a node that joins it. That
    is the identity of the node, and of its replica of the meta group; its
    later replicas of other groups get theirs from the table of placements
    (R-PART-7). A
    node records its identity in its data. A node whose data is empty
    asks every peer before it starts:
    - If any belongs to a cluster that has formed (some group has moved past
      the term it was created in, so some replica may have voted), it joins
      as a new replica.
    - If every peer answers, and all would found the cluster with the same
      slots, replication factor and number of groups, which together say who
      votes where, it is a founder. It records these with its identity.
      If a peer has recorded other slots already, this node among them, it
      goes by those instead (E-0259), and by the recorded number of groups if it was
      told none.
    - Otherwise it asks again.

    A founder creates its groups, by what it recorded, only once every
    founder has recorded the same, or the cluster has formed. So before any
    group has a leader, all of its founders are sure to take part, however
    late they start. A
    node that joined announces its identity and address to its peers,
    often until it is settled in the meta group, as a voter or a learner and the
    only member of its slot, and until no group counts on a replica that it lost
    with its data (R-PART-7), and rarely afterwards. The meta group's leader adds an
    announced replica as a learner, and makes it a voter
    once it has nearly caught up, if another of its slot votes or too few nodes
    do. Removal never depends on announcements, which may be stale: a
    voter is removed only while it is inactive and another voter of its slot is
    active, or the learner that takes its vote in the same step is, and a learner only while it is inactive and another
    replica of its slot takes its place. A node added to grow the cluster joins the
    same way. A member leaves for good only by an explicit removal
    (R-REPL-4b): a missing node looks the same as a removed one. The other
    groups come to a node, new or empty, by the table of placements.
  - **R-REPL-4b** [PROPOSED] **Removing nodes** (E-0150). The meta group
    keeps a table of nodes by slot: whether each was removed, and the
    zone and region it reported (R-K8S-3). `zeta nodes remove SLOT...` marks nodes
    removed; `zeta nodes admit SLOT...` lets them back in. A removed node's
    replicas move to other nodes first (R-PART-7), or if every other node has
    one, the group is on one node fewer. Only once no group has a replica there
    does the meta group's leader take it out of the meta group too,
    learners first, and a voter only while the voters left would hold a live
    majority (heard from within two election timeouts), and never adds or
    promotes it again. Then the node is **out**. A leader on such a node hands its
    leadership to another voter first; it never removes itself. So a removal
    costs no group a
    replica it needs: a group that has lost its majority keeps the node, live or
    not, until the majority is back. Until it is out, a node serves as before,
    and admitting it takes the removal back.
    A removal is refused unless most of the nodes left are live, and most of
    those of them that vote in the meta group; removing down to one node is
    allowed. One removal is made at a time. A node learns that it is out from
    the meta group's leader, which every node asks now and then. Only the leader
    answers, and only knowing all that was committed, so a peer with a
    stale table cannot mark an admitted node's data. The node then says nothing
    to the others any more, marks its data, and is never ready (E-0268). One
    stopped before that starts, asks, and is told. It
    refuses to start on marked data: it comes back only once admitted,
    with empty data, as a new replica (R-REPL-4a).
  - **R-REPL-4c** [PROPOSED] **Deleting a replica** (E-0251). A node may
    hold no replica of a group. It then takes no part in the group
    and answers no request about its records, whatever is left of them. A
    node deletes a replica once
    the group does without it: first, durably and at once, its log with its
    term and vote, leaving a record of its identity; then its records, a
    bounded part at a time. It never takes up that identity again, nor an
    older one, so a replica that deleted its votes cannot vote again. It may
    later take up a newer replica of the same group, which starts empty and
    joins as any other, but from a snapshot no older than the state it
    deleted (E-0260).
- **R-REPL-5** [PROPOSED] **Nothing leaves before what it rests on**
  (E-0290). A replica that enters a term asks for no votes, grants none, and
  sends and acknowledges no entries in it before the term, and its vote in it, are
  durable, whatever R-STOR-3 allows for entries. A leader
  may send entries before they are durable themselves, but not before its term
  is. Otherwise a group's only voter, elected by its own vote, could forget the
  term in a crash, lead it again with other entries, and leave a learner
  with the first ones.
- **R-HA-2** **Leaseholder reads.** Each group has a leaseholder, normally the
  same node as the Raft leader. It serves `strong` reads (R-CONS-1), but for
  scans that another replica takes on (R-HA-7),
  locally, without a consensus round. The lease relies on a bounded
  clock drift; if the bound is broken, it falls back to the ReadIndex
  protocol, which stays correct.
  - **R-HA-2a** [PROPOSED] **Lease rules (stage 2, E-0036).** Time is counted
    in each node's local Raft ticks. A leader grants itself a lease only
    from a completed ReadIndex round, until `issue_tick + election_timeout
    - 2` ticks, counted from when the round was **issued**. No other node can
    be elected before then, because:
    - check-quorum and pre-vote are on;
    - a restarted node ignores vote and pre-vote requests for its first
      election timeout;
    - no lease is granted while a leadership transfer, which skips the
      election timeout, is in progress.
  - **R-HA-2b** [PROPOSED] **The drift bound** (E-0156). Every node's
    monotonic clock runs within **1%** of real time, so two differ by at
    most 2% in rate; real clocks stay well under 0.1%. How far apart they
    are does not matter. The margin of 2 ticks in R-HA-2a covers this with
    the default election timeout of 10 ticks. Nothing measures the rate
    yet, so a node whose clock breaks the bound goes unnoticed, and does
    not fall back to ReadIndex as R-HA-2 requires.
  - Without a lease, the leader serves a strong read after a ReadIndex round.
    raft-rs's own `LeaseBased` mode MUST NOT be used: it serves stale reads
    (E-0036).
  - [PROPOSED] Under a lease, a read may run on any thread of the leader
    without asking the replica's own (E-0104). The replica publishes the
    lease's end in real time, one tick short of its end in ticks, and the
    commit index of the lease's term; a read starts only once the applied
    index has reached that index, and its result counts only if the lease
    still holds after the read. The lease is withdrawn before a leadership
    transfer sends anything. This relies on a write being acknowledged only
    after the leader applied it.
- **R-HA-7** [PROPOSED] **Strong scans on every replica** (E-0348). Any replica
  serves a `strong` scan, so that scans use all nodes that hold the data and
  not only the leader's. Other strong reads stay with the leader: for one
  record, asking it costs as much as the read.
  - The replica asks the leader for a **read point**: a timestamp that the
    leader takes as for a strong read of its own (R-HA-2, R-TXN-6), once it
    could serve that read, and a log index at or after
    that of every entry whose effects a client can have seen.
  - It then waits until it has applied its log up to that index, and has no
    undecided transaction at or before the timestamp, and scans its own state
    as of the timestamp. No later leader gives out a time at or before it, so
    the state there is final. The scan takes effect when the leader answers.
  - The leader then logs at once what outcomes it has not logged yet, as the
    replica waits for them.
  - One that has not caught up within two ticks beyond the time that the
    leader's answer took, has less history than that,
    or gets no read point within an election timeout, or within half of the
    scan's time if that is less, sends the scan on to the leader. While it has
    not applied what it last missed, it does so at once.
  - Later pages need no read point where the timestamp is resolved
    (R-TXN-10). A `session` or `bounded` scan that a replica is not fresh
    enough for is served the same way.
- **R-TXN-6** [PROPOSED] **Order.** Every transaction has a **place** in one order that all
  groups keep, and takes effect there. It is known before the transaction
  runs, which is possible as every transaction arrives whole (R-TXN-1). There
  are no locks, and nothing is undone (`proposals/ordered-groups.md`,
  E-0308 to E-0316).
  - **One mechanism.** A single write is a transaction of one operation, and
    one within a single group has one participant, which needs no messages.
    All take the same path. The meta group (R-PART-6) holds no client's data
    and is not part of the order.
  - **The place is a time.** The leader of each group concerned reserves a
    time, later than any it has given out, logged, heard of or read at. The
    groups tell each other, and the highest is the transaction's place. No
    two groups ever give out the same time. The place is the commit timestamp
    (R-TXN-10) and the version of what the transaction writes (R-DATA-2).
  - **The log.** Each group logs its part with the place: **one consensus
    round**, in all groups at once. Transactions on the same record stand in
    each log in the order of their places.
  - **Running it.** Once its part is committed and everything before it on the
    same records is decided, a group tests its conditions and answers yes, or
    no and why, naming the place. The transaction happened if all groups
    answered yes at the same place. The client is told then, and the outcome
    is logged later, on a budget (R-LAT-3). Deadlock is impossible, as a
    transaction waits only for earlier ones, and, for a limited time, for
    those that may yet turn out to be earlier. One no decides it, but for the
    group that keeps the reply for a session (R-API-6): that one waits for all
    answers.
  - **Reads.** A strong read takes a timestamp at or after any place that may
    have been acknowledged (R-TXN-7), and waits for the undecided transactions before it
    on the records it reads. It holds up nobody.
  - **Refusals.** A group that hears nothing from another one for too long,
    has too much waiting, or no longer has the keyspace (R-PART-8), refuses its part. That is logged as well, and
    announced once it is committed. Of a part and a refusal, the first in the
    log counts. The transaction then did not happen, and the node that
    coordinates it tries again while the deadline allows. That happens after
    failures, under overload and as a shard moves, never because of another
    transaction. A copy of a request that is still under way is refused as
    well (R-API-6).
  - **Failover.** What is committed is final, and what was only reserved is
    lost and sent again. A new leader reads the waiting transactions from its
    log, asks the other groups for their answers, and comes to the same
    result; it needs no coordinator for that. The log says up to which time a
    leader may give out times, and a later one starts above it. One that
    hands its group over says how far it really got, and none reserves for
    longer than an election takes, so that no leader's clock starts ahead of
    real time (R-CONS-3).
  - **A repeated part** never runs twice: a group remembers a transaction
    until every group concerned has logged the outcome and no late copy can be
    accepted any more.
  - **Turns.** A node coordinates a limited number of transactions across
    groups at once. The others wait their turn before any group hears of
    them, for at most half of the time they have left, and are then refused
    as overloaded (R-LAT-2). One that waits for a group without a leader has
    no turn meanwhile, so that those between other groups go on (R-HA-3).
- **R-TXN-9** [PROPOSED] **No read spans groups yet.** A read covers one
  keyspace, which lies in one group until R-PART-2 divides it. The reads of
  a `batch` are independent of each other (R-API-8). A transaction of
  conditions only tests records in several groups at one instant. Once a
  keyspace can lie in several groups, R-TXN-7 says how a strong read of
  them works.
- **R-TXN-7** **Timestamps** [DECIDED]. Every node runs a **hybrid logical
  clock** (HLC), and every message between nodes carries the sender's HLC.
  - **The core invariant.** A leaseholder never serves a read at a timestamp
    below the commit timestamp of an already-acknowledged write to a key being
    read, and never while a transaction before it on such a key is undecided
    (R-TXN-6).
  - **Writes.** The commit timestamp of a transaction is the highest time
    that the leaseholders of its participant groups reserved for it
    (R-TXN-6). This adds no wait and no consensus round.
  - **Single-group strong reads.** The leaseholder serves the read at its
    current HLC or later, or a little earlier if nothing changed or expired since. It waits only for transactions on the keys being
    read whose place is at or below the read timestamp, or may turn out to be.
    If it would have to wait there, it reads just before the first of those
    instead, but no earlier than the last place in its log that a majority
    has. Nobody can have been told of a later one, or have read it. So it waits only for what may have
    been acknowledged through another group, what stands behind such a transaction
    on the same keys, and what may yet get a place that early. It does not
    do so if a record of the group has expired since, as somebody may have seen that,
    nor if it would read more than 5 s back, whose history may soon be gone
    (R-CONS-2).
  - **Multi-group strong reads**, such as scans across groups or `get`s of
    several keys:
    - **First round.** The coordinator picks a read timestamp `ts` from its
      own HLC and reads every group in parallel at `ts`.
      - Each leaseholder advances its HLC to at least `ts` and returns its HLC
        `h_i`.
      - It also flags whether it holds a version of any requested key with a
        timestamp in (`ts`, `h_i`].
      - If no group flags anything, the result is the snapshot at `ts`, and
        that is the common case.
    - **Second round, only if some group flagged.** The coordinator re-reads
      every touched group at `ts' = max(h_i)`, as a plain snapshot read with
      no further checks.
      - The invariant above guarantees that every write acknowledged before
        the read began has a timestamp of at most `ts'`.
      - Any version above `ts'` therefore came from a write that was concurrent
        with the read. Excluding it is correct.
    - So a multi-group strong read needs **at most one extra round**, and only
      when a write lands in that narrow window. A read never restarts more
      than once.
  - **What clock skew can and cannot do.** Clock skew can affect only the
    R-CONS-7 anomaly and freshness (R-CONS-4); it cannot make anything
    incorrect. A message whose HLC is more than `max_clock_jump` ahead of the
    receiver's (default 500 ms *(tbd)*) is rejected and logged, so that one bad
    clock cannot drag the whole cluster's HLC forward.
  - **Later option.** [OPEN, later] Where bounded clocks are available (for
    example AWS ClockBound), an opt-in Spanner-style commit-wait could upgrade
    R-CONS-1 to full strict serializability. Not in v1.
- **R-TXN-10** [PROPOSED] **How commit timestamps are assigned**
  (`proposals/hlc-mvcc-cdc.md`, E-0123).
  - **Format.** A timestamp is 64 bits: wall-clock milliseconds in the high
    44, a logical counter in the low 20.
  - **A transaction's** is its place in the order (R-TXN-6), the same on all
    replicas and in all groups it concerns. No two transactions have the
    same.
  - **The meta group's** entries are not part of the order. Its leader
    stamps each with its clock, and every replica commits it at the stamp, or
    just above the last commit if that is higher.
  - **Versions** are commit timestamps too (R-DATA-2).
  - **Resolved timestamp.** The log of a group says up to which time no
    transaction will be logged any more. A replica resolves that time, or the
    one just before its first undecided transaction, if that is earlier: no
    change will ever commit at or below it. It serves as the group's closed
    timestamp (R-CONS-4) and CDC watermark (R-CDC-3). Whatever is logged says
    so, and the leader of an idle group logs it every second *(tbd)*.
    [PROPOSED] (E-0154) For 10 s after the leader serves, or helps another
    replica to serve (R-HA-7), a `session` or
    `bounded` read as a strong one because the group was not resolved far
    enough, it does so every 200 ms, so followers can serve such reads;
    groups nobody reads that way stay at a second. It also does so while
    expired records remain to be deleted (R-API-9).
- **R-REPL-1** The transaction layer and the replication layer are separated
  by a narrow interface. Leaderless consensus (Accord/EPaxos) was rejected for
  now (E-0017) but can be revisited behind that interface.

### 6.4 Failover and zone loss [DECIDED: wait by default; easy re-replication]

- **R-HA-3** **RTO.** Failover is automatic, with no human involved. Writes to
  groups whose leader was lost resume within **≤ 2 s *(tbd)*** of the failure,
  once a new leader is elected and the old lease expires. Other groups are not
  interrupted. Clients retry transparently within the request deadline.
  - [PROPOSED] **A node that vanishes** closes no connection. A client therefore gives
    one up once the node owes it an answer and has sent nothing for 1 s, whatever
    deadline the calls on it have. They end as on a connection that was closed
    (R-API-5), and are sent elsewhere if that is safe. A request may well
    take longer than that: after half a second of silence, the client asks for the topology
    (R-WIRE-2), which a node answers at once, and goes by that. It waits longer if that
    may still be behind a large write, by the time that takes at 1 MiB/s, at most 4 s.
    A node that reads no further from a connection, as that has as many requests in hand
    as it may, sends a response with the id 0 and no result every quarter of a second.
- **R-HA-4** Graceful shutdown (rolling upgrades, node drains) MUST **hand off
  coordination before stopping**. A planned restart MUST NOT cause an
  availability blip larger than one in-flight request retry.
- **R-HA-5** **Policy after losing a zone.**
  - **By default the cluster runs degraded** (2 of 3 replicas) and waits for
    the zone to come back. When it does, its replicas catch up automatically.
  - **Re-replication is one command:** `zeta zone evacuate <zone>`, with either
    `--to <new-zone>` or `--surviving`. Replicas from the lost zone are rebuilt
    in a new zone, or in the surviving zones, which temporarily allows two
    replicas per zone. Nodes in a new zone become eligible as soon as they
    join through discovery.
  - [PROPOSED] An evacuation removes every node that reported the zone
    (R-REPL-4b), even nodes that are down. Both forms do the same: the
    replicas go to the nodes that are left, whatever their zone (R-PART-7).
  - [PROPOSED] **A lost region** is the same: the cluster waits for it, and
    `zeta region evacuate <region>` removes its nodes for good.
  - Evacuation runs on a priority budget that is higher than normal
    rebalancing but still bounded by R-LAT-3.
  - [OPEN] Also offer RF=5 across 3 zones (2-2-1), which survives a zone loss
    plus one more node failure.
- **R-HA-6** [PROPOSED; design OPEN, Q-24] **Across regions.** Two shapes, both
  supported by the design from the start (§1.4 principle 11):
  - **Replicas spread over three or more regions:** ordinary Raft, RPO = 0
    even when a region is lost, at the cost of an inter-region round trip
    on every write. Leaders and replicas go by region (R-PART-9).
  - **A primary region and standby regions** that replicate asynchronously:
    writes keep in-region latency; losing the primary region loses at most
    **about 1 s *(tbd)*** of acknowledged writes, and the standby region
    takes over within **about 1 min *(tbd)***, including when an operator
    triggers the failover. Reads in a standby region are consistent
    snapshots (R-CONS-4).

### 6.5 Kubernetes deployment [PROPOSED]

- **R-K8S-1** It deploys as **one StatefulSet** plus a headless Service and a
  PodDisruptionBudget (`maxUnavailable: 1`), packaged as one Helm chart. **There
  is no operator in v1**: the database manages itself (membership, placement,
  rebalancing).
- **R-K8S-2** **Zero-config bootstrap.** Nodes find their peers through the
  headless Service's DNS. The cluster forms once the expected initial size (the
  StatefulSet's replica count) is visible. Bootstrap MUST be safe against races:
  a restart or a partial view MUST NOT produce two clusters.
- **R-K8S-3** **Zone and region awareness.** Each node finds out its zone and
  its region from the labels `topology.kubernetes.io/zone` and
  `topology.kubernetes.io/region` of its Kubernetes node, which needs only
  minimal RBAC. Environment variables override them, for other platforms. The
  chart uses `topologySpreadConstraints` to spread pods across zones.
  - [PROPOSED] The node reads its Node object from the API server once at
    startup (`get` on nodes is the chart's only RBAC grant); `ZETA_ZONE` and
    `ZETA_REGION` override it. A node that finds no zone or no region runs
    without. Each node records both in the meta group's table of nodes
    (R-REPL-4b), so that an evacuation finds a zone's nodes even while they are
    down. What a node cannot tell stays as it last
    reported it, but no region stays with another zone.
  - [PROPOSED] Leaders and replicas go by region (R-PART-9), and so do scans
    (R-CONS-3).
- **R-K8S-4** The only required setting is the storage class and size. Every
  other setting has a safe default. Each new configuration knob needs a
  justification in EVOLUTION.md. Limits that applications run into are
  settings where raising or lowering them is safe and useful (E-0218).
  - [PROPOSED] (E-0227) So is what a node takes on and how long it keeps
    things, where the default is a choice and not a necessity: client
    connections, requests at once per node and per connection, memory for
    waiting writes, change feed pages at once, the write buffer, from what
    size values are kept apart (E-0340), the log kept for a follower, the
    history, and how long a scan may be idle and last. Each node goes by its own, so they can be changed with a rolling
    restart. A node refuses to start with values that contradict each
    other. What must be equal on every node, or is part of the replicated
    state, is not a setting yet: the election timeout, the clock
    difference allowed, and the sessions remembered per shard.
- **R-K8S-5** Readiness means "caught up and able to serve". Liveness MUST NOT
  restart a node because it is slow, which would turn a latency problem into an
  availability problem.
  - [PROPOSED] Ready: the node knows every group's leader, and since it
    started it has at least once applied every group it holds up to its
    leader's commit index, as the leader's appends (or a snapshot's index) carry
    it, after hearing from
    that leader for at least the longest election timeout. It then stays
    caught up: falling behind under load does not make it unready, which
    would only move its load onto the others. A node that joined
    (R-REPL-4a) is ready only once it is settled in the meta group, and every
    group that had a replica on the data its node lost has another in its
    place: until then the lost one still
    counts towards the quorum, and a rollout that moved on to the next
    pod could stop a group. It does not wait for replicas that it is to take
    over from other nodes, as those stay until it has them. Alive: the admin endpoint
    answers; it never looks at replication or latency. A node replaying
    its log has no endpoint yet, so the chart's startup probe allows it
    an hour before liveness applies.
- **R-K8S-6** [PROPOSED] **Members from the StatefulSet** (E-0108,
  E-0114). A cluster's first voters are fixed when it is created.
  Pod `<set>-<n>` is node `n + 1` (its slot), and the first voters are pods
  `<set>-0` to `<set>-<size - 1>`, reached at
  `<pod>.<headless service>:<port>`. Every member derives the same voters
  from the StatefulSet's name and size alone, so neither a restart nor a
  partial view of DNS can form a second cluster (R-K8S-2): each group
  needs a majority of those voters to elect a leader. The size is used
  only when a node's data is created: afterwards its voters come from its
  data (R-REPL-3), so restarting with another size changes no group's
  voters. A pod beyond the size is refused. A larger size adds nodes,
  which join as R-REPL-4a says, and a pod that lost its volume
  rejoins as a new replica; the chart refuses to shrink a cluster, and to
  change a value that only counts when it is created. Pods start in parallel, and the
  headless Service publishes them before they are ready, since no member
  can be ready before a majority runs.

---

## 7. Observability [PROPOSED]

- **R-OBS-1** Prometheus metrics, including latency **histograms** (not
  averages) per operation, plus queue depths, background-work budget use,
  replication state, CDC lag, disk latency and space, and load-shedding
  counts. The server keeps
  no subscriptions (R-CDC-1), so it reports CDC lag as how far each
  group's resolved timestamp trails its clock, which bounds every feed's
  lag; a consumer's own lag is the age of its last watermark (E-0147).
  - [PROPOSED] (E-0239) Names and units follow Prometheus's conventions.
    Nothing is an average or a quantile, so that nodes can be added up. A
    label has few values, known in advance: a metric is never labelled by
    key, keyspace, session or client. A label for each group is allowed,
    as there are about as many as nodes (R-PART-5). Each metric is
    described in docs/cluster.md.
- **R-OBS-2** Structured logs. Logging on the hot path is rate-limited and
  never blocks.
  - [PROPOSED] (E-0243) A line says what an operator can act on, or needs to
    put events in order. WARN is for what may need attention if it lasts,
    ERROR for what does. A line left out by a rate limit is counted, and an
    outage is logged when it starts and when it ends, not while it lasts.
    What happens in every restart, such as the loss of a connection to another
    node, is a warning only once it lasts. The level is a setting, INFO by
    default. DEBUG explains single requests, for a cluster without a trace
    collector (E-0248).
- **R-OBS-4** [PROPOSED] (E-0242) The time a request takes is measured by
  **stage**, each named for what the request waits for: pacing, the queue,
  commit, apply, the read, confirming the lease, the transactions before a
  strong read, a timestamp to be
  resolved or a feed to have a change, a keyspace to be installed, and the network to another node. The
  parts of a request that run side by side count one by one.
- **R-OBS-5** [PROPOSED] (E-0242) A **slow request** is explained by the
  logs alone, at level DEBUG, on every node it ran on. The line says which operation it was,
  in which group, how long it took and in which stages, and, if another node
  ran it, how that node spent its time; a group that gave no answer in
  time is named. The lines of one request share a trace
  id (16 bytes, as in W3C Trace Context), which the client may choose. Reads
  that only waited for the timestamp or the change they asked for are not
  slow, and that time is not part of the request's duration (R-OBS-1). A malformed
  id is ignored: a request never fails for it.
- **R-OBS-6** [PROPOSED] (E-0244) With the address of an OpenTelemetry
  collector, nodes **export traces** over OTLP. A request that is part of an
  application's sampled trace appears in it, with a span for each stage of
  R-OBS-4 and for each part, on every node it ran on. The network has none of
  its own: it is what a span for sending the request on has beyond the other
  node's. The request carries the
  trace's id, its parent span and whether it is sampled, as in W3C Trace
  Context. Of requests that are part of none, a limited number each second is
  exported, slow ones first. The node that the client sent the request to
  exports all of it. A trace holds a limited number of spans, and says how many
  it left out. Exporting never holds up a request, and what is dropped is
  counted. No key or value is exported. Recording spans allocates, which
  R-EXEC-2 rules out otherwise: only with a collector.
- **R-OBS-7** [PROPOSED] (E-0322) **What shards are used for** can be asked of a
  cluster (`zeta shards report`): how much each group has to do, which keyspaces
  transactions use together and whether they cross groups, and which moves of a
  shard would save work or relieve the busiest group, each with what it changes.
  It is counted from a sample of the requests, over the last ten to twenty
  minutes, in memory of limited size. It names nodes that did not answer, and no
  move to a group with another home (R-PART-9). For clients that know their region
  (R-CONS-3), and say it in one of 16 requests, it also says from where each keyspace is
  used, in which region it is led, and if more requests come from another one, which group
  has its home there. Only what a group's leader has to answer counts for that: writes, transactions and
  strong reads by key. `zeta_group_away` says of each group whether it is led outside the first
  region of its home. Zeta
  acts on none of it: a person does (R-PART-8).
- **R-OBS-3** A built-in endpoint for cluster and partition status. No
  external tool is required for a basic diagnosis.

---

## 8. Security [OPEN]

To decide: whether mTLS between nodes and between clients and nodes is the
default, how authentication works (tokens or mTLS identities), and whether data
is encrypted at rest or left to the volume layer.

---

## 9. Implementation constraints [PROPOSED]

- **R-IMPL-1** Language: **Rust**, stable toolchain, pinned in
  `rust-toolchain.toml`.
- **R-IMPL-2** Each `unsafe` block carries a `// SAFETY:` comment and a test,
  and is listed in `UNSAFE.md`.
- **R-IMPL-3** **Assertions.** Code asserts its invariants generously, and
  they stay on in release builds. An invariant violation crashes the process;
  serving data from a state known to be wrong is never acceptable.
  Expected errors such as I/O failures and bad input are handled as values;
  they never cause a panic.
- **R-IMPL-4** Dependencies are minimal and audited with `cargo-deny`.
  Consensus, storage and the runtime MUST NOT depend on anything that would
  prevent deterministic simulation (R-EXEC-3).
- **R-IMPL-5** **Use an existing Raft library** [DECIDED]. We write no Raft
  of our own, unless benchmarks or profiling show that the library causes real
  problems (Principle 2). The library MUST be a pure state machine that does no
  I/O and has no runtime or threads of its own, so that it runs unchanged
  under deterministic simulation. Our code supplies storage, transport, timers
  and multi-group batching around it.
  - Choice [PROPOSED]: **`raft-rs`**, the Raft library that TiKV uses in
    production. It is pure state-machine Raft, with pre-vote, check-quorum,
    learners, joint consensus and ReadIndex. Zeta builds it from its own copy
    in `third_party/raft-rs` (E-0289), because it is hardly ever released and
    fixes for correctness bugs wait there for years. The copy stays as close to
    the original as it can: it takes the changes that Zeta needs, fixes each with
    a test, and lists them.
  - Risks to watch in profiling: allocation per message and per log entry,
    which matters for R-EXEC-2; the cost of driving thousands of groups per
    node; and its dependencies (protobuf types, logging).

---

## 10. Verification (normative)

The conformance suite is **part of the spec**. A rewrite from this spec must
pass it.

### 10.1 Test tiers [DECIDED]

Development has to iterate quickly, so checks are split into tiers by what
they check and how long they take: functional tiers (does Zeta behave as
specified) and non-functional ones (how fast, how steady). Benchmarks never
run as part of routine testing; each runs on its own, when a change may
affect what it measures (E-0115). Every check below belongs to exactly one
tier.

| Tier | Budget | When it runs | Contents |
|---|---|---|---|
| **quick** | ≤ 5 min *(tbd)* | After every significant change | Functional: unit tests; model-based tests at reduced iteration counts; DST on a small fixed seed set; end-to-end tests. |
| **full** | ≤ 60 min *(tbd)* | At the end of a development session, and before merging a session's work | Functional: everything in quick, plus DST on the large fixed seed set; consistency checking (R-VER-3); crash-consistency runs; CDC conformance. |
| **perf** | Per benchmark | Only for a change that may affect performance, while working on it (**quick**, the workloads it may affect) and before merging it (**full**, all of them); the comparison only on request | Non-functional: W1–W8 on Zeta alone, in a few or all setups; the **comparison** with Postgres (R-PERF-1) and other databases; storage engine comparisons; failover under load on Kubernetes. |
| **extended** | Hours | **Only on explicit request** | The accelerated soak (R-PERF-3); DST fuzzing with fresh seeds; the 24 h soak, eventually. |

### 10.2 Requirements

- **R-VER-1** **Model-based tests.** A simple in-memory reference model
  implements §2–3 in a few hundred lines. Randomized operation sequences run
  against both the model and the real system, and the results must match.
- **R-VER-2** **Deterministic simulation testing (DST).** The whole cluster
  (nodes, disks, network, clocks) runs in one process from a single seed, with
  fault injection: crashes, disk corruption and torn writes, partitions,
  packet loss and reordering, clock jumps, zone loss, splits and rebalancing
  during traffic. A failing seed reproduces exactly. The quick and full tiers
  run fixed seed sets. Fuzzing with fresh seeds is in the extended tier, and
  any failing seed it finds is added to the fixed sets.
- **R-VER-3** **Consistency checking.** Histories are recorded under the
  simulator and on real clusters, and checked (Porcupine or Elle style) for
  exactly the guarantee in R-CONS-1, including cross-partition transactions:
  - serializability;
  - no stale reads;
  - strict serializability within a group.

  The checker MUST permit the R-CONS-7 anomaly and MUST flag anything beyond
  it. The simulator injects large clock skew, to prove that correctness does
  not depend on clocks.
- **R-VER-4** **Performance gates.** Benchmarks check §4.1, including with
  background work and failovers injected. Each benchmark belongs to a tier
  (§10.1). A regression beyond tolerance fails that tier.
- **R-VER-5** **Crash consistency.** Kill the process at arbitrary points,
  including in the middle of an fsync in the simulator, and verify that no
  acknowledged write is lost and recovery succeeds.
- **R-VER-6** Every fixed bug gets a regression test: a DST seed or a
  model-based case.
- **R-VER-7** **CDC conformance.** In the simulator, a consumer that rebuilds
  state from a subscription, with forced disconnects and resumes, MUST match the
  database exactly at every resolved watermark (R-CDC-3), leaving out the
  records that have expired by it (R-API-9).

---

## 11. Open questions index

| ID | Question | Section | Status |
|---|---|---|---|
| Q-1 | How are new indexes backfilled? | §2 | Resolved: `add_keys` (E-0010) |
| Q-2 | Should there be stale or follower reads? | §3.2 | Proposed: read modes, R-CONS-3..6 (E-0020) |
| Q-3 | Multi-record transactions: what scope? | §3.3 | Proposed: non-interactive and cross-partition (E-0011) |
| Q-4 | Wire protocol | §3.4 | Proposed: our own framing, protobuf bodies, smart clients, gRPC gateway (E-0019) |
| Q-5 | Storage engine design | §5 | Decided: Zeta's own LSM, no WAL of its own (E-0046) |
| Q-6 | Replication factor after a zone loss | §6.4 | Decided: wait, plus `evacuate` (E-0014) |
| Q-7 | Partitioning | §6.2 | Decided: partitioned, global indexes (E-0009) |
| Q-8 | Security model | §8 | Open |
| Q-9 | Our own Raft or a library (e.g. `raft-rs`) | §9 | Decided: a library; proposed `raft-rs` (E-0022) |
| Q-10 | Expected scale | §1 | Resolved: 10⁴–10⁵+ writes/s (E-0008) |
| Q-11 | Concrete latency targets and reference hardware | §4.1 | Open |
| Q-12 | Multi-Raft with parallel commit, or leaderless (Accord-style) | §6.3 | Decided: Multi-Raft (E-0018) |
| Q-18 | Cross-group consistency without special clocks | §6.3 | Decided: serializable with no stale reads, R-CONS-1, R-CONS-7, R-TXN-7 (E-0024) |
| Q-13 | CDC cursors: stored by the client or server-side subscriptions | §3.5 | Decided: the client (R-CDC-7, E-0122) |
| Q-14 | Optimistic interactive transactions | §3.3 | Open, later |
| Q-15 | Client languages | §3.4 | Open; Rust and Go exist (E-0221) |
| Q-16 | Co-located indexes | §6.2 | Open, after benchmarks of W7 across groups |
| Q-17 | Should CDC events include the previous value? | §3.5 | Proposed: no, the feed delivers latest states (R-CDC-2, E-0131) |
| Q-19 | Backups and point-in-time recovery: required before anyone runs critical production data on Zeta | — | Open |
| Q-20 | Multi-tenancy, isolation, quotas and metering for managed offerings | §1.3 | Open, later; must not be ruled out |
| Q-21 | Idempotent requests, so that a retry after a timeout never applies a write twice | §3.1 | Proposed: sessions with remembered replies, R-API-6 (E-0075) |
| Q-22 | Licence: permissive or source-available. This affects whether cloud providers adopt Zeta. The owner decides. | — | Decided: MIT (E-0234) |
| Q-23 | Online upgrades and compatibility of the on-disk and wire formats across versions | §5, §3.4 | Open |
| Q-24 | Across regions: how standby regions replicate (per group or per node, log shipping or learners), how failover is decided, and when it ships | §6.4 | Open: R-HA-6 sets the targets |
| Q-25 | Deferred indexes, filled in after the write is acknowledged | §2.1 | Open (idea) |
| Q-26 | Relaxed durability (R-STOR-3): a majority in memory or the leader alone, the bound on how far the disk lags, and how the mode is chosen | §5 | Proposed: one setting, `ack`, with two opt-in values, `memory` (process memory, E-0189) and `leader`, meant to be chosen per keyspace (for now `--ack memory`, node-wide); an ephemeral cluster deferred (proposals/durability-modes.md, E-0183, E-0187); details open |
