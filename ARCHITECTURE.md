# Zeta — Architecture

> How Zeta is built. [SPEC.md](SPEC.md) says **what** Zeta must do;
> [EVOLUTION.md](EVOLUTION.md) says **why** it is the way it is and how it got
> there; [ROADMAP.md](ROADMAP.md) says **what comes next**. This file describes
> the implementation **as it is today**, plus the intended shape where that
> already constrains today's code. Update it in the same change as the code it
> describes.

**Current state (2026-12-19): stages 3 and 4 in progress.** A cluster of 1
or 3 nodes runs a fixed set of ranges, each its own Raft group over a
shared log and engine, with transactions within and across ranges, HLC
commit timestamps, MVCC reads as of a timestamp, and the change feed
index. Range splits and the meta range, read modes on the wire and CDC
subscriptions do not exist yet (see ROADMAP).

## 1. Overview

```
             client application
                    │  zeta-client: one multiplexed connection per node; sends
                    │  each request to its range's leader, follows NOT_LEADER
                    │  redirects, retries what is safe
                    ▼
   ┌───────────────────────────── zeta-server (one node) ──────────────────────────┐
   │ connection task: read frames ─► per-request task (≤1024 in flight)           │
   │      │ MSG_RAFT frames             │ reads                  │ writes, schema   │
   │      │ (from peers)                │ ask for a read permit, │                  │
   │      │                             │ then run on a snapshot │                  │
   │      ▼                             ▼                        ▼                  │
   │   a bounded input queue (16384) per replica thread ──────────────────────┐    │
   │                                                                          ▼    │
   │   replica threads, one per core and at most one per range (range r on        │
   │   thread r mod n), each: drain inputs ─► batch each range's writes           │
   │   (≤1024 ops / 4 MiB) into one proposal ─► Raft tick/step ─► handle_ready    │
   │   per range ─►                                                               │
   │   the store's freeze rule ─► route the output:                               │
   │   messages to peer queues, results and read permits to waiting requests      │
   │      │                                                                        │
   │      ▼                                                                        │
   │   peer tasks: one outgoing connection per peer, bounded queue (4096); a full  │
   │   queue drops messages (Raft retransmits)                                     │
   └──────┬────────────────────────────────────────────────────────────────────────┘
          ▼
   ┌──────────────────────────── zeta-replica ───────────────────────────────────┐
   │ Store: one Replica per range (range 0 alone: a standalone replica)           │
   │ Replica: raft-rs RawNode + our read lease + proposal bookkeeping + apply     │
   │ RaftLog: segmented, CRC-checked log; the node's ONLY fsynced WAL             │
   └──────┬───────────────────────────────────────┬──────────────────────────────┘
          ▼                                       ▼
   raft-*.log segments (Vfs)          zeta-core Db on Zeta's LSM (Vfs): memtable,
                                      background flush to sorted runs, no WAL
                                      of its own (the Raft log is one)
```

## 2. Crates

| Crate | Responsibility | Depends on |
|---|---|---|
| `zeta-core` | Tuple encoding, data model, engine (`Db`), the log-structured storage engine (`lsm/`), reference model, `Vfs` and simulated disk, CRC32C, deterministic PRNG. **No async runtime, no direct I/O** except through what is handed to it, so it runs under simulation (R-EXEC-3). | — |
| `zeta-proto` | The `.proto` schemas: the published API (`zeta.v1`) and the internal replication commands (`zeta.internal.v1`); frame header; conversions. | zeta-core, prost, bytes |
| `zeta-replica` | One Raft replica as a deterministic state machine: the durable log (`log.rs`) and `Replica` (`replica.rs`), which wraps raft-rs and applies committed commands to a `Db`. No threads, no clock, no sockets. | zeta-core, zeta-proto, raft, protobuf 2 |
| `zeta-server` | Network shell: client and peer connections on one port, the replica thread, the log-writer thread (`logwriter.rs`), the storage thread (LSM background work), deadlines, bounded queues, the real-directory `Vfs`. The admin endpoint (`admin.rs`: health, readiness, Prometheus metrics, a status page, on its own port; R-WIRE-3) and the request metrics it renders (`metrics.rs`: per-thread shards of atomic counters). The binary allocates with jemalloc (E-0106). | zeta-replica, tokio, tikv-jemallocator |
| `zeta-client` | Rust client: multiplexed requests over one connection to the leader; redirects and retries (R-API-5). | zeta-core, zeta-proto, tokio |
| `zeta-bench` | Closed-loop load generator for W1–W7 (and W7z) against Zeta, Postgres, Redis, SQLite, TiKV and FoundationDB. The FoundationDB target is behind the `fdb` feature, because it links `libfdb_c` (`scripts/build-linux.sh` takes it from the server image). | zeta-client, tokio-postgres, redis, rusqlite, tikv-client, foundationdb (optional), hdrhistogram |

Rule: the async runtime (tokio) and threads live only in shells
(`zeta-server`, `zeta-client`, `zeta-bench`). Anything that must be
deterministic belongs in `zeta-core` or `zeta-replica` and takes its I/O,
time and randomness as inputs.

## 3. Data model implementation

### 3.1 Keys

Tuples (`tuple.rs`) use a self-describing, order-preserving encoding:
tag byte per component, escaped variable-length bytes/strings, fixed-width
big-endian numbers with sign/float transforms. All tags are in `0x05..0xFF`,
which reserves bytes below `0x05` as separators for the storage layout and
makes `0xFF` an upper bound for "everything extending this prefix". The
structural `Ord` on `Tuple` is implemented independently of the encoding, and
tests check that the two agree.

### 3.2 Storage layout (`layout.rs`)

Everything lives in **one ordered byte keyspace** (R-PART-1), cut into
ranges by keyspace id (below):

| Entry | Key | Value |
|---|---|---|
| Record | `ks_id(u32) · 0u16 · enc(pk) · 0x02` | `StoredRecord`: format byte, version, key set, counters (format 2 only), value |
| Unique index entry | `ks_id · idx_id(u16) · enc(key) · 0x02` | `enc(pk)` |
| Non-unique index entry | `ks_id · idx_id · enc(key) · 0x02 · enc(pk)` | empty |
| Catalog | `sys · 0u16 · name` | `KeyspaceDef`: format byte (2), id, name, indexes, change feed flag (format 1 had none: off) |
| Metadata | `sys · 1u16 · name` | e.g. `applied_index`, `last_version`, `session_clock` |
| Session (R-API-6) | `sys · 2u16 · id(u128 BE)` | the session clock at its last use (u64 BE) |
| Remembered reply | `sys · 3u16 · id · slot(u16 BE)` | tuple: sequence number, reply kind, outcome or error |
| Cross-range lock, intent, record, marker (§3.3a) | `sys · 4u16 · key`, `sys · {5,6,7}u16 · txn id` | the holder; the prepared part; the coordinator's record; the outcome |
| Change feed entry (R-CDC-1) | `sys · 8u16 · ks(u32) · commit_ts(u64 BE) · enc(pk)` | kind: live (0) or deleted (1) |
| Delete marker | `sys · 9u16 · ks(u32) · enc(pk)` | commit_ts (u64 BE) |

Each range owns a block of 65,536 keyspace ids (E-0081): range `r` owns
`[r << 16, (r + 1) << 16)`. The first id of the block, `sys = r << 16`,
holds the range's system data above; its keyspaces take the ids after
it. So all of a range's keys form one contiguous span
(`layout::range_span`), which its snapshots copy and replace. Range 0 is
`sys = 0` and keyspaces from 1: the layout from before ranges, so existing
data is range 0 unchanged. Today a node runs range 0 alone; a `Db` opened
with `Db::open_range` holds one range of an engine that others share.

The `0x02` separator after a key makes exact lookups never match longer keys
and sorts a tuple before its extensions. Tuple bounds map to byte bounds in
`layout::storage_bounds` (prefix semantics, see SPEC R-DATA-6).

Each record stores its own key set, so deletes and key-set replacements can
remove stale index entries without the client listing them (R-DATA-3).

In a keyspace that keeps a change feed (E-0131, E-0132), every write of a
record moves its one change feed entry to the commit's timestamp, in the
same engine commit, as a secondary index entry moves (`db::note_change`).
The entry it removes is found from the commit timestamp of the record's
current version, which the engine's point read reports
(`get_ts_with`), or from the key's delete marker; so the index costs no
extra read for a live record. A cross-range part indexes its records at
its resolve, at the transaction's timestamp, not at its prepare.
`Db::check_changes` verifies the whole index against the records; every
state comparison in the tests and both replica simulations run it.

`Db::changes` (`feed.rs`) reads one keyspace's feed a page at a time. A
round reads, as of the range's resolved timestamp `W`, the entries after
the cursor's timestamp and at or before `W`, each live record at `W`,
and ends with the watermark `W`; pages of a round keep its `W`. The
cursor holds the keyspace, the round's start and `W`, and the last entry
read. A read from the beginning skips delete markers; `limit` bounds the
entries visited, so a page may hold fewer changes. Not yet on the wire.

### 3.3 Write path

```
 client ─► server ─► input queue ─► replica thread ──────────────► log-writer thread
                                     │ 1. batch waiting writes       │ write + fsync,
                                     │    into one Command           │ one per batch of
                                     │ 2. propose; Raft appends      │ queued jobs; then
                                     │    to the log (in memory) ────┘ wake the replica
                                     │ 3. send appends to followers     thread
                                     │    at once
                                     │ 4. any majority durable (the leader's
                                     │    own disk is one vote) ─► committed
                                     │ 5. apply at once: Db::apply_batch_from_at(index),
                                     │    into the memtable
                                     ▼
                         results to the waiting requests,
                         each entry's as soon as it is applied
```

1. Writes and transactions queue in the bounded input queue. The replica
   thread drains all of them and proposes them, in arrival order, as **one
   log entry** per range (group commit). Each succeeds or fails on its own;
   a transaction is all or nothing, undone to a savepoint in the one storage
   commit that applies the entry (E-0092). Expired requests are dropped
   before proposing (R-API-3).
   Each op is encoded for the log on the tokio task that received it
   (`Prepared`), so the replica thread only joins encodings into the
   entry, and the leader applies its own entries from the ops it
   proposed, without decoding them (E-0095).
2. Commands are **logical**: the operations themselves, not their effects.
   Every replica applies them deterministically, in log order, and computes
   the same results (versions, condition failures).
3. Apply validates each op first, then mutates, exactly as in stage 1. The
   **applied index is written in the same store commit** as the data.
4. **Log writes are asynchronous** (E-0048). The replica thread hands each
   ready's records to a `LogWriter` and goes on; raft-rs's async ready API
   tracks what is durable. Messages that acknowledge a write (a follower's
   append responses, votes) wait until it is. Committed entries are applied
   as soon as raft-rs's commit index covers them, even before this node's
   own copy is durable (Raft thesis §10.2.1), so a leader with a slow disk
   still answers once two followers have the entry. The state machine never
   freezes past raft-rs's persisted index, so after a crash it is never
   ahead of the log. The server's writer is a thread with a bounded queue;
   tests use an inline writer; the simulator completes writes at random
   moments and loses queued ones in crashes.
   Each entry's results go to its waiting requests as soon as that entry
   is applied, not after every entry the pass applies (E-0093).
5. The Raft log is the only fsynced WAL (E-0034). It is one store per
   node shared by Raft groups (`LogStore`, E-0078): records carry a group
   id, each group reads and appends through its own `RaftLog` handle, one
   flush makes every group's appends durable, and a segment is deleted
   once no group needs an entry in it. Writes zero-fill up to 1 MiB ahead
   of the last record (`RUNWAY`), so a synced write rarely grows the file
   and its fsync need not commit a new size (E-0116); replay stops at an
   all-zero tail. Each group's configuration (its
   voters) is a record in the log too, restated in every segment: written
   when the group is created and read back on every start, so a node's
   arguments never change who votes (R-REPL-3, E-0110). It changes only
   through Raft configuration changes, one member at a time
   (`Replica::propose_conf_change`, R-REPL-4, E-0113), each recorded
   with its index once applied and synced at once. A group founded with
   voters starts after an empty snapshot at index 1, so a replica that
   joins later catches up from a snapshot.
   Every 64 MiB of applied
   log, a **checkpoint** makes the state durable, and the log is compacted
   up to the newest durable index (on the leader, also no further than what
   followers still need, unless the log exceeds 1 GiB). A checkpoint only
   freezes the memtable; the storage thread flushes it (§3.5), so apply
   never waits for it (it used to, by ~190 ms, with redb: E-0037).
   The log's segments live in the data directory, or in `--log-dir` if
   given: a volume of its own, so that flushes and compactions do not
   slow the log's fsyncs (E-0094). The two directories belong together: a
   node refuses to start with log segments left in its data directory, or
   with state in one directory and no log in the other.
6. A proposal is keyed by (log index, term). If another term's entry ends up
   at that index, the proposal was lost and the client gets `NOT_LEADER`,
   which means "not executed": safe to retry.
7. **Snapshots** are sent when a follower needs entries that were
   compacted away, and fetched in chunks (E-0077):

   ```
   leader                                  follower
     │ Raft MsgSnapshot (index, term; no data)  │
     │ ───────────────────────────────────────> │ held back from Raft
     │ SnapshotFetch(index, after = none)       │
     │ <─────────────────────────────────────── │
     │ SnapshotChunk(entries, last key, done?)  │ checked, written into
     │ ───────────────────────────────────────> │ new runs at once
     │            ... one chunk in flight ...   │
     │ SnapshotChunk(done)                      │ MsgSnapshot stepped into
     │ ───────────────────────────────────────> │ Raft; the ready installs
   ```

   - The leader **pins** a read view at its applied index: no copy, and
     the runs it reads stay alive until it is released. One state is
     pinned at a time and reused for every follower while it is at or
     past the start of the log; it is released after 100 ticks unused.
   - A chunk is the entries after the requested key, about 1 MiB
     (`Tuning::snapshot_chunk_bytes`), read from the pinned view on the
     replica thread, at most 8 chunks per tick; requests past that wait
     for the next tick. The follower asks for the next chunk only once
     the last arrived (flow control), asks again after 5 ticks without an
     answer, and gives up after 10 tries; the leader then sends the Raft
     message again. A chunk out of order, malformed or answered `gone`
     ends the fetch.
   - The follower writes each chunk straight into new runs (`RunSink`),
     replacing the applied index and the snapshot marker with the
     snapshot's own as their keys come by. Install is then one manifest
     commit that swaps those runs in as level 1. Memory stays bounded,
     and no step costs more than a chunk. Runs of an abandoned fetch are
     removed with it, and after a crash on open, as no manifest names
     them. The log is reset to the snapshot after the install.
   - While a follower fetches, the leader keeps its log from the pinned
     index, up to twice `max_log_bytes`, so the follower can continue
     from the log once installed instead of needing another snapshot.
   - A snapshot Raft would not need (the follower already has its entry,
     or committed past it) goes straight to Raft without a fetch.

**Recovery.** On open, the engine holds exactly the state as of its
durable tag, which is the applied index it records. The log replays
everything after that.

**Several ranges on a node** (`store.rs`, E-0082, E-0084). A `Store` drives one `Replica` per range over one shared engine
and one shared log, range `r` being log group `r + 1`:

```
   Store ── replicas: range 0, range 1, range 5, ...  (one Raft group each)
     │        each: Db::open_range (its span of keys), RaftLog::group
     ├── engine (one Lsm): freezes only when the store says so
     └── log (one LogStore): one flush job covers every group's appends
```

- The store freezes the shared memtable only when every range's applied
  entries are durable in the log (the freeze rule), and only when the
  memtable is full, a range's log or applied bytes call for a
  checkpoint, or a range waits to install a snapshot. With the freeze
  it records each range's applied index, as its state records it. Once
  that freeze is flushed, each range may compact its log up to it.
- A range receiving a snapshot stops applying until it is installed:
  the install is refused if the range wrote meanwhile (E-0081). Once
  fetched, the snapshot waits until the store has flushed the range's
  keys, then goes to Raft. Entries committed during the pause are
  applied afterwards from the log, unless the snapshot covers them.
- A node with range 0 alone runs it as a standalone replica, which
  freezes its own engine: the files and behaviour of a node from before
  ranges.

**Ranges in the server** (R-PART-5, E-0084). A cluster's range count is
fixed when it is created (`Config::ranges`, kept in the data directory's
`RANGES` file). A keyspace lives in range `keyspace_range(name)`, an
FNV-1a hash; `zeta_proto::request_range` maps each request to its range
for both server and client, and refuses a transaction across ranges. The
replica threads' inputs carry their range; each range has its own write
batch, leader, read permits and quorum debt, and the ranges share one
pacer, as they share the engine.

**Replica threads** (R-PERF-4, E-0103). A node runs one replica thread
per core (`available_parallelism`, which follows a container's CPU
quota), and no more than it has ranges; range `r` is driven by thread
`r mod n`, with its own input queue, and each range sits behind a lock
in the `Store`. A range's writes are built outside the engine's write
lock, which is held only to commit them (`Lsm::write_disjoint`): ranges
own disjoint keys and each is applied by one thread. Thread 0 alone
maintains the store (freezes and checkpoints), every 5 ms or when the
memtable is full, with every range locked, so no range applies while the
memtable freezes and the applied indexes a freeze records are exact.
Each thread publishes the quorum debt of the ranges it leads in its own
slot; the pacer takes the worst. With one thread (one core, or one
range) this is the single replica thread it was. Between nodes, the frame header's
request id names the range, and each connection opens with a hello
carrying the sender's range count; a node refuses a peer whose count
differs. A client asks any node for the topology
(range count and known leaders) on connecting, then keeps a leader hint
and a session per range and one connection per node.

A node that does not lead a request's range forwards it to the leader it
knows of (`forward.rs`, R-WIRE-2), over one multiplexed connection per
peer, keeping the request's deadline and origin; with no leader known it
answers `NotLeader`. A request with `FLAG_NO_FORWARD` in its frame header
is never forwarded but redirected: the Rust client sets the flag, since
it follows leaders itself, and so does a forwarding node, so a request
is forwarded at most once.

Leaders spread over nodes by a fixed preference (`Store::balance`, called
on every pass of the replica thread, R-PART-3): range r prefers voter
r mod n in id order, and its leader hands it over once it has led for
three election timeouts and the preferred node is active and caught up.
A node that is stopping hands off instead (`hand_off`), retrying until it
leads nothing.

### 3.3a Transactions (R-TXN-1..4, one range)

A transaction is one log entry (`Command::txn`), so it commits in one
consensus round (R-TXN-3). Applying it (`Db::write_txn_at`) checks every
condition against the current state, by primary key or through a unique
index entry, then applies the operations in order in one engine write. If
a condition fails, the result lists every failed condition with the
record's current version; otherwise, if an operation fails, the first one
with its error. An aborted transaction discards its writes but still
records its log index. The server proposes a transaction in its own entry,
after the writes queued before it, and paces it like a write.

### 3.3a′ Cross-range transactions (R-TXN-6, E-0117, E-0118)

```
 node receiving the txn (coordinator, coord::Attempt)
   │ prepare each part, in parallel ──► each range's leader: one log entry
   │◄─ Prepared / Aborted / Locked ──    (cross::apply: dry run on a
   │                                      savepoint, lock every key read
   │ all prepared: answer the client      or written, keep the writes)
   └► resolve each part, in background ─► apply or drop; marker remembers
```

- `coord::split` cuts a transaction by range; the anchor's part (first
  condition, else first operation) lists the participants.
- Locks live in each range's system keyspace (`LOCK_INDEX`, keyed by the
  locked storage key), with intents (`INTENT_INDEX`) and markers of
  decided transactions (`DONE_INDEX`). `Db` counts the locks: with none,
  writes and reads skip every check.
- A single-range write, transaction or read that touches a locked key
  stops with `Locked`, undone and never remembered. The server re-runs it
  from its request bytes after a pause doubling from 1 ms to 8 ms, and
  after 200 ms on the same transaction recovers it (`coord::Recovery`, at
  most 64 at once). A cross-range transaction that keeps giving way to
  the same older one, across its attempts, recovers it the same way.
- Steps travel as `CrossRequest`s: run on the node if it leads the range,
  forwarded otherwise, trying every node when none names a leader.
- An attempt aborts only once a part refused for good: a part whose reply
  is lost, or that gave way (wait-die), is recovered by the attempt
  itself. An aborted attempt retries with a new id and the same age. One
  still undecided at the deadline answers an unknown outcome and is
  finished in the background (at most 4096 background tasks per node).
- Resolves are sent after the reply, so a client's next request may meet
  the transaction's own locks for about one round trip.
- **Commit timestamp (R-TXN-10).** An intent keeps its prepare's commit
  timestamp, and a decision marker the transaction's. A commit goes out
  at the highest prepare timestamp, which a recovery finds the same way
  (or takes from a marker). The resolve writes the part at it
  (`WriteView::write_ts`) and its entry commits at or above it, so a
  key's timestamps never go down.

### 3.3b Sessions and remembered replies (R-API-6)

A request may carry an origin, `(session, seq)`. Applying it
(`Db::write_batch_from_at`, `Db::write_txn_from_at`) first admits it
(`session::admit`): a request in an unknown session is refused with
`SessionExpired`; one whose slot, `seq mod 1024`, holds the same sequence
number gets the remembered reply instead of running; one whose slot holds
a newer number is answered `Unavailable`. Otherwise it runs, and its reply
is written to the slot in the same engine write as its effects, so a
crash keeps both or neither. A storage failure is not remembered: it
stops the replica rather than answering.

Every registration and every request in a known session ticks the
replicated `session_clock` and stamps the session with it. Registering the
16,385th session evicts the one with the oldest stamp, header and reply
slots together. The writer keeps the stamps in memory (`Sessions`, two
ordered maps) and rebuilds them from the session headers on open, so
eviction needs no scan of the stamps. A batch of writes ticks the clock
once per request, and its in-memory stamps change only after the batch
commits.

The client registers a random session on its first write and gives each
write a new sequence number. It retries a write with an unknown outcome
(a dropped connection, a failover) with the same origin until its
deadline, `Overloaded` included once an earlier attempt may have run. A
number is released when its request ends, even if the caller drops it, and
the client never takes one 1,024 or more past the oldest it may still
retry. On `SessionExpired` it registers a new session, and resends the
write only if no earlier attempt may have run; otherwise, as at the
deadline, the outcome is reported unknown. The server refuses an origin on
anything but a write or transaction.

### 3.3c Counters and checked arithmetic (R-API-7)

Each record has eight `i64` counters beside its value. The stored record
carries them only when one is non-zero (format 2), so records that never
use counters keep format 1, byte for byte. `add` reads the record, applies
its changes in order with checked arithmetic (`types::apply_changes`), and
fails with `OutOfRange` before writing anything if a result leaves its
bounds; otherwise it writes the record back with a new version and the
same value and keys. The reference model has its own version of the
arithmetic, in 128-bit integers, so a shared bug cannot hide. A transfer
is a transaction of two adds, which aborts as a whole if the debit would
overdraw.

### 3.4 Read path

A strong read (R-CONS-1) first tries the range's **read gate** (E-0104):
after each ready pass the replica thread publishes, for a range it leads
under a **lease** (R-HA-2a, E-0036), when the lease ends on a real-time
clock (one tick short) and the commit index of the lease's term, with its
applied index. A read that finds the lease open and the floor applied
runs on its own task and keeps its result only if the lease still holds
afterwards (`strong_read`). The replica closes the gate before a
leadership transfer sends anything, and whenever it stops leading. Failing
that, the read asks the replica thread for a **read permit**:
- If the leader holds a lease, the permit is granted as soon as the state
  machine has applied up to the current commit index, usually at once.
- Otherwise the read waits for a ReadIndex round.

A follower answers `NOT_LEADER` with the leader's address.

The read itself takes a store snapshot and runs on the request's own task,
concurrently with everything else. Index scans read the index entries in
order, then fetch each record by primary key from the same snapshot. A page
is consistent, and later pages read at the first page's timestamp
(R-CONS-2; see "Paged scans" below).

### 3.5 Storage engine

Zeta's own log-structured engine (`lsm/`, E-0042, decided in E-0046) holds
the state machine, with no write-ahead log of its own. `Db` sits directly
on it: snapshot reads with `get` and ordered scans; atomic write batches;
`replace_all` for snapshot installs; freezes at checkpoints. redb, the
stage 1–2 engine, was removed: it could not become durable without
blocking apply (E-0037).

```
 apply ──► active memtable ──freeze(tag)──► frozen memtables ──flush──► runs
                                                                │  (keys, small values,
                                                                │   pointers)
                                                                └──► blob file (values
                                                                     ≥ 512 B, once)
           (BTreeMap, every               (≤ max_frozen; beyond         level 0
            version tagged with            that the writer flushes       (runs overlap,
            a commit sequence no.)         before its next commit)        newest first)
                                                                              │ all of it, at 4 runs
                                                      level 1: disjoint runs ◄┘
                                                         │ one run at a time, over target
                                                      level 2 (× size_ratio) ... level n
 MANIFEST-n: live runs with their levels + durable tag (= applied index of
 the newest flushed memtable), written and fsynced before it is installed.
```

- The memtable's B-tree holds each key's first 16 bytes inline, as a
  big-endian integer, beside the key: most comparisons end there without
  reading the key's bytes (E-0100).
- A commit tags its writes with a sequence number; a reader takes the
  current version (memtables and runs, behind an `Arc`) and the sequence
  number, and sees exactly the commits up to it.
- **Versions (MVCC, R-STOR-4, E-0124).** A commit also carries its commit
  timestamp (`Db` passes its range's, R-TXN-10), stored with each version
  in the memtable and in the run entry's `ts` field; a key's timestamps
  never go down. Runs order entries by key, then newest first, and a
  level's runs are cut only between keys, so a key's versions stay in one
  run (they may span blocks). `read_at(ts)` sees each key's newest
  version at or below `ts`. Because a key's versions are newer in each
  source than in the next (memtable, frozen, level 0 newest first, then
  levels), a point read stops at the first source with one, and a merge
  takes the first source on equal keys. Compactions merge every version
  and keep, of each key, those newer than the **history horizon** and the
  newest at or below it (a tombstone there goes at the bottom level);
  flushes do the same, so reads are exact at any timestamp from the
  horizon on and `read_at` refuses older ones. `Db` raises the horizon to
  30 s behind each commit it applies; it only grows, and the manifest
  (format 4) records it. Range snapshots (format 2) carry each key's
  commit timestamp, and an install writes keys at them; a key it deletes
  takes the timestamp of the version it hides (E-0125). A batch with no
  operations, which only records a new leader's empty entries as
  applied, keeps the commit timestamp.
- **Reads at a timestamp (R-CONS-3, E-0127).** `Db::at(ts)` gives the
  range as of `ts`, with `get`, `get_by` and `scan`, which never meet
  locks. It takes one view and checks `ts` against two bounds read in
  it. The **resolved timestamp** is the last commit timestamp, or just
  below the lowest prepare timestamp among the range's stored intents;
  above it the read fails with `NotResolved`, which stays between
  nodes. The **history floor** is the engine's horizon, or the range's
  last commit timestamp if earlier (the engine's horizon follows its
  busiest range), and never below the commit timestamp of the last
  installed snapshot (meta key `history_floor`, written by the install);
  below it the read fails with `SnapshotExpired`. Every commit stores its
  commit timestamp, with or without a log index. A read stopped by an unresolved part below the
  last commit fails with `Locked` instead, naming the part's
  transaction, so the server waits for it as for any lock and recovers
  it if it stays; `NotResolved` makes the server pause and retry within
  the deadline.
- **Paged scans (R-CONS-2, E-0128).** A scan cursor is the commit
  timestamp of the first page's state, then the last storage key
  returned. The first page reads the latest state, checking locks; each
  later page reads at the cursor's timestamp, so writes between pages
  never show, and an old cursor fails with `SnapshotExpired`.
- A writer copies keys and values into 1 MiB chunks held under the write
  lock, and the memtable keeps them as slices of those chunks (`Bytes`),
  with one version inline per key; one of 128 KiB or more gets its own
  allocation. A write allocates nothing per key or value, and freeing a
  flushed memtable, which whichever thread drops the last reference does,
  frees a few chunks (E-0065). The memtable's size counts everything
  copied, including copies a commit replaced or an aborted commit left,
  since a live slice keeps its whole chunk (E-0066).
- Runs are written in 1 MiB chunks and synced every 8 MiB, so a flush or
  merge never leaves a burst of dirty pages for the Raft log's fsyncs to
  wait behind (E-0049).
- Values of 512 bytes or more go to a blob file at flush, one per flush,
  written in key order and synced like runs, before the runs that point
  to them (E-0102). A run entry of kind 3 holds a 24-byte pointer: blob
  file number, offset, length, CRC32C of the value. Compaction copies
  pointers; readers resolve them through the block cache, which holds
  blob files in 32 KiB regions beside blocks, so neighbouring values come
  in with one read; a scanning cursor keeps its last region and serves
  the next value from it without a lookup. Each value is checked against
  its pointer's checksum as it is served. A scan reads a value only for
  the entry the merge returns, never for shadowed versions.
- Each run records the blob files it points into and how many bytes of
  each; the manifest (format 3 on) lists those references and every live
  blob file with its size. A compaction whose inputs point into a file at
  least half garbage copies those values into its own blob file, up to
  one output file's worth per compaction. When nothing is due, a run
  pointing into such a file is rewritten in its own level, which
  collects garbage behind runs that only ever move down. A blob file no
  run points to is removed after the manifest that drops it is durable;
  runs hold their blob files open, so readers of older versions still
  read them.
- `freeze` happens when the memtable is full or at a checkpoint. Flushing
  and compaction run on the server's three `zeta-storage` threads, or in the
  simulator at random moments, never on the replica thread. Each worker
  flushes first; background work runs one compaction at a time, so a
  worker is always free to flush (E-0057). Two flushes may run at once,
  since half of a flush is waiting for the disk; they install in the
  order their memtables were frozen (E-0059). A writer over the
  frozen-memtable limit waits for the oldest flush in progress, and
  flushes itself only when none is (E-0058).
- Cursors read ahead on a cache miss: one block, then twice as many at
  each further miss, up to 64 blocks (256 KiB) in one read. Merges read
  the same way but leave the block cache alone.
- A run is blocks of 4 KiB with a CRC each, then a block index and a bloom
  filter (10 bits per key), which stay in memory, then a footer.
- Compaction is leveled, as in RocksDB (E-0057). Level 0 holds flushed
  runs, which overlap; at 4 of them, all are merged with the level-1 runs
  they overlap. Below, each level's runs have disjoint key ranges; level 1
  holds 4 memtables and each further level `size_ratio` times more. A level
  over its target pushes one run, taken in key order round-robin, into the
  runs it overlaps in the next level; a run that overlaps nothing moves
  down without a rewrite. Output is cut into runs of about a memtable.
  Tombstones go when nothing below the output level overlaps the keys.
  A point read checks level 0 and then at most one run per level; a scan
  merges the level-0 runs and one cursor per level.
- Compactions claim their input runs and reserve the key range they write
  in their output level, so several can run at once without sharing a run
  or writing overlapping runs into one level. At 20 runs in level 0,
  writers stall and compact.
- Writes are paced before they are queued (R-LAT-4, `lsm/pace.rs`): the
  leader asks a `Pacer` how long a write must wait, given the engine's
  debt (frozen memtables, level-0 runs), and waits on the request's own
  task. A write may wait at most half the time left before its deadline;
  otherwise it is answered `Overloaded` at once and reserves nothing.
  Past the soft limit (8 level-0 runs, or the frozen-memtable limit) the
  admitted rate starts at 80% of the arriving rate, then every 100 ms
  falls by 20% while debt grows and rises by 25% while it shrinks, never
  below 1 MiB/s. The pacer takes the time as an argument, so it is
  deterministic (E-0071). A write waiting in the pacer holds its bytes of
  the node's queued-bytes budget (256 MiB) but no place in the input
  queue, so its body counts against memory while reads still get in.
- Followers report their debt to the leader once per heartbeat interval
  (a `PeerStatus` peer message). A commit waits for a quorum, so the
  leader paces by the worst debt among the healthiest followers that make
  one with it, when that presses harder than its own. Reports older than
  an election timeout are ignored, and a leader that steps down forgets
  them (E-0079).
- Backpressure runs before a commit (`make_room`), never after, so a write
  that returns an error was not applied. A checkpoint does not freeze again
  while an earlier frozen memtable still waits for its flush.
- A commit syncs the directory (new runs), writes and syncs the manifest,
  syncs the directory, removes the old manifest and syncs again. So only a
  crash inside a commit leaves two manifests; a bad checksum on the newest
  is a torn write only then, and corruption otherwise. If a commit fails
  part way, the engine makes nothing more durable until it is reopened.
- After a crash the engine comes back at exactly its durable tag (anything
  the live manifest does not name is deleted), and Raft replays the rest.
  A new engine writes an empty manifest at once; a node refuses to start
  with the other engine's files in its directory.

### 3.6 Replication details

- raft-rs 0.7, with check-quorum and pre-vote on and `Safe` read-only mode.
  Elections take 10–20 ticks; the server ticks every 100 ms (the tests use
  10 ms).
- Election timeouts are drawn from Zeta's seeded generator, not raft-rs's
  `thread_rng`.
- Peers are configured by slot (`--id`, `--peers`, or derived from the
  StatefulSet). A replica id is the slot in its low 16 bits plus an
  incarnation above them, recorded in the data directory's `NODE` file
  (R-REPL-4a). Connections, addresses and leader hints are keyed by slot,
  so every replica of a slot is reached at its address; Raft messages for
  another replica of this node's slot are dropped.
- Start-up with empty data: the listener is bound first, then the node
  probes every peer (`MSG_PROBE`, one exchange on a connection of its
  own) until all answer "empty" or "founding" (found the cluster, with
  every slot's incarnation 0 as voters) or one answers "formed" (join
  with a random incarnation and no voters). While deciding it answers
  probes itself, so nodes starting together decide together.
- A joining node probes its peers once a second, carrying its id and
  address, until it is the only voter of its slot in every range. Each
  receiver records the slot's newest id, and connects to an address it
  did not start with (a grown cluster). Once a tick each replica thread
  runs `zeta_replica::membership::plan_member_change` (shared with the
  simulator) for the ranges it leads and proposes at most one change per
  range: add an announced replica (announcements count for 5 s) as a
  learner, promote it within 64 entries of the leader's last index, and
  remove a voter the leader no longer hears from once another voter of
  its slot is active. The status page lists each range's
  voters and learners.
- **Commit timestamps (R-TXN-10, E-0123, E-0130).** Each node has one
  HLC, from the wall clock in the server and from simulated time in the
  simulator. A leader stamps each entry it proposes (`Command.ts`); every
  replica commits it at the stamp, or one above the last commit if that
  is higher, and moves its own clock up to it. A leader whose last commit
  is more than a second behind its clock, with nothing in flight,
  proposes an `Advance` entry, which commits nothing but its timestamp,
  at most once a second: an idle range's resolved timestamp then trails
  the clock by a second or so on every replica.
- Graceful stop transfers leadership to another voter first (R-HA-4); a
  stopped node closes incoming peer connections, so peers reconnect to
  whatever replaces it.
- Peer frames are `MSG_RAFT` (a raft-rs message) and `MSG_SNAPSHOT` (an
  `ipb::SnapshotMessage`: a chunk request or a chunk, item 7 of §3.3).

## 4. Wire protocol

Defined in `crates/zeta-proto/proto/zeta/v1/zeta.proto`. Frames: 16-byte
header (`u32 length · u64 request id · u16 type · u16 flags`) plus one
protobuf message. Requests are multiplexed and may complete out of order.
Bytes fields decode to `bytes::Bytes` (no copy out of the receive buffer); the
conversion into core types currently copies values once. A write or
transaction may carry an `Origin` (R-API-6), which the server passes into
the log entry with the operation. Between nodes, `MSG_RAFT` and `MSG_PEER`
frames use the same header, its request id naming the range.

## 5. Bounding and overload (R-LAT-2, R-API-3)

| Resource | Bound | When exceeded |
|---|---|---|
| Frame size | 8 MiB (between nodes: 32 MiB, an append of 4 MiB plus one entry, or a snapshot chunk) | connection closed |
| Requests in flight per connection | 1024 | server stops reading the socket (TCP backpressure) |
| Replica input queue | 16384 | `Overloaded`, immediately; Raft messages are dropped |
| Writes per proposal | 1024 ops or 4 MiB | the rest go in the next proposal |
| Peer send queue | 4096 messages | dropped; Raft retransmits |
| Snapshot transfer | one pinned state per node; one fetch per follower, one chunk (~1 MiB) in flight; 8 chunks served per tick | pinned state reused or replaced; a lost chunk is asked for again; extra requests wait a tick |
| Raft in flight | 256 appends, 256 MiB uncommitted | proposals rejected |
| Log size | 1 GiB | leader compacts even if a follower then needs a snapshot |
| Request deadline | client-set, default 5 s | `DeadlineExceeded`; expired writes are never applied |
| Scan page | 1000 records or 4 MiB | page ends; cursor returned |

## 6. Testing architecture

| Test | Where | What it proves |
|---|---|---|
| Encoding properties | `tuple.rs` unit tests | encoding order = structural order; round-trips |
| LSM model | `zeta-core/tests/lsm.rs` | random commits, aborts, freezes, background work, snapshot installs, old read views, I/O failures part way through flushes, merges and installs, and crashes, against a map: after a crash, exactly the state at the durable tag; flipped bits are reported as corruption, never returned as data; real threads never see a torn snapshot |
| Model-based | `zeta-core/tests/model_based.rs` | random op sequences give identical results in the engine and the reference model (`model.rs`), including errors, versions, paging |
| Crash recovery | `zeta-core/tests/crash.rs` | `Db` with every batch at a log index; crashes, also in the middle of flushes and merges: the database comes back at exactly the state of its applied index, and replaying the log from there gives the same results as the first time |
| Log crash safety | `zeta-replica/src/log.rs` tests | after crashes with torn writes and injected I/O failures, the log reopens to exactly its last synced state |
| Range simulation | `zeta-replica/tests/ranges_sim.rs` | 3 nodes, each a `Store` of 3 ranges with the same keyspace name, under loss, duplication, delay, partitions and crashes with lost and torn log writes; small logs, so lagging ranges install snapshots of their own span: every key's history linearizable, every range's replicas converge (E-0082) |
| Replication simulation | `zeta-replica/tests/sim.rs` | 3 replicas with loss, duplication, delay, partitions, crashes and slow disks (log writes completed at random moments, two thirds of seeds; queued writes lost or half-written in crashes), clients writing, reading and sending transactions, each client in its own session and retrying writes with unknown outcomes (R-API-6): agreement, results equal the model's, durability, no stale reads (each read checked against a window of log indexes), convergence, and linearizability of the clients' own history, checked black-box (below); tiny memtables and cache, so flushes, merges and evictions are constant; plus the isolated-leader lease regression (E-0036) |
| Linearizability checker | `zeta-core/src/linearize.rs` | Wing–Gong search with Lowe's memoization, as in Porcupine, over call and return times and results only: some order respects real time and gives every client its result under the reference model (R-VER-3) |
| End-to-end | `zeta-server/tests/e2e.rs` | real sockets: operations, concurrency, deadlines; a 3-node cluster survives a leader crash, a restart and a graceful stop with no acknowledged write lost |
| Benchmarks | `zeta-bench`, `scripts/bench-*.sh` | W1–W7 vs Postgres, Redis, SQLite, TiKV and FoundationDB in identical containers |

The linearizability checker itself reads only client-side records, so it
can check real clusters too. Its search places known outcomes first and
unknown ones only when needed, and places any operation that leaves the
state unchanged as early as it can, without backtracking over that choice
(E-0074). In the simulator, a request whose client never learned the
outcome is settled as an idempotent retry would settle it: dropped if its
entry (noted by index and term when proposed) is not in the agreed log,
otherwise given the result it had, with its return time still unknown.

`SimDisk` implements the `File` trait: writes are volatile until
`sync_data`; a crash keeps the durable image plus a random subset of
unsynced writes (torn at 512-byte sectors); `arm_failure(n)` fails all I/O
after `n` operations. Every random choice comes from `SimRng` and one seed;
`ZETA_SEED=n` reproduces a failure, `ZETA_TEST_SCALE=k` multiplies the seed
count (the full tier uses 20).

Tiers (SPEC §10.1): `scripts/test-quick.sh` (~30 s today),
`scripts/test-full.sh` (scaled tests plus the Postgres benchmark).

## 7. Build and run

- Toolchain pinned in `rust-toolchain.toml`.
- One node: `cargo run -p zeta-server --release -- --listen 127.0.0.1:7400 --data zeta-data`
- A cluster: add `--id N --peers 1=host1:7400,2=host2:7400,3=host3:7400` to
  each node.
- Kubernetes: the image is `deploy/Dockerfile` (`docker build -f
  deploy/Dockerfile -t zeta:dev .`), the chart `deploy/helm/zeta`: one
  StatefulSet in parallel pod management, a headless Service that
  publishes pods before they are ready (peers), a client Service, and a
  PodDisruptionBudget of one. Each pod derives its id and peers from
  its name and the cluster size (`--peer-service`, `--cluster-size`;
  R-K8S-6, E-0108); probes use the admin endpoint on port 8400.
- raft-rs's build needs `scripts/protoc-compat` (set in `.cargo/config.toml`,
  E-0035).
- Linux binaries for benchmarks: `scripts/build-linux.sh` (builds in Docker).
- Benchmarks: `scripts/bench-stage2.sh [duration] [records] [concurrency] [targets]`
- Storage engine against fjall and RocksDB, in process: `bench/engines`
  (its own crate, outside the workspace; `cargo run --release -- <zeta|fjall|rocksdb> [keys]`)
  (`scripts/bench-stage1.sh` is the single-node stage 1 baseline);
  results are appended to `bench-results/*.jsonl`.
