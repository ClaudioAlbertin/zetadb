# Zeta — Architecture

> How Zeta is built. [SPEC.md](SPEC.md) says **what** Zeta must do;
> [EVOLUTION.md](EVOLUTION.md) says **why** it is the way it is and how it got
> there; [ROADMAP.md](ROADMAP.md) says **what comes next**. This file describes
> the implementation **as it is today**, plus the intended shape where that
> already constrains today's code. Update it in the same change as the code it
> describes.

**Current state (2026-12-21): stages 3, 4 and 5 in progress.** A cluster of 1
or 3 nodes runs a fixed set of ranges, each its own Raft group over a
shared log and engine, with transactions within and across ranges, HLC
commit timestamps, MVCC reads as of a timestamp, read modes served by
any replica fresh enough (strong, session, bounded, as of), and change
feed subscriptions over several keyspaces, served by any replica, whose
deletions are kept for a day. Range 0 is the meta range: it holds every
keyspace's definition and places new keyspaces in the range with the
fewest. Nodes learn their zone, and can be removed for good, admitted
again, or removed by zone, with the `zeta` command (R-REPL-4b, R-HA-5).
Range splits do not exist yet (see ROADMAP). On one node in containers
of 2 CPUs, Zeta outruns Postgres on all six benchmark workloads, from
1.07× on the index scan to 2.7× on point reads (BENCHMARKS.md).

## 1. Overview

Zeta is a cluster of nodes. Each node accepts client requests, keeps a
replicated log, and stores data in its own storage engine. This section is
the map; the rest of the document zooms into each box.

A **range** is a contiguous slice of the keyspace. Each range is its own
Raft group, so its writes are agreed on by a majority of the nodes that
hold a replica of it. A node holds one replica of each range, and all of
them share one log and one engine.

```mermaid
flowchart TD
  CL["client (zeta-client)"]
  subgraph SRV["zeta-server: one node"]
    NET["network tasks"]
    RT["replica threads"]
    PT["peer tasks"]
  end
  subgraph REPL["zeta-replica"]
    ST["Store"]
    RP["Replica, one per range"]
    RL["RaftLog"]
  end
  subgraph CORE["zeta-core"]
    DB["Db"]
    LSM["LSM engine"]
  end
  CL -->|"requests"| NET
  NET -->|"input queue"| RT
  RT --> ST
  ST --> RP
  RP --> RL
  RP --> DB
  DB --> LSM
  RT -->|"Raft messages"| PT
  PT -->|"to other nodes"| PEER["peer nodes"]
  PEER -->|"MSG_RAFT frames"| NET
```

What each box does:

- **`zeta-client`**: one multiplexed connection per node. It sends each
  request to its range's leader, except a read in a mode other than
  strong and a change feed page, which go to each node in turn; it
  follows `NOT_LEADER` redirects, retries what is safe to retry, keeps
  the session's latest timestamp (R-CONS-6), and turns feed pages into
  subscriptions (R-CDC-1).
- **Network tasks**: a connection task reads frames and starts a
  per-request task (at most 1024 in flight per connection). Strong reads
  ask for a read permit, then run on a snapshot; reads in other modes run
  on a resolved snapshot, with no permit; change feed pages likewise,
  within a budget of four at once per node. Writes and schema changes go to the
  input queue. `MSG_RAFT` frames from peers go there too.
- **Input queue**: a bounded queue (16384) per replica thread.
- **Replica threads**: one per core and at most one per range (range `r`
  runs on thread `r mod n`). Each thread drains its inputs, batches each
  range's writes (at most 1024 ops or 4 MiB) into one proposal, ticks and
  steps Raft, runs `handle_ready` per range and applies the store's freeze
  rule. It then routes the output: messages to peer queues, results and
  read permits to the waiting requests.
- **Peer tasks**: one outgoing connection per peer with a bounded queue
  (4096). A full queue drops messages, and Raft retransmits.
- **`Store`**: one `Replica` per range (range 0 alone is a standalone
  replica).
- **`Replica`**: the raft-rs `RawNode`, our read lease, proposal
  bookkeeping and apply.
- **`RaftLog`**: a segmented, CRC-checked log (`raft-*.log` segments on a
  `Vfs`). It is the node's only fsynced WAL.
- **`zeta-core` `Db`**: sits on Zeta's LSM (on a `Vfs`): a memtable and
  background flush to sorted runs. It has no WAL of its own, because the
  Raft log is one.

## 2. Crates

Zeta is a Cargo workspace of seven crates. The split follows one rule:
code that must be deterministic is kept apart from the code that talks to
the network and the disk.

```mermaid
flowchart BT
  subgraph DET["deterministic: runs under the simulator"]
    CORE["zeta-core"]
    PROTO["zeta-proto"]
    REPLICA["zeta-replica"]
  end
  subgraph SHELL["shells: tokio and threads"]
    SERVER["zeta-server"]
    CLIENT["zeta-client"]
    BENCH["zeta-bench"]
    CLI["zeta-cli"]
  end
  PROTO --> CORE
  REPLICA --> PROTO
  REPLICA --> CORE
  SERVER --> REPLICA
  CLIENT --> PROTO
  CLIENT --> CORE
  BENCH --> CLIENT
  CLI --> CLIENT
```

| Crate | Responsibility | Depends on |
|---|---|---|
| `zeta-core` | Tuple encoding, data model, engine (`Db`), the log-structured storage engine (`lsm/`), reference model, HLC (`hlc.rs`), change feeds and their purge (`feed.rs`), cross-range coordination (`coord.rs`, `cross.rs`), the catalog and client sessions, `Vfs` and simulated disk, CRC32C, deterministic PRNG. **No async runtime, no direct I/O** except through what is handed to it, so it runs under simulation (R-EXEC-3). | — |
| `zeta-proto` | The `.proto` schemas: the published API (`zeta.v1`) and the internal replication commands (`zeta.internal.v1`); frame header; conversions. | zeta-core, prost, bytes |
| `zeta-replica` | One Raft replica as a deterministic state machine: the durable log (`log.rs`) and `Replica` (`replica.rs`), which wraps raft-rs and applies committed commands to a `Db`. No threads, no clock, no sockets. | zeta-core, zeta-proto, raft, protobuf 2 |
| `zeta-server` | Network shell: client and peer connections on one port, the replica thread, the log-writer thread (`logwriter.rs`), three storage threads (`zeta-storage-*`, LSM background work), deadlines, bounded queues, the real-directory `Vfs`. The admin endpoint (`admin.rs`: health, readiness, Prometheus metrics, a status page, on its own port; R-WIRE-3) and the metrics it renders (`metrics.rs`: per-thread shards of atomic request counters, plus node gauges for replica queues, storage background time and write pacing). Structured logs as JSON lines on stderr, through `tracing` and a lossy background writer (R-OBS-2). The node's zone (`zone.rs`, R-K8S-3): `ZETA_ZONE`, or its Kubernetes node's zone label read from the API server at startup. The binary allocates with jemalloc (E-0106). | zeta-core, zeta-proto, zeta-replica, protobuf, prost, bytes, tokio, socket2, tikv-jemallocator, tracing, tracing-subscriber, tracing-appender, ureq, serde_json, rustix (Linux: `posix_fadvise`), nix (macOS: `F_RDAHEAD`) |
| `zeta-client` | Rust client: multiplexed requests over one connection per node; redirects and retries (R-API-5); read modes and the session timestamp (R-CONS-3, R-CONS-6); change feed subscriptions (R-CDC-1). | zeta-core, zeta-proto, tokio |
| `zeta-cli` | The `zeta` command: list, remove and admit nodes, evacuate a zone (R-REPL-4b, R-HA-5), through any node. In the server image. | zeta-client, tokio |
| `zeta-bench` | Closed-loop load generator for W1–W7 (and W7z) against Zeta, Postgres, Redis, SQLite, TiKV and FoundationDB. The FoundationDB target is behind the `fdb` feature, because it links `libfdb_c` (`scripts/build-linux.sh` takes it from the server image). | zeta-client, tokio-postgres, redis, rusqlite, tikv-client, foundationdb (optional), hdrhistogram |

Rule: the async runtime (tokio) and threads live only in shells
(`zeta-server`, `zeta-client`, `zeta-cli`, `zeta-bench`). Anything that must be
deterministic belongs in `zeta-core` or `zeta-replica` and takes its I/O,
time and randomness as inputs.

## 3. Data model implementation

This section follows the data from the key encoding, through the write
and read paths, down to the storage engine and the replication details.

### 3.1 Keys

A key is a tuple of typed components. Its byte encoding sorts the same way
as the tuple does, so the storage engine can compare plain bytes.

Tuples (`tuple.rs`) use a self-describing, order-preserving encoding:
tag byte per component, escaped variable-length bytes/strings, fixed-width
big-endian numbers with sign/float transforms. All tags are in `0x05..0xFF`,
which reserves bytes below `0x05` as separators for the storage layout and
makes `0xFF` an upper bound for "everything extending this prefix". The
structural `Ord` on `Tuple` is implemented independently of the encoding, and
tests check that the two agree.

### 3.2 Storage layout (`layout.rs`)

This part says how records, indexes and system data are laid out as keys
and values in the engine, and how those keys are divided among ranges.

Everything lives in **one ordered byte keyspace** (R-PART-1), cut into
ranges by keyspace id (below):

| Entry | Key | Value |
|---|---|---|
| Record | `ks_id(u32) · 0u16 · enc(pk) · 0x02` | `StoredRecord`: format byte (1), version, key set, value |
| Unique index entry | `ks_id · idx_id(u16) · enc(key) · 0x02` | `enc(pk)` |
| Non-unique index entry | `ks_id · idx_id · enc(key) · 0x02 · enc(pk)` | empty |
| Catalog | `sys · 0u16 · name` | `KeyspaceDef`: format byte (2), id, name, indexes, change feed flag (format 1 had none: off). Outside the meta range, written only by `InstallCatalog` |
| Metadata | `sys · 1u16 · name` | e.g. `applied_index`, `last_version`, `session_clock`, `catalog_version`, `catalog_installs`; in the meta range also `directory_version` |
| Session (R-API-6) | `sys · 2u16 · id(u128 BE)` | the session clock at its last use (u64 BE) |
| Remembered reply | `sys · 3u16 · id · slot(u16 BE)` | tuple: sequence number, reply kind, outcome or error |
| Cross-range lock, intent, record, marker (§3.3a) | `sys · 4u16 · key`, `sys · {5,6,7}u16 · txn id` | the holder; the prepared part; the coordinator's record; the outcome |
| Change feed entry (R-CDC-1) | `sys · 8u16 · ks(u32) · commit_ts(u64 BE) · enc(pk)` | kind: live (0) or deleted (1) |
| Delete marker | `sys · 9u16 · ks(u32) · enc(pk)` | commit_ts (u64 BE); purged with its feed entry after a day |
| Marker purge (R-CDC-5) | `sys · 10u16 · ks(u32)` | `E` (u64 BE), then the pk of the last entry visited at `E`, if any |
| Directory (R-PART-6) | `sys0 · 11u16 · name`, range 0 only | `KeyspaceDef`, as in the catalog; its id names the keyspace's range |

A **range** is the unit that one Raft group replicates. Each range owns a block of 65,536 keyspace ids (E-0081): range `r` owns
`[r << 16, (r + 1) << 16)`. The first id of the block, `sys = r << 16`,
holds the range's system data above; its keyspaces take the ids after
it. So all of a range's keys form one contiguous span
(`layout::range_span`), which its snapshots copy and replace. Range 0 is
`sys = 0` and keyspaces from 1: the layout from before ranges, so existing
data is range 0 unchanged. A node runs a fixed set of ranges (`--ranges`,
default 1), each a `Db` opened with `Db::open_range` on the engine they
share.

The `0x02` separator after a key makes exact lookups never match longer keys
and sorts a tuple before its extensions. Tuple bounds map to byte bounds in
`layout::storage_bounds` (prefix semantics, see SPEC R-DATA-6).

Each record stores its own key set, so deletes and key-set replacements can
remove stale index entries without the client listing them (R-DATA-3).

**Change feed.** A change feed is a per-keyspace, ordered index of what
changed and when. In a keyspace that keeps one (E-0131, E-0132; `create_keyspace` takes an
optional `changes` flag, unset meaning the cluster's default, `--changes
on|off`, on unless set; reading the feed of a keyspace without one is
`InvalidArgument`), every write of a
record moves its one change feed entry to the commit's timestamp, in the
same engine commit, as a secondary index entry moves (`db::note_change`).
The entry it removes is found from the commit timestamp of the record's
current version, which the engine's point read reports
(`get_ts_with`), or from the key's delete marker; so the index costs no
extra read for a live record. A cross-range part indexes its records at
its resolve, at the transaction's timestamp, not at its prepare.
`Db::check_changes` verifies the whole index against the records; every
state comparison in the tests and both replica simulations run it.

`Db::changes` (`feed.rs`) reads one keyspace's feed a page at a time. The
**resolved timestamp** of a range is the timestamp up to which its commits
are final (defined in §3.5). A **watermark** is that timestamp, reported
on the last page of a round: a consumer that has applied every change
so far holds the keyspace exactly as it was at that timestamp. A
round starts at the range's resolved timestamp `W`, or at a `W` the
request names, and reads, as of `W`,
the entries after the round's start and at or before `W`, each live
record at `W`, and ends with the watermark `W`. Its pages keep `W`,
unless the round outlives the history window: then it carries on from
its last entry at the oldest timestamp still kept, `W'`, re-sending what
changed since, and ends exact with the watermark `W'`. A bootstrap (a
read from the beginning) skips delete markers up to its first `W`. The
cursor (format byte 2) holds the keyspace, the round's start, its
current `W`, that first `W`, and the last entry read. `limit` bounds the
entries visited, so a page may hold fewer changes. A request may name
where a new round ends (`upto`), at most the resolved timestamp (moved
up to the history floor if below it). Each change carries the cursor
just after it, and each page the serving replica's resolved timestamp.
A consumer much slower than the write rate can take long to reach a
watermark, as each continuation adds what changed meanwhile. A cursor
does not record the key bounds, and a replica behind a cursor answers
`NotResolved`. One keyspace per call: merging
keyspaces and ranges is the client's job.

Delete markers are kept for a day (`CDC_RETENTION_MS`, R-CDC-5, E-0141).
The first batch of writes or `Advance` a range applies in each second
of commit time purges older ones (a schema change or session
registration first in its second skips that second's purge): it
goes on through each keyspace's feed entries in commit order from where
it last stopped, up to a day before its commit timestamp and never past
the resolved timestamp, visiting at most 1024 entries, and removes the
markers among them; finding nothing to visit, it writes nothing. Each
keyspace records how far it got, `E`: every
marker above `E` is still there. A page whose round needs markers at or
below `E` (above its start, or above a bootstrap's first `W`) fails with
`CursorExpired`, as read in the round's own view, so a round still in
the history window reads the markers as they were. Replicas apply the
same entries at the same timestamps, so they purge alike.

On the wire (E-0140), a `changes` request reads one page. Any node
serves it from its own replica, without forwarding first; one behind
the cursor or the round's end redirects or forwards it to the leader,
which waits as for an `as_of` read. A node reads at most four pages at
once and answers others `OVERLOADED` (R-CDC-6). The client's
`subscribe` reads several keyspaces a page at a time, each from the next
node in turn, and polls with a growing pause (up to 200 ms) while
nothing comes. With several keyspaces it ends every round at one
timestamp, the highest of their last watermarks or, if higher, the
lowest resolved timestamp they reported, and delivers a watermark only
when all of them stand at it: each keyspace is exact at its own
watermark only, and a feed holds each record's latest state, not older
ones, so a merge by the lowest watermark would not be exact. The first
round has no common end: each keyspace ends it where it can, and the
next brings them together. Its cursor holds each keyspace's position,
not the key bounds, so it resumes only with the same bounds. A page
that moves through entries counts as progress even if the bounds leave
them all out; only a round ending where the last did makes the client
pause.

### 3.3 Write path

This part follows one write from the client to the storage engine. A
write is first agreed on by a majority of replicas through the Raft log,
and only then applied to the engine.

```mermaid
flowchart LR
  C["client"] --> S["server"]
  S --> IQ["input queue"]
  IQ --> RT["replica thread"]
  subgraph LEADER["leader"]
    RT --> B["1. batch into one Command"]
    B --> P["2. propose: append to log in memory"]
    P -->|"hand off"| LW["log-writer thread: write and fsync"]
    P --> F["3. send appends to followers"]
  end
  F --> M["4. majority durable: committed"]
  LW -->|"wake replica thread"| M
  M --> A["5. apply to the memtable"]
  A --> R["results to the waiting requests"]
```

In the diagram, the leader's own disk counts as one vote when deciding
whether an entry is durable on a majority. The log-writer thread does one
write and fsync per batch of queued jobs. Apply is
`Db::apply_batch_from_at(index)` into the memtable, and each entry's
results go back as soon as that entry is applied. The numbered list below
gives the details.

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
   node refuses to start with log segments left in its data directory,
   with state in one directory and no log in the other, or with two
   directories whose `STORE` files, a random id written into both when
   they are created, differ.
6. A proposal is keyed by (log index, term). If another term's entry ends up
   at that index, the proposal was lost and the client gets `NOT_LEADER`,
   which means "not executed": safe to retry. Each tick also fails the
   proposals of an earlier term whose index the log no longer reaches or
   holds another term's entry at (`drop_lost`, E-0146): an idle range
   would otherwise keep them, and a pending proposal stops its leader
   from advancing the commit timestamp.
7. **Snapshots** are sent when a follower needs entries that were
   compacted away, and fetched in chunks (E-0077):

   ```mermaid
   sequenceDiagram
     participant L as leader
     participant F as follower
     L->>F: Raft MsgSnapshot (index, term, no data)
     Note over F: held back from Raft
     F->>L: SnapshotFetch (index, after = none)
     L->>F: SnapshotChunk (entries, last key, done?)
     Note over F: checked, written into new runs at once
     Note over L,F: one chunk in flight at a time
     L->>F: SnapshotChunk (done)
     Note over F: MsgSnapshot stepped into Raft, the ready installs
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

**Several ranges on a node** (`store.rs`, E-0082, E-0084). A `Store` drives
one `Replica` per range over one shared engine and one shared log, range
`r` being log group `r + 1`:

```mermaid
flowchart TD
  subgraph STORE["Store"]
    R0["Replica: range 0"]
    R1["Replica: range 1"]
    R5["Replica: range 5 ..."]
  end
  R0 -->|"Db::open_range: its span of keys"| EN["engine: one Lsm"]
  R1 --> EN
  R5 --> EN
  R0 -->|"RaftLog::group"| LG["log: one LogStore"]
  R1 --> LG
  R5 --> LG
```

Each replica is one Raft group and opens its own span of keys in the
engine. The engine freezes only when the store says so. In the log, one
flush job covers every group's appends.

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
`RANGES` file). A keyspace lives in the range the meta range chose for it
(below); `zeta_proto::request_range` maps each request to its range for
both server and client, given a lookup of keyspace ranges, and sends
schema changes and unknown keyspaces to the meta range. The
replica threads' inputs carry their range; each range has its own write
batch, leader, read permits and quorum debt, and the ranges share one
pacer, as they share the engine.

**The meta range** (R-PART-6, E-0144). Range 0's system keyspace holds
the directory (`DIRECTORY_INDEX`): every keyspace's definition, whose id
names its range, and a version raised by each change
(`zeta-core/src/db/meta.rs`). Creating a keyspace or an index is a
command in range 0's log (`Db::define_keyspace_at`, `define_index_at`),
which picks the range with the fewest keyspaces. Every range records the
directory version its catalog matches and how many installs it applied.
Each pass of a replica thread, the leader of a range whose catalog is
behind its node's replica of the directory proposes an `InstallCatalog`
command with what differs (`Db::catalog_behind`, `install_catalog_at`),
one in flight per range. The meta range installs its own keyspaces in
the directory's commit. The server routes by its replica of the
directory (`Ctx::locate`), answers a schema change once the keyspace's
range here has installed it, and holds a request for a keyspace that is
in the directory but not yet in its range. A client caches each
keyspace's range, asking a node with a topology request on a miss.

**Replica threads** (R-PERF-4, E-0103). A replica thread is the loop that
drives the ranges assigned to it. A node runs one replica thread
per core (`available_parallelism`, which follows a container's CPU
quota), and no more than it has ranges; range `r` is driven by thread
`r mod n`, with its own input queue, and each range sits behind a lock
in the `Store`. For example, with 2 threads and 4 ranges:

```mermaid
flowchart LR
  subgraph T0["replica thread 0"]
    R0["range 0"]
    R2["range 2"]
  end
  subgraph T1["replica thread 1"]
    R1["range 1"]
    R3["range 3"]
  end
  T0 --> EN["shared engine"]
  T1 --> EN
```

A range's writes are built outside the engine's write
lock, which is held only to commit them (`Lsm::write_disjoint`): ranges
own disjoint keys and each is applied by one thread. Thread 0 alone
maintains the store (freezes and checkpoints), every 5 ms or when the
memtable is full, with every range locked, so no range applies while the
memtable freezes and the applied indexes a freeze records are exact.
Each thread publishes the quorum debt of the ranges it leads in its own
slot; the pacer takes the worst. With one thread (one core, or one
range) this is the single replica thread it was.

Between nodes, the frame header's
request id names the range, and each connection opens with a hello
carrying the sender's range count; a node refuses a peer whose count
differs. A client asks any node for the topology
(range count and known leaders) on connecting, then keeps a leader hint
and a session per range and one connection per node. A topology request
may also name up to 64 keyspaces; the response gives each one's range as
the node's directory knows it, and the client caches what it learns.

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

A transaction groups several operations and conditions so that they all
take effect, or none does. Within one range this costs a single log entry.

A transaction is one log entry (`Command::txn`), so it commits in one
consensus round (R-TXN-3). Applying it (`Db::write_txn_at`) checks every
condition against the current state, by primary key or through a unique
index entry, then applies the operations in order in one engine write.

If a condition fails, the result lists every failed condition with the
record's current version; otherwise, if an operation fails, the first one
with its error. An aborted transaction discards its writes but still
records its log index. The server proposes a transaction in its own entry,
after the writes queued before it, and paces it like a write.

### 3.3a′ Cross-range transactions (R-TXN-6, E-0117, E-0118)

A cross-range transaction touches keys in more than one range, so no
single log entry can commit it. It uses two phases. First every range
**prepares** its part: it locks the keys and keeps the writes as an
**intent**, a prepared write that is not yet visible. Once all parts are
prepared, the coordinator (the node that received the transaction) answers
the client and then tells each range to **resolve**: apply the intent or
drop it.

```mermaid
sequenceDiagram
  participant C as coordinator
  participant L as each range's leader
  Note over C: coord::Attempt
  C->>L: prepare each part, in parallel
  Note over L: one log entry (cross::apply)<br/>dry run on a savepoint<br/>lock every key read or written<br/>keep the writes
  L-->>C: Prepared, Aborted or Locked
  Note over C: all prepared: answer the client
  C->>L: resolve each part, in background
  Note over L: apply or drop the intent<br/>a marker remembers the outcome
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

A session lets a client retry a write without running it twice. The
server remembers the reply to each recent request, so a retry gets the
same answer.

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

### 3.3c Atomic add (R-API-7)

`add` treats a record's value as a signed 64-bit integer, eight bytes
little-endian (`types::encode_number`, `decode_number`), for that one
operation; nothing else in the engine reads values. A missing record
counts as zero. `types::apply_add` checks the value's length, adds with
checked arithmetic and applies the bounds; on any failure nothing is
written. Otherwise the record is written back with the sum as its value,
a new version and the same keys. The reference model has its own
version, which decodes the bytes by hand and adds in 128-bit integers, so
a shared bug cannot hide. `add` runs in the same apply step as every
other write, so it is atomic with the change feed, which notes an add
that creates a record as a new record, and with cross-range transactions.
On the wire, `AddRequest` carries `delta`, `min` and `max`; the sum comes
back in `WriteResult.value`, and the value found in `Error.value` for
`OUT_OF_RANGE`. A transfer is a transaction of two adds on two records,
which aborts as a whole if the debit would overdraw.

### 3.4 Read path

A read returns data from one consistent snapshot. A strong read must also
be sure that this node is still the leader, so it never returns stale
data (R-CONS-1). The diagram shows the three ways a strong read gets that
assurance, from fastest to slowest.

```mermaid
flowchart TD
  R["strong read arrives"] --> G{"read gate open?<br/>lease held, floor applied"}
  G -->|"yes"| FAST["run on its own task"]
  FAST --> CHK{"lease still held afterwards?"}
  CHK -->|"yes"| OK["return the result"]
  CHK -->|"no"| PERMIT
  G -->|"no"| PERMIT["ask the replica thread for a read permit"]
  PERMIT --> L{"leader holds a lease?"}
  L -->|"yes"| WAIT["permit once applied up to the commit index"]
  L -->|"no"| RI["wait for a ReadIndex round"]
  WAIT --> SNAP["take a store snapshot and read"]
  RI --> SNAP
  PERMIT -.->|"on a follower"| NL["NOT_LEADER with the leader's address"]
```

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

A follower answers a strong read `NOT_LEADER` with the leader's address,
or forwards it to the leader if the client did not ask for redirects.

A read in another mode (R-CONS-3, E-0139) runs on whichever node gets
it, without forwarding first (`fresh` in the server). `as_of` reads at
its timestamp, a later page of a scan at its cursor's, and `session` and
`bounded` at the replica's resolved timestamp, if that is at or after
the session's timestamp, or within the staleness bound by the node's
clock. A replica that cannot serve the read, because its resolved
timestamp is too low or its history too short, redirects or forwards it
to the leader, which serves `session` and `bounded` as strong reads and
makes `as_of` wait until resolved. A `session` or `as_of` timestamp
more than twice `MAX_CLOCK_JUMP_MS` ahead of the node's clock is refused
as invalid (E-0145). A follower never waits, and never
starts the recovery of a cross-range transaction whose lock it meets.
The request's `read` field carries the mode, and the response's `ts` the
timestamp. Every response carries the timestamp
it was served at: a strong read's is the snapshot's commit timestamp, a
write's the range's commit timestamp after it applied, a cross-range
transaction's its commit timestamp. The client keeps the highest it has
seen, over all ranges, as its session timestamp, sends non-strong reads to each node in
turn, and follows redirects as for any request.

The read itself takes a store snapshot and runs on the request's own task,
concurrently with everything else. Index scans read the index entries in
order, then fetch each record by primary key from the same snapshot. A page
is consistent, and later pages read at the first page's timestamp
(R-CONS-2; see "Paged scans" below).

### 3.5 Storage engine

The storage engine keeps each range's state on disk. It is a
log-structured merge tree (LSM): writes go to an in-memory table, which is
flushed to sorted files called **runs**, and runs are merged in the
background.

Zeta's own log-structured engine (`lsm/`, E-0042, decided in E-0046) holds
the state machine, with no write-ahead log of its own. `Db` sits directly
on it: snapshot reads with `get` and ordered scans; atomic write batches;
`replace_all` for snapshot installs; freezes at checkpoints. redb, the
stage 1–2 engine, was removed: it could not become durable without
blocking apply (E-0037).

The write side: a write enters the active memtable. When a memtable is
frozen, it waits to be flushed. Each memtable keeps a small filter of
its keys' hashes (two bits in one word per key, a bit per 16 bytes of
memtable), so a point read of a key it lacks skips its lock and tree
(E-0158).

```mermaid
flowchart LR
  AP["apply"] --> AM["active memtable<br/>(BTreeMap, each version tagged<br/>with a commit sequence no.)"]
  AM -->|"freeze(tag)"| FM["frozen memtables<br/>(at most max_frozen)"]
  FM -->|"flush: keys, small values, pointers"| L0["level 0 runs"]
  FM -->|"flush: values of 512 B or more, once"| BLOB["blob file"]
```

Beyond `max_frozen`, the writer flushes before its next commit. The levels
below hold the flushed runs:

```mermaid
flowchart TD
  L0["level 0: runs overlap, newest first"] -->|"all of it, at 4-12 runs"| L1["level 1: disjoint runs"]
  L1 -->|"one run at a time, when over target"| L2["level 2: size_ratio times larger"]
  L2 --> LN["... level n"]
  MAN["MANIFEST-n: live runs with their levels,<br/>and the durable tag"]
  L1 -.-> MAN
  L2 -.-> MAN
```

The manifest lists the live runs with their levels, and the durable tag
(the applied index of the newest flushed memtable). It is written and
fsynced before it is installed.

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
  and keep, of each key, those newer than the **history horizon** (the
  oldest timestamp that can still be read) and the
  newest at or below it (a tombstone there goes at the bottom level);
  flushes do the same, so reads are exact at any timestamp from the
  horizon on and `read_at` refuses older ones. `Db` raises the horizon to
  30 s behind each commit it applies; it only grows, and the manifest
  (format 4) records it. Range snapshots (format 2) carry each key's
  commit timestamp, and an install writes keys at them; a key it deletes
  takes the timestamp of the version it hides (E-0125). A batch with no
  operations, which only records a new leader's empty entries as
  applied, keeps the commit timestamp.
- **Reads at a timestamp (R-CONS-3, E-0127).** A read may ask for the data
  as it was at an earlier time. For example, a read at `ts` sees each key's
  newest version at or below `ts`, whatever was written after. `Db::at(ts)` gives the
  range as of `ts`, with `get`, `get_by` and `scan`, which never meet
  locks. It takes one view and checks `ts` against two bounds read in
  it. The **resolved timestamp** (the time up to which the range's commits are
  final) is the last commit timestamp, or just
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
  pointers only, so after random writes neighbouring keys' values lie in
  about one file per flush; each file holds its values in key order.
  Readers resolve pointers in one way, whatever the cache holds
  (E-0164): a value the block cache holds, keyed by its blob file and
  offset, is served from it; otherwise a
  point read reads the value alone, and a scan reads an 8 KiB span from
  the value on, in its direction, uncached. A value is cached only on
  its second miss (a doorkeeper of recent misses, as in TinyLFU), and
  values may take at most an eighth of each cache shard, so values read
  once never evict the run blocks every read needs (E-0153, E-0161). A
  scanning cursor keeps the last span it read from each of up to 32
  files and serves the next values from them without a lookup, so a
  short scan reads each file about once. Each value is checked against
  its pointer's checksum as it is served. A scan reads a value only for
  the entry the merge returns, never for shadowed versions.
- Each run records the blob files it points into and how many bytes of
  each; the manifest (format 3 on) lists those references and every live
  blob file with its size. A compaction whose inputs point into a file at
  least half garbage copies those values into its own blob file, up to
  one output file's worth per compaction. When
  nothing is due, a run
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
  order their memtables were frozen (E-0059). A replaced version is freed by background work once no reader
  holds it (at most 64 wait), never by the reader or writer that drops
  the last reference, so none of them pays for freeing a flushed memtable
  or closing removed files (E-0155). A writer over the
  frozen-memtable limit waits for the oldest flush in progress, and
  flushes itself only when none is (E-0058).
- The block cache is first in, first out, split by hash into up to 128
  shards of at least 4 MiB, each behind its own mutex (E-0157): 64 for
  the default 256 MiB. A block larger than a shard is not cached.
- A run's block index is searched by 16-byte heads of the blocks' first
  keys after the prefix they all share, kept side by side in memory;
  whole keys are compared only when heads are equal (E-0160). A block,
  once read, is searched the same way, by 4-byte heads of its keys after
  the prefix they share, built when the block is parsed (E-0162).
- Cursors read ahead on a cache miss: one block, then twice as many at
  each further miss, up to 64 blocks (256 KiB) in one read. Merges read
  the same way but leave the block cache alone.
- A run is blocks with a CRC each, then a block index and a bloom filter
  (10 bits per key), which stay in memory, then a footer. A block holds
  at most 4 KiB, unless one entry is larger: an entry that would overflow
  a block starts the next, and one larger than 4 KiB has a block of its
  own. Each block starts on a 4 KiB boundary of its file, zeros filling
  the gap, so reading a block of 4 KiB or less reads one page, not two
  (E-0165). No CRC covers the padding, and no read parses it; it counts
  in a run's size, where output runs are cut. Opening a run accepts gaps
  of 0-4095 bytes, so runs written before E-0165, end to end, stay
  readable.
- Run and blob files are opened with a hint that they are read at random
  (`File::advise_random`, E-0166): on Linux the server's `Vfs` passes
  `POSIX_FADV_RANDOM`, and on macOS turns readahead off with
  `F_RDAHEAD`, so the kernel does not read ahead of a cursor's
  reads of neighbouring blocks, which it takes for sequential. Readers
  read ahead themselves, as far as they need. The Raft log keeps the
  kernel's readahead; the simulator ignores the hint.
- Compaction is leveled, as in RocksDB (E-0057). Level 0 holds flushed
  runs, which overlap; all of them are merged with the level-1 runs they
  overlap once there are at least 4 holding, with the values they point
  to, twice what level 1 holds, or once there are 12 (E-0161). Merging
  level 0 rewrites all of level 1 it overlaps, so small values wait for a
  larger batch, while runs of pointers to large values, small beside
  their data, go at 4. Level 0 is also merged, with 2 runs or more, once
  the scans that opened its runs have paid what the merge costs, at
  4 KiB a run a scan (as LevelDB compacts files that seeks keep reading),
  so small runs left at rest do not slow scans for good (E-0162). Below, each level's runs have disjoint key ranges; level 1
  holds 4 memtables and each further level `size_ratio` times more. A level
  over its target pushes one run, taken in key order round-robin, into the
  runs it overlaps in the next level; a run that overlaps nothing moves
  down without a rewrite. Output is cut into runs of about a memtable.
  Tombstones go when nothing below the output level overlaps the keys.
  A point read checks level 0 and then at most one run per level; a scan
  merges the level-0 runs and one cursor per level.
- Compactions claim their input runs and reserve the key range they write
  in their output level, so several can run at once without sharing a run
  or writing overlapping runs into one level. Write pacing starts at 24
  runs in level 0; at 36, writers stall and compact.
- Writes are paced before they are queued (R-LAT-4, `lsm/pace.rs`): the
  leader asks a `Pacer` how long a write must wait, given the engine's
  debt (frozen memtables, level-0 runs), and waits on the request's own
  task. A write may wait at most half the time left before its deadline;
  otherwise it is answered `Overloaded` at once and reserves nothing.
  Past the soft limit (24 level-0 runs, or the frozen-memtable limit) the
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

This part collects how the replicas of a range are configured, started
and kept in step: Raft settings, cluster start-up and membership, and
commit timestamps.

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
- **Removed nodes (R-REPL-4b, E-0150).** The meta range's system keyspace
  holds a table of nodes (`NODES_INDEX`, `zeta_core::db::nodes`): by
  slot, whether the node was removed and its zone; each `Db` caches it.
  It changes only through a `NodeChange` log command, proposed for a
  client's `nodes` request (remove, admit, evacuate a zone) or a node's
  zone report (`report_zone`, every 10 s until the table has it). A
  member counts as live if its leader heard from it within two election
  timeouts (`heard`, kept per replica thread because raft-rs clears its
  own flag each election timeout); the planner, the hand-off and the
  request check all use this. When the meta range's leader takes a
  removal, it checks it against its voters: the nodes left must hold a
  live majority. It checks against the committed table only, so two
  removals at once can each pass; the planner's own check per voter then
  keeps every range's quorum, and the second removal waits. The planner
  never adds or promotes a removed slot's replica and removes its
  replicas one at a time while a live majority stays; a leader on a
  removed node transfers its leadership first. Only a leader knows which
  members are live, so `nodes` listings, answered at the meta range's
  leader, carry it and others leave it empty. A node that sees itself
  removed writes `REMOVED` into its data directory, fails readiness, and
  refuses to start while the file is there. Every node also probes its
  peers on start and every 10 s (`check_removed`); only the meta range's
  leader sets `removed` in its reply, so a node removed while it was down,
  to which nothing replicates any more, learns it this way.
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

Clients and nodes talk over one framed protocol on one port.

Defined in `crates/zeta-proto/proto/zeta/v1/zeta.proto`. Frames: 16-byte
header (`u32 length · u64 request id · u16 type · u16 flags`) plus one
protobuf message. Requests are multiplexed and may complete out of order.
Bytes fields decode to `bytes::Bytes` (no copy out of the receive buffer); the
conversion into core types currently copies values once. A write or
transaction may carry an `Origin` (R-API-6), which the server passes into
the log entry with the operation. A read may carry a `ReadMode`
(`session` timestamp, `bounded_ms` or `as_of`; none is strong, R-CONS-3),
and every response a timestamp (`Response.ts`, R-CONS-4). A `changes`
request (op 24) reads one page of a change feed: a keyspace, key
bounds, where to start (`beginning`, `now`, a timestamp or a cursor), a
limit of 1 to 1000 entries and an optional round end `upto`; the
response holds the changes, each with its cursor, the watermark if the
round ended, the page's cursor and the replica's resolved timestamp.
Error codes added with them: `SNAPSHOT_EXPIRED` (19), `NOT_RESOLVED`
(20, between nodes only) and `CURSOR_EXPIRED` (21). Between nodes, `MSG_RAFT` and `MSG_PEER`
frames use the same header, its request id naming the range.

## 5. Bounding and overload (R-LAT-2, R-API-3)

Every queue, buffer and batch has an explicit limit, so an overloaded node
refuses or delays work instead of running out of memory. The table lists
each limit and what happens when it is reached.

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
| Change feed pages read at once | 4 per node; a page visits at most 1000 entries (the client asks for 256) | `Overloaded`, retried by the client after 5 ms |
| Delete marker purge | 1024 feed entries visited per range, about once a second | the rest wait for the next second |
| Client feed poll | pause doubling from 5 ms to 200 ms while nothing comes | — |

## 6. Testing architecture

Because the core crates are deterministic, most tests run a whole cluster
in one process, with simulated disks and networks, from a single seed. The
table lists each test and what it proves.

| Test | Where | What it proves |
|---|---|---|
| Encoding properties | `tuple.rs` unit tests | encoding order = structural order; round-trips |
| LSM model | `zeta-core/tests/lsm.rs` | random commits, aborts, freezes, background work, snapshot installs, old read views, I/O failures part way through flushes, merges and installs, and crashes, against a map: after a crash, exactly the state at the durable tag; flipped bits are reported as corruption, never returned as data; real threads never see a torn snapshot |
| Model-based | `zeta-core/tests/model_based.rs` | random op sequences give identical results in the engine and the reference model (`model.rs`), including errors, versions, paging |
| Crash recovery | `zeta-core/tests/crash.rs` | `Db` with every batch at a log index; crashes, also in the middle of flushes and merges: the database comes back at exactly the state of its applied index, and replaying the log from there gives the same results as the first time |
| Log crash safety | `zeta-replica/src/log.rs` tests | after crashes with torn writes and injected I/O failures, the log reopens to exactly its last synced state |
| Range simulation | `zeta-replica/tests/ranges_sim.rs` | 3 nodes, each a `Store` of 3 ranges with the same keyspace name, installed in each range by a hand-made `InstallCatalog` (the ranges are not numbered 0..n, so the directory's placement does not apply), under loss, duplication, delay, partitions and crashes with lost and torn log writes; small logs, so lagging ranges install snapshots of their own span: every key's history linearizable, every range's replicas converge (E-0082); reads from random replicas in every mode (session, bounded, as of): session reads see the client's writes and never go back, and every replica agrees on each snapshot served; a change feed consumer of six keyspaces in three ranges, reading from random replicas and resuming from saved places, matches an as-of read at every common watermark, with the funds of cross-range transfers adding up (R-VER-7, E-0142) |
| Replication simulation | `zeta-replica/tests/sim.rs` | 3 replicas with loss, duplication, delay, partitions, crashes and slow disks (log writes completed at random moments, two thirds of seeds; queued writes lost or half-written in crashes), clients writing, reading and sending transactions, each client in its own session and retrying writes with unknown outcomes (R-API-6): agreement, results equal the model's, durability, no stale reads (each read checked against a window of log indexes), convergence, and linearizability of the clients' own history, checked black-box (below); tiny memtables and cache, so flushes, merges and evictions are constant; plus the isolated-leader lease regression (E-0036) |
| Linearizability checker | `zeta-core/src/linearize.rs` | Wing–Gong search with Lowe's memoization, as in Porcupine, over call and return times and results only: some order respects real time and gives every client its result under the reference model (R-VER-3) |
| Core integration | `zeta-core/tests/{ranges,cross,coord,commit_ts,read_at,snapshot,changes}.rs` | ranges in one engine; cross-range transactions and their coordinator; commit timestamps; reads as of a timestamp; snapshots; change feeds: a randomized consumer exact at every watermark, through cursor restarts, chosen round ends, history expiry and marker purges |
| End-to-end | `zeta-server/tests/e2e.rs` | real sockets: operations, concurrency, deadlines; a 3-node cluster survives a leader crash, a restart and a graceful stop with no acknowledged write lost; reads in every mode across replicas; a subscription over three ranges holds balances that add up at every watermark |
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

How to build Zeta and start a node, a cluster or a Kubernetes deployment.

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
- Storage engine against other engines, in process: `bench/engines`
  (its own crate, outside the workspace; engines `zeta`, `fjall`,
  `rocksdb`, `rocksdb-blob`, `rocksdb-universal`, `bftree`, and
  `hashlog`, a store with every key in memory and values in an
  append-only log, for comparison only).
  `scripts/bench-engines.sh` runs rounds of them, interleaved, and
  `scripts/engines-table.py` makes the medians table. The harness counts
  the bytes the process wrote and read from the device (macOS's
  resource counters, Linux's `/proc/self/io`) and reports device bytes
  per read and per scan, and the process's peak memory. It allocates
  with jemalloc, as the server does (E-0106, E-0165). At each tenth of
  the overwrite it also samples reads while the writes go on
  (`rw-get x4`, `rw-scan100`): reads after the writes see level 0 at one
  point of its cycle of flushes and merges, which differs between
  engines and builds by chance, and the samples cover the cycle (T-083).
  `ENGINE_VALUE`, `ENGINE_MEMTABLE` and `ENGINE_SCANS` set the value
  size, memtable size and scan count; `ENGINE_TRACE` reports slow writes
  (and RocksDB's compaction statistics); `ENGINE_WARM` adds a second pass
  of point reads, once the cache has seen them; `ENGINE_HOT` adds passes
  that send 90% of reads to 10% of the keys; `ENGINE_DIRECT` bypasses
  the page cache (F_NOCACHE for Zeta on macOS, direct I/O for RocksDB).
  A RAM disk answers only CPU questions: decisions about I/O are
  measured on a device. `scripts/bench-engines-linux.sh` builds and runs
  the comparison in a Linux container whose memory limit (1 GiB) also
  caps the page cache, with RocksDB's C++ allocations on jemalloc too.
  `bench/pebble` runs the same workload on Pebble v2 (Go, built by
  `scripts/build-pebble-linux.sh`), with the same keys, seeds, settings
  and output, as the engine `pebble`: name its binary in `ENGINE_BIN`,
  as it is not in the default engine list.
- The Raft log's write path, on its own: `bench/logwrite` (outside the
  workspace), run by `scripts/bench-logwrite.sh`.
- `scripts/bench-stage2.sh` runs prebuilt Linux binaries when
  `ZETA_BIN` names their directory, to compare builds.
  (`scripts/bench-stage1.sh` is the single-node stage 1 baseline);
  results are appended to `bench-results/*.jsonl`.
