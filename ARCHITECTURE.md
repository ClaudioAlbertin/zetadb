# Zeta — Architecture

> How Zeta is built today. [SPEC.md](SPEC.md) says what Zeta must do,
> [EVOLUTION.md](EVOLUTION.md) says why it is the way it is, and
> [ROADMAP.md](ROADMAP.md) says what comes next. Update this file in the
> same change as the code it describes.

**Current state (2026-12-24): stages 3, 4 and 5 in progress.**

- A cluster has one node or several, normally 3 or more, and a fixed number
  of ranges. Each range is its own Raft group, on `--replication-factor`
  nodes (3 by default); all ranges on a node share one log and one engine.
  They move as nodes are added and removed (R-PART-7).
  Range splits do not exist yet (see ROADMAP).
- Transactions work within a range and across ranges. Every commit has
  an HLC timestamp, and the engine keeps versions (MVCC), so data can be
  read as of a timestamp. A range's leader recovers cross-range
  transactions abandoned by their coordinator in the background.
- A node admits at most 16,384 requests at once, and refuses the rest as
  `Overloaded` before running them. Of transactions across ranges it
  coordinates 1024 at once; the others wait their turn.
- Reads come in four modes: strong, session, bounded and as of. Any
  replica that is fresh enough serves the last three, and clients can
  prefer replicas in their own zone. Scans hold their snapshot across
  pages. Bulk reads, writes and range deletes exist (R-API-8).
- Records can be given a time to live, after which no read or write finds
  them, and the range's log deletes them in the background (R-API-9).
  `set_ttl` changes it without the value (R-API-10).
- Keys are up to 1 KiB each, or what `--max-key-size` says, and values up
  to 1 MiB, or what `--max-value-size` says; the sizes of requests and of
  the budgets they share follow from the latter.
- Change feeds can be followed over several keyspaces at once, from any
  replica. Deletions stay in the feed for `--cdc-retention` (a day by
  default), or as many as fit in `--cdc-retention-size`.
- Writes are durable on a majority's disks by default. A node-wide
  `--ack memory` setting acknowledges them from a majority's
  process memory instead (E-0185, E-0189, provisional).
- Range 0 is the meta range: it holds every keyspace's definition, but no
  keyspace, and places a new one in the range with the fewest. A cluster
  has 12 ranges beside it unless told otherwise.
- Applications use it from Rust or Go, through clients that offer the same
  (§2.1).
- The `zeta` command removes nodes for good, admits them again,
  evacuates a zone and changes the replication factor (R-REPL-4b, R-HA-5,
  R-HA-1). Nodes learn their own zone.
- On one node in containers of 2 CPUs, the newest full comparison has
  Zeta ahead of Postgres on six of seven workloads, from 1.35× on the mix
  to 9.2× on placing orders (W8); the index scan trails at 0.75×
  (BENCHMARKS.md).

## Reading guide

| If you want to know | Read |
|---|---|
| what the moving parts are and how a request travels | [§1 Overview](#1-overview) |
| which crate does what, and why they are split that way | [§2 Crates](#2-crates) |
| how keys and records become bytes in the engine, and what a range owns | [§3.1](#31-keys), [§3.2](#32-storage-layout-and-ranges) |
| what happens between a client's write and the disk | [§3.3 Write path](#33-write-path) |
| how reads stay correct without a consensus round | [§3.4 Read path](#34-read-path) |
| how the LSM engine stores, versions and compacts data | [§3.5 Storage engine](#35-storage-engine) |
| how nodes form a cluster, join, leave and agree on time | [§3.6 Replication and membership](#36-replication-and-membership) |
| how a transaction spans several ranges | [§3.7 Transactions](#37-transactions) |
| how a retried write avoids running twice | [§3.8 Sessions](#38-sessions-and-remembered-replies-r-api-6) |
| how change feeds and watermarks work | [§3.10 Change feeds](#310-change-feeds) |
| frame format, request ops, error codes | [§4 Wire protocol](#4-wire-protocol) |
| every queue limit and what happens when it is full | [§5 Bounding and overload](#5-bounding-and-overload-r-lat-2-r-api-3) |
| which test proves what | [§6 Testing](#6-testing-architecture) |
| how to build and run a node or a cluster | [§7 Build and run](#7-build-and-run) |

## Glossary

| Term | Meaning |
|---|---|
| keyspace | A named table of records, each with a primary key and optional index keys. |
| range | A contiguous slice of the keyspace that one Raft group replicates. Today a range holds whole keyspaces. |
| replica | One node's copy of one range. A range has as many as the replication factor says, each on a node of its own; the meta range has one on every node. |
| leader | The replica that Raft elected for a range. It proposes all of the range's writes. |
| lease | A time window in which a leader knows no other replica can be elected, so it can serve strong reads on its own. |
| read gate | A per-range flag the replica thread publishes so a strong read can check the lease without waiting for that thread. |
| read permit | What a strong read waits for when the gate is closed: the replica thread grants it once the read is safe. |
| commit timestamp | The HLC time at which a log entry's writes take effect. A key's timestamps never go down, except when a snapshot replaces what an ordered group's replica ran too early (E-0312). |
| resolved timestamp | The time up to which a range's commits are final: nothing can still commit at or below it. |
| history floor | The oldest timestamp a range can still be read at. |
| intent | A prepared write of a cross-range transaction, locked and not yet visible. |
| origin | The `(session, seq)` pair a write carries, so a retry gets the remembered reply instead of running again. |
| watermark | A timestamp at the end of a change feed round: a consumer that applied every change so far holds the keyspace exactly as it was then. |
| delete marker | A record of a deletion, kept for the change feed until the retention passes. |
| meta range | Range 0. It holds the directory of keyspaces, the table of nodes and the table of placements. |
| slot, incarnation | A node's place in the cluster (1, 2, 3...) and which copy of that place it is. A replica id holds both. |
| run | A sorted, immutable file the LSM engine writes when it flushes or compacts. |
| durable tag | The applied log index that the engine's newest flushed state includes. |

## 1. Overview

### 1.1 A node

Each node runs one process, `zeta-server`. Inside it, async network tasks
talk to clients and peers, and a few plain threads do the work that must
happen in order. The picture shows one node; the others are the same.

```mermaid
flowchart LR
  CL["client<br/>(zeta-client)"]
  PEER["other nodes"]
  subgraph NODE["one node: zeta-server"]
    direction LR
    NET["network tasks<br/>one per connection,<br/>one per request"]
    IQ[["input queue<br/>per replica thread"]]
    RT["replica threads<br/>drive the ranges"]
    LW["log-writer thread<br/>writes and fsyncs"]
    STG["3 storage threads<br/>flush and compact"]
    AW["apply threads<br/>help with large batches<br/>of ordered groups"]
    subgraph SHARED["shared by every range on the node"]
      LOG[("Raft log<br/>LogStore")]
      ENG[("LSM engine<br/>Lsm")]
    end
    PT["peer tasks<br/>one per peer"]
  end
  CL -->|"requests"| NET
  NET -->|"writes, schema changes,<br/>Raft messages"| IQ
  IQ --> RT
  NET -.->|"reads, on a snapshot"| ENG
  RT -->|"log records"| LW
  LW --> LOG
  RT -->|"apply"| ENG
  RT -.->|"pieces of a batch"| AW
  AW --> ENG
  STG --> ENG
  RT -->|"Raft messages"| PT
  PT --> PEER
  PEER -->|"replica frames"| NET
```

Look at the two paths out of the network tasks. Writes go through the
input queue to a replica thread, which orders them through Raft. Reads do
not: they run on their own task against an engine snapshot, once they know
the snapshot is fresh enough (§3.4).

| Part | What it does |
|---|---|
| network tasks | A connection task reads frames and starts a task per request, at most 1024 in flight per connection. Another writes the answers, all that are ready at once. A node serves at most 4096 client connections. Both are settings. |
| input queue | A bounded queue (16384) per replica thread for writes, schema changes and Raft messages from peers. The same number bounds the client requests a node works on at once, on any path (§ limits). |
| replica threads | One per core, and no more than there are ranges. Each batches its ranges' writes into proposals, ticks and steps Raft, applies committed entries, and routes results back to waiting requests (§3.3). The answers of a log entry with more than two are left to one task of the runtime (`answer_all`), as waking a request from outside takes a lock that all network tasks share. |
| log-writer thread | Writes and fsyncs the Raft log off the replica thread, one fsync per batch of queued jobs, then wakes the replica threads that wait for one of them, and thread 0, which maintains the store (`Wakers`, E-0279). With `--ack memory`, jobs count as written once queued. |
| storage threads | Three `zeta-storage` threads flush memtables and compact runs (§3.5). Without work they sleep until a freeze, or another one's work, wakes them, at most 100 ms. |
| apply threads | Half as many `zeta-apply` threads as cores, and none below four cores (`cores.rs`). They help a replica thread with a large batch of an ordered group (§3.5), at most three for one range at a time. The replica thread does itself what none of them has begun, so one that wakes late holds nothing up. Idle without `ZETA_ORDER`. |
| peer tasks | One outgoing connection per peer, with a bounded queue (4096). A full queue drops messages; Raft retransmits, and leaders announce themselves again. |
| `Store` | Holds one `Replica` per range (§3.2). |
| `Replica` | The raft-rs `RawNode` for one range, plus Zeta's read lease, proposal bookkeeping and apply. |
| `RaftLog` | One range's handle on the node's segmented, CRC-checked log (`raft-*.log` on a `Vfs`). The log is the node's only fsynced write-ahead log. |
| `Db` | A range's view of the shared LSM engine. It has no WAL of its own, because the Raft log is one. |

### 1.2 How a request finds its range

A client first needs to know which range a keyspace lives in. It asks any
node with a topology request and caches the answer. Then it picks a node
by the kind of request.

```mermaid
flowchart TD
  REQ["client request"] --> MAP["map the keyspace to its range<br/>(cached, topology request on a miss)"]
  MAP --> KIND{"kind of request?"}
  KIND -->|"write, transaction, strong read,<br/>schema change"| LDR["send to the range's leader<br/>(the client's leader hint)"]
  KIND -->|"session, bounded or as_of read,<br/>change feed page"| ANY["send to the next live node holding<br/>the range, in the client's zone if<br/>one there does"]
  LDR --> SRV{"does this node<br/>lead the range?"}
  SRV -->|"yes"| RUN["serve it"]
  SRV -->|"no, no_forward set"| NL["answer NOT_LEADER<br/>with the leader's address"]
  SRV -->|"no, flag not set"| FWD["forward once to the leader last announced"]
  NL -->|"client retries"| LDR
```

A client (`zeta-client`, or the Go one, §2.1) keeps one multiplexed connection per node,
a leader hint and a session per range, and its session timestamp
(R-CONS-6). It follows `NOT_LEADER` redirects, retries what is safe to
retry, and turns change feed pages into subscriptions (R-CDC-1). Which
nodes hold a range it learns from the topology answer, on connecting and
with its list of live nodes (E-0258). Reads
from the client's zone are E-0155. A scan sent to any node sends all its
pages, the first included, to one node, picked by a hash of the scan
request, because that node holds the scan's snapshot (E-0152).

On the server side, three rules say where a request goes (`leads.rs`,
`find` in `request.rs`, R-WIRE-2, E-0256):

1. The node leading its range runs it.
2. Any other node forwards it, once, to the leader that last announced
   itself.
3. A node that does not know the keyspace first asks the meta range's
   leader where it is, with a topology request.

- Leaders announce themselves: each tells every node which ranges it
  leads, their terms, which nodes hold them (their voters, except one that
  lost its data and is copying it), and which directory version each range
  has installed.
  It does so when it starts to lead a range, when one of them installs
  keyspaces, when a link to a node comes up, and once a second. Of two
  announcements for a range, the one of the later term counts, for 3
  seconds. A node that
  holds a replica does not use what Raft tells it for this, only to know
  whether it leads.
- Requests are forwarded over one multiplexed connection per peer
  (`forward.rs`), keeping their deadline and origin. With no leader known,
  a node answers `NotLeader`.
- A request with `no_forward` set is redirected
  instead. The clients set it because they follow leaders
  themselves. A forwarding node sets it too, so a request is forwarded at
  most once.
- `zeta_proto::request_range` maps each request to its range, for both
  server and client, given a lookup of keyspace ranges. Schema changes
  and unknown keyspaces go to the meta range.
- A topology request returns the range count, the known leaders, which
  nodes hold each range (as its leader announced), which
  ranges the node leads itself, and the largest request it takes. It may
  also name up to 64 keyspaces; the answer gives each one's range as the
  node's directory knows it. The meta range's leader first makes sure
  that its directory has every change committed, so what it does not know
  does not exist.

## 2. Crates

Zeta is a Cargo workspace of seven crates, and the four of raft-rs
(`third_party/`). One rule decides where code
goes: code that must be deterministic stays apart from code that talks to
the network and the disk. The deterministic crates run unchanged inside
the simulator (§6).

What applications import lives in `clients/`, one folder per language:
`zeta-client` is `clients/rust`, and `clients/go` a Go module (§2.1). What runs as a program, and the
libraries behind it, lives in `crates/` (E-0220). `third_party/` holds the source of others that
we build from our own copy: raft-rs, with its tests (E-0289).

```mermaid
flowchart BT
  subgraph DET["deterministic: runs under the simulator"]
    CORE["zeta-core"]
    PROTO["zeta-proto"]
    REPLICA["zeta-replica"]
  end
  subgraph SHELL["shells: tokio, threads, sockets, files"]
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

Arrows point from a crate to what it depends on.

| Crate | Responsibility | Depends on |
|---|---|---|
| `zeta-core` | Tuple encoding, data model, engine (`Db`: applying entries in `db/write.rs`, one operation in `db/ops.rs`, a batch of an ordered group on several cores in `db/batch.rs`, reads in `db/read.rs`, snapshots in `db/snapshot.rs`, change feed entries in `db/changes.rs`, expiry in `db/expiry.rs`, the directory in `db/meta.rs`, the node list in `db/nodes.rs`), the log-structured storage engine (`lsm/`: the engine in `mod.rs`, what readers and writers see in `view.rs`, memtables in `memtable.rs`, runs in `run.rs`, merging in `merge.rs`, `compaction.rs`, `manifest.rs`), reference model, HLC (`hlc.rs`), change feeds and their purge (`feed.rs`), cross-range coordination (`coord.rs`, `cross.rs`), what runs work on several cores (`workers.rs`, a trait: this crate starts no threads), the catalog and client sessions, `Vfs` and simulated disk, CRC32C, deterministic PRNG. No async runtime and no direct I/O except through what is handed to it, so it runs under simulation (R-EXEC-3). | — |
| `zeta-proto` | The `.proto` schemas: the published API (`zeta.v1`) and the internal replication commands and node frames (`zeta.internal.v1`); framing; conversions. | zeta-core, prost, bytes |
| `zeta-replica` | One Raft replica as a deterministic state machine: the durable log (`log.rs`), `Replica` (`replica.rs`), which wraps raft-rs and applies committed commands to a `Db`, the multi-range `Store` (`store.rs`), the membership planner (`membership.rs`) and a write's way to its replica thread and back (`intake.rs`: admission, pacing, the deadline), as futures that need no runtime. `order.rs`, `order/line.rs`, `order/reads.rs` and `order/store.rs` are an order between groups instead of locks (E-0308, E-0309, E-0312). A server uses it only with `ZETA_ORDER`: `1` makes a range an ordered group once a transaction across ranges reaches it, `2` every range from its first write. `Db::begin_order` in zeta-core (`db/order.rs`) serves only it. What a part would write is kept from when it is checked until it is decided (up to 16 MiB in each group, else it is worked out again), and is then stored in one commit with others that are ready. No threads, no clock, no sockets: what needs time is given it. | zeta-core, zeta-proto, raft, prost |
| `zeta-server` | The network shell: client and peer connections on one port, replica threads, the log-writer thread (`logwriter.rs`), storage threads, deadlines, bounded queues, the real-directory `Vfs`. Also the pieces below this table. | zeta-replica, tokio, tikv-jemallocator, tracing, tracing-subscriber, tracing-appender, ureq, serde_json, opentelemetry (with its sdk, otlp and http crates), rustix (Linux: `posix_fadvise`), nix (macOS: `F_RDAHEAD`) |
| `zeta-client` | Rust client, in two layers (E-0231). The API, with calls as builders, and types of its own but for keys and conditions, which are those of `zeta-core`: `lib.rs`, `writes.rs`, `reads.rs`, `batch.rs`, `schema.rs`, `subscribe.rs` (change feeds), `admin.rs`, `types.rs`, `error.rs`. Beneath it `raw`, hidden from the documentation, in the terms of `zeta-core`: the calls in `raw.rs`, connections in `raw/conn.rs`, routing and retries in `raw/route.rs`, sessions in `raw/session.rs`. The server's tests use `raw`. Together: multiplexed requests over one connection per node; redirects and retries (R-API-5); read modes, the session timestamp and, on request, that of each read (R-CONS-3, R-CONS-4, R-CONS-6); change feed subscriptions (R-CDC-1); reads that need not be strong from any live node, or those in the client's zone (E-0155, E-0233); bulk `batch`, `get_many`, `delete_range` (R-API-8). | zeta-core, zeta-proto, prost, bytes, tokio |
| `zeta-cli` | The `zeta` command: list, remove and admit nodes, evacuate a zone, change the replication factor (R-REPL-4b, R-HA-5, R-HA-1), through any node. Shipped in the server image. | zeta-client, tokio |
| `zeta-bench` | Load generator for W1–W8 (and W7z) against Zeta, Postgres, MariaDB (InnoDB), Redis, SQLite, TiKV, FoundationDB and ScyllaDB: one module per database behind a `Target` trait (`src/target/`), offering load as a closed loop, at a fixed rate, or as a search for rated capacity within a p99 target (R-PERF-5, E-0160); `zeta-bench report` turns results into tables. The FoundationDB target is behind the `fdb` feature, because it links `libfdb_c` (`scripts/build-linux.sh` takes it from the server image). | zeta-client, tokio-postgres, mysql_async, redis, rusqlite, tikv-client, scylla, foundationdb (optional), hdrhistogram, serde_json |

Inside `zeta-server`, a request passes through these files in order:

| File | Holds |
|---|---|
| `net.rs` | frames, a connection's task, the links to the other nodes |
| `request.rs` | a client request, from its frame to its response |
| `leads.rs` | which node leads each range, and telling the others |
| `debts.rs` | how far the storage of other nodes is behind, and telling them about this one's |
| `forward.rs` | requests sent on to the range's leader |
| `read.rs` | read modes, and the permission a strong read needs |
| `cross.rs` | transactions across ranges: coordination, lock waits, recovery |
| `lines.rs` | who waits for which lock of a transaction across ranges, and who is next; which reads to call once one is gone |
| `queue.rs` | the replica threads' input queues, and the clock, timers and queue that admission and write pacing (`zeta-replica/src/intake.rs`) run with |
| `driver.rs` | a replica thread: proposing, ticking, routing results, members |
| `logwriter.rs` | the log-writer thread |

And around that path: `lib.rs` starts and stops a node, `config.rs` holds
its settings, `ctx.rs` what its tasks share, `datadir.rs` the checks on its
directories, `join.rs` how it founds or joins a cluster, and `tasks.rs`
its periodic work. The rest:

- **Admin endpoint** (`admin.rs`, R-WIRE-3): health, readiness, Prometheus
  metrics and a status page, on a port of its own.
- **Metrics** (R-OBS-1): `metrics.rs` has what is counted as it happens:
  per-thread shards of atomic request counters, histograms with one set of
  buckets for all, and node-wide counters. `prometheus.rs` collects the page
  from those and from the state it can read when asked, and
  `prometheus-client` writes it out (E-0245). The engine counts
  its own work and never times it, as it has no clock; `vfs.rs` times every
  access to a file, for the data and the log apart; `process.rs` reads what
  the process uses. A test checks each
  metric's name, that its labels are among those allowed, and that
  [docs/cluster.md](docs/cluster.md) mentions it.
- **Request stages** (`trace.rs`, R-OBS-4, R-OBS-5): each request has a
  timeline in a task-local value, to which whatever runs it adds the time
  spent waiting, so that no function passes it on. Parts that run side by side
  have their own, and the request keeps the slowest part's. A replica thread
  answers a write with the times it took it, found it committed and applied
  it. A node that sends a request on puts the trace id in `Request.trace`, and
  gets the other node's stages back in `Response.timing`. A slow request is
  logged from its timeline, at DEBUG.
- **Trace export** (`export.rs`, R-OBS-6): with a collector, a timeline also
  keeps spans, when each stage and part began and ended. The node that forwards
  a request gets the other node's spans back in `Response.timing`. Once a
  client's request has ended, `export.rs` decides whether to export it, and hands
  its spans to OpenTelemetry's batch processor, whose thread sends them.
- **Logs** (R-OBS-2): structured JSON lines on stderr, through `tracing`
  and a lossy background writer. `logs.rs` limits the lines that would
  repeat, and says once when the link to a node goes and comes, with a warning
  if it stays away. `--log-level` sets the level, for Zeta's own lines
  below INFO only.
- **Zone** (`zone.rs`, R-K8S-3): `ZETA_ZONE`, or the zone label of the
  pod's Kubernetes node, read from the API server at startup.
- **Deletions** (E-0228): a task adds up what the change feeds' deletions
  take every 5 s, for their retention by size (§3.10).
- The binary allocates with jemalloc (E-0106).

The async runtime (tokio) and threads live only in the shells
(`zeta-server`, `zeta-client`, `zeta-cli`, `zeta-bench`). Anything that
must be deterministic belongs in `zeta-core` or `zeta-replica` and takes
its I/O, time and randomness as inputs.

### 2.1 The Go client

`clients/go` is the Rust client's counterpart (R-WIRE-6, E-0221) and works
the same way (§1.2). Its only dependency is Go's protobuf library; its
tests also use testify (`require` to stop a test, `assert` to go on).

| File | Holds | In the Rust client |
|---|---|---|
| `client.go`, `reads.go`, `admin.go` | the API's calls | `lib.rs`, `schema.rs`, `reads.rs`, `admin.rs`, `raw.rs` |
| `batch.go` | `Batch`, which groups its reads into requests | `batch.rs` |
| `writes.go` | the writes, their options, and their wire form | `writes.rs`, `zeta-core` |
| `conn.go` | one multiplexed connection | `raw/conn.rs` |
| `route.go` | routing, redirects and retries | `raw/route.rs` |
| `session.go` | sessions and batches of writes | `raw/session.rs`, `raw.rs` |
| `subscribe.go` | change feeds; its cursors are the Rust client's | `subscribe.rs` |
| `keys.go`, `types.go`, `errors.go`, `convert.go` | the API's other types and errors, and their wire forms | `types.rs`, `error.rs`, `zeta-core`, `zeta-proto` |
| `internal/zetapb` | messages generated from `zeta.proto` by `scripts/gen-go-proto.sh`, and checked in, so that users need no `protoc` | |

Calls take functional options (E-0230). An option has an unexported method
for each kind of call that takes it, so the compiler refuses it on the others.

In both clients, a call that its caller ends early (a context that ends, a
future that is dropped) does not count against the connection, unless that
has brought no answer to anything for a second.

What Go makes different inside:

- A call ends with its context or the client's timeout, whichever is first;
  the default timeout is only for contexts without a deadline.
- Rust closes a connection when its last user drops it. Here one that is
  replaced is retired, and closes once nothing is waiting on it.
- Calls that need the same new connection at once share one attempt to
  open it.

## 3. How it works

### 3.1 Keys

A key is a tuple of typed components. Its byte encoding sorts the same way
as the tuple does, so the storage engine only ever compares plain bytes.

The encoding (`tuple.rs`) is self-describing and order-preserving:

- a tag byte per component;
- escaped variable-length bytes and strings;
- fixed-width big-endian numbers, with transforms for sign and floats.

All tags are in `0x05..0xFF`. Bytes below `0x05` are free to act as
separators in the storage layout, and `0xFF` is an upper bound for
"everything that extends this prefix". The structural `Ord` on `Tuple` is
written independently of the encoding, and tests check that the two agree.

### 3.2 Storage layout and ranges

#### Keys in the engine (`layout.rs`)

Everything lives in one ordered byte keyspace (R-PART-1). Records,
indexes and system data are all keys in it. `ks_id` is the keyspace's id;
`sys` is the id of the range's system keyspace (next subsection).

| Entry | Key | Value |
|---|---|---|
| Record | `ks_id(u32) · 0u16 · enc(pk) · 0x02` | `StoredRecord`: format byte (1), version, key set, value. A record that expires has format byte 2 and its expiry after the version |
| Unique index entry | `ks_id · idx_id(u16) · enc(key) · 0x02` | `enc(pk)` |
| Non-unique index entry | `ks_id · idx_id · enc(key) · 0x02 · enc(pk)` | empty |
| Catalog | `sys · 0u16 · name` | `KeyspaceDef`: format byte (2), id, name, indexes, change feed flag (format 1 had none: off). Outside the meta range, written only by `InstallCatalog` |
| Metadata | `sys · 1u16 · name` | e.g. `applied_index`, `last_version`, `session_clock`, `catalog_version`, `catalog_installs`; in the meta range also `directory_version` |
| Session (R-API-6) | `sys · 2u16 · id(u128 BE)` | the session clock at its last use (u64 BE) |
| Remembered reply | `sys · 3u16 · id · slot(u16 BE)` | tuple: sequence number, reply kind, outcome or error |
| Cross-range lock, intent, record, marker (§3.7) | `sys · 4u16 · key`, `sys · {5,6,7}u16 · txn id` | the holder; the prepared part; the coordinator's record; the outcome |
| Change feed entry (R-CDC-1) | `sys · 8u16 · ks(u32) · commit_ts(u64 BE) · enc(pk)` | kind: live (0) or deleted (1) |
| Size of delete markers | `sys · 14u16 · minute(u64)` | bytes (u64 BE) of the markers with commit timestamps in that minute |
| Delete marker | `sys · 9u16 · ks(u32) · enc(pk)` | commit_ts (u64 BE); purged with its feed entry after the retention |
| Marker purge (R-CDC-5) | `sys · 10u16 · ks(u32)` | `E` (u64 BE), then the pk of the last entry visited at `E`, if any |
| Directory (R-PART-6) | `sys0 · 11u16 · name`, range 0 only | `KeyspaceDef`, as in the catalog; its id names the keyspace's range |
| Table of nodes (R-REPL-4b) | `sys0 · 12u16 · slot(u64 BE)`, range 0 only | removed flag (one byte), then the zone it reported (§3.6) |
| Table of placements (R-PART-7) | `sys0 · 15u16 · range(u32 BE)`, range 0 only | the version of the entry, the latest one the range carried out, how many replicas the range is to have, then those and the ones leaving, each with its id and its node's (§3.6). Under range 0: the table's version and the replication factor |
| Ordered group (E-0309, only with `ZETA_ORDER`) | `sys · 16u16 · id(birth u64 BE, nonce u64 BE)` | a transaction that is waiting or remembered (protobuf `OrderRow`); under no id, how far the group has closed and reserved time (`OrderMarks`). The metadata key `ordered` says that the group began to order. What changed last may be only in the replica's memory (§3.2, E-0315) |
| Expiry (R-API-9, §3.11) | `sys · 13u16 · expiry ms(u64 BE) · ks(u32) · enc(pk)` | empty |

Three details make this work:

- The `0x02` after a key means an exact lookup never matches a longer
  key, and a tuple sorts before its extensions. Tuple bounds map to byte
  bounds in `layout::storage_bounds` (prefix semantics, SPEC R-DATA-6).
- Each record stores its own key set. A delete or key-set replacement
  can then remove stale index entries without the client listing them
  (R-DATA-3).
- Change feed entries are a secondary index on commit time (§3.10).

#### Ranges own blocks of keyspace ids

A range owns a block of 65,536 keyspace ids (E-0081). The first id of the
block is the range's system keyspace; its user keyspaces take the ids
after it. So all of a range's keys form one contiguous span
(`layout::range_span`), which a snapshot copies and replaces whole.

```text
keyspace id (u32):   [ range r (16 bits) | keyspace within range (16 bits) ]

range 0   ids 0x0000_0000 .. 0x0000_FFFF   sys = 0         the meta range: no keyspaces
range 1   ids 0x0001_0000 .. 0x0001_FFFF   sys = 1 << 16,  keyspaces after it
range r   ids  r << 16    .. (r+1) << 16   sys = r << 16
```

A `Db` on its own, as the core and single-group tests open it, is range 0
with keyspaces from 1.

A cluster's range count is fixed when it is created (`--ranges`, default
12, kept as `Config::ranges` in the data directory's `RANGES` file. It
leaves out the meta range, which `Config::all_ranges` counts. The file is
next to `NODE` and, with `--ack memory` after a graceful stop, `CLEAN`;
R-PART-5, E-0084). Each range is a `Db` opened with `Db::open_range` on
the shared engine.

#### Ranges on a node: one log, one engine (`store.rs`, E-0082, E-0084)

A `Store` drives one `Replica` per range. All of them write into one
shared engine, each in its own span of keys, and into one shared log,
range `r` being log group `r + 1`.

```mermaid
flowchart TD
  subgraph STORE["Store (one per node)"]
    R0["Replica: range 0"]
    R1["Replica: range 1"]
    RN["Replica: range n"]
  end
  R0 -->|"Db::open_range:<br/>its own key span"| EN[("engine: one Lsm")]
  R1 --> EN
  RN --> EN
  R0 -->|"RaftLog::group(r + 1)"| LG[("log: one LogStore")]
  R1 --> LG
  RN --> LG
```

In a cluster of three nodes, the same ranges appear on every node; in a
larger one, each range is on as many of them as the replication factor says
(3 by default; `membership::founding_members`, E-0259), and a node keeps an empty
replica object, with id 0, for each range it does not hold. A
range's three replicas form one Raft group. Leaders are spread so that
range `r` is founded preferring the node at place `r mod n` of the cluster's `n`
nodes, and later the table of placements says which (§3.6):

```mermaid
flowchart LR
  subgraph N1["node 1"]
    A0["range 0<br/>leader"]
    A1["range 1"]
    A2["range 2"]
  end
  subgraph N2["node 2"]
    B0["range 0"]
    B1["range 1<br/>leader"]
    B2["range 2"]
  end
  subgraph N3["node 3"]
    C0["range 0"]
    C1["range 1"]
    C2["range 2<br/>leader"]
  end
  A0 <-.->|"Raft group 0"| B0
  B0 <-.-> C0
  A1 <-.->|"Raft group 1"| B1
  B1 <-.-> C1
  A2 <-.->|"Raft group 2"| B2
  B2 <-.-> C2
```

A node need not hold a replica of a range (E-0251). Its `Replica` is then an
empty place: it has an id of 0, ignores messages and refuses requests, while
the `Db` and `ReadGate` that other threads keep stay the same.

```mermaid
stateDiagram-v2
  none: no replica
  held: replica id n
  wiping: deleted, records going
  [*] --> none
  [*] --> held: founded or joined
  held --> wiping: retire: the log keeps only "n is gone"
  wiping --> none: 16,384 keys a tick, then an empty state is installed
  none --> held: assign(m), only if m is above every earlier id
```

`Db::set_held` says so to the threads that read: without a replica a `Db`
answers nothing, not even while its records are still going.

The deletions stay in the engine until merges drop them, and so do older
versions of the records. A snapshot of the range must therefore be no older
than what was deleted, or they would hide some of its records (E-0260). The
empty state keeps the index that the range was at (`Db::wiped_at`), and a new
replica asks its leader for a snapshot from there on, by raft-rs's own means
(`pending_request_snapshot`).

Which one a node holds is in the log (`KIND_REPLICA`). Once the log names
one, the arguments the node starts with no longer matter; a place that never
held one takes the id it is next opened with. A node that joins holds only the
meta range at first.

Sharing one engine and one log has consequences the `Store` handles:

- **Freezing the memtable.** The memtable is shared, so the store, not a
  range, decides when to freeze it: when the memtable is full, a range's
  log or applied bytes call for a checkpoint, or a range waits to install
  a snapshot. The freeze records each range's applied index and the last
  log write handed over. Ranges may have applied entries that their own
  log does not hold durably yet, so the flush waits for that log write
  before it installs (the freeze rule, E-0295). Once that freeze is
  flushed, each range may compact its log up to its recorded index. To see
  whether a range needs a freeze, the store looks at each in turn and passes
  over one that is at work, at most 20 times in a row.
- **What an ordered group knows of its transactions** (E-0315, only with
  `ZETA_ORDER`) stays in the replica's memory. Most of them are over before
  it is worth storing, and until the memtable freezes the log could give it
  again anyway. The replica stores it before a freeze, before it pins a
  snapshot for a follower, and before it pauses to receive one. Of more than
  2048 transactions it stores the oldest at once, so that a freeze never has
  many left to store.
- **One flush for every group.** One log flush job covers every group's
  appends.
- **Snapshots.** A range receiving a snapshot stops applying until it is
  installed; the install is refused if the range wrote meanwhile
  (E-0081). Once fetched, the snapshot waits until the store has flushed
  the range's keys, then goes to Raft. Entries committed during the pause
  are applied afterwards from the log, unless the snapshot covers them.

In the server, the replica threads' inputs carry their range. Each range
has its own write batch, leader, read permits and quorum debt (the
storage backlog of the followers its commits wait for, §3.5). All ranges
share one pacer, as they share the engine.

#### The meta range (R-PART-6, E-0144)

Range 0 holds the directory and no keyspaces (E-0250): every keyspace's
definition, whose id names its range, and a version raised by each change (`zeta-core/src/db/meta.rs`).
Other ranges keep a catalog: a copy of the definitions of their own
keyspaces.

```mermaid
sequenceDiagram
  participant C as client
  participant M as meta range (range 0) leader
  participant R as leader of range r
  C->>M: create_keyspace
  Note over M: one log entry: Db::define_keyspace_at<br/>picks the range with the fewest keyspaces<br/>raises the directory version
  Note over R: each pass of its replica thread:<br/>is my catalog behind this node's<br/>replica of the directory?
  R->>R: propose InstallCatalog with what differs
  Note over R: catalog now matches the directory version
  M-->>C: answered once the keyspace's range has installed it,<br/>here or as its leader announced
```

- Creating an index works the same way (`define_index_at`).
- A range leader finds what differs with `Db::catalog_behind` and applies
  it with `install_catalog_at`, one install in flight per range. Every
  range records the directory version its catalog matches and how many
  installs it applied.
- The meta range's own catalog stays empty.
- The server routes by its replica of the directory (`Ctx::locate`). It
  holds a request for a keyspace that is in the directory but not yet in
  its range.
- A client caches each keyspace's range and asks a node with a topology
  request on a miss.

### 3.3 Write path

A write is first agreed on by a majority of a range's replicas through
the Raft log, and only then applied to the engine. This is one write's
life on the leader:

```mermaid
sequenceDiagram
  participant C as client
  participant N as request task
  participant T as replica thread
  participant W as log-writer thread
  participant F as followers
  participant E as engine
  C->>N: put
  Note over N: pace the write (Pacer)<br/>encode the op for the log (Prepared)
  N->>T: input queue
  Note over T: drain the queue, batch the range's writes<br/>into one Command, propose it
  par own disk
    T->>W: append records
    W-->>T: durable, wake the thread
  and followers
    T->>F: append entries
    F-->>T: acknowledge once durable on their disk
  end
  Note over T: durable on a majority: committed
  T->>E: apply into the memtable
  T-->>N: this entry's results
  N-->>C: response
```

The leader's own disk is one vote in that majority, but the leader does
not wait for it if two followers already have the entry. With
`--ack memory` (E-0185, E-0189), "durable" in the diagram means
"handed to the log writer": the write and fsync follow (point 5).
The numbered points below give the details.

1. **Group commit.** Writes and transactions wait in the bounded input
   queue. The replica thread drains all of them and proposes them, in
   arrival order, as one log entry per range (at most 1024 ops or 4 MiB).
   Each succeeds or fails on its own. A transaction is all or nothing,
   undone to a savepoint in the one storage commit that applies the entry
   (E-0092). Expired requests are dropped before proposing (R-API-3).
2. **Encoding off the thread.** Each op is encoded for the log on the
   tokio task that received it (`Prepared`). The replica thread only joins
   encodings into the entry, and the leader applies its own entries from
   the ops it proposed, without decoding them (E-0095).
3. **Logical commands.** A log entry holds the operations, not their
   effects. Every replica applies them deterministically, in log order,
   and computes the same results (versions, condition failures).
4. **Apply.** `Db::apply_batch_from_at(index)` validates each op first,
   then mutates, as in stage 1. Before the ops, it deletes some
   of the records that have expired (§3.11). The applied index is written in the same
   engine commit as the data. Each entry's results go back as soon as that
   entry is applied, not after the whole pass (E-0093).
5. **Asynchronous log writes** (E-0048). The replica thread hands each
   ready's records to a `LogWriter` and moves on; raft-rs's async ready
   API tracks what is durable. Messages that acknowledge a write (a
   follower's append responses, votes) wait until it is (with
   `--ack memory`, until it is queued; a vote always waits for the
   fsync). So does all that a range's only voter sends in a term it has
   just begun (R-REPL-5). Committed
   entries are applied as soon as raft-rs's commit index covers them, even
   before this node's own copy is durable (Raft thesis §10.2.1), so a
   leader with a slow disk still answers. The state machine never becomes
   durable past what this node's log has fsynced, so after a crash it is
   never ahead of the log: the flush of the node's shared memtable waits
   for the log (§3.2, "Freezing the memtable"), and a replica with an
   engine of its own (tests) freezes only up to `Replica::persisted`, the
   smaller of raft-rs's persisted index and its own count.
   - The server's writer is a thread (`zeta-log`) with a bounded queue
     of 1024 jobs, at most 256 per fsync; a full queue blocks the replica
     thread.
   - With `--ack memory` (E-0185, E-0189), the writer reports each job
     as written once it is queued, at most 1024 jobs (plus the batch
     being written and one job waiting to be queued) ahead of the disk (the bytes in them:
     `zeta_log_unsynced_bytes`), and the replica counts it as persisted then, unless it
     changed the term or vote or installed a snapshot. A graceful stop
     waits up to 5 s for the queue to be durable and then leaves a `CLEAN`
     file; past that it leaves none, and the next start is forgetful. The freeze rule still uses the synced log. How Raft copes
     with a node that forgets is in §3.6.
   - Tests use an inline writer. The simulator completes writes at random
     moments and loses queued ones in crashes.
6. **Lost proposals.** A proposal is keyed by (log index, term). If another
   term's entry ends up at that index, the proposal was lost and the
   client gets `NOT_LEADER`, which means "not executed": safe to retry.
   Each tick also fails the proposals of an earlier term whose index the
   log no longer reaches, or holds another term's entry at (`drop_lost`,
   E-0146). Otherwise an idle range would keep them, and a pending
   proposal stops its leader from advancing the commit timestamp (§3.6).

#### Replica threads (R-PERF-4, E-0103)

A replica thread is the loop that drives the ranges assigned to it. A
node runs one per core (`available_parallelism`, which follows a
container's CPU quota), and no more than it has ranges. Range `r` is
driven by thread `r mod n`, with that thread's input queue. For example,
with 2 threads and 4 ranges:

```mermaid
flowchart LR
  subgraph T0["replica thread 0 (also maintains the store)"]
    R0["range 0"]
    R2["range 2"]
  end
  subgraph T1["replica thread 1"]
    R1["range 1"]
    R3["range 3"]
  end
  T0 -->|"build and commit writes,<br/>each range on its own"| EN[("shared engine")]
  T1 --> EN
```

One pass of a thread: drain its inputs, batch each range's writes into one
proposal, tick and step Raft, run `handle_ready` per range, apply the
store's freeze rule, then route the output (messages to peer queues,
results and read permits to waiting requests).

- Each range sits behind a lock in the `Store`. A range's writes are built
  outside the engine's write lock, which is held only to commit them
  (`Lsm::write_disjoint`): ranges own disjoint keys, and each is applied
  by one thread.
- Thread 0 alone maintains the store (freezes and checkpoints), every
  5 ms or when the memtable is full. Whether there is anything to do, and
  what a flush made durable, it handles by locking one range at a time; to
  see whether there is, it passes over ranges at work, 20 times at most.
  Only the freeze itself locks every range: none applies meanwhile, so the
  applied indexes it records are exact. Locking them all takes until each
  has ended its pass, but once they are locked it waits for no disk: the
  flush waits for the log instead (E-0295).
- Each thread publishes the quorum debt of the ranges it leads in its own
  slot; the pacer takes the worst.
- With one thread (one core) this is the single replica
  thread Zeta started with.

#### The Raft log (`log.rs`, E-0034, E-0078)

The Raft log is the only fsynced write-ahead log. It is one store per
node (`LogStore`) shared by all Raft groups:

- Records carry a group id. Each group reads and appends through its own
  `RaftLog` handle, and one flush makes every group's appends durable.
- What a replica asks on every pass its handle reads without the store's
  lock (`Summary`, E-0279, E-0293): its last index and that entry's term, its
  compaction point, its log's size, which replica it is, which change its
  members reflect and whether a swap of two is under way, and whether the log is
  past its limit. A flush with nothing to do takes no lock either.
- A segment is deleted once no group needs an entry in it.
- Which replica of the group the node holds, and whether it was deleted, is
  a record too (`KIND_REPLICA`, E-0251), restated in every segment. One that
  names another replica than before voids all that the group wrote earlier.
- Entries appended together go into records of at most about a segment
  each, or of one entry. No record may exceed 2 GiB: recovery takes one
  for a torn write (E-0219), so writing it is an assertion.
- Writes zero-fill up to 1 MiB ahead of the last record (`RUNWAY`), so a
  synced write rarely grows the file and its fsync need not commit a new
  size (E-0116). Replay stops at an all-zero tail.
- Each group's configuration (its voters) is a record in the log too,
  restated in every segment. It is written when the group is created and
  read back on every start, so a node's arguments never change who votes
  (R-REPL-3, E-0110). It changes through Raft configuration changes, one
  member at a time (`Replica::propose_conf_change`, R-REPL-4, E-0113), each
  recorded with its index once applied and synced at once, and with a
  snapshot, which carries the sender's (E-0252).
- A group founded with voters starts after an empty snapshot at index 1,
  so a replica that joins later catches up from a snapshot.
- Segments live in the data directory, or in `--log-dir` if given: a
  volume of its own, so that flushes and compactions do not slow the
  log's fsyncs (E-0094). The two directories belong together. A node
  refuses to start with log segments left in its data directory, with
  state in one directory and no log in the other, or with two
  directories whose `STORE` files differ (a random id written into both
  when they are created).

#### Checkpoints and log compaction

Every 64 MiB of applied log (or as much as `--write-buffer-size`), a checkpoint makes the state durable, and
the log is compacted up to the newest durable index. On the leader the
log is also kept for what followers still need, unless it exceeds 1 GiB.
A checkpoint only freezes the memtable; a storage thread flushes it
(§3.5), so apply never waits for it. (It used to wait about 190 ms, with
redb: E-0037.)

#### Snapshots (E-0077)

A leader sends a snapshot when a follower needs entries that were
compacted away. The Raft message carries no data; the follower fetches
the range's keys in chunks.

```mermaid
sequenceDiagram
  participant L as leader
  participant F as follower
  Note over L: pin a read view at its applied index
  L->>F: Raft MsgSnapshot (index, term, no data)
  Note over F: held back from Raft
  F->>L: SnapshotFetch (index, after = none)
  L->>F: SnapshotChunk (entries, last key)
  Note over F: check it, write it into new runs
  F->>L: SnapshotFetch (after = last key)
  Note over L,F: one chunk in flight at a time
  L->>F: SnapshotChunk (done)
  Note over F: step MsgSnapshot into Raft,<br/>write its members to the log, durably
  Note over F: install: one manifest commit<br/>swaps the runs in as level 1
  Note over F: reset the log to the snapshot
```

- **Leader side.** The leader pins a read view at its applied index: no
  copy is made, and the runs it reads stay alive until it is released. One
  state is pinned at a time and reused for every follower while it is at
  or past the start of the log; it is released after 100 ticks unused.
  An ordered group first stores what it has only in memory, so it pins
  at its next pass, and Raft asks again.
- **Chunks.** A chunk is the entries after the requested one, about
  1 MiB (`Tuning::snapshot_chunk_bytes`). It may end between two versions of
  a key, as an ordered group can have many that are not settled. It is read from the pinned view on the
  replica thread, at most 8 chunks per tick; requests past that wait for
  the next tick.
- **Flow control.** The follower asks for the next chunk only once the
  last arrived, asks again after 5 ticks without an answer, and gives up
  after 10 tries; the leader then sends the Raft message again. A chunk
  out of order, malformed or answered `gone` ends the fetch.
- **Follower side.** The follower writes each chunk straight into new
  runs (`RunSink`), replacing the applied index and the snapshot marker
  with the snapshot's own as their keys come by. Memory stays bounded,
  and no step costs more than a chunk. Runs of an abandoned fetch are
  removed with it, and after a crash on open, as no manifest names them.
- **Log kept for the follower.** While a follower fetches, the leader
  keeps its log from the pinned index, up to twice `max_log_bytes`, so the
  follower can continue from the log once installed instead of needing
  another snapshot.
- **No fetch needed.** A snapshot Raft would not need (the follower
  already has its entry, or committed past it) goes straight to Raft.
- Peer frames: Raft's message and the fetch and chunks
  (`ipb::PeerMessage`) each travel in a `ReplicaMessage` frame.

#### Recovery

On open, the engine holds exactly the state as of its durable tag, the
applied index it records. The log replays everything after that.

#### Bulk requests (R-API-8, E-0157)

Bulk requests reuse the ordinary paths:

| Request | How it runs |
|---|---|
| `get_many` | Reads its keys from one snapshot, stopping at 4 MiB of records; the client continues at the same timestamp. |
| `batch` | Runs each item as a request of its own, all at once, so the replica batches them. Each item has its own origin and result. |
| `delete_range` | One step, on the leader, scans up to 1000 keys and deletes them as a `batch`. The answer says how many it deleted and where the next step starts. |

### 3.4 Read path

Every read returns data from one consistent snapshot. What differs between
read modes is how the node knows its snapshot is fresh enough.

| Mode | Served by | Reads at |
|---|---|---|
| strong (R-CONS-1) | the leader, under a lease or after a ReadIndex round | the latest state |
| session (R-CONS-3) | any replica whose resolved timestamp is at or after the session's timestamp | the replica's resolved timestamp |
| bounded | any replica whose resolved timestamp is within the staleness bound by the node's clock | the replica's resolved timestamp |
| as of | any replica that has resolved the timestamp and still keeps its history | the given timestamp |

The read runs on the request's own task, concurrently with everything
else. Index scans read the index entries in order, then fetch each
record by primary key from the same snapshot.

#### Strong reads: lease, gate and permit

A strong read must never return stale data (R-CONS-1), so the node must be
sure it is still the leader. It tries three ways, fastest first:

```mermaid
flowchart TD
  R["strong read arrives"] --> G{"read gate open?<br/>lease held and the lease<br/>term's commit index applied"}
  G -->|"yes"| FAST["read on the request's own task"]
  FAST --> CHK{"lease still held<br/>after the read?"}
  CHK -->|"yes"| OK["return the result"]
  CHK -->|"no"| PERMIT
  G -->|"no"| PERMIT["ask the replica thread<br/>for a read permit"]
  PERMIT --> ROLE{"is this replica<br/>the leader?"}
  ROLE -->|"no"| NL["NOT_LEADER with the leader's address,<br/>or forward if the client allows"]
  ROLE -->|"yes, with a lease"| WAIT["permit once applied<br/>up to the commit index<br/>(usually at once)"]
  ROLE -->|"yes, no lease"| RI["permit after a ReadIndex round"]
  WAIT --> SNAP["take a snapshot and read"]
  RI --> SNAP
```

- **The gate** (E-0104, `strong_read` in the server). After each ready
  pass, the replica thread publishes, for a range it leads under a lease
  (R-HA-2a, E-0036): when the lease ends on a real-time clock (one tick
  short), the commit index of the lease's term, and its applied index. A
  read that finds the lease open and that index applied runs at once, and
  keeps its result only if the lease still holds afterwards.
- A read that returns a record past its expiry by the clock has an entry
  committed and runs again (§3.11).
- The replica closes the gate before a leadership transfer sends
  anything, and whenever it stops leading.
- **The permit.** Failing the gate, the read asks the replica thread for a
  permit. With a lease, it is granted as soon as the state machine has
  applied up to the current commit index. Without one, the read waits for
  a ReadIndex round.

#### Reads in other modes (R-CONS-3, E-0139)

A read in session, bounded or as of mode runs on whichever node gets it,
without forwarding first (`fresh` in the server).

```mermaid
flowchart TD
  R["session, bounded or as_of read<br/>arrives at any node"] --> BAD{"session or as_of timestamp<br/>more than 2 x MAX_CLOCK_JUMP_MS<br/>ahead of this node's clock?"}
  BAD -->|"yes"| INV["refused as invalid (E-0145)"]
  BAD -->|"no"| OK{"can this replica serve it?<br/>resolved far enough,<br/>history long enough"}
  OK -->|"yes"| READ["read at the mode's timestamp"]
  OK -->|"no"| LDR["redirect or forward to the leader"]
  LDR --> L1["session, bounded:<br/>served as a strong read"]
  LDR --> L2["as_of: waits until resolved"]
```

- A follower never waits, and never starts the recovery of a cross-range
  transaction whose lock it meets.
- The request's `read` field carries the mode. Every response carries the
  timestamp it was served at (`ts`): a strong read's is its snapshot's
  commit timestamp, a write's the range's commit timestamp after it
  applied, a cross-range transaction's its commit timestamp.
- The client keeps the highest timestamp it has seen, over all ranges, as
  its session timestamp. It sends non-strong reads to the nodes holding
  the range in turn
  and follows redirects as for any request.
- `MAX_CLOCK_JUMP_MS` is 500 (`hlc.rs`).

#### Reading at a timestamp (R-CONS-3, E-0127)

`Db::at(ts)` gives the range as of `ts`, with `get`, `get_by` and `scan`,
which never meet locks. It takes one view and checks `ts` against two
bounds read in it:

```text
      SnapshotExpired          readable at any ts               NotResolved
  <--------------------|=================================|-------------------->
                 history floor                    resolved timestamp      time
```

- **Resolved timestamp**: the range's last commit timestamp, or just below
  the lowest prepare timestamp among the range's stored intents. Above it
  the read fails with `NotResolved`, an error that stays between nodes;
  the server pauses and retries within the deadline.
- **History floor**: the engine's history horizon (§3.5), or the range's
  last commit timestamp if earlier (the engine's horizon follows its
  busiest range), and never below the commit timestamp of the last
  installed snapshot (meta key `history_floor`, written by the install).
  Below it the read fails with `SnapshotExpired`.
- A read stopped by an unresolved part below the last commit fails with
  `Locked` instead, naming a key it has locked and
  the part's transaction. The server waits for
  it as for any lock and recovers it if it stays.
- Every commit stores its commit timestamp, with or without a log index.

#### Paged scans (R-CONS-2, E-0128, E-0152)

A scan cursor holds the commit timestamp of the first page's state, then
the last storage key visited. The first page reads the latest state,
checking locks. Each later page reads at the cursor's timestamp, so writes
between pages never show. The engine holds the scan's snapshot while its
pages keep coming (`Lsm::pin`: 60 s past each page, an hour at most, both settings, at
most 4096 per node). A client that spreads reads over nodes sends all
of a scan's pages to one node (§1.2). An old cursor fails with
`SnapshotExpired`.

### 3.5 Storage engine

The storage engine is Zeta's own log-structured merge tree (LSM) (`lsm/`,
E-0042, decided in E-0046). Writes go to an in-memory table, which is
flushed to sorted files called runs, and runs are merged in the
background. It has no write-ahead log; the Raft log plays that role.

`Db` sits directly on it: snapshot reads with `get` and ordered scans,
atomic write batches, `replace_all` for snapshot installs, and freezes at
checkpoints. redb, the stage 1–2 engine, was removed because it could not
become durable without blocking apply (E-0037).

This is where data goes after apply. Solid arrows are writes; dotted
arrows are what the manifest records.

```mermaid
flowchart TD
  AP["apply"] --> AM["active memtable<br/>B-tree, versions tagged<br/>with a commit sequence number"]
  AM -->|"freeze: memtable full or checkpoint"| FM["frozen memtables<br/>at most max_frozen"]
  FM -->|"flush: keys, small values,<br/>pointers to big values"| L0["level 0<br/>runs overlap, newest first"]
  FM -->|"flush: values of 512 B or more"| BLOB[("blob file<br/>one per flush")]
  L0 -->|"at 4-12 runs: merge all of them<br/>with the level-1 runs they overlap"| L1["level 1<br/>disjoint runs, 4 memtables in size"]
  L1 -->|"over target: push one run down"| L2["level 2<br/>size_ratio times larger"]
  L2 --> LN["... level n"]
  MAN["MANIFEST-n<br/>live runs and levels, blob files,<br/>durable tag, history horizon"]
  L0 -.-> MAN
  L1 -.-> MAN
  L2 -.-> MAN
  BLOB -.-> MAN
```

#### Memtable

- A commit tags its writes with a sequence number. A reader takes the
  current version (memtables and runs, behind an `Arc`) and the sequence
  number, and sees exactly the commits up to it.
- Each range has its own part of the memtable, so ranges commit at once. A
  part is four B-trees, each with its own lock, and a hash of the key says
  in which one it is, so several cores can write one large commit (below).
  A scan merges the four. A key starts with its range's number, so the
  parts in order hold all keys in order, and the memtable freezes and is
  flushed as one. A commit takes its sequence number while it holds its
  part's locks, once the filter has its keys, so a reader that sees the
  number finds all of the commit (E-0311). A batch of an ordered group is
  different (below). Freezing the memtable, and
  installing a range's snapshot until its manifest is on disk, keep every
  range from committing meanwhile.
- A B-tree holds each key's first 16 bytes inline, as a
  big-endian integer, beside the key: most comparisons end there without
  reading the key's bytes (E-0100).
- A writer copies keys and values into 1 MiB chunks held under the write
  lock, and the memtable keeps them as slices of those chunks (`Bytes`),
  with one version inline per key; a value of 128 KiB or more gets its
  own allocation. A write allocates nothing per key or value, and freeing
  a flushed memtable (done by background work, below) frees a few chunks
  (E-0065).
- The memtable's size counts everything copied, including copies a
  commit replaced or an aborted commit left, since a live slice keeps its
  whole chunk (E-0066).
- Each memtable keeps a small filter of its keys' hashes (two bits in one
  word per key, a bit per 16 bytes of memtable), so a point read of a key
  it lacks skips its lock and tree (E-0169).
- Beyond `max_frozen` frozen memtables, the writer flushes before its
  next commit (see background work below).

#### A batch of an ordered group (E-0314, only with `ZETA_ORDER`)

An ordered group takes everything that can run now: its own transactions,
its parts of transactions across groups that have to be checked, and those
that are decided. `Db::run_batch` runs them all and stores them in one
commit, each at its own timestamp.

```mermaid
flowchart LR
  Q["what can run now<br/>at most 1024"] --> D["divide: those with a key<br/>in common stay together,<br/>in their order"]
  D --> L1["core 1<br/>runs its share"]
  D --> L2["core 2<br/>runs its share"]
  L1 --> S["sort all writes<br/>by B-tree"]
  L2 --> S
  S --> T1["core 1<br/>fills its trees"]
  S --> T2["core 2<br/>fills its trees"]
  T1 --> C["answers go out,<br/>what waited for them<br/>is the next batch"]
  T2 --> C
```

- **The result does not depend on how a batch is divided,** nor on what is
  in it: replicas have different batches and may have different numbers of
  cores. Transactions that touch the same record, unique key or session
  slot run one after another on one core.
- **Which unique keys a transaction replaces is known only once its records
  are read.** If one of those is touched by something already in the batch,
  it waits for the next one.
- **A key can get several versions in one commit,** one for each
  transaction that writes it. The trees are filled one by one, without a
  lock on all of them. That is safe because nobody reads at these timestamps
  before all is there: the group has not published them.
- **Expired records are the exception.** One that expired before a
  transaction that depends on it is deleted as of the moment it expired,
  and somebody may be reading there. These deletions therefore go in first,
  in a commit that readers see all of or nothing.
- The sizes of change-feed markers, which several cores may add to, are
  added up and stored in a small commit after the batch.
- **Answers** (E-0315). Groups tell each other only whether their part
  succeeded and at which place. Each sends its full results to the node the
  client asked, where they are gathered (`zeta-server/src/order.rs`), and the
  request wakes once all are there. One task wakes requests that have to ask
  again or whose deadline has passed, and all of them when a range gets another
  leader, so none needs a timer of its own.
- A batch takes no more transactions once their values come to 4 MiB, and a
  core keeps at most 4 MiB of what undecided ones would write; the rest is
  worked out again. Operations that rewrite a record without carrying its
  value, such as adding an index key, are not counted.
- Fewer than 32 transactions run on the replica thread alone.

#### Versions and the history horizon (MVCC, R-STOR-4, E-0124)

- A commit carries its commit timestamp (`Db` passes its range's,
  R-TXN-10), stored with each version in the memtable and in the run
  entry's `ts` field. A key's timestamps never go down, except where a
  snapshot replaces what an ordered group's replica ran ahead of its sender
  (E-0312).
- Runs order entries by key, then newest first, and a level's runs are
  cut only between keys, so a key's versions stay in one run (they may
  span blocks).
- `read_at(ts)` sees each key's newest version at or below `ts`. A key's
  versions are newer in each source than in the next (memtable, frozen,
  level 0 newest first, then levels), so a point read stops at the first
  source that has one, and a merge takes the first source on equal keys. A
  merge that keeps old versions drops those of a source that are not older
  than what a newer source has: that one replaced them.
- The **history horizon** is the oldest timestamp that can still be read.
  Compactions and flushes keep, of each key, the versions newer than the
  horizon and the newest one at or below it (a tombstone there goes at
  the bottom level). Reads are exact at any timestamp from the horizon on,
  and `read_at` refuses older ones.
- `Db` raises the horizon to 30 s (`--history`) behind each commit it applies, but never
  past a snapshot a scan holds (`Lsm::pin`, E-0152). The horizon only
  grows, and the manifest (format 4) records it.
- Range snapshots (format 3) carry each key's commit timestamp, and an
  install writes keys at them; a key it deletes takes the timestamp of the
  version it hides (E-0125), or the snapshot's if that is lower: a replica of
  an ordered group may have run transactions that the snapshot does not have,
  and runs them again. In ordered groups they carry every version above
  the range's own timestamp too (E-0309), and a deletion at that one if the key
  had none by then.
- A batch with no operations, which only records a new leader's empty
  entries as applied, keeps the commit timestamp.

#### Runs and blob files

- A run is blocks with a CRC each, then a block index and a bloom filter
  (10 bits per key), which stay in memory, then a footer. A block holds
  at most 4 KiB, unless one entry is larger: an entry that would overflow
  a block starts the next, and one larger than 4 KiB has a block of its
  own. Each block starts on a 4 KiB boundary of its file, zeros filling
  the gap, so reading a block of 4 KiB or less reads one page, not two
  (E-0176). No CRC covers the padding, and no read parses it; it counts
  in a run's size, where output runs are cut. Opening a run accepts gaps
  of 0-4095 bytes, so runs written before E-0176, end to end, stay
  readable.
- Run and blob files are opened with a hint that they are read at random
  (`File::advise_random`, E-0177): on Linux the server's `Vfs` passes
  `POSIX_FADV_RANDOM`, and on macOS turns readahead off with
  `F_RDAHEAD`, so the kernel does not read ahead of a cursor's reads of
  neighbouring blocks, which it takes for sequential. Readers read ahead
  themselves, as far as they need. The Raft log keeps the kernel's
  readahead; the simulator ignores the hint.
- A run's block index is searched by 16-byte heads of the blocks' first
  keys after the prefix they all share, kept side by side in memory;
  whole keys are compared only when heads are equal (E-0171). A block,
  once read, is searched the same way, by 4-byte heads of its keys after
  the prefix they share, built when the block is parsed (E-0173).
- The block cache is first in, first out, split by hash into up to 128
  shards of at least 4 MiB, each behind its own mutex (E-0168): 64 for
  the default 256 MiB. A block larger than a shard is not cached.
- Runs are written in 1 MiB chunks and synced every 8 MiB, so a flush or
  merge never leaves a burst of dirty pages for the Raft log's fsyncs to
  wait behind (E-0049).
- Values of 512 bytes or more go to a blob file at flush, one per flush,
  written in key order and synced like runs, before the runs that point to
  them (E-0102). A run entry of kind 3 holds a 24-byte pointer: blob file
  number, offset, length, CRC32C of the value.
- Compaction copies pointers only, so after random writes neighbouring
  keys' values lie in about one file per flush.
- Readers resolve pointers in one way, whatever the cache holds (E-0175).
  A value the block cache holds, keyed by its blob file and offset, is
  served from it. Otherwise a point read reads the value alone, and a
  scan reads an 8 KiB span from the value on, in its direction, uncached;
  near the end of the file the span stops there.
- Values that point reads miss fill the room that run blocks leave free in
  a cache shard. Once it is full, a value is cached only on its second miss
  (a doorkeeper of recent misses, as in TinyLFU), and the values beyond an
  eighth of the shard are evicted before any block, so values never keep out
  the run blocks every read needs (E-0164, E-0172, E-0297). A value
  larger than that eighth is never cached.
- A scanning cursor keeps the last span it read from each of up to 32
  files and serves the next values from them without a lookup, so a
  short scan reads each file about once. A value is checked against its
  pointer's checksum when it is read from its file, and each time a span
  serves it; one from the cache was checked before it got there. A scan
  reads a value only for the entry the merge returns, never for shadowed
  versions.
- Each run records the blob files it points into and how many bytes of
  each; the manifest (format 3 on) lists those references and every live
  blob file with its size.
- **Blob garbage.** A compaction whose inputs point into a file at least
  half garbage copies those values into its own blob file, up to one
  output file's worth per compaction. When nothing else is due, a run
  pointing into such a file is rewritten in its own level, which collects
  garbage behind runs that only ever move down. A blob file no run points
  to is removed after the manifest that drops it is durable. Runs hold
  their blob files open, so readers of older versions can still read them.
- Cursors read ahead on a cache miss: one block, then twice as many at
  each further miss, up to 64 blocks (256 KiB) in one read. Merges read
  the same way but leave the block cache alone.

#### Compaction (E-0057)

Compaction is leveled, as in RocksDB.

- Level 0 holds flushed runs, which overlap. All of them are merged with
  the level-1 runs they overlap once there are at least 4 holding, with
  the values they point to, twice what level 1 holds, or once there are
  12 (E-0172). Merging level 0 rewrites all of level 1 it overlaps, so
  small values wait for a larger batch, while runs of pointers to large
  values, small beside their data, go at 4.
- Only writes trigger compaction: reads never do (E-0179).
- Below level 0, each level's runs have disjoint key ranges. Level 1 holds
  4 memtables' worth and each further level `size_ratio` times more.
- A level over its target pushes one run, taken in key order round-robin,
  into the runs it overlaps in the next level. A run that overlaps nothing
  moves down without a rewrite. Output is cut into runs of about a
  memtable.
- Tombstones go when nothing below the output level overlaps their keys.
- A point read checks level 0 and then at most one run per level; a scan
  merges the level-0 runs and one cursor per level.
- Compactions claim their input runs and reserve the key range they write
  in their output level, so several can run at once without sharing a run
  or writing overlapping runs into one level.
- Write pacing starts at 24 runs in level 0; at 36, writers stall and
  compact.

#### Background work

- Flushes and compactions run on the server's three `zeta-storage`
  threads, or in the simulator at random moments. A replica thread does
  them only when it has to make room (below).
- They stop when the last replica thread has ended, so they still work
  while any thread hands its ranges off.
- Each worker flushes first. Background work runs one compaction at a
  time, so a worker is always free to flush (E-0057).
- Two flushes may run at once, since half of a flush is waiting for the
  disk; they install in the order their memtables were frozen (E-0059).
- A flush installs only once the log writes handed over before the freeze
  are durable (E-0295). It waits holding its place among the two, so a
  writer that makes room, or a snapshot install, which waits for flushes
  in progress, can wait for the log too.
- A replaced version is freed by background work once no reader holds it
  (at most 64 wait), never by the reader or writer that drops the last
  reference, so none of them pays for freeing a flushed memtable or
  closing removed files (E-0166).
- A writer over the frozen-memtable limit waits for the oldest flush in
  progress, and flushes itself only when none is (E-0058).
- A checkpoint does not freeze again while an earlier frozen memtable
  still waits for its flush.

#### Write pacing and backpressure (R-LAT-4, `lsm/pace.rs`, `intake.rs`)

Writes are slowed before they are queued, so storage's backlog (the
engine's, and with `--ack memory` the log's fsyncs) cannot grow without
limit.

- The leader asks a `Pacer` how long a write must wait, given the node's
  storage debt (frozen memtables, level-0 runs and, with `--ack memory`,
  the log's lag behind its fsyncs), and the write waits on its own
  request task. It may wait at most half the time left before its
  deadline; otherwise it is answered `Overloaded` at once and reserves
  nothing. Of a cross-range transaction only the prepares are paced, and
  its coordinator tries one refused this way again until the deadline.
- Past the soft limit (24 level-0 runs, the frozen-memtable limit, or a
  log 512 batches ahead of its fsyncs, half the writer's queue,
  E-0188; the highest lag over the last 100-200 ms, so
  that each fsync's sawtooth does not stop and restart pacing) the
  admitted rate starts at 80% of the arriving rate. Every 100 ms it then
  falls by 20% while debt grows and rises by 25% while it shrinks, never
  below 1 MiB/s.
- The pacer takes the time as an argument, so it is deterministic
  (E-0071). The code around it, from admission to the answer or the
  deadline, asks a `Shell` for the time, the timers and the queue: the
  server's is its `Ctx`, and the simulator has its own (E-0304).
- Every connection shares the pacer, but no write waits for another in it
  (E-0292): a write reads the rate and takes its turn with atomic
  operations. A lock guards only what changes the rate, about once in
  100 ms, and a write that finds it taken goes by the rate as it is.
- Pacing does not hold the debt below the hard limits under every load: in
  the simulation it does with 240 MB/s of writes on a disk of 1 GB/s, but
  not with twice as many (issue #150).
- A write waiting in the pacer holds its bytes of the node's queued-bytes
  budget (section 5) but no place in the input queue, so its body counts
  against memory while reads still get in.
- **Quorum debt** (`debts.rs`). A node's ranges share its storage, so each
  node reports its debt once for all of them, every heartbeat interval (200 ms),
  to the nodes that lead a range it holds (`NodeDebt`, E-0294). A commit
  waits for a quorum, so the leader paces by the worst debt among the healthiest
  followers that make one with it, when that presses harder than its own. The
  replica threads work it out on every tick. Reports older than an election
  timeout are ignored (E-0079), and so is a follower that has not answered the
  leader for as long: a node that lost its data reports for its new replica
  while the old one is still a voter. With `--ack memory` a commit does
  not wait for a follower's fsync, but a follower's log lag still counts:
  a log writer at its bound blocks that follower's replica thread.
- Backpressure runs before a commit (`make_room`), never after, so a write
  that returns an error was not applied.

#### Manifest and crash safety

- The manifest lists the live runs with their levels, the blob files, the
  durable tag (the applied index of the newest flushed memtable) and the
  history horizon. It is written and fsynced before it is installed.
- A commit syncs the directory (new runs), writes and syncs the manifest,
  syncs the directory, removes the old manifest and syncs again. So only a
  crash inside a commit leaves two manifests. A bad checksum on the
  newest is a torn write only then, and corruption otherwise.
- If a commit fails part way, the engine makes nothing more durable until
  it is reopened.
- After a crash the engine comes back at exactly its durable tag
  (anything the live manifest does not name is deleted), and Raft replays
  the rest.
- A new engine writes an empty manifest at once. A node refuses to start
  with the other engine's files in its directory.

### 3.6 Replication and membership

#### Raft settings

- raft-rs, from our copy of its master branch in `third_party/raft-rs`
  (E-0289; `third_party/README.md` lists what we changed), with check-quorum and pre-vote on and `Safe` read-only
  mode.
- A leader's messages leave before its log write, except while its own term
  and vote are not durable: then they wait for it. Only a range's sole voter
  is ever in that state (R-REPL-5, E-0290).
- Elections take 10–20 ticks. The server ticks every 100 ms; the tests
  use 10 ms.
- Election timeouts are drawn from Zeta's seeded generator, not raft-rs's
  thread-local one.
- A leader that applies its own removal steps down (E-0186): it can be
  elected with the removal in its log before it learns it committed, and
  raft-rs would keep it leader.

#### Forgetful nodes (`--ack memory`, E-0185, E-0189)

A node acknowledges entries still only in its process's memory, so a
node that stops uncleanly forgets some. Raft assumes it never does, so
`Replica::screen_forgetful` screens messages:
- A leader that gets a rejection below what it thought a follower held
  probes that follower again from the rejection's hint.
- A follower takes a heartbeat's commit index only as far as an append
  of this term made its log match the leader's (`confirmed`): past that,
  its log may end early or hold another term's entries that forgetting
  uncovered. It answers with a rejection naming that index, so a leader
  with nothing new to send still resends.
- A node that starts without a `CLEAN` file in its data directory
  (`forgetful`) neither votes nor campaigns until it has caught up, it is
  elected alone, or no leader was heard from for ten election timeouts.
  To catch up it asks its leader how far the group has committed, with a
  ReadIndex round (`MsgReadIndex`), again every 2 ticks until answered. The
  question names the index the node's log is committed to, and the leader
  takes back its count of what the node holds to there: an entry the node
  acknowledged and forgot could otherwise be committed later on its word. It
  has caught up once its own commit index reaches the answer
  (`Replica::check_recovered`, E-0257). The start removes `CLEAN`,
  durably, before acknowledging anything; a graceful stop writes it
  again once the log is durable, if every range has recovered. Until
  then `/readyz` reports the node not ready, so a rolling restart waits.
- The ten-timeout fallback lets a group most of whose nodes stopped
  uncleanly elect a leader. It cannot tell such a group from one whose
  node holding the forgotten entries is merely down, so a forgetful node
  plus a node down, stalled or cut off at once (a majority of three) can
  lose writes. A
  safe wait instead could stall a range for good, when that node never
  returns or the forgotten entries changed the members (E-0189).

#### Node identity

Peers are configured by slot (`--id`, `--peers`, or derived from the
StatefulSet). A replica id is the slot in its low 16 bits plus an
incarnation above them, recorded in the data directory's `NODE` file
(R-REPL-4a), with what a founder founded the cluster with: its slots and
the replication factor. It is the first id of the node's replicas; from then on each
range's log says which one it holds (E-0251). Connections, addresses and leader hints are keyed by slot,
so every replica of a slot is reached at its address. Raft messages for
another replica of this node's own slot are dropped.

Each peer connection opens with a hello frame carrying the
sender's range count, and a node refuses a peer whose count differs.

#### Starting with empty data

A node with no data must decide whether to found a cluster or join one.
It binds its listener first, then asks every peer.

```mermaid
flowchart TD
  S["node starts with empty data"] --> B["bind the listener"]
  B --> P["probe every peer<br/>(a probe, one exchange<br/>on a connection of its own)"]
  P --> Q{"answers?"}
  Q -->|"all answer empty or founding, with<br/>the same slots, factor and ranges"| F["record that it is a founder, and of what"]
  F --> E["wait until every founder has recorded it"]
  E --> C["create its ranges, each with its first<br/>members, of incarnation 0"]
  Q -->|"one answers formed"| J["join: random incarnation, no voters"]
  Q -->|"not yet"| P
  J --> A["probe its peers once a second with its id and address,<br/>until it is its slot's only member<br/>in the meta range, and no range counts<br/>on a replica it lost"]
```

While deciding, a node answers probes itself, so nodes starting together
decide together.

#### Joining (R-REPL-4)

- A joining node's probes carry its id and address (`announce` in the
  server). Each receiver records the slot's newest id, and connects to an
  address it did not start with (a grown cluster).
- Once a tick, each replica thread runs
  `zeta_replica::membership::plan_member_change` (shared with the
  simulator) for the meta range, if it leads that, and proposes at most one
  change. The other ranges follow the table of placements instead:
  1. add an announced replica (an announcement counts for 5 s) as a learner;
  2. once a learner holds some of the log and is within 64 entries of the
     leader's last index, swap it for the voter of its slot that the leader no
     longer hears from, or promote it if too few nodes vote: up to five do;
  3. remove a voter the leader no longer hears from, if another voter of
     its slot is active.
- On opening its log, a replica takes each membership change that another one
  follows as committed (`RaftLog::followed_conf_change`): the commit index that
  said so is written after the entries, and a power loss may have torn it off
  (E-0269). While a replica that is paused has yet to apply a committed change
  (`Replica::members_outdated`), it does not campaign or change members, but votes.
- The status page lists each range's voters and learners.

#### The table of placements (R-PART-7, E-0262)

The meta range holds which replicas each other range is to have
(`zeta_core::db::placement`, `Db::placement`). It changes only through a
`PlacementChange` log command, which its leader proposes
(`Replica::propose_placement`) and which does nothing if the table changed since
it was planned. Its log index is the table's new version, and part of the ids it
gives new replicas: `slot | index << 16`.

Each change of a range's members carries the version of the placement it follows
(`propose_conf_change`), in the context of the Raft entry. (The meta range's
follow none.) A swap enters a joint configuration, which the leader leaves on its
next tick (`Replica::end_swap`, E-0267); no other change starts meanwhile. The log keeps it with
the configuration, and snapshots carry it (`Replica::conf_placed`). A leader
refuses to change the members by an older one. `Replica::conf_settled` says
whether the last change can still be undone.

#### Moving replicas (R-PART-7, E-0263)

Three pure functions in `zeta_replica::placement` decide what happens next, each
from the state alone. No plan spans several steps, so a new leader has nothing
to take over.

```mermaid
flowchart LR
  T["table of placements<br/>(meta range)"]
  L["range's leader<br/>plan_move"]
  N["each node<br/>plan_replica"]
  M["meta range's leader<br/>plan_placement"]
  T -->|"replicas to have"| L
  T -->|"replicas named"| N
  L -->|"the version carried out"| M
  M -->|"PlacementChange"| T
```

- **A node** takes up the replica that the table gives it, empty, and deletes the
  one it has once the table no longer names it.
- **A range's leader** adds the replicas its members lack, one at a time, as
  learners, passing over nodes that are down. Once one is caught up, it swaps it
  for a voter that is to go (`MemberChange::Swap`), or promotes it if none is; once
  all wanted ones vote, it removes the others. If it is itself to go, it hands over
  first. Then it records the
  version, if no change did, and reports the version as carried out
  (`carried`) when that cannot be undone any more.
- **The meta range's leader** proposes at most one change of the table at a time:
  the first that applies of the rules in `plan_placement`. It records that a range
  carried out its entry, which drops the replicas that were leaving; replaces those
  whose node was removed or lost its data, and new ones whose node was lost, within
  a move by one that was leaving if possible (E-0265); brings ranges to the replication factor, and
  then evens out zones, replicas per node, and preferred leaders.

`follow` runs the first two, one step per range and tick. When a replica of range
`r` moves from node 1 to node 4:

```mermaid
sequenceDiagram
  participant M as meta range's leader
  participant L as r's leader (node 2)
  participant D as node 4
  participant A as node 1
  M->>M: table: r on 2, 3, 4, leaving 1
  D->>D: take up the new replica
  L->>D: add as a learner, send a snapshot
  L->>L: swap it for node 1's replica
  L->>M: carried out
  M->>M: table: r on 2, 3, 4
  A->>A: delete its replica
```

In the server, each replica thread does this once a tick (`reconcile`). The
version carried out travels with the leaders' announcements (`Led.placed`). The
meta range's leader waits for two election timeouts after its election, so that
it has heard from every node that is up. It founds the table with what the
founders created (`first_placement`) before it lets any other node join. The replication factor is in the table
too: a `nodes` request with `REPLICATE` changes it, and the planner does the rest. A node
counts as lost, so that a replica only just placed there goes elsewhere, after
60 s without a sign of it (`LOST_AFTER`).

#### Leader placement and hand-off (R-PART-3, R-HA-4)

- Leaders spread over nodes by a fixed preference (`Store::balance`,
  called on every pass of a replica thread): range `r` prefers the
  node at place `r mod n` by slot, or the next with a voter
  (`membership::preferred_leader`). With an entry in the table of placements,
  it is the first replica there that votes instead. Its leader hands over once it has led for three
  election timeouts and the preferred node is active and caught up.
- A node that is stopping hands off instead (`hand_off`), retrying until
  it leads nothing. A stopped node closes incoming peer connections, so
  peers reconnect to whatever replaces it.

#### Removing and admitting nodes (R-REPL-4b, E-0150)

The meta range holds a table of nodes (`NODES_INDEX`,
`zeta_core::db::nodes`): by slot, whether the node was removed and its
zone. Each `Db` caches it. It changes only through a `NodeChange` log
command, proposed for a client's `nodes` request or for a node's zone
report (`report_zone`, every 10 s until the table has it).

This is a slot's life in that table:

```mermaid
stateDiagram-v2
  direction LR
  [*] --> Member: founded or joined
  Member --> Leaving: zeta nodes remove, or zeta zone evacuate
  Leaving --> Member: zeta nodes admit
  Leaving --> Out: no range has a replica on it, the meta range included
  Out --> Member: zeta nodes admit, then rejoins with empty data
  note right of Leaving
    Its replicas move to other nodes.
    It serves as before.
  end note
```

And this is what the removed node itself does:

```mermaid
stateDiagram-v2
  direction LR
  [*] --> Serving
  Serving --> Silent: told that it is out
  Silent --> Marked: then marks its data
  Marked --> [*]: stopped
  note right of Silent
    says nothing to the other nodes any more,
    and fails readiness
  end note
  note right of Marked
    writes REMOVED into its data directory,
    and refuses to start while the file is there
  end note
```

- **Live.** A member counts as live if its leader heard from it within two
  election timeouts (`heard`, kept per replica thread because raft-rs
  clears its own flag each election timeout). The planner, the hand-off
  and the removal check all use this.
- **Checking a removal.** When the meta range's leader takes a removal, it
  checks it against its members: most of the nodes left must be live, and
  most of those that vote there. The leader takes one removal at a
  time. The other ranges need no check: each moves its replicas elsewhere
  first, and one that cannot keeps the node.
- **Taking a node out.** The table only says that the node is removed. Once the
  table of placements has no replica on it either (`Db::nodes_out`), the meta
  range's leader removes it from the meta range, while a live majority of the
  voters stays; then it is out. A new replica placed on a removed node is refused
  when the change applies, as the two may cross. A leader on such a node transfers its leadership
  first.
- **Listing.** Only a leader knows which members are live, so a node that
  does not lead the meta range forwards a `nodes` listing to its leader.
  Every node reports itself live.
- **Learning of it.** A node cannot know by itself that the meta range is rid of
  it, since it gets no more of its log. So every node asks its peers on start and
  every 10 s, and every second once its own table says that no range is on it
  (`check_removed`), those it learned of later included. Only the meta range's
  leader answers `removed`, after a strong read (`Ctx::is_gone`, E-0268).
  Only the mark keeps a node from starting, never its own table. The node
  first falls silent, then writes `REMOVED`. So no data that counts is ever on
  a node that will not start on it. Until then admitting it changes only the
  table. A node that joined and is admitted just after it left the meta range
  announces itself and is added again under its id; a founder does not
  announce itself, so it is out.

#### Commit timestamps (R-TXN-10, E-0123, E-0130)

Each node has one hybrid logical clock (HLC), driven by the wall clock in
the server and by simulated time in the simulator.

- A leader stamps each entry it proposes (`Command.ts`). Every replica
  commits it at the stamp, or one above the last commit if that is higher,
  and moves its own clock up to it.
- **Idle ranges.** A leader whose last commit is more than a second behind
  its clock, with nothing in flight, proposes an `Advance` entry, which
  commits nothing but its timestamp, at most once a second. An idle
  range's resolved timestamp then trails the clock by a second or so on
  every replica.
- **Expired records** (R-API-9). Applying an `Advance` deletes expired
  records (§3.11). While the last entry left some behind, more than one
  entry may delete, the leader proposes one at each tick instead, again
  with nothing in flight. It does the same while delete markers past the
  retention are left to purge (§3.10).
- **On demand** (E-0154). For 10 s after the leader's server last served a
  session or bounded read as a strong one for lack of freshness
  (`RangeStatus::stale_reads_at`), the driver sets `Replica::want_fresh`,
  and the leader advances every 200 ms instead.

### 3.7 Transactions

#### Within one range (R-TXN-1..4)

A transaction groups operations and conditions so that all take effect,
or none does. Within one range it is one log entry (`Command::txn`), so
it commits in one consensus round (R-TXN-3).

- Applying it (`Db::write_txn_at`) checks every condition against the
  current state, by primary key or through a unique index entry, then
  applies the operations in order in one engine write.
- If a condition fails, the result lists every failed condition with the
  record's current version. Otherwise, if an operation fails, the result
  gives the first one with its error.
- An aborted transaction discards its writes but still records its log
  index.
- The server proposes a transaction in its own entry, after the writes
  queued before it, and paces it like a write.

#### Across ranges (R-TXN-6, E-0117, E-0118)

A cross-range transaction touches keys in more than one range, so no
single log entry can commit it. The node that receives it acts as
coordinator and runs two phases:

```mermaid
sequenceDiagram
  participant CL as client
  participant C as coordinator node
  participant A as leader of range A (anchor)
  participant B as leader of range B
  CL->>C: txn
  Note over C: coord::split cuts it by range
  par prepare every part
    C->>A: CrossRequest prepare
    Note over A: one log entry (cross::apply):<br/>dry run on a savepoint, lock every<br/>key read or written, keep the intent
    A-->>C: Prepared
  and
    C->>B: CrossRequest prepare
    B-->>C: Prepared
  end
  Note over C: all prepared, nothing found expires<br/>by then: commit at the highest<br/>prepare timestamp
  C-->>CL: committed
  par resolve, in the background
    C->>A: CrossRequest resolve
    Note over A: apply the intent at the commit<br/>timestamp, write a decision marker
  and
    C->>B: CrossRequest resolve
  end
```

A prepare can also answer `Aborted` or `Locked`; see below.

- **Split.** `coord::split` cuts a transaction by range. The anchor's part
  (first condition, else first operation) lists the participants.
- **Where locks live.** Locks are in each range's system keyspace
  (`LOCK_INDEX`, keyed by the locked storage key), with intents
  (`INTENT_INDEX`) and markers of decided transactions (`DONE_INDEX`).
  `Db` counts the locks: with none, writes and reads skip every check.
  A read samples the count, and a counter of its changes, around taking
  its view, so a view taken while a commit laid or released locks still
  checks them; the writer raises the count before the commit that lays
  locks and lowers it only after the one that releases them, and a
  snapshot install counts as locked while it runs (E-0204).
- **Taking turns.** A node coordinates 1024 transactions at once
  (`take_turn`), as with thousands they keep giving way to each other
  (E-0298). One whose step gets no proper answer, as from a range without a
  leader, gives its turn back, and takes a new one if it starts again.
  Transactions across ordered groups (`ZETA_ORDER`) take the same turns.
- **Waiting in line** (`lines.rs`, E-0299). A prepare on its way to the log
  first looks for locks on the records it names (`Db::blocked`), so one that
  would meet a lock costs no log entry. If it may wait, it joins the line for that key
  in the leader's memory. One younger than the transaction it
  would wait for gives way instead, and once its
  attempt is undone, its coordinator joins the line for the next attempt,
  with a `CrossRequest` that has `only_wait` set. When the holder's resolve
  is queued for the log, the first in line goes on, and its prepare lands
  behind that resolve; the others then wait behind it. First are those that
  may hold locks elsewhere, the youngest before older ones, so each waits
  only for younger ones; then those that hold none, the oldest first. A place is given up
  after 100 ms (`LINE_UP`), so that the coordinator can recover a
  holder that is gone, and taken again. A lock that the line cannot
  see, such as on an index key, is found by the prepare in the log, and
  waited for with pauses: before its third attempt, a transaction pauses
  for 1 ms before it joins a line, then twice as long each time, up to 8 ms.
- **Meeting a lock.** A single-range write, transaction or read that
  touches a locked key stops with `Locked`, which names the key and the
  holder, undone and never remembered. A write waits in the same line
  (`wait_turn`), among those that hold no locks, and is then re-run from its
  request bytes. It goes on when the holder's resolve is queued, and lets
  the next one go once it is queued itself, as it leaves no lock.
- **A read that meets a lock** (E-0301) does not queue. It notes the moment
  (`Db::moment`): the range's last commit, and every transaction with an
  intent there. It waits until the holder's resolve is applied
  (`wait_gone`), and then reads the state as of the moment (`Db::since`), but
  late enough to have those of the noted transactions that committed since:
  the highest of their commit timestamps, which their markers have. A
  lock counts only if its intent prepared at or below that timestamp, so
  the read may wait for a few that it noted, one after the other, but not for
  those who come later. If a marker is gone, or the timestamp is below the
  history, it reads the latest state, as at first. A scan looks at all locks of
  its keyspace, not only those within its bounds (#194).
- **Holders that are gone.** After 200 ms on the same transaction, a request recovers
  that transaction (`coord::Recovery`, at most 64 at once); at once, if
  the transaction began over 10 s ago (`STALE_AFTER`); its coordinator
  stops trying 8 s after it got its turn, whatever the deadline. A cross-range
  transaction that keeps giving way to the same older one, across its
  attempts, recovers it the same way.
- **Abandoned transactions.** Each node looks every second through the
  intents of the ranges it leads, 1024 per range per round from where the
  last stopped (`Db::stale_transactions`), and recovers the transactions
  that began over 10 s ago. `zeta_range_cross_locks` reports the locks
  each replica holds.
- **Routing steps.** Steps travel as `CrossRequest`s: run on the node if
  it leads the range, forwarded otherwise, to the leader last announced
  and then to every node until one names the leader. A step refused as `Overloaded` did not run, and is
  tried again after a pause doubling from 1 ms to 50 ms while its
  deadline allows; any other error leaves its outcome unknown.
  `zeta_cross_recoveries_total` counts the recoveries a node starts.
- **Aborts.** An attempt aborts only once a part refused for good, or once
  all have prepared and a record one of them found expires by the commit
  timestamp (§3.11). A part
  whose reply is lost, or that gave way (wait-die), is recovered by the
  attempt itself. An aborted attempt retries with a new id and the same
  age, once it has waited in line where it gave way. One still undecided at the deadline answers an unknown outcome and
  is finished in the background (at most 4096 background tasks per node).
- **After the reply.** Resolves are sent after the client's answer, so a
  client's next request may meet the transaction's own locks for about
  one round trip.
- **Commit timestamp (R-TXN-10).** An intent keeps its prepare's commit
  timestamp, and a decision marker the transaction's. A commit goes out at
  the highest prepare timestamp, which a recovery finds the same way (or
  takes from a marker), unless a record that a part found expires by then:
  that aborts it (§3.11). The resolve writes the part at it
  (`WriteView::write_ts`) and its entry commits at or above it, so a
  key's timestamps never go down here.

### 3.8 Sessions and remembered replies (R-API-6)

A session lets a client retry a write without running it twice. The
server remembers the reply to each recent request, so a retry gets the
same answer.

A write or transaction may carry an origin, `(session, seq)`. The server
refuses an origin on anything else, and does not use that of a
transaction across ranges, which clients therefore do not retry (T-059).
Applying the request
(`Db::write_batch_from_at`, `Db::write_txn_from_at`) first admits it
(`session::admit`):

```mermaid
flowchart TD
  W["write with origin (session, seq)"] --> K{"session known?"}
  K -->|"no"| SE["SessionExpired"]
  K -->|"yes"| SL{"what does slot<br/>seq mod 1024 hold?"}
  SL -->|"the same seq"| REM["return the remembered reply,<br/>do not run"]
  SL -->|"a newer seq"| UN["Unavailable"]
  SL -->|"an older seq or nothing"| RUN["run it, and write its reply to the slot<br/>in the same engine write as its effects"]
```

Because the reply and the effects are one engine write, a crash keeps
both or neither. A storage failure is not remembered: it stops the
replica rather than answering.

**Eviction.** Every registration and every request in a known session
ticks the replicated `session_clock` and stamps the session with it.
Registering the 16,385th session evicts the one with the oldest stamp,
header and reply slots together. The writer keeps the stamps in memory
(`Sessions`, two ordered maps) and rebuilds them from the session headers
on open, so eviction needs no scan. A batch of writes ticks the clock once
per request, and its in-memory stamps change only after the batch commits.

**The client side.**

- The client registers a random session on its first write to each range,
  and gives each write a new sequence number in its range's session.
- It retries a write with an unknown outcome (a dropped connection, a
  failover) with the same origin until its deadline. That includes
  `Overloaded` once an earlier attempt may have run.
- A number is released when its request ends, even if the caller drops
  it. The client never takes one 1,024 or more past the oldest it may
  still retry.
- A transaction whose keyspaces lie in several ranges, or may, goes
  without an origin and is not sent again once it may have run (T-059).
- Looking up a keyspace's range and creating a keyspace or an index are
  tried again until the deadline as well.
- On `SessionExpired` it resends the write in a new session, but only if
  no earlier attempt may have run. Otherwise, as at the deadline, the
  outcome is reported unknown, as `Error::UnknownOutcome`, which only the
  client makes.
- Before that resend it pauses, 5 ms and then twice as long each time up
  to 200 ms, and looks the keyspace's range up again if the node asked did
  not know it. Such a write went to the meta range, with a session there; a
  node that has learned of the keyspace meanwhile passes it to the
  keyspace's own range, which lacks that session and refuses it.

### 3.9 Atomic increment (R-API-7)

`increment` treats a record's value as a signed 64-bit integer, eight bytes
little-endian (`types::encode_number`, `decode_number`), for that one
operation; nothing else in the engine reads values.

- A missing record counts as zero.
- `types::apply_add` checks the value's length, adds with checked
  arithmetic and applies the bounds; on any failure nothing is written.
  Otherwise the record is written back with the sum as its value, a new
  version and the same keys.
- The reference model has its own version, which decodes the bytes by
  hand and adds in 128-bit integers, so a shared bug cannot hide.
- `increment` runs in the same apply step as every other write, so it is atomic
  with the change feed (which notes an increment that creates a record as a new
  record) and with cross-range transactions.
- On the wire, `IncrementRequest` carries `delta`, `min` and `max`. The sum comes
  back in `WriteResult.value`, and the value found in `Error.value` for
  `OUT_OF_RANGE`.
- A transfer is a transaction of two increments on two records, which aborts as
  a whole if the debit would overdraw.

### 3.10 Change feeds

A change feed is a per-keyspace index of which records changed, ordered by
commit timestamp. A consumer reads it in rounds; each round ends with a
watermark, a timestamp at which the consumer's copy is exact.

#### Keeping the index (E-0131, E-0132)

- Whether a keyspace keeps a feed is set at `create_keyspace` with the
  optional `changes` flag. Unset, it takes the cluster's default,
  `--changes on|off`, which is on unless set. Reading the feed of a
  keyspace without one is `InvalidArgument`.
- Each record has one feed entry. Every write of the record moves that
  entry to the commit's timestamp, in the same engine commit, as a
  secondary index entry moves (`db::note_change`).
- The entry to remove is found from the commit timestamp of the record's
  current version, which the engine's point read reports (`get_ts_with`),
  or from the key's delete marker. So the index costs no extra read for a
  live record; deleting or re-creating one costs a read more, to count the
  marker (`feed::count_markers`).
- A cross-range part indexes its records at its resolve, at the
  transaction's timestamp, not at its prepare.
- `Db::check_changes` verifies the whole index against the records. Every
  state comparison in the tests and both replica simulations runs it.

#### Reading a round (`Db::changes`, `feed.rs`)

```mermaid
sequenceDiagram
  participant C as consumer
  participant R as any replica
  C->>R: changes (keyspace, from the beginning)
  Note over R: round starts: W = resolved timestamp<br/>read everything as of W
  R-->>C: page: changes, each with its cursor
  C->>R: changes (cursor)
  R-->>C: last page: changes, watermark W
  Note over C: applied everything so far:<br/>holds the keyspace exactly as of W
  C->>R: changes (cursor)
  Note over R: next round: entries after W<br/>up to the new resolved timestamp
```

- **What a round reads.** A round starts at the range's resolved
  timestamp `W`, or at a `W` the request names. It reads, as of `W`, the
  entries after the round's start and at or before `W`, each live record
  at `W`, and ends with the watermark `W`.
- **Outliving the history window.** A round's pages keep `W`, unless the
  round outlives the history window. Then it carries on from its last
  entry at the oldest timestamp still kept, `W'`, re-sending what changed
  since, and ends exact with the watermark `W'`.
- **Bootstrap.** A read from the beginning skips delete markers up to its
  first `W`.
- **The cursor** (format byte 2) holds the keyspace, the round's start,
  its current `W`, that first `W`, and the last entry read. It does not
  record the key bounds. A replica behind a cursor answers `NotResolved`.
- **Page size.** `limit` bounds the entries visited, so a page may hold
  fewer changes. A page also ends at 4 MiB, of which each entry visited
  takes its key and 64 bytes, returned or not.
- **Round end.** A request may name where a new round ends (`upto`), at
  most the resolved timestamp (moved up to the history floor if below
  it).
- Each change carries the cursor just after it, and each page the serving
  replica's resolved timestamp.
- A consumer much slower than the write rate can take long to reach a
  watermark, as each continuation adds what changed meanwhile.
- One keyspace per call: merging keyspaces and ranges is the client's job.

#### Serving pages (E-0140, R-CDC-6)

Any node serves a `changes` request from its own replica, without
forwarding first. A replica behind the cursor or the round's end
redirects or forwards it to the leader, which waits as for an `as_of`
read. A node reads at most four pages at once and answers others
`OVERLOADED`.

#### Subscriptions over several keyspaces (client `subscribe`)

The client's `subscribe` reads several keyspaces a page at a time (256
entries per page), each page from the next node in turn that holds the range. It polls with a
pause doubling up to 200 ms while nothing comes. One page at most is read at a
time, in a task of its own: a caller that gives up on an event before the page
is here leaves it to the next call (E-0249).

A watermark is only meaningful if every keyspace stands at it. Each
keyspace is exact at its own watermark only, and a feed holds each
record's latest state, not older ones, so merging by the lowest watermark
would not be exact. Instead:

```mermaid
flowchart TD
  R1["round 1: each keyspace ends<br/>where it can (no common end)"] --> T["pick the next common end T:<br/>the highest of their last watermarks,<br/>or the lowest resolved timestamp<br/>they reported, if higher"]
  T --> RN["next round: every keyspace<br/>reads pages with upto = T"]
  RN --> ALL{"has every keyspace<br/>reached watermark T?"}
  ALL -->|"yes"| DEL["deliver watermark T"]
  ALL -->|"not yet"| RN
  DEL --> T
```

- The subscription's cursor holds each keyspace's position, not the key
  bounds, so it resumes only with the same bounds.
- A page that moves through entries counts as progress even if the bounds
  leave them all out. Only a round ending where the last did makes the
  client pause.

#### Delete markers and their purge (R-CDC-5, E-0141, E-0153)

A delete leaves a marker so the feed can report it. Markers are kept for
the retention, then purged.

- **Retention.** `--cdc-retention`, a day (`CDC_RETENTION_MS`) if unset.
  Each node writes its retention into every entry its leaders propose
  (`Command.cdc_retention_ms`; 0, which only tests leave, is a day), and
  `Db::set_cdc_retention` applies the entry's value before the commit
  purges. Replicas apply the same entries at the same timestamps and
  retentions, so they purge alike.
- **By size.** Each commit counts the markers it adds and removes, by the
  minute of their timestamps (`feed::count_markers`), so what they take is
  known without reading them. With `--cdc-retention-size`, a server task
  (`limit_deletions`) adds these up over the node's ranges every 5 s, newest
  first, and proposes the retention that leaves those that fit.
- **When the purge runs.** The first batch of writes or `Advance` a range
  applies in each second of commit time purges older markers. If that leaves
  some, each batch or `Advance` after it goes on, visiting at least two feed entries for
  every one it added, until none are left (`purge_behind`). An idle range's
  leader proposes `Advance` entries for it, as for expired records. A purge
  visits at most 16 MiB of keys. A schema
  change or session registration that comes first in its second skips
  that second's purge.
- **What it does.** It goes on through each keyspace's feed entries in
  commit order from where it last stopped, up to the retention before its
  commit timestamp and never past the resolved timestamp, visiting 1024
  entries or twice what the commit added, and removes the markers among them. Finding nothing to
  visit, it writes nothing.
- **How far it got.** Each keyspace records `E`: every marker above `E` is
  still there. A page whose round needs markers at or below `E` (above
  its start, or above a bootstrap's first `W`) fails with
  `CursorExpired`, as read in the round's own view. So a round still in
  the history window reads the markers as they were.

### 3.11 Expiry (R-API-9)

A record can have an expiry (`StoredRecord::expires_at_ms`). Two things
follow from it, apart from each other (E-0213): from that time on the
record is gone to every read and write, and some time later the log
deletes it.

**Gone.** `expired(expiry, ts)` in `db/expiry.rs` is the one rule. Every
operation applies it at the timestamp it takes effect at, so replicas
agree, whatever each has deleted:

| Operation | Timestamp |
|---|---|
| write, transaction, condition, unique key check (`db/ops.rs`) | the log entry's |
| read at a timestamp, a scan's later pages, a read that waited for a lock (`At`) | that timestamp |
| read of the latest state (`db/read.rs`) | the last commit's in the view read |
| cross-range prepare (`cross.rs`) | the prepare's, see below |

- A write that meets an expired record deletes it first, both the one it
  writes and one that has a unique key it needs.
- A scan passes over expired records, at most 1000 a page. Its cursor is
  the last key visited, so a page can be empty and have a cursor.
  `delete_range` takes its next step from the cursor.
- **Strong reads** (`current_read` in `zeta-server`). The last commit of a
  quiet range can be a second behind the clock. If a strong read returns a
  record that has expired by the leader's clock, the server writes an
  entry that does nothing (a `Forget` of no transaction), which moves the
  commit timestamp past the clock, and reads again. A read that waited for a
  lock (§3.7) then goes on as of a new moment, but only once, so that
  expiring records cannot keep it waiting. Such writes share an
  entry with whatever else is waiting. Other strong reads only compare the
  expiries of the records they return, if any has one. The first page of
  a scan, or part of a large `get_many`, also looks up the first expiry in
  the range after its timestamp (`At::first_expiry_ms`), because the rest
  is read at that timestamp.
- **Cross-range transactions.** A prepare finds the records of its range
  at its own timestamp, and the transaction commits at the highest of
  them all. Each prepared part therefore carries `until_ms`, the first
  expiry among the live records it found, in its intent and its reply. If
  the commit timestamp reaches it, `Attempt` and `Recovery` alike abort
  (`coord::in_time`), and the coordinator retries (E-0212).
- **Change feeds** give records as stored, and report an expiry when the
  record is deleted.
- **`set_ttl`** rewrites the stored record with another expiry and the
  same version, and moves its entries in the index of expiries and the
  change feed. An expiry that stays the same writes nothing (E-0214).

**Deleted.** Each entry starts by deleting expired records:

```mermaid
flowchart LR
  E["entry committed at T"] --> B{"is the range's next<br/>expiry at or before T?"}
  B -->|"no: nothing read"| O["apply the entry's operations"]
  B -->|"yes"| S["scan the index of expiries<br/>from the bound to T,<br/>up to the budget"]
  S --> D["delete each record as a delete would:<br/>index entries, change feed"]
  D --> O
```

- **The bound.** Each range keeps in memory a time before which none of
  its stored records expires, locked ones aside (`next_expiry_ms`). It is
  read from the index when the range opens or installs a snapshot, and
  lowered by each write that sets an earlier expiry. It may be too low,
  never too high, so replicas whose bounds differ still delete the same
  records at the same entry. Scans start from it and so skip the
  tombstones of what was deleted before.
- **Which entries.** Batches of writes, and `Advance`, which the leader of
  a quiet range proposes about once a second, and every tick while a
  backlog is left (§3.6). Schema changes, session registrations and a new
  leader's empty entry delete nothing.
- **Falling behind.** `zeta_range_expiry_lag_seconds` reports how long the
  earliest expired record has waited. No answer depends on it.
- **Locks.** A record that a cross-range transaction holds locked is
  passed over, and the bound moves past it. When a resolve releases it,
  `released` lowers the bound to its expiry again (E-0210). Passing over
  one costs a lookup of its lock and reads no record. Neither limit
  counts such records, because replicas can differ in which ones they
  come across: one that restarted meanwhile starts from the index's first
  entry.
- **Cross-range transactions.** The prepare computes the expiry of what it
  writes, from its own timestamp. The intent keeps the part's writes to
  the index of expiries with the others, and the resolve applies them.
- `Db::check_expiries` checks the index against the records; the
  simulators and the randomized tests call it.

## 4. Wire protocol

Clients and nodes talk over one framed protocol on one port. The schema is
`crates/zeta-proto/proto/zeta/v1/zeta.proto`; the replication commands are
in `zeta.internal.v1`.

Each direction of a connection is one endless protobuf message,
`Stream { repeated Frame frame = 1; }`, so every frame is a tag byte, a
varint length and one `Frame` (E-0192):

```text
 +------+----------------+------------------------------------------+
 | 0x0A | length, varint | Frame { oneof body }                      |
 +------+----------------+------------------------------------------+
```

The reader checks the length against a limit chosen by the frame's first
byte, the tag of its `oneof` field (`node_frame_limit`): the limit of section 5 for a
client's request, 1 KiB for a hello or probe, and after a hello 2 GiB for
replica messages, and for requests another node passes on what the highest
setting allows, as its settings may differ. It does so before reading the rest of the body. Requests
carry their own `id` (`fixed64`), which the response echoes; they are
multiplexed and may complete out of order. Nodes decode every frame as
`ipb::NodeFrame`, a superset of the public `pb::Frame`:

| `NodeFrame` field | Between | Carries |
|---|---|---|
| `request` (1), `response` (2) | client and node, node and node (forwarding) | a request or a response; the public `Frame` has only these |
| `replica` (3) | nodes | `ReplicaMessage`: the range (varint), the sender's HLC (`fixed64`), and a raft-rs message (as `bytes`) or an `ipb::PeerMessage` (a snapshot fetch or a snapshot chunk), or, for no range, `Leads`: which ranges the sender leads, or `NodeDebt`: how far its storage is behind |
| `hello` (4) | nodes | the first frame on a peer connection, with the sender's range count |
| `probe` (5), `probe_reply` (6) | nodes | one start-up probe exchange, on a connection of its own |

`Request.no_forward` asks for a redirect rather than forwarding (§1.2).
HLC timestamps in `zeta.v1` are `fixed64`: they are always near 2^56, where
a varint takes 8 or 9 bytes.

| Request op | Number | Notes |
|---|---|---|
| `create_keyspace`, `create_index` | 10, 11 | go to the meta range |
| `put`, `add_keys`, `remove_keys`, `delete` | 12–15 | writes; may carry an `Origin` (R-API-6) |
| `get`, `get_by`, `scan` | 16–18 | may carry a `ReadMode`: `session` timestamp, `bounded_ms` or `as_of`; none is strong (R-CONS-3) |
| `txn` | 19 | may carry an `Origin` |
| `register_session` | 20 | |
| `increment` | 21 | `delta`, `min`, `max` (§3.9) |
| `topology` | 22 | range count, leaders, nodes holding each range, keyspace ranges |
| `cross` | 23 | between nodes only: a step of a cross-range transaction, or a wait until its prepare would meet no lock |
| `changes` | 24 | a keyspace, key bounds, where to start (`beginning`, `now`, a timestamp or a cursor), a limit of entries to visit (a page also ends at 4 MiB of records) and an optional round end `upto`. The response holds the changes, each with its cursor, the watermark if the round ended, the page's cursor and the replica's resolved timestamp |
| `nodes` | 25 | list, remove, admit, evacuate a zone, report a zone, change the replication factor |
| `get_many` | 26 | a keyspace and keys, of which clients ask for up to 1000; the response holds fewer once the records reach 4 MiB |
| `batch` | 27 | up to 1024 single writes, as many as a session has numbers, each with its own origin; one response per item |
| `delete_range` | 28 | one step; the response says how many records it deleted and where the next step starts |
| `set_ttl` | 29 | a write like `put`; `ttl_ms` unset means never (R-API-10) |

Other details:

- Every response carries the timestamp it was served at (`Response.ts`,
  R-CONS-4).
- Bytes fields decode to `bytes::Bytes`, with no copy out of the receive
  buffer; the conversion into core types currently copies values once.
- The server passes a write's `Origin` into the log entry with the
  operation. Each log entry also carries its leader's change feed
  retention (`Command.cdc_retention_ms`, 0 for a day).
- Error codes added with timestamps and feeds: `SNAPSHOT_EXPIRED` (19),
  `NOT_RESOLVED` (20, between nodes only) and `CURSOR_EXPIRED` (21).

## 5. Bounding and overload (R-LAT-2, R-API-3)

Every queue, buffer and batch has an explicit limit, so an overloaded node
refuses or delays work instead of running out of memory.

| Resource | Bound | When exceeded |
|---|---|---|
| Key size, primary or index, for keys to store | 1 KiB encoded (`--max-key-size`, up to 65,535 bytes), checked like the value size | `LimitExceeded` |
| Value size | 1 MiB (`--max-value-size`, up to 1000 MiB), checked by the node that runs the request (`Call::check_sizes`), never as the log is applied | `LimitExceeded` |
| Request from a client | Twice the value size and 2 MiB, at least 10 MiB (`max_request_bytes`). A client asks a node for it before it sends more than 10 MiB, and remembers it with the connection; one too large for a node that does not lead the range goes on to the leader (`Conn::takes`) | connection closed |
| Other frames | 2 GiB, the most a protobuf message can have; read into a buffer that grows as bytes arrive. An append is up to 4 MiB of entries plus one more, a snapshot chunk about 1 MiB plus one record (in an ordered group, plus all of its versions that have not settled, E-0309) | connection closed |
| Requests in flight per connection | 1024 (`--max-requests-per-connection`) | server stops reading the socket (TCP backpressure) |
| Client connections per node; those of other nodes do not count | 4096 (`--max-connections`) | `Overloaded` to the first request, without a hint, and the connection is closed |
| Client requests in flight per node, on any path (lease reads included) | 16384 (`--max-requests`) | `Overloaded`, immediately, without a hint |
| Replica input queue | the same number | `Overloaded`, immediately; Raft messages are dropped |
| Writes per proposal | 1024 ops (`--max-batch`) or 4 MiB | the rest go in the next proposal |
| Log-writer queue | 1024 jobs, at most 256 per fsync | the replica thread blocks |
| Log acknowledged but not fsynced (`--ack memory` only) | the queue's 1024 jobs plus one batch; pacing starts at 512 | the replica thread blocks on the full queue |
| Queued client request bytes | 256 MiB per node (`--max-waiting-size`), or two of the largest requests if that is more, in the input queue or waiting in the pacer | `Overloaded` |
| Peer send queue | 4096 messages | dropped; Raft retransmits |
| Snapshot transfer | one pinned state per node; one fetch per follower, one chunk (~1 MiB) in flight; 8 chunks served per tick | pinned state reused or replaced; a lost chunk is asked for again; extra requests wait a tick |
| Raft in flight | 256 appends, 256 MiB uncommitted, or two of the largest requests if that is more | proposals rejected |
| Log size | 1 GiB (`--follower-log-size`) | leader compacts even if a follower then needs a snapshot |
| Request deadline | set by every request (`timeout_ms`), else `InvalidArgument`; clients default to 5 s | `DeadlineExceeded`; expired writes are never applied |
| Names, index keys per record | What the format holds (`limits.rs`): two bytes for each length and count, and 256 MiB for a record's index keys together, each with its index's name and the primary key | `LimitExceeded` |
| One transaction's work in a range | 512 MiB written besides the values it carries, 2 GiB read (`WriteView::work`); 1500 MiB written for a cross-range part, which is one stored value until decided | aborted at the condition or operation reached, `LimitExceeded` |
| Scan page | The limit asked for, 4 MiB of records (`Record::size`: values and keys, and at least 64 bytes each), or 1000 expired records passed over | page ends; cursor returned |
| Held scan snapshots | 4096 per node; each 60 s past its last page (`--scan-idle-timeout`), an hour at most (`--scan-max-age`) | a scan not held has the 30 s history window (`--history`) |
| Change feed pages read at once | 4 per node (`--max-feed-reads`); a page visits as many entries as asked (the client asks for 256) and ends at 4 MiB, with 64 bytes and the key for each entry visited | `Overloaded`, retried by the subscription after at most 200 ms |
| Deleting expired records (R-API-9) | 16 records per entry plus one per operation in it, 1000 for an entry with none; 4 MiB of records read, keys included | the rest wait for the next entries |
| Delete marker purge | per range, about once a second, 1024 feed entries visited or twice what the commit added; while some are left, in each batch of writes twice what it added (at least 32) and in each `Advance` 2000; 16 MiB of keys | the rest wait for the next entry |
| Client feed poll | pause doubling from 5 ms to 200 ms while nothing comes | — |
| Change feed deletions | a day (`--cdc-retention`), or a size per node (`--cdc-retention-size`), checked every 5 s | the oldest purged; a consumer that needs them starts again |
| Bulk requests | 1024 writes per `batch`, 1000 records per `delete_range` step; `get_many` records 4 MiB per response | `LimitExceeded`; the client splits a `get_many` at 1000 keys or 4 MiB of them, and a `batch` at its session's window or about 4 MiB per request and refuses what cannot be split and is over the leader's limit for requests (`request size`); a full `get_many` response is continued by the client at the same timestamp |
| Spans for the trace collector | 128 per request; 16,384 per node queued or on their way; of requests that no client's trace holds, 50 slow ones and 5 others a second | a request's oldest left out; the whole trace dropped; not exported |
| Cross-range transactions coordinated, with locks or ordered | 1024 at once per node (`MAX_COORDINATED`, E-0298, E-0302, E-0315) | the others wait their turn, first come, first served, without locks; `Overloaded` after half of their time |
| Transactions of an ordered group with something yet to be stored (`Limits::unstored`) | 2048 per group on each node | the oldest are stored |
| Wait in line for a cross-range lock | 100 ms at a time (`LINE_UP`); as many as there are requests in hand | the coordinator, or the single-range request itself, may recover the holder, and joins again; a request whose node no longer leads goes to who does. Reads wait beside the line, on the same terms |
| Cross-range recoveries | 64 at once per node, none twice at once | the sweep resumes there next second; a request keeps waiting |
| Abandoned-transaction sweep | each led range once a second, 1024 intents per round | the rest in later rounds |
| Background transaction tasks | 4096 per node | — |
| What undecided transactions of an ordered group would write (`Limits::kept`) | 16 MiB per group on each node, and up to 4 MiB more for each core while a batch runs | worked out again once decided |
| A batch of an ordered group (`MAX_BATCH`, `MAX_BATCH_BYTES`) | 1024 transactions, or 4 MiB of values and one transaction more | the rest in the next batch |

## 6. Testing architecture

Because the core crates are deterministic, most tests run a whole cluster
in one process, with simulated disks and networks, from a single seed.

```mermaid
flowchart LR
  SEED["one seed<br/>ZETA_SEED"] --> RNG["SimRng"]
  RNG --> NET["simulated network:<br/>loss, duplication, delay, partitions"]
  RNG --> DISK["SimDisk:<br/>torn writes, I/O failures, crashes"]
  RNG --> CLK["simulated clocks:<br/>skew and drift"]
  NET --> CL["replicas and stores<br/>(zeta-replica, zeta-core)"]
  DISK --> CL
  CLK --> CL
  CL --> CHK["checks: model, linearizability,<br/>convergence, feeds exact at watermarks"]
```

| Test | Where | What it proves |
|---|---|---|
| Encoding properties | `tuple.rs` unit tests | encoding order = structural order; round-trips |
| LSM model | `zeta-core/tests/lsm.rs` | random commits, aborts, freezes, background work, snapshot installs, old read views, I/O failures part way through flushes, merges and installs, and crashes, against a map: after a crash, exactly the state at the durable tag; flipped bits are reported as corruption, never returned as data; real threads never see a torn snapshot |
| Model-based | `zeta-core/tests/model_based.rs` | random op sequences give identical results in the engine and the reference model (`model.rs`), including errors, versions, paging and records that expire |
| Crash recovery | `zeta-core/tests/crash.rs` | `Db` with every batch at a log index; crashes, also in the middle of flushes and merges: the database comes back at exactly the state of its applied index, and replaying the log from there gives the same results as the first time |
| Write pacing | `zeta-core/tests/pacing.rs` | the engine and the pacer on a disk with virtual time and bandwidth, for a minute of writes that make storage fall behind: the debt stays below the hard limits and every second takes writes, where the same writes unpaced stand still for seconds |
| Paced writes in a server | `zeta-server/src/queue.rs` tests | a real server whose compaction is held back: writes refused by pacing are answered early and never executed, and those waiting their turn are committed |
| A write's way in | `zeta-replica/tests/intake_sim.rs` | the server's own code for admission, pacing, the queue and the deadline (`intake.rs`), its tasks polled by hand in virtual time, over three real replicas whose storage falls behind, threads stall and leaders change, and clients that give up: a write ends as its client was told, no later than its deadline, and the budget is always what is queued or paced |
| Log crash safety | `zeta-replica/src/log.rs` tests | after crashes with torn writes and injected I/O failures, the log reopens to exactly its last synced state |
| Order between groups | `zeta-replica/tests/order_sim.rs` | the rules in `order.rs`: three groups of three replicas with lost, repeated and late messages, wrong clocks, crashes and deposed leaders, against the model run one by one in the order of places; the log is a list, without Raft or the engine |
| Order between groups, on Raft | `zeta-replica/tests/order_raft_sim.rs` | the same on real Raft logs and the real engine, which a node's groups share: three nodes with three groups, keyspaces and indexes created as they run, sessions that send again, strong reads, reads at any replica, change feeds, snapshots, crashes with power loss, slow logs, nodes cut off and leaders handing over; the agreed logs are run one by one on the model in the order of places |
| Ordered groups in the engine | `zeta-core/tests/ordered.rs` | what that simulation does not reach: more expired records than one step deletes, a late reply after a newer one, snapshots with versions that have not settled or older than what they replace, transactions stored as they were checked, a batch against its transactions one by one, and reads while a batch is stored |
| Range simulation | `zeta-replica/tests/ranges_sim.rs` | see below |
| Replication simulation | `zeta-replica/tests/sim.rs` | see below |
| raft-rs | `third_party/raft-rs` | the library's own tests, with ours for what we changed: a lone voter's term, and the bytes, unknown values and nesting that its codec meets (E-0290, E-0291) |
| Linearizability checker | `zeta-core/src/linearize.rs` | Wing–Gong search with Lowe's memoization, as in Porcupine, over call and return times and results only: some order respects real time and gives every client its result under the reference model (R-VER-3) |
| Serializability checker | `zeta-core/src/serialize.rs` | what must come before what, from the versions and writers that clients saw and from real time between accesses that share a range, forms no cycle (R-CONS-1). It lets the R-CONS-7 anomaly pass, and can tell whether a history has it |
| Core integration | `zeta-core/tests/{ranges,cross,coord,commit_ts,read_at,snapshot,changes,expiry}.rs` | ranges in one engine; cross-range transactions and their coordinator; commit timestamps; reads as of a timestamp; snapshots; change feeds: a randomized consumer exact at every watermark, through cursor restarts, chosen round ends, history expiry and marker purges; when records expire, in what order, how many at a time, and not while locked, nor holding up others then |
| Rust client | unit tests in `clients/rust/src/` | against scripted servers: retries, batches, subscriptions and how calls end; the state it keeps for each range (its session, window and leader), and that one range's trouble leaves the others alone |
| Go client | `clients/go/*_test.go`, by `scripts/test-go.sh` | against scripted servers: the same as the Rust client; against real ones, under the race detector: every operation, and exact counts through the loss of a node, in batches too, and through lost answers; `parity_test.go`: nothing that the Rust client or the protocol has is missing, but for `changes`, a single page of a feed |
| End-to-end | `zeta-server/tests/e2e.rs` | real sockets: operations, concurrency, deadlines; a 3-node cluster survives a leader crash, a restart and a graceful stop with no acknowledged write lost; reads in every mode across replicas, from a follower cut off from the others, at a leader whose history has moved past its resolved timestamp, and at the locks of cross-range transactions whose coordinator died with one range prepared, with all, or with only the anchor told the outcome; a subscription over three ranges holds balances that add up at every watermark; a paged scan holds its snapshot; bounded reads keep an idle range fresher; reads go to the client's zone; bulk reads, writes, loads and range deletes; a batch whose answer is lost, and batches in flight as the leader crashes, apply each write once, and range deletes then miss nothing; a scan whose pages a load balancer spreads over the nodes reads one snapshot, and past the history window is refused; records that expire |
| Benchmarks | `zeta-bench`, `scripts/bench/run.sh` (one file per database in `scripts/bench/targets/`), `scripts/bench-engines.sh` | W1–W8 vs Postgres, MariaDB (InnoDB; Galera on request), Redis, SQLite, TiKV, FoundationDB and ScyllaDB in identical containers |

**Replication simulation** (`sim.rs`). Three replicas of one range.

- Faults: loss, duplication, delay, partitions, crashes and slow disks
  (log writes completed at random moments in two thirds of seeds; queued
  writes lost or half-written in crashes). Each node ticks and checks its
  read gate on its own clock, a part of a tick ahead and up to 1% fast or
  slow (E-0156).
- Load: clients write, read and send transactions, each in its own
  session, retrying writes with unknown outcomes (R-API-6). Tiny
  memtables and cache keep flushes, merges and evictions constant.
- Checks: agreement, results equal the model's, durability, no stale
  reads (each read checked against a window of log indexes),
  convergence, and linearizability of the clients' own history, checked
  black-box. It includes the isolated-leader lease regression (E-0036).
- Read modes: in seeds of their own, whose timestamps follow the nodes'
  clocks, clients also read in the `session`, `bounded` and `as_of`
  modes from random replicas. Each read must be the model's state at its
  snapshot's log index, that index as recent as the mode promises, and the
  linearizability checker has it as called when the oldest state it may
  return was current (E-0283). A read that the replica would send to the
  leader is left out; the server's own choice is tested end to end.
- One seed in four runs `Ack::Memory`, with a writer that acknowledges
  jobs as they are queued. A node forgets on a crash only while every
  other node and voter is up, out of recovery and not cut off;
  otherwise it stops cleanly, its log made durable first. While a node
  recovers or is down after forgetting, no other node crashes, stalls,
  is cut off or loses its disk: that
  would be the majority failure the mode does not survive (E-0189).
  Scenario tests crash a follower before it writes an acknowledged
  entry and either keep or cut off the leader, and elect a voter whose
  removal is in its log (E-0186).
- A smaller simulation has one voter and one learner (E-0290). The voter's
  disk is slow and it crashes often, mostly just after electing itself; both
  must apply the same entries (R-REPL-5).
- `REGRESSIONS` lists seeds that once found a bug; they run at every
  scale.

**Range simulation** (`ranges_sim.rs`, E-0082). Three nodes, each a
`Store` of three ranges.

- Setup: three nodes with every range, five nodes with three replicas of
  each, and six nodes whose replicas move: nodes are drained and brought back,
  and lose their disks, and the replication factor changes, while the functions of the server place and move the
  replicas (E-0263). At every step, replicas that applied the same entries hold
  as many locks. The same keyspace name in each range, installed by a hand-made
  `InstallCatalog` (the ranges are not numbered 0..n, so the directory's
  placement does not apply). Small logs, so lagging ranges install
  snapshots of their own span. Node clocks up to 250 ms apart. Each node
  proposes a different change feed retention. Odd seeds keep idle ranges
  advanced every 200 ms (E-0153, E-0154, E-0156).
- Maintaining the store must never complete a log write, and a flush must
  install only once every one submitted before its freeze is durable (E-0295).
- Faults: loss, duplication, delay, partitions, and crashes with lost and
  torn log writes.
- Checks: every key's history is linearizable, and every range's replicas
  converge. Reads go to random replicas in every mode (session, bounded,
  as of): session reads see the client's writes and never go back, and
  every replica agrees on each snapshot served. Replicas must hold the
  same delete markers. A change feed consumer of six keyspaces in three
  ranges, reading from random replicas and resuming from saved places,
  matches an as-of read at every common watermark, with the funds of
  cross-range transfers adding up (R-VER-7, E-0142).
- One order across ranges (R-CONS-1, `ranges_sim/cells.rs`), in a test of
  its own: clients read, write and run cross-range transactions with
  conditions on a few cells in each range, and read all of them in one
  snapshot, on three nodes and on five. Messages carry the sender's clock
  here, as the server's do (R-TXN-7). The serializability checker finds one
  order for all they saw, but for the R-CONS-7 anomaly (E-0287).
- Bulk operations (R-API-8, E-0282), in runs of their own, with three nodes
  or with replicas that move: one more client per range sends batches and range
  deletes, each again until it is answered. Some answers are lost after the
  fact, and some requests arrive twice at once. Nobody else writes to its
  keyspace, so it knows what every answer must be, and in the end every replica
  must hold what it expects. The simulator picks and deletes a step's records
  the way the server does, but the server's own code for it (`delete_range` in
  `request.rs`) does not run there. End-to-end tests run it, through a lost
  answer and a leader's crash. Neither has an attempt that the client gave up on
  start deleting late (#120).
- Expiry (R-API-9): a third of the puts have a time to live. Each such
  expiry is one more possible operation in the key's history, not before
  its time, and once clients stop none may remain. Clients also change
  times to live, after which only the new expiry can happen, and must be
  told rightly whether there was a record. Half the cross-range
  transfers also write one of a few records that expire, so that some
  expire while locked. A separate test holds an idle range to deleting an
  expired record with its leader's next entry, and a backlog soon after.
  Its reads take a permit as the server's do, but not the server's check
  against the clock (`current_read`), so it holds them only to the log's
  time: a record is gone from some point on and never back. End-to-end
  tests cover the check.

**The serializability checker** needs no search: versions rise and every
value names its writer, so what clients saw fixes which access comes
before which, and an order exists unless these form a cycle. A transaction
whose coordinator died is settled by asking its ranges, as a recovery does.

**The linearizability checker** reads only client-side records, so it can
check real clusters too. Its search places known outcomes first and
unknown ones only when needed, and places any operation that leaves the
state unchanged as early as it can, without backtracking over that choice
(E-0074). In the simulator, a request whose client never learned the
outcome is settled as an idempotent retry would settle it: dropped if its
entry (noted by index and term when proposed) is not in the agreed log,
otherwise given the result it had, with its return time still unknown.

**`SimDisk`** implements the `File` trait. Writes are volatile until
`sync_data`. A crash keeps the durable image plus a random subset of
unsynced writes, torn at 512-byte sectors. `arm_failure(n)` fails all I/O
after `n` operations. Every random choice comes from `SimRng` and one
seed: `ZETA_SEED=n` reproduces a failure, and `ZETA_TEST_SCALE=k`
multiplies the seed count (the full tier uses 20); `ZETA_SEED_BASE=b`
starts the seeds at `b` rather than 0. A seed the extended tier found
failing stays in its test's fixed set, through `seeds_with` (R-VER-2).

**Tiers** (SPEC §10.1): `scripts/test-quick.sh`, built with the Cargo profile
`quick`, which compiles much faster than `release` and runs about as fast
(E-0272); `scripts/test-full.sh` (the quick tier's checks on a `release`
build, plus the scaled tests); and, on
request only, `scripts/test-extended.sh`, which reruns the randomized
tests on fresh seed ranges for `HOURS`. The accelerated soak (R-PERF-3)
has no script yet.

**CI** (E-0286): `.github/workflows/checks.yml` splits the two tiers into
checks that `main` requires: Code quality (`scripts/lint.sh`), Tests
(`scripts/test.sh`), three of the scaled tests (`scripts/test-scaled.sh`
with a group), and Security & licenses (cargo-deny). A check that a pull
request cannot affect is skipped.

## 7. Build and run

- Toolchain pinned in `rust-toolchain.toml`.
- `zeta-proto` and `raft-proto` need `protoc` on the PATH, 3.15 or newer.
- One node: `cargo run -p zeta-server --release -- --listen 127.0.0.1:7400 --data zeta-data`
- A cluster: add `--id N --peers 1=host1:7400,2=host2:7400,3=host3:7400` to
  each node.
- Kubernetes: the image is `deploy/Dockerfile` (`docker build -f
  deploy/Dockerfile -t zeta:dev .`), distroless (glibc and libgcc, no
  shell), the chart `deploy/helm/zeta`. CI publishes both to ghcr.io
  (`.github/workflows/release-image.yml`). The
  chart has one StatefulSet in parallel pod management, a headless Service
  that publishes pods before they are ready (for peers), a client Service,
  and a PodDisruptionBudget of one. Each pod derives its id and peers from
  its name and the cluster size (`--peer-service`, `--cluster-size`;
  R-K8S-6, E-0108). Probes use the admin endpoint on port 8400.
- Grafana: `deploy/observability` has a dashboard of the metrics, traces and
  logs, and a Compose file that runs it with a cluster to look at.
  `dashboard.py` writes the dashboard; the quick tier checks that it did, and
  a test that every `zeta_` metric it asks for exists.
- Linux binaries for benchmarks: `scripts/build-linux.sh` (builds in
  Docker).
- Benchmarks: `scripts/bench/run.sh [targets...]`, with `MODE`
  (`closed`, `rate:N` or `slo:MS`), `DURATION`, `RECORDS`, `CONNECTIONS`,
  `INFLIGHT` (requests out on each connection, default 1), `VALUE_SIZES` (run one after
  another; `RECORDS` follows to keep the data near 200 MiB) and
  `WORKLOADS` in the environment; each database's setup is a file in
  `scripts/bench/targets/`. `ZETA_BIN` names a directory of prebuilt
  binaries to run instead of building this checkout, to compare server
  builds (local runs only). Each `zeta-bench` result names its build, in the
  field `build`: the directory of the binaries and the start of
  `zeta-server`'s SHA-256. `scripts/bench/test.sh`, in the quick tier,
  checks both with a stand-in for Docker, and with one for SSH that a
  remote run places every container and file on the right server.
- Remote benchmarks: `scripts/bench/do.sh session [targets]` creates
  DigitalOcean droplets for the database nodes (three if a target needs
  them, else one) and one for the load generator, runs
  `scripts/bench/run.sh` across them and deletes them. A cloud
  firewall on their tag admits only SSH from outside; it is kept between
  sessions, at no cost. The three-node
  targets run first; servers 2 and 3 are deleted before the one-node
  targets. The
  servers form a Docker swarm whose overlay network carries the
  containers' traffic; `scripts/bench/remote/docker.sh` sends each Docker
  command to the server holding the container it names, so the target
  scripts run unchanged. Every target runs remotely; SQLite runs inside
  the load generator, on that server's disk. Before each target the run
  measures every server's fsync latency, and across it the CPU steal
  (time the host gave to others), and writes both, once it finishes, to
  `bench-results/<time>.servers.ndjson`.
- Storage engine against other engines, in process: `bench/engines`
  (its own crate, outside the workspace; engines `zeta`, `fjall`,
  `rocksdb`, `rocksdb-blob`, `rocksdb-universal`, `bftree`, and
  `hashlog`, a store with every key in memory and values in an
  append-only log, for comparison only). Results are appended to
  `bench-results/*.jsonl`.
  - `scripts/lint.sh` checks that it still compiles, without its default
    feature `rocksdb`, whose C++ build is slow. So nothing checks the
    RocksDB part, nor, in CI, the part for macOS. The crate has its own
    `Cargo.lock`, which the check updates after a change of dependencies:
    commit it.
  - `scripts/bench-engines.sh` runs rounds of them, interleaved, and
    `scripts/engines-table.py` makes the medians table.
  - The harness counts the bytes the process wrote and read from the
    device (macOS's resource counters, Linux's `/proc/self/io`), and
    reports device bytes per read and per scan, what the engine wrote
    while only reads ran, and the process's peak memory. It allocates
    with jemalloc, as the server does (E-0106, E-0176).
  - At each tenth of the overwrite it also samples reads while the
    writes go on (`rw-get x4`, `rw-scan100`): reads after the writes see
    level 0 at one point of its cycle of flushes and merges, which
    differs between engines and builds by chance (T-085).
  - `ENGINE_VALUE`, `ENGINE_MEMTABLE` and `ENGINE_SCANS` set the value
    size, memtable size and scan count; `ENGINE_TRACE` reports slow
    writes (and RocksDB's compaction statistics); `ENGINE_WARM` adds a
    second pass of point reads; `ENGINE_HOT` adds passes that send 90%
    of reads to 10% of the keys; `ENGINE_DIRECT` bypasses the page cache
    (F_NOCACHE for Zeta on macOS, direct I/O for RocksDB).
  - A RAM disk answers only CPU questions: decisions about I/O are
    measured on a device. `scripts/bench-engines-linux.sh` builds and
    runs the comparison in a Linux container whose memory limit (1 GiB)
    also caps the page cache, with RocksDB's C++ allocations on jemalloc
    too.
- The Raft log's write path, on its own: `bench/logwrite` (outside the
  workspace), run by `scripts/bench-logwrite.sh`.
