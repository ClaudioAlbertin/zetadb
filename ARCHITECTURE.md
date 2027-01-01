# Zeta — Architecture

> How Zeta is built today. [SPEC.md](SPEC.md) says what Zeta must do,
> [EVOLUTION.md](EVOLUTION.md) says why it is the way it is, and
> [ROADMAP.md](ROADMAP.md) says what comes next. Update this file in the
> same change as the code it describes.

**Current state (2026-12-28): stages 3, 4 and 5 in progress.**

- A keyspace can be moved from one group to another while it is used
  (`zeta shards move`), without its data being copied if they are on the same nodes (R-PART-8).
  `zeta shards report` says which moves would help (R-OBS-7).
- A cluster has one node or several, normally 3 or more, and as many
  groups as an operator says (`zeta groups N`), best one for each node. Each is a Raft group, on `--replication-factor`
  nodes (3 by default); all groups on a node share one log and one engine.
  Their replicas move as nodes are added and removed (R-PART-7).
  Splitting data further does not exist yet (see ROADMAP).
- Transactions work within a group and across groups. Every commit has
  an HLC timestamp, and the engine keeps versions (MVCC), so data can be
  read as of a timestamp. The groups agree on one order of all
  transactions before they run, instead of locking (§3.7).
- A node admits at most 16,384 requests at once, and refuses the rest as
  `Overloaded` before running them. Of transactions across groups it
  coordinates 1024 at once; the others wait their turn.
- Reads come in four modes: strong, session, bounded and as of. Any
  replica that is fresh enough serves the last three, and scans in all of
  them (R-HA-7), and clients prefer replicas in their own zone or region if they know it. Scans hold their snapshot across
  pages, and can filter on further keys (R-API-12). Bulk reads, writes
  and range deletes exist (R-API-8).
- Records can be given a time to live, after which no read or write finds
  them, and the group's log deletes them in the background (R-API-9).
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
- Group 0 is the meta group: it holds every keyspace's definition, but no
  keyspace, and places a new one in the group with the fewest. A cluster
  has as many groups beside it as nodes founded it, unless told otherwise.
- Applications use it from Rust or Go, through clients that offer the same
  (§2.1).
- The `zeta` command removes nodes for good, admits them again,
  evacuates a zone or a region, changes the replication factor and says in which
  regions groups are led (R-REPL-4b, R-HA-5, R-HA-1, R-PART-9). Nodes learn their own
  zone and region, and replicas are spread so that no loss of one stops a group, if there are at
  least three regions.
- On one node in containers of 2 CPUs, the newest full comparison has
  Zeta ahead of Postgres on six of seven workloads, from 1.35× on the mix
  to 9.2× on placing orders (W8); the index scan trails at 0.75×
  (BENCHMARKS.md).

## Reading guide

| If you want to know | Read |
|---|---|
| what the moving parts are and how a request travels | [§1 Overview](#1-overview) |
| which crate does what, and why they are split that way | [§2 Crates](#2-crates) |
| how keys and records become bytes in the engine, and what a group owns | [§3.1](#31-keys), [§3.2](#32-storage-layout-and-groups) |
| what happens between a client's write and the disk | [§3.3 Write path](#33-write-path) |
| how reads stay correct without a consensus round | [§3.4 Read path](#34-read-path) |
| how the LSM engine stores, versions and compacts data | [§3.5 Storage engine](#35-storage-engine) |
| how nodes form a cluster, join, leave and agree on time | [§3.6 Replication and membership](#36-replication-and-membership) |
| how a transaction spans several groups | [§3.7 Transactions](#37-transactions) |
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
| group | A replicated log with its leader: a Raft group. It owns shards. |
| shard | Data that can move from one group to another: a keyspace with its indexes, for now. |
| replica | One node's copy of one group. A group has as many as the replication factor says, each on a node of its own; the meta group has one on every node. |
| leader | The replica that Raft elected for a group. It proposes all of the group's writes. |
| lease | A time window in which a leader knows no other replica can be elected, so it can serve strong reads on its own. |
| read gate | A per-group flag the replica thread publishes so a strong read can check the lease without waiting for that thread. |
| read permit | What a strong read waits for when the gate is closed: the replica thread grants it once the read is safe. |
| commit timestamp | The HLC time at which a log entry's writes take effect. A key's timestamps never go down, except when a snapshot replaces what an ordered group's replica ran too early (E-0312). |
| resolved timestamp | The time up to which a group's commits are final: nothing can still commit at or below it. |
| history floor | The oldest timestamp a group can still be read at. |
| place | Where a transaction stands in the order that all groups keep: a time, which is also its commit timestamp and the version of what it writes. |
| origin | The `(session, seq)` pair a write carries, so a retry gets the remembered reply instead of running again. |
| watermark | A timestamp at the end of a change feed round: a consumer that applied every change so far holds the keyspace exactly as it was then. |
| delete marker | A record of a deletion, kept for the change feed until the retention passes. |
| meta group | Group 0. It holds the directory of keyspaces, the table of nodes and the table of placements. |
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
    RT["replica threads<br/>drive the groups"]
    LW["log-writer thread<br/>writes and fsyncs"]
    STG["3 storage threads<br/>flush and compact"]
    AW["apply threads<br/>help with large batches<br/>of ordered groups"]
    subgraph SHARED["shared by every group on the node"]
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
| network tasks | A connection task reads frames. A write or transaction of one group that this node leads needs no task: the connection hands it to the replica thread, and the answer goes from there into the connection's queue (`direct.rs`, §3.3). Every other request gets a task. That is boxed, and what is rare in it is boxed once more, so that it stays small: the runtime moves it several times. A connection has at most 1024 requests whose answer has not been taken for sending yet. Another task writes the answers. It lets the others that a log entry woke go first, and then sends all that are ready at once. A node serves at most 4096 client connections. Both are settings. |
| input queue | A bounded queue (16384) per replica thread for writes, schema changes and Raft messages from peers. The same number bounds the client requests a node works on at once, on any path (§ limits). |
| replica threads | One per core, but no more than 8, or than the groups that the node founded its cluster with if those are more. A group belongs to the thread its number modulo theirs says, also one that begins later. Each gathers what its groups have to log, ticks and steps Raft, applies committed entries, and routes results back to waiting requests (§3.3). The answers of a log entry with more than two are left to one task of the runtime (`answer_all`), as waking a request from outside takes a lock that all network tasks share. |
| log-writer thread | Writes and fsyncs the Raft log off the replica thread, one fsync per batch of queued jobs, then wakes the replica threads that wait for one of them, and thread 0, which maintains the store (`Wakers`, E-0279). With `--ack memory`, jobs count as written once queued. |
| storage threads | Three `zeta-storage` threads flush memtables and compact runs (§3.5). Without work they sleep until a freeze, or another one's work, wakes them, at most 100 ms. |
| disk-read threads | At most 64 of the runtime's threads for blocking work. A read that needs the disk waits on one (§3.4). |
| apply threads | Half as many `zeta-apply` threads as cores, and none with a single core (`cores.rs`). They help a replica thread with a large batch of an ordered group (§3.5), at most three for one group at a time. The replica thread does itself what none of them has begun, so one that wakes late holds nothing up. |
| peer tasks | One outgoing connection per peer, with a bounded queue (4096), and one more for chunks of snapshots. A full queue drops messages; Raft retransmits, and leaders announce themselves again. |
| `Store` | Holds one `Replica` per group (§3.2). |
| `Replica` | The raft-rs `RawNode` for one group, plus Zeta's read lease, proposal bookkeeping and apply. |
| `RaftLog` | One group's handle on the node's segmented, CRC-checked log (`raft-*.log` on a `Vfs`). The log is the node's only fsynced write-ahead log. |
| `Db` | A group's view of the shared LSM engine. It has no WAL of its own, because the Raft log is one. |

### 1.2 How a request finds its group

A client first needs to know which group a keyspace lives in. It asks any
node with a topology request and caches the answer. Then it picks a node
by the kind of request.

```mermaid
flowchart TD
  REQ["client request"] --> MAP["map the keyspace to its group<br/>(cached, topology request on a miss)"]
  MAP --> KIND{"kind of request?"}
  KIND -->|"write, transaction, strong read<br/>but for a scan, schema change"| LDR["send to the group's leader<br/>(the client's leader hint), a transaction<br/>across groups to one in the client's region"]
  KIND -->|"scan, session, bounded or as_of<br/>read, change feed page"| ANY["send to the next live node holding<br/>the group, in the client's zone, else its<br/>region, else the leader's region"]
  LDR --> SRV{"does this node<br/>lead the group?"}
  SRV -->|"yes"| RUN["serve it"]
  SRV -->|"no, no_forward set"| NL["answer NOT_LEADER<br/>with the leader's address"]
  SRV -->|"no, flag not set"| FWD["forward once to the leader last announced"]
  NL -->|"client retries"| LDR
```

A keyspace may have moved since the client looked it up (R-PART-8).
`NOT_LEADER` therefore also names the group, as the node's directory has it,
and the client notes that and goes on there. Of a batch, only the writes
to what moved are sent again.

Each client connection is watched (`watch` in `raw/conn.rs` and in `conn.go`). If the node owes
an answer and has sent no byte for 0.5 s, a topology request goes out; if still nothing
comes until a second has passed, the connection is closed and its calls end or are sent again. While
a long write goes on, its progress counts instead, and what may still be in this machine's buffers
gets time to get away. A node that reads no further from a connection would not see that request, so
it says every quarter of a second that it is there (`STILL_HERE` in `net.rs`).

A client (`zeta-client`, or the Go one, §2.1) keeps one multiplexed connection per node,
a leader hint per group, a session per keyspace it writes to, and its session
timestamp (R-CONS-6). It follows `NOT_LEADER` redirects, retries what is safe to
retry, and turns change feed pages into subscriptions (R-CDC-1). Which
nodes hold a group it learns from the topology answer, on connecting and
with its list of live nodes (E-0258). Reads
from the client's zone, which the application or `ZETA_ZONE` names, are E-0155.
Without a node there, its region (`ZETA_REGION`) and then the leader's are next
(`pick_node`, `pickNode`). A node it cannot connect to gets no such
read until the next list. Once it has a list, a scan sends all its pages to
the node that got the first, because that node holds the scan's snapshot (E-0152): the client puts
its slot before the server's cursor.

On the server side, three rules say where a request goes (`leads.rs`,
`find` in `request.rs`, R-WIRE-2, E-0256):

1. The node leading its group runs it.
2. Any other node forwards it, once, to the leader that last announced
   itself.
3. A node that does not know the keyspace first asks the meta group's
   leader where it is, with a topology request.

- Leaders announce themselves: each tells every node which groups it
  leads, their terms, which nodes hold them (their voters, except one that
  lost its data and is copying it), and which directory version each group
  has installed.
  It does so when it starts to lead a group, when one of them installs
  keyspaces, when a link to a node comes up, and once a second. Of two
  announcements for a group, the one of the later term counts, for 3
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
- `zeta_proto::request_group` maps each request to its group, for both
  server and client, given a lookup of keyspace groups. Schema changes
  and unknown keyspaces go to the meta group.
- A topology request returns how many groups the node knows, the known leaders, which
  nodes hold each group (as its leader announced), which
  groups the node leads itself, and the largest request it takes. It may
  also name up to 64 keyspaces; the answer gives each one's group as the
  node's directory knows it. The meta group's leader first makes sure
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
| `zeta-core` | Tuple encoding, data model, engine (`Db`: applying entries of the meta group in `db/write.rs`, one operation in `db/ops.rs`, a batch of an ordered group on several cores in `db/batch.rs`, what else ordering needs in `db/order.rs`, shards that change hands in `db/shard.rs`, reads in `db/read.rs`, their filters in `db/filter.rs`, snapshots in `db/snapshot.rs`, change feed entries in `db/changes.rs`, expiry in `db/expiry.rs`, the directory in `db/meta.rs`, the node list in `db/nodes.rs`, the table of placements in `db/placement.rs`, where each kind of key lies in `layout.rs`), the log-structured storage engine (`lsm/`: the engine in `mod.rs`, what readers and writers see in `view.rs`, memtables in `memtable.rs`, runs in `run.rs`, merging in `merge.rs`, `compaction.rs`, `manifest.rs`), reference model, HLC (`hlc.rs`), change feeds and their purge (`feed.rs`), splitting a transaction over groups (`coord.rs`), what runs work on several cores (`workers.rs`, a trait: this crate starts no threads), the one hash map and set that the whole server uses (`map.rs`: a fast hash, the same in every run), the catalog and client sessions, `Vfs` and simulated disk, CRC32C, deterministic PRNG. No async runtime and no direct I/O except through what is handed to it, so it runs under simulation (R-EXEC-3). | — |
| `zeta-proto` | The `.proto` schemas: the published API (`zeta.v1`) and the internal replication commands and node frames (`zeta.internal.v1`); framing; conversions. | zeta-core, prost, bytes |
| `zeta-replica` | One Raft replica as a deterministic state machine: the durable log (`log.rs`), `Replica` (`replica.rs`), which wraps raft-rs and applies committed commands to a `Db`, the `Store` of several groups (`store.rs`), the membership planner (`membership.rs`), the planner for replicas and shards (`placement.rs`, `placement/shards.rs`), which places are best for both by region and zone (`sites.rs`), shards that pass from group to group (`replica/moves.rs`), a group's state on its way to another node (`replica/chunks.rs`) and a write's way to its replica thread and back (`intake.rs`: admission, pacing, the deadline), as futures that need no runtime. `order.rs`, `order/line.rs`, `order/reads.rs` and `order/store.rs` are the order of transactions within and across groups (E-0308, E-0309, E-0312, E-0317), which every group but the meta group has. `Db::begin_order` in zeta-core (`db/order.rs`) serves only it. What a part would write is kept from when it is checked until it is decided (up to 16 MiB in each group, else it is worked out again), and is then stored in one commit with others that are ready. No threads, no clock, no sockets: what needs time is given it. | zeta-core, zeta-proto, raft, prost |
| `zeta-server` | The network shell: client and peer connections on one port, replica threads, the log-writer thread (`logwriter.rs`), storage threads, deadlines, bounded queues, the real-directory `Vfs`. Also the pieces below this table. | zeta-replica, tokio, tikv-jemallocator, tracing, tracing-subscriber, tracing-appender, ureq, serde_json, opentelemetry (with its sdk, otlp and http crates), rustix (Linux: `posix_fadvise`), nix (macOS: `F_RDAHEAD`) |
| `zeta-client` | Rust client, in two layers (E-0231). The API, with calls as builders, and types of its own but for keys and conditions, which are those of `zeta-core`: `lib.rs`, `writes.rs`, `reads.rs`, `batch.rs`, `schema.rs`, `subscribe.rs` (change feeds), `admin.rs`, `types.rs`, `error.rs`. Beneath it `raw`, hidden from the documentation, in the terms of `zeta-core`: the calls in `raw.rs`, connections in `raw/conn.rs`, routing and retries in `raw/route.rs`, sessions in `raw/session.rs`. The server's tests use `raw`. Together: multiplexed requests over one connection per node; redirects and retries (R-API-5); read modes, the session timestamp and, on request, that of each read (R-CONS-3, R-CONS-4, R-CONS-6); change feed subscriptions (R-CDC-1); scans, and reads that need not be strong, from any live node, or those in the client's zone or region (E-0155, E-0233); bulk `batch`, `get_many`, `delete_range` (R-API-8). | zeta-core, zeta-proto, prost, bytes, tokio |
| `zeta-cli` | The `zeta` command: list, remove and admit nodes, evacuate a zone or a region, change the replication factor (R-REPL-4b, R-HA-5, R-HA-1), list and move shards and report what they are used for (R-PART-8, R-OBS-7), change the number of groups (R-PART-5), through any node. Shipped in the server image. | zeta-client, tokio |
| `zeta-bench` | Load generator for W1–W9 (and W7z) against Zeta, Postgres, MariaDB (InnoDB), Redis, TiKV, FoundationDB and ScyllaDB: one module per database behind a `Target` trait (`src/target/`), offering load as a closed loop, or for tests of Zeta alone at a fixed rate (R-PERF-5, E-0306). It counts its TCP connections during a run (on Linux). `zeta-bench report` turns results into tables: the median and range of the rounds. The FoundationDB target is behind the `fdb` feature, because it links `libfdb_c` (`scripts/build-linux.sh` takes it from the server image). | zeta-client, tokio-postgres, mysql_async, redis, tikv-client, scylla, foundationdb (optional), hdrhistogram, serde_json |

Inside `zeta-server`, a request passes through these files in order:

| File | Holds |
|---|---|
| `net.rs` | frames, a connection's task, the links to the other nodes |
| `request.rs` | a client request, from its frame to its response |
| `leads.rs` | which node leads each group, and telling the others |
| `usage.rs` | what the keyspaces are used for and from which regions, and which moves of shards would help |
| `debts.rs` | how far the storage of other nodes is behind, and telling them about this one's |
| `forward.rs` | requests sent on to the group's leader |
| `read.rs` | read modes, the permission a strong read needs, and strong scans on followers |
| `order.rs` | transactions, writes and strong reads: sends each group its part, gathers the answers, and hands out turns |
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
- **What shards are used for** (`usage.rs`, R-OBS-7). The node that runs a request
  counts one in 16 of those it served under the set of keyspaces it names, at most 4,096
  sets in each period of ten minutes, of which it keeps the last and the current one. For a
  report, the meta group's leader asks every member with a `ShardsRequest` for what
  it counted, adds it up, and works out for each keyspace what a move would change, to
  the groups it is used together with and to the one with the least to do. A
  transaction that crosses counts twice in each of its groups, which is about what it
  costs.
  A client that knows its region says so in one of 16 requests, which counts for 16
  (`Usage::count_from`): so no connection has to remember it, and handles with different
  regions can share one. It counts once it was served, by keyspace and region, on the node that
  the client is connected to. What a node near the client could answer does not count, as leading
  the group elsewhere would not help it.
- **Request stages** (`trace.rs`, R-OBS-4, R-OBS-5): each request has a
  timeline in a task-local value, to which whatever runs it adds the time
  spent waiting, so that no function passes it on. A write without a task has
  none: its stages are worked out from its times when it ends. Parts that run side by side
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
- **Zone and region** (`zone.rs`, R-K8S-3): `ZETA_ZONE` and `ZETA_REGION`, or
  the labels of the pod's Kubernetes node, read from the API server at startup.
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

### 3.2 Storage layout and groups

#### Keys in the engine (`layout.rs`)

Everything lives in one ordered byte keyspace (R-PART-1), and every key
starts with a number of four bytes: that of a shard, or that of a group.

- **All that belongs to a shard** lies under its number `ks`. A shard is a
  keyspace, and the number its id.
- **What is a group's own** lies under the group's number `sys`, which is below
  65,536; those of shards are not.

| Entry of a shard | Key | Value |
|---|---|---|
| Record | `ks(u32) · 0u16 · enc(pk) · 0x02` | `StoredRecord`: format byte (1), version, key set, value. A record that expires has format byte 2 and its expiry after the version |
| Unique index entry | `ks · idx_id(u16) · enc(key) · 0x02` | `enc(pk)` |
| Non-unique index entry | `ks · idx_id · enc(key) · 0x02 · enc(pk)` | empty |
| Definition | `ks · 0xFFF0` | `KeyspaceDef`: format byte (5), id, group, term, the group it is moving to now and the one it is to end in, name, indexes, change feed flag. Outside the meta group, written by `InstallCatalog`, and as the shard changes hands (`db/shard.rs`) |
| Change feed entry (R-CDC-1) | `ks · 0xFFF1 · commit_ts(u64 BE) · enc(pk)` | kind: live (0) or deleted (1) |
| Delete marker | `ks · 0xFFF2 · enc(pk)` | commit_ts (u64 BE); purged with its feed entry after the retention |
| Marker purge (R-CDC-5) | `ks · 0xFFF3` | `E` (u64 BE), then the pk of the last entry visited at `E`, if any |
| Size of delete markers | `ks · 0xFFF4 · minute(u64)` | bytes (u64 BE) of the markers with commit timestamps in that minute |
| Expiry (R-API-9, §3.11) | `ks · 0xFFF5 · expiry ms(u64 BE) · enc(pk)` | empty |
| Session (R-API-6, §3.8) | `ks · 0xFFF6 · id(u128 BE)` | the clock of the shard's sessions at its last use (u64 BE) |
| Remembered reply | `ks · 0xFFF7 · id · slot(u16 BE)` | tuple: sequence number, reply kind, outcome or error |
| History (R-PART-8) | `ks · 0xFFF8` | u64 BE: this replica has no history of the shard below this timestamp. Only once it changed hands |

| Entry of a group | Key | Value |
|---|---|---|
| Shard it owns | `sys(u32) · 0u16 · ks(u32)` | the term of its definition (u32 BE) |
| Shard it gave away | `sys · 17u16 · ks(u32)` | the group that got it (u32 BE), in which term (u32 BE), and the keyspace's name |
| Metadata | `sys · 1u16 · name` | e.g. `applied_index`, `last_version`, `catalog_version`, `catalog_installs`; in the meta group also `directory_version` |
| Directory (R-PART-6) | `0 · 11u16 · name`, meta group only | `KeyspaceDef`, which names the group that owns the keyspace |
| Table of nodes (R-REPL-4b) | `0 · 12u16 · slot(u64 BE)`, meta group only | removed flag (one byte), the length of the zone it reported (one byte), the zone, then the region (§3.6) |
| Table of placements (R-PART-7) | `0 · 15u16 · group(u32 BE)`, meta group only | the version of the entry, the latest one the group carried out, how many replicas the group is to have, then those and the ones leaving, each with its id and its node's (§3.6). Under group 0: the table's version, the replication factor, how many groups are in use, and the homes (R-PART-9), each as its group, 0 for the cluster's, and its regions |
| Ordered group (E-0309) | `sys · 16u16 · id(birth u64 BE, nonce u64 BE)` | a transaction that is waiting or remembered (protobuf `OrderRow`); under no id, how far the group has closed and reserved time (`OrderMarks`). The metadata key `ordered` says that the group began to order. What changed last may be only in the replica's memory (§3.2, E-0315) |

Three details make this work:

- The `0x02` after a key means an exact lookup never matches a longer
  key, and a tuple sorts before its extensions. Tuple bounds map to byte
  bounds in `layout::storage_bounds` (prefix semantics, SPEC R-DATA-6).
- Each record stores its own key set. A delete or key-set replacement
  can then remove stale index entries without the client listing them
  (R-DATA-3).
- Change feed entries are a secondary index on commit time (§3.10).

#### Groups own shards

A shard's number says nothing about its group, so that a shard can change
its group without a stored key changing (see "Moving a shard" below). The meta
group gives numbers out one after the other and never again. The definition of
the shard names its group.

A group's state is therefore several stretches of keys: its own, and one for
each shard (`layout::span`). Those of other groups lie between them.

```text
0x0000_0000               the meta group's own: directory, tables
0x0000_0001               group 1's own: applied index, its shards
0x0000_0002               group 2's own
0x0001_0000               shard 65,536, of group 1
0x0001_0001               shard 65,537, of group 2
0x0001_0002               shard 65,538, of group 1
```

- **A snapshot** copies them in this order. The group's list of shards comes
  first, so the receiver knows which shards follow, refuses the data of any
  other, and deletes what it had and the snapshot has not, except a shard that the
  group was given later. It replaces all of them at once, as one run (`Lsm::install_range`).
- **How long old versions are kept** (`Lsm::hold`) is looked up by number:
  a group's shards share its answer.
- **The memtable** has a part for each number, so that groups never wait for
  each other (E-0307).
- **Expired records and old delete markers** are found shard by shard. A
  definition in memory also holds a time before which none of its shard's
  records expires, so that a group with many shards looks only into those that
  may have the next one (§3.11).

A `Db` on its own, as the core and single-group tests open it, is group 0,
and numbers its keyspaces itself.

#### Moving a shard (R-PART-8, E-0321)

Two groups on the same nodes share each node's engine, so the data is
already there. What moves is who may touch it: `Db::give_at` and `Db::take_at`
(`db/shard.rs`) rewrite the definition and the lists of the two groups. Who
does what, and when, is in `replica/moves.rs`:

```mermaid
sequenceDiagram
  participant O as operator
  participant M as meta group
  participant A as group A
  participant B as group B
  O->>M: move shard s to B
  Note over M: log: s is on its way to B
  M->>A: give s to B
  Note over A: take no more requests for s<br/>finish those under way<br/>wait until all replicas have them
  Note over A: log "give s". This decides it
  A->>B: s is yours, all before time P is done
  Note over B: let its own time pass P
  Note over B: log "take s"
  B->>M: s is here
  Note over M: log: B has s
  M-->>O: done
```

- **Each group's part is in its own log,** and what is left to do follows from
  the logs. A new leader of any of the three goes on from there, and messages may be
  lost, repeated or late: each names the **term** of the shard, which rises
  whenever it is given.
- **A gives nothing while anything is open.** No transaction that names the shard
  waits, is remembered as undecided, or could still be refused. If that takes
  more than 250 ms, A opens again and tries a second later. After 3 s it logs that it
  keeps the shard, and the move is over.
- **B begins above P.** All that A answered about the shard, reads included,
  is at or below P, A's clock when it tells B after the give. B logs "take" once it can promise
  that nothing of its own comes at or below that.
- **A replica of B takes the shard only when A's on the same node has given
  it.** Until then it applies no further entry of B, also if A's has yet to
  create it, as when both begin again from their logs. A stops taking requests only
  once all its replicas are within 1,000 entries, and gives only once they have
  everything from before that, so this is short.
- **If A's replica on a node goes on from a snapshot,** it may never carry out the
  give, and what the node has of the shard is not whole. Then B's replica there asks
  for a snapshot of B. If it is elected meanwhile, it serves nothing and hands over to
  another one that has its whole log. While it waits for the snapshot, it takes no entries but
  goes on confirming those it has, as the others may need its vote to commit them.
- **A snapshot of B with a shard that A's replica on the node has yet to give**
  is dropped and asked for again until A's has given it: A's may still run
  transactions that read the shard. If A's replica lags so far that it has yet to
  create the shard, nothing on the node shows that, and the snapshot is installed. A's
  then finds the shard there, or reserved for B's snapshot, when it is to create
  it. It does not, and asks for a snapshot too (`Db::install_catalog_at`).
- **A snapshot replaces only what it holds** and what it says the group gave away. A
  shard that was given to the group later stays.
- **A read takes the catalog and the data as a pair** (`Db::state`), so that a group
  never answers for a shard from data that is older or newer than its ownership.
- **An index created during a move** is reported as done only once the shard's next
  group has it.
- **While a move is pending,** the meta group moves no replica of either group
  (`Directory::busy`).
- **History** may be shorter after a move: what A had already dropped on a node
  is noted with the shard, and older reads are refused.

On three nodes in one process, with a RAM disk and 64 writers on the shard, a move
takes about 6 ms, and the longest any write waited was 8 to 17 ms.

#### To groups on other nodes, and into fewer groups (E-0323)

A move that an operator asks for is a **goal** in the directory
(`KeyspaceDef::goal`), and each move above is one step towards it (`moving`).
`placement::plan_shards` says which steps come next, on the meta group's leader and from the
two tables alone, once `plan_placement` has nothing to do. So a new leader goes on where the last one was, and a step that failed
is taken again.

```mermaid
flowchart LR
  subgraph s1 ["1. give, no copy"]
    A1["group A<br/>nodes 1 2 3"] -->|shard| X1["spare group<br/>nodes 1 2 3"]
  end
  subgraph s2 ["2. replicas move, one at a time"]
    X2["spare group<br/>nodes 1 2 3"] --> Y2["spare group<br/>nodes 3 4 5"]
  end
  subgraph s3 ["3. give, no copy"]
    X3["spare group<br/>nodes 3 4 5"] -->|shard| B3["group B<br/>nodes 3 4 5"]
  end
  s1 --> s2 --> s3
```

- **Spare groups** are those after the last one in use (`Placement::in_use`). If there is none, one
  begins. One carries at a time, with all shards that go the same way; one that
  waits for a node that is down does not count.
- **When fewer groups are to be in use,** the shards of the others get a goal: all of a group the
  same one, the emptiest. Such a group carries its shards itself.
- **Steps start only while all nodes of both groups are up,** and at most 64
  shards are between two groups at once.

#### Groups that begin while the node runs (R-PART-5, E-0323)

The table of placements says which groups there are. `--groups` counts only when a
cluster is founded: a founder keeps it in its `NODE` file, from which the first groups are
created. After that a node opens the groups its replica of the meta group names.

- **`Groups` (`groups.rs`)** holds each group's `Db` and `ReadGate`, in places that are filled
  once and never emptied. All tasks share it, and read it without a lock.
- **Thread 0** looks at the table after each pass, and opens what is new. Each replica
  thread finds the groups that are its own at its next pass (`Store::find_own`).
- **The first replicas found the group together** (`Replica::begin`): each
  writes the same first members to its log, so any majority of them can elect a leader. A
  replica that a node gets later begins empty instead (`assign`).
- **`Placed::founders`** says who they are until the group has carried out its first
  entry in the table.

Each group is a `Db` opened with `Db::open_group` on the shared engine. The data directory
holds `NODE` and, with `--ack memory` after a graceful stop, `CLEAN` beside them.

#### Groups on a node: one log, one engine (`store.rs`, E-0082, E-0084)

A `Store` drives one `Replica` per group. All of them write into one
shared engine, each under numbers of its own, and into one shared log,
group `r` being number `r + 1` there.

```mermaid
flowchart TD
  subgraph STORE["Store (one per node)"]
    R0["Replica: group 0"]
    R1["Replica: group 1"]
    RN["Replica: group n"]
  end
  R0 -->|"Db::open_group:<br/>its own keys and its shards"| EN[("engine: one Lsm")]
  R1 --> EN
  RN --> EN
  R0 -->|"RaftLog::group(r + 1)"| LG[("log: one LogStore")]
  R1 --> LG
  RN --> LG
```

In a cluster of three nodes, the same groups appear on every node; in a
larger one, each group is on as many of them as the replication factor says
(3 by default; `membership::founding_members`, E-0259), and a node keeps an empty
replica object, with id 0, for each group it does not hold. Leaders are spread so that
group `r` of a new cluster is founded preferring the node at place `r mod n` of its `n`
nodes, and later the table of placements says which (§3.6):

```mermaid
flowchart LR
  subgraph N1["node 1"]
    A0["group 0<br/>leader"]
    A1["group 1"]
    A2["group 2"]
  end
  subgraph N2["node 2"]
    B0["group 0"]
    B1["group 1<br/>leader"]
    B2["group 2"]
  end
  subgraph N3["node 3"]
    C0["group 0"]
    C1["group 1"]
    C2["group 2<br/>leader"]
  end
  A0 <-.->|"Raft group 0"| B0
  B0 <-.-> C0
  A1 <-.->|"Raft group 1"| B1
  B1 <-.-> C1
  A2 <-.->|"Raft group 2"| B2
  B2 <-.-> C2
```

A node need not hold a replica of a group (E-0251). Its `Replica` is then an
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
versions of the records. A snapshot of the group must therefore be no older
than what was deleted, or they would hide some of its records (E-0260). The
empty state keeps the index that the group was at (`Db::wiped_at`), and a new
replica asks its leader for a snapshot from there on, by raft-rs's own means
(`pending_request_snapshot`).

Which one a node holds is in the log (`KIND_REPLICA`). Once the log names
one, the arguments the node starts with no longer matter; a place that never
held one takes the id it is next opened with. A node that joins holds only the
meta group at first.

Sharing one engine and one log has consequences the `Store` handles:

- **Freezing the memtable.** The memtable is shared, so the store, not a
  group, decides when to freeze it: when the memtable is full, a group's
  log or applied bytes call for a checkpoint, or a group waits to install
  a snapshot. The freeze records each group's applied index and the last
  log write handed over. Groups may have applied entries that their own
  log does not hold durably yet, so the flush waits for that log write
  before it installs (the freeze rule, E-0295). Once that freeze is
  flushed, each group may compact its log up to its recorded index. To see
  whether a group needs a freeze, the store looks at each in turn and passes
  over one that is at work, at most 20 times in a row.
- **What an ordered group knows of its transactions** (E-0315) stays in the replica's memory. Most of them are over before
  it is worth storing, and until the memtable freezes the log could give it
  again anyway. The replica stores it before a freeze, before it pins a
  snapshot for a follower, and before it pauses to receive one. Of more than
  2048 transactions it stores the oldest at once, so that a freeze never has
  many left to store. The sessions and their replies stay in memory too, but
  the flush stores them (§3.8).
- **One flush for every group.** One log flush job covers every group's
  appends.
- **Snapshots.** A group receiving a snapshot stops applying until it is
  installed; the install is refused if the group wrote meanwhile
  (E-0081). Once fetched, the snapshot waits until the store has flushed
  the group's keys, then goes to Raft. From the check that it can be
  installed until it is, its shards are reserved (`Db::reserve_install`): no
  other group of the node takes one over, puts one of its own snapshot there or
  goes on with one. Entries committed during the pause
  are applied afterwards from the log, unless the snapshot covers them.

In the server, the replica threads' inputs carry their group. Each group
has its own order, leader, read permits and quorum debt (the
storage backlog of the followers its commits wait for, §3.5). All groups
share one pacer, as they share the engine.

#### The meta group (R-PART-6, E-0144)

Group 0 holds the directory and no keyspaces (E-0250): every keyspace's
definition, which names its group, and a version raised by each change (`zeta-core/src/db/meta.rs`).
Other groups keep a catalog: a copy of the definitions of their own
keyspaces.

```mermaid
sequenceDiagram
  participant C as client
  participant M as meta group (group 0) leader
  participant R as leader of group r
  C->>M: create_keyspace
  Note over M: one log entry: Db::define_keyspace_at<br/>picks the group with the fewest keyspaces<br/>raises the directory version
  Note over R: each pass of its replica thread:<br/>is my catalog behind this node's<br/>replica of the directory?
  R->>R: propose InstallCatalog with what differs
  Note over R: catalog now matches the directory version
  M-->>C: answered once the keyspace's group has installed it,<br/>here or as its leader announced
```

- Creating an index works the same way (`define_index_at`).
- A group leader finds what differs with `Db::catalog_behind` and applies
  it with `install_catalog_at`, one install in flight per group. Every
  group records the directory version its catalog matches and how many
  installs it applied.
- The meta group's own catalog stays empty.
- The server routes by its replica of the directory (`Ctx::locate`). It
  holds a request for a keyspace that is in the directory but not yet in
  its group.
- A client caches each keyspace's group, asks a node with a topology
  request on a miss, and learns of a move from `NOT_LEADER` (§1.2).

### 3.3 Write path

Every write is a transaction, a single one a transaction of one operation, and
has a place in the order before it runs (§3.7). A majority of a group's
replicas first agrees on it through the Raft log, and only then is it applied
to the engine. This is one write's life on the leader, within one group:

```mermaid
sequenceDiagram
  participant C as client
  participant N as connection task
  participant T as replica thread
  participant W as log-writer thread
  participant F as followers
  participant E as engine
  C->>N: put
  Note over N: admit and pace the write (intake.rs)<br/>encode it for the log (Body)
  N->>T: input queue
  Note over T: give it a place<br/>gather all there is to log, propose it
  par own disk
    T->>W: append records
    W-->>T: durable, wake the thread
  and followers
    T->>F: append entries
    F-->>T: acknowledge once durable on their disk
  end
  Note over T: durable on a majority: committed
  Note over T: everything before it on its records is decided
  T->>E: run it into the memtable, with others
  T-->>N: its outcome
  N-->>C: response
```

The leader's own disk is one vote in that majority, but the leader does
not wait for it if two followers already have the entry. With
`--ack memory` (E-0185, E-0189), "durable" in the diagram means
"handed to the log writer": the write and fsync follow (point 5).
The numbered points below give the details.

1. **Group commit.** Requests wait in the bounded input queue. The replica
   thread drains all of them, gives each a place, and logs what each group
   has in one entry, or in several of about 1 MiB (`Ordered::take_entries`).
   Each succeeds or fails on its own; a transaction is all or nothing.
   Expired requests are dropped before they get a place (R-API-3).
2. **Encoding off the thread.** Each part is encoded for the log on the
   tokio task that received it (`Body::encoded`); one that came from another
   node is logged as it came. The leader runs its own
   parts as they were, without decoding them (E-0095).
   **No task of its own.** The connection registers itself as the one that waits
   for the answer, and the replica thread puts the answer into the connection's
   queue, where the write has kept a place since it came (`direct.rs`). A task
   takes over as soon as there is more to do: the pacer makes the write wait, the
   group is about to begin or to get another leader, a shard moved, or there is
   no answer after half a second. The task goes on with what was sent
   (`order::attempts`, which also runs all other writes), so what to do then is
   written once.
3. **Logical commands.** A log entry holds the operations and their
   places, not their effects. Every replica runs those on the same record in
   the order of their places, and computes the same results (versions,
   condition failures).
4. **Running.** `Db::run_batch` does all that have nothing to wait for in one
   engine commit, on several cores if they are many (§3.5). The leader takes
   its own committed entries that follow each other as one, up to 256 of the
   ordered group's (`RUN_TOGETHER`), so that there is enough for several cores. The applied index is
   recorded after them, so a crash in between runs them again from the log
   to the same result.
5. **Asynchronous log writes** (E-0048). The replica thread hands each
   ready's records to a `LogWriter` and moves on; raft-rs's async ready
   API tracks what is durable. Messages that acknowledge a write (a
   follower's append responses, votes) wait until it is (with
   `--ack memory`, until it is queued; a vote always waits for the
   fsync). So does all that a group's only voter sends in a term it has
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
6. **Lost entries.** A new leader's log may lack what the one before it had
   proposed. A write in a session is sent again, and the session keeps it from
   running twice (§3.8). One without a session whose group changes its leader
   ends with an unknown outcome, as nobody can say whether it was logged.

The meta group has no order. A change of the schema, of nodes or of
placements is a command of its own (`Replica::propose`), keyed by log index and
term. If another term's entry ends up at that index, it was lost, and whoever
asked gets `NOT_LEADER`: not executed, and safe to retry. Each tick also fails
those of an earlier term whose index the log no longer reaches, or holds another
term's entry at (`drop_lost`, E-0146).

#### Replica threads (R-PERF-4, E-0103)

A replica thread is the loop that drives the groups assigned to it. A
node runs one per core (`available_parallelism`, which follows a
container's CPU quota), but no more than 8, or than the groups it founded its
cluster with if those are more. Group `r` is
driven by thread `r mod n`, with that thread's input queue. For example,
with 2 threads and 4 groups:

```mermaid
flowchart LR
  subgraph T0["replica thread 0 (also maintains the store)"]
    R0["group 0"]
    R2["group 2"]
  end
  subgraph T1["replica thread 1"]
    R1["group 1"]
    R3["group 3"]
  end
  T0 -->|"build and commit writes,<br/>each group on its own"| EN[("shared engine")]
  T1 --> EN
```

One pass of a thread: drain its inputs, propose what each group has to
log, tick and step Raft, run `handle_ready` per group, apply the
store's freeze rule, then route the output (messages to peer queues,
results and read permits to waiting requests).

- Each group sits behind a lock in the `Store`. A group's writes are built
  outside the engine's write lock, which is held only to commit them
  (`Lsm::write_disjoint`): groups own disjoint keys, and each is applied
  by one thread.
- Thread 0 alone maintains the store (freezes and checkpoints), every
  5 ms or when the memtable is full. Whether there is anything to do, and
  what a flush made durable, it handles by locking one group at a time; to
  see whether there is, it passes over groups at work, 20 times at most.
  Only the freeze itself locks every group: none applies meanwhile, so the
  applied indexes it records are exact. Locking them all takes until each
  has ended its pass, but once they are locked it waits for no disk: the
  flush waits for the log instead (E-0295).
- Each thread publishes the quorum debt of the groups it leads in its own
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
log is also kept for what followers still need, unless the group's part of it
exceeds 1 GiB, or the node's whole log does and the group keeps its oldest
segment.
A checkpoint only freezes the memtable; a storage thread flushes it
(§3.5), so apply never waits for it. (It used to wait about 190 ms, with
redb: E-0037.)

#### Snapshots (E-0077)

A leader sends a snapshot when a follower needs entries that were
compacted away. The Raft message carries no data; the follower fetches
the group's keys in chunks.

```mermaid
sequenceDiagram
  participant L as leader
  participant F as follower
  Note over L: pin a read view at its applied index
  L->>F: Raft MsgSnapshot (index, term, no data)
  Note over F: held back from Raft
  F->>L: SnapshotFetch (index, after = none, window 1)
  L->>F: SnapshotChunk (entries, last key)
  Note over F: check it, write it into new runs
  F->>L: SnapshotFetch (after = last key, window 2)
  L->>F: SnapshotChunk
  L->>F: SnapshotChunk
  Note over L,F: up to 16 on their way at once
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
  replica thread, at most 8 chunks per tick; what is past that waits for
  the next tick.
- **Flow control** (`replica/chunks.rs`). The follower says after each chunk up to
  where it has the state and how many may be on their way: one at first, one
  more with each that arrives, 16 at most. The leader keeps sending up to that many, so a
  round trip of up to two ticks slows a transfer down by nothing. The groups of a node that send
  to another node share 32 on their way to it, but each may have one.
  - **One after another.** A group begins to send to a node only once each of the others that
    do may have more than one chunk on its way (`Links`). If a hundred began at once on a slow
    link, their first chunks alone would take longer than a follower waits, and be sent
    again and again.
  - **Slow links.** The follower measures how long chunks take. If one takes more than two ticks
    longer than the fastest did, they queue, and it lets half as many be on
    their way. So few chunks are ahead of heartbeats, which take the
    same connection.
  - **Loss.** If a chunk is missing, or none comes for 5 ticks and twice as long as the last one
    took, the follower asks again from where it is, in the latter case for one at a time again.
    It waits twice as long each time, 50 ticks at most, gives up after 3 tries, and the leader
    sends the Raft message again. A chunk that is malformed or answered `gone` ends the
    fetch.
  - **On a link,** chunks have a queue of their own, and go once nothing else is queued,
    or one with each write of other messages (`next_to_send` in `net.rs`).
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
| strong (R-CONS-1) | the leader, under a lease or after a ReadIndex round | a timestamp after every transaction that a client may know of: the leader's clock or later, or a little earlier if it would otherwise have to wait (below) |
| session (R-CONS-3) | any replica whose resolved timestamp is at or after the session's timestamp | the replica's resolved timestamp |
| bounded | any replica whose resolved timestamp is within the staleness bound by the node's clock | the replica's resolved timestamp |
| as of | any replica that has resolved the timestamp and still keeps its history | the given timestamp |

The read runs on the request's own task, concurrently with everything
else. Index scans read the index entries in order, then fetch each
record by primary key from the same snapshot. Records whose value lies in a blob
file wait until up to 64 of them, or as many as the page may hold, are looked up
(`Batch` in `db/read.rs`). Then the processor loads their values, which lie
anywhere in memory, many at once rather than one after another (E-0341).
A scan encodes each record into the answer from where the engine holds it
(`At::scan_each`, `ScanItems` in `zeta-proto`), rather than building a `Record` and a
message from it first.

**Filters** (`db/filter.rs`, R-API-12) compare encoded keys with encoded bounds, so
nothing is decoded. A scan by an index decides those on the primary key before it
looks a record up, and the others from the start of the record, which has all its
keys. A primary-key scan asks before a value that lies in a blob file is read
(`ReadView::scan_wanted`). What is passed over while records wait in a `Batch` counts
only after them, or a page could end at one of them and the next would pass over
the same ones again.

A read that needs the disk does not hold up the thread it came to, which has
other requests to serve (`request.rs`, `from_disk`). It runs there first, with
file reads that fail rather than wait (`vfs::without_waiting`; on Linux
`preadv2` with `RWF_NOWAIT`, so what the page cache has is read in place). If one
failed, it runs again, on the same snapshot, on one of up to 64 threads that may
wait (`MAX_DISK_READS`). For a `get_many`, up to 16 of them each take the next
record that none has begun, and the answer ends where reading them in turn would
have ended it. The
engine knows nothing of this. Other systems cannot tell what is in memory, so
there every read of a file goes to those threads. On a Linux file system without
`RWF_NOWAIT`, such as a container's own overlay, reads wait where they are. So do the few lookups of a group's own
state before a read, such as how far it has applied its log.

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
  pass, the replica thread publishes, for a group it leads under a lease
  (R-HA-2a, E-0036): when the lease ends on a real-time clock (one tick
  short), the commit index of the lease's term, and its applied index. A
  read that finds the lease open and that index applied runs at once, and
  keeps its result only if the lease still holds afterwards.
- The replica closes the gate before a leadership transfer sends
  anything, and whenever it stops leading.
- **The permit.** Failing the gate, the read asks the replica thread for a
  permit. With a lease, it is granted as soon as the state machine has
  applied up to the current commit index. Without one, the read waits for
  a ReadIndex round.
- **What is before it in the order** (`order/reads.rs`). The read takes a
  timestamp, and waits for the transactions on its records that are
  not decided and may have a place at or before that. Usually there are
  none, and it finds that out without the replica thread, from a table that
  it shares with it. A scan, or a read through a unique index, does so only
  while no transaction of the group is open at all. It then reads as of the
  timestamp (`Db::as_of`).
  If it would have to wait, it takes an earlier timestamp once, as soon as this
  replica has applied all that was committed when the read came (`Group::earlier`,
  `Replica::may_read`): just before the first transaction still open, but not before
  the last place in the committed log. In a group with writes of its own only, nothing is left to
  wait for then. "Applied here" would not do in place of "committed", as a
  follower can apply an entry, and show it, before the leader does.
  Only the meta group reads its latest state.

#### Strong scans on followers (R-HA-7)

A replica that does not lead serves strong scans too (`follow` in
`read.rs`):

```mermaid
sequenceDiagram
  participant C as Client
  participant F as Follower
  participant L as Leader
  C->>F: strong scan
  F->>L: read_point
  Note over L: takes a timestamp, as for<br/>a strong read of the whole group
  L->>F: timestamp, and the index it has applied
  Note over F: waits until its replica has applied<br/>that much and decided all before the<br/>timestamp (Replica::caught_up)
  F->>C: its own state as of the timestamp
```

The index is the log entry whose transactions the leader last let run
(`Reads::index`), raised before they stop counting as open, and any other
command's, such as one by which a shard leaves. The leader logs outcomes
at each tick only, so a read point makes it log those it still has
(`Group::tell`): the follower would wait for them. A follower that takes more
than two ticks beyond the time that the leader's answer took, whose history begins later, or that gets no answer in an
election timeout sends the scan to the leader, and goes on doing so until it
has applied what it missed (`GroupStatus::missed`). A later page asks nobody if the replica has resolved the cursor's
timestamp. `zeta_follower_scans_total` counts both kinds of pages.

#### Reads in other modes (R-CONS-3, E-0139)

A read in session, bounded or as of mode runs on whichever node gets it,
without forwarding first (`fresh` in the server).

```mermaid
flowchart TD
  R["session, bounded or as_of read<br/>arrives at any node"] --> BAD{"session or as_of timestamp<br/>more than 2 x MAX_CLOCK_JUMP_MS<br/>ahead of this node's clock?"}
  BAD -->|"yes"| INV["refused as invalid (E-0145)"]
  BAD -->|"no"| OK{"can this replica serve it?<br/>resolved far enough,<br/>history long enough"}
  OK -->|"yes"| READ["read at the mode's timestamp"]
  OK -->|"no"| LDR["redirect or forward to the leader<br/>(a scan: as a strong one, above)"]
  LDR --> L1["session, bounded:<br/>served as a strong read"]
  LDR --> L2["as_of: waits until resolved"]
```

- A follower never waits, but for a scan.
- The request's `read` field carries the mode. Every response carries the
  timestamp it was served at (`ts`): a read's is the one it read at, a
  transaction's its place.
- The client keeps the highest timestamp it has seen, over all groups, as
  its session timestamp. It sends scans and non-strong reads to the nodes
  holding the group in turn
  and follows redirects as for any request.
- `MAX_CLOCK_JUMP_MS` is 500 (`hlc.rs`).

#### Reading at a timestamp (R-CONS-3, E-0127)

`Db::at(ts)` gives the group as of `ts`, with `get`, `get_by` and `scan`.
It takes one view and checks `ts` against two bounds read in it:

```text
      SnapshotExpired          readable at any ts               NotResolved
  <--------------------|=================================|-------------------->
                 history floor                    resolved timestamp      time
```

- **Resolved timestamp**: the time up to which the log says that nothing new
  will be logged, or just below the first undecided transaction. Above it
  the read fails with `NotResolved`, an error that stays between nodes;
  the server pauses and retries within the deadline.
- **History floor**: the engine's history horizon (§3.5), or the group's
  resolved timestamp if earlier (the engine's horizon follows its
  busiest group), and never below the commit timestamp of the last
  installed snapshot (meta key `history_floor`, written by the install).
  Below it the read fails with `SnapshotExpired`. A flush or merge keeps of
  each ordered group what is needed from its resolved timestamp on, however far
  the horizon is past it (`Lsm::hold`): the group has run transactions above that
  already, and those that are still undecided need what was there before.
- Every commit stores its commit timestamp, with or without a log index.

#### Paged scans (R-CONS-2, E-0128, E-0152)

A scan cursor holds the commit timestamp of the first page's state, then
the last storage key visited. The first page is a strong read of the whole
keyspace. Each later page reads at the cursor's timestamp, so writes
between pages never show. The engine holds the scan's snapshot while its
pages keep coming (`Lsm::pin`: 60 s past each page, an hour at most, both settings, at
most 4096 per node). A client sends all of a scan's pages to one node (§1.2). An old cursor fails with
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
  FM -->|"flush: values of 512 B or more, by default"| BLOB[("blob file<br/>one per flush")]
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
- Each group has its own part of the memtable, so groups commit at once. A
  part is four B-trees, each with its own lock, and a hash of the key says
  in which one it is, so several cores can write one large commit (below).
  A scan merges the four. A key starts with its group's number, so the
  parts in order hold all keys in order, and the memtable freezes and is
  flushed as one. A commit takes its sequence number while it holds its
  part's locks, once the filter has its keys, so a reader that sees the
  number finds all of the commit (E-0311). A batch of an ordered group is
  different (below). Freezing the memtable, and
  installing a group's snapshot until its manifest is on disk, keep every
  group from committing meanwhile.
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

#### A batch of an ordered group (E-0314)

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
  cores. Transactions that touch the same record or unique key run one
  after another on one core. Replies are put in their slots once all have
  run, in order.
- **Which unique keys a transaction replaces is known only once its records
  are read.** If one of those is touched by something already in the batch,
  it waits for the next one. If nobody holds the unique keys that it names, it is
  told so and does not look them up again (`Job::unheld`).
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
  succeeded and at which place, but for the first group of a transaction sent in
  a session, which puts together the reply to keep and so hears everything
  (E-0320). Each sends its full results to the node the
  client asked, where they are gathered (`zeta-server/src/order.rs`), and the
  request wakes once all are there. One task wakes requests that have to ask
  again or whose deadline has passed, and all of them when a group gets another
  leader, so none needs a timer of its own.
- A batch takes no more transactions once their values come to 4 MiB, and a
  core keeps at most 4 MiB of what undecided ones would write; the rest is
  worked out again. Operations that rewrite a record without carrying its
  value, such as adding an index key, are not counted.
- Fewer than 32 transactions run on the replica thread alone.

#### Versions and the history horizon (MVCC, R-STOR-4, E-0124)

- A commit carries its commit timestamp (`Db` passes its group's,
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
- Group snapshots carry each key's commit timestamp, and an
  install writes keys at them; a key it deletes takes the timestamp of the
  version it hides (E-0125), or the snapshot's if that is lower: a replica of
  an ordered group may have run transactions that the snapshot does not have,
  and runs them again. In ordered groups they carry every version above
  the group's own timestamp too (E-0309), and a deletion at that one if the key
  had none by then.
- A batch with no operations, which only records a new leader's empty
  entries as applied, keeps the commit timestamp.

#### Runs and blob files

- A run is blocks with a CRC each, then a block index and a bloom filter,
  which stay in memory, then a footer. The footer names the format, 5, and
  runs of any other are refused. The filter has 10 bits per key, and the
  7 that a key sets are all in one cache line, so to ask it waits for memory
  once (E-0329). They follow from the key's XXH3 hash, which has to stay the
  same as files depend on it. A block holds
  at most 4 KiB, unless one entry is larger: an entry that would overflow
  a block starts the next, and one larger than 4 KiB has a block of its
  own. Each block starts on a 4 KiB boundary of its file, zeros filling
  the gap, so reading a block of 4 KiB or less reads one page, not two
  (E-0176). No CRC covers the padding, and no read parses it; it counts
  in a run's size, where output runs are cut.
- Run and blob files are opened with a hint that they are read at random
  (`File::advise_random`, E-0177): on Linux the server's `Vfs` passes
  `POSIX_FADV_RANDOM`, and on macOS turns readahead off with
  `F_RDAHEAD`, so the kernel does not read ahead of a cursor's reads of
  neighbouring blocks, which it takes for sequential. Readers read ahead
  themselves, as far as they need. The Raft log keeps the kernel's
  readahead; the simulator ignores the hint.
- A run's block index is searched by 16-byte heads of the blocks' first
  keys after the prefix they all share, kept side by side in memory;
  whole keys are compared only when heads are equal (E-0171). A block
  is searched the same way, by 4-byte heads of its keys after the prefix they
  share (E-0173).
- A block is used as it lies in the file (E-0330): first the heads, then where each
  entry ends, how long its key is and its timestamp, each in an array of its
  own, then the prefix that all keys share, once, and then the rest of each key
  with its value. Timestamps are differences from the block's lowest, in as few
  bytes as those need. Reading a block takes one check of its checksum and of
  each entry's place, and builds nothing. As a key is not in one piece, a cursor
  puts together the one it is on.
- The block cache is first in, first out, split by hash into up to 128
  shards of at least 4 MiB, each behind its own mutex (E-0168): 64 for
  the default 256 MiB. A block larger than a shard is not cached.
  Each entry counts 64 bytes more, for its places in the map and the queue.
  Entries are kept by file: once a merge has replaced a run or a blob file and
  the last reader of it is done, all that is cached of it goes at once
  (`OpenFile`, E-0342).
- Runs are written in 1 MiB chunks and synced every 8 MiB, so a flush or
  merge never leaves a burst of dirty pages for the Raft log's fsyncs to
  wait behind (E-0049).
- Values of 512 bytes or more (`--large-value-size`) go to a blob file at flush, one per flush,
  written in key order and synced like runs, before the runs that point to
  them (E-0102). A run entry of kind 3 holds what stays of the value, then a
  24-byte pointer: blob file number, offset, length, CRC32C of the rest. Of a
  record only its value goes to the blob file: its version, index keys and
  expiry stay (`Head`). `get_start_with` reads those alone. Writes use it, unless
  they need the old value: `Add`, `SetTtl`, `AddKeys`, `RemoveKeys` and a
  `ValueIs` condition. Readers get a value in its two parts (`Parts`).
- Compaction copies pointers and what lies beside them only, so after random writes neighbouring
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
  each further miss, up to 64 blocks or 256 KiB in one read. Merges read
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
- Write pacing starts at 12 runs in level 0, gently; at 36, writers stall
  and compact.

#### Background work

- Flushes and compactions run on the server's three `zeta-storage`
  threads, or in the simulator at random moments. A replica thread does
  them only when it has to make room (below).
- They stop when the last replica thread has ended, so they still work
  while any thread hands its groups off.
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

- The leader asks a `Pacer` whether a write may go ahead, given the node's
  storage debt (memtables, level-0 runs and, with `--ack memory`,
  the log's lag behind its fsyncs). If not, the write takes a place in line and
  waits on a request task, for at most half the time left before its deadline.
  One that would wait longer is answered `Overloaded` at once and takes no
  place. A transaction across groups is paced once, as one that the first of
  its groups led by the node that coordinates it takes, before any group
  hears of it.
- A place is counted in bytes, not in time: a turn comes when all bytes before it
  have gone ahead. A waiting write asks again when its turn should have come, and
  at least every 100 ms. So those in line slow down as storage falls further
  behind and go at once when it has caught up. One whose turn has not come when
  half of its time is over gives its place up and is answered `Overloaded`.
- The debt's `pressure` is 0 while storage keeps up and 1 at the hard limit,
  where writes stop. It is the worst of three: memtables from the first full one to
  one more than may be frozen; level-0 runs from 12, where a compaction is due, to 36,
  with the memtables that will become runs; and the log from 512 batches
  ahead of its fsyncs, half the writer's queue, to all of it (E-0188; the
  highest lag over the last 100-200 ms, as each fsync makes it jump). The
  memtable being written counts by how full it is, so that the pressure rises evenly.
- Above 0, writes go ahead at the average rate of the last ten seconds, times
  (1 - pressure) / pressure, never below 1 MiB/s (E-0345). So a steady load is slowed only
  from about 0.5 on, where the debt settles when writes keep coming faster than
  storage absorbs them, and nobody has to know how fast that is. Writes may go
  100 ms ahead of that rate, so that those which come together do not wait for each other.
- The pacer takes the time as an argument, so it is deterministic
  (E-0071). The code around it, from admission to the answer or the
  deadline, asks a `Shell` for the time, the timers and the queue: the
  server's is its `Ctx`, and the simulator has its own (E-0304).
- Every connection shares the pacer, but no write waits for another in it
  (E-0292): a write reads the recent rate and takes its place with atomic
  operations. A lock guards only measuring that rate, about once in
  100 ms, and a write that finds it taken goes by the rate as it is.
- In the simulation this holds the debt below the hard limits with up to 720 MB/s
  of writes on a disk of 1 GB/s, but for less than 0.1 s in a minute. While level 0
  is merged, the slowest second takes about a tenth of the average.
- A write waiting in the pacer holds its bytes of the node's queued-bytes
  budget (section 5) but no place in the input queue, so its body counts
  against memory while reads still get in.
- **Quorum debt** (`debts.rs`). A node's groups share its storage, so each
  node reports its debt once for all of them, every heartbeat interval (200 ms),
  to the nodes that lead a group it holds (`NodeDebt`, E-0294). A commit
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
  crash or a failure inside a commit leaves two manifests. A bad checksum on
  the newest is a torn write only then, and corruption otherwise.
- If a commit fails part way, the engine makes nothing more durable until
  it is reopened. The new manifest may be the live one by then, so the files it
  names stay.
- An engine that opens and finds two manifests writes and syncs the newest again
  (`Manifest::settle`) before it removes the other: it may have read what never
  reached the disk.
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
  and vote are not durable: then they wait for it. Only a group's sole voter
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
  again once the log is durable, if every group has recovered. Until
  then `/readyz` reports the node not ready, so a rolling restart waits.
- The ten-timeout fallback lets a group most of whose nodes stopped
  uncleanly elect a leader. It cannot tell such a group from one whose
  node holding the forgotten entries is merely down, so a forgetful node
  plus a node down, stalled or cut off at once (a majority of three) can
  lose writes. A
  safe wait instead could stall a group for good, when that node never
  returns or the forgotten entries changed the members (E-0189).

#### Node identity

Peers are configured by slot (`--id`, `--peers`, or derived from the
StatefulSet). A replica id is the slot in its low 16 bits plus an
incarnation above them, recorded in the data directory's `NODE` file
(R-REPL-4a), with what a founder founded the cluster with: its slots,
the replication factor and how many groups. It is the first id of the node's replicas; from then on each
group's log says which one it holds (E-0251). Connections, addresses and leader hints are keyed by slot,
so every replica of a slot is reached at its address. Raft messages for
another replica of this node's own slot are dropped.

Each peer connection opens with a hello frame, sent as soon as it is
connected, which tells it from a client's. A node that is still starting closes
the link then, and the sender dials again. A message for a group that the node
has not opened yet is dropped, and Raft sends it again.

#### Starting with empty data

A node with no data must decide whether to found a cluster or join one.
It binds its listener first, then asks every peer.

```mermaid
flowchart TD
  S["node starts with empty data"] --> B["bind the listener"]
  B --> P["probe every peer<br/>(a probe, one exchange<br/>on a connection of its own)"]
  P --> Q{"answers?"}
  Q -->|"all answer empty or founding, with<br/>the same slots, factor and groups"| F["record that it is a founder, and of what"]
  F --> E["wait until every founder has recorded it"]
  E --> C["create its groups, each with its first<br/>members, of incarnation 0"]
  Q -->|"one answers formed"| J["join: random incarnation, no voters"]
  Q -->|"not yet"| P
  J --> A["probe its peers once a second with its id and address,<br/>until it is its slot's only member<br/>in the meta group, and no group counts<br/>on a replica it lost"]
```

While deciding, a node answers probes itself, so nodes starting together
decide together. One whose settings name no number of groups founds a cluster with one for
each founder, or with what a founder has recorded. One that joins opens the meta group,
and learns of the others from it.

#### Joining (R-REPL-4)

- A joining node's probes carry its id and address (`announce` in the
  server). Each receiver records the slot's newest id, and connects to an
  address it did not start with (a grown cluster), or to the new one when such
  a node comes back under another.
- Once a tick, each replica thread runs
  `zeta_replica::membership::plan_member_change` (shared with the
  simulator) for the meta group, if it leads that, and proposes at most one
  change. The other groups follow the table of placements instead:
  1. add an announced replica (an announcement counts for 5 s) as a learner;
  2. once a learner holds some of the log and is within 64 entries of the
     leader's last index, swap it for the voter of its slot that the leader no
     longer hears from, or promote it if too few nodes vote: up to five do, the
     best placed first (`Sites`);
  3. remove a voter the leader no longer hears from, if another voter of
     its slot is active;
  4. have a learner in a better region or zone change places with a voter, while
     all are up (`MemberChange::Exchange`).
- On opening its log, a replica takes each membership change that another one
  follows as committed (`RaftLog::followed_conf_change`): the commit index that
  said so is written after the entries, and a power loss may have torn it off
  (E-0269). While a replica that is paused has yet to apply a committed change
  (`Replica::members_outdated`), it does not campaign or change members, but votes.
- The status page lists each group's voters and learners.

#### The table of placements (R-PART-7, E-0262)

The meta group holds which replicas each other group is to have
(`zeta_core::db::placement`, `Db::placement`). It changes only through a
`PlacementChange` log command, which its leader proposes
(`Replica::propose_placement`) and which does nothing if the table changed since
it was planned. Its log index is the table's new version, and part of the ids it
gives new replicas: `slot | index << 16`.

Each change of a group's members carries the version of the placement it follows
(`propose_conf_change`), in the context of the Raft entry. (The meta group's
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
  T["table of placements<br/>(meta group)"]
  L["group's leader<br/>plan_move"]
  N["each node<br/>plan_replica"]
  M["meta group's leader<br/>plan_placement"]
  T -->|"replicas to have"| L
  T -->|"replicas named"| N
  L -->|"the version carried out"| M
  M -->|"PlacementChange"| T
```

- **A node** takes up the replica that the table gives it, empty, and deletes the
  one it has once the table no longer names it.
- **A group's leader** adds the replicas its members lack, one at a time, as
  learners, passing over nodes that are down. Once one is caught up, it swaps it
  for a voter that is to go (`MemberChange::Swap`), or promotes it if none is; once
  all wanted ones vote, it removes the others. If it is itself to go, it hands over
  first. Then it records the
  version, if no change did, and reports the version as carried out
  (`carried`) when that cannot be undone any more.
- **The meta group's leader** proposes at most one change of the table at a time:
  the first that applies of the rules in `plan_placement`. It records that a group
  carried out its entry, which drops the replicas that were leaving; replaces those
  whose node was removed or lost its data, and new ones whose node was lost, within
  a move by one that was leaving if possible (E-0265); brings groups to the replication factor;
  lets a group begin that is to be in use, once enough nodes are up for all its replicas; and
  then evens out regions, zones, replicas per node, and preferred leaders. Before all
  that, it names a group's replicas in the order of its home
  (`Placement::rank`), so nodes only follow the order in the table.
- **Which place is better** (`Sites::crowd`) is the same question for a new replica,
  for one to give up, for a move and for the meta group's votes. In this order: a
  region with room left, which is `(factor - 1) / 2` replicas; one earlier in the
  group's home; a zone with fewer of the group's replicas. A move for balance has to
  better the region, or else the zones, or else the nodes' load, and worsen none
  before it. So moves come to an end. Votes move by
  `MemberChange::Exchange`: a learner and a voter change places through a joint
  configuration.

`follow` runs the first two, one step per group and tick. When a replica of group
`r` moves from node 1 to node 4:

```mermaid
sequenceDiagram
  participant M as meta group's leader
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
meta group's leader waits for two election timeouts after its election, so that
it has heard from every node that is up. It founds the table with what the
founders created (`first_placement`) before it lets any other node join. The replication factor and
the number of groups in use and the homes are in the table
too: a `nodes` request with `REPLICATE`, `GROUPS` or `HOME` changes them, and the planner does the rest. A node
counts as lost, so that a replica only just placed there goes elsewhere, after
60 s without a sign of it (`LOST_AFTER`).

#### Leader placement and hand-off (R-PART-3, R-HA-4)

- **The order** (`placement::leaders`): a group's voters as the table of
  placements names them. The meta group has no entry there, so its voters
  go by where the table of nodes says they are. A group
  that is not in a table yet starts at the node at place `r mod n`
  (`membership::preferred_leaders`).
- **Handing over** (`Store::balance`, called on every pass of a replica thread, looks
  once a tick). A leader of three election timeouts hands over to the first voter
  before it on that list that `can_take_over`: it answered lately, and has what the log
  held at the heartbeat before the last. Nodes announce the version of
  their table of placements each second (`Leads.table`), and none hands a group to one
  whose table is newer.
- **After a transfer that failed** the leader may grant itself no lease in its term. It
  has itself elected for a new one (`renew_term`, with the message that
  starts a transfer, sent to itself). No other transfer starts for three election
  timeouts (`rests`), but for that of a node that stops.
- A node that is stopping hands off in the same order (`hand_off`), or to the voter
  that has most of the log if none can take over at once, retrying until
  it leads nothing. A stopped node closes incoming peer connections, so
  peers reconnect to whatever replaces it.

#### Removing and admitting nodes (R-REPL-4b, E-0150)

The meta group holds a table of nodes (`NODES_INDEX`,
`zeta_core::db::nodes`): by slot, whether the node was removed, its zone
and its region. Each `Db` caches it. It changes only through a `NodeChange` log
command, proposed for a client's `nodes` request or for a node's
report of where it runs (`report_location`, every 10 s until the table has it).

This is a slot's life in that table:

```mermaid
stateDiagram-v2
  direction LR
  [*] --> Member: founded or joined
  Member --> Leaving: zeta nodes remove, zeta zone evacuate<br/>or zeta region evacuate
  Leaving --> Member: zeta nodes admit
  Leaving --> Out: no group has a replica on it, the meta group included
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
  clears its own flag each election timeout). The planner
  and the removal check use this. A hand-over asks for more: an answer within two
  heartbeats (`can_take_over`).
- **Checking a removal.** When the meta group's leader takes a removal, it
  checks it against its members: most of the nodes left must be live, and
  most of those that vote there. The leader takes one removal at a
  time. The other groups need no check: each moves its replicas elsewhere
  first, and one that cannot keeps the node.
- **Taking a node out.** The table only says that the node is removed. Once the
  table of placements has no replica on it either (`Db::nodes_out`), the meta
  group's leader removes it from the meta group, while a live majority of the
  voters stays; then it is out. A new replica placed on a removed node is refused
  when the change applies, as the two may cross. A leader on such a node transfers its leadership
  first.
- **Listing.** Only a leader knows which members are live, so a node that
  does not lead the meta group forwards a `nodes` listing to its leader.
  Every node reports itself live.
- **Learning of it.** A node cannot know by itself that the meta group is rid of
  it, since it gets no more of its log. So every node asks its peers on start and
  every 10 s, and every second once its own table says that no group is on it
  (`check_removed`), those it learned of later included. Only the meta group's
  leader answers `removed`, after a strong read (`Ctx::is_gone`, E-0268).
  Only the mark keeps a node from starting, never its own table. The node
  first falls silent, then writes `REMOVED`. So no data that counts is ever on
  a node that will not start on it. Until then admitting it changes only the
  table. A node that joined and is admitted just after it left the meta group
  announces itself and is added again under its id; a founder does not
  announce itself, so it is out.

#### Commit timestamps (R-TXN-10, E-0123, E-0130)

Each node has one hybrid logical clock (HLC), driven by the wall clock in
the server and by simulated time in the simulator.

- **A transaction's** is its place in the order (§3.7). A group's resolved
  timestamp follows what its log says about how far the order is closed; an
  idle group logs that every second, or every 200 ms on demand (below).
  Expired records and old delete markers are deleted as it moves up.
- **The meta group** has no order. Its leader stamps each entry it proposes
  (`Command.ts`). Every replica commits it at the stamp, or one above the last
  commit if that is higher, and moves its own clock up to it.
- **An idle meta group.** A leader whose last commit is more than a second behind
  its clock, with nothing in flight, proposes an `Advance` entry, which
  commits nothing but its timestamp, at most once a second. An idle
  group's resolved timestamp then trails the clock by a second or so on
  every replica.
- **On demand** (E-0154). For 10 s after the leader's server last served a
  session or bounded read as a strong one for lack of freshness, or gave a
  follower a read point for one,
  (`GroupStatus::stale_reads_at`), the driver sets `Replica::want_fresh`,
  and the leader closes the order every 200 ms instead.

### 3.7 Transactions

The leaders of all groups but the meta group agree on one order of all
transactions, and each runs its part of them in that order (R-TXN-6). Nothing
is locked, and nothing is undone. A single write is a transaction of one
operation. The rules are in `zeta-replica/src/order.rs`, which does no I/O and
knows no Raft: `order/line.rs` has who waits for whom, `order/reads.rs` the
times given out and what reads wait for, and `order/store.rs` connects it to
the engine. `zeta-server/src/order.rs` is the side of whoever asks.

```mermaid
sequenceDiagram
  participant CL as client
  participant C as coordinator node
  participant A as leader of group A
  participant B as leader of group B
  CL->>C: txn
  Note over C: coord::split cuts it by group
  C->>A: Part
  C->>B: Part
  Note over A,B: each reserves a time
  A->>B: Reserved 100
  B->>A: Reserved 104
  Note over A,B: the highest is its place: 104
  Note over A,B: each logs its part with the place
  Note over A,B: each tries it once all before it<br/>on its records is decided
  A->>B: yes
  B->>A: yes
  A->>C: Answer
  B->>C: Answer
  C-->>CL: committed
  Note over A,B: each does it; outcomes are logged later, many at once
```

- **Who coordinates.** Any node can. A client sends a transaction to the leader of the first
  group it names, or, if it knows its region, to that of the first group led in it
  (`near_leader` in `raw/route.rs`, `nearLeader` in `route.go`). It learns the regions of the
  leaders from the list of nodes, which it reads every 10 s while it needs it, and with it
  where the keyspaces are that its transactions named so far. Until a keyspace was looked up
  so, and after a failure at the near leader, the first group's coordinates.
- **Within one group** the leader gives the place by itself, and the part runs
  as soon as its log entry is committed. One consensus round (R-TXN-3). It
  takes the same way as any other. But a part is entered in the tables of
  what waits, in the leader and in the queue, only if it has to wait, and
  hardly any of these does.
- **When a group begins.** The first leader of a group logs `Order(begin)`
  before anything else, and the group takes keyspaces only after that
  (`install_catalogs` in `driver.rs`). The meta group never does.
- **Times.** The low bits of each time that a group gives out are its number
  (`GROUP_BITS`), so no two are the same. A leader gives out times only up to
  one that its log has reserved, at most 500 ms ahead (`reserve_ms`) and no
  further than an election takes. One that hands over its group first logs
  how far it got (`Group::hand_over`), so that the next begins there. Otherwise
  the clock of the next one would run ahead, and what a replica has resolved
  would look fresher than it is.
- **Order in the log.** A part is held back while another on one of its records
  may still get an earlier place. So replicas, which see only the log, can
  run each record's transactions as they come.
- **Running.** `Db::run_batch` tries and does many at once (§3.5). What a part
  would do is kept until it is decided.
- **Sending again.** The coordinator sends a part again every 500 ms, and as
  soon as a group has another leader. Each copy says how long the client still
  waits, and a replica thread that gets to it later drops it (R-API-3). The other groups ask for an answer that
  has not come after 100 ms, and refuse a part that has no place after a
  second, by a log entry, or at once if it is a copy of a session's request that
  is still under way. The transaction then did nothing, and is tried again
  under a new id while its deadline allows, after a pause that doubles from 1 ms
  to 50 ms (`zeta_cross_retries_total`).
- **A deadline that passes** once parts were sent leaves the outcome unknown to
  the client. The groups finish the transaction by themselves.
- **Taking turns.** A node coordinates 1024 transactions across groups at once
  (`take_turn`). The others wait before any group hears of them, for half of
  their time at most. One that waits for a group without a leader has no turn, and
  one that has no answer after 500 ms gives its turn back.
- **Forgetting.** A group remembers a transaction across groups until all of them have logged
  the outcome, and for 10 s, after which no late copy of a part is accepted.

### 3.8 Sessions and remembered replies (R-API-6)

A session lets a client retry a write without running it twice. The
server remembers the reply to each recent request, so a retry gets the
same answer.

A write or transaction may carry an origin, `(session, seq)`. The server
refuses an origin on anything else. A session belongs to a shard: that of the
first keyspace the request names, which the server adds to the origin
(`zeta_core::Origin`). Its header and replies lie among the shard's keys, so
that they go wherever the shard goes. A request is admitted before it is
ordered (`Db::replied`) and again as it runs (`Db::run_batch`), by
`session::admit`:

```mermaid
flowchart TD
  W["write with origin (session, seq)"] --> K{"session known?"}
  K -->|"no"| SE["SessionExpired"]
  K -->|"yes"| SL{"what does slot<br/>seq mod 1024 hold?"}
  SL -->|"the same seq"| REM["return the remembered reply,<br/>do not run"]
  SL -->|"a newer seq"| UN["Unavailable"]
  SL -->|"an older seq or nothing"| RUN["run it, and put its reply in the slot"]
```

**Where replies are.** The latest ones, and when each session was last used, are
in memory (`session::Unstored`), where a newer reply takes the slot of an older
one. Until they are stored the log has the requests, and a replica that starts
again runs those after the last flush, which gives it their replies as well. So a
crash keeps both the effects of a request and its reply, or neither. Each reply is
stored once at most (E-0331):

- **When the memtable freezes,** each group sets what it has aside
  (`session::Aside`), which takes no time, as every group waits during a
  freeze. It belongs to the frozen memtable, and the flush adds it there before
  it writes the run (`lsm::Late`). A retry is looked up in memory first, then in
  what is set aside, the newest first, then in the engine.
- **Before the state goes elsewhere** all is stored at once
  (`Db::store_sessions`): before a snapshot is pinned or begins to arrive, before
  a shard is given away, and when the group finds that it lost one. The same goes
  for a group with more than 32 MiB of them, which only requests that write next
  to nothing reach before the memtable is full.

Two flushes may run at once. Each first adds what is aside for older memtables:
the lookup goes from new to old, so an older reply must not outlive a newer one in
memory, or a retry of the newer request would run again.

A storage failure is not remembered: it stops the replica rather than answering.

**Across groups** (E-0320). The reply is not known where the session is until every
group has answered, so it cannot be written with the effects:

- Only the **first group** of the transaction, the one with the session, gets
  the origin, and with it what each group has of the whole (`order::Sent`).
  The other groups send it their full answers, and one another only whether
  their part can happen.
- Once all are there, it puts the reply together (`coord::merge`) and logs it as
  `Entry::Reply`, in place of the outcome alone. Every replica that applies the
  entry puts the reply in the slot (`Db::remember`). Until then the reply is
  part of what a replica remembers of the transaction, also in snapshots, and a
  new leader logs what is missing.
- A **copy under another id** that comes meanwhile does not run. One within a
  single group waits for the reply. One across groups is refused in the log,
  as its other groups have it too and are not to wait, and the node that
  coordinates it tries again until the reply is there.
- One that no group logged at the same place as the others came to nothing.
  Its outcome is logged without a reply, and a copy may run.

**Eviction.** Every registration and every request in a known session
ticks its shard's clock, which is the highest stamp there is, and stamps the
session with it. Registering a shard's 16,385th session evicts the one with
the oldest stamp, header and reply slots together. The writer keeps the stamps
in memory (`Sessions`, two ordered maps for each shard) and rebuilds them from the session headers
on open, so eviction needs no scan. A batch of writes ticks the clock once
per request, and its in-memory stamps change only after the batch commits.

**The client side.**

- The client registers a random session on its first write to each keyspace,
  and gives each write a new sequence number in its keyspace's session, and
  each transaction one in that of the first keyspace it names. It never learns
  the numbers of shards. A batch takes a number for each of its writes.
- It retries a write with an unknown outcome (a dropped connection, a
  failover) with the same origin until its deadline. That includes
  `Overloaded` once an earlier attempt may have run.
- A number is released when its request ends, even if the caller drops
  it. The client never takes one 1,024 or more past the oldest it may
  still retry.
- Looking up a keyspace's group and creating a keyspace or an index are
  tried again until the deadline as well.
- On `SessionExpired` it resends the write in a new session, but only if
  no earlier attempt may have run. Otherwise, as at the deadline, the
  outcome is reported unknown, as `Error::UnknownOutcome`, which only the
  client makes.
- Before that resend it pauses, 5 ms and then twice as long each time up
  to 200 ms, and looks the keyspace's group up again if the node asked did
  not know it.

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
  record) and with the rest of its transaction.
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

- **What a round reads.** A round starts at the group's resolved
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
- One keyspace per call: merging keyspaces and groups is the client's job.

#### Serving pages (E-0140, R-CDC-6)

Any node serves a `changes` request from its own replica, without
forwarding first. A replica behind the cursor or the round's end
redirects or forwards it to the leader, which waits as for an `as_of`
read. A node reads at most four pages at once and answers others
`OVERLOADED`.

**Waiting for a change** (E-0339). A request with `wait_ms` whose page would
be empty is held. The replica thread wakes the group's `GroupStatus::written`
after each pass that wrote anything, and the request reads again from where it
was. Most writes to a group may be for other keyspaces, so after each that
brought nothing it first pauses, 5 ms and then 10 ms. It waits at most
10 s, and at most half of what is left of its deadline. While it waits it
has no place among the pages being read, but one among the waiting requests:
half as many as one connection, or the node, may have in hand
(`Config::max_feed_waits`), so that a client's feeds never fill its connection. With none free it is answered
at once. The time counts as the stage `resolve`, which is left out of the
request's duration.

#### Subscriptions over several keyspaces (client `subscribe`)

The client's `subscribe` reads several keyspaces a page at a time (256
entries per page), each page from the next node in turn that holds the group.
After a round that brought no change it asks again after a pause, doubling up to
200 ms from one request to the next. With a single keyspace, that request lets
the node wait up to a second, and a node that did is asked again at once. One
page at most is read at a time, in a task of its own: a caller that gives up on
an event before the page is here leaves it to the next call (E-0249).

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
- T is what the round before found, so the first round after a pause does not
  see what came during it. If that round finds that the groups have moved on,
  another follows at once.
- A page that moves through entries counts as progress even if the bounds
  leave them all out. A later watermark alone does not: any write to the group
  moves it.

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
  (`limit_deletions`) adds these up over the node's groups every 5 s, newest
  first, and proposes the retention that leaves those that fit.
- **When the purge runs.** As a group's resolved timestamp moves up
  (`Db::settle`), older markers are purged, once in each second of commit
  time. If that leaves some, it goes on each time after that, until none are left
  (`purge_behind`). An idle group closes its order for it, as for expired
  records. A purge visits at most 16 MiB of keys.
- **What it does.** It goes on through each keyspace's feed entries in
  commit order from where it last stopped, up to the retention before its
  commit timestamp and never past the resolved timestamp, visiting 2000
  entries, and removes the markers among them. Finding nothing to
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
| write, transaction, condition, unique key check (`db/ops.rs`) | the transaction's place |
| read (`At`) | the timestamp it reads at |

- A write that meets an expired record deletes it first, both the one it
  writes and one that has a unique key it needs.
- A scan passes over expired records, at most 1000 a page, together with those that
  a filter leaves out. Its cursor is
  the last key visited, so a page can be empty and have a cursor.
  `delete_range` takes its next step from the cursor.
- **Strong reads** are at or after the leader's clock if any record of the group has
  expired by then, so they need nothing more.
- **Change feeds** give records as stored, and report an expiry when the
  record is deleted.
- **`set_ttl`** rewrites the stored record with another expiry and the
  same version, and moves its entries in the index of expiries and the
  change feed. An expiry that stays the same writes nothing (E-0214).

**Deleted.** Expired records are deleted at the moment they expired, by two
things:

- **The resolved timestamp moving up** (`Db::settle`). It first deletes up to
  1000 of the records that expired by then, or 4 MiB of them, and stops just before the first
  that is left. An idle group closes its order at once if one is waiting.
- **A transaction** that depends on an expired record deletes it first
  (`delete_expired` in `db/batch.rs`).

Replicas may do either earlier or later than others, with the same result, as
each deletion has a time of its own.

- **The bound.** Each group keeps in memory a time before which none of its
  stored records expires (`next_expiry_ms`). It is read from the index when
  the group opens or installs a snapshot, and lowered by each write that sets
  an earlier expiry. Scans start from it and so skip the tombstones of what
  was deleted before. Each keyspace has such a bound too (`first_expiry`), as
  each has an index of its own. `visit_due` takes the earliest of all, and
  looks only into the keyspaces whose bound says that they may have it. After a commit
  that failed, the bounds of keyspaces are taken as unknown.
- **Falling behind.** `zeta_group_expiry_lag_seconds` reports how long the
  earliest expired record has waited. No answer depends on it.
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
| `replica` (3) | nodes | `ReplicaMessage`: the group (varint), the sender's HLC (`fixed64`), and a raft-rs message (as `bytes`) or an `ipb::PeerMessage` (a snapshot fetch or a snapshot chunk), or `OrderMessages`: what the leaders of groups and the nodes that coordinate transactions tell each other (§3.7), also as a shard changes hands (§3.2), or, for no group, `Leads`: which groups the sender leads, or `NodeDebt`: how far its storage is behind |
| `hello` (4) | nodes | the first frame on a peer connection, empty |
| `probe` (5), `probe_reply` (6) | nodes | one start-up probe exchange, on a connection of its own |

`Request.no_forward` asks for a redirect rather than forwarding (§1.2).
`Error.group`, with `NOT_LEADER`, is the group that the request is for.
HLC timestamps in `zeta.v1` are `fixed64`: they are always near 2^56, where
a varint takes 8 or 9 bytes.

| Request op | Number | Notes |
|---|---|---|
| `create_keyspace`, `create_index` | 10, 11 | go to the meta group |
| `put`, `add_keys`, `remove_keys`, `delete` | 12–15 | writes; may carry an `Origin` (R-API-6) |
| `get`, `get_by`, `scan` | 16–18 | may carry a `ReadMode`: `session` timestamp, `bounded_ms` or `as_of`; none is strong (R-CONS-3) |
| `txn` | 19 | may carry an `Origin` |
| `register_session` | 20 | |
| `increment` | 21 | `delta`, `min`, `max` (§3.9) |
| `topology` | 22 | how many groups the node knows, leaders, nodes holding each group, keyspace groups |
| `changes` | 24 | a keyspace, key bounds, where to start (`beginning`, `now`, a timestamp or a cursor), a limit of entries to visit (a page also ends at 4 MiB of records) and an optional round end `upto`. The response holds the changes, each with its cursor, the watermark if the round ended, the page's cursor and the replica's resolved timestamp |
| `nodes` | 25 | list, remove, admit, evacuate a zone or a region, report where a node runs, change the replication factor, how many groups are in use or the homes |
| `get_many` | 26 | a keyspace and keys, of which clients ask for up to 1000; the response holds fewer once the records reach 4 MiB |
| `batch` | 27 | up to 1024 single writes, each with its own origin; one response per item |
| `delete_range` | 28 | one step; the response says how many records it deleted and where the next step starts |
| `set_ttl` | 29 | a write like `put`; `ttl_ms` unset means never (R-API-10) |
| `read_point` | 31 | between nodes: as of when a follower may serve a scan, and what it has to have applied for that (R-HA-7) |
| `shards` | 30 | lists each keyspace's group, up to 1,000 at a time, or moves one and answers once it is there (R-PART-8), or says what they are used for and which moves would help (R-OBS-7); goes to the meta group, but for `use = NODE`, with which its leader asks each node what it counted |

Other details:

- Every response carries the timestamp it was served at (`Response.ts`,
  R-CONS-4).
- Bytes fields decode to `bytes::Bytes`, with no copy out of the receive
  buffer; the conversion into core types currently copies values once.
- The server passes a write's `Origin` into the log entry with the
  operation. Each log entry also carries its leader's change feed
  retention (`Command.cdc_retention_ms`, 0 for a day).
- Error codes added with timestamps and feeds: `SNAPSHOT_EXPIRED` (17),
  `NOT_RESOLVED` (18, between nodes only) and `CURSOR_EXPIRED` (19).

## 5. Bounding and overload (R-LAT-2, R-API-3)

Every queue, buffer and batch has an explicit limit, so an overloaded node
refuses or delays work instead of running out of memory.

| Resource | Bound | When exceeded |
|---|---|---|
| Key size, primary or index, for keys to store | 1 KiB encoded (`--max-key-size`, up to 65,535 bytes), checked like the value size | `LimitExceeded` |
| Value size | 1 MiB (`--max-value-size`, up to 1000 MiB), checked by the node that runs the request (`Prepared::too_large`), never as the log is applied | `LimitExceeded` |
| Request from a client | Twice the value size and 2 MiB, at least 10 MiB (`max_request_bytes`). A client asks a node for it before it sends more than 10 MiB, and remembers it with the connection; one too large for a node that does not lead the group goes on to the leader (`Conn::takes`) | connection closed |
| Other frames | 2 GiB, the most a protobuf message can have; read into a buffer that grows as bytes arrive. An append is up to 4 MiB of entries plus one more, a snapshot chunk about 1 MiB plus one record (in an ordered group, plus all of its versions that have not settled, E-0309) | connection closed |
| Requests per connection whose answer is not on its way out | 1024 (`--max-requests-per-connection`) | server stops reading the socket (TCP backpressure) |
| Answers to reads per connection, not yet written to its socket | 128 MiB (`MAX_UNSENT`), and one more answer | `Overloaded`, without a hint; what was read is dropped |
| Client connections per node; those of other nodes do not count | 4096 (`--max-connections`) | `Overloaded` to the first request, without a hint, and the connection is closed |
| Client requests in flight per node, on any path (lease reads included) | 16384 (`--max-requests`) | `Overloaded`, immediately, without a hint |
| Replica input queue | the same number | `Overloaded`, immediately; Raft messages are dropped |
| Log-writer queue | 1024 jobs, at most 256 per fsync | the replica thread blocks |
| Log acknowledged but not fsynced (`--ack memory` only) | the queue's 1024 jobs plus one batch; pacing starts at 512 | the replica thread blocks on the full queue |
| Queued client request bytes | 256 MiB per node (`--max-waiting-size`), or two of the largest requests if that is more, in the input queue or waiting in the pacer | `Overloaded` |
| Peer send queue | 4096 messages, and as many chunks of snapshots, of which far fewer are on their way (next row) | dropped; Raft retransmits |
| Snapshot transfer | one pinned state per group; one fetch per follower, up to 16 chunks (~1 MiB) on their way, and 32 from all groups of a node that send to another node, but one for each of these, which begin one after another; 8 chunks served per tick | pinned state reused or replaced; a lost chunk is asked for again; what is beyond waits |
| Raft in flight | 256 appends, 256 MiB uncommitted, or two of the largest requests if that is more | proposals rejected |
| Log size | 1 GiB per node (`--follower-log-size`), and what was written since the last checkpoint; up to twice that for each group that sends a snapshot | leader compacts even if a follower then needs a snapshot |
| Request deadline | set by every request (`timeout_ms`), else `InvalidArgument`; clients default to 5 s | `DeadlineExceeded`; expired writes are never applied. A write that was sent on to another node before may have been, so its outcome is unknown |
| Names, index keys per record | What the format holds (`limits.rs`): two bytes for each length and count, and 256 MiB for a record's index keys together, each with its index's name and the primary key | `LimitExceeded` |
| One transaction's work in a group | 512 MiB written besides the values it carries, 2 GiB read (`WriteView::work`) | aborted at the condition or operation reached, `LimitExceeded` |
| Scan page | The limit asked for, 4 MiB of records (as encoded, and 64 bytes more for each), or 1000 records passed over, expired or left out by a filter. The bounds of its filters count for each record that is compared with them. It does not end for its size at a first record that it passes over: a deletion of a range, which goes on at the last key passed, would get no further | page ends; cursor returned |
| Held scan snapshots | 4096 per node; each 60 s past its last page (`--scan-idle-timeout`), an hour at most (`--scan-max-age`) | a scan not held has the 30 s history window (`--history`) |
| Reads that wait for the disk (`MAX_DISK_READS`) | 64 per node, up to 16 of them for one `get_many` | the others wait their turn, until their deadline |
| Change feed pages read at once | 4 per node (`--max-feed-reads`); a page visits as many entries as asked (the client asks for 256) and ends at 4 MiB, with 64 bytes and the key for each entry visited | `Overloaded`, retried by the subscription after at most 200 ms |
| Deleting expired records (R-API-9) | 1000 records or 4 MiB of them, keys included, each time the resolved timestamp moves up; besides, those that a transaction depends on | the rest wait for the next time |
| Delete marker purge | per group, about once a second, and while some are left each time the resolved timestamp moves up: 2000 feed entries visited, 16 MiB of keys | the rest wait for the next time |
| Client feed poll | pause doubling from 5 ms to 200 ms from one request to the next, after a round of all its keyspaces that brought no change; with one keyspace the node waits up to 1 s | — |
| Change feed deletions | a day (`--cdc-retention`), or a size per node (`--cdc-retention-size`), checked every 5 s | the oldest purged; a consumer that needs them starts again |
| Bulk requests | 1024 writes per `batch`, 1000 records per `delete_range` step; `get_many` records 4 MiB per response | `LimitExceeded`; the client splits a `get_many` at 1000 keys or 4 MiB of them, and a `batch` at 1024 writes or about 4 MiB per request and refuses what cannot be split and is over the leader's limit for requests (`request size`); a full `get_many` response is continued by the client at the same timestamp |
| What shards are used for (`usage.rs`) | 4096 sets of up to 16 keyspaces a node counts apart, in each of two periods; and from which of 64 regions each of 4096 keyspaces is used; a report lists 100 sets, 10 moves and 100 keyspaces by region, and waits 2 s for each node | counted together as `other`; left out; named as silent |
| Spans for the trace collector | 128 per request; 16,384 per node queued or on their way; of requests that no client's trace holds, 50 slow ones and 5 others a second | a request's oldest left out; the whole trace dropped; not exported |
| Cross-group transactions coordinated | 1024 at once per node (`MAX_COORDINATED`, E-0298, E-0302, E-0315) | the others wait their turn, first come, first served; `Overloaded` after half of their time |
| Transactions of an ordered group with something yet to be stored (`Limits::unstored`) | 2048 per group on each node | the oldest are stored |
| Replies to retries, and sessions used, with something yet to be stored (`MAX_UNSTORED`) | 32 MiB per group on each node | all are stored |
| Transactions waiting in an ordered group (`Limits::waiting`) | 4096 per group | `Overloaded`; of a transaction across groups, a refusal in the log |
| Transactions remembered by an ordered group (`Limits::remembered`) | 1,048,576 per group, 10 s after they began and until all groups have the outcome | `Overloaded` |
| Transactions that a group hears of from others before its own part comes (`Limits::early`) | 4096 per group | forgotten, and asked for again |
| Outcomes in one entry of the log (`Limits::batch`) | 16,384 | the rest go into the next |
| Shards on their way to another group (`placement::shards::MAX_STEPS`) | 64 in the cluster | the others wait |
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
| LSM model | `zeta-core/tests/lsm.rs` | random commits, aborts, freezes, background work, snapshot installs, old read views, I/O failures part way through flushes, merges and installs, for good or of one operation alone, and crashes of the machine or the process, against a map: after a crash, exactly the state at the durable tag; flipped bits are reported as corruption, never returned as data; real threads never see a torn snapshot |
| Large values | `zeta-core/tests/blobs.rs` | only what needs a large value reads its blob file |
| Filters on scans | `zeta-core/tests/filters.rs` | how filters combine, and how much a page passes over; random ones are compared with the model in the next line's tests and in `read_at.rs` |
| Model-based | `zeta-core/tests/model_based.rs` | random op sequences give identical results in the engine and the reference model (`model.rs`), including errors, versions, paging and records that expire |
| Crash recovery | `zeta-core/tests/crash.rs` | `Db` with every batch at a log index; crashes, also in the middle of flushes and merges: the database comes back at exactly the state of its applied index, and replaying the log from there gives the same results as the first time |
| Write pacing | `zeta-core/tests/pacing.rs` | the engine and the pacer on a disk with virtual time and bandwidth, for a minute of writes that make storage fall behind: the debt stays below the hard limits, but for moments, and every second takes writes, however long they may wait, where the same writes unpaced stand still for seconds |
| Paced writes in a server | `zeta-server/src/queue.rs` tests | a real server whose compaction is held back: writes refused by pacing are answered well before their deadline and never executed, and those waiting their turn are committed |
| A write's way in | `zeta-replica/tests/intake_sim.rs` | the server's own code for admission, pacing, the queue and the deadline (`intake.rs`), its tasks polled by hand in virtual time, over three real replicas whose storage falls behind, threads stall and leaders change, and clients that give up: a write ends as its client was told, no later than its deadline, and the budget is always what is queued or paced |
| Log crash safety | `zeta-replica/src/log.rs` tests | after crashes with torn writes and injected I/O failures, the log reopens to exactly its last synced state |
| Order between groups | `zeta-replica/tests/order_sim.rs` | the rules in `order.rs`: three groups of three replicas with lost, repeated and late messages, wrong clocks, crashes and deposed leaders, against the model run one by one in the order of places; the log is a list, without Raft or the engine |
| Order between groups, on Raft | `zeta-replica/tests/order_raft_sim.rs` | the same on real Raft logs and the real engine, which a node's groups share: three groups on three nodes, on some of five, or on six nodes whose replicas move and which lose their disks (`tests/moving`, shared with the group simulation); keyspaces and indexes created as they run, shards moved between the groups, also on other nodes, groups that begin and are emptied, sessions that send again, strong reads, strong scans at followers, reads at any replica, change feeds, snapshots, crashes with power loss, slow logs, nodes cut off and leaders handing over; the agreed logs are run one by one on the model in the order of places |
| Ordered groups in the engine | `zeta-core/tests/ordered.rs` | what that simulation does not reach: more expired records than one step deletes, a late reply after a newer one, snapshots with versions that have not settled or older than what they replace, transactions stored as they were checked, a batch against its transactions one by one, and reads while a batch is stored |
| Shards in the engine | `zeta-core/tests/shards.rs` | a shard passes from one group of a node to another, whose replicas are not equally far, with crashes between the steps; the replies to retries wherever they are, in memory, set aside or stored |
| Replicas that leave and return | `zeta-replica/tests/moves.rs` | a node deletes a replica, crashes halfway, and takes up another one of the same group; a distant node, or one behind a slow link, gets the group's state |
| Planning placements | `zeta-replica/src/placement/tests.rs` | which replicas and shards are to move next, for random clusters |
| Group simulation | `zeta-replica/tests/groups_sim.rs` | see below |
| Replication simulation | `zeta-replica/tests/sim.rs` | see below |
| raft-rs | `third_party/raft-rs` | the library's own tests, with ours for what we changed: a lone voter's term, and the bytes, unknown values and nesting that its codec meets (E-0290, E-0291) |
| Linearizability checker | `zeta-core/src/linearize.rs` | Wing–Gong search with Lowe's memoization, as in Porcupine, over call and return times and results only: some order respects real time and gives every client its result under the reference model (R-VER-3) |
| Core integration | `zeta-core/tests/{groups,commit_ts,read_at,snapshot,changes,expiry}.rs` | groups in one engine; commit timestamps; reads as of a timestamp; snapshots; change feeds: a randomized consumer exact at every watermark, through cursor restarts, chosen round ends, history expiry and marker purges; when records expire, in what order, and how many at a time |
| Rust client | unit tests in `clients/rust/src/` | against scripted servers: retries, batches, subscriptions and how calls end; the state it keeps for each keyspace (its session and window) and group (its leader), and that one group's trouble leaves the others alone |
| Go client | `clients/go/*_test.go`, by `scripts/test-go.sh` | against scripted servers: the same as the Rust client; against real ones, under the race detector: every operation, and exact counts through the loss of a node, in batches too, and through lost answers; `parity_test.go`: nothing that the Rust client or the protocol has is missing, but for `changes`, a single page of a feed |
| End-to-end | `zeta-server/tests/e2e.rs` | real sockets: operations, concurrency, deadlines; a 3-node cluster survives a leader crash, a restart and a graceful stop with no acknowledged write lost; reads in every mode across replicas, from a follower cut off from the others, at a leader whose history has moved past its resolved timestamp; a subscription over three groups holds balances that add up at every watermark; a paged scan holds its snapshot; strong scans on every node; bounded reads keep an idle group fresher; reads go to the client's zone; bulk reads, writes, loads and range deletes; a batch whose answer is lost, and batches in flight as the leader crashes, apply each write once, and range deletes then miss nothing; a scan whose pages a load balancer spreads over the nodes reads one snapshot, and past the history window is refused; records that expire; shards that move while nodes crash and while they are subscribed to, more and fewer groups on a running cluster, and the report on what shards are used for |
| Benchmarks | `zeta-bench`, `scripts/bench/run.sh` (one file per database in `scripts/bench/targets/`), `scripts/bench-engines.sh` | W1–W9 vs Postgres, MariaDB (InnoDB; Galera on request), Redis, TiKV, FoundationDB and ScyllaDB in identical containers |

**Replication simulation** (`sim.rs`). Three replicas of one group.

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

**Group simulation** (`groups_sim.rs`, E-0082). Three nodes, each a
`Store` of three groups.

- Setup: three nodes with every group, five nodes with three replicas of
  each, and six nodes whose replicas move: nodes are drained and brought back,
  and lose their disks, and the replication factor changes, while the functions of the server place and move the
  replicas (E-0263). At every step, replicas that applied the same entries have
  the same commit timestamp. The same keyspace name in each group, installed by a hand-made
  `InstallCatalog` (the groups are not numbered 0..n, so the directory's
  placement does not apply). Small logs, so lagging groups install
  snapshots of their own. Node clocks up to 250 ms apart. Each node
  proposes a different change feed retention. Odd seeds keep idle groups
  advanced every 200 ms (E-0153, E-0154, E-0156).
- Maintaining the store must never complete a log write, and a flush must
  install only once every one submitted before its freeze is durable (E-0295).
- Faults: loss, duplication, delay, partitions, and crashes with lost and
  torn log writes.
- Checks: every key's history is linearizable, and every group's replicas
  converge. Reads go to random replicas in every mode (session, bounded,
  as of): session reads see the client's writes and never go back, and
  every replica agrees on each snapshot served. Replicas must hold the
  same delete markers. A change feed consumer of six keyspaces in three
  groups, reading from random replicas and resuming from saved places,
  matches an as-of read at every common watermark, with the funds of
  transfers between a group's accounts adding up (R-VER-7, E-0142). Messages carry
  the sender's clock, as the server's do (R-TXN-7). The order of transactions across
  groups has a simulation of its own (`order_raft_sim.rs`).
- Bulk operations (R-API-8, E-0282), in runs of their own, with three nodes
  or with replicas that move: one more client per group sends batches and range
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
  told rightly whether there was a record. A separate test holds an idle group to deleting an
  expired record with its leader's next entry, and a backlog soon after.
  Its groups are plain ones, as the meta group is, so it holds reads only to
  the log's time: a record is gone from some point on and never back. The
  simulation of ordered groups holds them to the reader's.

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
tests on fresh seed groups for `HOURS`. The accelerated soak (R-PERF-3)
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
- Benchmarks: `scripts/bench/run.sh [targets...]` runs `SETUPS` (the four of
  R-PERF-5 by default; `disk`, with data larger than memory; or `CONNECTIONSxINFLIGHTxBYTES`) for `ROUNDS` rounds
  (default 2) of 20 s for each workload, in which the targets take turns. A target that fails is
  reported at the end, and the others still run. `RATE` offers Zeta a fixed
  rate instead, and `VARIANTS=1` adds Postgres's other ways of placing an order. Each database's setup is
  a file in `scripts/bench/targets/`. `ZETA_BIN` names directories of prebuilt
  binaries to run instead of building this checkout; several are compared
  round by round (local runs only). Each `zeta-bench` result names its build,
  in the field `build`: the directory of the binaries and the start of
  `zeta-server`'s SHA-256. `scripts/test-perf.sh` has the tiers: `quick` and
  `full` for Zeta alone, and `comparison`, in the typical and busy setup. `scripts/bench/test.sh`, in the
  quick tier, checks which loads and binaries run with a stand-in for
  Docker, and with one for SSH that a remote run places every container and
  file on the right server.
  Local runs also record what each workload cost (`crates/zeta-bench/src/usage.rs`):
  the load generator mounts the host's cgroup files and reads every
  database container's CPU time, memory and disk traffic over the
  measured window. The report has a second table with them. Remote runs do
  not record them (#258), nor does Docker without cgroup v2 or rootless.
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
  scripts run unchanged. Every target runs remotely. Before each target the run
  measures every server's fsync latency, and across it the CPU steal
  (time the host gave to others), and writes both, once it finishes, to
  `bench-results/<time>.servers.ndjson`.
  Every run prints its conditions (build, machine, limits, load, length)
  above its tables and keeps them in `bench-results/<time>.conditions.txt`.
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
