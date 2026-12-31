# Zeta — Roadmap

Zeta is built in stages. Each stage delivers a **reasonable implementation**
that follows the principles in SPEC §1.4, with tests and benchmarks, and takes
it to **roughly 60–80%**: far enough to confirm or correct the direction. Full
optimization comes later, once more of the system exists. Each stage ends with
EVOLUTION entries recording what it taught us.

Stages are ordered so that each one builds on the previous one and nothing
needs retrofitting. Above all, the testing infrastructure, especially
deterministic simulation, grows with the code from the start.

| Stage | Theme | Status |
|---|---|---|
| 1 | Single-node MVP: data model, storage, wire protocol | first pass done (2026-12-16) |
| 2 | Replication: one Raft group over 3 nodes, log-based write path | first pass done (2026-12-16) |
| 3 | Multiple groups, timestamps and transactions | mostly done (2026-12-28): groups whose number can change, routing, cross-group transactions, the meta group; splits to do |
| 4 | Read modes and change data capture | begun (2026-12-19): HLC, MVCC, snapshot reads and scans, read modes and follower reads, change data capture with its conformance test, and feeds that wait for a change |
| 5 | Kubernetes and operations | begun (2026-12-18) |
| 6 | Performance and hardening | — |

---

## Stage 1 — Single-node MVP

**Goal:** prove out the data model, key encoding, API and wire protocol on one
node, with durable storage and a test harness that later stages extend.

In scope:
- **Encoding.** Order-preserving tuple encoding (R-DATA-4..6).
- **Data model.** Keyspaces and indexes. Records with a value, a key set and a
  version (R-DATA-1..3, R-DATA-7, R-DATA-9).
- **Operations.** `put`, `get`, `delete`, `add_keys`, `remove_keys`, `get_by`
  and `scan` (primary or index; range or prefix; either direction; limit and
  cursor), with conditions (R-API-1), limits (R-DATA-8) and atomic
  single-record writes, including index entries (R-API-2).
- **Storage.** A provisional storage engine behind a trait, with group commit.
  It runs on a simulated disk in tests. This is a stepping stone, not the
  answer to Q-5.
- **Network.** The native protocol: a stream of protobuf frames
  (R-WIRE-1). A server binary and a Rust client.
- **Bounded server.** Request deadlines (R-API-3) and load shedding on bounded
  queues (R-LAT-2).

Tests:
- the reference model, with randomized model-based tests (R-VER-1);
- crash consistency on a simulated disk (R-VER-5);
- tests of the tuple encoding.

Benchmarks:
- W1–W5 against one node over the network;
- the same workloads against single-node Postgres, with
  `synchronous_commit=on`, in Docker on the same machine.

This is a sanity baseline only. It is not R-PERF-1, which needs replication on
both sides.

Out of scope: replication, multiple groups, multi-record transactions, CDC,
read modes, HLC and MVCC.

### Stage 1 outcome (see E-0026..E-0032)

Everything in scope was built, apart from consistent multi-page scans, which
moved to stage 4. Main findings:

- **The data model, encoding, protocol and reads work.**
  - Point reads beat Postgres: 241k against 163k ops/s; p99.9 of 2 ms against
    35 ms.
  - Scans are on par with Postgres and have a much better tail.
- **Writes lose to Postgres by 5–8×, because of redb's commit.** Every
  durable commit of the copy-on-write tree costs about 10–20 ms.
  - Without fsync, the same write path does 76–106k ops/s.
  - Durability must therefore come from an append-only log, not from tree
    commits. That is the first thing stage 2 builds.

## Stage 2 — Replication (one group, 3 nodes)

- **The write path first.** The Raft log becomes the durable write-ahead log.
  The state machine (the tree) commits without fsync, and checkpoints are
  paced and bounded (R-LAT-3). Repeat the stage 1 write benchmarks.

- **Raft core.** Raft via `raft-rs` (R-IMPL-5; from our own copy since E-0289), inside a node core that does no
  I/O of its own and that the simulator drives.
- **Simulator.** Deterministic simulation of a whole cluster: network, disks,
  clocks, crashes and partitions (R-VER-2).
- **Availability.**
  - Leaseholder reads with a ReadIndex fallback (R-HA-2).
  - Automatic failover (R-HA-3) and leadership transfer on shutdown (R-HA-4).
  - ~~Zone-aware replica placement (R-HA-1)~~: done in stage 3 (E-0263).
- **Verification.** A linearizability checker for single-group histories
  (R-VER-3, partial).
- **Benchmarks.** Write latency with 3 replicas (with injected latency between
  zones), and failover time.

### Stage 2 outcome (see E-0034..E-0038)

Done:
- The Raft log as the only WAL.
- Logical command replication, with checkpoints and snapshots.
- Our own read lease. raft-rs's lease mode is unsafe (E-0036).
- A 3-node cluster on real sockets: redirects, retries that are safe, and
  leadership hand-off on stop.
- Writes resume about 250 ms after the leader crashes (e2e test, 10 ms
  ticks).
- The deterministic simulator covers crashes, partitions, loss and
  duplication.
- Benchmarks against Postgres, MariaDB, Redis, TiKV,
  FoundationDB and ScyllaDB (E-0038, E-0159). The ScyllaDB target has only
  had a smoke test so far (E-0306).

Results: point reads beat Postgres 2.4× and match Redis. Writes run at about
half of Postgres, with a 10× worse tail.

Not done, carried forward:
- **The state machine's storage blocks apply** during checkpoints (~190 ms
  stalls; E-0037). This is the top performance item; see "Storage decision"
  below.
- **Close the storage engine's gap to RocksDB** (E-0052): throughput and
  write amplification done. In process on a RAM disk, Zeta now leads
  RocksDB's three shapes on every throughput figure at 128 B and 1 KiB,
  with the lowest write amplification at 1 KiB and level at 128 B
  (E-0164-E-0172, BENCHMARKS.md). Those figures answered CPU questions
  only; past the page cache, on Linux with 1 GiB of memory, Zeta was
  then reading several times RocksDB's device bytes. Blocks aligned to
  pages (E-0176) and run and blob files read without the kernel's
  readahead (E-0177) closed most of it: Zeta now leads RocksDB and
  Pebble on writes, point reads, skewed reads and write amplification at
  both value sizes, and ties RocksDB on scans of 1 KiB values. The
  device re-checks of earlier decisions are done (T-083). Left: scans of
  small values (12 k against 20 k a second, one block per level-0 run;
  T-084), 1 KiB loads that stall writes for 2-4 s in some rounds
  (T-086), the p99 of 4-thread point reads (27 µs against 17), and the
  worst write with 128 B values (T-076).
- ~~**Snapshots** are one message, ≤ 256 MiB~~: fetched in chunks of about
  1 MiB, from a pinned read view, written into runs
  as they arrive and installed in one commit (E-0077).
- ~~A **linearizability checker** (R-VER-3)~~: done for the simulator
  (E-0074), black-box. Still to do: record histories from real clusters
  (T-024); client sessions now settle unknown outcomes (E-0075).
- **Failover benchmark** with injected latency between zones.
- The real-directory `Vfs` and the replica thread's loop are covered only by
  e2e tests, not by the simulator. ~~So was a write's way into that
  thread~~: simulated since E-0304. Its check of strong reads (#94) and
  range deletes (#125) are to follow the same way.
- From the independent review of stage 2:
  - **A corrupt record at the end of the last log segment** is treated as
    a torn write and cut off. If it had been synced, an acknowledged entry
    or a vote is lost. TiKV's raft-engine makes the same trade-off. A fix
    needs a way to tell a torn write from a corrupted one, for example by
    flagging a sync with a commit marker.
  - ~~**Snapshots** are rebuilt on the replica thread every time a
    follower needs one, and are held whole in a peer queue~~: fixed by
    chunked fetches (E-0077).
  - **Peers are not authenticated**, and Raft frames arrive on the client
    port (Q-8, E-0041).
  - ~~**R-WIRE-2:** non-leaders redirect rather than forward~~: nodes
    forward since E-0087.
  - **R-STOR-2:** log segments carry no format version yet.

### Storage decision (before or early in stage 3)

The evidence is in E-0037 and E-0038. The state machine needs durability
that never blocks apply. Options:
1. Keep redb and pay the stall.
2. An LSM-style engine from a crate (fjall, or RocksDB as TiKV uses).
3. **Zeta's own engine.** It needs no WAL of its own, since the Raft log is
   one, and it would run under the simulator. The owner is open to this if
   it is worth it.

A small prototype that measures (3) against (2) under W2/W3 would settle it.
Moved here from stage 6, because the write path depends on it.

**Decided (2026-12-17): option 3.** Zeta's own engine was built (E-0042,
E-0043), measured against redb (E-0044: the stall is gone, write tails drop
3–10×, point reads match) and adopted by the owner (E-0046); redb is gone.
(2) was not prototyped: both candidate crates spawn their own threads and
use the file system directly, which the simulator cannot drive (R-EXEC-3).
Still to do:
- split merges into bounded steps (today one merge can rewrite all data);
- ~~shed writes at admission when storage falls behind, instead of
  stalling apply (R-LAT-2)~~: done, writes are paced at admission
  by the storage debt of a quorum (R-LAT-4, E-0071, E-0079), provisionally;
- make the simulator's directory sync per entry, to check POSIX ordering;
- make the adopted format ready for stage 3 (E-0045): a per-entry
  timestamp for MVCC, range tombstones for group-scoped snapshot installs,
  and per-group applied indexes kept as data.

## Stage 3 — Multiple groups, timestamps and transactions

- **Groups.** Groups, the directory of keyspaces in a meta group, and
  splits and merges on command (R-PART-1..2; not built yet, and automatic
  ones perhaps later, E-0327). The plan is in
  `proposals/multi-raft.md`, steps M1 to M6. M1, one log shared by
  every group on a node, is done (E-0078). M2's storage half is done:
  each group has its own keys and state in the shared engine,
  and a snapshot replaces one group alone (E-0081). Several logs
  now run on a node over the shared engine and log, under simulation
  (E-0082). The server runs several groups, and the client routes each request to its keyspace's group
  leader (E-0084): M2 is done, short of its benchmark. Any node now
  forwards a request to its group's leader (E-0087). The meta group (M3)
  is done: group 0 holds every keyspace's definition, but no keyspace
  (E-0250), places new ones, and the other groups install their
  definitions through their own logs (E-0144). A cluster can have more nodes
  than replicas ([proposal](proposals/replica-placement.md), T-056): each group
  is on `--replication-factor` nodes (E-0259), any node answers for all of them
  (E-0256, E-0258), and replicas move as nodes come and go, and spread over
  zones (E-0263, E-0264). The factor can be changed at any time (E-0266), and a replica takes another's
  place in one step (E-0267).
  A keyspace's data, its shard, can be moved to another group on the same nodes
  while it is used, by command (E-0321, R-PART-8).
  A new cluster has as many groups as nodes, and `zeta shards report` says which
  transactions cross groups and which moves would help (E-0322, R-OBS-7).
  The number of groups can be changed while a cluster runs, and a shard can move to a group on
  other nodes (E-0323, `zeta groups N`), so a cluster can start with one node, grow and shrink.
  Next: splits (M4).
- **Routing.** Smart client routing, with forwarding by any node (R-WIRE-2).
- **Transactions.**
  - One order that all groups agree on before a transaction runs, instead of
    locks (R-TXN-6, `proposals/ordered-groups.md`): the server uses nothing else
    (E-0317). Still to do: a lower median within one
    group (E-0316).
  - The `txn` API (R-TXN-1..4): done within one group (E-0073).
  - Idempotent writes through client sessions (R-API-6): done (E-0075), also
    for transactions across groups (E-0320).
  - Atomic increment on values that are 64-bit integers (R-API-7), so a
    transfer is one round trip with no conflicts: done (E-0076).
  - Global secondary indexes that stay consistent across groups (R-DATA-10): to do with splits. Until then a
    keyspace and its indexes lie in one group.
- **Reads.** Strong reads across groups (R-TXN-7): to do with splits. Until then no
  read spans groups (R-TXN-9).
- **Verification.** Done for the order of transactions: a simulation on Raft and
  the engine runs the agreed order on the reference model and compares all
  that anybody was told or read (E-0309), and a three-node e2e test crashes
  the busiest node during transfers. The simulation has clusters with more
  nodes than replicas, too, whose replicas move and whose nodes lose their
  disks. Still to do: a check of what clients saw across groups that needs no
  logs, for real clusters (R-VER-3).
- **Simpler alternative.** Compare against one Raft group for the whole
  keyspace, to show the groups pay for themselves (T-058).
- **Benchmarks.** W7 across groups (issue 199), and how throughput
  scales with node count.
  And a ledger workload run on Zeta and Postgres alike
  (`research/ledgers-on-databases.md`): transfers between accounts with
  uniform and Zipf skew, a no-overdraft condition and an idempotency key,
  batch sizes reported. W7 runs it with uniform accounts and W7z with
  Zipf skew (E-0076, BENCHMARKS.md); client-side batches exist now
  (`batch`, E-0157, E-0237) and are still to be benchmarked.
  Databases are compared in four setups (R-PERF-5, E-0306), which have no
  results yet. W8 places orders across stock and customers
  the way each system's applications would (E-0161). W8 has results
  from 2026-12-21 (BENCHMARKS.md).

## Stage 4 — Read modes and CDC

- **Timestamps.** HLC timestamps and MVCC in storage (R-TXN-7, R-STOR-4),
  moved here from Stage 3 (E-0117): the features below are the first to
  need a timestamp comparable across groups. Done: HLC commit timestamps,
  one timestamp per cross-group transaction (E-0125), versions kept for a
  history window, reads of a group as of a timestamp with resolved
  timestamps and history floors (E-0127), and entries that keep an idle
  group's commit timestamp moving (E-0130), and snapshots that scans
  hold while their pages keep coming (E-0152). Clocks are skewed and
  drift in the simulators (E-0156). The simulation of
  ordered groups checks R-CONS-1 and allows the R-CONS-7 anomaly. Still to do:
  two weaknesses found on the way (#116, #117).

- **Snapshots and follower reads.**
  - ~~Closed timestamps~~: done, the resolved timestamp serves (E-0130).
  - Follower reads in the `session`, `bounded` and `as_of` modes
    (R-CONS-3..6): mostly done (E-0139), on the wire, tested end to end,
    and checked in every mode by both simulators under faults, in the
    single-group one by the linearizability checker too (E-0283);
    idle groups, when read at followers are advanced every 200 ms (E-0154);
    reads go to the client's zone, which it or `ZETA_ZONE` names (E-0155,
    E-0349). Left out: the client does not report the timestamps of a
    batch's reads.
  - ~~Consistent multi-page scans (R-CONS-2)~~: done, every page reads
    at the first page's timestamp (E-0128).
  - ~~Filters on scans (R-API-12)~~: done (E-0344). Left, if they are needed:
    skipping within an index, and filters on range deletes and change feeds.
- **Change data capture** (E-0131): a state feed, the current state then
  incremental changes, read from a changes index that each keyspace
  keeps unless created without one (E-0132).
  - ~~The changes index, maintained by every write~~: done (E-0133).
  - Subscribe from the beginning, now, a timestamp or a cursor; resume;
    watermarks; retention of delete markers (R-CDC-1..6). Reading in the
    core (E-0136), on the wire, served by any replica (E-0140), and
    retention by time, size or both (E-0141, E-0228) are done.
    A node holds a request until there is a change, in place of polling
    (E-0339). Left: the same for subscriptions to several keyspaces (#16).
  - ~~CDC conformance tests (R-VER-7)~~: done (E-0142).

## Stage 5 — Kubernetes and operations

- **Deployment.** The Helm chart, with bootstrap through DNS and zone
  detection (R-K8S-1..5). Begun (E-0108): an image, a chart with one
  StatefulSet whose members derive their peers from their names
  (R-K8S-6), probes on the admin endpoint, a PodDisruptionBudget and
  zone spreading; CI publishes the image to ghcr.io. Membership changes (E-0113, E-0114): a pod that lost
  its volume rejoins as a new replica, and the cluster grows when the
  size is raised. Zone detection (E-0149) and removing nodes for good
  (E-0150). Next: a run on a real multi-zone cluster (T-050).
- **Operations.**
  - Rebalancing: replicas spread evenly by number and over zones (E-0263), and
    leaders over nodes (E-0089). Left, once measured to matter: balancing by
    size and load, and leaders by zone (T-056).
  - `zeta zone evacuate` (R-HA-5): done (E-0150), with both
    `--surviving` and `--to` removing the zone's nodes, whose replicas are
    made again elsewhere (E-0264).
  - Graceful drains.
- **Interfaces.** Metrics, the status endpoint and the gRPC gateway (R-OBS-*,
  R-WIRE-3, R-WIRE-5). Begun (E-0108): the admin endpoint serves
  health, readiness, Prometheus metrics (including the node's zone and region) and
  a status page; logs are JSON lines on stderr (R-OBS-2, E-0147).
  Requests are measured by stage, and slow ones explained across nodes by a
  trace id (R-OBS-4, R-OBS-5, E-0242), and traces are exported to an
  OpenTelemetry collector (R-OBS-6, E-0244). A Grafana dashboard shows
  the main ones, with traces and logs (`deploy/observability`, E-0246). The
  gRPC gateway does not exist yet (T-069).
- **Benchmarks.** The real R-PERF-1 comparison on a 3-zone cluster: against
  Postgres with a synchronous standby.

## Stage 6 — Performance and hardening

- **Storage.** Decide the storage engine (Q-5) from what earlier stages
  measured. Large values already go to blob files (E-0102); point reads
  of them read the value alone and cache it, once the cache is full
  only on its second miss (E-0297), and scans read a span per file (E-0164, E-0167, E-0172, E-0175); the rest
  of their read cost is T-043. Run blocks start on 4 KiB pages (E-0176),
  and run and blob files are read without the kernel's readahead
  (E-0177).
- **Execution model.** Thread-per-core execution and io_uring, and a
  zero-allocation hot path (R-EXEC-*). A node scales with its cores, from
  2 to 64 (R-PERF-4): benchmark at several core counts, and remove the
  shared resources each count exposes (T-040). Begun ahead of the stage:
  replica threads that each run several groups (E-0103) and strong reads off the
  replica threads (E-0104) and, if they need the disk, off the network threads (E-0337); next, applying on its own thread (T-039) for
  a single hot group.
- **Gates.** Latency gates and the accelerated soak (R-PERF-3). The
  extended tier's fuzzing on fresh seeds exists (`scripts/test-extended.sh`,
  `ZETA_SEED_BASE`); the soak does not.
- **Product.** Security (Q-8), and clients in languages other than Rust and
  Go (Q-15).

## Later, not scheduled

- **Expiry (TTL).** Done, per record: a `put` or `increment` can give a record
  a time to live, after which no read or condition finds it, and the log
  deletes it in the background (R-API-9, E-0209, E-0213). `set_ttl`
  changes it without sending the value again (R-API-10, E-0214). Left, if
  anyone needs it: a default time to live per keyspace.

- **Bulk operations.** Done: batched gets and writes, and range deletes in
  bounded steps (R-API-8, E-0157).

- **Regions (R-HA-6).** Three regions, with all leaders beside the
  application ([proposals/regions.md](proposals/regions.md), approved
  2026-12-31). To do, each a pull request, numbered as there:
  1. nodes know their region, and clients their zone: done;
  2. homes: an operator names regions, and leaders go there and return: done;
  3. copies by region, also for the meta group: done;
  4. scans go to a copy in the client's region (#272): done;
  5. strong reads do not wait for writes nobody was told of (#277): done;
  6. snapshots over long distances (#75): done;
  7. a report of where requests come from, and a metric for leaders that are
     away from home: done;
  8. one cluster over several Kubernetes clusters: *waits*;
  9. the near leader coordinates transactions between regions: done;
  10. clients give up silent connections at once (#276): done.

  What several regions need before they can be recommended to users, 1 to 4, 6 and 10,
  is built. How fast they are is calculated, not measured.

- **A standby region (Q-24),** for those who can have only two regions. It may
  fall behind a little, and a person switches to it. Needs its own design: how
  the delay is reported, how all groups go back to one moment, and how the old
  region is kept out when it returns.

- **Deferred indexes (Q-25).** Indexes declared as filled in after the
  write is acknowledged, for queries that tolerate a short lag, such as
  pollers. Needs the semantics settled in SPEC §2.1 first; likely built on
  the CDC stream (stage 4).

- **Configurable durability (Q-26).** Opt-in modes in which a write is
  acknowledged before it is on disk, for workloads that prefer lower write
  latency to surviving every failure. The default stays acknowledged only
  once on disk on a majority (proposals/durability-modes.md).
  - Done: `--ack memory`, node-wide and provisional. A write is
    acknowledged once a majority holds it in process memory; it can be lost
    only when a majority fails at once, at least one node uncleanly. A
    graceful stop loses nothing, a node that crashed recovers before it
    votes or reports ready, and a log behind its fsyncs paces writes
    (E-0185 to E-0189).
  - Left: choosing the mode per keyspace instead of per node; the `leader`
    value (the leader alone, async followers); a lag bound in time or bytes
    rather than log writes; the tests and measurements in T-088. An
    entirely ephemeral cluster is deferred.

  Benchmarks then report both modes. The relaxed mode is compared with the
  other databases in their own relaxed settings: Postgres with
  `synchronous_commit = off`, Redis with `appendfsync everysec`, RocksDB
  without a WAL sync, so the comparison stays fair.

- **Go client.** Done, in `clients/go` (E-0221): everything the Rust client
  does, and kept in step with it (R-WIRE-6). Left: tagging releases, once
  Zeta has any.
- **Client APIs.** Redesigned in both languages (E-0230, E-0231).
