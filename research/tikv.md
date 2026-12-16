# TiKV: what Zeta can learn from it

Research note for Zeta (stage 2: one 3-node Raft group, fsynced Raft log as the only WAL, redb state machine without fsync, group commit, lease-based ReadIndex). Date: 2026-12-16.

Method and confidence: most facts come from the PingCAP/TiKV docs, RFCs and blog posts linked in each section. Some Rust-source details (marked **[unverified]**) come from memory or from secondary summaries and should be checked against the raft-rs / TiKV source before they go into the spec. Items marked **[analysis]** are my own reasoning, not TiKV claims.

## 0. Summary of the shape of TiKV

```
 clients (TiDB / raw / txn client)
        |  region cache, retry on RegionError / ServerIsBusy
        v
 +----------------------------- TiKV store (one process per disk) -------------------+
 | gRPC pool -> Scheduler pool (latches, txn logic) -> Raftstore pool (raft-rs ticks, |
 |   proposals, Ready) -> StoreWriter pool (fsync raft log) -> Apply pool (RocksDB)   |
 |   Reads: UnifiedReadPool / LocalReader (lease) -> RocksDB snapshot                 |
 |   Raft log: Raft Engine (shared append-only log, 1 stream for all regions)         |
 |   State machine: ONE RocksDB for all regions (3 CFs: default/lock/write)           |
 +------------------------------------------------------------------------------------+
        ^ store + region heartbeats (10 s / 1 min)         ^ TSO (start_ts, commit_ts)
        |                                                   |
      +--------------------- PD (3+ nodes, etcd-backed) -----------------+
      | metadata, scheduling operators, TSO, ID allocation, dashboard     |
      +-------------------------------------------------------------------+
```

Defaults worth remembering (config reference: https://docs.pingcap.com/tidb/stable/tikv-configuration-file): `raft-base-tick-interval` 1 s, `raft-heartbeat-ticks` 2, `raft-election-timeout-ticks` 10 (so a 10 s election timeout), `hibernate-regions` true, `raft-entry-max-size` 8 MiB, `raft-log-gc-tick-interval` 3 s, `apply-pool-size` 2, `store-pool-size` 2, `store-io-pool-size` 1, region split size 256 MiB (was 96 MiB before v8.4). The config page alone lists roughly 250+ options.

## 1. Raftstore

### 1.1 Batch system and threading

- Raftstore is an actor system ("batch system"). Each peer is a `PeerFsm`, each peer also has an `ApplyFsm`. A small number of poller threads pull batches of messages from many mailboxes; one actor is only ever run by one poller at a time. The raftstore pool and the apply pool are both instances of it. Sources: https://tikv.github.io/doc/batch_system/index.html, https://docs.pingcap.com/tidb/dev/tune-tikv-thread-performance/
- Pipeline for a write: gRPC -> Scheduler (latches, conflict detection, turns txns into KV writes) -> Raftstore (propose, drive raft-rs, collect `Ready`) -> StoreWriter (persist Raft log) -> Apply (write to RocksDB, run callbacks). Reads go to a separate unified read pool. (tune-tikv-thread-performance, above.)
- The poll loop per batch is: collect `Ready` of every dirty peer, write all new entries in one write batch, then send messages, then hand committed entries to apply. The older deep-dive says exactly this ("write entries in one WriteBatch, then send messages, then apply"): https://tikv.org/deep-dive/scalability/multi-raft/. The point is that **one fsync amortises over every region in the batch**; this is group commit across groups.
- **StoreWriter / store-io pool.** Originally the raftstore thread itself wrote the log and fsynced. Fsync stalls then blocked ticks, message handling and proposals of every peer on the thread. The docs now offer a separate store-io pool: raftstore hands the log write to StoreWriter threads and continues, and the result comes back asynchronously. The docs say that, in theory, write latency and read tail latency improve notably, but I found **no published measurement** of the improvement (only the advice to enable it when CPU is ample and keep both pools below 80%). Source: tune-tikv-thread-performance. This maps onto raft-rs's async-ready API (`advance_append_async` / `on_persist_ready`, `persisted_messages`) **[unverified detail]**.
- Apply pipelining: apply runs on its own pool, so raft I/O and state-machine writes overlap. RFC 0112 goes further: let the leader apply entries that are committed but not yet locally persisted (`apply_unpersisted_log_limit`, default 0 = off). Safe because committed means a quorum persisted it; on restart a peer that lost unpersisted entries cannot win an election and catches up. Motivation: one slow local disk (cloud jitter) should not hold up transactions. Cost: entry cache cannot evict unpersisted entries and log GC lags. raft-rs has the matching knob `max_apply_unpersisted_log_limit`. Source: https://raw.githubusercontent.com/tikv/rfcs/master/text/0112-apply-raftlog-before-persistence.md
- Batching proposals: TiKV batches writes in the scheduler/raftstore and one `Ready` can carry many entries. raft-rs knobs that matter: `max_size_per_msg` (default **0 = one entry per message**), `batch_append`, `max_inflight_msgs` (256), `max_uncommitted_size` (default unlimited; proposals are dropped once reached), `max_committed_size_per_ready`. Source: https://raw.githubusercontent.com/tikv/raft-rs/master/src/config.rs

### 1.2 Raft Engine versus the Raft log in RocksDB

Why they moved (PingCAP via InfoQ, https://www.infoq.com/articles/raft-engine-tikv-database):
1. Write amplification: RocksDB writes each log entry to its WAL and again to an SST, then compaction rewrites it. 
2. Cloud I/O cost and fluctuating I/O volume.
3. Sorted storage is not needed for a log.

Design: BitCask-inspired. All Raft groups share one append-only log stream (rotated at a size threshold); per-group in-memory index (memtable: log index -> file/offset); writers queue, a leader writes the whole group and fsyncs once (group commit); optional LZ4 per batch above a threshold; GC (`purge_expired_files`, every 10 s) rewrites live records out of old files and returns groups whose old entries block purging; recovery scans files (hint files were dropped because they added background write I/O; recovery under 2 s for under 10 GB).

What they gained (TPC-C, 5,000 warehouses, TiKV on r5.4xlarge with gp3 EBS; numbers from the article):

| threads | engine | TpmC | p99 ms | p99.9 ms | CPU % | write MB/s |
|---|---|---|---|---|---|---|
| 50 | RocksDB | 28,955 | 79.7 | 151.0 | 420 | 98 |
| 50 | Raft Engine | 30,146 | 79.7 | 142.6 | 430 | 75 |
| 800 | RocksDB | 54,847 | 805 | 1,074 | 850 | 209 |
| 800 | Raft Engine | 56,021 | 671 | 839 | 750 | 129 |

So the honest gain is **-25 to -40% write I/O, about -20% tail latency at saturation, about +2 to 4% throughput, -12% CPU**. Modest in throughput; large in disk cost. Throughput barely moved because the Raft log was not the bottleneck of a SQL TPC-C workload; this should temper expectations for a KV benchmark but suggests the log store is not where the big wins hide.

Takeaway for Zeta: your stage-2 choice (own append-only segmented file, the only fsynced WAL) is exactly the structure TiKV migrated *to*, and it is stricter than TiKV, which still has RocksDB's own WAL for the KV engine. See 7.1 for what that means. TiKV's later RFC 0093 (per-region RocksDB "tablets") also disables the KV WAL and persists apply state in the Raft DB, i.e. converges on your design: https://raw.githubusercontent.com/tikv/rfcs/master/text/0093-rocksdb-per-region.md. A 2025 third-party post claims TiDB X moves further, with the Raft log replacing the RocksDB WAL (low confidence).

### 1.3 Hibernate regions and heartbeats

- Raft ticking costs CPU per peer even when idle; with hundreds of thousands of regions per node that dominates. Hibernate (RFC 0023, https://raw.githubusercontent.com/tikv/rfcs/master/text/0023-hibernate-raft.md) stops ticks on idle groups (states Ordered/Chaos/Idle plus PreChaos); the leader still sends rare heartbeats. Wake-ups on proposals, vote messages, splits, merges, compactions.
- **Stated drawback in the RFC itself: recovery from a leader failure may take longer**, and followers must only stay calm if network and clock behave. Spurious campaigns are possible on clock trouble. Cold-start CPU is an open issue.
- TiKV did not do store-level coalesced heartbeats in raft-rs; it merges *messages* in gRPC batches (RFC 0004 batch client messages) and hibernates instead. The RFC explicitly notes packet merging "does not reduce raftstore CPU". Coalescing at the store level (CockroachDB-style) is a design that keeps fast failover but costs a store-liveness mechanism. **[analysis]** For Zeta, whose requirement is fast failover, hibernation is the wrong first tool.
- Massive-regions guidance (https://docs.pingcap.com/tidb/dev/massive-regions-best-practices; page did not load for me, so the following is the known gist **[unverified]**): raise `raft-base-tick-interval`, enable hibernate, merge small regions, use larger regions, increase raftstore threads. Default region size has been raised (96 -> 256 MiB) and RFC 0082 adds dynamic region size, which confirms that **per-region fixed cost is the scaling limit**.

## 2. Reads

### 2.1 Lease read in TiKV

- TiKV does not use raft-rs's `LeaseBased` heartbeat lease. It keeps its own `LeaderLease` in raftstore **[unverified: I believe TiKV runs raft-rs in `Safe`/ReadIndex mode and implements the lease itself; check `components/raftstore` and its config before relying on this]**. The documented design (https://tikv.org/blog/lease-read/): the lease is renewed by *writes*, not heartbeats: when a write is proposed the leader records "now" as lease start, and renews after it applies. Max lease is a fixed 9 s against a 10 s election timeout (election timeout divided by a drift bound). It uses the monotonic *raw* clock (immune to NTP slewing).
- Local reader (RFC 0017, https://raw.githubusercontent.com/tikv/rfcs/master/text/0017-local-reader.md): reads bypass the raftstore thread via a `ReadDelegate` sharing an atomic lease with the peer. Preconditions: is leader, **applied index's term == current term**, lease valid; the lease is checked again **after** taking the snapshot. Anything else falls back to the raftstore (ReadIndex).
- A `Suspect` lease state exists because transfer-leader lets the target campaign *without waiting for the election timeout*, which breaks the "old lease expires before a new leader exists" assumption (secondary source: https://xieyu.github.io/blog/tikv/leader_lease.html). Local reads are also refused while a split or merge is in flight (old leader may think it still owns the split range; merge target may be ahead). The RFC says maintaining peer/delegate sync is hard: "any change to Raft logic must account for lease expiration".
- Real bugs: tikv/tikv#9351, "stale read when using read_index request": a ReadIndex returned a stale index right after a leader transfer (confirmed major Raft bug, closed mid-2021 by PR #9549; related #9208). Changelog also lists a follower-read-stale-after-leader-change fix (#6343). Source: https://github.com/tikv/tikv/issues/9351. Also, the Jepsen analysis of TiDB 2.1.7 found other problems (https://jepsen.io/analyses/tidb-2.1.7) but those were mainly transactional.

### 2.2 raft-rs `ReadOnlyOption::LeaseBased` specifically

Documented in raft-rs (https://raw.githubusercontent.com/tikv/raft-rs/master/src/read_only.rs, config.rs): `Safe` is "the default and suggested option"; `LeaseBased` "can be affected by clock drift", and "if the clock drift is unbounded, leader might keep the lease longer than it should (clock can move backward/pause without any bound). ReadIndex is not safe in that case." It requires `check_quorum = true`.

My analysis **[analysis, verify against src/raft.rs]** of why this is thinner than it looks:
1. raft-rs has no wall-clock lease: "lease" is implicit. A leader keeps serving until its own `tick` runs `check_quorum_active` and steps down; that check fires once per election timeout. So a partitioned leader can legitimately serve reads for up to roughly one election timeout *plus* however long it takes to tick, while a follower may already have campaigned after one timeout since last hearing (randomised in [et, 2et)). The window is "timeout-granular" and there is no safety margin for drift.
2. Any stall of the thread that drives ticks (GC pause, VM freeze, fsync stall, a blocking redb call) delays the step-down, but not the reads, if reads are served from another thread or the same thread right after resuming. The check must compare a monotonic timestamp **at serve time**, not "am I still leader in raft state".
3. Leader transfer (`TimeoutNow`) bypasses the follower-side "leader recently heard" protection (the in-lease vote rejection), so the new leader can exist while the old one is within its lease. The old leader must stop serving local reads as soon as it begins a transfer (what TiKV's `Suspect` does).
4. A new leader must not serve reads until it has committed an entry in its term (applied-index term == current term, same precondition as TiKV's local reader). raft-rs itself queues ReadIndex until then (`max_pending_read_index_size`, default 1 MiB, drops beyond).
5. `pre_vote` and `check_quorum` both default to false in raft-rs; TiKV enables them **[unverified]**, you must too.

### 2.3 Follower and stale reads

- Follower read in TiKV = ReadIndex RPC to leader then wait for local apply: one extra round trip to the leader, so it helps load distribution and reads in a nearby zone only for larger reads; docs say small point queries get slower (https://docs.pingcap.com/tidb/stable/follower-read). Zeta consequence: follower reads are a throughput tool, not a latency tool.
- Stale read / safe-ts: followers track a `resolved_ts`/safe-ts so reads at `ts <= safe_ts` are served locally without ReadIndex (RFC 0113 "follower read cache" and the TiDB stale-read docs; details not read). With an HLC and a closed-timestamp scheme this is the natural cheap-follower-read feature; a prerequisite for CDC resolved timestamps too (TiKV's CDC uses the same resolved-ts machinery). **[analysis]**

## 3. Region split/merge and PD

- A region splits at ~`region-max-size` (default 256 MiB split / 1.5x max) after a periodic `split-region-check-tick-interval` (10 s) scan; split is a Raft command applied atomically by all replicas (batch split RFC 0006). Load-based splitting exists (RFC 0045) for hot ranges. Merge is a two-phase `PrepareMerge`/`CommitMerge` across two groups and is the most intricate part: RFC 0112 keeps waiting for persistence only for `PrepareMerge`, and the lease code refuses local reads during merge.
- PD: collects store heartbeats (10 s) and region heartbeats (the leader reports peers and traffic; default tick 1 min), turns them into operators (`AddReplica`, `RemoveReplica`, `TransferLeader`) delivered in heartbeat responses. Balances leaders, storage, hot spots; respects labels (zone/rack). A store stays "Down" for `max-store-down-time` = **30 minutes** before replicas are rebuilt elsewhere. Source: https://docs.pingcap.com/tidb/stable/tidb-scheduling.
- Important: **leader failover does not involve PD**. Raft elects a new leader (election timeout default 10 s!); PD only handles *re-replication*, intentionally slowly. Zeta's "fast failover" therefore lives entirely in the election timeout and lease design, not in the placement service.
- PD as single point of coordination: PD is an etcd-backed 3-node service. Its TSO leader suffered from gRPC connection/CPU load with many TiDB clients (RFC 0078 TSO Follower Proxy and client batching) and the whole thing was recently split into TSO and scheduling microservices because "heavy load on PD causes long-tail TSO latency", and a scheduling failure could make the cluster unavailable (https://docs.pingcap.com/tidb/stable/pd-microservices). The docs themselves call microservice mode experimental and costly in operations.
- Per-node shared RocksDB hurts: RFC 0093 documents that more SSTs increase lock contention, snapshot apply or peer removal reshapes the LSM and triggers large compactions, and scheduling jitters. Their fix is a RocksDB instance per region ("tablet"), at the cost of more memory for memtables/bloom filters.

## 4. Transactions

- Percolator (https://tikv.org/deep-dive/distributed-transaction/percolator/): `start_ts` and `commit_ts` from PD's TSO; three CFs (default: key+start_ts -> value; lock; write: key+commit_ts -> record). Prewrite all keys (primary + secondaries), commit primary, then asynchronously commit secondaries. Reads that hit a lock must resolve it by checking the primary. This costs 2 sequential round trips to the commit decision plus TSO fetches (2 per txn).
- Async commit + 1PC (design: https://tikv.github.io/sig-transaction/design/async-commit/initial-design.html): the primary lock lists all secondaries; once all prewrites succeed the txn is decided and the client can return before the commit phase. Commit ts = max over keys of `min_commit_ts`, each computed in prewrite as `max(max_read_ts + 1, start_ts-ish, TSO lower bound)`. **`max_ts`** (largest read timestamp seen on this region) must be tracked in memory, and **re-initialised from PD on leader change/startup**; a read at ts T blocks if a pending async-commit lock could commit below T. Recovery uses `CheckSecondaryLocks`. 1PC: a single-region txn commits in prewrite. Fallback when `min_commit_ts` would exceed `max_commit_ts`.
- Timestamp subtlety (https://tikv.github.io/sig-transaction/design/async-commit/globally-non-unique-timestamps.html): once commit ts is computed locally, it is no longer globally unique, so a *rollback record* (keyed `key@start_ts`) and a *commit record* (`key@commit_ts`) can collide. They solved it with a `has_overlapped_rollback` flag on the commit record, and by making a rollback push `max_ts`. External consistency (causal order across independent txns) needs a TSO-derived lower bound fetched *before* prewrite, otherwise only causal consistency with the "linearizable but not external" trade. They also explored Lamport clock + node id timestamps (essentially HLC) and conclude it gives up strict linearizability.
- Compared with Zeta (HLC + non-interactive parallel commit): 
  - You avoid the 1-2 TSO round trips and PD as hot dependency: a real latency win, and a good reason for HLC. 
  - You inherit the burden TiKV avoids by having a TSO: **uncertainty intervals / max clock offset** for reads (restarts or waiting) and a bound on the clock offset enforced at node level (CockroachDB-style self-fencing). TiKV has none of this machinery. **[analysis]**
  - Non-interactive transactions remove the biggest source of Percolator complexity (long-lived locks, lock resolution by readers of crashed clients, heartbeats to keep txns alive); evaluate whether a parallel commit across ranges still needs staged intents/locks, or can use the Raft log of a single "coordinator" range as the decision record.
  - Keep the read-timestamp high-water mark (`max_ts`) as an explicit, persisted-or-reconstructable per-range value. Leader/lease change: set it to `hlc.now() + max_offset` (or at least the old lease's expiry) so a new leaseholder never commits below a read served by the old one.
  - Make timestamps unique (HLC + node id tiebreak, or a per-range sequence) so rollback and commit records cannot collide; this is a design decision TiKV had to bolt on later.

## 5. Performance

- Official raw KV numbers (TiKV 5.1 docs, 3 nodes, 40 vCPU E5-2630v4, 64 GiB, NVMe, go-ycsb, 10M records): about **212,000 get/s (workloadc)** and **43,200 updates/s (workloada)** with average latency under 10 ms at high load; docs add that write latency grows much faster than read latency under heavy write. No txn KV numbers on that page; I found no official txn KV benchmark. https://tikv.org/docs/5.1/deploy/performance/overview/. Those figures are old and heavily loaded (high thread counts); they say almost nothing about p99 at moderate load. Update throughput of ~43K/s for 3 replicas on NVMe is low enough that "beat TiKV" is a modest bar; Postgres on one node may well be higher. **[analysis]**
- Tail latency problems they hit, all around the shared RocksDB:
  - **Write stalls on compaction debt / L0 / memtables.** RFC 0067 (https://raw.githubusercontent.com/tikv/rfcs/master/text/0067-substitute-rocksdb-write-stall.md): RocksDB's stall cuts rates sharply (default delayed write rate 16 MB/s, independent of disk capacity) and a stalled raftstore thread then misses ticks, causing election timeouts. Solution (TiKV 6.1): disable RocksDB stalls (huge thresholds), throttle at the scheduler on leaders: discard probability a smoothed sigmoid of pending compaction bytes, AIMD (x1.2 up / -5 MB/s steps) on L0/memtable counts, a 100 MB pending-write reservoir that returns `ServerIsBusy`, reject at full disk, memory-quota feedback. Because the whole node shares one RocksDB, one hot region stalls all regions.
  - **SST ingestion stalls** blocking all foreground writes: fixed by non-blocking flush and range latches; P9999 write-thread wait went 25 ms -> 2 ms, P99 write latency 2-4 ms -> 1 ms (https://pingcap.com/blog/how-to-troubleshoot-rocksdb-write-stalls-in-tikv).
  - **Disk jitter on one node slowing distributed txns**: slow-score detection (`inspect-interval`, score 1-100, >= 80 slow) and `evict-slow-store-scheduler` moving leaders away; apply-before-persist (RFC 0112); store-io pool. Leader eviction itself queues behind the slow I/O unless store-io is enabled.
  - Raft log GC and snapshot generation/application (compaction-heavy on LSM) and region scheduling jitter led to tablets.
- Their lessons in one line: **in a multi-tenant shared storage engine, background work (compaction, ingestion, snapshots) is the tail-latency source, and the cure was to move admission control above the engine and to isolate raft threads from engine stalls**.

## 6. Operations

- Components: PD (3+ nodes), TiKV (3+), TiDB (stateless SQL), optional TiFlash, TiCDC, monitoring (Prometheus/Grafana). Installed via `tiup` or the TiDB Operator on Kubernetes (CRDs, StatefulSets, local PVs recommended for TiKV; https://docs.pingcap.com/tidb-in-kubernetes/stable/tidb-operator-overview). Even a small cluster is 7+ processes. Config: roughly 250+ TiKV options, many interacting (thread pools, RocksDB per CF, flow control), with docs telling users to watch Grafana CPU and tune pool sizes by percentages (e.g., "keep StoreWriter and Raftstore CPU below 80%").
- Observations for Zeta's zero-config goal: TiKV demonstrates what *not* to do: user-tuned pool sizes, user-tuned region sizes, user-tuned lease/election timers, and PD as an extra stateful cluster with its own operator. Election timeout default 10 s is far from "fast automatic failover".

## 7. Lessons for Zeta

### 7.1 Stage 2 durability and apply ordering (spec-relevant)

1. **Applied-index durability and log truncation.** With a WAL-less state machine, raft log segments may only be truncated up to the applied index of the *last durable checkpoint* of redb, never the in-memory applied index. TiKV's Raft Engine has a purge that returns groups blocking old files; you need an equivalent "who is holding log segments" metric. Persist the applied index inside the same redb transaction as the applied batch, and pass it as raft-rs `Config.applied` on restart (otherwise raft-rs re-delivers entries, and apply must be idempotent anyway). **[analysis; also check redb's guarantees for non-durable commits: a crash must roll back to the last durable commit, never to a torn state.]**
2. Raft log hard state (term, vote, commit) must be persisted in the same fsync as the entries before acknowledging votes/appends; raft-rs's `Ready` contract (persist, then send `persisted_messages`) must be encoded as a type-level or assertion-guarded step.
3. Snapshots of redb state for slow followers: raft-rs asks for a snapshot via `Storage::snapshot`; with a COW B-tree the checkpoint file is nearly a snapshot but must be tied to an applied index. TiKV's RFC 0093 says tablets make this "a checkpoint instead of a scan" and apply a snapshot by rename. Prefer the same.
4. **Never run fsync, redb commit or any blocking I/O on the thread that ticks raft-rs.** This is the clearest TiKV lesson (store-io pool, RocksDB stall incident). Concretely: (a) raft thread: ticks + `Ready` handling, no blocking I/O; (b) log-writer thread: group commit + fsync, using raft-rs's async-ready API; (c) apply thread: redb writes; (d) a separate path for lease reads. Under DST this is naturally expressed as separate actors.
5. Consider (later, behind a flag) RFC 0112's apply-before-local-persist for the leader: a 3-node cluster has 2-of-3 quorum, so a slow leader disk should not gate apply when followers have persisted. Not for stage 2; record in EVOLUTION as a known option.
6. Bound the pipeline: raft-rs `max_uncommitted_size`, `max_inflight_msgs`, `max_size_per_msg` (set it; 0 means one entry per message), `max_committed_size_per_ready`, plus explicit **apply-lag backpressure** and a bounded group-commit queue returning `Busy`/retry-after rather than queueing. TiKV's flow-control history (scheduler-level `ServerIsBusy`, AIMD) shows the correct place for admission control is above the log and the engine, not inside the engine. redb has no compaction stalls, but checkpointing, page-allocator growth/fragmentation and large-batch apply can create the same stall pattern; measure apply latency percentiles per batch from day one.

### 7.2 Reads

7. **Do not use raft-rs `ReadOnlyOption::LeaseBased` as the safety mechanism.** Implement a leader lease in Zeta: leader records the monotonic send-time of each heartbeat/append round; lease_end = (earliest quorum-acked send time) + (election_timeout - max_drift margin). Serve a read only if `now_monotonic < lease_end`, the leader's applied index is at least the commit index captured at read start, the applied entry's term == current term (a no-op committed in term), no leader transfer in progress, and re-check lease **after** reading (TiKV local reader does both). Pair with `check_quorum=true`, `pre_vote=true`. Fall back to `Safe` ReadIndex (one heartbeat round) when the lease is not valid. Make "ReadIndex after transfer-leader" and "lease read in minority partition after pause" explicit DST scenarios (cf. TiKV #9351).
8. Plan for the "leaseholder separate from Raft leader" model Zeta describes: if the lease is the unit of read authority (Cockroach-style), tie lease acquisition to a Raft entry and make `max_ts` handoff part of it (see 4). If lease == leader (TiKV-style), transfers need the Suspect-style fence.
9. Clock assumptions go into the spec: max drift rate, max offset, detection and fencing (self-shutdown when offset exceeds bound).

### 7.3 Multi-Raft readiness (not stage 2 but constrain it now)

10. **One redb database has one writer.** If many ranges share one redb, all applies serialise through one write transaction, a smaller version of TiKV's shared-RocksDB interference problem (RFC 0093). Decide early: per-range redb files (or per-shard), with a group-commit across ranges per fsync *for the Raft log* (Raft Engine style, one shared log stream with per-range indexes), and no fsync in the state machine. Keep the stage-2 log file format already multi-group (group id in record header) even with one group so you do not need an on-disk format change (human-gated) later.
11. Per-range fixed cost limits range count: TiKV pushed region size from 96 to 256 MiB and invented hibernation and dynamic region size. Start with large ranges, make tick cost proportional to *active* ranges, and favour store-level coalesced heartbeats over hibernation (hibernation lengthens failover by design).
12. Metadata/placement: avoid a separate PD-like cluster. TiKV's PD needed TSO batching, follower proxy, and then microservices. HLC removes the TSO; keep range metadata in a meta range of the same Raft system, cached by clients with retry on `NotLeaseholder`/`RangeMoved`, and keep placement off the hot path. Decouple failover (Raft, seconds) from re-replication (scheduler, minutes; TiKV default 30 min `max-store-down-time`).
13. Self-detect slow disks: TiKV added slow score and leader eviction after the fact. Cheap for Zeta: track fsync latency EWMA/percentiles on the log writer and step down/transfer leadership if p99 exceeds a bound (needs care: eviction must not queue behind the slow disk).

### 7.4 What to adopt, avoid, and add to docs

- **Adopt**: shared append-only Raft log with group commit and per-group in-memory index (Raft Engine model); dedicated I/O thread; local-reader style lease read with double check; scheduler-level admission control returning `Busy`; large ranges; max_ts handoff; split/merge as ordinary Raft commands; unique timestamps; checkpoint-as-snapshot.
- **Avoid**: a shared general-purpose LSM for all ranges; hibernation as the idle-cost solution; election timeouts of ~10 s; thread-pool sizing knobs exposed to users (R-K8S-4); leaving raft-rs defaults (`pre_vote`, `check_quorum` off; `max_size_per_msg` = 0; unbounded `max_uncommitted_size`); TSO-like hot-path central services; RocksDB-style compaction debt controls (your COW design should have none, and you should keep it so).
- **Be careful with the Raft Engine dependency**: it is a mature option but a new crate needs human approval, and its throughput gain over a simple log was small in TiKV's own numbers (+2 to 4%); what mattered was write I/O volume and tail latency. A 300-line segmented log with fdatasync, preallocation and checksums is probably enough for stage 2; revisit at multi-group time.
- **Spec/roadmap additions to propose**: (a) a requirement that no blocking I/O occurs on the raft driver thread; (b) lease read safety conditions (list in item 7) and a clock-offset bound; (c) log truncation never past the durable checkpoint's applied index; (d) bounded proposal/apply queues with explicit `Busy` semantics and a test that tail latency stays bounded during checkpoint; (e) DST scenarios: leader pause longer than the lease, leader transfer during lease reads, slow-disk leader, crash between redb commit and checkpoint; (f) an EVOLUTION entry citing TiKV's RocksDB stall/flow-control history as the reason admission control sits above the engine; (g) a roadmap item to benchmark **p99.9 under a checkpoint/snapshot**, not only mean throughput.

## 8. Source list

- TiKV Multi-Raft deep dive: https://tikv.org/deep-dive/scalability/multi-raft/
- Thread pools: https://docs.pingcap.com/tidb/dev/tune-tikv-thread-performance/
- Config reference: https://docs.pingcap.com/tidb/stable/tikv-configuration-file
- Raft Engine (InfoQ/PingCAP): https://www.infoq.com/articles/raft-engine-tikv-database ; repo https://github.com/tikv/raft-engine
- RFCs: https://github.com/tikv/rfcs/tree/master/text (0004, 0006, 0017, 0023, 0045, 0067, 0078, 0082, 0093, 0112, 0113)
- Lease read: https://tikv.org/blog/lease-read/ ; https://xieyu.github.io/blog/tikv/leader_lease.html ; issue https://github.com/tikv/tikv/issues/9351
- raft-rs: https://github.com/tikv/raft-rs (src/config.rs, src/read_only.rs)
- Follower read: https://docs.pingcap.com/tidb/stable/follower-read
- Async commit: https://tikv.github.io/sig-transaction/design/async-commit/initial-design.html and .../globally-non-unique-timestamps.html
- Percolator: https://tikv.org/deep-dive/distributed-transaction/percolator/
- PD: https://docs.pingcap.com/tidb/stable/tidb-scheduling ; https://docs.pingcap.com/tidb/stable/pd-microservices ; https://docs.pingcap.com/tidb/stable/tidb-architecture
- Write stalls: https://pingcap.com/blog/how-to-troubleshoot-rocksdb-write-stalls-in-tikv
- Benchmarks: https://tikv.org/docs/5.1/deploy/performance/overview/
- TiDB Operator: https://docs.pingcap.com/tidb-in-kubernetes/stable/tidb-operator-overview
- Jepsen on TiDB 2.1.7: https://jepsen.io/analyses/tidb-2.1.7
