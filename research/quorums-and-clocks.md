# Quorums, erasure coding and clocks: what Zeta can learn from them

Zeta is a distributed key-value database in Rust (Multi-Raft over raft-rs, one fsynced log per node, leader leases, RPO 0, hash partitioning, HLCs, deterministic simulation, cross-region later). Date: 2026-12-17.

## Method and confidence

No code run. A verification pass on 2026-12-17 read CockroachDB's follower-reads documentation and the Aurora abstract page; the Aurora, CRaft, Spanner and HLC papers were not readable, so their facts stay **[unverified]**.

Sources:
- Verbitski et al., "Amazon Aurora: design considerations for high throughput cloud-native relational databases" (SIGMOD 2017), and "...on avoiding distributed consensus for I/Os, commits, and membership changes" (SIGMOD 2018).
- Wang et al., "CRaft: an erasure-coding-supported version of Raft for reducing storage cost and network cost" (FAST 2020), https://www.usenix.org/conference/fast20/presentation/wang-zizhong
- Erasure-coded Paxos: "RS-Paxos" (Mu et al., HPDC 2014), "Giza" (Chen et al., NSDI 2017).
- TiKV witness and learner docs, https://docs.pingcap.com/tidb/stable/ (learner and witness replica pages) **[unverified]**; CockroachDB non-voting replicas and the "Follower reads" docs, https://www.cockroachlabs.com/docs/stable/
- Corbett et al., "Spanner" (OSDI 2012) for TrueTime; Kulkarni et al., "Logical physical clocks" (HLC, OPODIS 2014); Du, Elnikety, Roy, Zwaenepoel, "Clock-SI: snapshot isolation for partitioned data stores using loosely synchronized clocks" (SRDS 2013); CockroachDB blog and design for max-offset uncertainty intervals; Liu et al. "Leader leases" etc.
- Amazon Time Sync Service (PTP hardware clocks), Google Cloud time sync, and Meta's chrony/PTP posts; Linux `CLOCK_MONOTONIC_RAW`.

## 0. Overview

```
 Aurora:   6 copies, 2 per AZ x 3 AZ. Write quorum 4/6, read quorum 3/6.
           survives an AZ loss + 1 node (reads) / an AZ loss (writes).
           storage nodes ack redo log records; database tier tracks the quorum itself.

 Witness / learner:  voter w/o state machine (log only, trims quickly)  |  non-voter copies

 Clocks:  HLC (physical + logical, uncertainty window = max offset)
          TrueTime (GPS/atomic, epsilon ~1-7 ms, commit-wait)
          Leader lease (monotonic local duration, bounded rate drift only)
```

## 1. Aurora quorums

- Six copies in three AZs (two each); write quorum 4/6, read quorum 3/6 (Vw + Vr > V and Vw > V/2). Tolerates loss of an AZ and an additional node without losing **read** ability (no data loss), and an AZ loss without losing **write** ability. A "repair" of a segment is fast because data is split into 10 GB **protection groups/segments**, so mean time to repair is about 10 s on 10 Gbps links, which keeps the chance of a double fault low.
- Writes: the database sends redo records to six storage nodes, which ack once the record is durable; the database tracks the **VDL/VCL** (volume complete LSNs) itself, so there is no consensus among storage nodes per write (the database is the single writer; membership is via epoch numbers and quorum-set changes). This is **Flexible-quorum + single writer** rather than Raft.
- Latency: the commit waits for the 4th fastest of 6 acks, which cuts tail latency (**the 4th of 6 hides two stragglers**), compared with 2nd-of-3 for Raft, where the 2nd fastest is the median-of-3 (hides one straggler). Their measurements (SIGMOD 2017, r3.8xlarge) show write throughput 5x MySQL; those are vendor numbers and also reflect the log-is-the-database architecture.
- Aurora has a single writer, so it needs no consensus on the log order; this does not carry over to multi-writer hash-partitioned ranges without a leader.
- Zeta fit **[analysis]**: 3 replicas in 3 AZs with majority 2/3 hides one straggler; 5 replicas in 3 AZs (2+2+1) with commit on 3 hides two. Raising the replication factor to 5 costs 67% more storage and network but halves the probability that one slow node affects the p99; whether it's worthwhile for the tail has to be measured. A Flexible Paxos quorum (see consensus-paxos-family.md) generalises this.

## 2. Erasure-coded consensus

- **RS-Paxos (2014), CRaft (FAST 2020), Giza (NSDI 2017)**: instead of replicating full copies, split a command into k data and m parity shards, give one shard to each replica. With N nodes and k data shards, the commit quorum has to be larger (about (N + k)/2 rather than N/2+1 ) so that any reachable quorum can reconstruct the value. CRaft: leader does full replication if enough nodes are available (fast path, same as Raft with F+k quorum for erasure-coded) and falls back to full-copy replication when too few are alive, preserving availability. Reports (FAST 2020, on a 5-node cluster in the authors' lab): up to about **66% less network traffic and storage** for large values and **up to ~2x write throughput** with 1 MiB or bigger values **[unverified numbers]**.
- Costs: higher commit quorum (so lower availability for the same N), a read from a follower requires reconstruction, CPU for encoding, the log is not a plain log (CDC, snapshots, and follower reads get complicated), a more complex membership change. Gains appear only with **large values** (tens of KiB and up). Zeta targets 1 KiB-ish values: benefit **negligible**. For N = 3, erasure coding gives (k=2, m=1): quorum 3 of 3: no failure tolerance in the fast path.
- **[analysis]** Not useful for ledgers and payments (small records) and **raises latency** (tail set by the slowest node) in the fast path.

## 3. Witness and learner replicas

- **Learner/non-voting replicas** (TiKV, CockroachDB non-voting, etcd learners): receive the log but do not vote; used for catch-up before promotion, for read replicas close to clients, and for analytics. They do not affect the commit latency. Cheap to add in raft-rs (learners are supported by raft-rs `ConfChange` AddLearnerNode).
- **Witness replicas** (TiKV witness: vote and hold the log but no state machine/apply; PingCAP says witness reduces cost for a third AZ; CockroachDB has none yet): the replica stores only the log tail (trimmed as soon as the data replicas have applied it), the data is not kept. Saves a full copy in the third AZ while keeping a majority 2 of 3. Weakness: a witness cannot become the leader (no state), and if one data replica fails the witness holds the only other copy of the unapplied tail but no data; recovery after the second failure needs the full copy. **[unverified details]**
- Fit **[analysis]**: with 3 AZs and a ledger target, storing the third copy on a witness cuts storage by a third at the same quorum math. Zeta's engine has no WAL of its own: a witness only needs the Raft log (cheap), which fits Zeta unusually well. It conflicts with RPO 0 under a double failure only in the sense that a witness is not a full copy. Needs raft-rs support for a non-applying voter: the voter just never applies, but has to hold entries until the data replicas have applied them (a log-retention rule) **[unverified]**.

## 4. Leases and clocks

### 4.1 Leader leases

- Leader lease: the leader may serve reads locally while it knows no other leader can be elected. Safe if the **drift in clock rate** between nodes is bounded (not the offset). The lease is shorter than the follower's election timeout by the drift bound, measured on **monotonic clocks**, and renewed by successful heartbeat/write rounds. Zeta's R-HA-2a does this, counted in local Raft ticks. TiKV's experience (research/tikv.md): real bugs with transfer-leader and splits, and `LeaseBased` ReadIndex unsafe in raft-rs. CockroachDB also ships a lease protocol with **expiration-based** and later **leader leases** (v24.x: lease tied to Raft leadership, "store liveness" support) **[unverified]**, and removed some stale-read windows.
- Failover cost: after a leader crash the new leader must wait out the old lease before serving reads, so **read unavailability = election timeout + lease remainder** (seconds in TiKV (9 s lease), sub-second to seconds with tuned values). Tail latency during failover is dominated by this window; shortening needs tight election timeouts, which raise false positive elections under GC or I/O pauses.
- An alternative to avoid the wait: new leader serves reads through a ReadIndex round immediately (does not need the old lease to expire if it never relied on the lease for old reads: the **old leader checks its lease; a new leader does not need to wait if it serves reads only via a quorum round until the old lease is safely over**). Zeta's SPEC does this (ReadIndex when no lease).

### 4.2 HLC and hybrid clocks

- HLC (Kulkarni 2014): (physical, logical) timestamps that are always >= physical time, causality-preserving, bounded divergence from wall time. Used by CockroachDB (with a **max clock offset** of 500 ms default; reads inside the uncertainty interval of a value's timestamp may restart, and nodes shut down if their offset exceeds 80% of the max offset), YugabyteDB, MongoDB (cluster time), and Zeta (SPEC R-TXN). It needs no special hardware; stale/uncertainty restarts are the price and they hit latency at the tail on skewed clocks.
- Clock-SI: snapshot reads at a timestamp read from the local clock, with a delayed read if the partition's clock is behind. Same idea as the HLC uncertainty wait, without a central timestamp oracle. Compared with TiDB's **TSO** (central oracle, +1 RTT per transaction, simple), HLC saves the oracle round trip.
- **TrueTime** (Spanner): GPS and atomic-clock receivers in every datacenter, epsilon (uncertainty) about 1 to 7 ms; writes **commit-wait** for epsilon, so strict serializability without coordination of reads: read-only transactions at TrueTime-now are served from any replica that is caught up, with **local reads in every region** (a replica serves a read at timestamp t when its **safe time** has passed t). Cloud equivalents: AWS Time Sync (PTP, offsets under ~100 microseconds on supported instances) and Google Cloud offer tightly synchronised clocks, so a Spanner-like bound of ~1 ms is **possible on cloud VMs** with a dedicated source; Kubernetes operability becomes dependent on node time sources, which conflicts with "zero config" **[analysis]**.
- **[analysis]** For Zeta: HLC with a conservative max offset is right; an optional uncertainty/commit-wait mode could use cloud PTP when detected (no configuration knob: only auto-detect and a tighter default). Commit-wait on small epsilon adds up to a few ms to writes; Spanner only waits for cross-range transactions, so this is a **cross-range** cost.
- **Closed timestamps / safe time** (Spanner, CockroachDB follower reads, YugabyteDB): the leader promises no new writes below T; followers serve reads at <= T locally. This gives **local reads on followers**, cheap in same-region deployments and valuable cross-region (read latency from tens of ms to under 1 ms), at the price of staleness (CockroachDB: the closed timestamp lags current time by a target interval, and its docs recommend exact-staleness reads at least 4.2 s in the past; the default interval itself is not stated on that page) **or** of waiting when the follower asks the leaseholder for a **strong** read. Zeta's SPEC §3 read modes already contain a bounded-staleness mode; this is the mechanism to implement it.

## 5. Benchmarks and how to run them

- Published: Aurora (vendor, SysBench 5x MySQL; no relevance to Zeta's KV), CRaft (own cluster, big values), Spanner (Google, no external replication), CockroachDB (vendor TPC-C; follower reads docs).
- Ourselves: **CockroachDB** (Docker, BSL/CCL license) for follower reads and leader leases under a latency model; a TiKV **witness** setup (PD config, not trivial) **[unverified]**; Aurora is not available outside AWS. CRaft has no maintained implementation **[unverified]**. The most informative experiment is **in Zeta's simulator**: model 3 versus 5 replicas with a slow-node fault injector and measure p99/p99.9 commit latency, the "4th of 6" experiment.
- Settings: fsync on, 1 KiB values, same instance types in 3 zones, injected stragglers (a 20 ms stall on 1% of fsyncs).

## 6. What Zeta should take (ranked)

1. **Follower reads via closed timestamps** for bounded-staleness and later cross-region local reads. Effect: read throughput spread, local reads in other regions. Effort: medium; touches wire protocol (new read mode and a closed-timestamp field in heartbeats) so gated; no on-disk change. Biggest practical win for the "local reads" question.
2. **Experiment with 5 replicas, commit on 3** (Aurora-style straggler hiding) in the simulator and on real disks: measure p99 improvement against the +67% storage. Effort low (a configuration of the replica set; raft-rs supports it); no format change.
3. **Witness replica** for the third AZ: cuts storage cost, matches a log-only design. Effort medium to high; consensus-gated; evidence from TiKV is vendor documentation only. Revisit after item 1.
4. **Learner replicas** as the catch-up and read-replica mechanism (cheap, already in raft-rs).
5. **Optional bounded clocks** (cloud PTP detection) for shorter uncertainty on cross-range transactions; effort medium; risk to zero-config; defer.
6. **Faster failover without false elections**: store-level liveness and lease tied to leadership (CockroachDB leader leases) so that read unavailability after failover is shorter than election timeout + lease. Effort high, consensus-gated; worth a design note after measuring Zeta's present failover tail.

## 7. What Zeta should not take

- Erasure-coded Raft (values too small, bigger quorums, complexity in snapshots and CDC).
- TrueTime-style commit-wait on all writes (only cross-range at most).
- A central timestamp oracle (TSO): extra RTT and a new critical component, against HLC already in the spec.
- Aurora's design as is (single writer, depends on a smart storage tier).

## Verification (2026-12-17)

Confirmed from https://docs.cockroachlabs.com/docs/stable/follower-reads: any replica can serve a read at or below the range's closed timestamp; the leaseholder advances it continuously; writes at or below it are pushed to a higher timestamp; exact staleness (`follower_read_timestamp()`) versus bounded staleness (`with_min_timestamp()`, `with_max_staleness()`, single row, no index join; can be served locally during partitions). Not confirmed: Aurora 4/6 quorums and its benchmark figures (the abstract page only confirms asynchronous consensus on durable state and 18 months in production), CRaft savings, TiKV witness behaviour, HLC max-offset defaults, TrueTime epsilon. The ranking is unchanged; follower reads via closed timestamps stay first.
