# Chain replication, Hermes and primary-backup: what Zeta can learn from it

Zeta is a distributed key-value database in Rust (Multi-Raft over raft-rs, leader leases, RPO 0, hash partitioning, deterministic simulation). Date: 2026-12-17; updated 2026-12-16 (later session: see section 10 for chain-shaped data flow *inside* a Raft group).

## Method and confidence

No code was run. A verification pass on 2026-12-17 reached the Hermes abstract and search summaries; the CRAQ, Aurora and FoundationDB papers could not be read (PDF text not extractable), so those facts stay **[unverified]**; my own reasoning is **[analysis]**.

Sources:
- van Renesse and Schneider, "Chain Replication for Supporting High Throughput and Availability" (OSDI 2004).
- Terrace and Freedman, "Object Storage on CRAQ" (USENIX ATC 2009).
- Katsarakis et al., "Hermes: a fast, fault-tolerant and linearizable replication protocol" (ASPLOS 2020), https://hermes-protocol.com/ and https://arxiv.org/abs/2001.09804
- Kafka design docs (replication, ISR, KIP-500/KRaft, KIP-966 ELR): https://kafka.apache.org/documentation/#replication
- FoundationDB: "FoundationDB: a distributed unbundled transactional key value store" (SIGMOD 2021), https://www.foundationdb.org/files/fdb-paper.pdf
- Microsoft: "PacificA: Replication in log-based distributed storage systems" (2008); Azure Storage SOSP 2011.
- Corfu: Balakrishnan et al., "CORFU: a shared log design for flash clusters" (NSDI 2012).

## 0. Overview

```
 Chain replication:  client -w-> HEAD -> M -> TAIL -ack-> client       reads from TAIL
 CRAQ:               any node serves reads of clean keys; dirty -> ask tail
 Hermes:             coordinator (any node) -INV-> all replicas  (key becomes Invalid)
                     replicas -ACK->; coordinator -VAL-> all (key Valid)  reads local if Valid
 Primary-backup +    data path: primary -> ISR/log replicas, ack when all in sync set stored
 config service      control path: consensus (ZK/KRaft/coordinators) decides who is in the set
```

## 1. Chain replication

- Writes enter at the head, flow through the chain, ack from the tail; reads are served by the tail (strong consistency, because a value the tail has is on all nodes). Replication factor f+1 tolerates f failures (not 2f+1) because a separate **master / configuration service** (itself Paxos-replicated) decides membership; the chain does not need to vote.
- Write latency: N serial hops (3 nodes = 3 hops from the client, 2 RTT-equivalents plus the ack), so **higher** latency than leader-based quorum (one parallel RTT) in one zone, and the slowest node in the chain defines latency (no tolerance for a slow replica without reconfiguration). Throughput is good (each node sends/receives once; the head isn't a fan-out bottleneck).
- Failure: the config service must detect the failure and reorder the chain; time to repair is the config service's failure detector plus reconfiguration, similar to a Raft election, but **any one node failing stalls writes** (all must ack) whereas Raft with a majority tolerates a straggler. This is the key tail-latency drawback **[analysis]**.
- Used by: Microsoft Azure Storage (stream layer, a variant), FAWN-KV, Hibari, HyperDex, Object stores. Fewer production KV databases.

## 2. CRAQ

- Apportioned queries: all replicas serve reads. A node with a **clean** version replies locally; a node with a **dirty** (in-flight) version asks the tail for the committed version number. Read throughput scales with N for read-mostly workloads; under write-heavy hot keys local reads degrade to a version query to the tail.
- Evaluation (ATC 2009): read throughput ~3x with 3 replicas for read-dominant workloads in a LAN testbed **[unverified]**; WAN case gains from local reads in the nearest datacenter.
- For Zeta **[analysis]**: Zeta serves strong reads from the leaseholder, but only one node per range serves them; followers cannot serve a linearizable read without help. CRAQ's "clean/dirty version" check is the same idea as CockroachDB/Spanner's follower reads at a closed timestamp, and SPEC §3 already lists a bounded-staleness read from any replica. No new idea needed.

## 3. Hermes

- Protocol: **any replica coordinates a write** (decentralised, no head). Steps: coordinator increments a per-key Lamport timestamp (version, node id), moves the key to **Write** state and broadcasts **INV** (invalidation, carrying the value in the early-value variant) to all replicas; each replica sets the key **Invalid** and ACKs; once the coordinator has **all** ACKs it moves to Valid, replies to the client, and broadcasts **VAL**. A concurrent write to the same key is resolved by the higher timestamp (so writes to different keys proceed in parallel; same-key conflicts are resolved without aborting the commit of the winner).
- **Reads are local at any replica** when the key is Valid, with linearizability; an Invalid key makes the read stall until VAL arrives (or it is replayed).
- **Write latency is 1 RTT to all replicas** (INV/ACK) plus nothing else for the client, since the commit point is when all live replicas have invalidated. The **wait is for all, not a majority**: failure handling needs **membership with leases** (a replica that lost its lease stops serving; the coordinator can drop it from the set after the lease expires: an m-lease). Hence a node's failure stalls writes for **the lease duration** plus a reconfiguration through a Vertical-Paxos style group-membership service. Also, **a slow node slows every write** (all must ack) until it is removed; this is the tail-latency cost.
- Reported (ASPLOS 2020, https://arxiv.org/abs/2001.09804; five replicas on an RDMA-enabled datastore): higher throughput than RDMA ZAB and CRAQ at every write ratio, and at 5 % writes tail latency **3.6x lower** than CRAQ and ZAB. At 20 % writes, growing from 5 to 7 replicas roughly halves ZAB throughput. In-memory, RDMA, no fsync. Earlier throughput multipliers in this note (4x, 40 %) were not confirmed and are dropped.
- Strengths for Zeta: **local linearizable reads from all replicas** (no leader/lease at read time), writes need no leader hop, no serialisation of different-key writes. Weaknesses: needs all replicas (RPO 0 is **easier**: every live replica holds the value, but availability is bounded by lease-based failure detection), a fragile reconfiguration story, only single-key operations (multi-key transactions need extra layers), a decade of production use is missing. Correctness: TLA+ spec and model checking in the paper; no known production deployment; one Rust/C implementation by the authors **[unverified]**.
- **Fit for ledgers [analysis]:** multi-key transactions are the main workload for payments; Hermes covers only single-key RMW. Zeta needs ordered logs (CDC, replication to followers via the Raft log, snapshots); Hermes has no log, so no ordered change stream. A large mismatch with Zeta's design (the Raft log is the WAL, the engine's tag is the applied index).

## 4. Other variants

The brief mentioned "Hydra"; I found no source for it and have removed it. Known variants: **Chain with partitioned head (Fabric / HyperDex "value-dependent chaining")**, **Object storage chain with CRAQ in a geo setting (ChainReaction, SOCC 2013)**, **Netchain / Harmonia (switch-assisted ordering, VLDB 2019)**. These depend on programmable switches and are irrelevant for Kubernetes.

## 5. Primary-backup with a configuration service

The data path replicates without voting; consensus is only used for configuration (who is primary, which replicas are in sync).

- **Kafka**: leader per partition, followers fetch; a write is committed when **all replicas in the ISR** have it (`acks=all`, `min.insync.replicas`). The controller (ZooKeeper, now KRaft: Raft quorum of controllers) manages ISR changes and leader election from the ISR. High-watermark based visibility. Latency: leader fsync not required by default (Kafka relies on replication for durability, flush is off), so **RPO 0 requires `flush.messages=1` and acks=all**; Kafka benchmarks usually have no fsync. A slow follower is removed from the ISR after `replica.lag.time.max.ms` (default 30 s, was 10 s), during which writes with `acks=all` wait: a **known tail-latency source** (this is exactly the "all must ack" stall). KIP-966 (Eligible Leader Replicas) fixes some data loss when ISR shrinks to one **[unverified]**.
- **FoundationDB**: the transaction log (tlogs) is replicated with **all-must-ack** (replication factor k means a commit waits for every tlog in the team of k, ~ f+1 for f failures); a **coordinators** group (Paxos) keeps only the configuration. On any tlog failure FoundationDB runs a **recovery** (new epoch, lock the old tlogs, recruit a new set), typically completing in a few seconds (the paper says under ~5 s average and often ~1.5 s **[unverified]**). Reads use storage servers at a read version (MVCC), local single-node reads for a version obtained from the sequencer/proxy (1 GRV round). It is the strongest production evidence for **primary-backup + config consensus**: it provides excellent throughput and strict serializability, with failover via epoch recovery rather than leader elections. Its storage nodes are asynchronous consumers of the log (no consensus on the state machine at all), and the deterministic simulator proves it. Note that FoundationDB is in Zeta's BENCHMARKS.md already.
- **PacificA / Azure Storage**: primary-backup per stream, config manager via Paxos; lease-based membership; all replicas must ack.
- **Aurora**: see quorums-and-clocks.md.
- **Corfu / Delos**: a shared log is the consensus object; many services layer on it. Not relevant for a KV system.
- Failure semantics: because all in-sync replicas must ack, **N = f+1 suffices for f failures** (cost saving: 2 copies instead of 3 for RPO 0 with one failure) but writes **stall until reconfiguration** when one replica is slow/unavailable. Raft's majority quorum hides the slow minority at no stall. For predictable tail latency **Raft's majority quorum is better in the average failure** (a slow disk on one node), whereas primary-backup is cheaper per byte.

## 6. Latency comparison (one zone, 0.5 ms RTT, 0.3 ms fsync, **model**)

All numbers are **[analysis]** from first-principles arithmetic, not measurements.

| Protocol | Write path | Latency (server side) | Straggler effect |
|---|---|---|---|
| Raft (Zeta) | leader fsync || follower fsync, wait majority | RTT + fsync = ~0.8 ms | hides 1 slow node |
| Chain (3) | head fsync, mid, tail serial | 2 RTT + 3 fsync = ~1.9 ms | slowest node |
| CRAQ | as chain | same | same; reads local if clean |
| Hermes | INV to all, all ACK | RTT + fsync = ~0.8 ms | slowest node |
| Kafka acks=all | leader + ISR fetch | RTT + fetch interval | ISR shrink stall |
| FDB tlogs | proxy to all tlogs | RTT + fsync | recovery on failure |

## 7. Benchmarks

Published numbers: Hermes (RDMA, in-memory, vendor-academic), CRAQ (2009 LAN), FoundationDB (own paper, large clusters; numbers not recalled reliably **[unverified]**), Kafka (Confluent and LinkedIn benchmarks, mostly no fsync). Not comparable with Zeta's fsync-on-majority.

To benchmark ourselves: **FoundationDB** is already in BENCHMARKS.md; **Kafka** runs in Docker (Apache-2.0, KRaft mode), compare only with `acks=all`, `min.insync.replicas=2` and `flush.messages=1`; Hermes has no maintained crate **[unverified]**. A simulator model of Hermes or chain replication would be the cheap way to compare their tail behaviour under a slow-node fault, using the deterministic simulator.

## 8. What Zeta should take (ranked)

1. **Follower reads from closed timestamps (CRAQ/Hermes lesson)**: already in the SPEC as a bounded-staleness mode; make linearizable local reads on followers possible via ReadIndex-less "apply index >= leader's commit index at read start" fetch is what CockroachDB does. Gain: spreads read load and gives local reads in cross-region, effort medium, no format change, wire protocol touches a read message. Check SPEC §3 first.
2. **FoundationDB's recovery model as a failover reference**: bounded, epoch-based, simulator-driven. Zeta's tail latency during leader failure is today bound by election timeout plus lease expiry; study FDB's recovery (typical ~1.5 to 5 s) as a benchmark, not an adoption target.
3. **Kafka's ISR stall as a warning**: if Zeta ever adds replicas beyond the voting majority (learners, witnesses), they must be non-voting so a slow one cannot stall commits.
4. **Hermes-style invalidation for a read-hot, single-key, rarely-written class** (e.g. configuration and ledger account metadata): not worth the second protocol.

## 9. What Zeta should not take

- Chain replication (serial hops, slowest-node latency).
- Hermes as the main protocol: single-key, no log, all-replica acks and lease-bound failover, and no production record; it would conflict with Raft-log-as-WAL, CDC and snapshots.
- Primary-backup with all-replica acks in the commit path: tail latency stalls.

## Verification (2026-12-17)

Confirmed: Hermes abstract (local reads, concurrent writes at all replicas, invalidations plus logical timestamps, 5 replicas, 3.6x tail at 5% writes). Hermes' membership/lease details and CRAQ's clean/dirty protocol and numbers were not read from the primary text. Kafka ISR, FoundationDB recovery times and PacificA remain [unverified]. The ranking is unchanged.

## 10. Update 2026-12-16: chain-shaped flow inside a majority-quorum group

This note covers chains with all-replica acknowledgement. The different question, whether a Raft leader may forward through a follower or relay (so-called "chained Raft"), has its own note, [chained-raft.md](chained-raft.md). In one line: no paper is called "Chained Raft"; the real designs are PigPaxos relays, TiKV's follower replication (delegate per data centre, unmerged upstream since 2019), MongoDB's pull-based chained sync, Ratis streaming pipelines and BW-Raft secretaries; with one voter per zone none of them saves cross-zone bytes, and a chain makes a slow first hop stall every later follower. Recommendation: nothing for Zeta's voters; keep the hook for learners and snapshots. The Hermes, CRAQ and all-ack conclusions above stand.
