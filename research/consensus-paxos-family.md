# Paxos family and Viewstamped Replication: what Zeta can learn from it

Zeta is a distributed key-value database in Rust (Multi-Raft over raft-rs, one fsynced log per node, leader leases, RPO 0, hash partitioning, deterministic simulation). Date: 2026-12-17.

## Method and confidence

I did not run any code or benchmark. This note is written from the primary papers and production documentation as I know them. A verification pass on 2026-12-17 fetched the arXiv abstracts of Flexible Paxos, Compartmentalized Paxos and PigPaxos (confirmed, see "Verification" at the end); the VR Revisited PDF host was unreachable and only search summaries were read. Anything still marked **[unverified]** was not reached; reasoning of my own is marked **[analysis]**. Numbers quoted from papers are the authors' own (vendor or academic, never independent) and come from different hardware, so they are not comparable with each other.

Primary sources:
- Lamport, "Paxos Made Simple" (2001); Chandra, Griesemer, Redstone, "Paxos Made Live" (PODC 2007), Google's experience with Chubby.
- Howard, Malkhi, Spiegelman, "Flexible Paxos: Quorum intersection revisited" (OPODIS 2016), https://arxiv.org/abs/1608.06696
- Mao, Junqueira, Marzullo, "Mencius: building efficient replicated state machines for WANs" (OSDI 2008).
- Whittaker et al., "Scaling Replicated State Machines with Compartmentalization" (VLDB 2021), https://arxiv.org/abs/2012.15762
- Charapko, Ailijiang, Demirbas, "PigPaxos: Devouring the communication bottlenecks in distributed consensus" (SIGMOD 2021), https://arxiv.org/abs/2003.07760
- Oki and Liskov, "Viewstamped Replication" (PODC 1988); Liskov and Cowling, "Viewstamped Replication Revisited" (MIT TR 2012), https://pmg.csail.mit.edu/papers/vr-revisited.pdf
- TigerBeetle docs: https://docs.tigerbeetle.com/ (design, "Protocol-Aware Recovery" and "Viewstamped Replication" pages), and Alagappan et al., "Protocol-Aware Recovery for Consensus-Based Storage" (FAST 2018).
- Ongaro, "Consensus: bridging theory and practice" (PhD thesis 2014), for the Raft side of every comparison.

## 0. Overview

```
 Multi-Paxos / Raft / VR (single stable leader)

 client --> leader --Accept/AppendEntries--> followers
              |  <---------- acks (majority) -----
              v
           commit, reply            1 RTT to a majority, leader is the bottleneck

 Flexible Paxos         |Q1| + |Q2| > N  (election quorum x replication quorum)
 Mencius                rotating slot ownership: every replica leads 1/N slots
 Compartmentalized      proxy leaders + acceptor grid + separate learners/readers
 PigPaxos               leader talks to relay nodes, relays fan out to groups
 VSR (TigerBeetle)      view change instead of election, hash-chained prepares,
                        protocol-aware recovery from disk corruption
```

Key point **[analysis]**: Raft, Multi-Paxos and VR are the same family. They agree on steady-state cost (one leader-to-majority round trip plus an fsync on each of the quorum) and differ in leader change and in recovery rules. Zeta's single-region write latency floor, "cross-zone RTT + fsync" (SPEC §4.1), is the floor for *any* of them; none of this family beats one majority RTT.

## 1. Multi-Paxos versus Raft

- Raft is Multi-Paxos with a stricter log (no holes, leader must hold all committed entries, election restricted to up-to-date logs). Paxos allows out-of-order accept and commit, so a slow entry does not block later ones from being accepted; Raft commits strictly in order but, per Ongaro's thesis, this costs little in practice.
- Production Paxos systems: Chubby, Spanner (Paxos group per tablet with leader leases of about 10 s), Megastore, Azure Storage, Cosmos DB. Spanner's leader leases and its tablet-per-Paxos-group layout are the same shape as Zeta's multi-raft with leases. The Spanner paper reports leader failover costing on the order of seconds because leases must expire **[unverified]**; this is the same tension as the lease rules in Zeta's SPEC R-HA-2a.
- "Paxos Made Live" is the best written account of what goes wrong in practice (disk corruption, master leases, membership change). Its lessons are already in Zeta's design (an fsynced log, checksums, assertions on).
- **Correctness record:** Raft is the best verified of the family in practice (TLA+ model, Verdi proof, many independent implementations, Jepsen runs). Paxos variants are proven on paper, but implementations were historically the source of bugs. **[analysis]** Staying on Raft is the lowest-risk choice.

## 2. Flexible Paxos

- Observation: only the election (phase 1) quorum and the replication (phase 2) quorum must intersect, not each pair of quorums. With N nodes, |Q1| + |Q2| > N is enough. Majority quorums are one point in a space.
- Effects: a **small replication quorum and a large election quorum** makes writes faster (wait for fewer acks) and leader changes harder. E.g. N=6: Q2=2, Q1=5. With a Raft-like rule the leader election needs 5 of 6 nodes up.
- Uses: geo-distribution (replication quorum within the region, a few cross-region nodes needed only for failover), and **witness/learner replicas** that vote only in phase 1. Production uptake is low: etcd/raft has no flexible quorum, though CockroachDB and Consul have discussed it. TiKV's "witness" replicas and dynamic quorums in Neon's safekeepers **[unverified]** are related ideas.
- Cost for Zeta **[analysis]**: raft-rs has a `Configuration` with joint consensus and, in recent versions, group commit and `Majority`-based `JointConfig`; it does not expose separate election and commit quorums **[unverified]**. Using Flexible Paxos would mean forking or replacing the Raft library. Benefit in a 3-node zone-local group is **zero** (2+2 > 3 is already minimal); it matters at N >= 5 and for cross-region groups.
- Latency effect: in a 5-node, 3-region group (2+2+1), the majority-of-5 commit needs the nearest 3 nodes, i.e. one remote region. With Q2=2 (leader plus one near node) commit takes a local RTT, at the cost of Q1=4 on elections and the risk that the loss of the leader's region *and* a node blocks writes. Whether RPO 0 holds depends on the failure model: two-node Q2 survives only one failure.

## 3. Mencius

- Rotating coordinator: slot i is owned by replica i mod N. Each replica proposes into its own slots and fills skipped slots with no-ops (piggybacked, "skip" messages). Removes the leader bottleneck and gives clients a local-region leader in a WAN.
- Paper results: higher throughput than Paxos when CPU or network bound, and lower WAN latency under balanced load. But a slow or failed replica **delays every commit** (all slots before the gap must be filled), and commit latency depends on the slowest replica's skips, so tail latency suffers. The authors use revocation to recover; it is slow.
- Verdict **[analysis]**: bad fit for a design whose goal is tail latency; the lowest-latency path is the one the straggler governs. Not adopted by any major production database.

## 4. Compartmentalized Paxos

- Decouple the leader's jobs: **proxy leaders** (do phase 2 fan-out, collect acks), an acceptor **grid** (reads from rows, writes to columns), replicas that execute, and separate read-handling. Each component scales independently.
- Reported results (abstract, https://arxiv.org/abs/2012.15762): **6x throughput on a write-only workload and 16x on a mixed read-write workload** for MultiPaxos, with no specialised hardware. The abstract reports no latency figures; extra hops imply somewhat higher latency **[analysis]**.
- Relevance: the leader CPU bottleneck is not Zeta's issue. Zeta already scales by sharding into many ranges (Multi-Raft); this paper's gain is for a **single** log. The extra hops increase latency, which is the opposite of what Zeta wants. A modest idea to keep: **separate "who orders" from "who sends and receives"** is akin to what TiKV's StoreWriter and batching already do.

## 5. PigPaxos

- Replace direct leader-to-all fan-out with a **randomly rotating relay** per group: the leader sends to one relay per group, the relay forwards and aggregates acks. Cuts leader message load (from N to number of groups) at the cost of one extra hop.
- Abstract (https://arxiv.org/abs/2003.07760): evaluated on 5 to 25 nodes, **more than 3x the throughput of Paxos and EPaxos**, with little latency deterioration. Meant for large clusters (N >= 9). With replication factor 3 it is pointless. Relevant only if Zeta ever runs wide groups (e.g. 5 to 9 voters across regions) **[analysis]**.

## 6. Viewstamped Replication and TigerBeetle

- VR (1988) predates Paxos's popularity; VR Revisited (2012) is a clear modern description. Differences from Raft: the primary is chosen deterministically by view number (primary = view mod N), not by a vote race; a **view change** has replicas send `DoViewChange` with their log, and the new primary picks the best log; recovery of crashed replicas uses a nonce-based protocol that does not trust a replica's stable state **[unverified]** (VR Revisited; the exact primary-selection rule and recovery section number were not confirmed from the sources reachable in the verification pass).
- TigerBeetle's use (docs "VSR"): a single replicated state machine per cluster (no sharding, up to 6 replicas), **deterministic simulation (VOPR)**, hash-chained headers per prepare, and **Protocol-Aware Recovery**: when a log entry is corrupt on disk, the replica repairs it from peers rather than treating the corruption as a failure, which is the big difference from Raft implementations that either crash or truncate and can lose acknowledged data (the FAST 2018 paper shows that most Raft/ZooKeeper-style systems mishandle this). It uses a single fixed-size batch per prepare (up to ~8190 transfers of 128 bytes per 1 MiB message), so one fsync covers thousands of operations. Reported throughput on commodity cloud hardware is in the range of ~1 M transfers/s with p100 batch latencies in tens of milliseconds, **vendor figures [unverified]**.
- Failover: VR view change needs the old view's timeout before the next primary starts; TigerBeetle claims view changes completing in the order of a second. Prior to that, leader failure behaves like Raft: detect by timeout, elect, resume.
- Lessons for Zeta **[analysis]**, ranked by value:
  1. **Corruption-aware recovery of the Raft log** (PAR). Zeta's log is the only WAL with CRC-32C per block, so a torn or corrupt tail is a known risk. Rule: a node whose log has a *checksummed-bad middle entry* must not be treated as having lost it silently (raft-rs would think the entry never existed and could vote in a way that violates a quorum guarantee). Repair from a peer. This is a correctness issue, not performance. Does not change the wire protocol if done in the log layer plus an existing snapshot/append path; **needs human approval as consensus logic**.
  2. **Big batches per fsync**: already in Zeta (group commit across ranges). TigerBeetle's lesson is to make batching *the* unit of the protocol.
  3. **Deterministic leader selection (view mod N)** gives predictable failover and no split-vote tail; raft-rs randomises timeouts. A leaderless election tail is only seen in rare split votes, so the gain is small with pre-vote.
  4. The VR **state-transfer on view change** (new primary collects logs) is no better than Raft's catch-up.

## 7. Benchmarks

| System | Source | Hardware/workload | Number | Caveat |
|---|---|---|---|---|
| Compartmentalized Multi-Paxos | VLDB 2021 | testbed not stated in the abstract | 6x write-only, 16x mixed | durability setting unknown |
| PigPaxos | SIGMOD 2021 | 5 to 25 nodes | >3x Paxos and EPaxos | large N only |
| Mencius | OSDI 2008 | EmuLab/WAN | better WAN latency, balanced load | slow node hurts everyone |
| TigerBeetle | vendor | NVMe cloud VMs | ~1 M ops/s batched **[unverified]** | one cluster, batch sizes up to 8 k |

None of these measured fsync-durable commit under the same conditions as Zeta, so they are not comparable with BENCHMARKS.md.

How Zeta could benchmark them itself:
- **TigerBeetle**: single Zig binary, run 3 replicas in Docker on Linux, driven by its `tigerbeetle benchmark` command or clients (Rust client exists). License Apache-2.0. Compare with Zeta only on a ledger-style workload.
- **Paxos variants**: research code (Go/Scala: `frankenpaxos`, `paxi`) is not production grade and not durable; useful as a model, not as a benchmark target.
- **Fair comparison**: fsync on, 3 replicas in one zone, 1 KiB values, closed-loop clients, report p50/p99/p99.9 and failover time.

## 8. What Zeta should take (ranked)

1. **Corruption-aware log recovery (VSR PAR idea).** Evidence: FAST 2018 paper and TigerBeetle docs. Effect: no change to throughput; removes a class of acknowledged-write loss. Effort: medium (log layer, plus a repair path in the Raft state). Touches the on-disk format only if the log gains a hash chain; **gated** (consensus plus format).
2. **Stay on Raft, keep leases; do not switch to Mencius or VR.** No evidence in this family of a lower write latency than one majority round trip with fsync.
3. **Flexible quorums for cross-region later** (Q2 local, Q1 larger) and **witness/learner replicas**. Effect: potentially cuts cross-region write latency from one WAN RTT to a LAN RTT, at lower failure tolerance. Effort: high with raft-rs. Revisit when cross-region is in scope; track it as a spec question, not a decision. Wire-protocol and consensus gated.
4. **Deterministic proposer selection / leader placement hint** at the range level so failover has no split vote. Small effect; effort low; consensus-gated.

## 9. What Zeta should not take

- Mencius (tail latency set by the slowest node).
- Compartmentalization and PigPaxos (cure single-log leader bottlenecks, which hash sharding already solves; add hops).
- Replacing Raft by Paxos for its own sake: no measured gain, and a loss of the well-tested raft-rs code.

## Verification (2026-12-17)

Confirmed from primary pages: Flexible Paxos needs intersection only across phases and small disjoint phase-2 quorums can speed up steady state (https://arxiv.org/abs/1608.06696); Compartmentalization 6x/16x (https://arxiv.org/abs/2012.15762); PigPaxos >3x, 5 to 25 nodes (https://arxiv.org/abs/2003.07760). VR Revisited: a search summary confirms backups time out, send StartViewChange, and the new primary collects DoViewChange messages (log, op-number, commit-number, last normal view) from f+1 replicas and picks the most recent state (https://pmg.csail.mit.edu/papers/vr-revisited.pdf, mirror https://www.cs.princeton.edu/courses/archive/fall19/cos418/papers/vr-revisited.pdf). Not confirmed: the "view mod N" primary rule, Mencius numbers, Spanner lease details, TigerBeetle throughput figures, and the PAR claims; those stay [unverified]. The ranking is unchanged.
