# Leaderless and fast-path consensus: what Zeta can learn from it

Zeta is a distributed key-value database in Rust (Multi-Raft over raft-rs, leader leases, RPO 0, hash partitioning, deterministic simulation, targets ledgers and payments). Date: 2026-12-17.

## Method and confidence

No code was run. A verification pass on 2026-12-17 fetched primary pages for the papers below (see "Verification" at the end); facts not listed there remain **[unverified]** and my own reasoning is **[analysis]**. Paper numbers are the authors' own and use different hardware.

Sources:
- Moraru, Andersen, Kaminsky, "There is more consensus in Egalitarian parliaments" (SOSP 2013), https://www.cs.cmu.edu/~dga/papers/epaxos-sosp2013.pdf
- Sutra, "On the correctness of Egalitarian Paxos" (2019), https://arxiv.org/abs/1906.10917; Whittaker, "EPaxos' recovery and the live-lock bug" (blog); Tollman et al., "EPaxos revisited" (NSDI 2021) **[unverified]**
- Enes, Baquero, Gotsman, Sutra, "Efficient replication via timestamp stability" (Tempo, EuroSys 2021) https://arxiv.org/abs/2104.01142; Enes et al., "State-machine replication for planet-scale systems" (Atlas, EuroSys 2020) https://arxiv.org/abs/2003.11789
- Apache Cassandra CEP-15, "General purpose transactions" (Accord), https://cwiki.apache.org/confluence/display/CASSANDRA/CEP-15%3A+General+Purpose+Transactions ; Cassandra 5.x/6 release notes.
- Lamport, "Fast Paxos" (2006); Howard and Mortier, "Raft refloated: do we have consensus?" (2015) and Zhang et al., "Fast Raft" **[unverified]**.
- Park and Ousterhout, "Exploiting commutativity for practical fast replication" (CURP, NSDI 2019), https://www.usenix.org/conference/nsdi19/presentation/park
- Burke, Cheng, Lloyd, Katz, "Gryff: Unifying consensus and shared registers" (NSDI 2020), https://www.usenix.org/conference/nsdi20/presentation/burke

## 0. Overview

```
 Classic (Raft):         client -> leader -> followers -> leader -> client   (2 hops + back)
 Fast path (EPaxos):     client -> any replica R
                         R -> fast quorum (F + floor((F+1)/2)), same deps?  -> commit in 1 RTT
                         conflicting deps seen -> slow path, +1 RTT (Paxos accept)
 CURP:                   client -> backups (record, unordered)  \ in parallel
                         client -> master (executes speculatively) / -> 1 RTT total
                         master syncs to backups asynchronously; conflict -> sync, 2 RTT
 Accord/Tempo/Atlas:     timestamp-or-dependency fast path; 1 WAN RTT when no conflict
```

Fast-path protocols save latency only where the **client or coordinator is not already next to the leader and the cost is wide-area RTTs**. In one zone (RTT ~0.3-0.5 ms) the dominating cost is the fsync (~0.1 to 1 ms), which every protocol pays on a quorum.

## 1. EPaxos

- Any replica coordinates its own commands. A command carries a dependency set (earlier conflicting commands seen). With N = 2F+1, the fast quorum is floor(3r/4) replicas for r replicas as given in the Tempo paper's comparison table (the SOSP paper states it as F + floor((F+1)/2); both are about 3 of 5, 2 of 3 **[unverified which form is exact]**). If the quorum replies with identical dependencies, commit in **1 RTT**; otherwise a Paxos-accept round (**2 RTT**). Execution orders commands by dependency-graph strongly connected components then sequence number.
- Results from the paper: lower median WAN latency than Multi-Paxos for a three/five-site deployment (about 1 RTT to the nearest quorum, compared with a trip to a possibly distant leader), no leader bottleneck, high throughput on a five-replica LAN, and graceful tolerance of a failure (no leader election). With 100 % conflicts latency and throughput degrade towards the slow path.
- **Correctness record (poor):** Sutra (https://arxiv.org/abs/1906.10917) reports a bug in both the TLA+ specification and the implementation, in how replicas switch from one ballot to another when computing a command's dependencies, which may make replicas diverge and break linearizability; Whittaker and others reported a livelock in execution (unbounded SCCs of dependency graphs prevent execution, a liveness problem under conflicts); "EPaxos Revisited" (https://www.usenix.org/conference/nsdi21/presentation/tollman) confirms EPaxos's optimal WAN median commit latency but finds tail latency more than 4x worse than Multi-Paxos, because the original evaluation did not trigger conflicts; it proposes clock-based delayed processing that cut conflicts by at least 50% and mean latency by up to 7.5%; the implementation in the paper omits recovery and has no log compaction/ reconfiguration. **[unverified details]** The community consensus: the idea is right, the protocol is under-specified, no mainstream production database ships it.
- Tail latency: the execution of dependency graphs can wait on the slowest participant; p99 under 5 to 25 % conflicts is several times the median in the revisited evaluation **[unverified]**.
- **Reads:** need to go through the protocol (or a lease on a leader, which defeats the leaderless point). No local linearizable reads.

## 2. Atlas and Tempo

- **Atlas** (EuroSys 2020, https://arxiv.org/abs/2003.11789): EPaxos-like, but the fast quorum is **floor(n/2) + f** (a plain majority when f = 1) and so depends on the number of tolerated failures. Evaluated on Google Cloud with 3 to 13 sites: client latency almost halves going from 3 to 13 sites, up to 2x faster than Flexible Paxos at f = 1 and 2, and more than 2x EPaxos on mixed YCSB.
- **Tempo** (EuroSys 2021): replaces dependency graphs with **timestamp stability**: each replica proposes a timestamp, the coordinator takes the max from a fast quorum, a command executes when all lower timestamps are stable. Fast quorum floor(r/2) + f; slow path f + 1. Measured (paper section 6, https://arxiv.org/abs/2104.01142; EC2 c5.2xlarge in 5 regions, 72 to 338 ms pings, 5 sites, 512 clients per site, 2% conflicts): mean latency 138 ms (f=1) and 178 ms (f=2) versus Atlas 155 and 257 ms; Tempo p99/p99.9 of 280/361 ms (f=1) against Atlas p99 586 ms and p99.9 2.4 s; throughput at 55 sites 230 k ops/s regardless of conflicts, versus Atlas 129 k (2% conflicts) falling to 83 k (10%) and FPaxos 53 k; partial replication 385 k to 784 k ops/s with 2 to 6 shards. These are no-fsync-comparability academic numbers.
- Both are research prototypes (Rust/Erlang by the authors; the Tempo/Atlas code is in the `fantoch` Rust framework, https://github.com/vitorenesduarte/fantoch **[unverified]**), with no production deployment known.

## 3. Accord (Cassandra CEP-15)

- Accord is a leaderless consensus plus transaction protocol: **PreAccept** (coordinator proposes a timestamp t0 = hybrid logical clock; replicas accept if no conflicting transaction with higher timestamp), **fast path** if a fast-path electorate quorum agrees (1 WAN RTT for non-conflicting transactions), else **Accept** with a higher timestamp (slow path, +1 RTT), then **Commit** and **Execute** with dependency waiting; multi-shard transactions are one-shot (a deterministic interactive-free transaction with read-your-reads limited); transaction recovery by any replica.
- It combines ideas from EPaxos (dependencies), Tempo and Calvin (deterministic one-shot transactions). Claims (CEP-15 page and draft whitepaper): general-purpose transactions, strict serializability, one wide-area round trip under normal conditions, a **reorder buffer** to make a timestamp protocol finish in one round, and **fast-path electorates** that keep the fast path available under the worst tolerated failures. The whitepaper's comparison table lists Tempo at two round trips whereas the Tempo paper presents its own fast path as one round, so treat cross-paper round-trip counts with caution. Formal proofs were described as forthcoming. Wait-for-clock details remain **[unverified]**.
- Status: in Cassandra trunk (5.1/6.0) behind feature flags, 2024-2026; reported production issues still being fixed. Performance claims: the Cassandra team reports similar single-partition latency to LWT-Paxos-v2 at lower contention costs; independent numbers are rare. **[unverified]** The decision in Zeta's SPEC Q-12 (Multi-Raft with parallel commit versus Accord-style) was already settled for Multi-Raft (E-0018); this note adds evidence only that Accord remains young.
- Correctness record: young; Jepsen tested Cassandra's Accord in 2024-2025 and found issues, then fixes **[unverified]**.

## 4. Fast Paxos and Fast Raft

- **Fast Paxos** (2006): clients send straight to acceptors; commit in 2 message delays (1 RTT from client) if a fast quorum (ceil(3N/4), larger than a majority) accepts the *same* value in a slot. On collision it falls back to a coordinated recovery (2 more delays). Needs 3F+1 for the fast quorum rule; **fast quorums intolerant to failures** (with N=3, fast quorum is 3 so one failure kills the fast path).
- **Fast Raft** (research, 2020-2021; e.g. Castiglia et al., "Fast Raft..." **[unverified]**): applies fast paths to Raft by letting clients broadcast to followers. Prototypes only. No production system.
- Verdict **[analysis]**: the fast path needs a bigger quorum and falls back under collisions, so for N=3 in one zone it cannot beat Raft; **not useful** for Zeta.

## 5. CURP

- Consistent Unordered Replication Protocol: the client sends the command to the **master (leader)** and in parallel to the **witnesses** (backups that record the operation unordered, durable). If all f+... witnesses accept (no non-commutative command recorded for the same key), the client completes in **1 RTT**, with the master replying speculatively, before the master replicates the command to its backups (asynchronous batching). If witness reports conflict, the master syncs (2 RTT, as in primary-backup).
- (Original text superseded by the verified results below.) Results (NSDI 2019): on RAMCloud the write throughput rose by roughly 4x with batching and the latency of a durable write approached one RTT; on Redis (CURP-Redis, fsync durable) the median write latency was roughly halved at the same durability. **[unverified: I do not trust my memory of the exact values]**. Key claim: **1 RTT durable writes with a commutativity check**, and the cost is witness state (a small unordered set) and reads must also check witnesses unless the master has synced.
- Fit for Zeta **[analysis]**: Zeta's single-partition write already costs one RTT to the leader plus one RTT leader-follower plus an fsync. CURP would remove the leader-to-follower serial hop (client-to-witness is parallel with client-to-leader), giving about **1 RTT instead of 2 from the client's view** (in the server-side numbers, "cross-zone RTT + fsync" is already 1 RTT between leader and followers; CURP removes the leader's wait but makes the client wait for witnesses, so server-measured latency is the same, client-observed latency one network hop lower). Gains are largest when client-leader RTT is large (cross-region). Costs: client library complexity, witness durability (fsync on witness = same as follower fsync), recovery protocol (replay witness data after leader crash), reads need extra coordination, and the **client must know the witness set**. Interaction with Multi-Raft: witnesses per range would be the followers, so the number of fsyncs per write stays the same, and it adds a new recovery path: consensus-gated and wire-protocol-gated.
- No major production database ships CURP; Curp is in Xline (Rust, etcd-compatible, by DatenLord) **[unverified]**, https://github.com/xline-kv/Xline, which reports sub-etcd write latency in cross-region setups: the most relevant Rust implementation to study. Its public benchmarks are vendor numbers.

## 6. Gryff

- Combines **ABD-style shared registers** (reads and writes of a single key in 1 RTT with quorum, no leader, linearizable) with consensus (EPaxos-like "rmw" operations for read-modify-write). Reads normally 1 RTT, with a **proxy write-back only if the quorum disagrees** (one extra round only in the rare case). Reduces tail read latency in WANs over EPaxos and Multi-Paxos (NSDI 2020).
- Fit **[analysis]**: Zeta's key-value API, plain `get/put` on one key could use register semantics, with transactions needing consensus. Gain: leader-free read path in 1 RTT to a nearest quorum (or local with leases). With leases Zeta already serves strong reads locally from the leaseholder, so Gryff only helps clients far from the leaseholder. Large effort (a new replication protocol); correctness unproven in production.

## 7. Failure and tail behaviour summary

| Protocol | Commit RTTs (no conflict) | Under conflict | Leader failure | Reads | Maturity |
|---|---|---|---|---|---|
| Raft (Zeta) | 1 RTT leader-to-majority (+ client-to-leader) | none | election timeout (seconds), lease expiry | local with lease | very high |
| EPaxos | 1 (fast) | 2, graphs stall | none, recovery of one command | via protocol | research; bugs |
| Atlas | 1 (small fast quorum) | 2 | none | via protocol | research |
| Tempo | 1 | 1-2, no graph | none | via protocol | research |
| Accord | 1 WAN | 2, waits | none, recovery per txn | via protocol | young, in Cassandra |
| Fast Paxos | 1 from client | collision recovery | classic | no | textbook |
| CURP | 1 client RTT | 2 | master recovery replays witnesses | witness check | research, Xline |
| Gryff | 1 for r/w registers | rmw 2 | none | 1 RTT | research |

## 8. Benchmarks and how to run them

- Published numbers are from academic clusters (CloudLab/EC2 regions, in-memory or batched logs); none is fsync-durable at RPO 0 on a comparable basis. EPaxos's own evaluation tests 3 to 5 replicas; Tempo/Atlas use `fantoch` simulating 5 to 13 sites with real EC2 runs.
- To measure ourselves: `fantoch` (Rust, MIT/Apache **[unverified]**) runs EPaxos, Atlas, Tempo, Paxos and FPaxos in simulation with configurable latencies and in the real cluster; this gives a **WAN latency model** to compare a Zeta cross-region deployment before building anything. Xline (Rust, Apache-2.0) for CURP in Docker. Cassandra 5.1+ in Docker for Accord (JVM; compare with Zeta only in single-partition operations).
- Fair-comparison settings: fsync on every quorum node, 3 or 5 replicas, 1 KiB values, WAN emulation with `tc netem` (e.g. 30/70/120 ms RTT), and a conflict rate sweep 0/2/10/50 %.

## 9. What Zeta should take (ranked)

1. **Model the cross-region write latency with `fantoch`** before choosing a cross-region design. Effort: low (days), no format change. It answers whether Atlas/Tempo-style fast paths would beat Raft with leader placement near the writers.
2. **Keep Multi-Raft; add leader placement** (lease preference near the writers, a CockroachDB style follow-the-workload) rather than leaderless. Gain: most of the WAN latency benefit of leaderless protocols for single-region writers. Gated (consensus).
3. **CURP-style 1 RTT** only as a **cross-region** optimisation, after measuring. Largest benefit where client-leader RTT is large. Needs consensus and wire protocol approval. Study Xline's implementation first.
4. **Accord/Tempo timestamp ideas for cross-range transactions**: Zeta's SPEC already uses HLCs, and the one-shot, single-round-trip commit for multi-range transactions in the commit phase could use timestamp-stability rather than dependency graphs. This belongs to the transaction layer, not the replication layer; record as a research topic.

## 10. What Zeta should not take

- EPaxos as published (correctness bugs, unbounded execution graphs, tail latency).
- Fast Paxos / Fast Raft (bigger quorums, no gain at N = 3).
- Mixing leaderless commit with leases for local reads, which reintroduces the leader.
- Gryff (new protocol, no production record, leases already give local reads).

## Verification (2026-12-17)

Confirmed: Sutra's EPaxos bug description; EPaxos Revisited findings (above); Atlas and Tempo abstracts and Tempo's evaluation numbers (above); Accord goals and design from the CEP-15 page (https://cwiki.apache.org/confluence/spaces/CASSANDRA/pages/188744725/CEP-15+General+Purpose+Transactions). CURP (https://www.usenix.org/conference/nsdi19/presentation/park): RAMCloud write latency about 2x lower (14 us to 7.1 us) and write throughput 4x; 3-way replication costs about 1 us over unreplicated (6.1 vs 7.1 us); for Redis the abstract gives no figures, only "small performance overhead" while making a non-durable cache durable. Replace the earlier CURP-on-Redis "roughly halved" statement with this: it was not supported. Not reached: the EPaxos SOSP paper itself, Fast Paxos, Fast Raft, Gryff, Xline, fantoch, and Accord production status; they stay [unverified]. The ranking is unchanged: the verified tail-latency evidence (EPaxos tail >4x Multi-Paxos; Atlas p99.9 of seconds) strengthens "do not adopt leaderless protocols as published".
