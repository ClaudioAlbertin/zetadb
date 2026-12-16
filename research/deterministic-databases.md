# Deterministic databases (Calvin, SLOG, Detock): what Zeta can learn from them

Zeta is a distributed key-value database in Rust (Multi-Raft over raft-rs, leader leases, RPO 0, hash partitioning, runs fully deterministically under a simulator). Date: 2026-12-17.

## Method and confidence

No code run. A verification pass on 2026-12-17 read a Calvin summary (https://blog.acolyer.org/2019/03/29/calvin-fast-distributed-transactions-for-partitioned-database-systems/), search results for the Calvin, SLOG and Detock papers, and a review of Detock. The SLOG and Detock PDFs themselves were not readable, so figures from them are limited to what summaries state.

Sources:
- Thomson et al., "Calvin: fast distributed transactions for partitioned database systems" (SIGMOD 2012), http://cs.yale.edu/homes/thomson/publications/calvin-sigmod12.pdf
- Thomson and Abadi, "The case for determinism in database systems" (VLDB 2010).
- Ren, Thomson, Abadi, "An evaluation of the advantages and disadvantages of deterministic database systems" (VLDB 2014) and "Lightweight locking for main memory database systems" (VLDB 2012, VLL).
- Ren, Li, Abadi et al., "SLOG: serializable, low-latency, geo-replicated transactions" (VLDB 2019), https://www.vldb.org/pvldb/vol12/p1747-ren.pdf
- Nguyen, Ren, Abadi et al., "Detock: high performance multi-region transactions at scale" (SIGMOD 2023).
- FaunaDB documentation ("Calvin-inspired", now being wound down) and the Fauna blog on its transaction pipeline; Fauna announced a shutdown in 2025 **[unverified]**.
- Related: Aurora-style and FoundationDB (deterministic *testing* but not deterministic *execution*), H-Store/VoltDB (single-threaded partitions, command logging), Bohm and Aria (Lu et al., VLDB 2020) as modern deterministic engines.

## 0. Overview

```
 Calvin
  clients -> sequencers (per replica, 10 ms epochs) -> batch -> Paxos-agree batch order
          -> scheduler (deterministic lock manager, takes locks in batch order)
          -> workers execute against local storage; every replica does the same work
  no 2PC: each partition independently reaches the same result

 SLOG: home region per record; single-home txns ordered locally (1 RTT in region),
       multi-home txns ordered by a global log then by the homes.
 Detock: graph-based (dependency) ordering of multi-home txns; deadlock resolution
```

## 1. Calvin

- Principle: **agree on the order of transaction inputs first; then every replica executes the same inputs in that order, deterministically**. No two-phase commit: a failure or abort decision never needs voting, because every node reaches the same decision from the same inputs.
- Layers: sequencer (collects transactions during a 10 ms epoch, batches, replicates the batch to its replica group by asynchronous replication or Paxos), scheduler (deterministic locking: locks requested in the global order, so no deadlock), storage layer (any engine with get/put).
- Restriction: the read and write sets must be **known before execution** (or discovered by an OLLP, "optimistic lock location prediction": a reconnaissance read, then re-check on execute, retry if changed). Interactive transactions (client rounds inside a transaction) are not possible. Stored-procedure style only.
- Results (SIGMOD 2012): about **500 k TPC-C NewOrder transactions/s on 100 EC2 instances** (about 5 k/s per node), with replicas in Europe and US West. Epochs are 10 ms, which sets a **10 ms lower bound on latency**; with synchronous Paxos-based replication latency goes to 100+ ms (Calvin summary above). Under high contention Calvin beats 2PC but is sensitive to slow machines.
- Contention: under high contention, deterministic locking is robust (no aborts, no deadlocks), compared with OCC/2PL systems (VLL paper shows deterministic ordering is better for contended workloads). Throughput is bounded by the single global sequence per replica group (sequencer is a bottleneck beyond the batch rate).
- Failure: sequencer failure leads to a Paxos reconfiguration for that group; replicas can fail without stopping others; **recovery is simple: replay the input log** (periodic checkpoints of state, log of inputs only).

## 2. SLOG

- Problem addressed: Calvin gives strict serializability but a global order makes each transaction pay a **cross-region** consensus (50-200 ms).
- Idea: each record has a **home region**. A transaction touching only records homed in one region (single-home, the common case in geo-partitioned data) is ordered in that region's log, by Paxos among **that region's** replicas (1 intra-region RTT, ~ms) and replicated asynchronously elsewhere. A multi-home transaction is ordered by a global log, then by each home's local log. Strict serializability is kept; mastership of a record can move (re-homing) via a deterministic remastering transaction.
- Results (VLDB 2019, YCSB-T and TPC-C NewOrder; DOI 10.14778/3342263.3342647): the abstract claims latency reduced by more than an order of magnitude against Spanner and Calvin while keeping high throughput under contention. Summaries (Morning Paper, Murat Demirbas) note that throughput is similar to Calvin at low contention, that Calvin can pull ahead as multi-home transactions grow because it serialises through one point and never aborts, and that Spanner collapses under contention. Absolute numbers were not retrieved.

## 3. Detock

- SLOG's weakness: multi-home transactions use a global ordering and a serial bottleneck. Detock uses **dependency graphs** among multi-home transactions (like EPaxos), executing in a deterministic order after cycle resolution, avoiding the global log. Reported (SIGMOD 2023, https://drum.lib.umd.edu/items/8c710897-0b8c-4693-9041-e75209e792d7): roughly an order of magnitude more throughput than state-of-the-art geo-replication approaches and latency up to 5x better, near-flat performance for multi-region transactions at very high conflict; SLOG's central ordering of multi-home transactions is its bottleneck. Review (https://emptysqua.re/blog/review-detock/): compared with Calvin, SLOG, Janus and CockroachDB; throughput falls as the multi-home share rises, and Calvin wins if most transactions are multi-home.
- Only research code (C++ research code, https://github.com/umd-dslam/Detock).

## 4. Production and modern deterministic systems

- **FaunaDB**: Calvin-derived, FQL transactions as one-shot functions; ordered by a log layer; strict serializability on global clusters. Operating experience: stable but the product was discontinued in 2025 **[unverified]**, which is a business, not protocol, failure.
- **H-Store/VoltDB**: partition-level single-threaded execution with **command logging** (log inputs, replay on recovery). Good throughput for partition-local transactions, bad for multi-partition ones.
- **Bohm, Aria (VLDB 2020), Calvin-lineage**: Aria removes the need to know read/write sets by executing a batch speculatively against a snapshot and deterministically **aborting conflicting ones into the next batch**, which supports interactive-free but dynamic read sets: its reported throughput is about 2 to 4x of Calvin on contended YCSB/TPC-C **[unverified]**.
- **TigerBeetle** orders batches through VSR, then executes deterministically on each replica. It is deterministic *replication* of one state machine rather than a distributed deterministic *transaction layer*, the same as any replicated state machine.

## 5. Relation to Zeta

Zeta already has deterministic replicated state machines per range (Raft log gives order, apply is deterministic, simulator relies on determinism). Calvin generalises this to **multi-range transactions**: instead of two-phase commit over ranges, put the whole transaction in one globally ordered input log and let each range execute its part.

**[analysis]** Comparison with the current design (SPEC §3, R-TXN: lease holders and a commit protocol):

| Aspect | Zeta today (Raft per range + commit protocol) | Calvin-style |
|---|---|---|
| Single-range write | 1 RTT + fsync, ~ms | same, if ordered in the range's log |
| Multi-range transaction | coordinator + consensus per participant (2 rounds) | sequencer batch (epoch up to 10 ms) + execution; no 2PC |
| Interactive transactions | possible | **not possible** (one-shot / stored procedures) |
| Tail latency | none added | epoch batching adds a fixed delay, a hot sequencer is a single bottleneck |
| Aborts | lock conflicts, deadlocks | none for deterministic locking |
| Recovery | replay Raft log | replay input log, simpler |
| Read-only | lease local | needs a read-timestamp in the global order or snapshot reads |

Why Calvin is a poor fit for ledgers and payments **[analysis]**: payment flows are often a small read-modify-write of two accounts in one call (known read/write set, so Calvin's restriction is fine), but arbitrary client logic with interactive transactions (reserve, call an external service, then commit) is common, and a design that forbids it narrows the market. The 10 ms epoch is inconsistent with "predictable low tail latency" for single-account operations; SLOG's local ordering avoids it only with geo-partitioned homes. On the other side the **absence of aborts and deadlocks under contention** (hot accounts) is a real benefit, and Aria-style batch determinism shows a path to retain interactive-free dynamic transactions.

## 6. Where determinism helps Zeta directly

1. **Replay-based recovery and snapshots**: the engine is already tagged with the applied Raft index.
2. **One-shot multi-range transactions as a special fast path**: a ledger transfer between two accounts in different ranges with a known key set could be ordered by a single sequencer log (the "transaction log range") and executed deterministically by both ranges; this saves the second consensus round of a commit protocol: **1 round (order) + local apply**, compared with prepare + commit rounds. Gains one RTT for cross-range transfers; needs a new transaction path, so SPEC R-TXN and the wire protocol change (gated).
3. **Deterministic simulation already exists**; a Calvin-style execution layer is easy to test in it because its correctness criterion is "all replicas agree on a hash of state per batch".

## 7. Benchmarks and how to run them

- Published: Calvin (EC2 m1.xlarge, 100 nodes, TPC-C, in-memory), SLOG/Detock (AWS multi-region, microbenchmarks of YCSB-like with multi-home percentage), Aria (single machine/cluster, 8 nodes). All academic, no fsync-per-commit RPO 0 on a comparable basis.
- Run ourselves: the **SLOG/Detock** repository (C++) in Docker on Linux with a WAN emulator, **Calvin** (the Yale code is old, hard to build) not recommended; **FaunaDB** is no longer available as a service. A Rust crate for deterministic transactions does not exist **[unverified]**. Best path: build a small prototype in Zeta's own simulator.
- Fair comparison: one-shot transfers between two accounts, uniform and Zipf 0.99 hotspots, fsync on a majority, 3 replicas per range.

## 8. What Zeta should take (ranked)

1. **Study a single-log ordered fast path for known-key-set cross-range transfers** (Calvin/SLOG idea) as an experiment in the simulator. Gain: one fewer consensus round on cross-range payments and no abort/deadlock under hot-account contention. Effort: high; changes transaction protocol and wire protocol (gated).
2. **Aria-style deterministic batching for hot keys**: apply a batch of single-range transactions with deterministic conflict resolution to reduce lock waits; effort medium; stays inside one range's apply, so no protocol change (verify in simulation).
3. **Input-log replay and per-batch state hashes** as an additional simulation invariant (all replicas agree after each batch). Cheap, strengthens the conformance suite, no spec behaviour change.
4. **SLOG's home-region idea for cross-region later**: align with Zeta's hash partitioning only if data placement by region is added (ranges homed in a region). It matches the "leader placement near writers" approach in consensus-leaderless.md.

## 9. What Zeta should not take

- Calvin's global sequencer and 10 ms epochs (fixed latency penalty, single bottleneck).
- Dropping interactive transactions.
- Detock as is (research, graph resolution is complex).

## Verification (2026-12-17)

Confirmed: Calvin 500 k TPC-C NewOrder/s on 100 EC2 nodes, 10 ms epochs, OLLP, ZooKeeper-based Paxos; SLOG headline claim; Detock headline claims and repository. Not confirmed: Aria and FaunaDB statements, Calvin per-machine latencies, SLOG and Detock absolute numbers. The ranking is unchanged, with a stronger caveat: Calvin pays at least 10 ms epoch latency and more with synchronous replication.
