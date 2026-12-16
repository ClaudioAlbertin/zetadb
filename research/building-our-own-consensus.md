# Building our own consensus: what Zeta can learn from TigerBeetle, FoundationDB and others

Research note for Zeta, a distributed key-value database in Rust (multi-Raft on raft-rs, one shared fsynced Raft log per node as the only WAL, own LSM, everything under a deterministic simulator, code written by AI agents). Date: 2026-12-17. Consensus changes are human-gated; nothing here is a proposal to merge.

## Method and confidence

Read on 2026-12-17: TigerBeetle's [VSR internals](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vsr.md) and its [VOPR blog post](https://tigerbeetle.com/blog/2023-07-11-we-put-a-distributed-database-in-the-browser/); Jepsen analyses of [Redis-Raft](https://jepsen.io/analyses/redis-raft-1b3fbf6), [Redpanda](https://jepsen.io/analyses/redpanda-21.10.1), [NATS 2.12.1](https://jepsen.io/analyses/nats-2.12.1) and [etcd](https://jepsen.io/analyses/etcd-3.4.3); the LeaseGuard [abstract](https://arxiv.org/abs/2512.15659); Cockroach Labs' [leader lease post](https://cockroachlabs.com/blog/distributed-database-leader-leases); the other notes in this series (`raft-rs.md`, `openraft.md`, `raft-implementations.md`); Zeta's EVOLUTION (E-0018, E-0022, E-0034, E-0036, E-0044, E-0048-E-0051) and code. The FoundationDB fetch returned only the consistency page, so FDB details are from memory **[unverified]**. Raft-thesis facts (membership bug, section numbers) are from memory **[unverified]**. Estimates of effort and gain are mine **[analysis]**.

## 0. The decision in one picture

```
 Option A  keep raft-rs, build around it       (what Zeta does today)
   [ Zeta wrapper: lease, persisted count, timers ]  <- grows with every surprise
   [ raft-rs core ]
 Option B  vendor/fork raft-rs                 (own the core, keep the code)
   same, but Zeta may patch internals (heartbeat coalescing, leases, no protobuf)
 Option C  write a minimal Raft core in Zeta   (~3-6k lines + TLA+ + simulator)
   [ Zeta consensus: groups, shared log, store liveness, leases ]
 Option D  a different protocol (VSR, primary-backup with an external config, Paxos variants)
```

## 1. What a custom implementation could gain for Zeta

| Gain | What it needs | Doable on raft-rs? | Expected effect **[analysis]** |
|---|---|---|---|
| One fsync for all groups | one ordered log writer, per-group `Ready` collected into one write | **yes** (Zeta's design, TiKV does it) | the big one for thousands of groups; not a core issue |
| Pipelined commit/apply/persist | async ready | yes (done, E-0048) | done |
| Store-level heartbeats and liveness, leases from it | protocol change (support promises, fortification) | partly: heartbeats outside raft-rs can be suppressed, but check-quorum and elections are internal timers | large at 10k+ groups; CockroachDB measured -85% lease CPU |
| Leases tied to Zeta's own clock | own lease logic | **yes**, already (E-0036) | done, correctness proven by simulator |
| Zero-allocation hot path | own message and entry types, buffer recycling | **no**: protobuf `Message`, `Entry`, `Ready` allocate | small; unknown, needs a profile |
| One message type shared with Zeta's wire protocol (drop protobuf 2 / protoc shim) | own types | master with `prost-codec` removes most of it | removes a build annoyance only |
| Runs under the simulator | pure state machine | **yes** already | none |
| Raft log and LSM share batching, snapshots as LSM checkpoints | own snapshot protocol | partly (snapshot message is opaque bytes) | moderate; snapshots today are a full dump, 256 MiB bound (E-0034) |
| Fewer surprises (silent ReadIndex drop, persisted-index bug, LeaseBased) | knowing the code | a vendored copy gives the same | moderate |

The honest reading: **most of the table is available with option A or B**. What only option C or D provides is a protocol-level change (fortification, store-level support) plus free choice of data structures (allocation-free). Neither has a measured need yet. Zeta's measured bottleneck is the fsync (E-0048: 87% of replica-thread time; apply ~5 us/op), which no Raft implementation removes, and E-0051 forbids skipping it.

## 2. What is hard when writing consensus

Ranked by how often it has bitten others **[analysis from evidence below]**:

1. **Membership changes.** Joint consensus or single-server changes; the order of "takes effect on append" versus "on apply"; removal of a node that then rejoins with stale state; learners and promotion. Evidence: Redis-Raft's Jepsen report found membership bugs causing split-brain and lost committed updates (#17: removals missing from the voting-configuration set let a leader shrink the cluster alone; #28: removed nodes kept state; #30 and #44: voter counting and snapshot-loaded membership) ([Jepsen](https://jepsen.io/analyses/redis-raft-1b3fbf6)). NATS's report left membership untested because docs were wrong ([Jepsen](https://jepsen.io/analyses/nats-2.12.1)). TigerBeetle's VSR document lists reconfiguration as **TODO, unimplemented** ([vsr.md](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vsr.md)) after years of work, a sign of difficulty even for a team that tests extremely hard. The Raft single-server membership change had a safety bug discovered after publication, fixed in the thesis errata **[unverified]**.
2. **Snapshots and log compaction.** Redis-Raft: snapshot crashes, snapshot loading that lost cluster members (#44), a startup panic on log/snapshot index mismatch. NATS: corrupted snapshot files made nodes delete stream data, a corrupt node became metadata leader. VSR needs a separate state-sync protocol for replicas whose WAL no longer overlaps the cluster's. Zeta: full-dump snapshots bounded at 256 MiB (a known gap, ROADMAP).
3. **Reads and leases.** Redis-Raft: no no-op entry on a new leader gave stale and empty reads (#18, #19). raft-rs: LeaseBased unsafe (E-0036), TiKV stale ReadIndex after transfer (#9351). etcd: lock leases without fencing. A lease protocol needs a written proof; LeaseGuard and CockroachDB both specify theirs in TLA+.
4. **Applying before committing, and term confusion.** Redpanda 21.10: applied entries before they were known committed, 1,160 conflicting offsets; a leader that lost and regained leadership acted as if it had been continuous, and committed transactional writes vanished ([Jepsen](https://jepsen.io/analyses/redpanda-21.10.1)). This is the bug class Zeta's early apply (E-0048) must keep guarding against.
5. **Durability.** NATS's lazy fsync (131,418 of 930,005 messages lost in one power-failure test), and an unflushed majority leading to permanent split-brain (#7567); a node that forgets votes can vote twice. Zeta's rule (E-0051) already covers this.
6. **Leadership transfer, pre-vote, check-quorum interactions.** raft-rs needed fixes in 0.3.1 for pre-vote/check-quorum compatibility and a deadlock fix in the pre-vote migration (CHANGELOG). Transfer deliberately skips the election timeout, which invalidates "old lease expires before a new leader exists" unless handled (E-0036: Zeta grants no lease during a transfer).
7. **Disk corruption and protocol-aware recovery.** Plain Raft assumes a node's log is intact or lost, not silently corrupt. TigerBeetle's recovery follows the Protocol-Aware Recovery paper: headers are classed present, missing, corrupt, blank, or fault, and a nack quorum of blank headers lets the new primary truncate uncommitted ops; corrupt entries are never nacked ([vsr.md](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vsr.md)). NATS lost 679,153 of 1,367,069 acknowledged writes in one run with corrupted block files (#7549). Zeta's log has CRC and treats a bad non-tail record as corruption (E-0034), but a corrupt log on one node is not yet repaired from peers **[unverified]**. For a system of record this is a real gap in any Raft that treats the log as trusted.
8. **Flow control, backpressure, unbounded queues.** Mostly engineering, but it dominates failure behaviour.

## 3. How others test it

- **TigerBeetle VOPR**: whole clusters in one process with simulated network and storage, injecting delays, partitions, crashes and storage corruption (levels up to 8% corrupted reads and 9% corrupted writes per replica), with a linearizability check. The authors say 3.3 s of simulation represents about 39 minutes of real time, and they run 10 VOPRs continuously ([blog](https://tigerbeetle.com/blog/2023-07-11-we-put-a-distributed-database-in-the-browser/)). This is the model Zeta follows.
- **FoundationDB**: the same idea first (simulation of the whole database with injected faults, "buggify" **[unverified]**); the database's recovery and replication (a transaction-log system with epoch-based recovery, coordinators using Paxos for configuration only) is its own design, not a general Raft **[unverified]**. FDB's team credits simulation for its robustness. FDB shows that "own replication" works when the simulator comes first.
- **Jepsen**: black-box checking of real deployments; found bugs even in well-tested systems (Redpanda, NATS, Redis-Raft: 21 issues, most fixed within the engagement). It checks what the simulator cannot: real OS, real fsync, real clocks.
- **TLA+ / model checking**: CockroachDB's store liveness and LeaseGuard have TLA+ specs; the Raft spec exists in the thesis **[unverified]**. Good for lease and membership logic, which random simulation reaches rarely.
- **Mutation testing of the tests** (Zeta did it: E-0036 and E-0048 list mutations the simulator catches: unsynced acknowledgements, over-long lease, apply past commit). openraft runs both a Turmoil fuzzer and Jepsen in CI ([README](https://github.com/databendlabs/openraft)).
- Zeta's 320-seed record (E-0034: 2,864 crashes, 2,156 partitions, 1.08 M writes, 720 k reads, no violation) is a good start but is a small number against TigerBeetle's continuous running. The full tier could scale seeds, `ZETA_TEST_SCALE`.

## 4. Different protocols

- **Viewstamped Replication / VSR (TigerBeetle).** Primary-driven, view changes instead of terms, pipelined prepares forwarded along a replica chain, state persisted in a superblock so a recovering replica never rolls back to an older view, protocol-aware recovery, separate state sync. Differences from Raft in the parts that matter: explicit handling of corrupt logs (a CRC failure is a case in the protocol), no reconfiguration yet. Trade: a smaller community and fewer libraries; it is what you build when you own both the storage and the protocol.
- **Raft with external control plane for membership (Kafka KRaft, FoundationDB coordinators)**: use consensus only for a small metadata group; data replication uses primary-backup with in-sync replica sets. Fewer reconfiguration bugs in the data path, but at the cost of a second mechanism and weaker guarantees under correlated failures **[analysis]**. Zeta's E-0050/E-0051 decision (no durability by replication alone) argues against Kafka-style ISR for the data path.
- **Multi-Paxos / EPaxos / flexible quorums**: leaderless or flexible-quorum protocols could shave latency in WAN setups; no mature Rust library; no evidence of need **[analysis]**. Flexible quorums (openraft) are cheap to add to a Raft core.
- **Leader leases from the log (LeaseGuard)**: a lease protocol tied to Raft's own election guarantees; in LogCabin it removed the read round trip, took writes from about 1,000 to 10,000/s (no longer contending with quorum reads) and let a new leader serve 99% of reads at once ([arXiv](https://arxiv.org/abs/2512.15659)). Worth a close read against Zeta's own lease rules (R-HA-2a).

## 5. Option analysis for Zeta

### Option A: keep raft-rs (today)
- Effort: none. Records of surprises: three (E-0036, E-0048 and the silent ReadIndex drop), all found by Zeta's simulator.
- Risk: release 0.7.0 is from 2023-03, though master is active; needs a git dependency for the improvements.

### Option B: vendor raft-rs and patch
- It is Apache-2.0 and about 760 commits **[size unverified]**; vendoring (copy into the repository under `third_party/` or a fork) gives control over: `thread_rng` (use Zeta's generator at the source), protobuf, heartbeat/commit broadcast per group, unsafe-lease pieces removed, a bytes-based flow control, and the ability to add store-level support. Cost: Zeta takes over maintenance of a library it did not write, 10k+ lines **[unverified]**. Effort: days for removing codecs, weeks for protocol additions. Review burden: AI agents must understand the code; the file is well-known (a port of etcd/raft), which helps.

### Option C: minimal new Raft in Zeta
- Scope: leader election with pre-vote and check-quorum, log replication with pipelining and flow control, learners, membership (single-step changes, with one-at-a-time rule), leadership transfer, snapshots as an opaque chunk stream, read index and leases, group multiplexing (one ready queue per node, one log writer, per-node-pair heartbeats), all `no_std`-like with injected I/O. A size of 3-6k lines of Rust plus a TLA+ model and extensive simulator properties **[analysis, from the scale of etcd/raft's core]**.
- Gain (see section 1): protocol freedom, zero-allocation, fewer indirections, multi-group natively. Loss: years of production hardening (etcd/raft is the base of etcd, Kubernetes, CockroachDB, TiKV). The Jepsen evidence says custom or lightly tested Raft layers have bugs in membership, snapshot, no-op-on-election and term handling; Zeta's advantage is that the simulator exists, and that it catches those classes (Zeta mutation results).
- The AI-authorship angle: agents write all of the code, so the cost of writing 5k lines is low and the cost of reviewing and proving it dominates. The proof effort (TLA+, model-based comparison against raft-rs as an oracle) is the real expense. A neat trick: **differential testing**, running the new core and raft-rs in the same simulation seeds and comparing committed sequences and externally visible behaviour **[analysis]**.

### Option D: a different protocol
- No evidence of a need; E-0018 settled on multi-Raft with parallel commits. Not recommended.

## 6. Ranked recommendation for Zeta

1. **Stay on raft-rs for stage 3, move to its git master (or a vendored copy) and write the multi-group layer ourselves** (shared log writer, one fsync, per-node scheduler). Effect: nothing to rediscover; removes the protobuf-2/protoc shim; picks up the ReadIndex fix. Format/wire: none expected. Human gates: a dependency source change; consensus logic is gated, though the multi-group layer sits outside raft-rs.
2. **Prepare Option C as an experiment, not a commitment**: write a TLA+ model of Zeta's lease and store-level support (CockroachDB fortification, LeaseGuard) first. If the model shows that store-level heartbeats and leases need changes inside the Raft core (election suppression while support is held, check-quorum driven by store liveness), vendor raft-rs (option B) and patch; write a new core only if profiling shows allocation or per-group cost dominating after the multi-group layer exists.
3. **Invest in the testing that makes any option safe**: scale seed counts in the full tier, add process-pause and clock-skew scenarios, a log-corruption nemesis (TigerBeetle level "Radioactive"), membership churn once stage 3 membership lands, and differential runs against a second implementation. The simulator is the thing that makes options B and C affordable; no other component gives as much protection.
4. **Treat openraft as the fallback** if raft-rs becomes unmaintained: it has the best-matched durability contract, Jepsen in CI and active development, but a rewrite of the replica thread model (see `openraft.md`).
5. **Do not adopt Go/Java/C++ libraries**: language and simulator fit (see `raft-implementations.md`). Learn their designs instead: etcd/raft async storage writes, Dragonboat's per-stage batching, CockroachDB's store liveness.
6. **Close the corruption gap from VSR/PAR**: whichever core is used, decide what a node does when its log has a corrupt record in the middle (rejoin as an empty learner and re-fetch from peers, instead of failing hard). Small effort, big for a ledger.

## 7. How to benchmark and compare

- Build one harness crate (not in the main tree): N groups, M nodes in one process, in-memory network with a fixed 0.1 ms latency, a **real fsynced** shared log (Zeta's `RaftLog` via `Vfs` on a Linux container), 1 KiB values, 64 closed-loop clients, group commit as in Zeta. Plug in: raft-rs 0.7.0 (crates.io, Apache-2.0), raft-rs master, openraft 0.10.2 (needs an async runtime; run it on tokio with its own storage adapter), later a new core. Report ops/s, p50/p99/p99.9/max, CPU per op, allocations per op (counting allocator), RSS per idle group, and heartbeat bytes per second per node at 1, 100, 1,000, 10,000 groups.
- Run the same simulation seeds on each core (when the interface allows) and compare externally visible histories.
- Go/Java/C++ systems (Dragonboat, etcd, Ratis, Redpanda, ClickHouse Keeper, NuRaft) run as Docker servers; see `raft-implementations.md` §11.
- A fair-comparison caveat: with a real fsync per batch on this host the disk dominates; compare also with the fsync replaced by a fixed 50 us delay (power-loss-protected NVMe) to expose library CPU.
