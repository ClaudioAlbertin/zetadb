# Building our own consensus: what Zeta can learn from TigerBeetle, FoundationDB and others

Research note for Zeta, a distributed key-value database in Rust (multi-Raft on raft-rs, one shared fsynced Raft log per node as the only WAL, own LSM, everything under a deterministic simulator, code written by AI agents). Date: 2026-12-17. Consensus changes are human-gated; nothing here is a proposal to merge. Updated 2026-12-16 (later session): section 8 revises scope, verification, effort and risk, and ends with the recommendation of the alternatives research. Updated 2026-12-25: section 9 measures what raft-rs costs Zeta, and so the most a custom core could gain.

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

## 8. Update 2026-12-16: scope, verification, effort, risk, and the recommendation

New evidence since section 6, from [rust-consensus-crates.md](rust-consensus-crates.md), [raft-rs.md](raft-rs.md) §1b and §3b, [openraft.md](openraft.md) §8b, [raft-implementations.md](raft-implementations.md) §12 and [chained-raft.md](chained-raft.md). Reasoning is **[analysis]** unless sourced.

### 8.1 Scope: what the core must contain, and what Zeta already owns

```mermaid
flowchart TD
  subgraph ZETA["Zeta already owns (stays outside any core)"]
    Z["shared log writer + fsync batching | transport + store-level heartbeats<br/>snapshot data (LSM checkpoints) | ticks, timers, injected Rng, clock<br/>apply to the engine | lease rules (R-HA-2a, E-0036)<br/>membership orchestration (stage 3) | persisted-write counting (E-0048)"]
  end
  subgraph CORE["Core a Zeta-owned implementation must supply"]
    C["terms, votes, pre-vote, check-quorum, election timeouts from an Rng<br/>log matching, conflict backtracking, truncate/append rules<br/>per-follower progress (probe/replicate/snapshot), inflight by count AND bytes, uncommitted-size limit, commit index from a quorum abstraction<br/>configuration change (joint consensus or one-at-a-time), learners<br/>leadership transfer, ReadIndex with per-leader sequence numbers<br/>the async-persistence contract (ack only what is durable)"]
  end
  ZETA -->|"events in, commands out"| CORE
```

- **Size.** The Verus port of raft-rs counts **6,563 lines of verified implementation** (non-blank, non-comment, excluding unverified functions), 1,318 lines of specification and 21,793 lines of proof ([ReFlex summary](https://github.com/reflex-prover/reflex/blob/main/docs/ghost-log/raftrs/verification-summary.md), counts of 2026-12-14). That fixes the earlier "3-6k lines" estimate (section 5) at the upper end for something with raft-rs's features, and noraft ("minimal, feature-complete", no pre-vote or check-quorum mentioned) at the lower. The *proof* is 3.3 times the code.
- **What moves into the core if Zeta owns it:** election suppression and vote conditions tied to store-level support (fortification, P12), because they cannot be bolted on from outside raft-rs (the election timer and check-quorum are internal); everything else on the "already owns" side stays where it is. So a Zeta core is mainly justified by P12, not by speed.
- **What it removes:** the protobuf types and the `thread_rng` patch; allocation-free messages; the open-bug list of raft-rs.

### 8.2 How to verify it, cheapest first

1. **Port etcd/raft's interaction (datadriven) test scripts** as golden tests against the new core: they encode years of discovered cases (reads, membership, snapshots) **[unverified: etcd/raft's `testdata/` and `rafttest` datadriven harness from memory]**. Also port the regression cases of raft-rs #595-#611 and etcd-io/raft#392.
2. **Differential testing in the simulator**: the same seed drives the new core and raft-rs through the same fault schedule; compare *invariants* and the **committed sequence per range**, not message bytes (leaders will differ). Divergence in committed values is a bug in one of them; divergence in timing is expected.
3. **A Rust model in stateright** ([crate](https://crates.io/crates/stateright), MIT) of the core on 3 and 5 nodes with loss, duplication, restart, and the membership change rule, checked exhaustively to a depth. Cheap, runs in CI.
4. **TLA+ for the parts random simulation reaches rarely**: lease, store-level support and fortification, joint consensus, leader transfer. Base: Ongaro's Raft spec **[unverified: github.com/ongardie/raft.tla]**; CockroachDB and LeaseGuard publish theirs ([arXiv 2512.15659](https://arxiv.org/abs/2512.15659)); the spec is written before the code.
5. **Refinement proof (stretch):** ReFlex shows a real raft-rs port proved against a Raft spec in Verus (safety only, 270 trusted lines, tools Verus and Z3; it found a number of raft-rs and openraft defects, listed in rust-consensus-crates.md section 2). For Zeta this is a *tool to borrow*, not a requirement: the proof costs 3.3x the code, and tracks a port, not Zeta's integration. Open question whether the verified port could itself be Zeta's core (MIT licence, but a port in Verus's subset of Rust, with the toolchain in the build) **[unverified: size of the delta to raft-rs and performance, which ReFlex reports separately]**.
6. **Jepsen-style black-box checks** on real containers (real OS, fsync, clocks): openraft runs eight nemesis scenarios on every push to main ([README](https://github.com/databendlabs/openraft)). Zeta's simulator covers partition, loss, duplication, crash; add pause, clock skew and a log-corruption nemesis (sections 3 and 6).
7. **Mutation testing of the tests** as in E-0036 and E-0048: each mutation of the core must be caught; a mutation score is the acceptance criterion.
8. **Fresh-agent review** with only the spec and the diff (CLAUDE.md "Reviewing").

### 8.3 Effort and risk

| Item | Estimate **[analysis]** |
|---|---|
| Core in Rust, written by agents, to first passing simulator runs | 1-2 weeks of agent time; 5-7k lines, comparable to raft-rs's verified port |
| TLA+ model of core plus lease/support, with TLC runs | 1-2 weeks; the most valuable part and needed for P12 under any option |
| Differential and golden-test harness | about 1 week; also useful against a pinned raft-rs |
| Reaching confidence parity with raft-rs | the long pole: weeks of simulator running at `ZETA_TEST_SCALE` large, plus Jepsen-style runs; no shortcut |
| Review burden | high: every line is consensus logic and wire protocol, both human-gated |

Risks, ranked by the 2026 evidence: (1) **subtle logic bugs in read, membership and pipelining paths**, exactly where raft-rs, etcd/raft (#392) and openraft (#2245, #2246) all had bugs in 2026; an etcd-descended core inherits the *known* ones, a new core has *unknown* ones; (2) **a second consensus implementation to keep in step** while raft-rs is still used for comparison; (3) **drift** between spec, model and code unless the TLA+ or stateright model is in CI; (4) the one thing that cannot be tested away, a mistaken assumption shared by author and tests (CLAUDE.md's fresh-agent review addresses it).

### 8.4 Recommendation (2026-12-16)

Ranked, with the evidence behind each rank.

1. **Stay on raft-rs and take the E-0061 pin, but pick the revision deliberately.** Reasons: it is the only sans-IO core with all of Zeta's required features and Zeta's simulator results; it is a replaceable layer behind `zeta-replica`; its known defects (raft-rs #599-#611, #595, #600) sit in paths Zeta does not use yet (`batch_append`, caller-reused read contexts) or has not shipped yet (removal of a leader or node, snapshot install), so they can be tested for before stage 3 ships them. Before pinning: (a) read raft-rs's open issues again; (b) put the three removal cases, the entry-less ReadIndex and the snapshot-timeout case into the simulator; (c) decide whether to carry ReFlex's patches in a vendored copy. A vendored copy (option B) is the fallback if upstream does not take correctness fixes by the time stage 3 starts. Gated: dependency source.
2. **Build the verification that makes any later switch cheap, now.** The golden tests and differential harness (8.2 items 1-3) and a TLA+ model of lease plus store liveness (P12) are needed whether Zeta later vendors raft-rs, adopts openraft or writes its own core, and they raise confidence in raft-rs today. They change no code, format or wire protocol.
3. **Do not switch to openraft now; keep it as a measured fallback.** Its determinism objection is smaller than E-0022 said (the `Engine` is I/O-free and `rt-sim` is deterministic), its fixes land faster, and it carries flexible quorums. But it needs an async rewrite of the replica thread model, has no shared-log multi-group support, is pre-1.0, and no listed user runs thousands of groups per node. A **spike** (one range, Zeta's log writer behind `RaftLogStorage`, same simulator seeds, 1 KiB values with fsync) is the proportionate way to find out; it needs a new dependency, so it needs approval.
4. **Do not write our own core yet; prepare so that it is a decision, not a leap.** The gain is protocol freedom (P12 election suppression, allocation-free messages), and neither is measured as needed. Revisit when the TLA+ model of P12 shows that the support protocol needs changes *inside* the Raft core. The path then is option B first (vendor and patch), a new core last.
5. **No chained, relay or pull topology for voters; keep the hook for learners and snapshots.** With one voter per zone every topology moves the same cross-zone bytes and the star hides any one slow follower. See [chained-raft.md](chained-raft.md) §5. The optional experiment is a deterministic model of star, chain and delegate under a slow member.

**What evidence would change the recommendation:**

| Evidence | Moves to |
|---|---|
| raft-rs maintainers decline or ignore correctness fixes through stage 3 start; or a new raft-rs defect that the simulator cannot catch in a path Zeta needs | vendor raft-rs (option B), then possibly openraft |
| the openraft spike runs Zeta's simulator seeds with no divergence, and matches Zeta's 3-node W2 figures (E-0048) with fsync | openraft, rewriting the replica around its `Engine` and `RaftLogStorage` |
| the TLA+ model of store-level support needs election or check-quorum changes inside the core | vendored raft-rs with patches, then own core |
| a profile at thousands of ranges per node shows per-group tick cost or allocation in raft-rs dominating after the shared log writer exists | own core, or vendored raft-rs with allocation fixes |
| leader NIC or message CPU, not fsync, limits a node; or groups with two or more voters per zone ship | simulate and then prototype a delegate (TiKV-style) topology |
| ReFlex's verified raft-rs port tracks upstream fixes and proves cheap to depend on | adopt the verified port as the pinned revision |

## 9. Update 2026-12-25: how much performance a custom core could gain, measured

The owner asked how much faster Zeta could be with a Raft of its own. Sections 1 and 8 estimated "small; needs a profile". This is the profile. **Answer: at most about 5% of throughput where the replica thread is the limit, and nothing that shows where the disk is.** What would make commits faster lies around the core, and Zeta already owns that part.

### 9.1 Method

- One Mac (M1 Pro, 10 cores), three `zeta-server` processes and the load generator, main at ac6db20, data on a RAM disk. Syncs there cost almost nothing, so batches are small, the Raft core runs as often as it can, and its share is the highest it will be: **this setup favours a custom core**. It says nothing about I/O.
- `sample` at 1 ms for 6 s on every node. Inlined calls were resolved from debug information, and each sample counted for the innermost frame that belongs to a component. One profile per workload.
- A microbenchmark of the library alone: three `RawNode`s in one process, driven as `replica.rs` drives them (async ready), with in-memory storage; raft-rs 0.7.0 and master (b7a2521). Beside it a hand-written happy path (terms, progress, quorum commit, fixed headers, shared payload; no elections, conflicts, membership or flow control), a floor that no complete core reaches.

### 9.2 What the library costs

Per commit of one entry, **all three replicas together**, three rounds:

| | raft-rs 0.7.0 | raft-rs master | hand-written happy path |
|---|---|---|---|
| core only | 2.1-4.4 us | 2.5-7.3 us | 0.1-0.6 us |
| with messages encoded and decoded, 1 KiB entry | 6.3-7.1 us | 5.9-7.9 us | 0.2-0.5 us |
| the same, 32 KiB entry | 11-12 us | 11-13 us | 2.6-4.1 us |
| the same, 256 KiB entry | 45-61 us | 37-58 us | 14-31 us |
| allocations (core / with messages) | 17 / 31 | 17 / 31 | 2 / 4 |
| messages | 8 | 8 | 4 |

So a custom core could be some 10 times cheaper than raft-rs for small entries and 2 to 4 times for large ones, but of a cost of a few microseconds that a whole batch of writes shares. Master is no faster than 0.7.0. An idle group costs 1-3 us per tick for its three replicas, a heartbeat round included: at 10 ticks a second, 10,000 groups would cost 0.1-0.3 of a core, spread over the nodes.

### 9.3 Its share of a real node

Share of the busy time of the replica threads, which run the core:

| Load, 3 nodes | Node | Core | Messages and log entries in protobuf | Applying (engine) | Replica threads busy |
|---|---|---|---|---|---|
| W2, 1 KiB, 512 in flight, 50 k/s | leader | 1.5% | 3.1% | 67% | 0.85 core |
| | follower | 0.7% | 2.0% | 78% | 0.48 core |
| W2, 1 KiB, 64 in flight, 30 k/s | leader | 4.4% | 2.3% | 52% | 0.35 core |
| W3, 128 B, 512 in flight, 71 k/s | leader | 1.0% | 0.3% | 76% | 0.76 core |
| W2, 12 ranges, 50 k/s | one of three, each leading some ranges | 1.6% | 1.0% | 69% | - |

Of a whole node's CPU time, the core is 0.3-1.0% and the protobuf work 0.1-2.6%.

- **Ceiling.** Where the replica thread is close to full (the first and third loads), a core that cost nothing would free 1.3-4.6% of it. The 6.7% of the second load frees a thread that is two thirds idle. Part of the protobuf share is copying the entry into the log, which any core needs.
- **Latency.** For entries up to 32 KiB, all three replicas' part together is at most 12 us, which is 0.4-1.6% of one log sync on this project's hosts (0.75-2.7 ms, E-0093, E-0097). On a drive with power-loss protection, which may sync in some 50 us **[unverified for Zeta, #44]**, it would be more, but still less than the network and the wake-ups between threads (0.27 ms, E-0093).

**Would fewer messages help?** raft-rs announces each commit in a message of its own, so a lone write takes 8 messages where 4 would do. It has a switch for that (`skip_bcast_commit`: the commit index goes with the next append or heartbeat). Same RAM disk, one range, 1 KiB values, 5 s per run, medians of three interleaved rounds, throughput and p50:

| | W2, 64 in flight | W3, 64 in flight | W2, 512 in flight | W3, 512 in flight |
|---|---|---|---|---|
| 3 nodes, as today | 37.9 k (1.6 ms) | 33.9 k (1.6 ms) | 69.0 k (6.6 ms) | 55.2 k (7.7 ms) |
| 3 nodes, half the messages | 40.1 k (1.5 ms) | 33.7 k (1.6 ms) | 64.4 k (7.6 ms) | 47.5 k (9.3 ms) |
| 1 node | 64.4 k (1.0 ms) | 59.9 k (1.0 ms) | 93.5 k (5.5 ms) | 89.6 k (5.9 ms) |

No gain at 64 in flight beyond the spread of the runs (W2 34.1-40.2 k against 38.7-40.4 k), and 7-14% less at 512. Why it is slower there was not looked into. Three nodes are well behind one here, but the three share one machine's cores with the load generator, and the core's share above explains almost none of the gap.

### 9.4 What a protocol of our own could add

| Idea | Needs our own core? | For Zeta **[analysis]** |
|---|---|---|
| Send before the own fsync, commit without the own disk, apply before persisted, own lease | no | done (E-0036, E-0048); these were the large gains |
| One heartbeat per pair of nodes; idle ranges that stop ticking | no: TiKV (hibernation) and CockroachDB (both, quiescence **[unverified]**) do it around the core ([tikv.md](tikv.md), [cockroachdb.md](cockroachdb.md)) | the real cost of many ranges is messages and wake-ups (E-0279), not the core: [#87](https://github.com/ClaudioAlbertin/zetadb/issues/87) |
| Node-level liveness that replaces check-quorum and holds back elections | yes, or a patched raft-rs | CockroachDB measured up to 85% less CPU for *maintaining leases* at scale ([post](https://www.cockroachlabs.com/blog/distributed-database-leader-leases)); Zeta's ranges per node are far below that |
| Out-of-order acknowledgement and commit ([PolarFS](https://www.cs.purdue.edu/homes/csjgwang/CloudNativeDB/PolarFSVLDB18.pdf): half the latency, twice the bandwidth, on RDMA) | yes | little: a node's ranges share one log stream, so a later entry is never durable before an earlier one |
| One round trip for writes that commute (CURP, Nezha) | a different protocol, and different clients | saves a round trip between nodes; the only large latency gain on this list, across zones at most. No need measured |

Nobody seems to have published a gain from replacing one Raft library by another. The gains found are from the layer around the core: etcd's asynchronous storage writes (29% less latency, 73% more peak throughput, [etcd-io/raft#8](https://github.com/etcd-io/raft/pull/8)), which Zeta has had since E-0048. CockroachDB saw no change in latency from taking up optimisations of the core itself ([cockroach#89632](https://github.com/cockroachdb/cockroach/pull/89632)). The search was not exhaustive.

### 9.5 Recommendation

1. **Do not write our own core for performance.** R-IMPL-5 asks for a benchmark or profile that shows the library causing real problems; this one shows the opposite. Section 8.3's cost (weeks, and every line human-gated) would buy at most 5%.
2. **raft-rs being unmaintained is the better argument,** and it is about safety: see [raft-rs.md](raft-rs.md) §3c. The proportionate answer is a vendored copy with the fixes we need (option B), which costs days, keeps the simulator's results and leaves the way to our own core open. *Done the same day (E-0286).*
3. **For speed, work around the core:** applying is 52-85% of the replica threads' work ([#23](https://github.com/ClaudioAlbertin/zetadb/issues/23), [#24](https://github.com/ClaudioAlbertin/zetadb/issues/24)), then the log's sync ([#32](https://github.com/ClaudioAlbertin/zetadb/issues/32)) and the cost of many ranges (#87).

**What would reopen this:** a profile in which the core and its messages take over 15% of a thread that limits throughput, on a device whose sync takes under about 20 us, or at thousands of ranges per node after heartbeats are coalesced; or a design for node-level liveness that a patched raft-rs cannot carry.
