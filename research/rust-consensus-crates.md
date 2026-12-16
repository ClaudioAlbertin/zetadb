# Rust consensus crates: the field around raft-rs and openraft

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft over raft-rs, one shared fsynced log per node, deterministic simulation, code written by AI agents). Date: 2026-12-16. The two big candidates have their own notes ([raft-rs.md](raft-rs.md), [openraft.md](openraft.md)); this note covers everything else found, and the tools around them.

## Method and confidence

On 2026-12-16 I queried the [crates.io API](https://crates.io/api/v1/crates?q=raft&sort=downloads) for "raft", "multi-raft", "raft consensus", "paxos", "viewstamped", "raft state machine" and "raft log", then read the README and GitHub metadata ([GitHub API](https://api.github.com/)) of the serious hits. I read READMEs, not source, so internals are **[unverified]** unless stated. Download counts say adoption, not quality. Production users come from each project's own list. Reasoning of my own is **[analysis]**.

Selection test for Zeta (from CLAUDE.md and SPEC R-EXEC-3): the core must be a **synchronous state machine with no threads, timers, I/O or async runtime of its own**, so the simulator can drive it; it must support what Zeta needs (pre-vote, check-quorum, learners, joint consensus or an equivalent safe membership change, ReadIndex, snapshots); and it must be maintained.

## 0. The field at a glance

| Crate | Latest (crates.io) | GitHub | Sans-IO core? | Pre-vote / check-quorum | Membership | Verdict for Zeta |
|---|---|---|---|---|---|---|
| **raft** (raft-rs) | 0.7.0, 2023-03-07 | tikv/raft-rs, 3.4k stars, pushed 2026-12-08 | **yes** (`RawNode`) | yes / yes | joint consensus, learners | **current choice**; see [raft-rs.md](raft-rs.md) |
| **openraft** | 0.10.2, 2026-11-30 | databendlabs/openraft, 2.1k stars, pushed 2026-12-16 | inner `Engine` is I/O-free, public API is async | yes / yes ("quorum lease") | generalised, flexible quorums | the strongest alternative; async API; see [openraft.md](openraft.md) |
| **noraft** | 0.7.1, 2026-08-15 | sile/noraft, 54 stars, one maintainer | **yes** (`Node` + `Action`s, `no_std`, no deps) | not mentioned in README or crate docs | cluster changes, snapshots | small and clean; lacks the features Zeta needs; a design reference |
| **omnipaxos** | 0.2.4, 2026-10-18 | haraldng/omnipaxos, EuroSys '23 paper | struct, "any storage, network, runtime" | n/a (ballot leader election, resilient to partial connectivity) | reconfiguration | not Raft; research-grade; the protocol is a candidate, not the crate |
| **sorock** / lolraft | 0.12.0, 2025-12-10 | akiradeveloper/sorock, 201 stars | no (gRPC, async runtime) | **[unverified]** | **[unverified]** | one maintainer, own transport; no |
| **ursula** (Tonbo) | 0.12.4, 2026-12-14 | tonbo-io/ursula, 343 stars | no (built on openraft) | via openraft | via openraft | a *user* of openraft: "thread-per-core multi-Raft runtime" with a disk WAL; worth reading for how a thread-per-core multi-group layer wraps openraft |
| **async-raft** | 0.6.1, 2021-05-19 | abandoned | async | partial | partial | ancestor of openraft ([derived-from-async-raft.md](https://github.com/databendlabs/openraft/blob/main/derived-from-async-raft.md)); no |
| **little_raft**, **raft-lite**, **nezha** | 2020-2024 | hobby | mixed | no | no | no |
| 2026 newcomers: **paros**, **simraft-core**, **raft-fsm**, **viewstamp-proto**, **kimberlite-vsr**, **zero-rs-cluster**, **openpaxos-engine**, **rasterizeddb_raft**, **nodedb-raft** | first releases 2026-06 to 2026-12, tens to hundreds of downloads | single-author | several claim "sans-IO", "deterministic" | several claim pre-vote | claimed | **[analysis]** unproven; I did not evaluate them; note only that the sans-IO plus deterministic-simulation style Zeta uses is becoming common |

Not Raft but part of the picture:
- **tikv/raft-engine** 0.4.2 (2024-04-26), 645 stars: "persistent storage engine for Multi-Raft logs", the log store TiKV uses; relevant to Zeta's shared log design, not a consensus core ([tikv.md](tikv.md)).
- **drmingdrmer/raft-log** 0.4.8 (2026-12-07): a log crate by openraft's author; 4 stars **[unverified]** quality.
- **hiqlite** (SQLite plus openraft, 57k downloads), **Databend**, **CnosDB**, **RobustMQ**, **RocketMQ-rust**, **Walrus**: the production users listed by openraft ([users.md](https://github.com/databendlabs/openraft/blob/main/users.md)). No database with Zeta's requirements (thousands of groups per node, per-write fsync, leases) is listed; Databend uses it for a small metadata cluster.

## 1. What the survey shows

1. **Only two libraries are serious**, as the earlier notes said. The rest are single-maintainer or research code.
2. **The sans-IO core style is the right shape for Zeta, and it is shared by raft-rs, noraft, and (inside) openraft.** openraft's own docs describe `Engine` as "the Raft consensus algorithm, kept apart from storage, state-machine, and network I/O": it takes events and emits `Command`s, and a runtime executes them ([engine/mod.rs](https://github.com/databendlabs/openraft/blob/main/openraft/src/engine/mod.rs)). Whether `Engine` is a supported public API Zeta could drive directly is **[unverified]**; its types are generic over openraft's `RaftTypeConfig`, which would still have to be adopted.
3. **Multi-Raft with a shared log is missing everywhere.** openraft ships `openraft-multi`: "Multi-Raft adapters for connection sharing across Raft groups" (a router/connection pool, not a shared log or shared heartbeats) ([README](https://github.com/databendlabs/openraft/blob/main/multiraft/README.md)). raft-rs has none. Whoever adopts either builds the group layer, which Zeta already plans to.
4. **Simulation exists beside the libraries.** [madsim](https://crates.io/crates/madsim) (deterministic simulator for distributed systems, 8.4 M downloads, last release 2025-10) and openraft's `rt-sim` (single-thread FIFO async runtime with virtual time and a seeded RNG, [README](https://github.com/databendlabs/openraft/blob/main/rt-sim/README.md)) show that async cores can be run deterministically, at the price of owning the executor. Zeta's synchronous design avoids that price.
5. **Model checking and verification tools in Rust.** [stateright](https://crates.io/crates/stateright) (model checker for implementing distributed systems, 16 M downloads, 2.2k stars, MIT, pushed 2026-12-14): a Rust model of Raft checked exhaustively on small configurations is a cheap complement to the simulator **[analysis]**. And a Verus-based refinement framework, **ReFlex**, ported raft-rs and openraft and **found real bugs in both** (section 2).

## 2. Bugs found in the two big libraries by verification (2026-10 to 2026-12)

ReFlex ([repo](https://github.com/reflex-prover/reflex), MIT, 117 stars, [paper abstract](https://arxiv.org/abs/2612.17672), created 2026-01-13) proves, in Verus, that a port of the real code refines an abstract Raft specification, safety only. Its own records ([raft-rs verification summary](https://github.com/reflex-prover/reflex/blob/main/docs/ghost-log/raftrs/verification-summary.md), [raft-rs fixes](https://github.com/reflex-prover/reflex/blob/main/docs/ghost-log/raftrs/fixes.md), [openraft fixes](https://github.com/reflex-prover/reflex/blob/main/docs/ghost-log/openraft/fixes.md)) and the upstream issues it filed list:

- **raft-rs master**, filed 2026-10 to 2026-12, all open on 2026-12-16: stale read at a deposed leader through a reused ReadIndex context ([#600](https://github.com/tikv/raft-rs/issues/600), same bug as etcd-io/raft#392, which etcd fixed in #397); with `batch_append`, a follower acknowledges a phantom index ([#599](https://github.com/tikv/raft-rs/issues/599)); panics on a removed node campaigning ([#609](https://github.com/tikv/raft-rs/issues/609)), on an election timeout between persisting and applying a snapshot ([#610](https://github.com/tikv/raft-rs/issues/610)), on a leader applying its own removal ([#611](https://github.com/tikv/raft-rs/issues/611)), and on an empty `MsgReadIndex` ([#595](https://github.com/tikv/raft-rs/issues/595)); also term-0 initialisation ([#511](https://github.com/tikv/raft-rs/issues/511), open since 2023).
- **openraft**, found 2026-10-31, **fixed upstream**: a stale replication stream sends a later term's commit index with old entries so a follower applies an overwritten entry ([#2245](https://github.com/databendlabs/openraft/issues/2245)); on a pipelined stream the leader credits an acknowledgement with the wrong request's send time ([#2246](https://github.com/databendlabs/openraft/issues/2246)), which feeds lease and quorum-liveness reasoning; plus `change_membership` without a barrier (#2194), restored-leader log-id reuse (#2236) and a debug-assertion failure (#2196), all fixed. Separately, a user reported in 2026-09 that `handle_vote_req` returned before adopting a higher term, leaving a cluster **permanently split** after network churn ([#2117](https://github.com/databendlabs/openraft/issues/2117), closed).
- **[analysis]** Both libraries have **real safety-adjacent bugs in 2026**, in the paths Zeta needs most (reads, membership, pipelining, leases). That is not an argument against either; it is evidence that (a) no library removes the need for Zeta's own simulator, (b) a verified or model-checked core has a measurable payoff, and (c) the openraft findings are all closed, while raft-rs's are still open on 2026-12-16 (a contributor offered a port of the etcd fix for #600 on 2026-11-14; the time openraft took to close its issues was not checked).
- **Applicability to Zeta today** **[analysis from `crates/zeta-replica/src/replica.rs`]**: Zeta does not enable `batch_append` (not in its `Config`), so #599 does not apply. Its ReadIndex contexts are a per-replica **monotonic counter** (`next_read_ctx`, line 539), so a context is never reused in one process and #600's trigger does not occur; after a restart the counter restarts at 1, but a late echo from the previous incarnation carries a lower term and is dropped, so I expect no hazard (verify by test). #595 needs a malformed peer message: Zeta's decoder must reject an entry-less `MsgReadIndex` before `step` (check). #609-#611 concern **membership removal**, which Zeta will exercise in stage 3 (P4 learners, replacements): these are the cases to put in Zeta's membership tests before the first node removal ships.

## 3. What Zeta should take

1. **Treat raft-rs as "the best sans-IO Raft core available, with a known open-bug list"**, and add a standing step: when pinning a git revision (E-0061), read the open raft-rs issues and rerun the cases above (removal of a leader, campaign by a removed node, election timeout during snapshot apply, entry-less ReadIndex) in the simulator.
2. **Use ReFlex's raft-rs fixes as patches to consider** for a pinned revision or vendored copy (all are small; its `fixes.md` lists them as patches with raft-rs's own tests passing). Human gate: dependency and consensus logic.
3. **Study noraft** (a small, readable, `no_std` core) as the reference when scoping a Zeta-owned core; and **stateright** as the cheapest model checker for it.
4. **Keep openraft as the fallback**; all its verification findings are closed, where raft-rs's are open (turnaround time unchecked).

## 4. What Zeta should not take

- Any of the 2026 single-author crates for a system of record.
- sorock/lolraft, async-raft, little_raft.
- Download counts as a quality signal: `madsim` and `stateright` rank above most Raft crates because they are test tools.
