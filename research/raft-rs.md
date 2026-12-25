# raft-rs: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, one fsynced Raft log per node as the only WAL, own LSM engine, deterministic simulation of everything). Date: 2026-12-17; updated 2026-12-16 (later session: main-branch activity since 0.7.0, open correctness issues, and the verified port; see section 1b and 3b). Updated 2026-12-25: three more open issues (3c), and the library's cost measured (4).

## Method and confidence

Read: Zeta's `crates/zeta-replica/src/replica.rs` (raft-rs usage, `Config` at the top of `open`), ARCHITECTURE §3.6, EVOLUTION E-0007, E-0018, E-0022, E-0034, E-0035, E-0036, E-0048, E-0051; the raft-rs [README](https://github.com/tikv/raft-rs), [CHANGELOG](https://raw.githubusercontent.com/tikv/raft-rs/master/CHANGELOG.md), the [crates.io release list](https://crates.io/api/v1/crates/raft) and the [GitHub commit feed](https://api.github.com/repos/tikv/raft-rs/commits?per_page=8) (all fetched 2026-12-17). The existing note `research/tikv.md` covers TiKV's raftstore around the library and is not repeated here. Facts not fetched today are marked **[unverified]**; my own reasoning is marked **[analysis]**.

One correction to the premise of this research task: raft-rs **does** have joint consensus, pre-vote and check-quorum (see 2.2). What it lacks is listed in 2.3.

## 0. Shape

```mermaid
flowchart TD
  APP["application (Zeta Replica): owns log storage (Storage trait), transport, timers, apply, leases, threads"] -->|"tick/step/propose"| RN["raft-rs (pure state machine): RawNode, Raft(Storage), progress, inflights, read_only, votes"]
  RN -->|"Ready / LightReady"| APP
  APP -->|"persist entries+hard state, then send msgs, async mode: advance_append_async + on_persist_ready"| VF["Vfs log, sockets, LSM"]
```

raft-rs implements only the core consensus module. Storage, transport, clock and threads belong to the user, which is exactly why E-0022 chose it: it does no I/O, so it runs under Zeta's simulator unchanged.

## 1. Maintenance status

- Last crates.io release: **0.7.0 on 2023-03-07**; 13 releases since 2015 ([crates.io](https://crates.io/api/v1/crates/raft)). Releases are rare: 0.5 (2019-02), 0.6 (2021-06), 0.7 (2023-03).
- `master` is alive: commits on 2026-12-08 (prost codec to 0.14), 2026-12-01, 2026-11-26, 2026-05-13 (unstable-buffer memory leak), 2026-04-14, 2026-03-18 (avoid cloning byte arrays), 2026-03-02 ([GitHub commits](https://api.github.com/repos/tikv/raft-rs/commits?per_page=8)). About 760 commits total, 56 open issues, 35 open PRs, Apache-2.0, used by TiKV ([README](https://github.com/tikv/raft-rs)).
- Two unreleased master changes matter to Zeta:
  1. **PR #604 (2026-12-01): ReadIndex requests on a new leader are queued until it commits its first entry of the term, instead of silently dropped.** This is the behaviour that cost Zeta time in E-0036 (it had to wait for `commit_to_current_term()` and retry after an election timeout). Zeta's workaround stays correct but could be simplified.
  2. **`prost-codec` without the `protobuf` dependency (2026-03-02), prost 0.14 (2026-12-08).** With this, the second protobuf crate (rust-protobuf 2) and the `scripts/protoc-compat` shim of E-0035 could go away. MSRV for that feature is Rust 1.85 per the README.
- **[analysis]** The library is "maintained by TiKV's needs": bug fixes and dependency bumps land, features do not. An unreleased master means adopting it needs a git dependency (or a vendored copy), which is a new-dependency decision for the human (CLAUDE.md gate).

### 1b. What changed on main since 0.7.0 (2026-12-16 update)

Counted from the [commit list since 2023-03-08](https://api.github.com/repos/tikv/raft-rs/commits?since=2023-03-08T00:00:00Z&per_page=100): **32 commits in 45 months** (2023: 10, 2024: 11, 2025: 3, 2026: 8), by about ten authors, most by two (6 each). Of these about ten are code changes that matter; the rest are typos, clippy and CI:
- features: `max_apply_unpersisted_log_limit` (apply before persist, #537, 2024-03; TiKV RFC 0112), `disable_proposal_forwarding` (#552, 2024-10), `prost-codec` without rust-protobuf (#579, 2026-03), prost 0.14 (#603, 2026-12), avoiding byte-array clones (#574, 2026-03);
- fixes: "next index shall be larger than match index" (#557, 2024-12), "fix applied upper bound" (#543), reset the unpersisted-apply limit in `become_follower` (#561, 2025-02), unstable-entries buffer leak (#589, 2026-05), ReadIndex requests queued instead of dropped on a new leader (#604, 2026-12-01), `rand` bump (#586).
- **[analysis]** Main is maintained by a small group, with a few real fixes a year, and no release for 45 months. A pinned git revision brings the 45 months of changes above and the open correctness issues in 3b; neither is a reason to stay on 0.7.0, which has all the same bugs and more.
- Open on 2026-12-16: 91 issues and PRs on GitHub; follower-replication PRs from 2019 and 2022 ([#249](https://github.com/tikv/raft-rs/pull/249), [#485](https://github.com/tikv/raft-rs/pull/485)) and the step-down-on-removal PRs #584 and #594 are unmerged.

## 2. API and features

### 2.1 API

- `RawNode<S: Storage>`: `tick()`, `step(msg)`, `propose(ctx, data)`, `propose_conf_change`, `campaign`, `transfer_leader`, `read_index(ctx)`, `request_snapshot`, `ready()`, `advance(rd)`.
- `Ready` carries entries to persist, hard state, committed entries, messages (leader's go out immediately; followers' only after persist), snapshot, read states. `LightReady` carries what follows `advance`.
- **Async ready (0.6, 2021):** `advance_append_async(rd)` returns control without waiting; the application later calls `on_persist_ready(number)`, and persisted messages (`persisted_messages`) are released then. This is what Zeta's asynchronous log (E-0048) uses.
- `Storage` trait (the application implements it: `initial_state`, `entries`, `term`, `first_index`, `last_index`, `snapshot`). 0.7 added `GetEntriesContext` so entries can be fetched asynchronously.
- Config knobs that matter: `election_tick`, `heartbeat_tick`, `min/max_election_tick`, `pre_vote`, `check_quorum`, `read_only_option` (`Safe` or `LeaseBased`), `max_size_per_msg` (default 0 = one entry per message), `max_inflight_msgs` (256), `max_uncommitted_size`, `batch_append`, `max_committed_size_per_ready`, `max_apply_unpersisted_log_limit`, `priority`, `skip_bcast_commit`, `disable_proposal_forwarding`. Source: [config.rs](https://raw.githubusercontent.com/tikv/raft-rs/master/src/config.rs).

### 2.2 What it has (changelog evidence)

| Feature | Since | Source |
|---|---|---|
| Pre-vote (with bug fixes for pre-vote and check-quorum compatibility) | 0.3 / 0.3.1 (2018) | [CHANGELOG](https://raw.githubusercontent.com/tikv/raft-rs/master/CHANGELOG.md) |
| Check-quorum | 0.3.1 or earlier | same |
| Learners | 0.2 (a learner isolation bug was fixed in 0.2) | same |
| Joint consensus (ConfChangeV2), experimental in 0.5, **stable in 0.6** | 2019 / 2021 | same |
| Flow control ported from etcd/raft (inflights, aggressive flow control), uncommitted-size limit | 0.6 | same |
| Group commit for geo-replication safety (TiKV feature) | 0.6 | same |
| Asynchronous Ready | 0.6 | same |
| Fast log rejection (follower hints) | 0.6 | same |
| Leadership transfer, ReadIndex, follower read | earlier | README / TiKV docs |
| Priority-based election | 0.7 | same |

### 2.3 What it lacks

- **No I/O of any kind**: transport, log storage, snapshots transfer, timers are all ours (a feature for Zeta, a cost too).
- **No multi-group support.** Each `RawNode` is independent. Sharing one log writer and one fsync across groups, store-level heartbeats, hibernation and per-store scheduling are the application's job. TiKV built them in raftstore ([tikv.md](tikv.md) §1). raft-rs even ships no heartbeat coalescing.
- **No safe lease.** `ReadOnlyOption::LeaseBased` relies on the leader's own election-timeout clock and `check_quorum`, and Zeta's simulator showed it serving stale reads (E-0036, up to 73 ms). The raft-rs docs themselves warn about clock drift. An open question since 2019 asks whether transfer-leader is safe with lease read ([raft-rs #234](https://github.com/tikv/raft-rs/issues/234); status unverified). TiKV has its own lease code in raftstore.
- No leader fortification / store-liveness style support (see `raft-implementations.md`, CockroachDB).
- No built-in zero-allocation path: messages, entries and `Ready` are heap protobuf objects. `Bytes` is used for entry data with the default codec (0.6), so payload copies are limited, but allocation per message remains **[analysis]**.
- Election timeouts use `thread_rng`; Zeta overrides each with `set_randomized_election_timeout` (E-0036). Determinism needs this one patch point and nothing else, according to Zeta's simulator results.

## 3. Correctness record

- Production use: TiKV (many thousands of clusters) since 2017, and the raft logic itself descends from etcd/raft, the most widely used implementation ([etcd-io/raft README](https://github.com/etcd-io/raft)).
- Known bugs that touch consensus reads: [tikv/tikv#9351](https://github.com/tikv/tikv/issues/9351), ReadIndex returning a stale index right after a leader transfer, fixed in v5.1.1 via PR #9549; raft-rs #234 above. Both are lease/ReadIndex interactions with transfer, the area where Zeta already built its own rules (no lease during transfer, E-0036).
- Jepsen has analysed TiDB 2.1.7 (2019) but the findings were mostly transactional ([tikv.md](tikv.md) §2.1). **No Jepsen analysis of raft-rs itself** **[unverified: none found in the Jepsen index fetched today]**.
- Zeta's own record: its simulator found the LeaseBased problem (E-0036), the persisted-index weakness in groups of five or more (E-0048: "raft-rs's persisted index can be fooled in groups of five or more", worked around with Zeta's own per-write count), and silent ReadIndex drops. Three real surprises in about a week of use. All three were found by Zeta's tests, not the library's. **[analysis]** This is evidence for keeping the simulator as the real safety net regardless of which library is used.

### 3b. Open correctness issues on main (2026-12-16 update)

A verification effort ([ReFlex](https://github.com/reflex-prover/reflex), Verus refinement proof of a raft-rs port; details in [rust-consensus-crates.md](rust-consensus-crates.md) §2) filed these against master, all open today:

| Issue | Defect | Zeta exposure **[analysis]** |
|---|---|---|
| [#600](https://github.com/tikv/raft-rs/issues/600) | ReadIndex context reuse lets a late heartbeat echo confirm a read at a deposed leader (stale read); etcd/raft had it too (etcd-io/raft#392, fixed in #397) | none expected: Zeta's contexts are a monotonic counter (`replica.rs` `next_read_ctx`) and Zeta uses `ReadOnlyOption::Safe`; a restart resets the counter but stale echoes carry an older term |
| [#599](https://github.com/tikv/raft-rs/issues/599) | with `batch_append`, a follower acknowledges a phantom index, which can advance the commit index | none: Zeta does not set `batch_append` |
| [#609](https://github.com/tikv/raft-rs/issues/609), [#610](https://github.com/tikv/raft-rs/issues/610), [#611](https://github.com/tikv/raft-rs/issues/611) | panics: removed node campaigns and wins; election timeout between persisting and applying a snapshot; leader applies its own removal | membership removal and snapshot install arrive in stage 3; test all three in the simulator before then. Process panics here are availability bugs, not safety bugs, but a panic loop on a replica is an outage |
| [#595](https://github.com/tikv/raft-rs/issues/595) | an entry-less `MsgReadIndex` from a peer panics `RawNode` | check that Zeta's message decoding rejects it |
| [#511](https://github.com/tikv/raft-rs/issues/511) | initialisation with term 0 allowed | check Zeta's bootstrap |

Reading: raft-rs's code descends from etcd/raft and inherited etcd's fixes late or not at all (#600). The ReFlex repository carries small patches for these (its `fixes.md`), a possible source for a pinned revision. The maintainers had not commented on #609-#611 on the day they were filed; on #600 only a bot and a contributor offering a port (2026-11-14) had commented.

### 3c. New since then (2026-12-25 update)

No release and no commit on master since 2026-12-08. All issues in 3b are still open. Three more, all with a reproducing test:

| Issue | Defect | Zeta exposure |
|---|---|---|
| [#613](https://github.com/tikv/raft-rs/issues/613) | with async ready, a group's only voter sends entries of a term that is not durable yet; after a crash it leads that term again, and it and a learner hold different entries at the same index | **exposed** in ranges with one voter and a learner (replication factor 1, while a replica is added or moved): a unit test saw such an entry leave. Ranges with two or more voters are not. [zetadb#132](https://github.com/ClaudioAlbertin/zetadb/issues/132) |
| [#615](https://github.com/tikv/raft-rs/issues/615) | while a snapshot request is pending, an older snapshot is installed and can remove an acknowledged entry, so a committed one can be lost | none expected: `Replica::receive_snapshot` drops snapshots below the requested index before raft-rs sees them. Not tested against this case |
| [#616](https://github.com/tikv/raft-rs/issues/616) | a snapshot requested at an uncommitted index can keep a group from committing | none expected: Zeta asks from an index that the node had applied (`wiped_at`, E-0260), so a committed one |

Fixes are proposed for some ([#617](https://github.com/tikv/raft-rs/pull/617), [#618](https://github.com/tikv/raft-rs/pull/618)); none is merged. **[analysis]** Defects are now found faster than they are fixed upstream, which favours a vendored copy with the fixes we need over a pinned revision. The owner chose that on the same day (E-0286): `third_party/raft-rs`, from master at `b7a2521`.

## 4. Performance

- **Measured on 2026-12-25** ([building-our-own-consensus.md](building-our-own-consensus.md) §9): 2-4 us of CPU per commit for all three replicas together, 6-13 us with messages of up to 32 KiB encoded and decoded; master is no faster than 0.7.0. In a node under write load, the core and its protobuf work are 0.5-7% of the replica threads' work.

- No published raft-rs benchmarks: the README says building "an appropriate benchmarking suite" is ongoing; the repo has Criterion benches only ([README](https://github.com/tikv/raft-rs)).
- Indirect numbers: TiKV runs raft-rs inside raftstore; see [tikv.md](tikv.md). Zeta's own cross-database table (BENCHMARKS.md) includes TiKV as a whole system, not the library.
- Zeta's measurements (E-0048, 2 CPU containers): 1 node, W5, 37k ops/s p50 1.2 ms; 3 nodes, W5, 30k ops/s p50 0.9 ms; W2 (write-heavy) 3 nodes 9.5-12.7k ops/s, p50 4.1-4.3 ms. E-0048 measured the replica thread: the log fsync took **87%** of it and apply about 5 us per op. So at the moment the consensus library's CPU is not on the critical path; the disk is. **[analysis]** A faster Raft core would change throughput by a few percent until fsync cost is hidden further (power-loss-protected NVMe, multi-group fsync sharing).
- Groups per node: unmeasured for raft-rs alone. TiKV's guidance is that per-region fixed cost limits scale and that hibernation or larger regions are needed past hundreds of thousands of regions ([tikv.md](tikv.md) §1.3).

## 5. Fit with a deterministic simulator

Excellent, and the reason it was chosen. Synchronous, no threads, no clock, no sockets, no async runtime. Zeta runs it today in the simulator with loss, duplication, partitions and torn-write crashes (E-0034, E-0048). The single non-determinism source found is the election-timeout randomisation, already patched.

## 6. What Zeta should take

1. *(Done on 2026-12-25 as a vendored copy, E-0286, with prost, E-0288.)* **Move to raft-rs master via a git revision (or vendor it)** when stage 3 starts (E-0061 approved the pin; 2026-12-16: pick the revision after reading 3b, and consider the ReFlex patches). Effect: removes rust-protobuf 2 and the protoc shim (E-0035), removes the silent ReadIndex drop, picks up the memory-leak fix of 2026-05-13. Effort: a day. On-disk format: the Raft log stores raft-rs protobuf messages today; moving to prost types changes the encoded structs' Rust types but the wire encoding of protobuf is the same, so the format should not change (confirmed on 2026-12-25 by a test, given `packed = false` on the lists of `ConfState`, E-0288). New dependency source: needs human approval.
2. **Keep the wrapper strategy**: Zeta's own lease, per-write persistence counting and election-timer overrides are small and tested. Keep them outside the library.
3. **Build the multi-group layer ourselves on top of raft-rs** (shared log writer so one fsync covers all groups, store-level heartbeat or liveness, hibernation): the library gives no help here but also gets in no way. See `building-our-own-consensus.md`.
4. Use raft-rs's `max_apply_unpersisted_log_limit` knowledge (TiKV RFC 0112): Zeta already applies on commit, so it has the same idea, built independently.

## 7. What Zeta should not take

- `ReadOnlyOption::LeaseBased` (unsafe, proven by the simulator).
- raft-rs's `max_size_per_msg = 0` default and other defaults tuned for TiKV; keep explicit settings.
- TiKV's hibernation as the first answer to idle-group cost; Zeta's requirement is fast failover **[analysis]**, see [tikv.md](tikv.md).

## 8. Verdict (as a consensus library to keep)

*2026-12-16 addendum:* the verdict stands but the cost of "keep" is now clearer: a pinned main with a list of known open defects (3b) and a maintainer group that fixes a few things a year. Details and alternatives are in [rust-consensus-crates.md](rust-consensus-crates.md) and [building-our-own-consensus.md](building-our-own-consensus.md) §8.


Keep, with caveats: it has every Raft feature Zeta needs for stage 3 (joint consensus, learners, pre-vote, check-quorum, leadership transfer, async persistence), it is simulator-friendly, and it is licensed Apache-2.0. Weaknesses: slow release cadence (git master needed), no multi-group, no safe lease, protobuf allocations. Replacement only makes sense if stage 3 shows a measured cost (see `building-our-own-consensus.md`).

## 9. How to benchmark it

raft-rs is a library: benchmark it through a harness, not as a server. `raft` 0.7.0 on crates.io (Apache-2.0) builds with stable Rust plus protoc 3.x (E-0035) or, on master, with `prost-codec`. A micro-benchmark that drives N `RawNode`s in-process with in-memory storage and no network measures library CPU per proposal and per tick (the repo's `benches/` use Criterion). For a fair comparison with other libraries use the same harness shape: 3 nodes in one process, fsync-less memory storage first to isolate library CPU, then a real-fsync log, 1 KiB payloads, batch sizes matching Zeta's group commit (~32 writes per entry), and 1, 100, 1,000 and 10,000 idle groups to measure the per-group tick cost.
