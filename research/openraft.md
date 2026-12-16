# openraft: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft on raft-rs, one shared fsynced Raft log per node, own LSM, everything under a deterministic simulator). Date: 2026-12-17.

## Method and confidence

Read on 2026-12-17: the [README](https://raw.githubusercontent.com/databendlabs/openraft/main/README.md) and [repo page](https://github.com/databendlabs/openraft), the [crates.io release list](https://crates.io/api/v1/crates/openraft), the [commit feed](https://api.github.com/repos/databendlabs/openraft/commits?per_page=5), the docs.rs page for [`RaftLogStorage`](https://docs.rs/openraft/latest/openraft/storage/trait.RaftLogStorage.html), and a search for the README's older benchmark text. Zeta side: EVOLUTION E-0022 (rejected for async-runtime reasons), E-0036, E-0048, ARCHITECTURE §3. I did **not** read openraft's source, so how its core uses its runtime and timers is **[unverified]**. Analysis is marked **[analysis]**.

## 0. Shape

```
 client write ---> Raft::client_write() (async)
                       |
        +--------------v---------------+  one tokio-like task: RaftCore
        | event-driven core: leader     |  (single owner of Raft state)
        | state, replication streams    |
        +--+-----------+-------------+--+
           |           |             |
   RaftLogStorage   RaftNetwork    RaftStateMachine     <- user traits
   append(entries, IOFlushed cb)   send AppendEntries   apply(), snapshots
   save_vote, truncate_after, purge
           ^
           | callback fires when durable; core counts a vote only then
           |
   AsyncRuntime trait: tokio | compio | monoio (single-threaded supported)
```

## 1. Status and cadence

- Stable line is **0.10**: 0.10.0 released 2026-11-10, 0.10.1 on 2026-11-19, 0.10.2 on 2026-11-30, after 38 alpha releases since mid-2026; 0.9.x gets bug fixes only (0.9.26 on 2026-11-09); 0.8 and older are closed ([releases](https://crates.io/api/v1/crates/openraft), [README](https://github.com/databendlabs/openraft)). Pre-1.0: the README says upgrades may include incompatible changes.
- Very active: commits on the day of the fetch (2026-12-16), including benchmark and monoio work. 0.9.25 alone has ~678k downloads, so it is widely used.
- Users listed: Databend (its meta-service), Walrus (message streaming), Hiqlite (embedded SQLite) ([README](https://github.com/databendlabs/openraft)). Databend runs it in production **[unverified: scale]**.
- License MIT or Apache-2.0 **[unverified]**.

## 2. API and storage traits

- Async API throughout: `Raft::client_write`, `add_learner`, `change_membership`, `ensure_linearizable`.
- Three user-implemented parts: log storage, state machine, network.
- `RaftLogStorage::append(entries, callback)` is **non-blocking by contract**: "should return quickly after buffering entries in memory", with an `IOFlushed` callback that fires when entries are durable, possibly before or after `append` returns. Writes (including votes) must be serialised in order. `save_vote` must be durable before it returns. `truncate_after`, `purge`, and an optional `save_committed` exist ([docs.rs](https://docs.rs/openraft/latest/openraft/storage/trait.RaftLogStorage.html)).
- **[analysis]** This matches Zeta's asynchronous log (E-0048) almost exactly: a separate writer coalesces appends, durability is reported by callback, the leader counts its own copy as a vote only once durable. In openraft the contract is part of the trait; in raft-rs Zeta bolted it onto `advance_append_async` and had to add its own per-write counting because raft-rs's persisted index could be fooled in groups of five or more.
- Membership: change "any set of nodes in one operation", using one log entry when safe or joint consensus otherwise; learners; configurable quorums (weighted, hierarchical, grid), with separate election and commit quorums ([README](https://github.com/databendlabs/openraft)).
- Reads: quorum-confirmed reads, **lease reads**, follower reads (README). How the lease is defined (relative to heartbeat send time, clock drift bound) is **[unverified]**. Zeta's E-0036 shows that this is the part to test hardest.
- Runtimes: Tokio, compio, monoio, plus single-threaded mode (README).

## 3. Performance (vendor numbers)

README table, "minimal storage and networking", hardware not stated in the current README, put/s:

| Clients | Single writes | Batch (4 entries) |
|---|---|---|
| 1 | 33,000 | |
| 64 | 912,000 | |
| 256 | 1,808,000 | |
| 1024 | 3,006,000 | |
| 4096 | 3,548,000 | 5,615,000 |

Earlier 0.9 README: 70,000 single-writer and about 1,014,000 at 256 clients (730,000 at 64), benchmarked on **no network, an in-memory store, three nodes in one process on a Mac M1 Max** ([README snapshot via docs.rs](https://docs.rs/crate/openraft/0.9.25/source/README.md); search summary). The README itself says this is not a real-world benchmark. Observation: the lone-writer rate **fell** from 70k to 33k between 0.9 and 0.10, which suggests the newer core trades single-request latency for batching, or the setup changed **[analysis]**. The latest commits are about "what lowers a lone write's clock" and sweeping raft-log flush waits, so the authors are working on this now.

Not comparable to Zeta: an in-memory log, no fsync, no network, 0.3 to 3.5 million "puts" per second. Zeta's bottleneck is the fsync (E-0048: 87% of the replica thread), which no consensus library removes. The relevant takeaways: the core is not the limit, and the batching design (streaming replication, batch writes) shows what a lock-free event loop can sustain.

Groups per node: **not documented**. The repo has a `multi-raft-kv` example: several independent Raft instances in one process with a router, in-memory storage ([search result, example listing](https://deepwiki.com/databendlabs/openraft/10.2-example-applications)). No shared log, no shared heartbeats; each group is its own async task tree. No published memory-per-group figure.

## 4. Correctness record

- Testing described by the project: a deterministic Turmoil-based simulation fuzzer in every CI build; a Jepsen suite with eight nemesis scenarios (partition, pause, kill, slow packets, flaky packets, clock skew, membership churn, all combined) on every push to `main`; stated 92% unit coverage ([README](https://github.com/databendlabs/openraft)). That is more systematic than most libraries. These are self-reported claims **[unverified]**: I did not find third-party Jepsen reports of openraft, and its version history (a long alpha series, several breaking changes per year) says the design is still moving.
- I found a stale-read fix in openraft's history only as an unrelated search hit **[unverified]**; check the issue tracker for `linearizable`, `lease` and `membership` labels before any serious evaluation.

## 5. Fit with a deterministic simulator

This is where E-0022 rejected it and where the question is subtle.
- Against: openraft is **async**; its core is a task that awaits storage, network, timers and channels. To run it under Zeta's simulator all of this must go through an executor and timer that the simulator controls. The `AsyncRuntime` trait (`spawn`, `sleep`, `Instant`, channels, mutexes) exists so a custom runtime can be plugged in, and Turmoil (a simulation runtime for tokio) is used by the project itself. So a deterministic run is feasible in principle **[analysis]**, but it means Zeta's simulator becomes (or embeds) an async executor with simulated time, and every Zeta component the Raft crate calls (log writer, transport, LSM apply) must be async-friendly. Zeta's replica is currently a synchronous state machine "no threads, no clock, no sockets" (ARCHITECTURE §2): a large reshaping.
- For: the callback-based durability contract, one core task per group (no thread interleavings inside a group), and the project's own deterministic fuzzer.
- Risk: hidden sources of non-determinism in a framework Zeta does not own (HashMap iteration, `tokio::select!` random branch order, wall-clock reads) **[analysis]**. Every upgrade needs a re-check.

## 6. What Zeta should take (ideas, not the crate)

1. **Make the storage contract explicit like openraft's**: append returns at once, durability arrives as a callback, writes are ordered, votes are synchronous. Zeta already does this; write it into the replica interface so the multi-group log writer (stage 3) keeps one ordered stream for all groups. No format change.
2. **Quorum abstraction and separate election/commit quorums** (flexible quorums). Not needed now; note it in case Zeta wants witness/learner replicas for cheap third zones **[analysis]**.
3. **Run a Jepsen-style nemesis list in CI** (partition, pause, kill, slow and flaky links, clock skew, membership churn, all at once). Zeta's simulator covers most except process pause and clock skew as separate scenarios; check that it does **[unverified]**.
4. **Study the lone-write latency work** (flush-wait sweeps) when tuning Zeta's group commit delay.

## 7. What Zeta should not take

- The crate, for now: async core and runtime, no multi-group sharing, pre-1.0 churn, and an unmeasured per-group cost. Reasons stay as in E-0022 but are now more specific; the main one is not a deficiency of openraft but that Zeta's replica is a synchronous deterministic state machine and its whole simulator is built around that.
- Its benchmark numbers as a target: in-memory, no fsync.

## 8. Verdict on adopting it instead of raft-rs

Rank 2 or 3 of the options (see `building-our-own-consensus.md`). It is the strongest Rust alternative on features and testing culture, and the async durability contract fits Zeta's log. It would cost a rewrite of the replica thread model and simulator integration, to gain a more modern API but not (as far as I can tell) multi-group sharing. Revisit only if stage 3 measurements show raft-rs's tick/step cost or allocations dominate, or if raft-rs becomes unmaintained.

## 9. How to benchmark it

`openraft` 0.10.2 (crates.io, pre-1.0, Rust 2021+, tokio default; no exotic toolchain **[unverified]**). The repo has `benchmarks/minimal` and a `multi-raft-kv` example. Zeta could (a) run the minimal benchmark on its own Linux container to get comparable in-memory numbers, then (b) swap in a real log with fsync (a Zeta `LogWriter` behind `RaftLogStorage`) and 1 KiB values, 3 nodes with real sockets, to compare p50/p99 with Zeta's own 3-node figures (E-0048: 9.5-12.7k ops/s W2, p50 4.1-4.3 ms), and (c) run the multi-raft example with 1, 100, 1,000, 10,000 groups to measure idle cost and RSS per group.
