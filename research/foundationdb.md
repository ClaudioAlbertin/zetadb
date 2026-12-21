# FoundationDB: what Zeta can learn from it

Zeta is a distributed key-value database in Rust (multi-Raft, fsynced Raft log as the only WAL, own LSM engine, deterministic simulation, targeting ledgers and payments with RPO 0). Date: 2026-12-17, extended 2026-12-21.

## Method and confidence

I read the official docs and a summary of the SIGMOD 2021 paper. I could not extract text from the paper PDF (no PDF tool on this machine), so paper numbers come from the secondary summary and are marked **[secondary]**. Everything from memory is marked **[unverified]**; my own reasoning is **[analysis]**.

Sources:
- Architecture docs: https://apple.github.io/foundationdb/architecture.html
- Known limitations: https://apple.github.io/foundationdb/known-limitations.html
- Simulation and testing: https://apple.github.io/foundationdb/testing.html
- Configuration (engines, process classes): https://apple.github.io/foundationdb/configuration.html
- Paper review with evaluation numbers: https://muratbuffalo.blogspot.com/2022/03/foundationdb-distributed-unbundled.html (paper: "FoundationDB: A Distributed Unbundled Transactional Key Value Store", SIGMOD 2021, https://www.foundationdb.org/files/fdb-paper.pdf)
- CACM version, claims recovery usually under five seconds: https://cacm.acm.org/?p=227399
- Our own run: BENCHMARKS.md (E-0056).

## 0. Shape

```mermaid
flowchart TD
  C["client (fdb client lib: location cache, retries, 5 s txn clock)"]
  C -->|"1. GRV"| GRV["GRV proxy (rate-limited by Ratekeeper)"]
  C -->|"2. reads (direct)"| SS["storage server (key range, 5 s MVCC in memory, B-tree or RocksDB)"]
  C -->|"3. commit"| CP["commit proxy: batches txns"]
  GRV -->|"latest committed version"| SEQ["sequencer (master)"]
  CP -->|"commit version"| SEQ
  CP -->|"conflict ranges"| RES["resolvers (last 5 s of writes)"]
  CP -->|"mutations, after resolvers say OK"| TL["tlogs: fsync, append-only"]
  SS -->|"pulls mutations"| TL
  CC["control plane: coordinators (Paxos-like, store cluster state)"] -->|"cluster controller"| CCN["cluster controller"]
  CCN -->|"recruits sequencer, proxies, resolvers, tlogs#59; singletons: data distributor, ratekeeper"| SEQ
```

The stateless transaction subsystem (sequencer, proxies, resolvers) is replaced as a whole on any failure; only tlogs and storage servers hold state.

## 1. Unbundled architecture and the commit path

Facts from the architecture docs:
- Roles: sequencer (called master), GRV proxies, commit proxies, resolvers, transaction logs (tlogs), storage servers, coordinators, cluster controller; data distributor and ratekeeper are singletons since 6.2.
- Reads: the client asks a GRV proxy for a read version. The proxy gets the latest committed version from the sequencer and confirms a replication-satisfying set of tlogs is still live, so a stale proxy cannot hand out an old version after a recovery. The client then reads directly from storage servers at that version.
- Commit: client sends the transaction to a commit proxy; the proxy obtains a commit version from the sequencer; sends the read and write conflict ranges to the resolvers; if no resolver reports a conflict the mutations go to the tlogs; once the tlogs have made them durable the client gets success.
- Concurrency control is optimistic: resolvers keep the last 5 s of committed write ranges in memory and reject a transaction whose read ranges intersect a write committed after its read version. Each resolver sees only its key range, so a transaction can be rejected falsely; the window is bounded by the 5 s.
- Tlogs fsync before acking; every log record is written synchronously to f+1 tlogs **[secondary]**. Storage servers pull mutations from the tlogs, hold ~5 s of versions in memory plus the on-disk copy from 5 s ago, and tlogs pop entries ~6 s after commit.
- Default counts: 3 commit proxies, 3 tlogs, 1 GRV proxy, 1 resolver; docs recommend at least 8 tlog processes in serious clusters (configuration page).

**Round trips [analysis, from the above].** Client to GRV proxy (1), proxy to sequencer and tlog liveness check (inside the cluster, ~1), read from storage (1), commit to proxy (1), proxy to sequencer, resolver and tlog (3 sequential hops inside the cluster, with fsync at the end). A read-write transaction is therefore at least 3 client-visible round trips plus 3 server-side ones; paper numbers below show it works out at about 1 ms read and ~22 ms commit average in a two-DC deployment. Batching at proxies amortises the sequencer and the fsync across many transactions, which is what lets FDB scale throughput despite the long path.

**Why unbundling matters for Zeta [analysis].** It lets each role scale independently and makes recovery a "replace the stateless pieces" step. The cost is an inherent latency floor of several hops, and a central sequencer that every commit touches. Zeta's multi-Raft design has one consensus hop per range and no central version source; FDB's single-range-of-everything ordering is simpler for cross-key transactions but caps single-cluster write ordering at what one sequencer plus resolver set handles.

## 2. The 5 second limit and read versions

- Transactions cannot run longer than five seconds; after that reads fail with `transaction_too_old`, and commits with writes fail with `transaction_too_old` or `not_committed`. Transaction size is capped at 10 MB of affected data, keys at 10 KB, values at 100 KB. Source: known-limitations page.
- The 5 s window is a design choice that bounds resolver memory and storage-server MVCC memory. It also makes the version-to-wall-clock mapping coarse: versions advance at about 1 M per second **[secondary]**.
- Read version caching **[unverified detail]**: the client library can reuse a read version for a following transaction ("causal read risky" and `READ_VERSION` caching options) at the price of reading slightly stale data; it saves the GRV round trip. The paper also says GRV batching in proxies is what keeps the sequencer from being hit per transaction **[unverified]**.
- Hot key limit: with triple replication, one key or a small contiguous range caps at about 100,000 reads/s (known-limitations).

**For Zeta [analysis].** Zeta's hash partitioning and per-range leases already give local strong reads without a GRV step; FDB needs the GRV because any storage replica can serve a read. The reusable idea is the explicit, small, documented bound on transaction age and size; it bounds every per-transaction structure (the "bounded everything" rule).

## 3. Recovery and how fast it is

Docs: when the sequencer, a proxy, a resolver or a tlog fails, the master exits and the cluster controller recruits a new one. Recovery reads and locks the previous state from coordinators, recovers log information, stops old tlogs from accepting commits, recruits new proxies, resolvers and tlogs, writes the new state to coordinators, then accepts commits. The docs say recovery is typically a few hundred milliseconds, sometimes a few seconds. The versions fast-forward by 90 s worth so in-flight transactions fail with `transaction_too_old`; this is a logical jump (the sequencer advances ~1 M versions per second), not 90 s of downtime **[secondary]**. The paper reports total recovery (detect, shut down, restart) usually under 5 s in production; its CDF is a worst case from large clusters **[secondary]**.

Why it is fast: the transaction subsystem is stateless apart from the tlogs, and tlogs need no redo replay in the recovery path because storage servers pull from them and the recovery only determines the end-of-log version.

Failure detection and election: coordinators elect the cluster controller; the exact timeouts are not in what I read.

Client effect: transactions in flight can see `commit_result_unknown`, so applications must make transactions idempotent. **[analysis]** For a payments system this is the real cost: ambiguous commit outcomes need an idempotency key plus a read-back protocol. Zeta's Raft design has the same ambiguity at leader failover; it should expose it explicitly and provide idempotent retry tokens.

Compared with Raft failover **[analysis]**: FDB failover cost is "recruit whole new transaction subsystem" (hundreds of ms to seconds, cluster-wide, for any one role failure). A multi-Raft system fails over per range after the election timeout; per-range failures are smaller but there are many of them at once when a node dies. Zeta's election timeout (not FDB's) sets its time to recover.

## 4. Deterministic simulation (Flow)

From the testing page:
- The whole cluster runs in one single-threaded process, deterministically; a run can be replayed exactly. Simulated time is synchronised; real-to-simulated ratio is about 10:1 (a hosted-time cost, i.e. simulation runs slower than wall clock).
- Built on Flow, an actor/coroutine layer in C++ that runs both in production and in simulation. The key point is that the same code runs both ways because all I/O goes through interfaces.
- Fault injection: network, machine and datacenter failures, reboots, degraded performance, full drives, machines returning after apparent death. The most effective pattern is "swizzle-clogging": clog a random subset of nodes' connections one by one over some seconds, then unclog them in random order.
- Scale: tens of thousands of simulations nightly; the page claims on the order of a trillion CPU-hours total (a vendor figure, not checkable).
- BUGGIFY (inline fault injection points in production code that only fire in simulation) is well known from talks **[unverified; the page I read does not mention it]**.

**For Zeta [analysis].** Zeta already has the structure. Two things worth copying: (1) swizzle-clogging as a named nemesis in our simulator (clog node subsets in sequence, release in random order); (2) BUGGIFY-style hooks inside the engine and Raft code (random small delays, forced early flushes, forced compactions) that are no-ops in production builds. Cost: low; no format change.

## 5. Storage engines

From the configuration docs: `memory`, `ssd` (B-tree, the SQLite-derived engine, called ssd-2 in newer versions), `ssd-redwood-v1`, `ssd-rocksdb-v1`. The page does not list ShardedRocksDB or give any stability labels.
- `ssd`: B-tree tuned for SSD; each storage server has one engine; the paper says "a modified SQLite" and anticipated moving to RocksDB or Redwood **[secondary]**. It does not do well on weak I/O systems (docs). Our benchmark ran this engine.
- Redwood: a versioned B+tree, a successor with higher expected throughput and lower write amplification (docs). Remaining details (copy-on-write pages, remap queue, page-level delta compression, MVCC in the tree so the 5 s window lives on disk) are from memory **[unverified]**.
- RocksDB engine: an LSM with compression; many tuning options (docs). A sharded variant (one RocksDB instance per shard so that moving a shard is dropping an instance) exists in 7.x **[unverified]**.
- Key point **[analysis]**: FDB's storage server does not need a WAL because the tlog is the log; storage servers replay from the tlog after a crash. This is exactly Zeta's "applied Raft index is the engine's durable tag". FDB confirms the design works at scale and shows that the engine can be swapped behind a narrow interface (key-value get/range/set with a durable version).
- FDB gets away with versioned MVCC at the storage layer only for 5 s; long-term MVCC does not exist. Zeta's versions in the memtable follow this pattern.

## 6. Data distribution and shard moves

- The data distributor (singleton) assigns key ranges to teams of storage servers, splits and merges shards by size and write bandwidth, and rebalances. Shard moves copy the range from a source team while new writes keep flowing; the destination catches up from the tlog **[unverified detail of the mechanism]**. Failed storage servers' data is re-replicated from surviving members of the team.
- Client routing: clients keep a location cache of key range to storage servers, learned from commit proxies; a wrong-shard reply invalidates it **[unverified]**. Because storage servers are all version-aware, any replica can serve a read at a version, so the client load-balances reads across the team.
- Hot ranges: reads on one range are limited (~100 k/s); data distribution splits hot shards by read and write bandwidth **[unverified]**.

**For Zeta [analysis].** Zeta hash-partitions, so there are no range hot spots by key order, but range scans become scatter-gather. FDB keeps ordered keys and lets the application encode locality (tuple layer, subspaces). The design question is whether Zeta's ledger use needs ordered scans across accounts; if so, hash partitioning costs it.

## 7. Layers: record layer and indexes

The Record Layer is a library on top of FDB that stores Protocol Buffer records and maintains secondary indexes in the same transaction as the record write; indexes are just more keys, so index and record are atomic because FDB has multi-key transactions. It supports online index building with throttling, and multi-tenancy by key prefix (paper at https://muratbuffalo.blogspot.com/2019/01/paper-review-foundationdb-record-layer.html, secondary). Apple runs very large numbers of tenants this way.

For Zeta [analysis]: the benchmark in BENCHMARKS.md has two secondary indexes per row, so index atomicity is on the hot path. Zeta should keep index maintenance inside the same transaction and the same commit, as FDB does; any cross-range index needs a transaction across ranges, which makes the cost of cross-range transactions a first-order design number.

## 8. Latency protection under overload

- Ratekeeper throttles GRV proxies based on storage-server queue lengths, storage durability lag and tlog queue lengths **[unverified detail; docs say Ratekeeper limits the GRV rate]**. Overload is therefore pushed back to the beginning of the transaction (the client waits at GRV), before any work is done. Transactions can be given priorities (default, batch, immediate); batch GRVs are throttled first **[unverified]**.
- Tag throttling for hot tenants/keys **[unverified]**.
- The point for Zeta **[analysis]**: throttle at transaction start, using the lagging stage's queue depth as the signal. This is a more direct approach than reacting to LSM compaction debt after the fact, and fits the stall problem seen in Zeta's engine (worst write stall 0.8 to 3.4 s). See the CockroachDB note for the LSM-specific version.

## 9. Benchmarks

Published (all **[secondary]**, from the review of the paper; I did not see the figures):
- Production deployment, two data centers: reads about 1 ms average, 19 ms at p99.9; commits about 22 ms average, 281 ms at p99.9; the commit latency includes writes to multiple disks in the primary DC and a satellite, and is below the WAN latency (60.6 ms) because remote replication is asynchronous.
- Scalability graph from 4 to 24 machines, scaling 2 to 22 proxies or tlogs; the text gives no throughput numbers. I recall "8.2 M reads/s and 2.0 M writes/s" style numbers for the 24-machine setup but could not confirm them, so do not quote them.
- Recovery under 5 s usually; conflict rate below 1% in the production multi-tenant workload.
- Hardware, value size and durability settings for the figures were not in the summary. These are production or Apple-run numbers, not independent, and not comparable to Zeta's 2-CPU container results.

Our own measurement (BENCHMARKS.md, E-0056; 2 CPUs, 2 GiB, one `fdbserver` process, `single` redundancy, `ssd` engine, 1 GiB cache, 64 clients, 1 KiB values, durable commits): W1 42 k ops/s (p99.9 22 ms), W2 8.5 k (40 ms), W3 4.0 k (216 ms), W4 0.6 k (317 ms), W5 6.1 k (93 ms). One storage process is single-threaded so reads use about 1 CPU; updates trail inserts with a long tail, and a 100-record index scan costs 100 point reads plus a range read. It is a single-process setup, so the unbundled design (more proxies, more tlogs) is not exercised; the result says little about FDB at scale.

How Zeta can benchmark it itself:
- There is a maintained Rust binding, the `foundationdb` crate (Apache-2.0 or MIT) **[unverified current version]**; it links `libfdb_c`, which needs the FDB client package installed, but no exotic toolchain. Our existing run already uses a Docker server on Linux.
- For a fair comparison: `single` or `double` redundancy matching the replica count; tlog on its own fast disk; storage engine `ssd-redwood-v1` as a second data point; process counts per the docs (at least 3 proxies, 3 tlogs, 1 resolver, a storage process per core); the cache as large as Zeta's block cache; values 1 KiB; avoid `fdbcli` knobs that weaken durability (there are none). Run a 3-process or 3-machine cluster with `triple` to compare with 3-node Zeta.

## 10. What Zeta should take

Ranked.

1. **Swizzle-clogging and BUGGIFY in the simulator.** Evidence: the FDB testing page names swizzle-clogging as the most effective pattern, and BUGGIFY is how FDB finds bugs in rare interleavings. Effect: correctness, not performance. Effort: small to medium. No format or wire change. Not human-gated.
2. **Throttle at the start of a transaction using queue depth of the slowest stage (Ratekeeper idea).** Evidence: FDB protects latency by limiting GRV; our worst stalls are in the engine. Effect: bounded tail latency under overload; a stalled node sheds load instead of queueing. Effort: medium. Might need a retry/backoff code in the client protocol (wire protocol change, human-gated) but could begin as a server-side admission queue.
3. **Make the limits of a transaction explicit (age, size, key and value size) and enforce them.** Evidence: FDB's 5 s, 10 MB, 10 KB, 100 KB. Effect: bounded memory in intents and conflict tracking; simpler engine MVCC. Effort: small. Spec change; wire error codes.
4. **Idempotent commit outcome ("commit unknown") handling as a first-class feature.** Evidence: FDB's `commit_result_unknown` and the need for idempotent transactions; vital for payments. Effort: medium. Wire protocol (human-gated).
5. **Keep the engine's durable tag tied to the log (already done).** FDB confirms that the storage server needs no WAL when a replicated log exists; also that two engine implementations (B-tree and LSM) can sit behind one narrow interface. No change.
6. **Index in the same transaction as the record (record layer).** Already Zeta's model; keep.

## 11. What Zeta should not take

- The centralised sequencer plus resolvers: one version authority is a latency floor and a recovery event on every role failure. Zeta's HLC with per-range consensus avoids both; the price is uncertainty handling (see the CockroachDB note).
- Optimistic conflict detection with a 5 s hard limit as the only model: right for FDB's use, but a payments ledger with hot accounts will see high abort rates under contention **[analysis]**; pessimistic intents (CockroachDB) behave better under contention.
- Whole-subsystem recovery as the failover mechanism: it stops all writes cluster-wide for each failure; Raft per range limits the blast radius.
- Adopting the FDB storage engines. They are tied to FDB's storage-server model, and they are C++ without a Rust API (Flow actors compiled by a custom compiler). Verdict on **adopting an engine outright**: no. The `ssd` engine is a B-tree with many small writes and poor measured update tail in our test (W3 p99.9 216 ms); Redwood and the RocksDB engine cannot be used standalone and none can run under Zeta's simulator, which is not the same simulator as Flow's. Apache-2.0 licence is fine, but there is no value in it.

## Source reading (2026-12-21)

Added 2026-12-21 from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

### FoundationDB Redwood (fdbserver/VersionedBTree.actor.cpp; DeltaTree.h not retrieved)

Source read: release-7.3 `fdbserver/VersionedBTree.actor.cpp`, first 100,000 of 441,383 characters. The `main` branch URL returned 404.

#### 2.1 Remap-on-write pager with deferred physical overwrite
- **What.** `DWALPager::atomicUpdate()` keeps the logical page ID. The new contents go to an alternate physical page, and the mapping (original ID, write version → alternate ID) is logged to a remap queue. Once old enough, the alternate's data is copied back over the original page and the remap is removed. A `RemappedPage` type is FREE, DETACH or REMAP.
- **Where.** https://github.com/apple/foundationdb/blob/release-7.3/fdbserver/VersionedBTree.actor.cpp (`DWALPager`, `atomicUpdate`, `remapQueue`, `RemappedPage`, `recover()`).
- **Why.** The page ID stays stable for the tree, and the expensive in-place copy is moved off the commit path into a delayed step.
- **Measured.** None in the fetched text. The existing foundationdb.md notes the Redwood vs SQLite comparison.
- **[analysis] for Zeta.** Zeta's blob and SST files could use a small logical-ID-to-extent table with the same delayed remap queue, so a rewrite (for example GC relocating a blob value) changes one table entry and the old extent is recycled later. This is the same principle as the 2026 LeanStore out-of-place mapping (section 3).

#### 2.2 Free-page reuse gated by the MVCC horizon
- **What.** A freed page goes on a delayed free list tagged with a version. `newPageID_impl()` reuses it only when its version is below `effectiveOldestVersion()`, which is the minimum of the user's oldest-version setting and the oldest live snapshot (`addSnapshot`).
- **Where.** VersionedBTree.actor.cpp (`newPageID_impl`, `delayedFreeList`, `effectiveOldestVersion`, `addSnapshot`).
- **Why.** Space that an open snapshot can still read is never reused.
- **Measured.** None in the fetched text. The `forgetVersion` and `keepVersion` logic lies beyond the first 100,000 characters and was not read.
- **[analysis] for Zeta.** With a 30 s MVCC history, tie the reuse of freed blob extents and old SST blocks to the same horizon. Zeta's version of this rule must also respect any open scan's read version.

#### 2.3 Two header pages with fallback
- **What.** Page 0 holds the primary header and page 1 the backup. `recover()` falls back to the backup only on version, encoding, decode or checksum errors. The header is padded with `0xff`. After a fallback, the backup is written back to page 0 and synced.
- **Where.** VersionedBTree.actor.cpp (`primaryHeaderPageID`, `backupHeaderPageID`, `updateHeaderPage`, `recover`).
- **Why.** A torn header write cannot lose the whole file.
- **Measured.** None.
- **[analysis] for Zeta.** Zeta's manifest can use the same two-slot scheme if it is not already a log. Cheap, and it fits the simulator because the slot writes go through the injected I/O.

#### 2.4 DeltaTree node format (not verified)
- **What.** [unverified, from memory] Redwood pages store keys in a binary tree of deltas against a base key, so prefix compression and in-page search are one structure.
- **Where.** `fdbserver/DeltaTree.h`. Not retrieved: the release-7.3 URL returned 404, and the web search returned only the unrelated LLVM DeltaTree.
- **[analysis] for Zeta.** The well-understood alternative is a restart-point prefix-compressed block (LevelDB and RocksDB style), which needs no new structure and is what Zeta's existing blocks likely use. Check that choice first. Only if restart points cost too much on 100-record scans is DeltaTree worth reading in full.

---
