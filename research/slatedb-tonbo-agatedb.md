# SlateDB, Tonbo and AgateDB: what Zeta can learn from them

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft, the fsynced Raft log as the only WAL, its own LSM engine, everything under a deterministic simulator). Date: 2026-12-17.

## Method and confidence

SlateDB: the README (https://github.com/slatedb/slatedb), the site home page (https://slatedb.io/), the design overview (https://slatedb.io/docs/design/overview/), the consistency page, the tuning page (https://slatedb.io/docs/operations/tuning/), and a third-party benchmark (https://nixiesearch.substack.com/p/benchmarking-slatedb-vs-rocksdb). The architecture and RFC pages for fencing, WAL ordering and durability (RFC 0008 "Synchronous Commit & Durability") returned 404 or were not reachable, so **how writer fencing and manifest updates work is from memory and marked [unverified]**. Tonbo: its README only. AgateDB: its README only. I read no source code. Pages were summarised by a small model. **[analysis]** marks my reasoning. Nothing here was measured by me.

## 0. Shape of SlateDB

```
  put()/delete()  (single writer process; fenced against older writers)
      |
      v
  batch-writer task: collect writes for flush_interval
      |
      +--> WAL object  (sequential PUT to object storage)   <- durable ack (await_durable)
      |
      v
  mutable memtable --freeze--> immutable memtable --flush--> L0 SST object (l0_sst_size_bytes)
                                                         \
  manifest object (versioned, atomic replace)  <---------- records SSTs, sorted runs,
                                                           WAL replay start point, checkpoints
  compactor (embedded or separate process): L0 -> range-partitioned sorted runs
  readers: any number; memtable -> L0 -> sorted runs; local disk cache (mirror/foyer) + memory cache
  object store = S3, GCS, ABS, MinIO, Tigris, any `object_store` crate impl
```

## 1. SlateDB architecture

### 1.1 What it does differently

- **All persistent state is objects.** There is no local disk requirement: SSTs, WAL segments and the manifest are objects in S3-class storage; optional local caches (a mirror of compacted SSTs, a Foyer hybrid memory/disk cache, block cache) only accelerate reads. Source: README, tuning page.
- **Single writer, many readers**, with a fencing protocol the site calls formally verified; compaction can be embedded or a separate process. **Zero-copy checkpoints, clones and forks**; splits and merges of a database described as O(1) (site; RFC for split/merge listed in README). Source: https://slatedb.io/.
- **Write path**: `put()` appends to the WAL then inserts in the memtable; reads check memtables, then L0 SSTs, then sorted runs; the mutable memtable is frozen at a threshold and flushed to an L0 SST in the background; compaction merges unpartitioned L0 SSTs into range-partitioned sorted runs, which bounds the files a read must check; the manifest records SSTs, WAL replay start and other state because "file systems cannot atomically update a set of files". Source: design overview.
- **Write behaviour is the latency/cost trade**: `flush_interval` is how long the batch writer waits before PUTting the WAL; "lower values reduce durable write latency but increase PUT frequency". `l0_sst_size_bytes` trades compression against upload time; `max_unflushed_bytes` caps buffered data before writers are throttled; `l0_max_ssts` pauses flushing until compaction catches up. Writes pass through a single batch-writer task, which can be run on a current-thread runtime driven by the writing thread (`with_write_runtime`) to avoid a cross-thread hand-off. Source: tuning page.
- **Compatibility promise**: a release can read the storage format of the previous three minor releases and the next minor release (README). Compare Zeta's R-STOR-2 (N reads N-1): SlateDB's is stronger and gives forward tolerance to a rolling upgrade.

### 1.2 Latency (the numbers the project itself gives)

- PUT latency dominates writes: about **50-100 ms on S3 Standard, GCS and Azure Blob, 5-10 ms on S3 Express One Zone, 5-20 ms on MinIO** (tuning page). A durable ack therefore costs one object PUT, and flush_interval is added to it unless there are enough concurrent writers to fill the batch.
- Reads: usually under 1 ms when the working set fits in memory or local disk cache or access is sequential; cold reads across a dataset larger than the node can hit 50-100 ms.
- Rate limits: about 3,500 PUT/s and 5,500 GET/s per prefix (S3 figures quoted by the project).
- With `await_durable=false` writes return when they are in the memtable, durable within one flush interval (the Nixiesearch setup used 100 ms). That is exactly the kind of mode Zeta's R-STOR-3 forbids ("no mode acknowledges a write held only in memory").

### 1.3 Determinism and simulation

SlateDB has a `SystemClock` trait (and a logical clock layered on it, moved to a `slatedb-common` crate in 0.12) with a test-util hook to advance time, and a `MonotonicClock` that forbids going backward (docs.rs clock.rs, via search results). It is built on the `object_store` crate, which is a trait, so an in-memory or fault-injecting store can be swapped in, which the README's example does. I found **no evidence** of a full deterministic simulator (threads and scheduler) in what I read **[unverified]**. It is tokio-based.

## 2. Benchmarks

- Project: the repo has a `bencher` tool and nightly benchmarks "published on the website" (search snippet) that I could not retrieve; the README has no numbers.
- Third party (Nixiesearch, https://nixiesearch.substack.com/p/benchmarking-slatedb-vs-rocksdb): Ryzen 7 7700X, 16 cores, 64 GiB, NVMe; 80% reads / 20% writes; 100 M keys of 16 B and values of 256 B; 1-8 workers; 4 GiB block cache for both; **SlateDB on a local object-store backend** (not S3), `flush_interval=100ms`, WAL on, `await_durable=false`; RocksDB with defaults, 10 bit bloom, WAL on, no fsync. Result: RocksDB "more than 2x faster" in raw read/write throughput; memory roughly equal; SlateDB much lower write amplification. Exact values were in charts. Not an S3 test and not durability-matched with anything that fsyncs.
- Not comparable with Zeta's: different workload, local object store, no durable ack.
- **How Zeta could run it**: crate `slatedb` (Apache-2.0; 0.15.0 seen on docs.rs; async/tokio; stable Rust) with the in-memory or local-filesystem `object_store`; as a server-side comparison, SlateDB against MinIO in Docker. Fair configuration for an engine-level run: local store, `flush_interval` small, WAL on, same memtable and cache budgets. But the design target (object storage) is a different product; the interesting measurement is *latency of a durable write at a given flush interval on MinIO*, which is a PUT RTT, not an engine property.

## 3. Tonbo

- **What**: an embedded database "for serverless and edge runtimes" that stores data as **Parquet on S3**; writes go WAL -> memtable -> Parquet SSTables; a merge-tree with MVCC for snapshot isolation; **commits use compare-and-swap on a manifest** so any stateless worker can take part; Arrow-native schemas (`#[derive(Record)]` or dynamic), zero-copy `RecordBatch` reads, projection pushdown (filter pushdown in progress); runs on Tokio, WebAssembly, Deno and Cloudflare Workers; io_uring and OPFS in progress; compaction offload to serverless functions in progress. **Alpha, version 0.4.0-a1**, Apache-2.0. Source: https://github.com/tonbo-io/tonbo. No benchmark numbers in the README (a local compaction benchmark and `docs/benchmark_results.md` exist).
- **Relevance**: it is an analytical-leaning, columnar design. The ideas that carry over are (a) write-once, standard-format files readable by other tools (useful for CDC/export, not for the hot engine), and (b) the manifest as the single CAS commit point (same as SlateDB). Its older versions had an `Executor` trait for runtimes, which is a deterministic-friendly idea, but the current README does not mention it **[unverified]**.
- **Not a candidate**: alpha; Parquet is the wrong format for 1 KiB point lookups and updates.

## 4. AgateDB

- **What**: TiKV's pure-Rust port of **Badger**, "an experimental engine for TiKV", MVCC key-value store implementing most of Badger's managed-mode functionality, ported first and then optimised with ideas from unistore; "still under early heavy development", ~93 commits, development on a `develop` branch, Apache-2.0, a continuous micro-benchmark against RocksDB linked from the README (results on a separate TiKV page I did not retrieve). Source: https://github.com/tikv/agatedb.
- Badger is a WiscKey design (LSM of keys plus a value log); the README page I fetched does not say so, so that part is **[unverified, from memory]**.
- **Status**: the repository looks dormant; TiKV kept RocksDB for its KV and Raft Engine for its log. The existence of AgateDB, and TiKV's choice not to adopt it, is itself the evidence: even the team with the strongest incentive stayed on RocksDB.
- **Relevance**: Badger's timestamp-in-key MVCC and managed mode (the application supplies the commit timestamp) match what Zeta needs for HLC-versioned reads. The design lesson, not the code.
- **Not a candidate**: unmaintained, no simulator seam, a value log that would duplicate Raft's.

## 5. What Zeta should take (ranked)

1. **A manifest with a single atomic commit point plus an explicit compatibility window** (SlateDB reads three prior minors and one next). Evidence: README. Effect: safe rolling upgrades; Zeta's R-STOR-2 only says N reads N-1. Effort low; **spec change** (compatibility window) and possibly a format version field - human approval needed.
2. **Fenced single-writer with a verified protocol**: Zeta gets this from Raft (a deposed leader's engine writes stop at the log). The takeaway is the discipline of *proving* fencing; keep the isolated-leader regression tests (E-0036 style). No change.
3. **Latency/cost knobs expressed as two parameters (flush interval and max unflushed bytes)**: in Zeta, the analogue is group-commit batch limits and the memtable credit; but Zeta must keep zero-config (R-K8S-4), so these are derived, never exposed. No change.
4. **Clones, forks and zero-copy checkpoints through immutable files plus a manifest**: Zeta's Raft snapshot installation and split/merge of ranges (R-PART-2) can ship or hard-link immutable runs instead of rewriting; SlateDB's O(1) split/merge claim relies on immutable SSTs being shareable between databases. Effect: cheaper range splits and snapshot transfer; effort medium; format change only if runs must then be sub-range-addressable (a per-run key-range restriction in the manifest). **Needs approval.**
5. **Tiered cache hierarchy (memory, local disk, object store) as a later option** for cold ranges (the Foyer integration); low priority and a new dependency.

## 6. What Zeta should not take

- Object storage as the primary durable medium: PUT latencies of 50-100 ms (5-10 ms on Express) cannot meet Zeta's targets (write latency near one fsync, 1-3.5 ms per BENCHMARKS), and there is no RPO = 0 without a durable acknowledgement per PUT.
- `await_durable=false` / memory-only acknowledgement modes: forbidden by R-STOR-3 (E-0051).
- Parquet or Arrow as the on-disk format of the hot path.
- The tokio-everywhere structure inside an engine (R-EXEC-3).
- A separate engine WAL (SlateDB's WAL is a PUT per flush; Zeta's is the Raft log).

## 7. Verdict on adopting any of them outright

- **SlateDB**: no. It is designed for a different durability substrate; its ack latency is an object PUT; it has its own WAL; single-writer fencing duplicates Raft; tokio-based with a clock trait but no evidence of a simulation harness. Apache-2.0, Rust, active (about 3.9k stars, bindings in Go, Java, Node, Python), real adopters. Worth tracking if Zeta ever needs a *cold tier* or backup/restore target that shares its SST format.
- **Tonbo**: no (alpha, columnar).
- **AgateDB**: no (dormant, experimental).

## 8. Open questions

- Read SlateDB's fencing RFC and WAL RFC 0008 (the exact manifest/WAL ordering and the epoch scheme) once reachable; confirm whether the compactor can be driven step-wise (relevant to caller-driven maintenance).
- Get the nightly benchmark numbers and the S3 and MinIO p99 write latencies at various flush intervals from the SlateDB site.
- Check whether an `object_store` fault-injecting wrapper plus SlateDB's clock traits is sufficient for a deterministic run of the whole engine.

## 9. Sources

- https://github.com/slatedb/slatedb, https://slatedb.io/, https://slatedb.io/docs/design/overview/, https://slatedb.io/docs/design/consistency/, https://slatedb.io/docs/operations/tuning/
- https://nixiesearch.substack.com/p/benchmarking-slatedb-vs-rocksdb
- https://docs.rs/crate/slatedb/latest/source/src/clock.rs (via search results)
- https://github.com/tonbo-io/tonbo
- https://github.com/tikv/agatedb
