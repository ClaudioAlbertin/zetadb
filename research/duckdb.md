# DuckDB: what Zeta can learn from it

Zeta is a distributed, Raft-replicated key-value database in Rust (fsynced Raft log as the only WAL, own LSM engine, deterministic simulation). Date: 2026-12-17.

## Method and confidence

The DuckDB docs pages I tried (`duckdb.org/docs/stable/internals/overview.html`, `.../storage.html`) returned only redirect notices to `docs/2.0/...`, so I could not read them. Everything below comes from my memory of the DuckDB documentation, the CIDR 2020 and SIGMOD 2019 papers (Raasveldt and Muhleisen, "DuckDB: an Embeddable Analytical Database"), Leis et al. "Morsel-driven parallelism" (SIGMOD 2014) and DuckDB blog posts, and is **[unverified]** unless stated. Reasoning is **[analysis]**. Numbers are not benchmarked here. This note is deliberately short: DuckDB is an analytical engine and not a competitor for Zeta's point-lookup, write-heavy workload.

## 0. Overview

```
 SQL -> parser -> binder -> optimizer -> physical plan (pipelines)
                                              |
        morsel-driven scheduler: worker threads pull ~100k-row morsels (row groups)
                                              |
        vectors of 2048 values flow through operators (push-based, pipeline breakers = hash build, sort)
                                              |
 Storage: single file, 256 KiB blocks; table = row groups of 122,880 rows;
          each column segment compressed per-segment (RLE, dictionary, FOR/bitpacking,
          FSST, ALP, Chimp/Patas...); min/max zonemaps per segment
 Durability: WAL (+ checkpoint to the main file); MVCC with optimistic concurrency,
             a single process, many threads
```

## 1. Storage format **[unverified]**

- One database file of fixed 256 KiB blocks (default), with two alternating headers for atomic checkpoint switch (write new blocks, fsync, flip header). Tables are split into row groups of 122,880 rows (60 vectors of 2048). Each column of a row group is stored as segments, each independently compressed with a method chosen at checkpoint time by trying candidates (constant, RLE, dictionary, bit-packing/FOR, FSST for strings, Chimp/Patas/ALP for floats). Per-segment min/max statistics let scans skip segments (zonemaps).
- **[analysis]** Zeta's data blocks are 4 KiB row blocks of 1 KiB values, where columnar tricks do not apply: the values are opaque. Two ideas still transfer: (a) pick compression per block by trial, and (b) coarser-grained statistics for skipping. Both only matter if Zeta later adds typed values or analytic scans; the brief's requirement is compression off for benchmarks.

## 2. Execution: vectorised and morsel-driven **[unverified]**

- Operators process vectors of 2048 values in tight loops (cache- and SIMD-friendly) instead of tuple-at-a-time. Selection vectors and dictionary/constant vector representations avoid copying.
- Parallelism follows the morsel model: the plan is cut into pipelines; each worker thread takes a morsel (a row group's worth) of the source, runs the whole pipeline on it, and uses thread-local state merged at pipeline breakers. NUMA-agnostic in DuckDB; work stealing is by taking the next morsel from a shared counter. Result: scan throughput scales to hundreds of MB/s to GB/s per core; the DuckDB team reports a billion-row group-by in a few seconds on a laptop **[unverified, various blog posts]**.
- **[analysis]** For Zeta's `scan` API, the equivalent of a vector is a *batch of key-value pairs returned per iterator call*, with keys prefix-compressed inside the block and values referenced in place (no per-entry allocation), consistent with R-EXEC-2. Zeta's current 100-key scan result (11-13 k scans/s) is dominated by seeks and merging iterators, not per-row cost, so vectorisation helps only long scans.

## 3. WAL, checkpointing and MVCC **[unverified]**

- Writes append to a WAL; a checkpoint writes the committed state into the main file and truncates the WAL, triggered when the WAL passes a threshold (default 16 MB) or on shutdown. Large bulk loads bypass the WAL and write row groups directly. A checkpoint is blocked or must wait for concurrent transactions (it conflicts with long readers), which is a known operational wart.
- MVCC follows HyPer (Neumann et al. 2015): updates are applied in place with an undo buffer per transaction; readers reconstruct older versions from undo entries. Optimistic concurrency: write-write conflicts abort the later transaction. Snapshot isolation by default, serializable-ish only through the conflict check. Single process only, so there is no replication or consensus.
- **[analysis]** Takeaways: (1) a checkpoint that must wait for readers is exactly the stall pattern to avoid; Zeta's immutable SSTs and snapshots by reference avoid it. (2) In-place update plus undo buffer is the opposite of Zeta's multi-version memtable, and not attractive for an LSM.

## 4. What makes it fast **[analysis, from the above]**

Batching work into vectors, compressing to cut memory bandwidth, skipping with statistics, thread-local state with late merging, and a single-process design with no network. None of this is about durability or per-key latency, which are Zeta's goals.

## 5. Benchmarks

- DuckDB publishes H2O.ai db-benchmark results (group-by and join over 0.5-50 GB, shared hardware, no durability) and TPC-H/ClickBench entries; these are analytic and incomparable with Zeta's KV workload. I did not retrieve them; **[unverified]**.
- How to benchmark: Rust crate `duckdb` (MIT; `bundled` feature compiles the C++ amalgamation, which needs a C++ compiler and is slow to build but needs no exotic toolchain). The only fair comparison would be an analytic scan of a table with Zeta's key-value layout (e.g. `SELECT sum(length(value))`) over 1 M rows of 1 KiB, compression off, which is a scan-throughput, not latency, test and is not on Zeta's near-term list.

## 6. What Zeta should take (ranked)

1. **Atomic switch via two alternating headers/manifest slots** for a checkpoint-like commit. Zeta rewrites the manifest whole on every change: keep it atomic with a CRC and a generation number, and make the sequence "write new file, fsync, rename, fsync directory" simulator-tested. Effect: simplicity, crash safety. Effort: small. Format-affecting, needs approval.
2. **Per-block statistics (min/max key and a coarse value-size summary) kept in the in-memory index** for skipping during scans and compaction decisions. Marginal for pure KV, defer. Effort: small; format change.
3. **Pick compression per block by trial** only if compression is ever enabled (it is not in the current plan).
4. **Batch-oriented scan iterators** with no per-row allocation, if scan benchmarks show per-row cost. Effort: medium; no format change.

## 7. What Zeta should not take

- A columnar layout, in-place updates with undo buffers, or checkpoint-waits-for-readers; they fit analytics and a single process, not a replicated write-heavy KV.
- Embedding DuckDB for SQL/analytics inside Zeta: the C++ dependency, threads and file access ignore the simulator (R-EXEC-3). If analytics are wanted, export a snapshot (SSTs or Arrow) to a DuckDB outside the system.

## 8. Adopting DuckDB as the engine

No. It is an analytical, single-process, in-place-update engine with its own WAL, its own thread pool and file I/O (a pluggable FileSystem abstraction exists but threads and clock do not run under a simulator), C++ with FFI, MIT licensed and mature, but its point-lookup and small-write performance is not competitive for a system of record.
