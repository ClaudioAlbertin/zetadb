# SurrealKV: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft, the fsynced Raft log as the only WAL, its own LSM engine, everything under a deterministic simulator). Date: 2026-12-17.

## Method and confidence

I read the SurrealKV README (https://github.com/surrealdb/surrealkv), the 1.4.0 docs.rs summary page (https://docs.rs/crate/surrealkv/latest), the 0.12.1 docs.rs page (the VART-era description), `docs/ARCHITECTURE.md` on main (https://raw.githubusercontent.com/surrealdb/surrealkv/main/docs/ARCHITECTURE.md, which the page itself calls a work-in-progress design doc) and the GitHub releases page. I did not read source code. The release page shows dates as day and month only (1.0.0 on 13 Oct, 1.4.0 on 11 Nov); the year is not shown and I infer 2026 **[unverified]**. The old SurrealDB blog post on the VART design returned 404, so the VART description comes from the 0.12.1 page plus memory. Pages were summarised by a small model. **Important correction to the premise of the question:** SurrealKV is no longer a VART plus log; since 1.0.0 it is a conventional LSM tree. Items marked **[unverified]** come from memory or secondary summaries and **[analysis]** is my own reasoning.

## 0. Two generations

```
 SurrealKV 0.1 .. 0.12 (VART era)              SurrealKV 1.0 .. 1.4 (LSM era, "the LSM rewrite")
 -------------------------------------         ---------------------------------------------------
 append-only log segments (data)                WAL (32 KiB blocks, 7-byte header, CRC32)
 + versioned adaptive radix trie in RAM         -> memtable (lock-free skip list per ARCHITECTURE.md;
   key -> (offset, versions)                       "radix-tree memtable" per the 1.0.0 release notes)
 "entire index must fit in memory"              -> flush to L0 SSTables (4 KiB blocks, bloom ~1% FPR)
 startup rescans all segments                   -> leveled compaction, ratio 10, L0 ~64 MiB (4 x 16 MiB)
 versions per update => memory pressure         optional value log (>= 1 KiB, WiscKey, 25-byte pointer)
                                                MVCC: 56-bit seqno + kind in an 8-byte key trailer
                                                optional versioned queries with timestamps + retention
```

## 1. The VART design and why it was abandoned

- Original: values in append-only log segments; an in-memory **versioned adaptive radix trie** (the `vart` crate) maps keys to offsets and keeps versions, giving cheap snapshot reads and `get_at(ts)`-style queries. Source: 0.12.1 docs page.
- Its own listed limits: "The entire index must fit in memory, making it unsuitable for datasets larger than available RAM", startup scans all log segments to rebuild the index, and every update creates a version, adding memory pressure. The project "has since moved to an LSM tree design".
- **[analysis]** This is the generic lesson of Bitcask-style designs: an in-memory index over a log gives excellent read latency and simple MVCC, until the index no longer fits, the log needs GC, and recovery needs a checkpointed index. SurrealDB, which built it for its own use, abandoned it for the same reason Zeta would not choose it: R-STOR-5 puts thousands of ranges on one node, so index memory scales with data.

## 2. The LSM design (1.0 to 1.4)

Source: ARCHITECTURE.md, the README, and docs.rs 1.4.0 unless noted.

- **Internal key**: user key plus an 8-byte trailer: 56-bit sequence number and an 8-bit kind (Delete 0, SoftDelete 1, Set 2, Replace 6 meaning "supersedes all prior versions"). Sort: user key ascending, seqno descending. A snapshot captures `visible_seq_num` at transaction start. This is RocksDB's internal key, essentially (rocksdb.md 1.4).
- **Versioned mode** (`with_versioning(true, retention_ns)`): each value carries a timestamp in a value wrapper (meta 1 B, version 1 B, optional 8-byte big-endian timestamp), *not* in the key. `get_at(key, ts)` and `history(start, end)` read old versions. Compaction keeps versions inside the retention window, plus the version visible at the window start and any a snapshot needs; retention 0 keeps everything. Versioning needs no value log and no index.
- **Commit pipeline**, "inspired by Pebble": an Oracle assigns seqnos and detects write-write conflicts (first committer wins, the other gets a conflict error); stage 1 appends to the WAL under a **write mutex**; stage 2 inserts into the memtable concurrently; stage 3 publishes `visible_seq_num` in order. A semaphore caps in-flight commits at 8 to prevent memory exhaustion. Lock-free ring buffers are mentioned for the commit queue. Durability default is `Eventual` (OS buffer cache, no fsync); `Immediate` fsyncs per commit.
- **WAL**: LevelDB/RocksDB-style 32 KiB blocks, 7-byte record header (CRC 4 B, size 2 B, type 1 B), record types full/first/middle/last. 1.2.0 added opt-in WAL preallocation and fixed WAL recovery after a power cut. Recovery modes: `AbsoluteConsistency`, `TolerateWithRepair` (docs.rs lists `SalvageValidPrefix`).
- **SSTables**: 4 KiB data blocks, bloom filter per table loaded on open (about 1% false positive rate), index block binary search, LRU block cache keyed by `(file_id, offset)`; per-level compression (default none) with zstd, lz4 or snappy; CRC32 on blocks and WAL records; offline `skv scrub`, with continuous background scrubbing "not yet in 1.0".
- **Compaction**: leveled, ratio 10 (L0 ~64 MB as 4 x 16 MB overlapping files, L1 ~256 MB, L2 ~2.5 GB). Score = max(file_count / trigger, bytes / max) for L0, bytes / target for others; the highest score >= 1 runs. File choice: `ByCompensatedSize` (size scaled by a tombstone ratio) or oldest-smallest-seqno-first. The doc quotes write amplification "roughly the number of levels" (10-30x typical for write-heavy loads). **Write stalls**: the architecture doc does not describe any L0 stop or slowdown threshold; the 1.2.0 release notes say it "reduces write stalls" and "bounds memtables by value size".
- **Value log** (opt-in, >= 1 KiB, 25-byte pointer incl. CRC, files up to 256 MiB, GC discard ratio 0.5, GC after flush and compaction, deferred while iterators are open).
- **Encryption at rest** is on by default (AES-256-GCM or XChaCha20-Poly1305 with per-file keys from a `KeyManager`), covering manifest, SSTables, value log, WAL and checkpoints; this is a *default feature flag* that affects benchmarks, so turn it off to compare.
- **Platforms**: Linux x86_64 and macOS aarch64 tier 1; wasm32 in a browser through OPFS (a dedicated worker). Apache-2.0. 1.0 also migrates SurrealKV 0.20/0.21 and RocksDB 8-11 data automatically and one-way.
- **Dependencies include tokio, affinitypool, quick_cache, artmap, rustix, libc, parking_lot**; the doc comment lists `artmap` which suggests the memtable may be an adaptive radix structure rather than a skip list: ARCHITECTURE.md says skip list, the 1.0.0 release notes say "radix-tree memtable". **[unverified: conflicting sources]**

## 3. Deterministic testing and the file system seam

The docs.rs 1.4.0 page says:
- a `FileSystem` type abstracts storage with implementations for the native OS, OPFS and **an in-memory file system** (`FileSystem::memory`);
- WAL appends and syncs, `get_async` block reads and parallel WAL replay go through `affinitypool`, which uses a host-installed worker pool or runs inline if none exists ("SurrealKV does not install a pool"); point reads are synchronous `pread`, no io_uring;
- **Deterministic Simulation Testing**: differential tests against an in-memory reference model; each CI run covers 500 seeds of 5,000 steps (2.5 million operations); the harness is the `surrealkv-sim` crate.

ARCHITECTURE.md itself does not mention the file system trait or the simulator (it is stale), so this comes from one page and should be verified in source. **[analysis]** This is the closest any Rust engine I examined comes to Zeta's constraint: an injectable FS and a seeded model test. The gaps relative to R-EXEC-3: time, randomness and threads are not described as injected (background tasks are "asynchronous", a runtime is not named in the architecture doc, `tokio` is a dependency), and `getrandom`/`rand` are listed. Whether the simulator controls the background flush/compaction schedule is unknown to me.

## 4. Benchmarks

Self-reported by SurrealDB with its own `crud-bench`, single runs, Threadripper 9970X with NVMe (README):

| Workload | SurrealKV | RocksDB | Note |
|---|---|---|---|
| point read, sync durability | about 6.80 M ops/s | about 856 k | |
| create, sync durability | about 229 k | about 8.6 k | |
| update | about 221 k | about 36 k | |
| delete | about 264 k | about 32 k | |
| scan limit(100) | about 905 k | about 853 k | |
| no sync: create/update/delete | about 275-320 k | RocksDB faster by 1.9-2.4x | |
| memory | resting about 221 MiB (lowest of engines tested); peak about 1.79 GiB (LMDB 826 MiB) | | |

How to read this: vendor numbers; the "sync" columns are not comparable across engines without knowing what each means by synchronous (RocksDB at 8.6 k creates suggests an fsync per operation, SurrealKV at 229 k suggests batched or asynchronous group sync: **[unverified]**); no value size is shown in what I read; machines of this class are far beyond Zeta's 2-CPU container. The message is only that no-sync writes are 2x slower than RocksDB, i.e. SurrealKV is not faster than RocksDB at the engine level.

**How Zeta could benchmark it.** Crate `surrealkv` 1.4.0 on crates.io; Apache-2.0; pure Rust, stable toolchain, but many dependencies (tokio, crypto crates) and a MSRV I did not check. Add it to `bench/engines` beside fjall: disable `encryption` (default feature), use `Durability::Eventual`, versioning off, value log off (1 KiB values sit at its threshold, so set it far above), compression off, memtable 64 MiB, block cache 256 MiB if configurable (`with_max_memtable_size` seen), with the same 1 M key load, overwrite, get and scan phases. Because it has no L0 stall documentation, record the worst-write latency carefully: that is the number that matters here.

## 5. What Zeta should take (ranked)

1. **A differential model test as the primary correctness oracle**: random op sequence, in-memory reference map, divergence fails. Zeta already has this (`zeta-core/tests/lsm.rs`, the sim). Evidence that a second team converged on it is useful; one thing to copy is the *scale*: 500 seeds x 5,000 steps in every CI run, if Zeta's quick tier can afford it (it has ZETA_TEST_SCALE). Effort: none to low.
2. **Versioned reads implemented as value metadata plus retention-aware compaction** (keep versions in the retention window, the version visible at the window's start, and versions a snapshot needs). Zeta needs exactly this for R-STOR-4, R-CONS-2/3 and CDC: GC horizon = oldest needed read timestamp. Their rule of keeping the version *visible at the window start* is the subtle one to copy. Effect: correctness of snapshot reads after compaction. No format change if it matches Zeta's existing version encoding; if it moves a timestamp from key to value, approval needed.
3. **An in-memory FileSystem as a first-class implementation** (and migration of old formats on open): already the shape of Zeta's `Vfs`.
4. **Bounded in-flight commits (semaphore of 8)** to prevent memory exhaustion: Zeta's input queue is bounded already (≤1024 ops / 4 MiB per batch).
5. **Offline scrub tool and recovery modes** (`AbsoluteConsistency` versus `TolerateWithRepair`): for Zeta the "repair from a replica" story replaces TolerateWithRepair; an offline verification tool (`zeta scrub`) is cheap and useful. Effort low.

## 6. What Zeta should not take

- The VART in-memory index design (does not scale with data; abandoned by its authors).
- A write mutex serialising WAL appends plus an engine WAL at all (Zeta's apply thread is single and ordered; the WAL is the Raft log).
- Encryption-by-default in the engine's file layer (an operator concern; it complicates compaction I/O and benchmarks).
- Ratio-10 leveled compaction without paced work: it has the same stall characteristics as RocksDB, with fewer mitigations documented.
- Per-key wall-clock timestamps in nanoseconds as the version dimension: Zeta needs HLC (R-CONS) so versions stay comparable across nodes.

## 7. Verdict on adopting it outright

Not now. Positives: pure Rust, Apache-2.0, an `FileSystem` abstraction with an in-memory implementation, a DST harness, MVCC with versioned reads, recent and moving fast (1.0 in October, 1.4 in November). Negatives for Zeta: a **WAL of its own** that cannot obviously be disabled (Zeta's Raft log would be a duplicate; the README documents `Eventual` durability but I found no "no-WAL, caller-supplied durable tag" mode), seqno-local MVCC plus wall-clock timestamps, a young engine (about two months since 1.0), no documented write-stall policy, `tokio` and a thread pool inside the engine so Zeta's R-EXEC-3 (all threads, time and randomness injected) is unproven, and only a no-sync throughput that is behind RocksDB. It is worth **re-evaluating in a few months** as the only Rust engine that comes close on the simulator criterion, and it is cheap to add to the benchmark harness today.

## 8. Open questions

- Is there an option to run without the WAL and tag flushes with an external log index? (Search for `disable_wal` or a flush callback in `Options`.)
- What does `surrealkv-sim` control: only the file system, or also time and task scheduling?
- Memtable: skip list or radix tree? What happens when flushes lag (write stall)? Read `src/lsm.rs` and the commit pipeline.
- Release dates and the crate's MSRV.

## 9. Sources

- https://github.com/surrealdb/surrealkv, https://github.com/surrealdb/surrealkv/releases
- https://raw.githubusercontent.com/surrealdb/surrealkv/main/docs/ARCHITECTURE.md
- https://docs.rs/crate/surrealkv/latest, https://docs.rs/crate/surrealkv/0.12.1
