# fjall and lsm-tree: what Zeta can learn from them

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft, the fsynced Raft log as the only WAL, its own LSM engine, everything under a deterministic simulator). Date: 2026-12-17.

## Method and confidence

I read the fjall README (https://github.com/fjall-rs/fjall), the lsm-tree README (https://github.com/fjall-rs/lsm-tree), the "Releasing Fjall 3.0" post (https://fjall-rs.github.io/post/fjall-3/), the 2.3 post (https://fjall-rs.github.io/post/fjall-2-3), the blog index, the fjall changelog (https://raw.githubusercontent.com/fjall-rs/fjall/main/CHANGELOG.md) and three source files through docs.rs: `src/keyspace/write_delay.rs`, `src/write_buffer_manager.rs`, and (search snippets only) `src/journal/manager.rs`. I did not read the lsm-tree source for compaction, the block format or the table writer. The pages were summarised by a small model, so exact figures need rechecking. Vendor benchmark charts are not in the text. Items marked **[unverified]** are from memory or secondary summaries; **[analysis]** is my reasoning. Our own numbers come from EVOLUTION E-0052 and E-0054 and BENCHMARKS.md, measured with `bench/engines` (not by me).

## 0. Shape

```
 write(batch)
    |
    v
 journal (fjall only; lsm-tree itself has no WAL)  --- appended, fsync only on persist()
    |                                                   preallocated file (32 MiB per 2.3 post)
    v
 keyspace (one LSM tree each) : active memtable --seal--> sealed memtables
    |                                                       |
    |   shared thread pool, bounded flume queues            v flush (may merge several sealed memtables)
    |                                              L0 (runs may overlap) --compaction--> L1..L6
    |   write stall: busy-wait when L0 runs in 20..30       |
    |                                                       v
    |   table (sst) = sfa archive: data blocks (prefix-truncated, optional hash index,
    |                 LZ4 default), index (optionally partitioned), bloom filter, xxh3-128 checksums
    |   Version = copy-on-write set of tables per level (like RocksDB SuperVersion), one RwLock
    |   optional value log merged into lsm-tree: blobs separated by size, GC during compaction
    v
 block cache (quick_cache), fd cache
```

## 1. Architecture

### 1.1 Two crates, two jobs

- `lsm-tree` is "a primitive LSM-tree library", not a database: no write-ahead log, a BTreeMap-like API, leveled and FIFO compaction as *strategies the caller runs*, optional key-value separation, MVCC by sequence number, Bloom filters, block cache and bounded file-descriptor cache, partitioned index and filters, prefix truncation, an optional per-block hash index, single-delete tombstones. Keys up to 65,536 bytes, values up to 2^32 bytes. MIT or Apache-2.0, MSRV 1.90/1.91, "mostly safe" Rust. Source: lsm-tree README.
- `fjall` adds the journal, multiple keyspaces with cross-keyspace atomic batches, transactions (optimistic or single-writer), background workers, write buffer accounting and write stalling. Durability is the application's job: by default a write reaches the OS buffer, `persist(PersistMode)` forces it, and a clean drop persists. Source: fjall README.
- **[analysis]** This split matters to Zeta: Zeta needs the LSM without a WAL, with the caller (the Raft apply loop) choosing when to flush and tagging durability by log index. `lsm-tree` is already that shape. `fjall` is not (its journal cannot be switched off: E-0052 notes "fjall's journal cannot be turned off and is written unsynced").

### 1.2 Journal and write path

- Journal files are numbered and preallocated (16 MiB in 2.2, 32 MiB in 2.3, "so small-value writes no longer oscillate between fast and moderate latency"; planned to be configurable and sized near the largest memtable). A sealed journal is evicted when every keyspace that wrote into it has flushed past it (`journal/manager.rs` snippet). Journal compression for large values is on by default in 3.0. Sources: 2.3 post, 3.0 changelog.
- The write goes to the journal and into the memtable of the keyspace; a `Database::persist` call syncs. Per-keyspace memtables are the unit of flush; a `WriteBufferManager` counts total bytes in memtables with an atomic (source file shows a bare saturating counter).
- **[analysis]** In Zeta's use, the journal is a pure duplicate of the Raft log: every byte is written twice (the E-0052 harness still ran it, unsynced). That alone costs throughput against engines without it. The harness could not remove it.

### 1.3 Flush and compaction

- Flush: 3.0 added that "flushes can merge multiple sealed memtables into L0" and that changes are bookkept in a `Version` history (copy-on-write; one coarse `RwLock` replaced three). Background workers are one thread pool with bounded `flume` queues instead of separate threads. Source: 3.0 post and changelog.
- Compaction: leveled (default, with per-level policies for compression and filters) and FIFO. 3.0: "improved leveled compaction scoring and picking" and "levels promoted immediately to L6 to clear tombstones". 2.3: the old picker "favored lower keys" and fragmented the next level, producing stalls; the new picker "evaluates all candidate windows and selects the set with the best payoff for the least effort". Very small segments are merged toward the 64 MB default target; segments demoted into colder levels are rewritten, not moved, which cut Bloom filter overhead that was 1.5-2.5x. Sources: 2.3 post, 3.0 changelog.
- Sequence numbers: on compaction into the last level, sequence numbers are reset where no snapshot can see them ("shortens about 90% of KVs" per the 3.0 post), saving space per key. Zeta's versioned memtable has the same cost per entry; a bottom-level seqno reset is a cheap trick, but it assumes seqnos are local and no MVCC reader needs them below the last level (Zeta's HLC timestamps for reads would break it unless the history watermark is respected).
- Key-value separation (WiscKey-style): values over a threshold go to blob files; since 3.0 GC runs during compaction, relocating blobs directly (previously largely stop-the-world manual runs); the `value-log` crate was merged into `lsm-tree`; blob fd caching saved "about 15% in one benchmark". Sources: 3.0 post. Zeta's 1 KiB test values would be below any sensible separation threshold, so this is irrelevant to the measured workload; it matters for large values and ledger blobs.

### 1.4 Write stalls and backpressure

- The stall function I could read, `perform_write_stall(l0_runs)` in `src/keyspace/write_delay.rs` (docs.rs, fjall 3.1.4): when the number of L0 runs is in 20..30, it **busy-waits** `(l0_runs - 20) * 10,000` iterations of `black_box`, with no sleep; at 30 or more it does nothing. I could not see the caller, so whether another mechanism halts writers at the limit is unknown. **[unverified: partial source]** The 3.0 notes say "write stalling made less aggressive".
- **[analysis]** A spin-wait stall on a 2-CPU container competes with the compaction threads it is waiting for. E-0052/E-0054 measured fjall's worst writes at 40-98 ms and 101-142 ms, p99.9 25-37 ms: no multi-second stall (better than Zeta's earlier ones) but a visible tail where RocksDB had 0.2 ms and later 37 ms max. I did not profile fjall, so the link between this code and that tail is a hypothesis.

### 1.5 Block format and reads

- 3.0 block: one heap allocation with an embedded sparse binary index (replacing fully deserialised `Vec<KV>`), prefix truncation with restart points, optional per-block hash index; xxh3-128 checksums verified on block and blob loads by default; full-file checksums; filters and indexes not always pinned (L0 and L1 filters are pinned by default); partitioned filters; `expect_point_read_hits` skips last-level filters ("cuts filter size by about 90%"). Source: 3.0 post. These are the same ideas as RocksDB (see rocksdb.md sections 2 and 3), done in Rust.
- Claims: uncached block reads 2x to 100x faster than 2.x, memory per block 2-5x lower for small KVs. Hardware: Ryzen 9950X3D, 64 GB limited to 8 GB, ext4 on a Kingston DC2000B SSD; competitors sled, redb, SQLite, LMDB and RocksDB; sled excluded from several tests "because it does not reliably fsync". Vendor-run, chart-only; exact values not retrieved.
- Table files use `sfa`, a flat archive format (new crate, MIT).

## 2. Why it measured slower than RocksDB and Zeta

Our numbers (Zeta bench, in-process, 1 M keys of 1 KiB, 64 MiB memtable, 256 MiB cache, no compression, unsynced journal for fjall):

| Run | fjall 3.1 | RocksDB 11.8 | Zeta |
|---|---|---|---|
| E-0052, macOS: load / overwrite | 306-311 k / 224-226 k | 766-772 k / 741-742 k | 242-296 k / 156-172 k |
| E-0052: worst write | 40-98 ms | 0.2 ms | 0.8-3.4 s |
| E-0052: get 1 / 4 threads | 215-222 k / 684-745 k | 212 k / 762-779 k | 172-194 k / 552-605 k |
| E-0052: scan 100 | 7.7-7.9 k | 12.8-13.0 k | 3.5-3.9 k |
| E-0054, Linux 2 CPU, after changes: load / overwrite | 207-224 k / 156-159 k | 426-498 k / 406-432 k | 445-474 k / 225-275 k |
| E-0054: worst stall | 101-142 ms | 37 ms | 0.5-1.2 s |
| E-0054: get 1 thread, scan | 126 k, 8.6 k | 170 k, 8.1 k | 150 k, 5.3 k |

Reading the table honestly: on macOS (E-0052) fjall beat Zeta on every throughput row, though not on worst-case latency. On Linux with 2 CPUs (E-0054, after our stall fixes) it is slower than both RocksDB and Zeta on load, overwrite and point reads, level with RocksDB on scans, and its worst stall (101-142 ms) is better than Zeta's was (0.5-1.2 s) but 3x RocksDB's. Possible reasons for fjall's gap **[analysis, none verified by profiling]**:

1. The journal writes every byte a second time (no way to disable).
2. Spinning stalls (1.4) on 2 CPUs.
3. L0 runs overlap and are probed one by one (reads), and 64 MiB-target segments mean flushes and compactions are large units.
4. Journal, memtable and compaction all share a coarse lock and a pool whose size and priorities are fixed by fjall (pool of workers, not configurable to "flush first").
5. The 3.0 design goals were memory and large datasets, not small-value overwrite throughput on a 2-CPU box. The author states active development "is expected to slow in 2026".

## 3. Benchmarks and how to run it

- Published: only the 3.0 post (chart-only) and the 2.x posts (CanopyDB-derived suite, i9 11900K, 32 GB limited to 2 GB, Samsung PM9A3; time-series ~250 M points: write amp rose from about 2 to about 3; random inserts of 100 M keys of 100 B). All vendor-run; the 2.3 post says `heed` was run with `MDB_NO_SYNC`, so cross-engine claims are not durability-matched. The README itself makes no benchmark claims.
- Zeta's own: fjall 3.1 is already in `bench/engines` (E-0052). Fair configuration used there: 64 MiB memtable, 256 MiB cache, no compression (`lz4` is a default feature, turn it off), journal unsynced. Crates: `fjall` 3.1.x (3.1.9 seen on docs.rs), `lsm-tree` 3.1.x, MIT/Apache-2.0, builds on stable Rust >= 1.91, no C toolchain.

## 4. Can it run under a deterministic simulator?

- No, upstream: file I/O is `std::fs`, workers are real threads (a pool), and the stall busy-waits on real time. E-0052 concluded the same. lsm-tree's README does not mention a file-system abstraction.
- A third-party fork, `coordinode-lsm-tree` (4.2.0/4.4.0 on docs.rs), adds an `Fs` trait with a `StdFs` default and an in-memory `MemFs` "for deterministic testing" (https://docs.rs/crate/coordinode-lsm-tree/4.4.0/source/src/fs/mod.rs). That shows an `Fs` seam is feasible in this code base, but it is a fork with unknown maintenance and unknown completeness (its MemFs rejects directory renames) **[unverified: I read only the module's description]**. Compaction and flush are caller-driven in `lsm-tree`, so threads and time could in principle be removed by wrapping it, which is the right direction if Zeta ever wanted to adopt it; the missing piece is the filesystem.

## 5. What Zeta should take (ranked)

1. **The 3.0 block layout ideas as a checklist, not as code**: one allocation per block with an embedded sparse index, restart-point prefix truncation, optional hash index. Evidence: fjall's 3.0 numbers (2-5x lower memory per block for small items, vendor) plus RocksDB's own (rocksdb.md section 3). Effect: memory and CPU on block cache hits; scans. Effort: medium; profile Zeta's block search first. Format change: yes (block layout) - approval needed.
2. **Compaction picking by "best payoff for least effort window"** (2.3 post) and **rewrite small tables going into colder levels** to avoid filter overhead. Effect: write amplification and filter memory; effort low once leveled lands. No format change.
3. **Level-specific policies** (compression, filter on or off per level, pin L0/L1 filters only; `expect_point_read_hits` to skip last-level filters). Evidence: "about 90%" filter size cut (vendor). Caveat as in rocksdb.md 2.1: unique-key probes are negative lookups. Effect: memory; no format change (filters are per table anyway) if handled as a build-time choice.
4. **Flush can merge several sealed memtables** into one L0 table: fewer runs for the same data. Zeta's E-0054 shows run count dominates scans. Effort low; no format change.
5. **Bottom-level sequence-number reset** (about 90% of entries shortened). Effect: space; effort low; but check against MVCC history retention; a format-level detail (varint seqno) - approval if it changes the encoding.
6. **xxh3-128 whole-block and whole-file checksums** as an option to CRC-32C (we already adopted hardware CRC32C in E-0055 for speed): not needed.

## 6. What Zeta should not take

- The journal (it duplicates the Raft log).
- The spin-wait stall; use paced compaction (see tigerbeetle-lsm.md) or a credit-based slowdown instead.
- A thread pool with hidden queues, `std::fs` calls and `flume` channels inside the engine: all must go through injected interfaces.
- LZ4-by-default and a 64 MiB table target: both are parameters of the test, not features.

## 7. Verdict on adopting it outright

Do not adopt fjall. It trails Zeta on load, overwrite and point reads on Linux, and it has a mandatory journal and no simulator seam. `lsm-tree` alone is closer to Zeta's shape (no WAL, caller-driven maintenance, MVCC by seqno), MIT/Apache-2.0, pure safe Rust, but it still uses `std::fs`, has no pluggable clock or threads and carries a different on-disk format and MVCC model (local seqno, not HLC). It could become a candidate only if a maintained `Fs` abstraction lands upstream and a profile shows the engine as the bottleneck; today the server's writes are bound by the fsync (E-0052), so engine choice is not the lever.

## 8. Sources

- https://github.com/fjall-rs/fjall, https://github.com/fjall-rs/lsm-tree
- https://fjall-rs.github.io/post/fjall-3/, https://fjall-rs.github.io/post/fjall-2-3, https://fjall-rs.github.io/
- https://raw.githubusercontent.com/fjall-rs/fjall/main/CHANGELOG.md
- https://docs.rs/crate/fjall/latest/source/src/keyspace/write_delay.rs, https://docs.rs/crate/fjall/latest/source/src/journal/manager.rs (snippet only), https://raw.githubusercontent.com/fjall-rs/fjall/main/src/write_buffer_manager.rs
- https://docs.rs/crate/coordinode-lsm-tree/4.4.0/source/src/fs/mod.rs
- Zeta: EVOLUTION E-0052, E-0054, E-0055; BENCHMARKS.md
