# Titan, TerarkDB and RocksDB BlobDB: what Zeta can learn from them

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, one fsynced Raft log per node as the only WAL, its own LSM as state machine, everything behind injected I/O for deterministic simulation). Date: 2026-12-17.

These are three production implementations of key-value separation inside the RocksDB family: **Titan** (PingCAP, the plugin TiKV uses), **TerarkDB** (ByteDance, a RocksDB fork with its own value files), and **BlobDB** (RocksDB's integrated blob files, rewritten by Meta in 2020 and 2021). Pebble's blob files (CockroachDB) are included in section 5 as the newest entrant. General theory and the research papers are in `research/wisckey-and-value-separation.md`; WiscKey's production descendant in Go is in `research/badgerdb.md`. TiKV itself is in `research/tikv.md`.

## Method and confidence

What I read, and how:

- PingCAP's Titan documentation: https://docs.pingcap.com/tidb/stable/titan-overview , https://docs.pingcap.com/tidb/stable/titan-configuration , and the `rocksdb.titan` part of https://docs.pingcap.com/tidb/stable/tikv-configuration-file/ (the page was truncated before most Titan keys, so only `enabled`, `dirname`, `disable-gc` and `max-background-gc` defaults are verified). All through a summarising fetch tool, so exact numbers should be rechecked before going into a spec.
- PingCAP's design article "Titan storage engine design and implementation", https://www.pingcap.com/blog/titan-storage-engine-design-and-implementation/ , and the Titan README https://github.com/tikv/titan (short; no design text).
- The Titan-based DiffKV paper (ATC 2021), which includes Titan measurements (PingCAP co-authors); I read its text myself (see the value-separation note).
- TerarkDB: the README at https://github.com/bytedance/terarkdb (summarised). I found **no** official design document for TerarkDB's GC; its design is described only in later academic papers (Scavenger arXiv 2508.13909 and Scavenger+ arXiv 2508.13935, summarised by a tool; and a ByteDance VLDB paper on a successor). Everything about TerarkDB's inheritance mapping is therefore **[unverified]** second-hand.
- RocksDB BlobDB: Meta's blog https://rocksdb.org/blog/2021/05/26/integrated-blob-db.html and wiki https://github.com/facebook/rocksdb/wiki/BlobDB (summarised).
- CockroachDB/Pebble blog posts (summarised): https://cockroachlabs.com/blog/value-separation-pebble-optimization .

I ran nothing. **[analysis]** marks my own reasoning.

## 0. Overview

```
 Titan (inside TiKV's KV RocksDB, "default CF")          RocksDB BlobDB (integrated)
 ----------------------------------------------          ---------------------------
 write -> WAL (kept) -> memtable                         write -> WAL -> memtable
 flush/compaction: value >= min_blob_size ?              flush/compaction: value >= min_blob_size ?
    yes: append to blob file, SST keeps index               yes: append to blob file (sorted by key, one
    no : stays in SST                                            file per flush/compaction output)
 blob record = (key, value) compressed per record           SST keeps (blob file no, offset, size)
 GC: pick the file with most discardable bytes,             GC: during compaction, copy the live blobs of the
     sample, rewrite live values to a new blob file,            oldest 25% of blob files (age cutoff) into the
     WRITE NEW INDEX BACK into the LSM tree                     new blob files; the compaction output SST
 Level Merge (experimental): rewrite blobs during               already points at them: no write-back
     compaction of the bottom 2 levels
 TerarkDB: values live in "value SSTs" (vSST); GC rewrites a vSST and records which new file inherits the old
           file number (a dependency map), so no index write-back is needed.
```

## 1. Titan

### 1.1 Mechanism

- Titan is a RocksDB plugin built on RocksDB's `TablePropertiesCollector` and `EventListener`: values of at least `min_blob_size` are separated **at flush and compaction time**, not on the write path. The WAL and memtable are untouched, so the foreground write path is stock RocksDB. PingCAP's reasoning for keeping the WAL: flush is 1 of 42 units of write amplification in a 5-level tree with factor 10 (1+1+10+10+10+10), so the WAL's cost is "ignored". Source: Titan design article.
- Blob files hold ordered **records of (key, value)**: the key is stored again beside the value so GC can check whether the value is still the current one. That extra copy of the key is deliberate write amplification. Records are compressed individually (Snappy, LZ4 or Zstd; LZ4 originally, Zstd from v7.6.0 per the docs), which compresses worse than RocksDB's block compression; Titan can downgrade values back into SSTs during compaction. Versions of live blob files are tracked MVCC-style so readers do not take locks when files are added or removed.
- **Reads**: LSM lookup returns an index (file number, offset, size); one more read fetches the value. The smaller LSM tree improves cache hit rates, which is why point lookups can be faster. Blob cache (`blob-cache-size`); since v8.0.0 `shared-blob-cache` defaults to true with block data given priority over blob data.
- **Scans**: values are in write order, so iteration is a sequence of random reads, with no parallel prefetch in the original design. PingCAP's docs say scan performance is "40% to a few times lower" than RocksDB.

### 1.2 Garbage collection

- Compaction events tell Titan how much of each blob file became obsolete (via `BlobFileSizeProperties` on SSTs); it keeps a per-file "discardable size". After each compaction GC picks the blob file with the **largest discardable size**. If the in-memory discardable fraction is already above `discardable_ratio` it needs no sampling; otherwise it **samples** a section of the file, computes the obsolete fraction r = d/a and proceeds if r >= `discardable_ratio`. The docs and article do not state the default of `discardable-ratio` in the pages I could read; the configuration page tells users to keep the default 0.5 when less than about 50% of the disk is free **[unverified default]**.
- Live values are rewritten to a new blob file and the new index is **written back into the LSM tree** (a normal write, so it also goes to the WAL and memtable). The old file is deleted once no snapshot can still reference its old index.
- **Level Merge** (experimental, `level-merge = true` under `rocksdb.defaultcf.titan`): blob files are rewritten while the LSM tree compacts into its bottom two levels (where about 99% of data lives), so GC rides on compaction and scans get better-ordered blobs; cost: slightly higher write amplification than ordinary Titan but still below RocksDB. **Range Merge** marks blob files for rewrite when a key range has too many sorted runs.
- Measured costs: the Scavenger+ paper reports (second-hand) that the write-back accounts for about 38% of Titan's GC overhead and contends with foreground writes. In the DiffKV paper, Titan with foreground GC (space capped, GC may block writers) has lower update throughput than with background GC, and **without GC enabled its space grows with updates**, which is why DiffKV reports space 18 to 53.7% lower than Titan without or with only background GC. On p99, DiffKV says Titan's insert, update and read tails are similar to DiffKV's and that RocksDB's are far worse (96.5%, 94.3%, 82.7% higher p99 than DiffKV for insert, update, read), meaning **separation helped tail latency mostly by removing compaction stalls**, while GC's own tail was not isolated. **[analysis]**

### 1.3 Operations (what the knob surface looks like)

From the TiKV configuration pages:

- `rocksdb.titan.enabled`: **default true for new clusters from v7.6.0** (previously false); upgraded clusters keep their previous setting. `min-blob-size` default **32 KiB** (it was 1 KiB before; clusters that had Titan on and had never set it keep 1 KiB). `blob-file-compression` and `zstd-dict-size`; `blob-cache-size`; `discardable-ratio`; `max-background-gc` (default 1, was 4 before v8.0.0: GC threads moved to a smaller default); `disable-gc`; `blob-run-mode` (`normal`, `read-only`, `fallback`); `rate-bytes-per-sec`; `dirname`.
- Migration is a compaction-time process: after enabling, existing values are separated only as compaction rewrites them; a manual `tikv-ctl` compaction sped one test up to about 670 GiB converted in about an hour. **Converting back is slow** (about 12 hours for 800 GiB in the docs' example), needs `fallback` mode plus `discardable-ratio = 1.0` and free disk, and a wrong disable order prevents TiKV from starting. Titan data cannot be rolled back to plain RocksDB by simply turning it off.
- A value cannot exceed 8 MB in TiKV because of the Raft layer (`raft-entry-max-size` can raise it). **[analysis]** TiKV keeps Titan on the **KV** engine only; the Raft log is in Raft Engine and holds its own copy of every value, so TiKV pays for the value in the Raft log, in the Titan blob file, and in the KV WAL path (see `research/tikv.md`). That is the exact duplication the XLL paper attacks.
- **[analysis]** Titan has at least ten tunables and an explicit migration procedure. That is the opposite of R-K8S-4.

### 1.4 When PingCAP says to enable it, and the evidence

Recommended for: values mostly large (they say more than 1 KB, sometimes 512 B), little or no range query, spare disk (Titan may use roughly twice RocksDB's space), heavy writes that cause compaction pressure or SSD wear. Not recommended where range queries matter; for scan-heavy workloads use `min-blob-size` of at least 16 KB. Source: titan-overview and titan-configuration docs.

The published YCSB table (https://docs.pingcap.com/tidb/stable/titan-overview), where in each round `min-blob-size` equals the row width so that Titan separates the values. Units are QPS as published; hardware and configuration are not given on the page (**vendor benchmark, single run, no latency**):

| Row | Point_Get RocksDB / Titan | scan100 | scan10000 | UPDATE |
|---|---|---|---|---|
| 1 KB | 139,255 / 140,486 | 25,171 / 21,854 (-13%) | 533 / 175 (-67%) | 17,913 / 30,767 (+72%) |
| 2 KB | 114,201 / 124,075 | 12,466 / 11,552 (-7%) | 249 / 131 (-47%) | 10,369 / 27,188 (+162%) |
| 4 KB | 92,385 / 103,811 | 7,918 / 5,937 (-25%) | 131 / 87 (-34%) | 5,327 / 22,653 (+325%) |
| 8 KB | 104,380 / 130,647 | 7,365 / 5,402 (-27%) | 86.6 / 68 (-21%) | 3,180 / 16,745 (+427%) |
| 16 KB | 54,234 / 54,600 | 4,937 / 5,174 (+5%) | 55.4 / 58.9 (+6%) | 1,753 / 10,120 (+477%) |
| 32 KB | 31,035 / 31,052 | 2,705 / 3,422 (+27%) | 38 / 45.3 (+19%) | 984 / 5,844 (+494%) |

This is the clearest published picture of the trade-off: **updates win at every size**, from +72% at 1 KB to about 6x at 32 KB; **point gets are neutral to +25%**; **scans lose until about 16 KB** and by as much as two thirds for long scans at 1 KB. That is why PingCAP moved the default to 32 KB: scan regressions stop at about 16 KB.

PingCAP's older design article (hardware: Xeon E5-2630 v4 40 cores, 128 GB RAM with TiKV capped at 32 GB, 1.5 TB SATA SSD; 64 GB dataset, 16 B keys; 1 KB x 64 M keys and 16 KB x 4 M keys) reports relative results only: about 70% higher load throughput than RocksDB, about 180% higher update throughput, slightly higher space, faster point lookups, slower iteration. Vendor benchmark, no absolute figures in the text.

In DiffKV's reproduction (generalised Pareto value sizes, mean about 1 KB, 100 GB load, 300 GB of Zipf updates, SATA SSD): Titan beat RocksDB on write and read throughput but was 3.2x slower on scans than DiffKV, with a clear space/throughput trade (no GC, background GC, foreground GC).

## 2. TerarkDB (ByteDance)

- **What it is**: a RocksDB fork (from v5.18.3) that ByteDance acquired and runs in production, with its own table format (TerarkZipTable: succinct indexes and aggressive compression) and a key-value-separated design in which values live in separate value SSTables. README claims "optimized tail latency, throughput and compression". Apache-2.0 with the LevelDB licence file; Linux only; 2.2 k stars, about 10 k commits on `dev.1.4`; no releases published; a one-way migration (data cannot move back to RocksDB). Source: https://github.com/bytedance/terarkdb (summarised).
- **Benchmark claim**: README charts against RocksDB 6.12 with `db_bench`, 32-core Xeon, NVMe, 24 B keys, 2000 B values, 90% write and 90% read mixes. The numbers appear only in charts, not in text I could read: **vendor, unverified**.
- **GC design (second-hand)**: GC runs when the global garbage ratio crosses a threshold (for example 20%). Instead of writing new pointers into the index, TerarkDB keeps an **inheritance relationship between the old and new value-file numbers** (a dependency or file-number mapping); an index entry that names a collected file is resolved through the map to the file that inherited its live data. That removes Titan's write-back cost at the price of an extra mapping on reads and in compaction. Sources: Scavenger papers (https://arxiv.org/abs/2508.13909 , https://arxiv.org/abs/2508.13935), tool summary, **[unverified]**.
- **Measured weaknesses** (Scavenger+, tool summary, **[unverified]**): in KV-separated trees the *index* LSM tree compacts late because its SSTs are tiny (average about 211 KB against 64 MB in a normal tree), which hides garbage from GC; their space amplification and GC-lookup latency results (BlobDB 3.4x space amplification on a fixed 4 KB workload; Scavenger+ 2.6 to 3.2x better update throughput than TerarkDB, BlobDB, Titan and RocksDB under a 1.5x space cap) suggest all production designs trade much space for throughput, and that GC is regularly the slowest part. TerarkDB reads (read I/O 1.9x that of Scavenger+) show the cost of the dependency map.
- **Status**: I could not establish current maintenance activity from the repository page; the ByteDance VLDB paper cited by the search mentions a successor (LavaStore) built on TerarkDB.
- **[analysis]** The inheritance map is a nice idea for GC without write-back but it is an implementation tied to a fork of RocksDB 5.18, undocumented outside academic papers; there is nothing here to read or port with confidence.

## 3. RocksDB integrated BlobDB

Facts from Meta's blog and wiki (summarised through a tool):

- **Options** (per column family, most dynamically changeable): `enable_blob_files`, `min_blob_size`, `blob_file_size` (suggested near `write_buffer_size`; it fixes the granularity of space reclamation and so strongly affects space amplification), `blob_compression_type` (per file), `enable_blob_garbage_collection`, `blob_garbage_collection_age_cutoff` (default 0.25: relocate blobs found in the oldest 25% of blob files), `blob_garbage_collection_force_threshold` (schedule targeted compactions when old files have enough garbage; leveled only), `blob_compaction_readahead_size`, `blob_file_starting_level` (separate only when the compaction output level is at least N), `blob_cache` (own or shared with the block cache; blobs get bottom priority since a cached blob serves one key) and `prepopulate_blob_cache` (warm on flush).
- **Write**: values are separated when a **memtable is flushed** or a compaction runs, so the WAL still holds the full value; blob files are written in key order, one per flush or compaction output, with `min_blob_size` and `blob_file_size` governing which values and file sizes. Because files are sorted by key, compaction and iteration can use readahead. **GC** is a side effect of compaction: when a compaction rewrites an SST it also copies the live blobs from the oldest N% of blob files into new blob files, and the output SST points directly at the new ones, so there is **no index write-back and no lookup**. Blob files that become entirely garbage are deleted. `CompactRange` can override the cutoff, for example 1.0 to remove all garbage at the cost of more writes.
- **Compatibility**: supported with Merge, DeleteRange, MultiGet, iterators, snapshots, column families, checkpoints, backup, transactions, atomic flush, direct I/O, I/O rate limiting, compaction filters (a compaction filter can decide using only the key via `FilterBlobByKey`). Not supported: secondary instances and blob file ingestion. The old `StackableDB` BlobDB was incompatible with Merge, column families, checkpoints, backup/restore and transactions, is not developed, and is expected to be deprecated.
- **Tuning advice from the wiki**: use leveled compaction; increase `write_buffer_size` so each blob file has many keys; make `target_file_size_base` much smaller than the memtable (scaled by the key-to-value ratio); `max_bytes_for_level_base` about 8 to 10 times `target_file_size_base`; consider more parallel flushes and fewer compactions. **[analysis]** That list is a good measure of how much of the SST layout must be retuned once values leave the tree; Zeta's data-driven constants would have to move too (L1 = 4 memtables, output cut at a memtable size).

### 3.1 Published benchmark (Meta, vendor)

Source: https://rocksdb.org/blog/2021/05/26/integrated-blob-db.html . Hardware: 18-core Skylake DE at 1.6 GHz with hyperthreading, 64 GB RAM, 512 GB boot SSD, two 1.88 TB M.2 SSDs in RAID0 for data; RocksDB about 6.18.1 plus benchmarking enhancements. Six value sizes, 1 KB to 1 MB; initial load about 1 TB of raw values (single-threaded random writes with compactions disabled, then a full manual compaction); overwrite with 16 writer threads; point-lookup/write mix and range-scan/write mix with one writer and 16 readers, WAL on, synchronised writes; scans 10 `Next` per `Seek`; 30 minutes per read-only phase. Compared against leveled and universal compaction without separation.

| Workload | Write amplification: BlobDB | leveled | universal |
|---|---|---|---|
| Initial load | 1.0 to 1.02 | 1.6 | 1.6 |
| Overwrite | 1.4 to 1.7 | 6.1 to 6.8 | 5.7 to 6.2 |
| Point lookup + writes | 1.4 to 1.8 | 10.8 to 12.5 | 2.2 to 6.6 |
| Range scan + writes | 1.4 to 1.8 | 13.6 to 14.9 | 2.8 to 5.0 |

- Initial load finished 2.3 to 4.7x faster; leveled and universal stalled about 40 to 70% of the time in overwrite, BlobDB none except at 1 MB values; overwrite throughput 2.1 to 3.5x leveled and 1.6 to 3.0x universal.
- Reads matched or beat leveled except **range scans at 1 KB and 4 KB**; up to 1.4x leveled for larger values and up to 5.6x universal.
- The old (legacy) BlobDB: new implementation 4.6x faster without WAL and 2.3x with WAL for 1 KB single-thread load.
- **No space amplification, no tail-latency and no GC cost numbers are in the blog.** The Scavenger+ summary reports BlobDB at 3.4x space amplification in a fixed 4 KB workload (third party).

**[analysis]** These numbers show what a good implementation achieves on write amplification (about 1.4 to 1.8 against 6 to 15), and also the shape of the stall result: most of the throughput gain came from not stalling.

## 4. What the three have in common, and the lessons about GC design

| Aspect | Titan | TerarkDB | BlobDB | Pebble blob files |
|---|---|---|---|---|
| separate at | flush and compaction | flush and compaction | flush and compaction | flush and compaction |
| blob files sorted by key | per file yes, across files layered by Level Merge | value SSTs | yes within a file | yes |
| how GC learns liveness | compaction events -> discardable size; sample | global garbage ratio; compaction | compaction reads the SST anyway | liveness bitmaps in per-SST blob-reference index blocks |
| index update | write-back into LSM | inheritance map (no write-back) | none (compaction output already points at new blobs) | none (stable blob file ids, remapped blocks) |
| default threshold | 32 KiB (TiKV, v7.6+) | none known | none (user sets) | 256 B (v25.4) |
| knobs | many | many | about 10 | few, defaults on |

Lessons **[analysis]**:

1. **Fold GC into compaction.** The designs that do not need a separate lookup-and-write-back pass (BlobDB, Pebble) are simpler and have no second source of write stalls. The price is that reclaim speed is bounded by compaction reaching the right files, hence the 25% age cutoff and the force threshold.
2. **Know liveness from metadata, not from lookups.** Pebble stores per-SST run-length-encoded bitmaps of which values in each referenced blob file the SST still uses; unioning the bitmaps across all SSTs referencing a file gives exact liveness without reading the values or keys; rewriting a blob file then leaves SSTs untouched because file identity is stable and block ids are remapped. This is the best published mechanism and it is production code (CockroachDB 25.4 default).
3. **Bound read fan-out.** Pebble tracks a per-SST "blob reference depth" (the number of distinct blob files a scan over the SST touches) and forces new blob files when it grows; this is the answer to scan degradation that blob files layered across levels cause. Titan's Level Merge and Range Merge are the same fix in another shape.
4. **Thresholds drift** (Titan 1 KB -> 32 KB default; Pebble 256 B but with a scan-aware reference-depth guard). A single hard-coded threshold is a decision to revisit with benchmarks, not a constant of nature.
5. **Migration cost is real.** Titan's disable procedure takes hours, needs free disk and can brick a node. **Zeta cannot ask operators to do that**: an on-disk format change for blobs must keep the old layout readable (R-STOR-2) and conversion must be background and incremental.

## 5. Pebble and CockroachDB (for completeness)

Source: https://cockroachlabs.com/blog/value-separation-pebble-optimization and the v25.3 post (summarised; vendor).

- Blob files contain value blocks, an index block and a footer. The SST holds a handle (blob file id, value length, block id, value id). Compactions mostly copy handles.
- Defaults as of v25.4: values of **256 B and larger** are separated; "some rarely read, latency-tolerant data, such as the Raft log, is separated even when smaller". CockroachDB also separates **obsolete non-latest MVCC versions** eagerly, so the latest versions stay dense for reads at current time.
- Space: "blob file rewrite compactions" use bitmaps (see above) to copy live values into new blob files.
- Results: "up to about 50%" more throughput on write-heavy wide-row workloads, 47% on a kv0 workload with 4 KiB values and a BIGINT key in the engine-level post; 50 to 60% in the v25.3 post. No write-amplification, space or p99 figures are published in the posts I read; the docs say it halves write amplification at about 20% more storage but I did not verify that sentence (secondary).
- Limitations they state: extra read per separated value, fragmentation of locality over time, SQL statistics scans (`AS OF SYSTEM TIME`) can eat the benefit.

## 6. Interaction with a Raft log that already holds the values

- **TiKV with Titan** does not exploit it: Raft Engine keeps the replicated entries, Titan writes the value again into a blob file after apply, and the KV RocksDB WAL (still on) writes it a third time. Both TiKV-side improvements relevant to Zeta exist: dropping the KV WAL (an open roadmap item on a fork, **[unverified]**) and sharing values between the Raft log and blobs (the XLL paper, NSDI 2026, https://www.usenix.org/conference/nsdi26/presentation/shawger : TiKV 5.4 modified so both LSMs point into one shared log; write amplification -73%, up to 5.5x write throughput, 2.9x YCSB load at 1 KB and 3.2x at 16 KB over stock TiKV, whose own separation-only variant gets most of the benefit at small sizes).
- The note `research/wisckey-and-value-separation.md` section 8 analyses what that would mean for Zeta: the Raft log is shared across ranges and compacted by checkpoint, so using it as a value store inverts its retention rule, requires relocation GC and a value-addressable record format.
- **TiKV's reason to keep both** (Titan and Raft Engine) is that the Raft log has a different lifetime: entries are dead as soon as the applied index passes, and a purge mechanism handles it; blobs live as long as the key. A system that keeps one shared log has to unify two lifetimes. **[analysis]**

## 7. Benchmarks and how Zeta could benchmark these itself

- **Titan**: C++ plugin to a TiKV fork of RocksDB; branches per TiKV version (`master` for TiKV 8.5.0+ and RocksDB 8.10.tikv; older branches on 6.29.tikv and 6.4.tikv). Can be built as a library with CMake, but there is no maintained standalone Rust crate; the practical way is TiKV itself in Docker (a 3-node cluster is what Zeta's BENCHMARKS.md already compares against) with `rocksdb.titan.enabled` true or false and `min-blob-size` varied. Fair-comparison settings: Raft Engine unchanged, KV WAL as TiKV defaults (it cannot be turned off), compression off (`blob-file-compression = "no"`, RocksDB compression off), equal block and blob cache, a dataset larger than memory, GC enabled and run long enough (at least 3 turnovers of the data) to measure p99.9 and space.
- **TerarkDB**: Linux CMake build, libaio, Boost; Apache-2.0; no Rust binding; one-way migration. Not worth benchmarking.
- **RocksDB BlobDB**: through `db_bench` (`--enable_blob_files=1 --min_blob_size=... --enable_blob_garbage_collection=1 --blob_garbage_collection_age_cutoff=0.25`) in a Linux container, or via the `rocksdb` Rust crate (https://crates.io/crates/rocksdb , Apache-2.0, builds RocksDB with a C++ compiler and clang/libclang for bindgen; whether the version Zeta's benches use exposes the blob options is **[unverified]**). Settings for fairness: `disableWAL` (Zeta has no engine WAL), `atomic_flush` if more than one column family, compression off, 4 KiB blocks, leveled compaction, the same block cache, one memtable size as Zeta's, a 3 to 5x RAM dataset, values 256 B / 1 KiB / 4 KiB / 16 KiB, sustained overwrite with a skewed key distribution, measuring write amplification from device counters (not from the db's own stats), p99 and p99.9 of write latency, and space on disk over time.
- Pebble: Go; there is `pebble` bench tooling; not useful as a Rust-side benchmark.
- **Missing data in all of the above**: sustained-GC tail latency (no source publishes it) and behaviour with a Raft log and a 1 KiB record (the closest is XLL's 1 KB YCSB: 2.9x load).

## 8. What Zeta should take (ranked)

1. **If separation is built, do it BlobDB/Pebble style: at flush and compaction time, files sorted by key, GC folded into compaction, liveness from metadata.** Evidence: BlobDB blog (write amplification 1.4 to 1.8 vs 6 to 15 for leveled; 2.1 to 3.5x overwrite throughput; stall-free) and Pebble's production default (256 B). Effect: removes most compaction write volume for values of 1 KiB and above; expected gain depends on Zeta being disk-bound (see the benchmark caveat in the value-separation note). Effort: large (new file kind, manifest entry, GC policy, reads, simulator coverage). **New on-disk format: human-gated.** The existing design (no engine WAL, applied index as tag) makes this simpler than in RocksDB, because blob files are written on flush and the tag already says what is durable.
2. **Liveness bitmaps per SST per blob file (Pebble) or compaction-reported discard counters (Titan, Badger)**, never per-record LSM lookups and never write-back of pointers. Evidence: Titan's write-back is about 38% of its GC cost (second-hand); the mechanisms that avoid it (BlobDB, Pebble) are the simplest. Effect: GC cost proportional to garbage, no foreground contention. Effort: medium.
3. **Bound read fan-out**: track how many blob files an SST's key range touches (Pebble's reference depth) and write new blob files when it grows. Evidence: Pebble; Titan Level/Range Merge. Effect: caps the scan penalty (the one regression every table above shows). Effort: small once 1 exists.
4. **Do not store the key again in the blob record** (Titan does, for GC). Evidence: unnecessary if liveness comes from metadata. Effect: less write amplification per value (for 24 B keys and 1 KiB values about 2%, but it also lets blob files be pure value blocks). Effort: none (a design choice).
5. **Fixed, data-derived threshold, no per-deployment knob.** Evidence: Titan's own default moved from 1 KB to 32 KB and its docs ask operators to tune, CockroachDB ships 256 B; the Titan YCSB table puts the scan crossover near 16 KB and the update crossover below 1 KB. Zeta's choice depends on how much its scans matter (secondary-index scans fetch records randomly anyway). Effort: benchmark sweep only.
6. **Separate rarely-read categories regardless of size** (CockroachDB does it for the Raft log and obsolete MVCC versions). For Zeta: old versions retained for snapshot reads. Effort: small, after 1.
7. **A blob cache that is a lower priority than the block cache** (BlobDB and Titan v8.0 shared cache). Cheap, avoids evicting index blocks with cold values.

## 9. What Zeta should not take

- **Titan itself and its knob surface**; **write-back GC**; **key copy in each blob record**; per-record compression (worse ratio than block compression).
- **TerarkDB's dependency/inheritance map**: undocumented outside papers, a fork of RocksDB 5.18, and a read-path cost; **one-way migration**.
- **Keeping the engine WAL** in a replicated system (Titan, BlobDB and TiKV all still write one). Zeta already avoids it.
- **A migration procedure that needs operator steps** (Titan's `fallback`, discardable-ratio 1.0, free disk). Whatever Zeta builds must convert in the background and stay readable by the previous version (R-STOR-2).
- **GC that is allowed to fall behind silently**: measured space amplifications of 2.4 to 3.4x for separated trees; Zeta must bound space in its design (a budget that forces GC to catch up, rather than a hint).

## 10. Verdict on adopting any of them outright

- **Titan**: no. A C++ plugin welded to PingCAP's RocksDB fork, versions pinned to TiKV releases; foreground threads, time and file system cannot be injected, so it cannot run under Zeta's simulator; no Rust crate; it keeps the WAL; Apache-2.0 is fine; mature (TiKV default since 7.6). Its knob list and operator-driven migration contradict zero configuration.
- **TerarkDB**: no. Linux-only fork of RocksDB 5.18.3, no releases, one-way migration, little public design documentation; no Rust binding.
- **BlobDB**: only as part of RocksDB. The verdict in `research/rocksdb.md` applies: strong performance, can run without its WAL (disableWAL and atomic flush), but threads, clock and file system are not wholly injectable (the `Env` abstraction covers files but not scheduling), C++ build through bindgen, and Zeta's own engine is within 10% on the published benchmark. It is the best **comparison** target for a prototype of separation in Zeta, and the best design reference for the file layout and GC cutoffs.
- **Pebble blob files**: Go, same objection as Badger; best design reference for liveness bitmaps.

## Sources

- Titan docs: https://docs.pingcap.com/tidb/stable/titan-overview ; https://docs.pingcap.com/tidb/stable/titan-configuration ; https://docs.pingcap.com/tidb/stable/tikv-configuration-file/
- Titan design article: https://www.pingcap.com/blog/titan-storage-engine-design-and-implementation/ ; repository https://github.com/tikv/titan
- TerarkDB: https://github.com/bytedance/terarkdb ; Scavenger https://arxiv.org/abs/2508.13909 ; Scavenger+ https://arxiv.org/abs/2508.13935
- BlobDB: https://rocksdb.org/blog/2021/05/26/integrated-blob-db.html ; https://github.com/facebook/rocksdb/wiki/BlobDB
- DiffKV (Titan measurements): https://www.usenix.org/system/files/atc21-li-yongkun.pdf
- Pebble/CockroachDB value separation: https://cockroachlabs.com/blog/value-separation-pebble-optimization ; https://cockroachlabs.com/blog/value-separation-cockroachdb-25-3-improved-performance
- XLL (NSDI 2026): https://www.usenix.org/conference/nsdi26/presentation/shawger
