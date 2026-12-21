# Read-path and index techniques: perfect hashing, searchable compression, batched lookups, hot-key caches

Gathered by a small model through the web and checked only in part; many figures come from abstracts or search snippets and are marked as such. Re-check any figure against its source before it enters the spec.

Date: 2026-12-21. Scope: web research only, nothing cloned or built.
Existing notes skipped: Bourbon and learned indexes (learned-indexes.md), LeanStore/Umbra (leanstore-umbra.md), TerarkDB (titan-terarkdb.md), MyRocks (myrocks.md), RocksDB async I/O and MultiGet numbers (rocksdb.md), FSST in DuckDB (duckdb.md), "Breathing new life into an old tree" (skipped by instruction).

Confidence: **fetched** = read on a fetched page. **snippet** = only seen in a search result, treat as [unverified]. Several PDFs (SlimDB, LeCo, Psaropoulos, SA-LSM full text) returned unreadable binary to the fetch tool, so their numbers are from abstracts or search snippets.

Corrections to the brief: SA-LSM is VLDB 2022 (PVLDB 15), not SIGMOD 2022. Disco is SIGMOD 2025 / PACMMOD (DOI 10.1145/3709683), not ACM TODS.

## 1. Perfect hashing and learned position indexes for immutable runs

- **SlimDB** (Ren, Zheng, Arulraj, Gibson, PVLDB 10(13), 2017; https://www.vldb.org/pvldb/vol10/p2037-ren.pdf). Targets semi-sorted keys. Redesigns block indexes with space-efficient structures. Claims 2-3x faster key-value workloads and smaller cached index and filter footprint than LSM stores. [snippet, unverified]. The PDF was unreadable, so the bloom and perfect-hash mechanism and per-key memory are not confirmed.
- **Disco** (Zhong, Chen, Wu, Eriksson; SIGMOD 2025 / PACMMOD; DOI 10.1145/3709683). Indexes all keys across runs so a point query or seek makes at most one I/O, and extends REMIX with compact key representations. Claims up to 220% better point and range query performance than RocksDB. [snippet, unverified]. The one-I/O guarantee is the closest match to the goal in the brief.
- **CompassDB** (arXiv 2024). Uses a perfect hash in memory at about 6 bytes per key-value pair, turning O(log N) index lookups into O(1). [snippet, unverified]
- **PTHash** (Pibiri and Trani). About 2-3 bits per key in practice (theoretical floor about 1.44). Lookup 2-6x faster than comparable MPHFs at similar construction cost. [snippet, unverified]. **PtrHash** (2025 follow-up): about 2.4 bits per key, 8-12 ns per key query. [snippet, unverified]. SHaMBa: no numbers found.
- **Bourbon** and RMI/PGM are already covered in learned-indexes.md and skipped here.

[analysis] For Zeta, an MPHF maps key to slot, not key to block. A hit still needs one block read plus a key compare. Absent keys need a fingerprint or fence check, so the MPHF replaces the bloom filter only if it stores a 8-16 bit fingerprint per key. At 2.4 bits plus fingerprint, that is about 10-18 bits per key, close to a 10-bit bloom. The gain is mainly for misses and for keeping index memory small in cache. Worth a prototype only if memory per key is the bottleneck, which is unmeasured.

## 2. ToplingDB and TerarkDB searchable compression (CO-Index, PA-Zip)

- ToplingZipTable wiki (fetched, https://github.com/topling/sideplugin-wiki-en/wiki/ToplingZipTable). CO-Index maps the key to an integer ID (typically NestLoudsTrie). PA-Zip is an array indexed by that ID (typically DictZipBlobStore). Lookups run on the compressed in-memory form. The page gives no compression ratio and no lookup or scan numbers. Only the claim that compression costs about twice zstd. [vendor claim, no measurement]
- ToplingDB SecondaryIndex benchmark: none found.
- TerarkDB value-side claims: see titan-terarkdb.md.

[analysis] Good idea in principle: point reads without decompressing a whole block. For Zeta's key space, the natural form is a per-block succinct trie over keys plus an ID-addressed compressed value array. The cost is build time and CPU per insert path (LSM compaction only, not foreground writes). No independent numbers, so this needs our own benchmark.

## 3. SA-LSM (Zhang, Tan, Cai, Wang, Li, Sun; PVLDB 15, VLDB 2022)

- Fetched (https://www.vldb.org/pvldb/vol15/p2161-zhang.pdf). Uses survival analysis to predict when a record becomes cold, from history and access traces. Placement and compaction use the predictions, at record level rather than SSTable level. Built in X-Engine. Setup: Alibaba e-commerce workload, 3-day replay, layers on ESSD and HDD. Headline: tail latency down up to 78.9% versus state of the art.
- Full throughput and write-amp numbers were not readable.
- Model training was offloaded outside the engine.

[analysis] Tiered-storage motivated. Zeta is NVMe-only and the brief stresses CPU efficiency and simplicity (SPEC §1.4). Only the access-tracking idea matters: per-key hotness to decide compaction or cache placement, without a learned model. Low priority.

## 4. Batched and interleaved point lookups

- **RocksDB MultiGet** (wiki and blog, fetched in part; async I/O numbers already in rocksdb.md). Batches share one filter and index block-cache lookup per SST file, reducing mutex contention. The async-I/O blog reports MultiGet latency down 40-61% on slow storage at 6-15% more CPU. The default batch order goes level by level, which limits I/O parallelism. The parallel path exists only in the void-returning variant. [fetched]
- **Psaropoulos et al., "Interleaving with Coroutines", PVLDB 2017** (EPFL record https://infoscience.epfl.ch/record/231318; abstract page refused). Interleaves binary search and CSB+ traversal across lookups to hide cache misses, on SAP HANA index joins. VLDB Journal 2019 adds a model for estimating speedup. Speedup figures were not retrieved. [unverified for any number]
- **LeanStore and Umbra** coroutine I/O: covered in leanstore-umbra.md.

[analysis] Zeta's scans of 100 records and secondary-index-then-primary fetch are natural batches. Batching the primary lookups after a secondary scan (sort the keys, one pass per block) saves block fetches and needs no coroutines. A coroutine version is worth it only where latency is bounded by memory misses in the index search, which needs profiling first.

## 5. Transparent-compression SSDs (ScaleFlux)

- Academic and vendor evidence, not independent: a commercial 3.2 TB built-in-compression SSD gave up to 45% storage cost savings with a few percent MySQL TPS loss (Sysbench). [snippet, unverified]
- Percona evaluation, commissioned by ScaleFlux: mixed throughput, ScaleFlux leads only at 96 threads, and gains depend on compressibility. [snippet, unverified]
- RocksDB storage with no compression 428 GB vs 201 GB with LZ4+ZSTD (ScaleFlux slides, storage only, no throughput or CPU). [snippet, unverified]
- No published RocksDB-on-CSD CPU-utilisation comparison found.

[analysis] Zeta is NVMe on commodity drives. Host-side compression that is already cheap (block compression, FSST) gets most of the benefit without a device dependency. Not worth a prototype unless the deployment target includes these drives.

## 6. Composite-key encoding and random-access compression

- **FSST** (Boncz, Neumann, Leis, PVLDB 13(11), 2020, https://www.vldb.org/pvldb/vol13/p2649-boncz.pdf). Static symbol table, 1-byte codes, each string decodable on its own. Decompression speed similar to or better than LZ4 with better ratio on text. [snippet, unverified for the numbers]
- **OnPair** (arXiv 2508.02280, 2025) and **OptFSST** (arXiv 2607.11271): newer random-access string codecs. Not read.
- **LeCo** (arXiv 2306.15374, fetched abstract). Learned regression per partition with delta residuals. Pareto gains in ratio and random-access speed. Up to 5.2x in Arrow analytics, and 16% RocksDB throughput gain when integrated. [fetched abstract]. Per-codec decode numbers not retrieved.

[analysis] The useful part for Zeta is the tuple encoding. The memcmp-ordered key already shares prefixes, so a per-block prefix dictionary for the leading column, plus restart-point truncation, gives most of the compare savings. Per-comparison cost depends on how many bytes a binary search reads, so restart points (every 16 keys) keep compares short. FSST or LeCo could compress the non-key columns in blob-adjacent value blocks, where random access by row offset matters. Needs measurement.

## 7. Hot-key caching above an LSM

- **AC-Key** (Wu, Yang, Zhang, Du; USENIX ATC 2020, pp. 603-615; https://www.usenix.org/conference/atc20/presentation/wu-fenggang). Adaptively splits the cache among key-value, key-pointer and block caches, implemented in RocksDB. Beats RocksDB across workloads and, in phase-change workloads, beats the best offline fixed split. Motivation from slides: 1% of keys get 50% of ZippyDB point lookups. [fetched via search; no table numbers]
- **HotRing** (Chen et al., FAST 2020; https://www.usenix.org/conference/fast20/presentation/chen-jiqiang, abstract fetched). Ordered-ring hash index with head pointers moved to hot keys, lock-free. 2.58x over other in-memory KV stores on highly skewed workloads. In-memory only, so applicable to the block or row cache layer.
- **F2** (Kanellis et al., PVLDB 2025, arXiv 2305.01516 family): hot and cold separation with a read cache. Reported 11.9x throughput over existing KV stores. [snippet, unverified]
- **SpotKV**: LSM cache admission by disk I/O cost, not frequency. [snippet, unverified]
- **KV-Tandem / XDP-Rocks** (arXiv 2411.11091, abstract fetched): LSM bypass fast path over a simple KV store. 3-4x over RocksDB across workloads. [fetched abstract]
- **CacheKV**: not found. The name in the brief may be wrong.

[analysis] For Zeta, the cheapest step is an adaptive split of cache budget between row/value cache and block cache, following AC-Key. It is a small change with a clear skew motivation. HotRing is a structure for a hot-set index, not a drop-in for an LSM read path.

## What Zeta should try (ranked by evidence and cost)

1. **Adaptive cache budget split** (AC-Key) between point-key cache and block cache. Cheap, targets skew, measurable with the existing harness.
2. **Sorted, batched primary fetches** after secondary-index scans, one pass per block, with no coroutines. Cheap, applies to Zeta's actual index-then-fetch pattern.
3. **Per-run MPHF plus fingerprint** (PTHash class) as a bloom replacement, only if memory per key is measured to be the limit. Medium cost; needs a prototype with the 10-18 bits-per-key budget above.
4. **Restart-point and prefix-dictionary encoding** for composite-key blocks, checked against comparisons per lookup. Cheap, and it fits the memcmp key format.
5. **Random-access codec (FSST or LeCo) for value and non-key column blocks.** Medium cost; benchmark against LZ4.
6. **Interleaved coroutine lookups** (Psaropoulos). Only if profiling shows index-search memory stalls dominate. Higher complexity against the determinism rule (R-EXEC-3).
7. **Access-trace hotness for compaction placement** (SA-LSM). Keep only the cheap counter, not survival models. Low priority.
8. **Transparent-compression SSDs.** Skip for NVMe commodity targets.

## Gaps

- SlimDB, LeCo, Psaropoulos and SA-LSM full-text numbers were not readable; re-check via the author PDFs or ar5iv if these ideas are shortlisted.
- SHaMBa, CacheKV and ToplingDB SecondaryIndex benchmarks not found.
- The Disco paper's full evaluation is needed before any design decision.
- No independent measurements for any item above; all speedups here are the authors' own.

## Sources

- https://www.vldb.org/pvldb/vol10/p2037-ren.pdf (SlimDB; unreadable)
- https://www.vldb.org/pvldb/vol15/p2161-zhang.pdf (SA-LSM, fetched)
- https://github.com/topling/sideplugin-wiki-en/wiki/ToplingZipTable (fetched)
- https://www.usenix.org/conference/fast20/presentation/chen-jiqiang (HotRing abstract, fetched)
- https://arxiv.org/abs/2306.15374 (LeCo abstract, fetched)
- https://arxiv.org/abs/2411.11091 (KV-Tandem abstract, fetched)
- https://www.usenix.org/conference/atc20/presentation/wu-fenggang (AC-Key)
- https://infoscience.epfl.ch/record/231318 (Psaropoulos record; abstract not retrieved)
- https://www.vldb.org/pvldb/vol13/p2649-boncz.pdf (FSST)
- https://rocksdb.org/blog/2022/10/07/asynchronous-io-in-rocksdb.html (MultiGet async I/O, already cited in rocksdb.md)
