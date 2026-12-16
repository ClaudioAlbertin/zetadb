# Learned indexes: what Zeta can learn from them

Research note for Zeta (a distributed key-value database in Rust; Raft-replicated nodes running Zeta's own LSM with a 4 KiB block index and bloom filter held in memory). Group: RMI, ALEX, PGM-index, LIPP, and their use in storage engines (Bourbon, TreeLine, LSM studies). Date: 2026-12-17.

## Method and confidence

I read in full, as HTML: SOSD (https://ar5iv.labs.arxiv.org/html/1911.13014), "Benchmarking learned indexes" (Marcus et al., VLDB 2021, https://ar5iv.labs.arxiv.org/html/2006.12804), ALEX (https://ar5iv.labs.arxiv.org/html/1905.08898, first 100 000 characters), PGM-index (https://ar5iv.labs.arxiv.org/html/1910.06169), Bourbon (https://ar5iv.labs.arxiv.org/html/2005.14213) and the 2025 LSM learned-index evaluation (https://arxiv.org/html/2506.08671v1). The read-through was done by a summarising tool, so figures are as it reported them. LIPP was seen only as its abstract (https://arxiv.org/abs/2104.05520). TreeLine was seen only through the project page (https://dsg.csail.mit.edu/projects/treeline/) and search summaries of the VLDB paper (https://www.vldb.org/pvldb/vol16/p99-yu.pdf). RMI's original paper (Kraska et al., SIGMOD 2018) is cited from memory **[unverified]**. Own reasoning is marked **[analysis]**. I ran nothing.

## 0. Overview

```
 sorted keys  --->  model of the CDF: position ~ f(key), error bound e
                          |
   RMI       two or three stages of models, trained offline, read-only
   RS        spline + radix table, single pass, read-only
   PGM       optimal piecewise-linear segments, recursively indexed
   ALEX      RMI-like tree, leaves are gapped arrays with model-based insert (updatable)
   LIPP      leaves are "precise position" slots: no last-mile search (updatable)
                          |
   lookup:   predict position -> search window of size 2e (binary or exponential)
                          |
   in storage engines:  replace the in-memory index of an SSTable / level
                        (Bourbon: per file; TreeLine: per group of pages)
```

The idea in one sentence: instead of walking a tree (B-tree, binary search over fence keys), compute where a key should be from the key distribution and search only a small window around the prediction.

## 1. The index structures

### 1.1 RMI (Kraska et al. 2018)

Recursive model index: a hierarchy of small models (linear, neural nets at the root) trained to predict the position of a key, with per-leaf-model error bounds that bound a last-mile binary search. Read-only, trained offline, hand-tuned per dataset. Claimed (from memory, **[unverified]**) lookup speed-ups of up to about 70% over a cache-optimised B-tree and an order of magnitude less space, on integer datasets. SOSD later reproduced the speed with caveats (1.2).

### 1.2 Independent evidence: SOSD and "Benchmarking learned indexes"

SOSD (200 M 64-bit keys, read-only, in memory, single thread; https://ar5iv.labs.arxiv.org/html/1911.13014):

| Structure | lookup ns | size over data array |
|---|---|---|
| RMI | 54 to 402 | 3% |
| RadixSpline | 54 to 461 | under 1% |
| radix lookup table (RBS) | 313 to 753 | under 1% |
| ART | 112 to 391 | 25% |
| B-tree | about 591 to 608 | 16% |
| binary search | about 784 to 804 | 0% |

(FAST has no 64-bit support. Interpolation search takes 43 ns on dense integers and about 95 000 ns on a skewed dataset.) The authors note the learned structures need dataset-specific tuning, while B-tree and binary search barely depend on the distribution.

Marcus et al. (VLDB 2021; fastest variant of each structure on `amzn`, 32-bit keys, from their Table 2): RMI 181 ns and 48 MB, RadixSpline 267 ns and 4 MB, PGM 326 ns and 14 MB, FAST 435 ns and 102 MB, B-tree 482 ns and 166 MB, binary search 742 ns. Learned structures are Pareto-optimal up to about 100 MB; hash tables are fastest (cuckoo map 115 ns, robin-hood 94 ns) but use 1.5 to 6 GB and cannot do ranges. A warm cache gives 2x to 2.5x. Below 1 MB a cold-cache learned index beats a warm B-tree. They found RMI and RS slow down by about 50% with a memory fence, while B-tree, FAST and PGM are barely affected. Build time: RMI 80 s, PGM 38 s, RS 20 s on the largest dataset. Inserts were not benchmarked.

Honest reading: on read-only, in-memory, fixed-width integer keys with tuned models, a learned index is 2x to 10x faster than binary search and much smaller than a B-tree. The result is a statement about last-mile CPU and cache misses at 100 M+ keys, not about disk-based systems.

### 1.3 PGM-index (Ferragina and Vinciguerra, VLDB 2020)

Optimal-size piecewise linear approximation with error bound e, built in one linear pass, indexed recursively. Space is at most n/(2e) segments per level; queries O(log m + log e); external-memory I/O O(log_c m) with c at least 2e. Reported: 4 orders of magnitude less space than a B+ tree at the same query time (87 KiB against 874 MiB on one dataset), 37.7% to 63.3% less than FITing-tree, build 3.1 s against 30.4 s for RMI. The first version does not evaluate updates (the dynamic variant uses a logarithmic merge of PGM instances, which I recall from the paper, **[unverified]**).

### 1.4 ALEX (Ding et al., SIGMOD 2020)

Adaptive learned tree: leaves are gapped arrays with a bitmap, inserts go to the predicted slot, search is exponential from the prediction. Reported, single thread, in memory, four datasets: read-only up to 4.1x a B+ tree with up to 800x smaller index; read-write up to 4.0x with up to 2000x smaller index; up to 2.2x the original learned index. Caveats given by the authors: the gain shrinks as writes grow (splits and expansions copy data), especially with large payloads (an 80-byte payload write-only YCSB had ART matching ALEX), on the hard `longlat` dataset gains were limited, a B+ tree tuned for scans over about 1000 keys beat ALEX, bulk load is about 50% slower, and concurrency and disk were left as future work.

### 1.5 LIPP (Wu et al., VLDB 2021)

Extends the tree on insert so that every key sits exactly at its predicted slot, removing last-mile search. Claims "up to 4x" against state of the art on lookups and updates (abstract only; I could not see the baselines).

### 1.6 Later independent studies **[unverified: from memory]**

"Are updatable learned indexes ready?" (Wongkham et al., VLDB 2022) found that in concurrent and write-heavy settings classic indexes (ART-OLC, HOT, Wormhole, Masstree) are competitive with or better than ALEX, LIPP and PGM, and that variable-length string keys are a weak point of learned indexes. I could not re-read it. Treat as a lead to check, not a fact.

## 2. In storage engines

### 2.1 Bourbon (Dai et al., OSDI 2020): learned index inside WiscKey

Read in full (https://ar5iv.labs.arxiv.org/html/2005.14213). WiscKey is a LevelDB derivative with key-value separation. Bourbon learns a greedy piecewise-linear model (error bound 8) per SSTable file, or per level.

- Guidelines: favour learning files at lower levels (they live longer); wait before learning a new file (T_wait = 50 ms, against about 40 ms to learn a roughly 4 MB file); do not neglect upper levels (many negative lookups); do not learn whole levels under writes; a cost-benefit analyser learns a file only when estimated saved lookup time exceeds training cost.
- Hardware and data: 20-core Xeon E5-2660, 160 GB memory, 480 GB SATA SSD, Optane SSD for fast-storage runs; 16-byte integer keys, 64-byte values; 64 M-key synthetic and 33.5 M and 21.9 M-key real datasets (Amazon reviews, OpenStreetMap).
- Results: read-only lookups 1.23x to 1.78x faster than WiscKey (file models), 1.33x to 1.92x with level models. YCSB: read-only C about 1.6x, read-heavy B and D 1.24x to 1.44x, write-heavy A and F 1.06x to 1.18x, range-heavy E 1.16x to 1.19x. Under 50% writes always-learning spent about 134 s learning against 13.9 s with the cost-benefit rule. Level learning with a write-heavy mix was slower than baseline (0.87x). On Optane, 1.25x to 1.28x. With only about 25% of the database cached, 1.04x (uniform) to 1.25x (Zipf). Model memory 0.02 to 153 MB, 0% to 2% of the data.
- The paper itself explains: it helps when indexing is a large part of lookup time, i.e. when data is cached or on fast storage.
- **Not compared with RocksDB.** The baseline is WiscKey, whose index lookup reads index blocks through the file system; RocksDB with an in-memory block index and partitioned filters has a cheaper index path to start with.

### 2.2 The 2025 evaluation of learned indexes in an LSM (LevelDB testbed)

(https://arxiv.org/html/2506.08671v1; 6.4 M pairs, 1 M operations, random dataset; experiments-and-analysis paper.) Findings: at a fixed position boundary all indexes have nearly the same latency because the I/O to fetch the segment takes about 10x longer than model prediction plus binary search; the position boundary is the critical knob (256 to 64 helps, below that memory grows with little gain); level-granularity models cut index memory over 10x but only suit full-merge strategies; PGM and RMI give the best trade-offs; training adds under 5% to compaction time (PLEX about 10%); ALEX and LIPP were excluded because their non-contiguous layouts do not fit SSTables. A 2026 paper on RocksDB learned indexing (https://arxiv.org/pdf/2605.23815, seen as a search snippet only) says directly applying existing learned indexes under write-heavy load fails because frequent memtable replacement stops the models adapting.

### 2.3 TreeLine (Yu et al., VLDB 2022/23)

Update-in-place store for NVMe. Learned linear models place records with adjacent keys into contiguous groups of pages, so scans read long physical extents while the in-memory index stores only group boundaries; a record cache absorbs writes and batches those landing on the same page; insert forecasting leaves free space where inserts are expected (project page). Reported (YCSB, 1024-byte records): 2.20x RocksDB and 2.07x LeanStore on average on point workloads, up to 10.95x and 7.52x; 2.50x and 2.80x on uniform scan-heavy workloads with 16 threads; a poster gives 1.62x for 64-byte and 2.99x for 1024-byte records (poster, hard to reconcile). Authors' own benchmark on their hardware; see `ssd-native-kv.md` section 2 for the design in the SSD context. The learned model in TreeLine is a space-saver and layout tool, not a speed-up of in-memory lookup.

### 2.4 Other **[unverified]**

Google's "Learned indexes for a Google-scale disk-based database" (2020) reported gains from model-based lookups in Bigtable-like SSTable indexes; I did not confirm details. LearnedKV, DobLIX and others (arXiv 2406.18892, 2502.05369) are research prototypes.

## 3. What this means for Zeta

Zeta's read path today: in-memory block index (first key per 4 KiB block) binary-searched per run, then a bloom check (10 bits per key), then a block-cache lookup or read. Keys are composite byte strings, most with long shared prefixes (SPEC key model). In the benchmark's cached regime 1 M keys of 1 KiB is about 1 GB in a 2 GiB container.

1. **Key type.** Learned indexes model a numeric CDF. Byte-string keys with long shared prefixes must be mapped to integers (e.g. the first 8 bytes after the common prefix), and the 8 bytes may carry little information; string learned indexes (RSS, SIndex) are the weak area (section 1.6). **[analysis]** This alone makes most of the literature a poor match for Zeta.
2. **The index is tiny, but laid out badly.** First-hand from `lsm/run.rs`: `block_for` runs `partition_point` over a `Vec<(first_key: Vec<u8>, ..)>`, so each binary-search step follows a pointer to a separately allocated key; a point read then does a second binary search inside the block over an offsets array. That layout (not the lack of a model) is the cost to attack; see 5.2. Size: 1 GB of 4 KiB blocks is about 250 000 entries. The whole fence array is a few MB and sits in L2 or L3; binary search takes about 18 steps, tens to a few hundred ns even with some misses. A learned index could save perhaps tens to 100 ns of it. **[analysis]** Against a block-cache hit costing about a microsecond (hash, lock, copy, CRC check, in-block search) and a miss costing tens of microseconds, the index step is a small fraction. SOSD and Marcus gains are measured at 100 M to 200 M keys where the array does not fit in cache, which is not Zeta's per-run index.
3. **Bourbon's gain is the upper bound, and Zeta's baseline is already better**: Bourbon beat a WiscKey that goes through the file system for index blocks. The 2025 study found that once the position boundary is a block or two, I/O dominates. Zeta's I/O is block-sized already.
4. **Write path.** Models must be rebuilt per run on every flush and merge; training added under 5% to compaction in the 2025 study, so cost is acceptable, but Bourbon's own data shows a gain of 1.06x to 1.18x on write-heavy mixes. Zeta's workload is a ledger with writes and point reads; the benefit is small exactly where it matters.
5. **Determinism and complexity.** Training uses floating point; the simulator needs bit-identical results across runs and platforms (R-EXEC-3, determinism). Integer-only segment fitting (PGM-style on integer keys) is feasible, but it adds a format element (model stored in the run) that needs human approval.

## 4. Benchmarks and how to reproduce

- Published: above. All learned-index numbers are single-thread, in memory, integer keys, authors' hardware; Bourbon and TreeLine are authors' own comparisons; no independent comparison of a learned LSM against RocksDB with an in-memory index exists that I found.
- Code: the PGM-index has a C++ header library (https://github.com/gvinciguerra/PGM-index, license Apache-2.0 **[unverified]**); SOSD at https://github.com/learnedsystems/SOSD; ALEX at https://github.com/microsoft/ALEX; TreeLine at https://github.com/mitdbg/treeline **[unverified: addresses from memory]**. Rust crates for PGM exist (`pgm_index`, **[unverified]**) but I did not check their version or maintenance. All build without exotic toolchains except Bourbon (modified WiscKey, C++).
- A fair comparison for Zeta needs no server: take the block index of a real run (first keys of real composite keys from the workload generator), and time `partition_point` (what Zeta does now) against an Eytzinger layout, a prefix-truncated two-level index and a PGM fit on 64-bit prefixes, with a hot cache and a cold one, over 250 K and 25 M entries. Whatever wins by under 100 ns per get is not worth a format change.

## 5. What Zeta should take

1. **Do not adopt a learned index now.** Evidence: sections 3.1 to 3.4. The expected saving per point read is small compared with the block-cache path; the key type is a poor match; format and simulator costs are real. Revisit if runs reach hundreds of millions of keys per node with fence arrays that no longer fit in cache.
2. **Cheap, non-learned ways to cut the same last-mile cost** (no format change, small effort) **[analysis]**: store the block index as a cache-friendly layout (Eytzinger or a two-level B-tree layout, not a flat sorted `Vec`), use shortest-separator keys instead of full first keys so the index is smaller, and prefetch the next level. These are what SOSD's B-tree and FAST variants show: layout matters as much as the model (B-tree 600 ns against binary search 800 ns on 200 M keys; FAST faster still for 32-bit keys).
3. **Bourbon's cost-benefit rule is worth stealing as a pattern**, not the model: spend background effort (here: building a per-run structure such as a finer filter or a hash index) only on runs that live long (lowest levels) and are read often, and skip short-lived runs. Zeta's merge and flush policy has the same shape. Effort small; no format change if the structure is rebuilt in memory on open.
4. **TreeLine's record-cache idea** (batch writes to the same page) belongs to the B-tree-versus-LSM question; see `ssd-native-kv.md` and `leanstore-umbra.md`.

## 6. What Zeta should not take

- RMI (read-only, tuned per dataset), ALEX and LIPP (non-contiguous layouts, in-memory, single-threaded results, large-payload write gains vanish), level-granularity models (only for full-merge strategies, creates resource spikes).
- Anything that puts floating-point model training in the deterministic core without a bit-exactness argument.

## 7. Adopting outright

Not applicable: these are index structures. Bourbon is a research fork of WiscKey (C++), not a maintained engine; TreeLine is a research prototype (MIT lab). Neither supports a pluggable file system, a clock or a deterministic simulator, and neither can drop its own log without work.
