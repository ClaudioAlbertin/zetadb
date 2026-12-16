# PebblesDB and fragmented LSM trees: what Zeta can learn from them

Research note for Zeta (Raft-replicated KV database in Rust with its own leveled LSM, no engine WAL). Date: 2026-12-17.

## Method and confidence

Read: the project page and README (https://utsaslab.github.io/pebblesdb/, https://github.com/utsaslab/pebblesdb), the authors' Q&A blog post (https://utsaslab.github.io/blog/2017/10/31/SOSP-2017-PebblesDB-QA.html), search-result excerpts of the SOSP 2017 paper (Raju, Kadekodi, Chidambaram, Abraham; https://www.cs.utexas.edu/~vijay/papers/sosp17-pebblesdb.pdf), and the SplinterDB ATC 2020 evaluation, which used PebblesDB as a baseline. The paper PDF could not be decoded by my tools, so the design description is partly from memory **[unverified]**; the headline numbers come from the abstract as quoted in search results and the thesis summary. Critiques below are from other papers' use of PebblesDB as a baseline, not a dedicated critique; I found no independent reproduction paper. **[analysis]** marks my reasoning.

## 0. Idea

```
 classic leveled LSM:                    FLSM (fragmented LSM):
 Li   [a-f][g-m][n-z]                    Li   guards:  |g1: a..f |g2: g..m |g3: n..z
 Li+1 [a-c][d-h][i-r]...                      each guard holds several (overlapping) sstables
 compaction Li->Li+1 merges with         compaction Li->Li+1 only PARTITIONS the Li data
 overlapping Li+1 files and REWRITES     by Li+1's guard boundaries and APPENDS fragments
 them -> write amplification             to Li+1 guards; Li+1's existing data is not rewritten
```

Guards are chosen (probabilistically from key hashes **[unverified]**) once and not changed; the authors say there is no policy yet to delete or rearrange guards, and skewed keys put more data in few guards, moving behaviour towards a normal LSM (Q&A post). Each level's guard may hold several sstables, so reads and seeks must check more files, offset by per-sstable bloom filters **[unverified]** and a tunable maximum files per guard (`kMaxFilesPerGuardSentinel`; high favours writes, low favours reads/seeks; README).

## 1. Architecture notes
1. Built by modifying HyperLevelDB (a LevelDB fork), C++, BSD-3 licence; builds with g++ 4.7 to 5 only; RocksDB features such as column families unsupported. Source: GitHub README. 80 commits, 10 open issues; no sign of active development **[unverified: I could not see commit dates]**.
2. Last-level data is still compacted by merge, so space is bounded; the authors report 2 to 5% space overhead because keys are not deduplicated when a guard merges (Q&A post).
3. Seeks use parallel threads optionally (off by default; only helps when the dataset greatly exceeds RAM; README).

## 2. Benchmarks

- SOSP 2017 abstract: write amplification reduced 2.4 to 3x versus RocksDB, write throughput up to 6.7x higher on write-heavy micro-benchmarks. YCSB: throughput +18% to +105%, write I/O reduced 35 to 55% (thesis summary). Hardware not found. **[unverified]**
- Cost: small range queries on a fully compacted store about 30% slower than LSM stores; 11% at range size 1000; no penalty when interleaved with writes (YCSB E). From search excerpts of the paper's text. **[unverified]**
- Independent data point: in SplinterDB's ATC 2020 evaluation, PebblesDB read throughput plateaued near 300 k reads/s and it had an apparent memory leak, so it was given unlimited memory; SplinterDB inserted 6 to 28x faster than RocksDB and PebblesDB combined. Academic baselines of this kind are weak evidence for or against either.
- All comparisons are academic, on 2017-era RocksDB/LevelDB with default compaction; none concern tail latency, which the paper does not report in the sources I reached (the Q&A post says write latency depends on the level-0 file limit and gives no worst case).

### How Zeta could benchmark it
Build PebblesDB from GitHub in a Linux Docker image with an old g++ (4.9 or 5) and libsnappy; drive it with db_bench or a small C++ harness. No Rust binding known **[unverified]**. Not recommended: it costs more than the information is worth.

## 3. What Zeta should take

1. **The core insight: avoid rewriting next-level data on every compaction.** Evidence: 2.4 to 3x lower write amplification. In a leveled design the same effect is available through partial tiering of a level into several runs (see `lsm-research-2015-2026.md`, Dostoevsky and lazy leveling), without guards. Effort medium; manifest already tracks files, so no required format change. Take the idea only if write amplification, not tail latency, is shown to limit Zeta.
2. **A tunable "files per range" read/write dial exists, but Zeta must not expose it** (R-K8S-4, zero config); choose a fixed value by benchmark.

## 4. What Zeta should not take
- Guards themselves: fixed forever, bad under skew (Zeta keys are hash-partitioned across ranges but sorted inside a range, so skew is a real case), 30% small-scan penalty, and Zeta values scans (11.4 to 12.9 k vs 9.7 to 10.1 k for RocksDB on 100-key scans is a current strength).
- Any code: unmaintained C++, compiler constraints.

## 5. Verdict on adopting outright
No. Unmaintained, C++ on old compilers, no Rust binding, its own WAL, no injectable I/O for simulation, range-query penalty. Even SplinterDB's authors treat it as a weaker baseline.
