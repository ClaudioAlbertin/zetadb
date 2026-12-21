# Storage-engine papers of 2025-2026: a sweep

Gathered by a small model through the web and checked only in part; many figures come from abstracts or search snippets and are marked as such. Re-check any figure against its source before it enters the spec.

Date: 2026-12-21. Scope: web only. Nothing cloned, built or edited in the repo.

## Method and coverage

- Candidate titles were grepped against `research/*.md` before listing.
- Venue program pages were fetched where they could be: FAST '25 technical sessions (full list), FAST '26 technical sessions (full list, 45 papers). The VLDB Vol 18/19 pages and the SIGMOD and EuroSys pages gave no paper lists, so those venues are covered only through search snippets.
- Not covered in a usable way: ATC '25 full program, EuroSys '25/'26 programs, SIGMOD '25/'26 programs, ICDE, CIDR, DaMoN '25 and HotStorage '25 program lists (search returned no relevant hits), SOSP '25 (no confirmed storage papers found), OSDI '25 (only Scalio found). Treat the list as partial.
- Facts from fetched abstract pages are stated as such. Facts from search snippets only, or from titles only, are marked **[unverified]**. My own reasoning is marked **[analysis]**.
- PDF fetches for "B-Trees Are Back" (TUM copy) and VLDB Vol 19 p1469 returned raw PDF bytes, so their content came only from search snippets.

## Already known, skipped

Per the brief: LeanStore "How to Write to SSDs" (arXiv 2603.09927, PVLDB 2026), KV-Tandem, Tidehunter (arXiv 2602.01873), Bf-Tree, vLSM, SILK, REMIX, SepBIT, DumpKV, Lethe, Tebis, RubbleDB, Nezha, Chucky, SplinterDB maplets, Memento filter, GRF.

Already in `research/` (not re-listed in the table): ZKV (`on-disk-structures-2026.md` item 8), Scavenger+ / arXiv 2508.13935 (`on-disk-structures-2026.md`), RASK (`on-disk-structures-2026.md`, `learned-indexes.md`), Multi-Queue SSD model (`on-disk-structures-2026.md` cross-cutting tool), AWUPF / atomic writes (`ssd-and-replicated-storage-2026.md` 1.3), "Breathing New Life into An Old Tree" (`on-disk-structures-2026.md`), the 2025 learned-index-in-LSM evaluation (`learned-indexes.md` 2.2), LearnedKV and DobLIX (`learned-indexes.md` 2.4), ChameleonDB (`ssd-native-kv.md`), FDP and ZNS (`ssd-and-replicated-storage-2026.md`).

## Table of relevant papers

Relevance for Zeta: high / medium / low. "Claim" is the headline claim and testbed when the abstract page gave them.

| # | Title | Venue | Idea | Headline claim and testbed | Zeta relevance |
|---|---|---|---|---|---|
| 1 | Disco: A Compact Index for LSM-trees (Zhong, Chen, Wu, Eriksson) | SIGMOD 2025 (PACMMOD, DOI 10.1145/3709683) | Compact key index over all runs of an LSM, so a read does not probe every run; lets compaction be write-efficient | Up to 220% better point and range query than RocksDB, saving I/Os (abstract page via search snippet; testbed not seen) **[unverified]** | high: read amplification and stall-prone compaction policy; lineage of REMIX |
| 2 | ArceKV: Towards Workload-driven LSM-compactions for KV Store Under Dynamic Workloads (Liu, Xie, Luo; arXiv 2508.03565, rev. Jan 2026) | venue not stated | ElasticLSM relaxes structural constraints; a decision engine (Arce) picks compaction or write-stall actions per workload | About 3x faster than state-of-the-art compaction under dynamic workloads, built on RocksDB. Fetched abstract page; testbed not stated | high: adaptive compaction under load changes is what drives p99.9 |
| 3 | Are Joins over LSM-Trees Ready? Take RocksDB as an Example (Yu, Wang, Zhang, Luo; arXiv 2501.16759) | PVLDB 18(4), 2025 | Configuration space of join algorithms, secondary index types, and consistency strategies on LSM; analytical overhead model plus a unified implementation | Fetched abstract page: no numbers given; "exhaustive benchmark" only **[unverified]** | high: Zeta has secondary indexes on its LSM |
| 4 | Multi-Queue SSD I/O Modeling and Its Implications for Data Structure Design (Ransom, Lim, Mitzenmacher; arXiv 2507.06349) | preprint, July 2025 (venue not stated) | MQSSD cost model; concurrency is needed to reach SSD throughput, so some designs look counterintuitive under the Disk Access Machine model; validated on RocksDB | No numbers on abstract page | high: guides the I/O scheduler and the p99.9 benchmark design. Already noted in `on-disk-structures-2026.md` but this adds the model's assumptions |
| 5 | AWUPF Rediscovered: Atomic Writes to Unleash Pivotal Fault-Tolerance in SSDs (Jeon, Kim, Noh, Seo) | FAST '25, pp. 441-448 | Use the NVMe AWUPF guarantee (atomic writes of several to tens of KB) to skip journaling for small metadata updates in Log-RAID | Up to 3.6x random write on Poseidon OS (search snippet, testbed not seen) | high: the Raft log and any small metadata write; `ssd-and-replicated-storage-2026.md` 1.3 already mentions AWUPF; this is the paper's detail |
| 6 | AegonKV: A High Bandwidth, Low Tail Latency, and Low Storage Cost KV-Separated LSM Store with SmartSSD-based GC Offloading (Duan et al.) | FAST '25 (pp. 321-335) | KV separation with value-log GC run asynchronously on a SmartSSD (computational storage) so GC does not compete with LSM reads and writes | 1.28-3.3x throughput, 37-66% lower tail latency, 15-85% less space vs KV-separated systems. Abstract page; testbed not on page | medium: value sizes 100 B-4 KiB are near the separation threshold; the SmartSSD part is not available to Zeta, but the idea of isolating GC I/O is |
| 7 | B-Trees Are Back: Engineering Fast and Pageable Node Layouts (Müller, Benson, Leis) | SIGMOD 2025 (TODS vol 3 no 1, DOI 10.1145/3709664) | Six node-layout optimizations for B-trees with variable-size records: prefix truncation, heads, hints, fingerprinting, semi-dense and fully dense leaves | Abstract: optimized adaptive layout competes with in-memory structures; evaluated in memory and out of memory. Numbers not seen **[unverified]** | high: the B-tree-on-SSD question the user raised; directly applicable if Zeta's leaves ever change |
| 8 | DobLIX: A Dual-Objective Learned Index for LSM-trees (Heidari, Ahmadi, Zhang; arXiv 2502.05369) | PVLDB 18(11), 2025 | Learned index whose training also accounts for data access cost, inside RocksDB | 1.19-2.21x throughput over SOTA within RocksDB, lower indexing overhead (search snippet) **[unverified]** | medium: learned-index already noted in `learned-indexes.md` |
| 9 | Keigo: Co-designing LSM KV Stores with a Non-Volatile, Concurrency-aware Storage Hierarchy (Adão, Wu, Zhou, Balmau, Paulo, Macedo) | PVLDB 18(9), 2025, pp. 2872-2885 | Middleware over a device hierarchy: concurrency-aware placement, persistent read-only cache, I/O-context differentiation; works with RocksDB, LevelDB, Speedb | Up to 4x writes, 18x reads vs general-purpose and LSM systems (search snippet; testbed not seen) **[unverified]** | medium: I/O-context differentiation bears on tail latency; multi-device hierarchy is out of scope for Zeta now |
| 10 | Scalio: Scaling up DPU-based JBOF KV Store with NVMe-oF Target Offload (Sun et al., Tsinghua) | OSDI '25 | Move SSD I/O onto the DPU's NVMe-oF path; two-layer in-memory cache with an RDMA consistency protocol targeting linearizability | Up to 3.3x throughput vs existing systems at high SSD density. Abstract page; no testbed details | low-medium: disaggregated storage; the cache-consistency protocol is worth a read |
| 11 | Less Index, More Speed: Accelerating Large-Scale KVCache Index for Long-Context LLM Serving (ASU) | FAST '26 WiP | Large index for LLM KV cache | Title only **[unverified]** | low |
| 12 | Characterizing and Emulating FDP SSDs with WARP | FAST '26 | Characterize FDP placement behaviour, emulate it | Title only **[unverified]** | high: placement decision for the log and LSM levels |
| 13 | Holistic and Automated Task Scheduling for Distributed LSM-tree-based Storage | FAST '26 | Scheduling of LSM work across nodes | Title only **[unverified]** | medium: multi-Raft nodes share compaction budget |
| 14 | DOGI: Data Placement with Oracle-Guided Insights for Log-Structured Systems | FAST '26 | Placement guided by an oracle for log-structured systems | Title only **[unverified]** | medium: segment or compaction placement |
| 15 | Discard-Based Garbage Collection for Distributed Log-Structured Storage Systems in ByteDance | FAST '26 | GC of distributed log segments via discard | Title only **[unverified]** | medium: Raft log segment reclamation |
| 16 | Rearchitecting Buffered I/O in the Era of High-Bandwidth SSDs | FAST '26 | Buffered I/O path for fast SSDs | Title only **[unverified]** | medium: page cache bypass for LSM reads |
| 17 | UnICom: A Universally High-Performant I/O Completion Mechanism | FAST '26 | I/O completion path | Title only **[unverified]** | medium: completion path for io_uring |
| 18 | DPAS: A Prompt, Accurate and Safe I/O Completion Method for SSDs | FAST '26 | I/O completion method | Title only **[unverified]** | medium: same as 17, polling vs interrupt tail |
| 19 | Selective On-Device Execution of Data-Dependent Read I/Os | FAST '25 | Run dependent reads (index traversal) on the device | Title only **[unverified]** | medium: B-tree or LSM index probes that chain reads |
| 20 | DMTree: Tree Indexing on Disaggregated Memory | FAST '26 | Compute-side collaborative tree index | Title only **[unverified]** | low-medium (disaggregated memory) |
| 21 | HiDPU: DPU-oriented hybrid indexing for disaggregated storage | FAST '25 | Hybrid index on DPU | Title only **[unverified]** | low-medium |
| 22 | ArceKV's sibling: MTree (tiering KV store close to one LSM level) | ACM TOS (DOI 10.1145/3736587) | Tiering with key-range partitioning | [unverified] | low-medium |
| 23 | RemapCom (SSD remapping to avoid write-back of unchanged blocks) | Micromachines, June 2025 | Use SSD remapping for unchanged blocks in compaction | [unverified] | low-medium |
| 24 | BucketLSM (non-overlapping L0 buckets) | CCGRID 2026 | Restructure L0 into buckets | [unverified] | low-medium |
| 25 | F2: Evolving Concurrent KV Store Designs for Large Skewed Workloads | PVLDB 18, p. 4910 (arXiv 2305.01516, 2023) | Latch-free multi-threaded log compaction, two-level hash index for cold records, read cache | [unverified] from front matter and 2023 abstract | medium: hot and cold split in the index |
| 26 | Learned LSM-trees: Two Approaches Using Learned Bloom Filters (arXiv 2508.00882) | preprint 2025 | Classifier bypasses Bloom probes for irrelevant levels | Already in `learned-indexes.md` | medium (filters) |
| 27 | Evaluating Learned Indexes in LSM-tree Systems (arXiv 2506.08671) | preprint 2025 | Tuning knobs: index type, position boundary, granularity | Already in `learned-indexes.md` 2.2 | medium |
| 28 | ScaleLFS (log-structured FS with scalable GC on commodity SSDs) | FAST '25 | GC for LFS on SSDs | Title only **[unverified]** | low-medium |
| 29 | "Here, There and Everywhere: local storage in cloud" | FAST '26 | Survey of local storage in cloud | Title only | low |
| 30 | CETOFS, Cylon (CXL-SSD emulator), SolidAttention, PIMLex, GPHash, HaSiS, Mooncake, IMPRESS, CacheSlide, Bidaw | FAST '25/'26 | Storage for LLM serving, CXL/PIM emulation, hash and learned index on specialized hardware | Titles only | low for Zeta; Cylon is a tool for CXL-SSD emulation (low-medium) |

## The 8 most relevant, with a paragraph each

**1. Disco: A Compact Index for LSM-trees (SIGMOD 2025).** Disco keeps one compact index over every key in an LSM-tree, so a point or range read does not have to probe each sorted run. The payoff the authors claim is that the tree can then use a write-efficient compaction policy without giving up read performance, which normally forces the more aggressive, write-costly policies. The abstract (via search snippet) claims up to 220% better point and range query throughput than RocksDB and fewer I/Os. Zeta's multi-level LSM with MVCC history has the same read-amplification problem, so this is the most direct candidate for trading compaction work against read tail latency. The testbed was not seen. [analysis]

**2. ArceKV (arXiv 2508.03565, revised January 2026).** ArceKV argues that a fixed compaction strategy cannot fit a changing workload, so it widens the set of actions the tree may take (compaction choices and write-stall handling) and uses a small decision engine to choose among them. The fetched abstract reports roughly 3x over state-of-the-art compaction under dynamic workloads, built on RocksDB. This matters for Zeta's p99.9 goal because the stalls that hurt tail latency usually come from compaction falling behind a workload shift, not from the steady state. The engine would have to be cheap enough to run on the request path or in the background. [analysis]

**3. Multi-Queue SSD I/O modeling (arXiv 2507.06349, July 2025).** This paper gives a cost model for NVMe devices with many queues, in which an algorithm that issues concurrent I/O can beat one that minimizes I/O count. The authors apply it to RocksDB and say the model predicts behaviour the older Disk Access Machine model gets wrong. For Zeta this bears on how the compaction and flush I/O is scheduled, and on how the p99.9 benchmark should be designed. The abstract gives no measured numbers. [analysis]

**4. Are Joins over LSM-Trees Ready? (PVLDB 18, 2025).** The paper enumerates join algorithms, secondary-index types and consistency strategies for LSM stores, gives an overhead analysis for each, and benchmarks them on one platform. Zeta has secondary indexes on its LSM, and the paper's index-type comparison is the closest thing found to a secondary-index design guide for LSMs. The abstract does not give figures, so the findings are unverified here. [analysis]

**5. AWUPF Rediscovered (FAST 2025).** The paper points out that NVMe devices already guarantee atomic writes of a few KB to tens of KB (AWUPF), and uses that guarantee to drop journaling for small metadata updates in a log-structured RAID, while larger updates still journal. The reported gain is up to 3.6x on random writes on Poseidon OS (snippet). The general lesson for Zeta is that a small, device-atomic record can replace a log record for certain updates, which may matter for segment and manifest metadata. The paper is in the Log-RAID setting, so transfer needs checking. [analysis]

**6. B-Trees Are Back (SIGMOD 2025).** The paper (Müller, Benson, Leis; TODS vol 3 no 1) studies six node-layout optimizations for B-trees with variable-length records, including prefix truncation, hints, fingerprints and dense leaves, and claims an optimized layout can compete with in-memory structures. It addresses the point raised in the brief that B-trees are not inherently poor on SSDs, and the layouts it evaluates apply directly to any page-based index. The SSD-specific numbers were not seen. [unverified: venue and claims from search snippets]

**7. AegonKV (FAST 2025).** AegonKV separates values from keys and moves the value-log garbage collection onto a SmartSSD, so GC does not compete with reads and writes for bandwidth. The abstract claims 1.28-3.3x throughput, 37-66% lower tail latency and 15-85% less space than existing KV-separated systems. Zeta's values run from 100 B to 4 KiB, which is near the point where separation starts to pay, so the question is whether it pays for Zeta at all. The SmartSSD part is not available on commodity NVMe, but isolating GC I/O from the foreground path is a general technique. [analysis]

**8. DobLIX (PVLDB 18, 2025).** DobLIX trains a learned index for an LSM and folds data-access cost into the training objective, so the index chooses positions that reduce storage reads as well as lookup time. The search snippet reports 1.19-2.21x throughput within RocksDB. Zeta has already noted learned indexes in `learned-indexes.md`, so this is the newest concrete entry in that line of work. The numbers are unverified. [analysis]

## Suggested prototypes for later benchmarking

- Disco-style run index over the LSM's sorted runs, paired with a more write-efficient compaction policy (paper 1).
- ArceKV-style compaction decision rule, starting with a simple threshold on backlog, to test p99.9 under a load shift (paper 2).
- MQSSD-guided I/O concurrency for compaction and flush, measured with the perf tier (paper 4).
- Atomic-write path for small metadata records, to measure against journaled writes (paper 5).
- Node-layout optimizations from "B-Trees Are Back" if any Zeta page-based index is added (paper 6).

## Verification of the five most relevant (2026-12-21)

Checked 2026-12-21. Only web fetches and searches were used; nothing was cloned or built. Items marked **[unverified]** come from search snippets or secondary summaries, not from fetched paper text. **[analysis]** marks my own reasoning about Zeta.

Summary of coverage:
- Full text read: ArceKV (arXiv HTML v1), the learned-index-free join study (arXiv HTML v3, first 100k chars).
- Abstract or metadata only: Disco (NSF PAR abstract), AWUPF (USENIX FAST abstract page).
- Not read: B-Trees Are Back (the TUM PDF came back as compressed binary; ACM DL returned 403). Only a third-party summary was available.
- Wrong paper found: the arXiv ID returned for Disco (2506.08671) is a different paper, "Evaluating Learned Indexes in LSM-tree Systems" by Liu, Ye, Chen, Li, Luo. I did not use it for Disco.

---

### 1. B-Trees Are Back: Engineering Fast and Pageable Node Layouts

- **Authors / venue / year:** Marcus Müller, Lawrence Benson, Viktor Leis. Proc. ACM Manag. Data 3(1) (SIGMOD 2025), DOI 10.1145/3709664. Year 2025.
- **URLs:** https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrees-are-back.pdf (fetched; the PDF body was not decodable). Secondary: https://rmarcus.info/dbscholar/papers/h0d375d10a1187e9f (fetched; a gpt-5-nano summary, not the abstract).
- **Status:** Full text not read. The ACM page (10.1145/3709664) returned HTTP 403.
- **Mechanism:** Not read. From the search snippet of the authors' PDF, the paper targets B-trees with pageable nodes for hybrid memory and flash, and says earlier academic B-tree work covers only fixed-size records. The summary says six node-layout optimizations were evaluated and an "adaptive layout" was proposed. **[unverified]** The names in the request (prefix truncation, heads/hints, fingerprints, separator choice) are not confirmed by any text I read. The PDF's figure filenames (prefix-truncation, hints, hash-array, dense-nodes, basic-node) read in metadata suggest prefix truncation and hints are covered, but I did not read the body.
- **Measured numbers:** None read. The summary says the adaptive layout "rivals in-memory performance for many workloads" both in and out of memory. No per-technique effect is available to me. **[unverified]** A search snippet mentioned a fixed 4 KiB default node size; not confirmed.
- **Testbed:** Not read.
- **Comparison with ART / LSM:** Not read. The summary lists related work (cache-conscious B+-trees, FPTree, Umbra) but no experimental comparison.
- **SSD / pageable:** The summary and title say the layouts are pageable and support hybrid memory-flash operation. Whether the evaluation exceeds RAM on NVMe is not confirmed.
- **[analysis] Zeta relevance:** This is the strongest direct evidence for the B-tree option, since it targets variable-length records and paging. Before any decision, the paper's per-technique numbers, the testbed, and whether it compares with an LSM on NVMe are needed. These should be read from the ACM copy or an author-provided copy, not from the summary.

---

### 2. Disco: A Compact Index for LSM-trees

- **Authors / venue / year:** Wenshao Zhong, Chen Chen, Xingbo Wu, Jakob Eriksson. SIGMOD 2025 (PACMMOD), DOI 10.1145/3709683. Year 2025.
- **URLs fetched:** https://par.nsf.gov/biblio/10573375 (abstract and metadata). https://rmarcus.info/dbscholar/papers/h2ad5ed3f2cd0888a (summary).
- **Not reachable:** https://par.nsf.gov/servlets/purl/10573375 returned a binary PDF that could not be decoded. https://arxiv.org/abs/2506.08671 is a different paper (see above). The NTU repository redirected to a signed CDN URL that returned 403.
- **Mechanism (from abstract):** Disco indexes all keys across all sorted runs of an LSM-tree, so a lookup does not visit every run. It extends REMIX's multi-run index with compact key representations, which reduce key comparisons, cache misses and I/Os. The authors guarantee that point queries and seeks issue at most one I/O to the underlying runs. Because the representations are compact, persisting the index is cheap. The authors argue a Disco-indexed LSM can use a write-efficient compaction policy without giving up read performance.
- **Memory per key:** Not read.
- **Throughput vs RocksDB:** The abstract's only number is "up to 220% improvement in point and range query performance over RocksDB, while maintaining efficient writes." No baseline configuration or absolute numbers were read.
- **Workloads / testbed:** Not read.
- **[analysis] Zeta relevance:** Relevant to Zeta's LSM read path, since a whole-tree index could cut the run-by-run search cost that a leveled LSM pays for point reads. The one-I/O claim and memory per key decide whether it fits a NVMe-based design. The headline 220% figure is unverified against a stated testbed and should not be used until the full text is read.

---

### 3. AWUPF Rediscovered: Atomic Writes to Unleash Pivotal Fault-Tolerance in SSDs

- **Authors / venue / year:** Jiyune Jeon, Jongseok Kim, Sam H. Noh, Euiseong Seo. USENIX FAST '25, pp. 441-448. Year 2025.
- **URLs fetched:** https://www.usenix.org/conference/fast25/presentation/jeon (abstract). The PDF https://www.usenix.org/system/files/fast25-jeon.pdf returned binary content that could not be decoded.
- **Mechanism:** The abstract says SSDs make single flash-page writes atomic under power failure, which NVMe calls Atomic Write Unit Power Fail (AWUPF), and that hosts rarely use it. The paper designs a crash-consistency scheme for log-structured RAID (Log-RAID) in Poseidon OS. Mapping updates that fit within the AWUPF limit are written directly, with no journal. Larger updates still go through conventional journaling, and the paper handles ordering between the two paths.
- **Typical AWUPF sizes:** The abstract says "several to tens of KBs." **[unverified]** The search snippet gave the same range. No specific drive models or values were read.
- **Detection:** Not stated in anything I read. The NVMe identify fields used are not named.
- **Measured gains:** "Up to 3.6x improvement in random write performance" on Poseidon OS (abstract). Compared baseline and workloads not read.
- **Testbed:** Not read. The PDF outline lists "Evaluation Environment" and "Comprehensive Workloads"; the cited tools include fio. Drives and file system are not confirmed.
- **Related, unverified:** Search snippets point to a 2025 to 2026 Linux NVMe mailing-list debate about AWUPF being unreliable as advertised and a proposal to rely on NAWUPF instead. **[unverified]** I did not read these threads.
- **[analysis] Zeta relevance:** Zeta's Raft log already writes to direct, pre-zeroed segments (commit ea6bb62). AWUPF could let small metadata updates skip a journal, but the Linux debate suggests the advertised value may not be reliable. Detection and per-drive values need to be measured on the actual NVMe drives before any design relies on it.

---

### 4. ArceKV (arXiv 2508.03565)

- **Authors / venue / year:** Junfeng Liu, Haoxuan Xie, Siqiang Luo (NTU). arXiv cs.DB, submitted 2025-08-05, revised 2026-01-28. A search snippet says it was published in PVLDB 19(5), 2026; https://www.vldb.org/pvldb/vol19/p958-liu.pdf was seen in a search result but not fetched.
- **URLs fetched:** https://arxiv.org/html/2508.03565v1 (full text, first 100k of 129k characters).
- **Mechanism:** ElasticLSM drops the fixed size ratios, level capacities and sorted-run counts of a standard LSM. Compaction is allowed at any time over any runs, in three patterns: intra-level, adjacent-level, and multilevel (under 8 levels). Write stalls are triggered only when total sorted runs exceed a threshold c, at stall rate k, independent of compaction. Arce scores each candidate compaction as M times the long-term read benefit minus the short-term cost (read slowdown during compaction plus stall penalty), and picks the best. A simulation search chooses (M, c, k) and reruns when the workload shifts by more than d = 0.1. The authors claim the greedy choice is within a factor 2 of optimal average cost, and note that the optimal action sequence is NP-hard.
- **Numbers (as reported by the authors):**
  - Workload I normalized average throughput: ArceKV 2.92x; 1-Leveling 1.45x; Leveling 1.19x; Tiering 1.03x; LazyLeveling 1.00x; Moose 1.40x; Ruskey 1.07x. Peak sub-workload 10.60x.
  - Workload II: ArceKV 2.17x; 1-Leveling 1.53x; Leveling 1.51x; Tiering 1.00x; LazyLeveling 1.37x; Moose 1.53x; Ruskey 1.42x.
  - YCSB A/B/C/D/E/F: 4.18x, 2.26x, 2.34x, 1.89x, 5.47x, 4.21x vs best baseline per workload.
  - Abstract: "around 3x" on dynamic workloads. Section 1: up to nearly 3x over RocksDB.
  - Industrial stores: over 10x vs Cassandra and WiredTiger, about 3x vs Pebble.
  - Space amplification about 0.05 higher than Leveling. Adapts within about 20M operations. Background overhead about 2% (simulation) and under 1% (decisions).
- **Testbed:** Intel i9-13900K; 128 GB RAM (store capped at 75 GiB); 1 TB NVMe, ext4; Ubuntu 22.04; ArceKV built on RocksDB; baselines on the Moose codebase except Ruskey. Preload 40 GiB (about 40M entries), 24-byte keys, 1000-byte values, 2 MB write buffer, 10 bits per key Bloom filters.
- **Not stated:** YCSB operation counts; number of repetitions or variance; the denominator of "normalized"; whether the 4-level setting applies to all baselines.
- **[analysis] Zeta relevance:** The compaction-policy result matters only if Zeta stays an LSM. Its gains are measured against baselines that are mostly LSM policies, on a single machine, with a single-node RocksDB base. Zeta's leveled LSM is the policy it would be compared with. The workload-adaptive scoring is a candidate to prototype, but the numbers should not be carried over without a Zeta benchmark.

---

### 5. Are Joins over LSM-trees Ready? Take RocksDB as an Example

- **Authors / venue / year:** Weiping Yu, Fan Wang, Xuwei Zhang, Siqiang Luo. PVLDB 18 (2025). The volume-18 PDF https://www.vldb.org/pvldb/vol18/p1077-luo.pdf appeared in search results; I did not fetch it. Year 2025 is **[unverified]** from volume number.
- **URLs fetched:** https://arxiv.org/html/2501.16759v3 (first 100k of 130k characters; the remainder was the reference list).
- **Mechanism / study design:** A benchmark of 29 join methods over RocksDB. Join algorithms: indexed nested loop (INLJ), sort-merge (SJ), hash join (HJ). Secondary index types: eager, lazy, composite. Consistency: synchronous or validation. Covering vs non-covering indexes. The paper adds a cost analysis.
- **Eager vs lazy vs composite:**
  - User dataset, 32 joins: Eager with Synchronous 390 s; Composite 630 s; Lazy 570 s. Eager is 38% and 32% lower.
  - Eager is preferred when joins happen more than twice per 10M updates. Its build cost is high on skewed data: Movie build about 7000 s at 2048-byte entries; at skew 0.7, Eager build 767 s (Synchronous) and 172 s (Validation), vs under 25 s for other methods.
  - Lazy: better updates, slower lookups (theoretical); no separate number beyond the User comparison.
  - Composite with INLJ beat Eager on User when joins are fewer than once per 10M updates. The paper says it is a sound choice on skewed data, but extra space and compaction cost hurt when join attributes are heavily duplicated.
- **Covering vs non-covering:** Covering stores non-join attributes in the index value (faster lookup, bigger entries, costlier updates), and pairs with Synchronous. Non-covering stores only keys and pairs with Validation. Validation beat Synchronous for entries over 512 bytes on Face. No direct numeric covering-vs-non-covering comparison was in the text I read.
- **Join algorithm numbers:** Face, 32 to 4096 bytes: HJ latency up sixfold, INLJ up about 50%. Movie at 4096 bytes: INLJ beat SJ and HJ by about 70%. SJ with dual indexes was up to 8x faster than INLJ-P in one scenario, but about 5x slower than HJ-P at join frequency 1.
- **Testbed:** Intel Xeon Gold 6326; 256 GB DDR4; 1 TB NVMe, ext4; Ubuntu 20.04.4. RocksDB block size 4096, write buffer 16 MB, size ratio 5, no block cache, 10 bits per key Bloom. Default dataset 10M entries of 64 bytes. Datasets: Movie, User, Face, Wiki, Unif, Zipf. Up to 16 threads. RocksDB version not stated.
- **[analysis] Zeta relevance:** Zeta's non-unique index (key = index key + primary key, empty value) is the non-covering, validation-style shape. The results suggest a covering or value-carrying design would be costlier on updates, and that the eager build cost on skewed keys matters for backfill. The paper's testbed matches Zeta's NVMe-class hardware, so the numbers transfer better than most. Zeta's MVCC history (30 s) would add version checks that the paper does not model.

---

### Papers not found

- None of the five is missing. For B-Trees Are Back and Disco, the full text could not be reached (see above).

Update (2026-12-21): the owner supplied the full text of "B-Trees Are Back". It is summarised in `b-tree-node-layouts.md`, which supersedes the unverified entry above.
