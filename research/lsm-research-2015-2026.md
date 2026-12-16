# LSM research 2015 to 2026: what Zeta can learn from it

Research note for Zeta (Raft-replicated KV database in Rust; own LSM, no engine WAL, BTreeMap memtable, 4 KiB blocks, in-memory index and bloom filter, leveled compaction ratio 10 with L1 = 4 memtables, one compaction at a time; goal: deterministic pacing so compaction never stalls writers, SPEC §5). Date: 2026-12-17.

## Method and confidence

I could read abstracts, project pages and search summaries; most PDFs were not decodable by my tools. So **numbers are from abstracts and summaries, not from my reading of figures**, and exact settings (hardware, value sizes, durability) are often missing. Everything not tied to a link, or only to a search-result excerpt, is **[unverified]**. Reasoning is **[analysis]**. Sources:

- Monkey (SIGMOD 2017) and Dostoevsky (SIGMOD 2018), Dayan and Idreos: https://cs-people.bu.edu/mathan/publications/sigmod17-dayan.pdf, https://scholar.harvard.edu/files/stratos/files/dostoevskykv.pdf (search excerpts only).
- Spooky (VLDB 2022): https://www.vldb.org/pvldb/vol15/p3071-dayan.pdf (abstract only).
- SILK (ATC 2019): https://www.usenix.org/conference/atc19/presentation/balmau (abstract).
- ADOC (FAST 2023): https://www.usenix.org/conference/fast23/presentation/yu (abstract and search summaries).
- Bourbon (OSDI 2020): https://www.usenix.org/conference/osdi20/presentation/dai (abstract).
- SHaMBa, "LSM-Tree Under (Memory) Pressure" (ADMS 2022): https://disc.bu.edu/papers/adms22-mun (abstract). Note the authors are Mun, Zhu, Raman, Athanassoulis (Boston University), not the Harvard group.
- vLSM (arXiv 2407.15581): fetched, summary read: https://arxiv.org/html/2407.15581v1.
- DiaLSM (arXiv 2609.14370): abstract only. "Rabbit", "Compaction Size and Tail Latency in LSM-based Key-Value Stores" (ACM DOI 10.1145/3805687.3806260): search excerpt only. KVACCEL (IPDPS 2025), CaaS-LSM (SIGMOD 2024), EcoTune (SIGMOD 2025): search excerpts only.
- Related notes: `splinterdb.md`, `pebblesdb.md`, `tidehunter.md`, `rocksdb.md`.

## 0. Map of the ideas

```
 problem                      idea (system)                              where in the LSM
 --------------------------   ----------------------------------------   ------------------------
 lookups touch many runs      per-level bloom budgets (Monkey)           filter sizing
 write amp of leveling        lazy leveling, Fluid LSM (Dostoevsky)      compaction policy
 file granularity tradeoff    Spooky: equal-size last-level files        compaction granularity
 stalls from interference     IO scheduler: flush > L0 > deep (SILK)     scheduling
 stalls from dataflow         auto-tune threads/batch (ADOC)             tuning (critiqued)
 tail latency from chains     small L0 files, no L0 tiering,             L0/L1 structure
                              big L1->L2 ratio (vLSM)
 whole pipeline stalls        shard the LSM (DiaLSM, 2026)               architecture
 index lookup cost            learned models per file (Bourbon)          read path
 filters outgrow RAM          BF skipping policy (SHaMBa)                memory
 big values                   key-value separation (WiscKey, Tidehunter) layout
```

## 1. Monkey and Dostoevsky (Harvard DASlab)

1. **Monkey.** Worst-case point lookup cost is proportional to the sum of false positive rates across all levels. A uniform bits-per-key allocation is therefore wrong: giving smaller levels more bits per key (lower FPR) and the largest level fewer minimises that sum for the same total memory. The journal version reports lookup latency reductions of 50 to 80% depending on data size (search excerpt of TODS 2018, https://cs-people.bu.edu/mathan/publications/tods18-dayan.pdf). Workload: zero-result lookups at scale; the gain grows with number of levels. **[unverified]** details.
2. **Dostoevsky / lazy leveling.** Remove merging from all levels except the largest: smaller levels are tiered (several runs each), the last level leveled (one run). The paper claims it improves update cost while keeping the same bounds for point lookups, long range lookups and space amplification (https://stratos.seas.harvard.edu/resource/dostoyevskipdf, abstract excerpt). Fluid LSM-tree generalises policy per level with two parameters. I could not retrieve a measured write-cost figure.
3. **Wacky Continuum / LSM-Bush** (the same group): further parametrised designs; not reviewed.

**[analysis]** In Zeta, with 1 M keys and ratio 10 there are only about 3 levels, so the Monkey gain is small in lookup count; it matters in memory use. The filter is in memory, so it also lowers resident memory at large key counts. Per-level bits is a configuration derived from level number, not a user knob. Lazy leveling would lower write amplification and lessen the bursts of compaction I/O at the cost of more runs per upper level to probe; Zeta's measured gap to RocksDB is in worst-case write latency (44 to 80 ms vs 40 to 44), not throughput, so tail behaviour should drive the decision.

## 2. Spooky (VLDB 2022)

Partitions the largest level into equal-sized files and partitions some of the next-largest levels using the same boundaries, so a compaction merges the pieces that overlap, in a granularity that does not blow up. Claim: more than 2x lower space amplification than full merge, and more than 2x lower write amplification than partial merge, at the same time (abstract, https://www.vldb.org/pvldb/vol15/p3071-dayan.pdf); lower write amplification also improves read and write throughput. Evaluated by the authors on their own prototype **[unverified]**.

**[analysis]** Zeta's picker compacts one run at a time, round-robin, and cuts output at a memtable size: that is partial merge. Spooky targets large datasets with many files in the last level; at Zeta's 1 GB scale there are few files and the effect should be small. Revisit when datasets reach hundreds of GB per node.

## 3. Scheduling and write stalls

1. **SILK** (ATC 2019, best paper): attributes tail latency to interference between client writes, flushes and compactions. Three techniques: opportunistically give internal operations more bandwidth when client load is low; prioritise flushes and low-level compactions; preempt (pause) higher-level compactions. Built on RocksDB. Claims up to two orders of magnitude lower 99th percentile latency than RocksDB and TRIAD on a Nutanix production workload and synthetic benchmarks, without significant loss elsewhere (https://www.usenix.org/conference/atc19/presentation/balmau). Its slides claim three orders for the production workload; use the paper's number. **[unverified]** workload specifics. Spikes up to 1 s reported in the production workload.
2. **ADOC** (FAST 2023): treats stalls as data overflow between memtable, L0 and pending compaction bytes and adjusts the number of threads and batch size automatically. Claims up to 66% higher throughput than manually tuned SILK on a write-heavy synthetic workload (SILK needed over 20% more DRAM), and up to 87.9% shorter write stalls / up to 322.8% better throughput than auto-tuned RocksDB (the 322.8% is a secondary-source number, **[unverified]**). Critiques: DiaLSM (2026) says the decoupled heuristics create a balloon effect, curing one stall type while worsening another; arXiv 2410.21760 reports ADOC loses 47% throughput while slowdown is active, versus 34% for RocksDB.
3. **vLSM** (arXiv 2024; I read the summary): tail latency comes from "compaction chains", dependent compactions from L0 down to the last level; the chain's length (levels) and width (bytes per level) set the stall. RocksDB's L0 tiering makes chains wide (about 2 GB per level). vLSM uses 8 MB files, drops L0 tiering (L0 is a FIFO of files, each compacted alone into L1), uses a larger growth factor (up to 32) between L1 and L2, and variable-size files in L1 ("vSSTs") to bound overlap. Hardware: 2x Xeon E5-2630, 256 GB, one 970 EVO Plus SSD, 200 B values, YCSB load A of 350 M keys, open-loop tail latency up to 95% of sustainable load. Results: P99 write latency up to 4.8x lower (Run A) and 5.2x (Load A); P99 read latency up to 12.5x lower (vs a RocksDB tuned for I/O); chain width up to 320x smaller; I/O amplification equal or slightly better than RocksDB; CPU efficiency up to 4% worse; at 4 MB files I/O amplification rises 20%, and at 2 MB throughput falls fivefold. Single server, academic baseline.
4. **DiaLSM** (2026): argues a single write-flush-compaction pipeline cannot be stall-free (queueing model) and splits the LSM into shards with dynamic redirection; built on RocksDB; claims up to 2.4x throughput and 94% fewer stalls than ADOC and sub-compaction baselines. Abstract only.
5. Others, from search excerpts only, all **[unverified]**: Rabbit (changes compaction granularity; "subsecond write stalls" without more write amplification than default leveled), KVACCEL (use idle device bandwidth during stalls; P99 down 30%/20%), CaaS-LSM (offload compaction; P99 down 19%, stalls down 49%), EcoTune (SIGMOD 2025: queueing from compaction dominates tail latency even at low arrival rates).

**[analysis]** The common finding: tail latency is a queueing effect from compaction chains and bandwidth sharing, not from average write amplification. Zeta's design (pace compaction deterministically in proportion to writes, SPEC §5) is the strongest of these approaches in principle, since it avoids reactive tuning. The concrete lessons are about the shape of the work: keep L0-to-L1 jobs small (vLSM), give flush and L0 compaction priority and make deep compactions preemptible (SILK), and size levels so a single step has a bounded width. Zeta's "L1 = 4 memtables, one run at a time, output cut at a memtable size" is already close to vLSM; the remaining differences are the L1 to L2 ratio and the overlap bound.

## 4. Learned indexes and memory pressure

- **Bourbon** (OSDI 2020): learns piecewise linear models per immutable SSTable and decides with a cost-benefit analyser when learning pays. 1.23x to 1.78x faster lookups than state-of-the-art LSMs on synthetic and real data (abstract). It replaces the in-file index search; gains disappear when the whole index is cached and the cost is dominated by the block read or the filter.
- **SHaMBa** (ADMS 2022): when bloom filters do not fit in memory, skipping filters that are unlikely to help gives the same average I/Os with one third of the memory (abstract).

**[analysis]** Zeta keeps block index and bloom filter in memory, and its gets already beat RocksDB (405-434 k vs 373-383 k). Learned indexes would save memory, not time; not worth the complexity (and a model-build step per file runs counter to the simplicity principle). SHaMBa is relevant only if Zeta ever tiers filters out of memory.

## 5. Benchmarks and how to compare

Published numbers above are from many hardware and baseline settings and cannot be compared with each other or with Zeta's 2-CPU container numbers. For an own measurement, the useful experiment is to reproduce vLSM and SILK ideas inside Zeta's own engine, not to run those prototypes: vLSM and SILK are RocksDB forks (C++); no maintained Rust crate exists for any of them **[unverified]**. Fair methodology: open-loop load at fixed fractions of sustainable throughput, reporting P99, P99.9 and the maximum, with the Raft apply path included, as vLSM does.

## 6. What Zeta should take (ranked)

1. **Bound the width of any single compaction step (vLSM idea), keeping file size at or below one memtable and L0 files compacted one at a time; consider a larger L1-to-L2 ratio.** Evidence: P99 write latency up to 4.8x lower, chain width up to 320x smaller. Effect: lower worst-case latency (Zeta's weak point: 44 to 80 ms worst write latency); slight CPU cost. Effort low to medium; no format change. Best match with the present design; test in the simulator and on the 1 M key benchmark.
2. **Flush and L0 compaction first, deep compaction preemptible at file or block boundaries (SILK).** Evidence: up to two orders of magnitude P99 reduction versus RocksDB/TRIAD. Effect: tail latency. Effort medium; no format change; deterministic scheduling makes it simpler to implement and test than in RocksDB. Zeta's three background threads need a clear priority order and an I/O budget.
3. **Per-level bloom budgets (Monkey).** Evidence: lookup latency down 50 to 80% in the authors' tests; small at three levels. Effect: memory and false-positive reads. Effort low. Probably no format change if the filter header records bits per key; check. Low priority until key counts reach the hundreds of millions.
4. **Lazy leveling for the upper levels.** Evidence: Dostoevsky claims better update cost at the same lookup and space bounds. Effect: write amplification and I/O smoothness at some read cost. Effort medium; only after item 1 and the pacing work are measured. Needs a simulation test of space bounds.
5. **Key-value separation for large values** (see `tidehunter.md`). Format change; defer until write amplification is shown to bind.

## 7. What Zeta should not take
- Reactive auto-tuners (ADOC): critiqued as heuristic and unstable; Zeta's deterministic pacing is the better answer, and a tuner would add knobs (R-K8S-4).
- Learned indexes (Bourbon): memory-only benefit for Zeta, high complexity.
- Sharding the LSM inside a node (DiaLSM): interesting, but Zeta already has per-range structure; check how ranges map to engines before adopting. **[analysis]**
- Offloaded compaction (CaaS-LSM, GPU, eBPF): outside the Kubernetes zero-config single-binary goal.
- Guards and fragmented LSM: see `pebblesdb.md`.

## 8. Verdict on adopting outright
None of these is a product Zeta could adopt. They are policies and parameters implementable inside Zeta's own engine, where deterministic scheduling and the simulator are an advantage over the RocksDB forks the papers use. Treat figures as direction, not as promises: the gains were measured on 2017 to 2024 RocksDB baselines at NVMe speeds with 100 to 240 byte values.
