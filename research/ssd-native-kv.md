# SSD-native key-value designs: what Zeta can learn from them

Research note for Zeta (a distributed key-value database in Rust; Raft-replicated nodes whose state machine is Zeta's own LSM, with the Raft log as the only WAL). Group: KVell and KVell+, TreeLine, PinK and Samsung KV-SSDs, ZNS SSDs with ZenFS, io_uring engines, and persistent-memory designs (FlatStore, Viper, ChameleonDB). Date: 2026-12-17.

## Method and confidence

I could not extract text from PDFs here, so most facts come from author slides, project pages and search-engine summaries of the papers. Sources: KVell authors' slides (https://sigops.org/s/conferences/sosp/2019/slides/lepers.pdf, seen through a search summary), the KVell repository (https://github.com/BLepers/KVell), TreeLine's project page (https://dsg.csail.mit.edu/projects/treeline/) and VLDB paper (https://www.vldb.org/pvldb/vol16/p99-yu.pdf, summary only), KVell+ (https://www.usenix.org/conference/osdi20/presentation/lepers), PinK (https://usenix.org/conference/atc20/presentation/im), ZNS (https://www.usenix.org/conference/atc21/presentation/bjorling), Viper (https://hpi.de/oldsite/fileadmin/user_upload/fachgebiete/rabl/publications/2021/viper_vldb21.pdf), ChameleonDB (https://par.nsf.gov/biblio/10296306-chameleondb-key-value-store-optane-persistent-memory), Dash (read in full as HTML, see `hash-kv-designs.md`). A later independent comparison that includes KVell is the FlexDB paper (https://arxiv.org/pdf/2011.01024, summary only). Zeta facts come from reading `crates/zeta-core/src/vfs.rs`, `lsm/run.rs` and ARCHITECTURE.md §3.5. Items from memory are marked **[unverified]**, own reasoning **[analysis]**. I ran nothing.

## 0. Overview

```
 KVell (SOSP 2019)                          TreeLine (VLDB 2023)
  worker per core, shared-nothing            record cache (memory) --batched--> pages
   +-> in-memory index (B-tree), all keys    pages in groups, group = contiguous extent,
   +-> slab files per item size, UNSORTED    placed by linear models; index = group bounds
   +-> own page cache, batched async I/O     update in place; reorganise by insert forecast
   +-> update in place, no commit log, no
       compaction; recovery = scan slabs      ZNS + ZenFS: zones, append-only, host GC
                                              KV-SSD / PinK: key-value interface in device
 Persistent memory (Optane, discontinued): DRAM index + PM log/pages
   FlatStore (per-core log, horizontal batching)  Viper (DRAM hash index, PM pages)
   ChameleonDB (sharded hash-LSM in PM)
```

Common thesis: on NVMe, random 4 KiB I/O is cheap, so an LSM's sorting and compaction (write amplification 10x to 30x, stalls) is no longer needed to get bandwidth. The price: memory for an index, weaker scans, harder crash consistency.

## 1. KVell (Lepers, Balmau, Gupta, Zwaenepoel, SOSP 2019) and KVell+

1. **Design.** One worker thread per core, shared-nothing; keys are partitioned between workers. Each worker keeps its whole index in memory (B-tree; the repository also has ART, rax and red-black tree options, inferred from file names) mapping key to (slab, slot); values live unsorted in slab files, one slab per item size class (so an update rewrites in place, no sorting, no compaction, no garbage); a worker runs its own page cache and batches asynchronous I/O to keep the device queue full. No commit log: a write returns once the in-place write completes, and recovery scans the slabs, using a per-item timestamp (details from memory, **[unverified]**).
2. **Results, authors' slides**: 4 cores, 32 GB RAM, Optane 905P, YCSB with 1 KB items and 100 M items (100 GB), compared with RocksDB, PebblesDB, TokuMX and WiredTiger: much faster than RocksDB on everything except scan-heavy workloads (RocksDB's own scan rate was only 1.8 K scans/s in the quoted workload); recovery of a 100 GB database in 6.6 s, against 18 s for RocksDB and 24 s for WiredTiger (slides, via search summary). Exact ops/s not obtained. Tail latency was a stated advantage (no compaction stalls) **[unverified]**.
3. **Independent view**: the FlexDB paper reports KVell beating RocksDB by over 2x on sequential load but showing significantly degraded throughput with Zipfian update-heavy workloads (summary of https://arxiv.org/pdf/2011.01024).
4. **Limits stated by the authors**: the whole index must fit in RAM, and scans of small items are suboptimal.
5. **KVell+ (OSDI 2020)**: an extension giving snapshot isolation without keeping snapshots, via "Online Commutative Processing" (analytical range scans commute, so they can be processed in any order instead of against a frozen version), which avoids version space amplification and garbage collection spikes.
6. **Code**: MIT licence, about 3 commits listed on the page, 293 stars; targets Ubuntu on AWS i3.metal and needs clang and optionally gperftools. Fine as a research artefact, not a dependency. The I/O engine file suggests Linux AIO **[unverified]**.

**[analysis] Fit with Zeta.**
- Atomic batches: KVell has no multi-key atomicity; Zeta commits batches. With the Raft log as WAL, replaying from the durable tag after a crash would make in-place batch application idempotent, but only if each batch is either re-applied whole or the index/page state tolerates a partial earlier application. The engine tag would then mean "everything up to here is applied and durable", which needs a checkpoint barrier (fsync of the slabs) and so reintroduces a flush stall (the failure mode in `lmdb-mdbx.md` and E-0037).
- Snapshots: Zeta needs consistent multi-page scans at a timestamp (R-CONS-2) and MVCC history for read modes. KVell keeps one version; KVell+ avoids versions only for commutative analytics, not for transactional reads.
- Memory per key: all keys in RAM is the opposite of an LSM whose block index is about 1 entry per 4 KiB. For 1 KiB values and 24-byte keys an in-memory B-tree costs a few tens of bytes per key **[unverified; paper reports roughly this order]**, so about 2% to 4% of data size, which is acceptable at 1 KiB values but not for 100-byte values (20% to 40%).
- Ordered scans are Zeta's differentiator (composite-key ranges, SPEC key model); an unsorted on-disk layout pays one random read per record in a scan.
- What does transfer: shared-nothing per-core workers (a good fit for a deterministic simulator; see MICA in `hash-kv-designs.md`), batched I/O at a bounded queue depth, and the principle that recovery cost should be bounded by disk speed, not by log length.

## 2. TreeLine (Yu et al., VLDB 2022/23)

Update-in-place store for NVMe, from MIT. Premise from the project page: modern drives handle random I/O well enough that LSM trade-offs no longer pay.

1. **Record cache**: all writes go to an in-memory record cache; hot records stay in memory longer, and writes aimed at the same page are batched, amortising the page update.
2. **Page grouping with linear models**: consecutive-key pages are placed contiguously in a group so a scan becomes one long read; the in-memory index holds only group boundaries, not one entry per page. The model is a space-saving and layout tool.
3. **Insert forecasting**: tracks insert trends across the key space and reserves free space in pages where inserts are expected, reducing page reorganisation.
4. Reported (authors; YCSB, 1024-byte records): 2.20x RocksDB and 2.07x LeanStore on average on point workloads, up to 10.95x and 7.52x; 2.50x and 2.80x on uniform scan-heavy workloads with 16 threads (page and search summary). A poster reports 1.62x for 64-byte and 2.99x for 1024-byte records (hard to reconcile; check before use). Target regime: larger-than-memory, read-heavy or skewed write-heavy. A master's thesis version gives slightly different figures; the paper's are authoritative.
5. **Fit with Zeta [analysis]**: TreeLine still needs a log for durability of the record cache, and Zeta has one (the Raft log), as in `lmdb-mdbx.md` and `leanstore-umbra.md`. The write absorption via a record cache is what the LSM memtable does; TreeLine adds a better flush target (a page group is updated in place, instead of merging the record into a sorted run and rewriting it again at every level). The comparison point in Zeta's benchmark (1 GB data in a 2 GiB container) is fully cached, so it cannot show either design's advantage. A fair test needs data about 5x memory on real NVMe with fsync. TreeLine inherits a B-tree's costs: page-sized write units, fragmentation (free space reserved by forecasting is space amplification), and the checkpoint-stall problem unless its flush is incremental. No evidence on tail latency under durable commits.
6. Code: research prototype (C++, MIT lab) **[unverified: repository and licence not checked]**.

## 3. KV-SSDs, PinK and Samsung

1. **Samsung KV-SSD** exposes a key-value interface and runs a hash-based index inside the controller (the PM983 KV prototype). PinK (Im et al., ATC 2020, best paper) argues for an LSM-tree inside the device with hardware comparators on the NAND path so merges are cheap and the number of levels bounds tail latency. Results reported: 99th percentile latency down 73% against the hash-based KV-SSD, average read latency down 42%, throughput up 37% (YCSB); against LightStore, 22% lower p99, 22% lower average read latency and 44% higher throughput. Prototype on an FPGA board (ZCU102); the baseline's internals (hash function) were not visible to the authors. Source: https://usenix.org/conference/atc20/presentation/im (via search summary).
2. **[unverified]** The NVMe Key Value command set was standardised, but I could not confirm any hyperscaler offering KV-SSDs, and I recall Samsung ending the product line.
3. **[analysis]** Not an option for Zeta. A Kubernetes product must run on commodity cloud and on-prem NVMe or network block storage; there is no KV-SSD to target, and putting the engine's index in a black-box device breaks the deterministic simulator and Zeta's checksums and fault-injection story. The only portable lesson is PinK's: tail latency is bounded by the number of levels or probes (leveled structures and fixed-depth indexes), which supports Zeta's emphasis on a bounded L0 and bounded run count.

## 4. ZNS SSDs and ZenFS

1. **Zoned Namespace SSDs** expose zones that must be written sequentially and reset as a unit, so the drive needs no in-device garbage collection and little over-provisioning. Bjørling et al. (ATC 2021): RocksDB with ZenFS (a zone-aware file system backend, in the RocksDB tree under `plugin/zenfs`) reached up to 2x the throughput of RocksDB on file systems over block-interface SSDs; raw concurrent writes up to 2.7x; RocksDB on f2fs over ZNS had at least 2x to 4x lower p99.9 random read latency than on a conventional SSD (via search summary). The mechanism is the absence of in-device GC (a conventional drive's throughput drops once GC starts; 28% over-provisioning gives a higher steady state than 7%).
2. Later critique: a VLDB paper and the SilentZNS arXiv paper (https://arxiv.org/pdf/2511.04687) argue ZNS designs can increase device-level write amplification, wear and interference, and report space amplification of about 1.5 (at 10% fill) to 2.6 (at 90%) for RocksDB on ZenFS (search summary). The host must do its own GC, which is the LSM's compaction aligned to zones (lifetime hints).
3. **[analysis] Fit with Zeta**: ZNS drives are not available in the major cloud block-storage or local-NVMe offerings I know of **[unverified]**, so a Kubernetes-first product cannot assume them. The portable lesson is data placement: write each run (an SSTable-like file) sequentially in large chunks and delete whole files, so the drive's own GC works on whole erase blocks. Zeta already does this (1 MiB chunks, sync every 8 MiB, E-0049 in ARCHITECTURE §3.5); the further step is segregating files by expected lifetime (L0 and small merges die quickly, bottom-level runs live long), which is cheap, and is what NVMe Flexible Data Placement (FDP) exposes **[unverified]**. Effect would show only on aged drives with a full device and sustained writes; not measurable in the current benchmark.

## 5. io_uring-based engines

1. Examples: TigerBeetle (io_uring only, see `tigerbeetle.md`, which also notes its Docker runs needed `seccomp=unconfined`), LeanStore/Umbra's NVMe-era I/O layer (io_uring with polling 5% to 8% faster than libaio, interrupt-driven io_uring about 2% slower, from `leanstore-umbra.md` §2.5), ScyllaDB and Seastar (their own AIO or io_uring reactor, per-core shared-nothing) **[unverified]**, Rust runtimes `glommio`, `monoio`, `tokio-uring` **[unverified: names, not examined]**. KVell used batched asynchronous I/O in its time.
2. **[analysis] Fit with Zeta**: today `Vfs`/`VfsFile` (`zeta-core/src/vfs.rs`) is a synchronous file interface with a simulated implementation. Zeta's reads on a cache miss are one blocking read of up to 64 blocks (readahead), compaction reads and flushes happen on separate threads. io_uring would let one thread keep many reads in flight (point-get misses across runs; per-level probes in parallel), cut syscall count and let flushes overlap without extra threads. To use it the `Vfs` needs a batched or completion-based read and write API, which the simulator must model (completions at random moments, as the replica simulation already does for Raft log writes). Risks: default Docker and some Kubernetes seccomp profiles block io_uring, and some managed Kubernetes offerings disable it **[unverified]**, so a fallback to the synchronous path is mandatory and the system must run without it (R-K8S-4: close to zero config). Not a format change.

## 6. Persistent-memory designs (briefly: Optane is gone)

Intel discontinued Optane persistent memory (announced 2022, **[unverified: from memory]**); CXL memory is the successor and has different persistence properties, so these papers are historical. Lessons only:

1. **FlatStore (ASPLOS 2020)**: per-core, compact log-structured persistent log with a volatile index, and "horizontal batching" where cores pool log flushes. I saw only the citation, details **[unverified]**.
2. **Viper (VLDB 2021, Benson et al.)**: volatile concurrent hash index in DRAM, persistent data in PM pages aligned to the device's 256-byte internal granularity; reports 4x to 18x faster inserts than other PM stores while fully persistent (search summary of the paper). Open source (https://github.com/hpides/viper, header-only C++).
3. **ChameleonDB (EuroSys 2021)**: sharded LSM-like hash index in PM with an absorbing write mode; 3.3x write throughput and about 60% lower read latency than a legacy LSM-based PM store and 6.4x CCEH write throughput (search summary).
4. Dash (see `hash-kv-designs.md`): fingerprints, optimistic locks, segment-wise growth, 57 ms recovery.
5. **[analysis]** The lesson that survives: keep a small volatile index over an append-only log (all three), and size writes to the device's native unit (256 B on Optane, 4 KiB atomic writes on NVMe, which Zeta's 4 KiB blocks respect).

## 7. Benchmarks

- Published: summarised above, all authors' own, on Optane, 100 GB data sets, 1 KiB items, 4 to 16 threads; none with Raft, fsync per commit, replication or fault injection; KVell's and TreeLine's wins are against RocksDB with its tuning unknown **[unverified]**. KVell (2019) and TreeLine used Optane or fast NVMe; today's cloud NVMe has a higher write cost per fsync. Nothing compares them with Zeta's engine.
- How Zeta could benchmark them: KVell is a C project (MIT, clang, AWS i3.metal assumed) and TreeLine a C++ research prototype; neither has a maintained Rust crate or Docker image. A fair test would build both in a Docker container on a Linux host with a real NVMe device mounted (not overlayfs), same data set of at least 5x memory (so I/O matters), 1 KiB values, durability on (fsync or O_DIRECT with FUA per batch, no WAL for the engine under test unless it needs one, in which case count its WAL), caches fixed to the same size, compression off, 16-byte hashed keys plus the composite-key variant, reporting p50, p99 and p99.9 as well as throughput. Because both lack Raft, compare engine-only (apply a pre-generated batch stream) against Zeta's engine in `zeta-core`, not the 3-node system.
- A cheaper internal experiment that answers the main question (does a B-tree flush target beat sorted-run merging on NVMe?) is the "engine trait behind a flag" experiment proposed in `leanstore-umbra.md`; I add nothing to it except TreeLine as the second candidate design to try.

## 8. What Zeta should take (ranked)

1. **Keep the LSM; make the non-LSM comparison an experiment, not a switch.** Evidence: TreeLine 2.2x RocksDB average (authors; 1 KiB, 16 threads, NVMe) and KVell's wins (Optane, no replication); Zeta's own benchmarks are cached and cannot tell. Expected effect, if it wins: less write amplification and fewer compaction stalls on large data sets. Effort: large; changes on-disk format and so needs approval; only after an aged-NVMe benchmark with data 5x memory shows compaction binding.
2. **io_uring as an optional `Vfs` backend** with batched reads for multi-run point gets and readahead, synchronous fallback, simulated completions. Evidence: LeanStore (5% to 8% over libaio), TigerBeetle, KVell. Expected effect: better get tail latency on cache misses at high concurrency; nothing in a cached run. Effort: medium to large; no format change; `unsafe` in the backend needs approval.
3. **Lifetime-aware file placement** (separate write streams or at least size and lifetime grouping for flush, small merges, bottom-level runs) and whole-file deletes. Evidence: ZNS/ZenFS design, lifetime hints. Effect: lower device GC on aged drives, lower p99 under sustained writes; unmeasurable in the current setup. Effort: small; no format change.
4. **Shared-nothing per-core workers** for the engine (KVell, MICA): only if the apply thread becomes the bottleneck; sketch and costs in `hash-kv-designs.md` section 7.5.
5. **Bounded recovery time as an explicit target**, as KVell reports (6.6 s for 100 GB): measure Zeta's restart time at 100 GB (replay from the durable tag plus manifest load) and add a test gate. Effort: small.

## 9. What Zeta should not take

- KV-SSD or any device-resident key-value interface; ZNS-only code paths; Optane-only designs (FlatStore, Viper, ChameleonDB, Dash).
- KVell's all-keys-in-memory index and unsorted layout (ordered composite-key scans are core product behaviour, and small-value data sets would blow the memory budget), or its lack of multi-key atomicity and MVCC.
- Learned page grouping now (see `learned-indexes.md`).

## 10. Adopting outright instead of Zeta's engine

- **KVell / KVell+**: no. Research code, C, all keys in memory, no atomic batches, no snapshot reads beyond KVell+'s special case, own I/O stack that bypasses an injectable interface, no Rust binding, MIT licence. Cannot run under the deterministic simulator without a rewrite.
- **TreeLine**: no. Prototype, C++, own WAL, own I/O, no simulator hook, no Rust support; licence not verified.
- **RocksDB on ZenFS**: not an engine change for Zeta's problem, and requires ZNS hardware.
- Rust storage engines in this space do not exist at production grade; the idea to take is design, not code.
