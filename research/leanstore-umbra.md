# LeanStore, vmcache and Umbra: what Zeta can learn from them

Research note for Zeta (Raft-replicated nodes whose state machine is Zeta's own LSM, with the fsynced Raft log as the only WAL). Date: 2026-12-17, extended 2026-12-21.

Method and confidence: I read the full text of five papers from the authors' own pages and extracted the numbers myself:

- LeanStore (Leis, Haubenschild, Kemper, Neumann, ICDE 2018): https://db.in.tum.de/~leis/papers/leanstore.pdf (cited LS18).
- Umbra (Neumann, Freitag, CIDR 2020): https://db.in.tum.de/~freitag/papers/p29-neumann-cidr20.pdf (cited UM20).
- "Rethinking Logging, Checkpoints, and Recovery for High-Performance Storage Engines" (Haubenschild, Sauer, Neumann, Leis, SIGMOD 2020): https://db.in.tum.de/~leis/papers/rethinkingLogging.pdf (cited LOG20).
- "Virtual-Memory Assisted Buffer Management" (vmcache, Leis, Alhomssi, Ziegler, Loeck, Dietrich, SIGMOD 2023): https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/vmcache.pdf (cited VM23).
- "What Modern NVMe Storage Can Do, And How To Exploit It" (Haas, Leis, PVLDB 16(9), 2023): https://www.vldb.org/pvldb/vol16/p2090-haas.pdf (cited NVMe23).
- The LeanStore repository README (license, status): https://github.com/leanstore/leanstore (cited REPO).

The PDFs were converted with a small script (no PDF tool is installed), so figures (charts) were not visible. Numbers below come from the text only. Where a number lives only in a plot I say so. I did not read the LeanStore source. Items marked **[unverified]** are from memory; **[analysis]** is my own reasoning. I ran nothing.

Zeta today, for orientation: LSM with no WAL of its own (the applied Raft index is the durable tag), BTreeMap memtable, 4 KiB blocks with CRC-32C, leveled compaction, background work on three threads, everything injected for the simulator.

## 0. Shape of the family

```mermaid
flowchart TD
  W["workers (one per core)"] -->|"optimistic latch coupling (version check, restart on conflict)"| BT["B+tree pages"]
  BT --- BP["buffer pool (frames, hot / cooling / free)"]
  SW["page access = swip (64-bit word): hot: pointer to frame, no hash table, cooling: pointer + FIFO entry, second chance, cold: page id on SSD, page fault"]
  BP -->|"eviction + dirty write (page providers, or tasks in workers, NVMe23)"| NV["NVMe23 I/O layer: user-space tasks, io_uring poll / SPDK, own RAID-0, 4 KiB pages"]
  BT --> WAL["per-worker WAL chunks (physiological, GSN-ordered, RFA)"]
  WAL -->|"stage"| LOG["SSD log"]
  CK["continuous checkpointer (one buffer-pool shard per WAL increment)"] -->|"pages in place"| BP
  VM["vmcache: same page table = OS page table (anonymous mmap + madvise / exmap), state array 8 B per page"]
  UM["Umbra: LeanStore swips + variable-size pages (size classes, one virtual region per class)"]
```

LeanStore is a research prototype: its README says so ("research prototype"), MIT licensed, C++ with CMake, needs libaio, liburing and TBB, with feature branches (`io`, `blob`, `latency`, `mvcc`, `btw`) beside master (REPO). Umbra is TUM's closed academic SQL system (the CIDR paper is the public description; its commercial form is CedarDB **[unverified]**). vmcache is a small C++ reference at https://github.com/viktorleis/vmcache (VM23).

## 1. Buffer manager: pointer swizzling and optimistic latches (LeanStore)

1.1 **Swips.** A reference to a child page is one 64-bit word. If the low bit is 0 it is the in-memory pointer to the frame ("swizzled"); if 1 it holds the page id on disk (UM20 Fig. 2 describes this, taken from LeanStore). There is no global hash table from page id to frame, so a hit costs a pointer dereference. The price: each page has exactly one parent that owns its swip, which restricts the data structures to trees (VM23 says this is a limitation: no graphs, and Umbra needs extra work for pages with several references).

1.2 **Cooling stage.** Instead of tracking recency per access (LRU list: a global write per hit), LeanStore picks random pages from the hot set and "unswizzles" them into a FIFO cooling queue. A page touched while cooling is swizzled back in; one that reaches the queue head is evicted. Hits on hot pages cost nothing but reading the swip. LS18 ablation, single-thread in-memory TPC-C (100 warehouses, 10-core Xeon E5-2687W v3): traditional baseline 30 k tx/s, with swizzling 48 k, with lean eviction 62 k, with optimistic latches 67 k. At 10 threads the same four steps give 18 k, 23 k, 109 k and 597 k tx/s: each of the three ideas is necessary, and a single global hash table, a single LRU list or ordinary latches each stops scaling (LS18 §V.B).

1.3 **Optimistic latches.** Readers read a page and then validate a version counter; writers take an exclusive latch and bump it. Readers write no shared memory, so inner pages stay in every core's cache. Reclamation of a page that a reader is still looking at is handled with epochs in LeanStore; vmcache shows it can be dropped entirely because an evicted page reads back as zeroes and the version check fails (VM23 §3.3).

1.4 **In-memory result.** TPC-C, 100 warehouses, 1 thread: LeanStore 67 k tx/s vs an in-memory B-tree 69 k, BerkeleyDB 10 k, WiredTiger 2.9 16 k. At 20 threads on a 10-core machine LeanStore reaches 597 k (12.6x speedup with hyperthreads) while BerkeleyDB peaks at 20 k at 5 threads and WiredTiger scales 8.8x (LS18 §V). These were run without logging, with 16 KiB pages, by the LeanStore authors (own benchmark, not neutral). On the 60-core NUMA box, 56.9x speedup with warehouse affinity, pre-faulted memory and NUMA-aware allocation (LS18 Table I).

1.5 **Out of memory (2018).** Single Intel P3700 SSD, direct I/O on the raw block device (they found ext4 a scalability bottleneck). LeanStore degrades gracefully as the working set exceeds RAM, and an SSD-bound plateau is reached (LS18 §VI; the exact plateau numbers are in plots I could not read).

## 2. What it takes to use NVMe (Haas and Leis, 2023)

This is the most useful paper for the "throughput per core on NVMe" question, because it measures a B-tree engine against RocksDB and WiredTiger on the same machine.

Hardware: AMD EPYC 7713 (64 cores, 128 threads), 512 GB DRAM, 8 Samsung PM1733 3.84 TB PCIe 4.0 SSDs (1.5 M random 4 KiB read IOPS each, 12.5 M measured for all eight), Linux 5.19, IOMMU off, SSDs blkdiscard-ed before each run. Workloads: TPC-C and random lookups (8 B keys, 120 B values), in the paper's own C++ drivers, **logging disabled and lowest isolation level for all three systems**, O_DIRECT, 4 KiB pages unless noted (NVMe23 §4.1).

| Result (NVMe23 §4.2) | LeanStore (new) | RocksDB 6.15.5 | WiredTiger 3.2.1 |
|---|---|---|---|
| TPC-C, 1000 warehouses (160 GB), 16 GB pool, tx/s | 1.07 M (64 threads, SPDK) | about 10 k | about 40 k (25 k with 32 KiB pages) |
| Random lookup, 160 GB, 16 GB pool, lookups/s | 13.2 M (10% were buffer hits) | 2.8 M (1024 threads) | 1.8 M (1.3 M with 32 KiB pages) |

Per core (analysis, dividing by the 64 threads used): TPC-C about 17 k tx/s per core for LeanStore vs about 0.16 k for RocksDB and 0.6 k for WiredTiger; lookups about 200 k/s per core vs about 44 k (RocksDB, but run with 1024 threads) and 28 k. This is a **disk-bound, logging-off** comparison and RocksDB was run with 4 KiB blocks and a 16 GB cache, not tuned by its authors; treat the RocksDB number as an upper bound on how much a motivated competitor can beat it by, not as RocksDB's best. Even so, the lookup gap of 4.7x at 8 SSDs is the right order of magnitude: an LSM needs several file probes per miss, a B-tree needs one leaf read once inner pages are cached.

Other facts worth keeping:

- The existing engines used only a fraction of the drives: the best system got 3.6 M lookups/s on hardware that does 12 M (a 3.5x gap), and 4.7x on TPC-C (NVMe23 §1).
- **4 KiB pages** are the sweet spot for flash: highest random-read IOPS and lowest latency; 512 B pages are worse because of the FTL; 16 KiB pages amplify I/O 4x for 100 B records (NVMe23 §2.2). TPC-C throughput doubled (about 250 k to over 500 k tx/s) just by going from 16 to 4 KiB pages in LeanStore (§4.3). WiredTiger's 32 to 4 KiB change raised TPC-C from 25 k to 40 k only.
- SSDs need about 1000 outstanding I/Os (over 100 per device) to be useful and 3000 to saturate eight; synchronous `pread` would need thousands of threads (§2.3, §2.6).
- CPU budget: 13 k cycles per I/O at 12 M IOPS on 64 cores, and half of it is consumed by the kernel for submitting and reaping I/O unless SPDK is used (§2.5). `io_uring` with polling was 5 to 8% faster than libaio; interrupt-driven `io_uring` was about 2% slower than libaio (§4.5).
- Design: user-space cooperative tasks (Boost fcontext, about 20 cycles per switch), eviction run by the workers themselves instead of background page providers, all-to-all I/O (every worker can submit to every SSD), own RAID-0, partitioned I/O stage. Removing thread oversubscription gave +16% (TPC-C) and +25% (lookups) (§4.3).
- Out-of-memory scaling (400 GB pool, 64 threads, SPDK): over 2 M tx/s in memory; 1.1 M tx/s at 4 TB (10x out of memory, 25 GB/s I/O at 56%/44% read/write); 400 k tx/s at 16 TB (40x) (§4.4).
- Eviction cost: about 14% of CPU (18% with SPDK) on out-of-memory TPC-C, I/O submission 16 to 19% with kernel libraries vs about 12% with SPDK (§4.6).
- **Latency (the weak spot for our questions).** Fig. 17 reports average and 99th percentile under a target rate with exponential arrivals; the text says random lookup latency is almost entirely I/O latency, and TPC-C latency is much higher because each transaction needs 3.5 synchronous reads and eviction writes 2.8 pages per transaction, which "contributes to higher tail latency for reads". The figure values were not extractable. No p99.9 or stall analysis is given, and the paper does not publish latency-vs-load for RocksDB (§4.7). **[analysis]** So the tail-latency claim for modern B-trees on NVMe is supported only for p99 under controlled load and for steady state.
- Caveat on SSD state: all runs are on freshly erased drives; the paper warns that full drives with sustained writes drop to the data sheet's 135 k random write IOPS per drive (§2.1, §4.1). Zeta's own measurements should be taken on aged drives.

## 3. vmcache and exmap (SIGMOD 2023)

3.1 **Idea.** Let the hardware page table do the page-id-to-pointer translation. The buffer pool is an anonymous mapping as large as the storage; page id `p` is virtual address `base + p*4096`. A state array holds 64 bits per page (8 bit state, 56 bit version): Evicted, Locked (exclusive), Locked shared (1 to 252 readers), Marked (clock candidate), Unlocked. Faults are served by `pread` into the address; eviction is `madvise(MADV_DONTNEED)` after writing dirty pages with libaio in batches of 64 (VM23 §3). The database keeps control of eviction and write-back (unlike plain `mmap`).

3.2 **Properties.** Page ids are plain offsets, so any page graph works (no single-parent restriction), any page size that is a multiple of 4 KiB works (no size classes), and a hot page access costs less than 8% over a raw memory read (full optimistic read incl. version check; a hash-table design is about 40% slower on a 128 GB range: 336 ns vs 236 ns; VM23 Table 2). DRAM overhead is about 16 bytes per 4 KiB of storage (page table 8 B plus state 8 B), i.e. 4 GB for a 1 TB SSD, about 20% of the flash price, reducible to 2 bits per page (§3.6).

3.3 **Linux limit and exmap.** Plain `madvise` eviction does not scale: 79% of CPU in TLB shootdowns, and alloc/free peaks at 1 to 1.5 M ops/s with 128 threads, one SSD's worth (§4.1). exmap, a loadable kernel module, batches frees, keeps per-thread free page lists, and reaches up to 301 M alloc+free ops/s, about 190x `madvise` (§5.5, §5.7).

3.4 **Results** (same EPYC 7713, one PM1733, 128 GB pool, 8 B keys and 120 B values, logging off): in memory about 90 M lookups/s and about 3 M TPC-C tx/s at 128 threads. Out of memory (data 1 TB, 10x pool): exmap raises lookups about 60% over plain vmcache, and both LeanStore and vmcache+exmap become I/O bound; WiredTiger and LMDB are "significantly slower" (WiredTiger because of 32 KiB pages, LMDB from kernel overhead and the single writer). Numbers for those are in plots (VM23 §5.2-5.3).

3.5 **Relevance.** exmap is a custom kernel module, so it is out for Kubernetes. Plain vmcache needs only `mmap`/`madvise`/`pread`. But a page-table-backed buffer pool cannot run under Zeta's simulator: memory access can fault into the kernel and block, and the failure and latency of such a fault cannot be injected (the same objection as to `mmap` in the RocksDB note). Only the **state-array locking protocol** (optimistic version check, clock marking, batch eviction of 64 pages) transfers, and would need a software translation table.

## 4. Logging, checkpoints and recovery (SIGMOD 2020)

This is the part that answers "how do they combine a WAL with checkpoints".

4.1 **Log**: one WAL chunk per worker (5 chunks of 20 MB each in the experiments), physiological records tagged with the page id, plus a **global sequence number (GSN)** per page and per log that gives a partial order: if two changes touch the same page the later has a larger GSN; independent changes are unordered. Chunks are staged to SSD by a background thread; the tail is placed on persistent memory (Optane, now discontinued) for low commit latency (LOG20 §3.1-3.2, §4).

4.2 **Remote flush avoidance (RFA).** At commit a transaction must flush only its own log, unless it read a page last modified by another log whose tail is not yet durable; then it flushes that one too. With 500 warehouses only 8.1% of transactions need a remote flush; with a single warehouse 92%. At Zipf theta 0 in a single-tuple update workload 4.8% do, and even at theta 1.25 performance stays above group commit (§4.1, §4.4). This is a per-core WAL design, which Zeta does not need: **Zeta already has one ordered log per node, produced by Raft.** Per-core logs exist to scale log writes past a single writer, and Zeta's log writer is a single thread doing group commit by design.

4.3 **Continuous checkpointing.** The buffer pool is split into S shards. Whenever 1/S of the configured WAL limit has been written, one shard is checkpointed (all its dirty pages are written), round-robin; the minimum "checkpointed up to GSN" over shards, bounded by the oldest active transaction, is the point to which the WAL can be truncated. With S = 10, a 20 GB WAL limit and a 50 GB pool, every 2 GB of log triggers the write of a 5 GB shard. No timer, no knob other than the WAL limit, and write bursts are spread out; S = 128 smooths further (§3.4). A page provisioner (eviction writes) works in the same flows: in steady state the dirty-page flow for eviction (1 GB/s) exceeds the checkpoint flow (280 MB/s) in the out-of-memory run (§4.2).

4.4 **Results** (24-core Xeon Gold 6212U, 192 GB DRAM, 768 GB Optane, one NVMe SSD, TPC-C 500 warehouses, 16 KiB pages, read uncommitted; LOG20 §4):

- Throughput: 41 k tx/s with one thread, 750 k with 24, peak 857 k with 40 threads (960 k with the first WAL stage in DRAM). Aether-style single log peaks at 180 k with 16 threads, classic ARIES at 123 k with 4. The in-memory SiloR style (no steal, no out-of-memory support) reaches 1.2 M.
- Cost of recovery machinery, step by step: 1.439 M tx/s with no logging, 1.110 M with WAL record creation (47 k to 59 k instructions per tx), 666 k with unrestricted remote flushes, 854 k with RFA, 850 k with checkpointing: **about 19 k instructions per tx** in total, against over 200 k in Shore.
- WAL bound validated: with a 100 GB limit the log reached the limit after 32 s and stayed there at 1.7 GB/s of WAL with over 1 GB/s of page writes; the SiloR style could not bound its log and ran out of memory after 66 s.
- Out of memory (40 GB pool, 500 warehouses): 300 k tx/s steady state while writing 2 GB/s (checkpoint 280 MB/s, page persisting 1 GB/s, WAL 650 MB/s) and reading 700 MB/s; Aether-style logging was a factor two lower.
- Latency at 100 k tx/s: delivery transaction median 83 us, p99 113 us without flushing other logs and 124 us with RFA; group commit (all logs) median 95 us; single-update YCSB median 2.8 us with RFA vs 7 us with group commit. These are **commit to a persistent memory log**, not to an SSD or over a network, so they are 100 to 1000 times lower than what a fsync on flash gives; useless as a latency promise for Zeta.
- **Recovery**: with a 100 GB WAL limit and 40 threads, recovery took 38 s (14 s partitioning log chunks by page id, 24 s merging, sorting and applying), i.e. 2.6 GB/s of log; throughput returned to its pre-crash value within one second since recovery pre-warms the cache.

4.5 **What it means for a Raft log.** LOG20's design is classic WAL plus fuzzy checkpoint: pages are written at any time (steal, no-force), each log record names a page, so redo is per page and parallel. Zeta's Raft log is **logical** (client commands, not page changes) and shared by ranges. A B-tree state machine on top of it faces three problems LOG20 solves with physiological records and Zeta would need to solve differently:

1. *Torn and partially flushed pages.* A fuzzy-checkpointed in-place B-tree can have page P new and page Q old; a logical replay of an entry that touched both would apply twice to one of them. Fixes: a page-level applied index (page LSN) so replay skips what a page already has; plus system transactions or a page-level log for splits and merges, which are not Raft entries; plus protection against torn 4 KiB-or-larger writes (doublewrite as in InnoDB, a checksum with repair from a replica per R-STOR-1, or copy-on-write). NVMe23 argues for 4 KiB pages, which flash writes atomically only if the drive says so (power-loss-protected enterprise drives advertise atomic write units; I did not verify this for Zeta's target clouds **[unverified]**).
2. *Structure modifications* (splits) must be atomic with respect to crashes. LeanStore logs them as system transactions in its WAL.
3. *Tagging.* A single engine-wide applied index (today's design) only works if the on-disk state corresponds to exactly one Raft index: that needs a **consistent** checkpoint (WiredTiger's approach, see wiredtiger.md) or copy-on-write, not a fuzzy one.

**[analysis]** The cheapest honest reading: LeanStore's logging contributes the idea of coupling checkpoint progress to log volume (so truncation of the Raft log is driven by durable pages, with no timer) and S-shard incremental checkpointing to avoid write bursts. Its physiological log cannot be replaced by Zeta's Raft log without adding page-level LSNs and a small structural log; at that point the engine has its own WAL again, which R-STOR-5 and E-0046 were designed to avoid.

## 5. Umbra (CIDR 2020)

- Variable-size pages: page sizes are powers of two from a minimum (64 KiB in the paper's example) in **size classes**; for each class a virtual memory region as large as the whole pool is reserved with `mmap`, and a buffer frame is a fixed address inside it; only active pages consume physical memory (`madvise` to drop). A page of 128 KiB is one contiguous span, so large strings, dictionaries and values can be referenced in place without reassembly (UM20 §2). Swips encode the size class in the unswizzled form. vmcache later removed the power-of-two restriction (VM23 §3.5).
- It keeps LeanStore's swizzling and optimistic latching, but is a full SQL system (compiling query engine, columnar/row storage experiments) aimed at analytics plus transactions. For Zeta only the variable-size page point matters: a 1 KiB value in a 4 KiB page is a fixed cost, but large values (blobs, big ledger batches) would otherwise be chunked. Zeta's LSM can write a large value in one block run without such machinery, so this is no argument for switching.

## 6. Questions from the brief

**Throughput per core and tail latency on NVMe vs RocksDB.** On identical hardware, logging off, LeanStore beat RocksDB by about 100x on TPC-C and 4.7x on random lookups when the data was 10x larger than memory (above). The in-memory ratio is similar to its advantage over WiredTiger. With logging on (own comparison, Optane log) 850 k tx/s on 40 threads is about 21 k tx/s per hardware thread with 19 k instructions of recovery overhead per tx. Tail latency: published only as p99 at fixed rates and without durability on flash. No published number compares p99.9 or stall behaviour to RocksDB. **[analysis]** Mean throughput claims are strong; tail claims for flash-durable commits are absent.

**WAL and checkpoints, what the Raft log could replace.** See 4.5. The Raft log can replace the WAL only if the engine's checkpoints are consistent at one applied index (CoW or snapshot style) or if pages carry LSNs and structure changes are separately protected.

**Eviction and checkpoint stalls.** LeanStore avoids them by: (a) no global structures on the hit path, (b) sharded, WAL-volume-driven incremental checkpoints, (c) page provisioning that is part of the worker loop so workers slow down in proportion to demand rather than blocking on a slow background thread (NVMe23 §3.3: "workers naturally start spending more CPU time on eviction"), and (d) writing 4 KiB pages. It still stalls when I/O is saturated; eviction costs 14 to 18% of CPU. The tail-latency note in NVMe23 §4.7 says dirty page writes delay reads. There is no deterministic pacing guarantee comparable to TigerBeetle's.

**Would a modern B-tree beat Zeta's LSM on ledger-like work?** **[analysis]** For small updates to hot keys, a B-tree with a buffer pool has a real advantage: repeated updates to a hot leaf are absorbed in memory and written once per checkpoint, and the leaf is found without searching several levels; an LSM absorbs them in the memtable too, but pays compaction on what leaves it. For point reads out of memory the B-tree is also ahead (one pointer chase per level, no bloom filter probes, no per-level search). Short scans touch consecutive leaves, one 4 KiB page per about 3 records of 1 KiB, versus sequential SST blocks in an LSM, about equal. The B-tree loses on: write amplification for random small updates when the working set exceeds memory (a 4 KiB page written per touched leaf per checkpoint, against sequential batched LSM writes), space (pages are 50 to 70% full after random inserts, ordinary B+tree behaviour **[unverified for LeanStore]**), the need to protect in-place writes (doublewrite or CoW), and bounded-stall guarantees (R-LAT-3). Zeta's measured 1 M keys x 1 KiB data set is 1 GB on a 2 GiB container, so fully cached: in that regime our own measurements say reads and scans are already ahead of RocksDB and the benchmark cannot discriminate between a B-tree and an LSM. **No published benchmark compares LeanStore with an LSM on a ledger-style, durable, replicated workload; the case rests on analysis.**

## 7. Benchmarks and how Zeta could run them

Published numbers: see sections 1.2, 1.4, 2, 3.4 and 4.4 for hardware, workload and settings. All are by the LeanStore group, with logging off (LS18, NVMe23, VM23) or with an Optane log (LOG20), TPC-C or 8-byte-key/120-byte-value lookups, never with replication or fsync to flash. They are the authors' own (not neutral) but unusually well documented, and the competitors were configured by them, with the RocksDB and WiredTiger versions two or more years old by 2023.

Running it ourselves: LeanStore is C++ (MIT licence, CMake, needs liburing, libaio, TBB and others), has no Rust binding I could find **[unverified]**, and a research-prototype status (REPO). The straightforward route is a Linux Docker container with the `leanstore` repository built from source, bare metal or privileged access to a block device, using its own TPC-C/YCSB drivers; a fair comparison with Zeta needs: durable commit with fsync (LOG20's Optane log or the `latency` branch is not like for like), 4 KiB pages, compression off, a cache sized as for Zeta, and the same key and value sizes (1 KiB). Because it has no replication layer, compare with a single-node Zeta engine benchmark (the existing engine-vs-RocksDB harness), not the 3-node numbers.

## 8. What Zeta should take

Ranked.

1. **Couple checkpoint/flush progress to log volume, in small steps.** Evidence: LOG20 §3.4 and Fig. 9 (the WAL stays at its configured limit at 1.7 GB/s without bursts; the timer-based alternative could not bound the log). Zeta already ties the Raft log truncation to memtable flushes. The idea is to flush **one memtable-sized increment every 1/S of the log limit** rather than only when the memtable is full, so truncation advances smoothly and recovery replay stays bounded. Effect: smoother tail latency, bounded recovery. Effort: small. No format change (flush policy only).
2. **Treat eviction/flush as work paid for by the thread that creates demand** (NVMe23 §3.3): when free memtable or cache space runs low, writers (or the apply thread) do a slice of flush work in proportion, rather than hitting a hard stall. For Zeta this maps onto R-LAT-3 pacing: debt per batch bounded by construction. Effort: medium; no format change; interacts with the three-thread design.
3. **4 KiB I/O units and many outstanding I/Os** (NVMe23 §2.2-2.3): Zeta already uses 4 KiB blocks. The note is that reads and flush/compaction writes should be submitted asynchronously with deep queues (the injected I/O interface should support batching) if we ever target more than one NVMe. No format change.
4. **Page-id-bound checksums, i.e. misplaced-write protection**, is not in these papers; see rocksdb.md.
5. **Evaluate a B-tree for the hot, small-update part later, not now.** Cost is a new engine, a torn-page strategy and the loss of the "no own WAL" simplicity (4.5). Do it only if the benchmark on aged NVMe with 100+ GB data and fsync shows the LSM's write amplification or compaction stalls binding; propose as an experiment behind the engine trait, not a switch.

What Zeta should not take: pointer swizzling and optimistic latch coupling (Zeta's apply is single-threaded per node and its reads go through a block cache, so the multi-core hit-path scalability that these papers solve is not Zeta's bottleneck; swizzling also forces a tree-shaped page graph); per-core logs and RFA (one ordered Raft log already exists); SPDK and exmap (kernel bypass and kernel modules conflict with Kubernetes and with the simulator); user-space tasks with Boost fcontext (assembly context switching, `unsafe`, human-gated); variable-size pages; persistent memory (Optane is discontinued, NVMe23 §1).

## 9. Verdict on adopting LeanStore outright

No. Research prototype (REPO), C++ with no Rust binding, no stable on-disk format promise, own I/O stack (SPDK, io_uring, custom RAID) that bypasses any injectable interface, its own WAL and recovery (which Zeta wants to avoid), and no published tail-latency work for durable flash commits. Licence (MIT) and speed are fine; determinism under the simulator is not possible without rewriting its I/O and threading. The value is in the ideas above.

## Source reading (2026-12-21)

Added 2026-12-21 from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

### LeanStore: "How to Write to SSDs" (Lee, Ziegler, Leis; arXiv 2603.09927; VLDB 2026, PVLDB vol 19, p1469)

Sources: https://arxiv.org/html/2603.09927v3 (read; sections cited below) and https://arxiv.org/abs/2603.09927. Code is said to be at github.com/LeeBohyun/ZLeanStore, from search results [unverified]. Its baseline is a B-tree, not an LSM.

#### 3.1 Out-of-place writes with a page-to-offset table
- **What.** Evicted pages are compressed, appended to an open zone, and the old copy is marked invalid. `PID2OffsetTable` maps each page ID to its offset and compressed size; a reverse table `StorageSpace` records which pages occupy each 4 KiB offset. A checkpoint persists the mapping, and recovery reloads it and replays the WAL. Doublewrite is not needed, because the old copy stays valid until the new one is durable. (Sec. 6.1, 6.2)
- **Measured.** At 800 GB, YCSB-A, on a 90%-full drive: in-place 229 K OPS, DB WAF 2.00, SSD WAF 2.36, 4,378 physical bytes per op; with all optimisations 535 K OPS, DB WAF 0.60, SSD WAF 1.00, 567 bytes per op (Table 1, Sec. 7.3). Throughput up 1.65–2.24× on YCSB-A; flash writes per op down 6.2–9.8× across four SSDs (Sec. 7.4). Hit ratio stays near 0.93; CPU rises 5% to 8.3%; mapping metadata up to 10.9 GB in the worst case.
- **[analysis] for Zeta.** The LSM already writes out of place, so the gain is smaller. The transferable part is the accounting: measure SSD WAF separately from DB WAF, using the device's own counters. Zeta's blob GC is where a mapping table would matter.

#### 3.2 Page packing after compression
- **What.** Each 4 KiB page is compressed on its own. A batch of about 64 is packed into 4 KiB slots by best fit, so no compressed page crosses a slot boundary, and each page costs one 4 KiB read. (Sec. 3.2)
- **Measured.** A 3,000-byte page straddling a boundary needs two reads: about 2.73× read amplification; even 512 B reads show about 1.19×. LZ4 gives 41.2% of original size on YCSB and 49.0% on TPC-C; ZSTD 34.4% and 36.5% (Sec. 3.1).
- **[analysis] for Zeta.** Blob values are the analogue. Pack compressed values or blocks so none straddles a 4 KiB (or device-sector) boundary, so a read is one I/O. Zeta's blob reads for values of 512 B and up are exactly where this matters.

#### 3.3 Grouping pages by expected death time
- **What.** Each page header keeps the last n = 4 write timestamps. Expected death time is EDT = current_LSN + (WH_n − WH_1)/(n − 1). Pages with similar EDTs go to the same zone, and GC sorts valid pages by descending EDT. GC writes do not update the history. (Sec. 4.2)
- **Measured.** In the paper's example, random placement leaves 50% of the victim zone valid, and EDT grouping leaves 0%. WAF = 1/(1 − valid ratio), so 75% valid gives WAF 4 (Sec. 4.1).
- **[analysis] for Zeta.** This is the most transferable idea here. Under MVCC with a 30 s horizon, values written together usually die together (overwritten or expired together). Group blob writes by expected lifetime, using the key's recent write history, so blob files become almost entirely dead before GC picks them. This is cheaper than the greedy GC that compaction does now.

#### 3.4 Match the zone to the SSD's own GC unit
- **What.** DB GC units should equal the drive's internal reclaim unit so that a zone's pages die together. On FDP drives the reclaim unit can be read directly (8,496 MB on one drive, WAF 1 at a 16 GB zone). On commodity drives the unit is found by growing the zone until WAF reaches 1: about 4–8 GB on four drives. For unknown drives, 32 GB is the safe bound. (Sec. 5.3)
- **[analysis] for Zeta.** Zeta cannot rely on FDP, but it can make blob-file size a tunable with a default, and measure SSD WAF on the target NVMe with a probe like the paper's. Use a size that is a multiple of the likely erase unit.

#### 3.5 Deferred zone opening and frequency compensation (NoWA)
- **What.** Open a new zone only when the open zones are full, detect frequency imbalance among open zones, and issue compensation writes. Keep max-open-zones × zone size a multiple of the GC unit. This holds SSD WAF near 1 even at full utilisation. (Sec. 5.4)
- **[analysis] for Zeta.** A useful rule for the blob allocator: fill one open file at a time rather than spreading writes across many, so the drive sees sequential, similarly-aged data.

---
