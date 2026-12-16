# Classic and unusual embedded stores: Berkeley DB, Tokyo/Kyoto Cabinet, Sophia, UnQLite, FASTER

Research note for Zeta, a distributed key-value database in Rust whose Raft log is its only WAL. This note covers older or unusual embedded engines, briefly, and what is still worth learning from each. Date: 2026-12-17.

## Method and confidence

Read: Sophia's README (https://github.com/pmwkaa/sophia); a USENIX HotStorage 2010 benchmark paper and LevelDB's 2011 benchmark page as search snippets (https://static.usenix.org/events/hotstorage10/tech/full_papers/Gokhale.pdf, https://sources.debian.org/src/leveldb/1.23-6/doc/benchmark.html); the FASTER SIGMOD 2018 paper (https://www.microsoft.com/en-us/research/uploads/prod/2018/03/faster-sigmod18.pdf, text extracted locally). Berkeley DB, Tokyo Cabinet, Kyoto Cabinet and UnQLite sections are **mostly from memory [unverified]**: the official pages were not reachable, and the Tokyo Cabinet benchmark PDF failed to load. Reasoning is **[analysis]**. Nothing was run.

## 0. Overview

```
 Berkeley DB   B-tree / hash / queue / recno; page cache + WAL + locking + replication (C)
 Tokyo Cabinet hash file (chained buckets) or B+tree file, mmap'd; optional WAL (C)
 Kyoto Cabinet successor: HashDB, TreeDB (B+tree on HashDB pages), CacheDB, StashDB
 Sophia        append-only, "nodes" of sorted branches, in-memory index, own WAL (C)
 UnQLite       single-file embedded NoSQL, hash/B-tree style, Jx9 scripting (C)
 FASTER        concurrent hash index + HybridLog (in-place hot set, appended cold set) (C#/C++)
```

## 1. Berkeley DB (Sleepycat, Oracle) **[unverified]**

1. A page-oriented store with four access methods (Btree, Hash, Queue, Recno), a shared buffer pool, ARIES-style write-ahead logging with checkpoints, fine-grained page or record locks, MVCC snapshots (4.x+), and a replication layer (a Paxos-like election, "Replication Manager"). It is the first widely deployed embedded transactional store and the model for much of what followed (LMDB was written to replace it in OpenLDAP).
2. Licence: Sleepycat (copyleft) historically; from 6.0 (2013) **AGPL-3**, which made it unusable for many projects and ended most new adoption.
3. Lessons: (a) its cost was configuration: hundreds of knobs (cache size, log buffer, lock table sizes, deadlock detector), the opposite of zero-config; (b) its log-per-environment plus page-level locking meant deadlocks were an application concern; (c) it proves that a general-purpose store with replication in the library is a maintenance sink. Oracle has not shipped a notable release in years.
4. Numbers: Symas's microbenchmarks list BDB 5.3.21 at about 91 k sequential writes/s against Kyoto TreeDB's 336 k (a mirror of the Symas page, via search; vendor-adjacent, old hardware, not comparable). HotStorage 2010 measured Tokyo Cabinet 178 MB/s and BDB 130 MB/s on a write benchmark, with SQLite an order of magnitude slower.

## 2. Tokyo Cabinet and Kyoto Cabinet **[unverified]**

1. Tokyo Cabinet (Mikio Hirabayashi): a hash database (fixed bucket array, collision chains in the file, optional B+tree chains), a B+tree database layered on pages with a page cache, and fixed-length and table variants. mmap for the bucket array; optional transaction log for atomic batches. Kyoto Cabinet is the C++ rewrite (HashDB and TreeDB, in-memory CacheDB and StashDB). Licence GPL/LGPL; development stopped around 2012.
2. Behaviour: very fast for datasets that fit in memory (about 0.4 s for 1 M records in a single-threaded DBM test against about 9 s for BDB 4.6, from a search snippet of an old comparison). Poor behaviour out of memory: hash buckets are random-access updated in place, and repair after a crash can take long (Yahoo reports an hour or more to repair or recover Kyoto Cabinet, the motivation for HaloDB; https://raw.githubusercontent.com/yahoo/HaloDB/master/docs/WhyHaloDB.md). LevelDB's own 2011 benchmark reports Kyoto TreeDB at 1.01 M sequential reads/s and 321 k sequential writes/s against LevelDB's 4.03 M and 812 k (single machine, six-core Xeon, no sync; vendor-run, old).
3. Lesson: in-place updated hash files give excellent warm point reads but unbounded recovery and fragmentation cost. Same conclusion as Bitcask/HaloDB: if you want a hash, make it append-only.

## 3. Sophia (Dmitry Simonenko) **[partly verified]**

1. Verified from the README: hybrid RAM/disk store. Writes go to a WAL then an in-memory key index. The basic unit is a **node**: one file, with an in-memory region index and two in-memory key indexes, made of **branches**; a branch is a set of sorted **regions** (non-overlapping key ranges, no tree pointers) plus a region index. A background **branch** operation flushes the key index into new regions appended to the node file; **compaction** merges branches and may split into several nodes. The scheduler prefers nodes with the largest in-memory index and most branches. MVCC with serializable snapshot isolation, lz4/zstd, mmap or pread, no dependencies.
2. Complexity per README: set/delete O(1) (append plus index insert); get amortized O(branches per node) random reads in a single node file; range O(total regions).
3. The README does not use the name "RIPPLE" (the brief mentioned it). **[unverified]** From memory the earlier v1.1/1.2 design was described with a "RAM-disk" hybrid and an LSM variant in which compaction happens per key range (node) rather than per level, which is what the v1.2 text describes. The project is no longer developed (README); its ideas live on in Amelia and Monotone.
4. Lesson, relevant to Zeta: **range-partitioned compaction with per-node scheduling by "most in-memory data and most branches"** is a more adaptive policy than strict leveling, and bounds the work per compaction to one node (tail latency). RocksDB's partitioned/universal compaction and Zeta's hash ranges give similar shapes. A cheap experiment: let the compaction picker choose among eligible ranges by *debt* (bytes in higher-overlap sorted runs) instead of round robin. No format change.
5. No numbers in the README. The author's old benchmark claims are not verified.

## 4. UnQLite **[unverified]**

Single-file embedded NoSQL by Symisc: key-value plus JSON document store scripted in Jx9, a custom hash and (later) B+tree-like pager, a journal for atomic commit, a memory-mapped option. Low maintenance activity (last release 2017, **[unverified]**), no published independent benchmarks I know of. Nothing for Zeta.

## 5. FASTER (Microsoft Research, SIGMOD 2018) as the performance extreme

Included because it is the strongest published numbers for a hash-indexed log store, and it is the closest realised version of the idea "hash index plus log that spans memory and disk".

1. **Hash index**: cache-line (64 byte) buckets of seven 8-byte entries plus one overflow pointer, so entries update with a 64-bit compare-and-swap, latch free. An entry holds a tag and a 48-bit address into the log **[unverified, from memory, consistent with paper text]**. The index does not store keys: tag collisions are resolved by following record chains in the log.
2. **HybridLog**: one logical address space that spans memory and storage. The tail region is mutable and updated **in place**; a read-only region behind it is immutable; older data lives on disk, appended. A "fuzzy" region between them handles the lost-update race. Hot keys therefore stay in memory and are updated in place without log growth, while cold data is log-structured.
3. **Checkpoint and recovery**: a fuzzy index checkpoint taken without read locks, combined with the log, yields a consistent point; the checkpoints are incremental. The paper treats WAL-based recovery as well studied and notes the index can be rebuilt from the log, only slower.
4. **Numbers** (paper; authors, so vendor-class; 2 sockets x 14 cores (56 threads) Xeon E5-2690 v4, 8-byte keys and payloads, data preloaded into memory, 30-second runs): up to **160 M operations per second** on one machine and above in-memory structures such as Masstree and Intel TBB hash maps when the working set fits in memory. RocksDB, configured with the WAL and checksums disabled, reaches about **500 k ops/s** in their larger-than-memory workloads; the paper says RocksDB generally achieves under 1 M ops/s. The paper excludes checkpoint and recovery cost from the throughput figures. No latency histograms and no fsync-per-operation durability: these are not comparable to Zeta's replicated, durable operations.
5. Lesson: **in-place update of the hot set** (HybridLog's mutable region) is what makes the difference for update-heavy, skewed workloads such as counters and ledger balances: no new version per update, no compaction work for hot keys. Zeta's memtable is an in-place BTreeMap per version, but each update still makes a new version and eventually a flush. A "hot key cache that absorbs updates in place and logs the final value at flush" is already what a memtable does; the transferable bit is that the Raft log provides durability, so the mutable region needs no WAL of its own, which Zeta already exploits.
6. Also: FASTER is C#/C++ with an epoch-protection framework (not simulator-friendly), and it is a point-operation store without ordered scans. Rust ports exist (`faster-rs`) but are unmaintained **[unverified]**.

## 6. Benchmarks and how Zeta could run them

All of the above are old (2010-2018) or vendor-reported; none has a fair, modern, durable-write, tail-latency comparison with LSM engines. I would not benchmark BDB, Cabinet or UnQLite: they are unmaintained or AGPL, and the result cannot change a decision. FASTER could be benchmarked in a Linux container (the C++ build needs CMake, a recent compiler and libaio) but it is a different problem class (no scans, no fsync-bound durability). The cheapest informative experiment is a **hot-key skew test on Zeta's own engine**: Zipfian updates to 1 % of keys, measuring memtable growth and flush volume; if update-in-place of an existing memtable entry (when no older reader pins the version) would cut flush volume noticeably, that is the FASTER idea at small scale.

## 7. What Zeta should take

1. **Range-local, debt-driven compaction scheduling (Sophia), S-M effort, no format change.** Choose the next compaction by pressure per key range, to bound the work per job and thus the worst write stall (Zeta's worst write latency is 44-80 ms against RocksDB's 40-44).
2. **Do not hold more than one version of a hot key in the memtable when no snapshot needs it (FASTER idea), S effort, no format change.** Check whether Zeta's versioned memtable already collapses versions older than the oldest reader; if not, it saves memory and flush volume for skewed workloads.
3. **Recovery by index checkpoint plus log tail (FASTER, Bitcask hints).** Zeta already recovers from manifest plus Raft log, so only confirm that restart time is bounded by the unflushed Raft tail, not by data size.

## 8. What Zeta should not take

Berkeley DB (AGPL, knob-heavy), Tokyo/Kyoto Cabinet (unmaintained, in-place hash file, long repair), UnQLite (dormant), Sophia (dormant, own WAL, C), FASTER (not simulatable, no scans, different durability model). None can be adopted outright, and none brings a Rust API or deterministic I/O seams.
