# Bf-Tree: what Zeta can learn from it

Research note for Zeta, a Raft-replicated distributed key-value database in Rust whose state machine is its own LSM, with the Raft log as the only WAL. Date: 2026-12-17.

## Method and confidence

Read in full text: Hao and Chandramouli, "Bf-Tree: A Modern Read-Write-Optimized Concurrent Larger-Than-Memory Range Index", PVLDB 17(11), 2024, https://www.vldb.org/pvldb/vol17/p3442-hao.pdf (cited as BF24). Read: the repository README at https://github.com/microsoft/bf-tree (summarised by a small model, so detail wording needs a re-check) and the crates.io record for `bf-tree` (https://crates.io/crates/bf-tree: version 0.5.7, MIT, updated 2026-11-02, about 413 k downloads). I did not read the source code. The paper's throughput figures are in charts that my text extraction cannot read, so I quote only the numbers stated in the text; the headline ratios are the authors'. Marks: **[unverified]** memory or secondary summary; **[analysis]** my reasoning. Nothing was measured by me.

## 0. Overview

```
 threads
   |  traverse (optimistic latch coupling on pinned inner nodes, 8-byte version lock)
   v
 +-------------------------------------------------------------------------+
 | inner nodes: pinned in memory, direct pointers, < 1% of tree size       |
 +----------------------------+--------------------------------------------+
                              | page id (in last-level inner node)
                              v
 mapping table (indirection array): page id -> { mini-page address | leaf disk offset }
    each slot = 64-bit word: 48-bit address + 16-bit reader/writer lock
                              |
        +---------------------+-----------------------+
        v                                             v
 circular buffer pool (variable length)         on-disk leaf pages, 4 KiB, sorted,
 mini-pages: 64 B ... 4 KiB, sorted records:     in-place overwritten on merge
   insert / cache / tombstone / phantom
   head ---- 10% second chance ---- 90% in-place ---- tail
   (evict = merge dirty records into leaf page)       ^ allocation advances the tail
        |
   WAL (ARIES-style physiological, group flush 1 ms default) + snapshots (CPR style)
```

The idea in one sentence: decouple the cache page from the disk page, so that memory holds a sorted, variable-length subset of a leaf page (buffered writes, hot records, "range gap" markers) and a write hits disk only when a mini-page is merged, which turns many record updates into one 4 KiB page write. BF24 section 1.

## 1. Architecture

### 1.1 Mini-pages

- A mini-page belongs to exactly one leaf page, at most one per leaf. It holds records sorted, in the same layout as a leaf page, so one implementation serves both. Layout: 12-byte node meta, an array of 8-byte KV meta entries growing from the front, key/value bytes growing from the back; the KV meta stores lengths, offsets, a type, a fence-key flag, a reference flag and two look-ahead key bytes. BF24 3.2, 3.5.
- Starts at 64 bytes (a cache line), doubles when full, and when it passes 2 KiB it is merged into the leaf page and becomes a 4 KiB mirror of the leaf. BF24 3.1, 5.5.
- Four record kinds: **insert** (dirty, exists), **cache** (clean copy of a disk record), **tombstone** (dirty, deleted), **phantom** (clean, "known not to exist", a cached negative lookup). BF24 Table 1, 5.6.
- Reads cache a record from the leaf page into the mini-page only with probability 1% by default, to avoid flooding with cold records. BF24 5.1.
- A frequently scanned mini-page can grow to the full page size and then caches the whole range, including its gaps; this is what keeps scans fast without a separate row cache and block cache split. BF24 5.3. The README adds a `scan_promotion_rate` setting for this. **[unverified]**

### 1.2 Buffer pool: a circular log of mini-pages

- Inspired by FASTER's HybridLog (BF24 section 4). Fixed total size, allocation by advancing the tail, freed memory goes to size-class free lists; growing a mini-page allocates a new one, copies and frees the old (read-copy-update).
- Regions: 90% in-place-update (between tail and second-chance address) and 10% copy-on-access near the head. A mini-page accessed in the second-chance zone is copied to the tail; cold records (reference bit clear) are dropped during that copy, and if any is dirty the whole mini-page is merged so that the write to disk is as useful as possible. A mini-page untouched in the second-chance zone is evicted (merged). BF24 4.1, 5.5.
- Eviction advances the head; several threads may evict in parallel but must finish in order. Huge pages are used so a mini-page that straddles a 4 KiB boundary does not cost a second page-table lookup. BF24 4.3.
- Inner nodes are pinned and not in the pool by default; users can disable pinning or pin only top levels. BF24 3.4.

### 1.3 Leaf pages, splits, concurrency

- Leaf pages are 4 KiB on disk, always. The paper argues 4 KiB is the sweet spot on a PCIe 4 NVMe SSD, citing a page-size study. A leaf split happens when a mini-page larger than 4 KiB cannot merge; remaining mini-page records are redistributed by the split key. BF24 2.3, 5.5.
- Concurrency: optimistic latch coupling on inner nodes (readers compare a version before and after); a per-page reader/writer lock packed with the page address in the mapping table; the mini-page and its leaf share one lock because they share one page id. BF24 3.3, 3.4.
- I/O: Linux io_uring in kernel-polling mode with direct I/O, no OS page cache, no system calls on the hot path. README adds `Memory`, `Std`, `StdDirect`, `IoUringPolling`, `IoUringBlocking` and `Spdk` backends. **[unverified]**
- Testing: differential fuzzing against the std `BTreeMap`, libfuzzer with address sanitizer, and the **shuttle** library for deterministic exploration of thread interleavings; the README reports a 2,744-case stress campaign with no failures finished 2026-11-01, Linux the only rigorously tested platform. BF24 6.1; README. **[unverified for the README numbers]**

## 2. Range scans

Supported: sorted leaves linked by fence keys (low fence and high fence encode neighbours; also drive prefix compression). A scan merges the mini-page and leaf page contents per leaf. The mini-page cannot reduce the I/O of a scan, since the leaf page must be loaded anyway; hot scanned ranges get promoted to full-page mirrors. BF24 3.5, 5.3. In the paper's evaluation all B-tree-based systems (Bf-Tree, a plain B-tree, a delta-record B-tree) scan alike, and RocksDB is the worst because it must consult every level; the headline claim is 2.5 times RocksDB for scans. BF24 6.3. This answers Zeta's need for range scans, unlike FASTER.

## 3. Durability and recovery

- **WAL:** ARIES-style physiological log: each entry names a page on disk and the operation; a write waits until the log is flushed (log full or a 1 ms default interval). BF24 5.7. "More advanced mechanisms are left as future work."
- **Checkpoint:** like Aurora, done asynchronously by replaying the WAL in parallel offline; an online snapshot is also implemented by pausing writes and writing dirty mini-pages back, appending the mapping table to the last pages of the snapshot file and writing inner pages for faster recovery. BF24 5.7. The README claims CPR-style snapshots concurrent with reads and writes; one snapshot at a time; file-backed storage alone does not give snapshot recovery; recovery with a smaller buffer may fail. **[unverified, README summary]**
- **Recovery:** load the snapshot's special mapping table, rebuild inner pages recursively, then replay the WAL by finding the page and re-applying the operation. BF24 5.7.
- **The evaluation disabled logging, snapshotting and checkpointing for all systems** (BF24 6.1), so no published number includes durability cost.

### How a Raft log could replace its WAL [analysis]

- The WAL is page-oriented physiological. Zeta's Raft log is logical (key, value, version). The paper's own point that distributed systems with a replicated log need no local WAL (it is the usual assumption) applies, and the only requirement is the snapshot tag: a snapshot must record the applied Raft index, and the Raft log must not be truncated below the oldest snapshot still needed. Zeta's engine already has this contract (applied index as durable tag).
- Mini-pages are volatile buffers of un-merged writes. After a crash the Raft log replays everything since the last snapshot into them. The cost is **the interval between snapshots**: with no continuous checkpoint, the Raft log must be retained and replayed back to the last complete snapshot. A Bf-Tree on 4 KiB in-place leaf writes is also not crash-atomic by itself (a torn write of a leaf page); the existing WAL and the snapshot protect that, so without a WAL Zeta would need page checksums plus a shadow or double-write scheme. This is a real engineering cost in the "drop the WAL" plan. Compare: an LSM's immutable files make crash consistency trivial, which is why Zeta chose it.

## 4. Space and memory

- Per record: 8-byte KV meta, plus key and value, plus a share of 12 bytes node meta; prefix compression through fence keys cuts key bytes. A mapping table slot is 8 bytes per leaf page; inner nodes are under 1% of the tree. BF24 3.2-3.4.
- Leaf pages are about 70% full as in any B-tree after splits (the paper says so), versus the LSM's near-full blocks; mini-pages themselves adapt to the actual record count so memory is not wasted on the unfilled part. BF24 6.6.
- No compaction, no multi-version files, hence no 1.5-2x temporary space of a leveled LSM during merges; space amplification is about 1/0.7 = 1.4 plus metadata. **[analysis]**

## 5. Benchmarks

Published (BF24 section 6, all by the authors; a vendor-adjacent academic result, Microsoft Research; no independent replication known):

- Hardware: CloudLab `sm110p`: 32 hardware threads at 2.4 GHz, 128 GB RAM, 1 TB NVMe PCIe 4.0 SSD with over 600 k IOPS, Ubuntu 22.04, ext4.
- Workload: YCSB-like, 200 M initial records, **16-byte key and 16-byte value (32 bytes)**, Zipf 0.9, default 50/50 read/write, 2 GB cache, 31 threads, best of five runs. Logging, snapshots and fsync disabled for all systems; RocksDB (commit 54d6286) with direct I/O, WAL off, memory split between memtable, block cache and row cache.
- Claims: 2.5 times RocksDB for scans, 6 times a conventional B-tree for writes, 2 times both for point lookups; in-memory it matches Leanstore (slightly slower at low thread counts, scales 23-49 times against 14-45 times; the extraction of the range is damaged, so treat the exact figures as **[unverified]**).
- Latency (single thread, read-only, larger than memory): cached about 1 microsecond, on disk about 100 times more; Bf-Tree caches almost 75% of records against about 50% for the others, giving the lowest median; **p99 70 microseconds against RocksDB 131 microseconds**. RocksDB shows several latency spikes attributed to its multi-level structure. BF24 6.5.
- Cache size sweep: with 16 times more memory RocksDB gained only about 2 times, Bf-Tree about 4.1 times. BF24 6.8.

Caveats that matter for Zeta: (1) 32-byte records: a 4 KiB leaf holds over 100 records, so buffering writes in mini-pages saves a huge write amplification; with Zeta's **1 KiB values a leaf holds three records**, mini-pages are tiny, the buffering gain largely vanishes and write amplification of an update approaches 4x of the record before any split overhead (README: maximum record size defaults to 1952 bytes, keys 16 bytes max by default, both configurable **[unverified]**). (2) No durability, no fsync. (3) Single-node, no replication cost. (4) RocksDB tuned with a hand-chosen cache split. So the headline ratios cannot be carried over to Zeta's workload.

### How Zeta could benchmark it

- It is a Rust crate: `bf-tree` 0.5.7, MIT, from crates.io, builds with stable Rust and cargo (it is pure Rust, apart from the optional SPDK feature, which needs a feature flag and extra libraries). Best on Linux with io_uring; kernel polling mode needs privileges. **[unverified for toolchain details]**.
- It has no server; wrap it in Zeta's existing bench harness as an engine behind the same trait (a thin adapter, `put/get/scan`), run with persistent file-backed storage, its WAL on and flush interval forced to commit-per-batch (the Raft log batch), and 1 KiB values with the record limit raised (or note failure). Use 1 M keys, 2 CPUs, 2 GiB, compression off (it has none), `StdDirect` first to avoid io_uring privilege problems.
- Measure also: worst-case write latency during eviction merges (the circular buffer's analogue of compaction stalls), recovery time after a crash, and the snapshot pause.

## 6. What Zeta should take

1. **Run bf-tree in Zeta's harness** as a candidate engine for range-scan-heavy and mixed workloads. Evidence: BF24 6.3 (scan and point throughput, p99 about half of RocksDB's at small records). Cost: low (adapter and an afternoon of benchmark). Expected: probably worse at 1 KiB values (above). Value: it tells us whether a B-tree-with-buffer beats our LSM at Zeta's record size. No format or protocol change.
2. **Cache negative lookups ("phantom" records) in the memtable or block cache.** Ledger insert paths do unique-key checks; a negative result cached in memory avoids a read through every level. Evidence: BF24 5.6, and RocksDB bloom-filter data in `rocksdb.md`. Effect: fewer reads on miss-heavy paths; effort low; memtable only, no format change. A bloom filter already answers most misses in Zeta, so measure first.
3. **Record-level hot caching with probabilistic admission (1%)** instead of caching whole 4 KiB blocks for point reads. Evidence: BF24 6.8 and 6.6 (4.1 times gain with 16 times memory, versus about 2 times for RocksDB). Zeta's block cache holds 4 KiB blocks where one record of 1 KiB is hot: a row cache as RocksDB offers. Effect: maybe notable for skewed gets; effort medium; no format change. **[analysis]**: with 1 KiB records the block holds about three, so the gain is smaller than the paper's.
4. **Second-chance FIFO eviction over a circular buffer** (same as FASTER): cheap, no per-item list. Effort low; replaces LRU-style bookkeeping; no format change.
5. **Prefix compression via fence keys and 2-byte look-ahead in the block index**: saves memory for long keys and cache misses in binary search. Evidence: BF24 3.5. Effort medium; would change the block format (human approval). Worth it only if keys are long; Zeta keys are not yet characterised.
6. **Use `shuttle`-style deterministic interleaving tests** for any multi-threaded structure. Zeta has its own simulator, but shuttle is a cheap complement for lock-free pieces (the block cache, free lists). Effort low; a dev-dependency needing approval.

## 7. What Zeta should not take

- Adopting the 4 KiB in-place leaf design for 1 KiB values (above): a B-tree with random in-place page writes loses the LSM's sequential, crash-atomic file writes, and Zeta would have to build torn-write protection.
- The physiological WAL: Zeta has the Raft log.
- Pinned inner nodes and direct pointers without a size bound: at 1 B keys the "under 1%" is still tens of GB. Keep Zeta's bounded block index.
- io_uring-only I/O assumptions: the simulator must own I/O, and Zeta targets Kubernetes where io_uring is often blocked by seccomp profiles. **[unverified]**

## 8. Verdict on adopting it outright

Not now. Pros: Rust, MIT, range scans, record-level caching, deterministic-interleaving tests, no compaction stalls, published p99 half of RocksDB's at small records. Cons: (1) no replicated-log integration: the WAL is page-level, snapshots are single-at-a-time and the README says file-backed storage alone does not give snapshot recovery, so the engine's durable tag and crash atomicity would have to be built; (2) default record limits of 1952 bytes and 16-byte keys; (3) I/O goes through its own backends and io_uring, not Zeta's injected file system, clock and threads, so it cannot run under the simulator without a port (the pluggable backend list suggests a `Memory`/`Std` seam, which could be extended; effort large); (4) 0.5.x version, a young codebase whose paper's evaluation excluded durability; (5) in-place page updates make crash testing harder than for an LSM. Revisit if the benchmark in section 6.1 shows a clear win at 1 KiB values.
