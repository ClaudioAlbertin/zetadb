# Bw-Tree and LLAMA: what Zeta can learn from them

Research note for Zeta, a Raft-replicated distributed key-value database in Rust whose state machine is its own LSM, with the Raft log as the only WAL. Date: 2026-12-17.

## Method and confidence

Read in full text: Levandoski, Lomet, Sengupta, "The Bw-Tree: A B-tree for New Hardware Platforms", ICDE 2013 (https://15721.courses.cs.cmu.edu/spring2017/papers/08-oltpindexes2/bwtree-icde2013.pdf, cited as BW13), and Wang, Pavlo, Lim, Leis, Zhang, Kaminsky, Andersen, "Building a Bw-Tree Takes More Than Just Buzz Words", SIGMOD 2018 (https://www.cs.cmu.edu/~huanche1/publications/open_bwtree.pdf, cited as OBW18). Bf-Tree's discussion of delta records, BF24 (https://www.vldb.org/pvldb/vol17/p3442-hao.pdf), is the third source. I did **not** read the LLAMA paper (VLDB 2013), the Hekaton paper, or any Cosmos DB documentation; the production use in Hekaton and Azure Cosmos DB is stated by BW13's authors, OBW18's abstract and BF24, and I cannot say more. Charts in OBW18 were not readable in my extraction, so I quote only numbers in the text. Marks: **[unverified]** memory; **[analysis]** my reasoning. Nothing measured by me.

## 0. Overview

```
 threads (no latches; every update is one CAS on the mapping table)
   |
   v
 Bw-tree layer: B+-tree of logical pages; pointers between nodes are PAGE IDs
   |
   v   mapping table: page id -> physical address (memory pointer or flash offset)
 +----------------------------------------------------------------------+
 |   PID 17 --CAS--> [delta: insert k5] -> [delta: delete k9] -> [base page, sorted]
 |   delta chain grows at the head; search walks the chain, then the base page
 |   consolidation: build a new base page, CAS the mapping table slot (old chain
 |   freed later by epoch GC)
 |   split / merge: multi-step SMOs, each step one CAS; any thread seeing a
 |   half-done SMO helps finish it
 +----------------------------------------------------------------------+
   |
   v   cache layer + LLAMA: flushes pages and deltas to
 log-structured store (LSS): append-only flash writes of page deltas,
   flash cleaning (GC) re-packs pages; mapping table recovered from checkpoints + log
```

## 1. Architecture

### 1.1 Mapping table and delta records

- All inter-node links are logical page identifiers resolved through a mapping table. The table virtualises both **location** (memory or flash) and **size** of pages, which is what makes latch-free updates and the log-structured store possible. BW13 section I.C.
- An update never changes a page in place. It allocates a delta record, points it at the current page state, and installs it with a CAS on the mapping table slot. Failure means another thread won; retry. Reads walk the chain from the newest delta to the base page. A delta preserves the previous page state, so other cores' cache lines for the base page are not invalidated; the authors credit this for much of their speed. BW13 I.C, VI.C.
- **Consolidation:** when a chain exceeds a threshold, build a new compact page and CAS it in. In the paper's tests, deltas beyond about four hurt searches on the Xbox workload with 94-byte keys and 1200-byte payloads, and eight were fine for 8-byte keys and values. BW13 VI.B.
- **Structure modification operations (SMOs):** splits and merges are split into several atomic steps, each leaving the tree well-formed; a thread that sees an incomplete SMO completes it before proceeding. BW13 contribution 3.
- **Garbage collection:** epoch-based; a retired chain is freed once no thread that could hold a pointer remains. BW13 section V.

### 1.2 LLAMA and the log-structured store

- The cache layer sits on a log-structured store (LSS): flash writes are append-only buffers carrying page deltas (so a page update writes only the delta, reducing write amplification), pages become contiguous again through consolidation and through a flash cleaner. BW13 I.C item 4; the LSS was to be described in a separate paper (LLAMA, not read).
- Recovery: **[unverified]** by memory, LLAMA checkpoints the mapping table and uses its own log; BW13 does not specify it.

### 1.3 Scans

Ordered, as in any B+-tree: leaf pages are linked and a scan walks deltas and base pages in order. The OBW18 paper shows OpenBw-Tree scan-and-insert (YCSB-E) is where it does comparatively well, and ART (a trie) is slower on scans. OBW18 6.

## 2. Published performance and the critique

BW13 (authors' own, Microsoft): Intel Xeon W3550 at 3.07 GHz, 4 cores with hyperthreading (8 threads), 24 GB RAM, **in memory**.

| Workload | Bw-tree | Comparison |
|---|---|---|
| Xbox LIVE trace, 27 M ops, 94-byte keys, 1200-byte values, 7.5:1 read:write | 10.4 M ops/s | BerkeleyDB 555 K ops/s (18.7 times) |
| Deduplication trace, 20-byte keys, 44-byte values | 8.6 times BerkeleyDB | |
| Synthetic, 8-byte keys and values, 1 M entries, 42 M ops | 3.83 M ops/s | skip list 1.02 M (3.7 times); read-only 5.71 M vs 1.30 M (4.4 times) |

CPU utilisation 99% against about 60% for BerkeleyDB. Failure rates of CAS on record updates are below 0.02%; splits and consolidations fail 1-9% because they compete against fast updates. These were in-memory runs with no durability, against a 2013 page-latching B-tree and a lock-free skip list: the baselines were weak.

OBW18 (CMU with TU Munich and Intel Labs; independent of Microsoft): the paper reimplements the Bw-tree from scratch because the code was not public ("OpenBw-Tree"), fills gaps in the design, and benchmarks against the best in-memory indexes. Test machine: 2 x Xeon E5-2680 v2 (10 cores with hyperthreading each), 128 GB RAM, threads pinned to one NUMA node, 20 threads, YCSB A, C, E with Zipf, about 52 M 64-bit integer keys or 27 M 32-byte email keys, 64-bit values.

- Their optimisations (pre-allocated delta storage, fast consolidation, node-search shortcuts, decentralised GC, better SMOs) made the OpenBw-Tree 1.1 to 2.5 times faster than their good-faith baseline on concurrent workloads. In one chart the single-thread rate rose from about 0.7 to about 1.0 M ops/s and the 20-thread rate from about 9.7 to about 13.3 M ops/s (my reading of chart labels; **[unverified]**).
- But: the result is still slower than lock-based competitors. **ART is more than 4 times faster for point lookups; Masstree and a plain B+-tree (OLC) are often about 2 times faster; only the skip list is slower.** The reason: more instructions per operation (delta-chain traversal logic) and more cache misses (the mapping table adds an indirection per node). The B+-tree is 3-5 times faster than all the others on the scan-and-insert workload and 3.7 times faster than the OpenBw-Tree for monotonic-key inserts. Memory use of the OpenBw-Tree is 10-31% above the baseline Bw-tree because of pre-allocation. OBW18 sections 5, 6.
- Lesson stated by the authors: lock-free is not automatically faster than well-built locks; the Bw-tree's design requires prohibitive effort for a result that loses to simpler structures.

BF24 adds that delta chains reduce write amplification but "slow down read and scan operations" because of pointer chasing, and replaces them with sorted mini-pages that are binary-searched. BF24 sections 1, 2.1, 6.3.

## 3. Durability and how a Raft log fits [analysis]

The Bw-tree gets durability from LLAMA's log-structured page store plus (in Hekaton) the engine's transaction log; the index itself is redone from the log. A Raft log fills the engine-log role: the index is a derived structure rebuilt from the replicated log plus the last checkpoint. The Bw-tree gives no advantage here over the LSM, and its LSS-with-cleaner corresponds to the LSM's flush and compaction.

## 4. Ordered scans, hash index for point reads

- Bw-tree is ordered and supports scans. It is a competitor to the LSM memtable-plus-levels and to a B-tree, not to a hash index.
- The idea of putting a **hash index in front of an ordered structure** appears in OBW18's own comparison only implicitly (ART, a trie, wins point lookups by over 4 times against the Bw-tree). For Zeta see the analysis in `faster-tsavorite.md` section 7: a hash for the memtable's hot head could help; nothing here changes that.

## 5. Benchmarks and how Zeta could run them

Numbers above. Not comparable with Zeta's: in-memory, 8 to 20 threads, no durability, 8-byte values (BW13 Xbox has 1200-byte values but is a small 27 M-op trace in memory).

- Source code: Microsoft's Bw-tree is not public (OBW18 abstract). The OpenBw-Tree is on GitHub, **C++**, from CMU (https://github.com/wangziqi2013/BwTree) **[unverified URL]**, license **[unverified]**. No maintained Rust crate that I can name; I have no verified crate to point at. Building it requires only a C++ compiler, but it is an in-memory index, not a storage engine: no durability, no larger-than-memory. A fair test against Zeta would need an engine wrapper, which is more work than the information gains.

## 6. What Zeta should take

1. **The negative lesson as design evidence:** a latch-free indirection-layer index is not faster than a well-built conventional structure (OBW18), so Zeta should not spend effort on latch-free page structures. This supports SPEC §1.4 "keep it simple". It is already consistent with the single apply thread design. Effort none.
2. **Consolidate-by-threshold with a bound that depends on record size** (4 deltas for 100-byte records, 8 for 8-byte records, BW13 VI.B) is the same trade-off as Zeta's L0 file-count trigger: the cost of a read grows with the number of overlapping runs. Tune the trigger by record size, not as a constant. Effort low, no format change; needs a benchmark across record sizes.
3. **Helping protocol for multi-step structural changes.** Zeta's manifest rewrite and flush/compaction hand-offs are done by background threads; the Bw-tree rule "whoever sees an incomplete SMO finishes it" is an idiom for making crash recovery and concurrent threads see the same completion path. Under Zeta's simulator it would be a test idea (inject a crash between steps), not new code.

## 7. What Zeta should not take

- Delta chains, the mapping table or CAS-based page installs: shown slower than simpler structures, more memory, much more complexity (OBW18; BF24 chooses sorted mini-pages instead).
- LLAMA's flash cleaner: an LSM's compaction is the same function with a better-understood cost model.
- Anything from Cosmos DB's internals: not public in the sources I used.

## 8. Verdict on adopting it outright

No. It is an in-memory index structure (plus the LLAMA store, not publicly available as a library), not a storage engine for a Raft state machine. The only open implementation is C++ research code, there is no Rust crate I can verify, its performance advantage did not survive independent measurement, and its page-delta recovery contract (LSS) is not designed for an external replicated log. The lessons are above.
