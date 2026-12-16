# Hash-based high-throughput key-value designs: what Zeta can learn from them

Research note for Zeta (a distributed key-value database in Rust; Raft-replicated nodes running Zeta's own LSM). Group: MICA, cuckoo hashing (MemC3, libcuckoo), Dash and CLHT. Date: 2026-12-17.

## Method and confidence

Read in full as HTML: Dash (https://ar5iv.labs.arxiv.org/html/2003.07302, first 100 000 characters) and the Wormhole paper's comparison against a cuckoo table (https://ar5iv.labs.arxiv.org/html/1805.02200). Read from project pages: libcuckoo (https://github.com/efficient/libcuckoo) and CLHT (https://github.com/LPD-EPFL/CLHT). The MICA PDF (https://files.usenix.org/s3fs-public/cdn/nsdi14-paper-lim.pdf) and the MemC3 PDF (https://www.cs.cmu.edu/~dga/papers/memc3-nsdi2013.pdf) could not be text-extracted here, so their design and numbers are from my memory and are marked **[unverified]**. Own reasoning is marked **[analysis]**. I ran nothing.

## 0. Overview

```
 MICA (per-core partitions, DPDK)         MemC3 / libcuckoo (shared table)
 client --hash--> core k                  bucket = 4 slots [1-byte tag | pointer]
   index: buckets of 8 [tag|offset]       two candidate buckets per key (cuckoo)
   store: circular log (cache) or         readers: version counter, retry
          log + chunked buckets (store)   one writer (MemC3) / fine locks (libcuckoo)
   EREW: only core k touches partition k
 Dash (persistent memory)                 CLHT
   extendible hashing, segments of        bucket = 1 cache line (3 pairs + lock/meta)
   buckets, 1-byte fingerprints,          searches wait-free, updates in place,
   optimistic version locks               fixed size unless the "_res" variants
```

All of these are unordered hash tables or hash-indexed logs. They answer "how fast can a point get or put go" and what must be given up (range scans, bounded space, durability).

## 1. MICA (Lim, Han, Andersen, Kaminsky, NSDI 2014)

All of this section **[unverified: from memory of the paper]**.

1. **Partitioning by key hash to cores (EREW mode).** Each core exclusively reads and writes its partition (exclusive-read exclusive-write): no locks, no atomics, no cache-line bouncing. Clients (or a lightweight steering hash in the NIC, via DPDK and a user-space network stack) send each request to the core that owns the key. A CREW mode lets any core read and only the owner write, to cope with skew.
2. **Lossy hash index in cache mode.** A bucket holds 8 entries of a 16-bit tag and a 48-bit offset into the log; inserts evict the oldest entry in a full bucket. A lookup compares tags, then the key in the log. No allocation, no resize, and memory use is capped by construction. **Store mode** instead chains overflow buckets from a pre-allocated pool so nothing is lost.
3. **Circular log for items.** Writes append; old items are overwritten as the log wraps (cache mode FIFO-ish, or compacted in store mode).
4. **Performance as I remember it:** tens of millions of operations per second per server (on the order of 65 to 77 Mops/s on a dual-socket machine with many 10 GbE ports, small items), about an order of magnitude more than memcached and several times more than the Masstree-style stores of the day. These are network-bound DPDK numbers on 2013 hardware; the value is the design, not the figure. Not durable.
5. **[analysis]** What matters to Zeta: (a) partition-per-core is a clean fit for a deterministic simulator, because each partition is a single-threaded state machine; (b) pre-sized, bounded structures (no resize, no allocation) are exactly CLAUDE.md's rules; (c) the lossy tag-in-bucket idea is a bloom-filter-like index with no false negatives for stored items, but also loses items, so it applies to caches, not to a system of record.

## 2. MemC3 and cuckoo hashing (Fan, Andersen, Kaminsky, NSDI 2013)

**[unverified: from memory]** except where noted.

1. **Optimistic concurrent cuckoo hashing.** 4-way buckets, two candidate buckets per key, a 1-byte tag per slot to avoid reading keys (and so cache lines) on non-matches. **Single writer, many readers**: lock striping with per-bucket version counters; readers read the counter, read the bucket, re-check the counter and retry on change. Inserts find a displacement path in a first phase without modifying the table and then move entries backward along the path, so readers never see a key vanish.
2. **CLOCK instead of LRU** for eviction (one bit per entry, no list pointers, no global lock).
3. **Results as I recall them:** about 3x memcached's throughput and about 30% less memory for small items, on 2013 hardware. Load factors above 90% with 4-way buckets are the usual claim for cuckoo tables of this shape.
4. **libcuckoo** is the later multi-writer, resizable version (header-only C++17, Apache-2.0, 416 commits, about 1.8 k stars; the README lists no benchmarks and no release; maintenance state not visible from the page). No maintained Rust binding that I know of. **[analysis]** In Rust the idiomatic alternatives for a concurrent unordered map are `dashmap`, `scc::HashMap`, `papaya` and `flurry` **[unverified: names only, not examined]**; none is deterministic-simulator-friendly by default (they spawn no threads, but use thread-local epochs or shard locks).
5. **Cuckoo against ordered indexes.** The Wormhole paper compares to a cuckoo hash table on point lookups: Wormhole reached 31% to 67% of its throughput on seven key sets, close to equal on 1 KiB keys (Wormhole paper). So an ordered index can come within a factor 1.5 to 3 of a hash table in memory; a hash table is not a necessary choice for speed alone.

Marcus et al. measured (32-bit keys, `amzn`) a cuckoo map at 115 ns and 1.5 GB against a robin-hood table at 94 ns and 6 GB, a B-tree at 482 ns and 166 MB and RMI at 181 ns and 48 MB (https://ar5iv.labs.arxiv.org/html/2006.12804). So hash tables are fastest for pure point reads but spend 10x to 40x more memory in that setup (different table sizing than MemC3) and cannot do a range.

## 3. Dash (Lu, Hao, Wang, Lo, PVLDB 2020)

Read in full (first 100 000 characters of 111 388). Hash tables for Intel Optane persistent memory (PM), by extending extendible hashing and linear hashing.

- Hardware: Xeon Gold 6252 (24 cores, 2.1 GHz), 768 GB Optane DCPMM in AppDirect mode, 192 GB DRAM, Linux 5.5.3, PMDK 1.7. Compared with CCEH and level hashing ported to real PM.
- Design: segments of buckets under an extendible directory (splitting one segment at a time, so no whole-table rehash and no resize spike); 1-byte fingerprints per slot to skip key compares; per-bucket optimistic version locks (readers do not write, which matters because on PM reader writes of lock words cost write bandwidth); balanced insert (try the less loaded of two buckets), displacement and stash buckets for load factors of about 80% (two stash buckets) to about 90% (four); overflow metadata so negative searches stop early; lazy recovery with a 57 ms constant restart time.
- Results (authors, single machine): up to about 3.9x prior state of the art; single-thread positive search 1.9x CCEH and 2.6x level hashing, negative search 2.4x and 4.4x; inserts similar to CCEH and about 2.5x level hashing; 24 threads, 20% insert: 2.7x CCEH and 9x level hashing; fingerprinting improves negative search about 1.7x (fixed keys) and about 7x (variable-length keys); recovery 57 ms regardless of size against CCEH 113 ms to 1673 ms (40 M to 1.28 G records).
- Status: the numbers need Optane, which Intel has discontinued (section 6 of `ssd-native-kv.md`). Most of the design (fingerprints, optimistic locking, segment-wise growth) is DRAM-valid; the paper shows the optimistic-lock result "scales on DRAM" as well.

## 4. CLHT (David, Guerraoui, Trigonakis, ASPLOS 2015)

From the project page. Cache-line hash table: a bucket is one cache line, so an update touches one line. Searches are read-only and wait-free; updates are in place and need no allocation. Lock-based (CLHT-LB, per-bucket lock) and lock-free (CLHT-LF, an 8-byte snapshot word with a version and a slot-state byte map) variants, and resizable `_res` versions (LB resize copies buckets with gets still served; LF resize takes a global lock). Author-reported on Ivy Bridge: above 50 M operations per second single thread; with 40 threads on two sockets above 2 billion operations per second read-only, above 1 billion with 1% updates, about 900 M with 10%, about 300 M update-only. Limits: fixed bucket count at creation unless resizable; the LF variant may never complete an insert if there is no space; 8-byte keys and values **[analysis: the one-line bucket means keys and values must be word-sized]**; the license text was not visible on the page.

## 5. What this means for Zeta

1. **An in-memory block cache wants a hash table; a memtable wants an ordered map.** First-hand from `lsm/run.rs`: `BlockCache` is 16 shards, each a `Mutex` over a std `HashMap<(run, offset), Arc<Block>>` (SipHash by default) plus a `VecDeque` for first-in-first-out eviction; a hit takes the shard mutex, hashes, probes and clones an `Arc` (an atomic increment on a shared cache line); an insert can grow the map and the deque (allocation on the read-miss path). The comment in the code says FIFO is "enough while the hot set fits". **[analysis]** A fixed-capacity open-addressing or cuckoo table with 1-byte or 2-byte tags in the bucket, sized at startup, with CLOCK eviction (MemC3's choice, also used by SplinterDB per `splinterdb.md`) gives a point-read hit path with no allocation, one or two cache lines and no list manipulation on a hit. This matches the zero-allocation rule and the "bounded everything" rule directly.
2. **Memtable point reads.** An auxiliary hash index (key hash to the newest-version offset) in front of the ordered structure makes `get` a single probe, while scans still use the ordered structure. Cost: a second index to maintain on every insert and some memory (8 to 16 bytes per entry). **[analysis]** Useful only if profiling shows memtable gets are a meaningful share of read time. In the benchmark, a get that finds its key in the memtable (recently written, hot ledger keys) skips every on-disk level, so for ledger workloads hot keys will be there. See `in-memory-ordered-indexes.md` for the ordered side.
3. **Single-writer with optimistic readers is a good fit.** MemC3's design (readers retry on a version counter, one writer) is exactly Zeta's apply-thread-plus-readers shape; no reader writes to shared state, so there is no cache-line bouncing on the read-lock word that today's `RwLock` has. **[analysis]** In safe Rust a seqlock over atomic words is possible for small fixed-size slots (tags and offsets), but reading variable-length data that a writer may overwrite still needs an immutable arena, i.e. append-only memory where published bytes never change. Same conclusion as the memtable note: arena plus offsets.
4. **Avoid resize spikes.** Dash and CLHT-LB resize incrementally or per segment; a std `HashMap` doubles and rehashes in one go, a latency spike on whichever request triggers it (violates R-LAT-3). Pre-size every hash structure from configuration derived from memory size, never grow it on a request path.
5. **Partition per core (MICA) is a design option for the engine as a whole**, not just a table: if the engine were sharded by key hash into per-core memtables with their own runs, apply could run on several cores without locks, deterministically. Costs: scans merge across shards (ordered ranges are essential in Zeta: composite-key range scans, SPEC key model), and the single applied-index tag becomes a vector. Treat as a later experiment tied to the apply thread becoming the bottleneck; see `ssd-native-kv.md` section 1 for KVell, which does this on disk.

## 6. Benchmarks

- Published: above. MICA and MemC3 numbers are from 2013-2014 hardware with network-bound clients; Dash needs Optane; CLHT is a microbenchmark of a table with word-sized keys. None includes durability, ordered scans or variable-length values of 1 KiB.
- Not available to Zeta directly: MICA's DPDK stack (needs NIC passthrough, so not Kubernetes-friendly; the paper's own driver is not maintained **[unverified]**); libcuckoo and CLHT are C or C++ only.
- How Zeta could benchmark it itself: a criterion microbenchmark for the block-cache table: today's 16-shard mutex-guarded std `HashMap` with FIFO (`BlockCache` in `lsm/run.rs`), versus a pre-sized tagged open-addressing table with CLOCK, with 1 to 4 reader threads, 90% hit rate, 4 KiB blocks, measuring ns per get, p99, and allocations per get (target zero). For the memtable hash index: the same harness as `in-memory-ordered-indexes.md` section 4 with the index on and off.

## 7. What Zeta should take

1. **A pre-sized tagged hash table with CLOCK for the block cache** (if profiling shows the cache path matters). Effect: removes per-get allocation and list work, fewer cache lines per hit; throughput gain not quantified here; tail latency better thanks to no resize and no list lock. Effort: small to medium; no format change.
2. **Hash probe in front of the memtable** only after profiling, effort small, no format change.
3. **Optimistic version counters for single-writer, many-reader structures** where data is fixed-width (cache table slots, a block index swap), replacing `RwLock`. Effort small to medium; any `unsafe` needs approval; the atomics-only variant needs none.
4. **Never-resize rule** for every in-memory table (CLAUDE.md "bounded everything" already implies it); document the sizing inputs.
5. **Per-core shard of the engine** as an explicit experiment when the apply thread saturates; it is the MICA and KVell idea and is the largest structural change here; needs a spec decision about the tag vector and cross-shard scans. Effort large.

## 8. What Zeta should not take

- A lossy index or cache-semantic eviction for stored data (MICA cache mode, MemC3 eviction): Zeta is a system of record.
- Dash, CCEH, level hashing: PM-specific persistence code, and Optane is gone.
- CLHT: word-sized keys and values, no ordered access.
- A DPDK user-space network stack: Kubernetes, and the simulator's injected network (R-EXEC-3), rule it out.

## 9. Adopting outright

Not engines; no verdict beyond the above. libcuckoo and CLHT would add C++ to a Rust, simulator-driven code base for a structure that a few hundred lines of safe Rust can reproduce (fixed array, tags, CLOCK).
