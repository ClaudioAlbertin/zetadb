# In-memory ordered indexes: what Zeta can learn from them

Research note for Zeta (a distributed key-value database in Rust whose Raft-replicated nodes run Zeta's own LSM engine). Group: memtable and index structures (Masstree, ART, HOT, START, Wormhole, skip lists, B-trees, and Rust crates). Date: 2026-12-17, updated 2026-12-26.

**Since measured on Zeta (E-0305):** an adaptive radix tree and `crossbeam-skiplist` were both built in place of the B-tree, and neither was adopted. The radix tree was faster at inserts and point reads but slower at scans and flushes; the skiplist was slower at everything on one thread and faster only when several threads commit at once. Through a server neither was clearly faster. The rest of this note is from before that.

## Method and confidence

I read Zeta's `crates/zeta-core/src/lsm/memtable.rs` and ARCHITECTURE.md §3.5 (the code facts in section 1 are first-hand). For the literature I could not extract text from PDFs in this environment, so the facts come from three kinds of source:

- Read in full as HTML: the Wormhole paper (via ar5iv, https://ar5iv.labs.arxiv.org/html/1805.02200) and the SOSD learned-index benchmark paper (https://ar5iv.labs.arxiv.org/html/1911.13014), which also measures ART and a B-tree.
- Seen only as search-engine summaries of the paper or project page (marked "per summary"): ART (https://db.in.tum.de/~leis/papers/ART.pdf), HOT (https://dbis-web1.uibk.ac.at/sites/default/files/2018-06/hot-height-optimized.pdf), Masstree (https://read.seas.harvard.edu/~kohler/pubs/mao12cache.pdf), the Cassandra trie memtable (https://www.vldb.org/pvldb/vol15/p3359-lambov.pdf, with slides at https://svn.apache.org/repos/infra/apachecon/www.apachecon.com/acna2022/slides/03_Lambov_Improving_Cassandras_Performance.pdf), crate pages on GitHub and crates.io.
- Memory: marked **[unverified]**. My own reasoning: **[analysis]**.

I ran nothing. No number below was measured by me, and none were measured on Zeta's workload.

## 0. Overview

```
 Raft apply thread (one writer)                 readers (get, scan: several threads)
        |                                              |
        v   write lock per batch                       v  read lock, copy chunk out
 +--------------------------------------------------------------+
 | Memtable = RwLock<BTreeMap<Vec<u8>, Vec<(seq, Option<Vec<u8>>)>>> |
 |   per new key: key Vec + versions Vec + value Vec (+ node splits)  |
 +--------------------------------------------------------------+
        | freeze (size estimate = key + value + 48 per entry)
        v
   flush: walk in key order, newest version only -> sorted run (4 KiB blocks)

 Candidate replacements, by what they trade:
   skip list (RocksDB, Pebble, skl)   pointer per entry, easy lock-free reads, cache-unfriendly
   ART / HOT / trie (Cassandra)        shares prefixes, ordered, fewer cache misses, node-size classes
   Masstree / Wormhole                 built for many concurrent writers: Zeta has one
   arena + offsets (any index)         removes per-insert allocation: the real rule violation
```

## 1. What Zeta's memtable is, and what it must do

First-hand from `memtable.rs`:

1. One `RwLock<BTreeMap<Vec<u8>, Vec<(u64, Option<Vec<u8>>)>>>`. `apply` takes the write lock once per Raft batch and pushes one `(seq, slot)` per key; `get` and `chunk` take the read lock. `chunk` clones the keys and values it returns so no lock is held while the caller works.
2. A new key allocates three times (key `Vec`, versions `Vec`, value `Vec`), plus BTreeMap leaf node allocation and splits. An update to an existing key allocates the value and may regrow the versions `Vec`. This is the "allocation per insert" that CLAUDE.md's "no allocation on hot paths" rule forbids.
3. The size estimate is `key + value + 48`. **[analysis]** The real per-entry overhead is larger. A `Vec` header is 24 bytes (key) plus 24 (versions), each version is a 32-byte tuple (8 + a 24-byte `Option<Vec>`), a BTreeMap leaf is on average well under full, and glibc rounds each of the three heap blocks to 16 bytes with an 8-byte header and a 32-byte minimum chunk. I estimate 130 to 170 bytes per small entry against the 48 accounted. For 1 KiB values this is a 10 to 15% error; for 100-byte ledger-style values the memtable would hold roughly twice its nominal memory. Worth a one-hour measurement, and cheap to fix by counting real allocation.
4. What the structure needs, from ARCHITECTURE §3.5 and SPEC: one writer; several readers during a write; ordered iteration forwards and backwards with bounds; several versions per key by sequence number; a hard size bound (freeze at a limit); a sorted walk at flush; everything deterministic under the simulator (no hidden threads); and composite tuple keys (SPEC key model near line 148: prefix and range queries on tuple components) that share long prefixes, since keys carry keyspace, index and tuple components.

**[analysis]** The single writer is decisive. The headline results of Masstree, Wormhole, ART-OLC and `skl` are about many concurrent writers. Zeta needs only single-thread insert speed, point lookup, ordered iteration, memory per key, and reads that are not blocked by the writer. That is a much easier problem and it favours simple structures.

## 2. The structures

### 2.1 Skip list (RocksDB's inline skiplist, Pebble's arena skiplist)

- RocksDB's default memtable is an inline skip list: about 1.33 pointers per entry, key and value stored in one arena allocation, concurrent insert by compare-and-swap, reads lock-free. Hash and vector memtables exist but only the skip list supports concurrent insert, and hash memtables are poor at multi-prefix scans (https://github.com/facebook/rocksdb/wiki/MemTable, already summarised in `research/rocksdb.md` §1.3).
- Pebble copies the arena skip list design, with a fixed-size arena (see `research/pebble.md`).
- Cost: every level hop is a dependent pointer load, so lookups touch many cache lines. The Cassandra team, who replaced a skip list, measured exactly this (2.4 below).
- A skip list is the one structure where a lock-free, single-writer, many-reader design is short (the LevelDB memtable is about 400 lines of C++): writers publish a node by a release store of its next pointers, readers only load. It still needs `unsafe` in Rust, or a pre-sized array of atomics as nodes.

### 2.2 Masstree (Mao, Kohler, Morris, EuroSys 2012)

- A trie with fanout 2^64 whose each node is a B+ tree keyed by an 8-byte slice of the key; long shared prefixes become deeper layers. Readers never write (version counters, optimistic validation); writers lock a node. Per summary: 6 to 10 million operations per second on 16 cores with network and logging, comparable to memcached and above MongoDB, VoltDB and Redis (https://highscalability.com/masstree-much-faster-than-mongodb-voltdb-redis-and-competiti/, secondary; abstract at the Harvard link above). I did not obtain a get/put breakdown.
- Silo (SOSP 2013) uses Masstree as its index and adds epoch-based commit and snapshot epochs for read-only transactions **[unverified: from memory]**. The transferable idea is the epoch as a coarse snapshot unit, which Zeta already has in the sequence number.
- Memory: the Wormhole paper measured Masstree using significantly more memory than the B+ tree and skip list except for very short keys (Wormhole paper, memory paragraph, read in full).
- **[analysis]** Built for concurrent writers and for CPU cache efficiency at 16+ cores. Zeta's apply is one thread. Not worth its C++-style optimistic machinery. No maintained Rust port that I could confirm.

### 2.3 Adaptive Radix Tree, HOT, START

- ART (Leis, Kemper, Neumann, ICDE 2013): radix tree with four node sizes (4, 16, 48, 256 children), path compression and lazy expansion, keys in binary-comparable form. Per summary: worst case 52 bytes per key, as low as 8.1 bytes per key in practice, and faster than FAST and CSB+-trees in lookups. In SOSD (read in full), 200 M 64-bit keys: ART 112 to 391 ns per lookup with 25% size overhead against 591 to 608 ns and 16% for a B-tree and 784 to 804 ns for binary search (https://ar5iv.labs.arxiv.org/html/1911.13014; 200M keys, read-only, single thread, in memory). Ordered iteration is native and cheap.
- ART's costs for Zeta **[analysis]**: node growth (4 to 16 to 48 to 256) is an allocation unless nodes come from per-size free lists inside a pre-sized arena; variable-length keys need a terminator or prefix-free encoding; skewed or sparse data degrades toward 256-wide nodes of 2 KB with few children (the "ART uses much more on short keys" effect noted by the Wormhole authors).
- HOT (Binna et al., SIGMOD 2018): varies how many key bits each node examines so every node has high fanout (compound nodes up to 32 entries, SIMD partial-key search), minimal tree height proven in the TODS 2022 version. Per summary it reduces space against ART and is competitive in speed. The reference code is C++ and needs x86 BMI2/AVX2 (PEXT) **[unverified]**, so a portable Rust port would lose the main trick and Zeta must run on ARM nodes as well. Not recommended.
- START (self-tuning ART, ICDE workshops 2020) adapts the node layout at run time **[unverified: from memory]**; complexity with no evidence for a single-writer memtable.
- **Cassandra 5.0 trie memtable** is the best field evidence for replacing a skip list by a trie in an LSM memtable: against the skip list it showed 1.8x faster random reads, 2.5x faster single-threaded inserts and 25 to 35% more data in the same heap on a 10 M entry microbenchmark, and above 2x sustained throughput with 2.5x less GC time in a 90:10 write test (ApacheCon slides, author-published, JVM, so allocation and GC cost are part of the win) (https://cassandra.apache.org/_/blog/Apache-Cassandra-5.0-Features-Trie-Memtables-and-Trie-Indexed-SSTables.html). Part of the gain is JVM allocation and GC, which Zeta does not have, so expect less, but the prefix sharing and cache behaviour carry over.

### 2.4 Wormhole (Wu, Ni, Jiang, EuroSys 2019)

Read in full (ar5iv above). Leaf nodes are sorted B+-tree-like arrays of keys; a hash table over "anchor" prefixes (a trie of anchors flattened into hashing) finds the leaf in O(log L), L the key length, instead of O(log N).

- Hardware: two 16-core Xeon E5-2697A v4, 256 GB, one NUMA node, hyper-threading off; keys 8 B to 1 KiB; Amazon review keys (142 M keys, 40 B average) and URL keys (192 M, 82 B).
- Lookups, one thread, Az1: Wormhole 1.27 Mops/s against ART 0.83 (second best). At 16 threads: 19.5 Mops/s, 43% above ART. Across eight key sets, 1.3x to 4.2x faster than the best other index; maximum 8.4x over a skip list, 4.9x over a B+ tree, 4.3x over ART, 6.6x over Masstree. Range scans up to 100 keys: only 1.05x to 1.59x faster than a B+ tree. Compared with a cuckoo hash table, 31% to 67% of its throughput.
- Memory: no per-key figure; comparable to B+ tree and skip list.
- Weakness that matters to Zeta: performance depends on anchor length. A test with long shared prefixes (512 B) dropped Wormhole from about 78% of hash-table throughput to about 40%. Zeta's composite keys share long prefixes. Writers also serialise on one mutex over the hash table and copy it (two copies, QSBR grace period).
- C only. **[analysis]** Strong for read-heavy ordered stores with many threads; wrong shape for a single-writer memtable with long common prefixes, and the structure is too intricate for a small, simulator-friendly code base.

### 2.5 B-trees and the Rust standard library

- `std::collections::BTreeMap` is a cache-friendly B-tree (node capacity 11, linear search in nodes). Compared with a skip list, it does fewer dependent loads per lookup; SOSD's B-tree numbers above are for a read-optimised B-tree and are not std's.
- SplinterDB uses a concurrent B-tree memtable with hand-over-hand locking (see `research/splinterdb.md`). LMDB-style trees are discussed in `research/lmdb-mdbx.md`.
- **[analysis]** BTreeMap is a sound ordered structure; Zeta's real problem is not the tree but what hangs off it (three `Vec`s per key) and the lock. Swapping the tree without fixing the entry layout would not fix the rule violation.

### 2.6 The batch-sorted alternative

**[analysis]** Raft apply already delivers each commit as a sorted `BTreeMap` of writes. A memtable could keep each batch as a sorted array in a bump arena (a tiny run) and merge small runs geometrically, with one hash index (key hash to latest offset) for point reads. This is the "log plus hash index" shape of MICA and KVell (see `hash-kv-designs.md`, `ssd-native-kv.md`). Scans must merge the mini-runs, and writes are copied during merges, so it only wins if point reads dominate. Not recommended before profiling; listed so that nobody rediscovers it.

## 3. Rust options

| Crate | What | State (as seen) | Fit for Zeta |
|---|---|---|---|
| `std::BTreeMap` | ordered, single-threaded | in use | needs the entry layout fix, not replacement |
| `crossbeam-skiplist` 0.1.3 | lock-free skip list, `SkipMap` | updated 2024-01-08, MIT/Apache, about 22 M downloads, MSRV 1.74 (https://crates.io/api/v1/crates/crossbeam-skiplist); 116 open issues on the monorepo, one titled "SkipList Memory Release Issue" (#540) | one heap node per entry, epoch-based reclamation (global collector, thread-local state, harder to run under a simulator), no arena, no version support. Reject for the no-allocation rule. |
| `skl` 0.22 | lock-free arena skip list "for MVCC memtables", multiple versions per key built in, heap or mmap arena, Miri-tested, MIT/Apache | 67 stars, no releases listed, no benchmark numbers on the page (https://github.com/al8n/skl); on-disk mode explicitly not crash-safe | the closest ready-made match: arena, bounded, versions. A new dependency with third-party `unsafe`; needs human approval; evaluate behind a microbenchmark. |
| `congee` | concurrent ART (ART-OLC), SIMD | 397 commits, MIT, claims about 150 Mops/s on 32 cores; **keys limited to 8 bytes** (https://github.com/XiangpengHao/congee) | not usable for variable-length keys |
| `fastskip`, `skiplist-rust`, `mmdb` skiplist | assorted arena skip lists | very new, unknown quality **[unverified: only crate-page descriptions]** | do not rely on |

Thread and clock use: any crate that spawns threads or reads the clock inside a memtable would break R-EXEC-3. None of the above spawn threads, but `crossbeam-epoch` keeps global and per-thread state **[unverified: from memory of its design]**.

## 4. Benchmarks

- Published numbers above: Wormhole (own hardware, read in full), SOSD (read in full), Cassandra (author-published), Masstree and ART (per summary). None used Zeta's key shape (long shared prefixes, 1 KiB values, one writer), and none used versions.
- No published head-to-head of skip list versus ART versus B-tree as an LSM memtable in Rust exists that I could find. RocksDB ships `memtablerep_bench` (skiplist, hash and vector) for the C++ case (https://sources.debian.org/src/rocksdb/9.11.2-1/memtable/memtablerep_bench.cc). A VLDB paper comparing 11 LSM write-buffer implementations concludes that no single buffer wins across workloads (https://www.vldb.org/pvldb/vol20/p784-chen.pdf; seen in search results only, **[unverified]**).
- How Zeta should benchmark it itself: a criterion microbenchmark in the bench crate, no server needed. Compare `BTreeMap` (today), a candidate arena index, and `skl` (a dev-dependency only, after approval) with one writer thread and 0 and 4 reader threads; 24-byte keys with a 16-byte common prefix and 100-byte and 1 KiB values; a 64 MiB capacity; measure inserts per second, ns per get, ns per 100-key scan, bytes per entry from the allocator, and the p99 of a get that overlaps a write. Run it once under the allocation counter used elsewhere in the project, because the point is zero allocations after warm-up.

## 5. What Zeta should take

Ranked. Expected effects are **[analysis]** unless a number is cited; none is measured on Zeta. None changes the on-disk format or wire protocol (the memtable is volatile). A new crate or `unsafe` needs approval (CLAUDE.md).

1. **Measure first, and fix the size accounting.** Profile apply: how many ns per entry go to allocation, the lock and the tree, and how far the estimate `key + value + 48` is below real memory. If small values are common (ledgers), memtables hold far less than the configured size, so flush frequency and write amplification are higher than designed. Effort: hours. No format change.
2. **Arena layout, whatever the index.** Put key, value and a version chain into one pre-sized bump arena with `u32` offsets; each entry is `[seq, flags, key_len, value_len, next_version, key, value]`, newest version first. Drops the three `Vec`s and the per-key versions `Vec`, makes memory exactly countable, makes freeing a freeze a single `drop`, and removes allocation from apply. Index stays a `BTreeMap<ArenaKey, offset>` at first (leaf nodes still allocate, amortised over about 6 to 11 inserts), then a pooled index if profiling says so. Effort: small to medium, safe Rust. Evidence: RocksDB and Pebble both do this; the Cassandra gain partly comes from the same effect.
3. **A pre-sized, node-pooled ordered index** (an ART with per-size-class free lists in the arena, or a B+ tree in a node pool addressed by `u32`), safe Rust, single writer, lock outside. The Cassandra trie result (1.8x reads, 2.5x inserts, 25 to 35% denser against a skip list) is the best evidence, and Zeta's composite keys share prefixes. Effort: medium to large. Do it only if step 1 shows the tree binds.
4. **Lock-free reads** only if reader p99 during apply is a measured problem (the write lock is held for a whole batch). The cheapest route is `skl` or a single-writer skip list with atomics (needs approval for the dependency or an `UNSAFE.md` entry); a safe fallback is to apply a batch in short lock holds. Effort: medium.
5. **Scan fast path**: `chunk` clones every returned key and value under the read lock. Returning borrowed slices from an immutable frozen memtable (no lock needed once frozen) removes copies for flush-time and for reads of frozen memtables. Effort: small.

## 6. What Zeta should not take

- Masstree, Wormhole, ART-OLC, `congee`: built for concurrent writers, long-prefix weakness (Wormhole), 8-byte keys only (congee), C or C++ only.
- HOT: SIMD (BMI2) dependence, C++.
- `crossbeam-skiplist`: allocates per node, epoch GC, no versions; the opposite of the arena goal.
- Learned or hash memtables: unordered memtables hurt scans (RocksDB wiki), and Zeta needs ordered ranges for composite keys.

## 7. Adopting a third-party component outright

There is no engine here to adopt. For the memtable alone: `skl` is the only ready-made component that matches the arena and MVCC requirements, but it is a small, young crate (67 stars at the time of the fetch, no benchmarks published), brings third-party `unsafe`, and has concurrent writers that Zeta does not need. A project-owned 300 to 500 line arena index is, in my judgement **[analysis]**, a better fit than the dependency, and easier to run under the simulator. License of the options: MIT or Apache-2.0 for all three crates.
