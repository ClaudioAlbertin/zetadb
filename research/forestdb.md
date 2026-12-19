# ForestDB: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust whose Raft log is its only WAL. ForestDB is Couchbase's C++ embedded key-value engine (Apache 2.0), designed for variable-length string keys on SSD, with an append-only file and an HB+-trie index. Date: 2026-12-17.

## Method and confidence

Read: the ForestDB wiki home and Implementation Details (https://github.com/couchbase/forestdb/wiki/Implementation-Details), the Couchbase beta announcement as search snippets (https://www.couchbase.com/blog/next-generation-storage-engine-couchbase-server-and-couchbase-lite-forestdb-now-available-beta/), the wiki Performance Results page (https://github.com/couchbase/forestdb/wiki/Performance-Results; it contains only "will be available soon"), and a 2022 flash-storage survey snippet (https://arxiv.org/pdf/2205.07975). **I could not retrieve the paper's evaluation tables** (Ahn et al., "ForestDB: A Fast Key-Value Storage System for Variable-Length String Keys", IEEE Transactions on Computers, 2016) because the host was unreachable and no PDF was accessible. HB+-trie details below are from memory **[unverified]** unless cited. Nothing was run.

## 0. Shape

```mermaid
flowchart TD
  M["mutation"] -->|"append to doc area of the file (log-structured, never in place)"| WI["in-memory WAL index: hash(key) to offset, hash(seqno) to offset"]
  WI -->|"flushed to main index when entry count passes a threshold"| MI["main index: HB+-trie"]
  MI --> TK["key split into fixed-size chunks (e.g. 8 bytes), trie node k = a whole B+tree indexing chunk k of the keys that share the preceding chunks, leaves point to a doc or deeper tree"]
  TK --> EX["key abcdefgh-ijklmnop: tree0[abcdefgh] to tree1[ijklmnop] to doc"]
  FILE["file = append-only sequence of 4 KB blocks: docs, B+tree nodes, headers, every node/doc/header has CRC-32, each block ends with a type byte"]
  COMMIT["commit = append a DB header block, recovery = scan backwards to last valid header"]
  COMP["compaction = copy live docs/nodes to a new file, switch (auto, by stale ratio)"]
```

## 1. Architecture

1. **Append-only copy-on-write**: "ForestDB does not allow in-place updates" (wiki). A changed B+tree node is rewritten at the end of the file and the old one is invalidated. Like CouchDB's couchstore, this means every update rewrites the path from leaf to root, so write amplification is proportional to tree height unless the WAL index batches updates (below).
2. **WAL index (write buffer)**: mutations are appended and recorded in in-memory hash tables keyed by key hash and sequence number. When the entry count exceeds a threshold, checked at commit, the buffered entries are applied to the main indexes in one batch (wiki). Batching amortises the path rewrite across many keys, which is the main reason it beats couchstore.
3. **HB+-trie**: addresses the weakness of B+trees on long variable-length keys, where comparing and storing whole keys at every level wastes space and I/O. Each trie level is one chunk of the key; a B+tree per node orders the chunks. Shared prefixes are stored once, and the lookup depth depends on the number of distinct chunk prefixes, not on key length. **[unverified]** The authors report fewer block reads for long keys (they target keys of tens to hundreds of bytes such as URLs and paths). Dense short keys (8-16 bytes) gain nothing: the trie degenerates to one or two B+trees.
4. **Block cache**: a global LRU list over open files, with a per-file AVL tree of dirty blocks written back in ascending offset order, and optional direct I/O (wiki).
5. **Crash recovery**: on a damaged tail, scan backwards for the last valid header, then rebuild WAL index entries up to it; CRC-32 on every node, document and header (wiki). Recovery time is proportional to the amount appended since the last index flush, not to database size.
6. **Compaction**: required to reclaim the append-only garbage. It copies live data to a new file and can run in the background; a stale-ratio trigger exists **[unverified]**. During compaction the file doubles in size on disk, a recurrent complaint **[unverified]**.
7. **Variants**: a sequence-number B+tree alongside the key index (for Couchbase's change feeds), and snapshots/MVCC via old file headers **[unverified]**.
8. **Status**: last release 1.2 in May 2016 (wiki). Couchbase moved to Magma (an LSM) for its next-generation storage engine **[unverified, from memory]**, which is itself informative: ForestDB was superseded in its own home product.

## 2. Benchmarks

| Source | Claim | Quality |
|---|---|---|
| Couchbase beta announcement (vendor) | over 2x better write throughput than LevelDB and RocksDB at one batch size; refers to a results page that was never filled in | Vendor; hardware, key size and durability not stated. Cannot be compared. |
| IEEE ToC paper abstract (authors) | outperforms Couchbase's previous engine, LevelDB and RocksDB in operations per second and disk writes per update | Authors; tables not read by me. |
| Wiki Performance Results | empty | none |
| ForestDB-Benchmark repo (couchbaselabs) | a harness covering ForestDB, Couchstore, LevelDB, RocksDB, WiredTiger | the tool exists; the repository has been dormant for years (search snippet) |

There are therefore **no verifiable published numbers** for ForestDB. The benchmarks date from 2014-2016 against LevelDB/RocksDB versions that predate most of RocksDB's later tuning, so even the authors' claim is not evidence about today's engines.

**How Zeta could benchmark it**: it is C++ with CMake, needs Snappy and optionally jemalloc; there is no maintained Rust binding I know of **[unverified]**. Running couchbaselabs/ForestDB-Benchmark in a Linux Docker container is feasible but the effort is high and the information value low. I would not spend the time: the paper's own claims are old, and the design is not a candidate for adoption.

## 3. What Zeta should take

1. **Batching updates in an in-memory write index before touching the on-disk structure (already done by Zeta's memtable).** Nothing new, but it confirms the principle: an append-only B-tree without a write buffer pays full path rewrite per commit; with a buffer it is tolerable.
2. **Prefix-chunked indexing for long keys (M effort, in-memory structure only).** If Zeta's keys grow long (composite keys: tenant/table/id), the in-memory block index stores one separator key per 4 KiB block. Prefix truncation of separators (as redb 4.3 and canopydb do) delivers most of the HB+-trie benefit for the index at a fraction of the complexity. Expected effect: a smaller resident index, no change on disk if separators are only in the block index. **[analysis]** Measure the resident index size at 100 B keys first.
3. **Recovery by backward scan for the last valid header (already equivalent to Zeta's manifest + Raft log recovery).** No change.

## 4. What Zeta should not take

- The HB+-trie itself: complex, tuned for long string keys, rewritten paths on every update, no public evidence of benefit on 16-64 byte hash-partitioned keys, and the engine was retired by its owner.
- Append-only B-tree with whole-file compaction: needs 2x disk during compaction and produces a long, bursty compaction, the opposite of low tail latency. LSM compaction can be incremental and rate-limited.

## 5. Verdict on adopting outright

No. C++ only, unmaintained since 2016, brings its own WAL and caches, no pluggable file system for simulation, and published numbers cannot be verified. Nothing to adopt; the only transferable idea (separator prefix compression) is small and independent.
