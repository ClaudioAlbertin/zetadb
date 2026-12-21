# RocksDB: what Zeta can learn from it

Research note for Zeta (stage 2: Raft-replicated nodes whose state machine is Zeta's own LSM, with the Raft log as the only WAL). Date: 2026-12-17, extended 2026-12-21.

Method and confidence: facts come from the RocksDB wiki, the headers on the `main` branch (`include/rocksdb/options.h`, `table.h`), the RocksDB blog, and two papers whose full text I read: Dong et al., "Optimizing Space Amplification in RocksDB" (CIDR 2017, cited as CIDR17) and Dong, Kryczka, Jin, Stumm, "Evolution of Development Priorities in Key-value Stores Serving Large-scale Applications: The RocksDB Experience" (FAST 2021, cited as FAST21). The write-stall, flush and compaction-picking material in section 5 and parts of section 4 folds in an earlier note of mine, which read `column_family.cc`, `write_controller.cc`, `compaction_picker_level.cc`, `db_impl_compaction_flush.cc`, `flush_job.cc` and `writable_file_writer.cc`. I did not re-read those source files in this pass; the earlier tags carry over, and anything it had marked from memory is **[unverified]** here too. Items marked **[unverified]** come from memory or secondary summaries (wiki pages were summarised by a small model, so exact numbers on them should be re-checked before they go in the spec). Items marked **[analysis]** are my own reasoning. `main` is ahead of released versions (the header lists `format_version` 8 as latest), so defaults quoted from it may differ in a release Zeta would compare against. Nothing here was measured by me.

Zeta today, for orientation (SPEC §5, ARCHITECTURE §3.5): LSM without its own WAL (applied Raft index is the durable tag); BTreeMap memtable with versions; 4 KiB blocks with CRC-32C, block index and bloom filter in memory, footer; block cache; leveled compaction (L0 overlapping, L1 = 4 memtables, ratio 10, one run at a time round-robin, trivial moves, output cut at a memtable size); manifest rewritten whole on each change; all I/O, time and threads injected so the simulator can run it. Leveled compaction was merged on 2026-12-16 (E-0057); before that, Zeta merged size-tiered.

## 0. Summary of the shape of RocksDB

```mermaid
flowchart TD
  W["writers"] -->|"write group: leader batches followers' WriteBatches"| WAL["WAL (log::Writer, 32 KiB blocks, CRC per fragment), fsync per sync write or never (disableWAL)"]
  WAL --> AM["active memtable (inline skiplist, arena, seqno per entry)"]
  AM -->|"full"| IM["immutable memtables"]
  IM -->|"flush (HIGH pool, IO_HIGH), merges >= min_write_buffer_number_to_merge memtables"| L0["L0: overlapping files"]
  L0 -->|"compaction (LOW pool)"| LN["L1 ... Ln (sorted, non-overlapping, ratio 10)"]
  RD["reads: memtable, then immutables, then L0 (newest first), then L1..Ln (one file per level via binary search)"]
  SST["SST = data blocks (4 KiB, restarts every 16 keys) + filter + index + footer + checksums"]
  MAN["MANIFEST = append-only log of VersionEdits, CURRENT points at the live MANIFEST"]
  BC["block cache (LRU or HyperClock) + OS page cache, WriteController slows/stops writers on debt"]
```

Scale of the thing: `options.h` plus the column-family and table options number in the hundreds. FAST21 sampled 39 ZippyDB deployments at Meta and found over 25 distinct configurations. That is the opposite of Zeta's zero-config goal (R-K8S-4) and the main lesson of section 9.

## 1. Architecture and write path

### 1.1 WAL

- One log per DB (shared across column families) and a new log file whenever a column family is flushed. A WAL is deleted (or archived) once every column family has flushed past its largest sequence number. Source: https://github.com/facebook/rocksdb/wiki/Write-Ahead-Log-(WAL)
- Relevant options: `disableWAL` (per write), `manual_wal_flush`, `wal_dir`, `max_total_wal_size` (0 means 4 x the sum of memtable sizes; only matters with several column families), `wal_bytes_per_sync` (0 = off), `wal_compression` (default none), `track_and_verify_wals` (experimental, default false). Source: `options.h`.
- FAST21 says the WAL treatment had to be made configurable because distributed users replicate and many do not need it: they introduced synchronous, buffered (written in the background at low priority) and no-WAL modes, and say that systems with their own replication log (their example is Paxos) "do not need RocksDB WAL at all". This is Zeta's design (E-0046), and the paper is evidence that it is a recognised pattern, not a hack. Source: FAST21 §4 "WAL treatment".
- Consequence when the WAL is off: the **flush must become atomic across column families**, else a crash leaves the families at different points. `atomic_flush` (default false) does this: all targeted memtables flush and install in one MANIFEST record; the wiki says it is unnecessary if the WAL is always on. Source: https://github.com/facebook/rocksdb/wiki/Atomic-flush . **[analysis]** Zeta's single tag per engine plays the role of atomic flush: one applied index for the whole engine, installed in one manifest change. Keep it that way if keyspaces ever become separate structures inside the engine.

### 1.2 Write groups, pipelining, concurrent memtable writes

- Default: writers queue; the head becomes **group leader**, writes the WAL for the whole group (one fsync for many writers), and with `allow_concurrent_memtable_write` (default true) followers insert into the memtable in parallel. `enable_write_thread_adaptive_yield` (default true) makes waiters spin briefly before blocking. Source: `options.h`, https://github.com/facebook/rocksdb/wiki/MemTable
- `enable_pipelined_write` (default false, since 5.5): the next group's WAL write overlaps the previous group's memtable write. Reported gain about 20% (db_bench on ramfs, concurrent writers) to about 30% (tmpfs, 8 writers), only with the WAL on and compaction not the bottleneck. Source: https://github.com/facebook/rocksdb/wiki/Pipelined-Write
- `unordered_write` (default false) trades snapshot immutability for throughput; `two_write_queues` (default false) lets two-phase-commit "prepare" writes skip the memtable queue. Source: `options.h`.
- Pebble drops the leader/follower group for a **commit queue**: each batch is written to the WAL individually and sequence numbers are published in order. Source: https://github.com/cockroachdb/pebble/blob/master/docs/rocksdb.md
- **[analysis]** None of this applies to Zeta: apply is a single ordered thread fed by the Raft log, which already does group commit and fixes the order. The write path is one thread inserting batches into a BTreeMap. What matters for Zeta is only the cost per batch in the memtable (allocation, version entries), not concurrency control.

### 1.3 Memtables

- Default `SkipListFactory`, about 1.33 pointers per entry, supports concurrent insert and insert-with-hint. Alternatives: `HashSkipList` and `HashLinkList` (bucketed by `prefix_extractor`; fast within a prefix, slow and memory-hungry for ordered full scans and flush; no concurrent insert), `Vector` (append, sort at flush). Only the skiplist supports concurrent writes. Source: https://github.com/facebook/rocksdb/wiki/MemTable
- Defaults: `write_buffer_size` 64 MiB, `max_write_buffer_number` 2, `min_write_buffer_number_to_merge` 1, `db_write_buffer_size` 0 (off), `write_buffer_manager` null (when set it overrides `db_write_buffer_size`). Memtable memory comes from an arena; the inline skiplist stores the key and value in the node allocation, so one allocation per entry from the arena, freed all at once when the memtable dies. **[unverified detail: inline skiplist and arena block sizes, from memory]**
- `memtable_prefix_bloom_size_ratio` adds a bloom filter over memtable prefixes (default 0, off). **[unverified]**
- Pebble: fixed-size arena memtable (default 4 MiB, grown from 256 KiB per its options), and an oversized batch becomes an immutable "flushable batch" instead of growing the memtable. It states that RocksDB's growth can exhaust memory and cause a restart loop during WAL replay. Source: Pebble `docs/rocksdb.md`, `options.go`. **[analysis]** That failure mode (WAL replay bigger than memory) cannot happen in Zeta because replay is bounded by Raft apply batches; but a single huge Raft entry applied into a memtable is the analogue: cap the entry size or let a big write bypass the memtable (see ingestion, 6.4).

### 1.4 Sequence numbers and snapshots

- Every key written gets a 56-bit sequence number; the internal key is `user_key | seqno<<8 | type` where type is value, delete, single-delete, merge, range-delete, etc. A snapshot is just a remembered sequence number; compaction keeps, for each user key, the newest version plus any version some live snapshot can still see, and drops the rest. **[unverified: internal-key layout from memory]**
- **[analysis]** This is the same structure as Zeta's "every version tagged with a commit sequence number", so Zeta has the model. The difference is that RocksDB's seqno is a local, dense counter, while Zeta's MVCC visibility will need HLC timestamps (section 7.3).

## 2. Read path

### 2.1 Point lookup

- Order: active memtable, immutable memtables (newest first), L0 files newest first (each can contain the key because they overlap), then at most one file per level L1+ found by binary search over file boundaries; fractional cascading (per-file hints into the next level) narrows that search. Bloom/ribbon filter checked before touching a data block. **[unverified: fractional cascading details]**
- FAST21 Table 3, RocksDB 5.9, with bloom filters: I/O per `Get` 0.99 (leveled), 1.03 (tiered/universal), 1.16 (FIFO); without bloom filters 1.7, 3.39, 528; I/O per iterator seek 1.84, 4.80, 967. Write amplification 16.07, 4.8, 2.14; the two overhead columns (my extraction did not keep their labels; the paper's text says space overhead) 9.8% / 94.4% for leveled/tiered. Source: FAST21 Table 3.
- CIDR17 does **not** use a bloom filter at the last level: that filter is about 9x as large as all upper-level filters combined, it only saves reads for keys that do not exist, and measured benefit was small. This became `optimize_filters_for_hits` (TiKV sets it true for its default CF). **[analysis]** Not safe blindly for Zeta: a ledger insert that checks for an existing key or a unique-index probe (the W2 pattern in BENCHMARKS) is exactly a negative lookup. Decide per workload with a benchmark.

### 2.2 Iterators, prefix seek, filters

- A `MergingIterator` (heap) over memtables, every L0 file and one level iterator per deeper level. Pebble notes the cost of virtual calls in this path and uses a concrete `internalIterator` API with `SeekPrefixGE` and bounds set via `SetBounds`. Source: Pebble `docs/rocksdb.md`.
- Prefix bloom: `prefix_extractor` lets a filter cover key prefixes, so a prefix seek skips files. CIDR17 §4 describes MyRocks using it for index prefix scans; FAST21 lists prefix blooms and applying the bloom before the index lookup as CPU reductions. For Zeta, a keyspace/partition prefix or "record key prefix inside an index" is the natural extractor. **[analysis]**
- Bloom vs Ribbon (blog, 2021): Ribbon saves about 30% filter memory (27% at 100 M keys per filter) at 3-4x the CPU; construction 140 ns/key vs 32, queries about 600 vs 500 ns/key; construction temp memory about 230 bits/key vs 75. Break-even: use Ribbon for filters that live in memory longer than about 3,235 s, Bloom for short-lived ones. `NewRibbonFilterPolicy` takes a minimum level so L0 and L1 keep Bloom (since 6.24). Both are readable under either policy. Source: https://rocksdb.org/blog/2021/12/29/ribbon-filter.html
- Defaults (header): `whole_key_filtering` true, `optimize_filters_for_memory` true (about 10% memory saving with jemalloc, 1-2% more disk), `detect_filter_construct_corruption` false (30% more construction time).

### 2.3 Partitioned index and filters

- A 256 MiB SST has index plus filter of roughly 0.5-5 MB, against 4-32 KB data blocks; a miss then loads megabytes of metadata for a few KB of data, and metadata evicts data blocks. Partitioned index/filter splits them (`index_type = kTwoLevelIndexSearch`, `partition_filters = true`, `metadata_block_size` 4096), with a top-level index of about 0.1-1% of the size, pinned (`pin_top_level_index_and_filter`, now defaulting to the "all" tier). Source: https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters
- Numbers from the wiki: SSD LinkBench, 300 GB DB, cache shrinking from 6 GB to 2 GB dropped throughput from 38k to 23k tps without partitioning and to 30k tps with it; HDD, emulated 100 TB DB, 11x throughput. No tail-latency figure is published there.
- **[analysis]** Zeta keeps the whole index and filter in memory per file. That is simple and gives predictable reads, but memory grows linearly with data and, with R-STOR-5 (thousands of partition replicas per node), becomes the budget. A two-level index with a pinned top level is the standard way out; it is not needed for the first benchmarks.

### 2.4 Block cache

- Sharded (default max 64 shards, minimum shard capacity 512 KB); default `LRUCache` capacity 32 MiB (8 MiB before 8.2). Each shard has its own mutex, and lookups take it because they update LRU metadata. `HyperClockCacheOptions` gives a lock-free clock cache; the wiki calls it "for advanced usage only". Source: https://github.com/facebook/rocksdb/wiki/Block-Cache
- Priority pool: with `high_pri_pool_ratio`, index, filter and dictionary blocks enter a high-priority pool and data blocks the low one; `cache_index_and_filter_blocks` (default false: loaded at table open, outside the cache, bounded only by `max_open_files`) set true plus `..._with_high_priority` puts them in the cache. `strict_capacity_limit` false (default) lets pinned blocks push the cache over capacity (OOM risk); true makes reads fail instead. Source: same page.
- Kafka Streams hit exactly this: default RocksDB uses a 50 MB block cache per store, so memory scales with the number of stores. Their bounded configuration shares one `LRUCache` and one `WriteBufferManager` across all stores, with `cacheIndexAndFilterBlocks` and `..._WithHighPriority` and `pinTopLevelIndexAndFilter`, and warns about unclosed iterators growing memory without bound and about glibc malloc fragmentation (use jemalloc). Source: https://docs.confluent.io/platform/current/streams/developer-guide/memory-mgmt.html
- `HyperClockCache` performance numbers: I could not retrieve the blog post (404), so none here. **[unverified]** My recollection is that the main claim is better scaling under many reader threads than the mutex-sharded LRU; that is irrelevant if Zeta's cache is single-writer per shard.

### 2.5 I/O mechanics: readahead, async, direct, mmap

- Iterator readahead starts after a few sequential block reads and doubles (RocksDB's auto readahead, initial 8 KiB up to `max_auto_readahead_size` 256 KiB **[unverified: numbers from memory]**). Zeta already does a similar ramp (1 block doubling to 64 blocks = 256 KiB).
- `compaction_readahead_size` default 2 MiB; with direct I/O, iterators get automatic readahead and MyRocks scans matched buffered I/O. Source: https://github.com/facebook/rocksdb/wiki/Direct-IO
- Async I/O (2022): `ReadOptions::async_io` plus a second prefetch buffer so the next read is in flight while the iterator consumes the current one; scans of 65,536 nexts went from 848,858 us to 414,442 us per op (158 to 326 MB/s), and MultiGet latency fell 40-61% (1,292 to 508 us), at 6-15% extra CPU. Posix file system only (needs io_uring on Linux). Source: https://rocksdb.org/blog/2022/10/07/asynchronous-io-in-rocksdb.html
- `use_direct_reads` / `use_direct_io_for_flush_and_compaction` default false; direct I/O covers SSTs only, not WAL or MANIFEST; `allow_mmap_reads` default false, incompatible with direct I/O. `max_open_files` default -1 (keep all open). Source: `options.h`, Direct-IO wiki.
- **[analysis]** mmap is out for Zeta: a page fault is a blocking read hidden inside a "memory access" that no simulator can inject a failure or latency into. Buffered I/O with an explicit block cache, or O_DIRECT, both go through the injected I/O interface.

## 3. SST format

All from `table.h` defaults unless noted (`main` branch), plus https://github.com/facebook/rocksdb/wiki/RocksDB-BlockBasedTable-Format

| Item | RocksDB | Zeta today |
|---|---|---|
| Data block target | `block_size` 4096 | 4 KiB |
| Key encoding | delta (prefix) compression, restart point every `block_restart_interval` = 16 keys; index block restart interval 1 | not stated; full keys? **[check ARCHITECTURE]** |
| Intra-block search | binary search over restart points; optional `kDataBlockBinaryAndHash` hash index (`data_block_hash_table_util_ratio` 0.75) | not stated |
| Checksum | `checksum` = `kXXH3` default since 6.27 (older: CRC32C); per block, in a trailer with the compression type | CRC-32C per block |
| Index | `kBinarySearch` default; `kTwoLevelIndexSearch`, `kHashSearch`, `kBinarySearchWithFirstKey` | block index in memory |
| Filter | full-file filter block (Bloom `NewBloomFilterPolicy(bits)` or Ribbon), optionally partitioned | bloom, 10 bits/key |
| Metadata | metaindex block, properties block, range-deletion block, compression-dictionary block | footer only |
| Footer | fixed size, handles to metaindex and index, magic number; checksummed from format_version 6 | footer |
| Compression | per level (`compression_per_level`), `bottommost_compression`, optional trained dictionary (`max_dict_bytes`, default 0); zlib, LZ4, LZ4HC, ZSTD, Snappy | none stated |

Details worth knowing:

- **Data block hash index**: a small hash table at the end of each block makes point lookups avoid binary search; helps CPU, costs about 5% of block size at ratio 0.75 **[unverified: overhead figure]**. A micro-optimisation; skip until a profile shows block search is hot.
- **Format versions** (header): 2 changed compressed block encoding (LZ4/BZip2/Zlib); 3 index key encoding; 4 index value encoding (smaller indexes with restart interval > 1); 5 new Bloom filter implementation (6.6); 6 footer and checksum changes so **misplaced data fails checksum verification**, and the footer is itself checksummed (8.6); 7 custom compression via `CompressionManager`; 8 `optimize_key_common_prefix` and super-block alignment. Default is 7; versions 0 and 1 are no longer readable. The compatibility promise in practice: new versions read old files, old binaries can read a new version only when it was introduced long enough ago, `format_version` only affects newly written files, and a full compaction rewrites old ones. This is Zeta's R-STOR-2 ("version N reads N-1"), and RocksDB shows the cost: they carry the read code for every old version until they declare it unreadable.
- **Misplaced-write protection (format_version 6)**: the block checksum is mixed with the block's offset and a per-file id, so a block read from the wrong place, or from another file, fails. **[unverified: mechanism from memory; the header only says "misplaced data fails checksum verification".]** Zeta's CRC covers the content only; a misdirected or stale-but-valid block (lost write, wrong offset after a firmware bug) would verify. Cheap to adopt and in the spirit of R-STOR-1.
- `block_align` (default false) pads blocks to page boundaries (useful with direct I/O and uncompressed data); `read_amp_bytes_per_bit` (default 0) is a stats bitmap.
- **Checksums beyond blocks** (FAST21 §5): block checksums verified on every read; a **whole-file checksum** recorded in the MANIFEST entry (added 2020) is verified when SSTs are transferred (backup, copy); WAL fragments carry checksums; and "handoff checksums" computed before data passes to the file system are verified by the storage layer on write. Measured rates: corruption introduced at the RocksDB level (found by comparing MyRocks primary and secondary indexes, so including CPU and memory errors) about once per three months per 100 PB of data, with 40% of those already propagated to other replicas; about 17 checksum mismatches per PB transferred by a buggy storage system. Source: FAST21 §5. **[analysis]** This is the strongest justification for R-STOR-1 and for a file-level checksum in Zeta's manifest used to verify Raft snapshot transfer.

## 4. Compaction

### 4.1 Leveled (the default)

Defaults [V in the earlier note, `options.h`/`advanced_options.h`]: `level0_file_num_compaction_trigger` 4, `level0_slowdown_writes_trigger` 20, `level0_stop_writes_trigger` 36, `max_bytes_for_level_base` 256 MiB, `max_bytes_for_level_multiplier` 10, `target_file_size_base` 64 MiB, `max_compaction_bytes` 25 x target file (1.6 GiB), `compaction_pri` = `kMinOverlappingRatio`, `max_subcompactions` 1, `level_compaction_dynamic_level_bytes` true (default since 8.4).

- **Scoring and picking.** L0 score = max(files / trigger, bytes / `max_bytes_for_level_base`); Ln score = bytes (excluding bytes already compacting) / target. The highest score at or above 1 is picked. Within a level, `kMinOverlappingRatio` picks the file with the smallest ratio (bytes of next-level files it overlaps) / (own bytes); this is the greedy write-amplification minimiser, and TiKV uses it for its data CFs. Source: Leveled Compaction wiki, `compaction_picker_level.cc` (earlier note).
- **One L0 compaction at a time.** If an L0 compaction is running, L0 only attempts an intra-L0 compaction; deeper levels may run concurrently if their key ranges do not conflict. Parallelism with `max_background_jobs`=2 is therefore the same as Zeta's: 1 flush slot and 1 compaction slot.
- **Trivial move**: oldest L0 files that overlap nothing in the output level are moved down without a rewrite (not with per-level compression); non-L0 moves can chain up to 4 files.
- **Intra-L0 compaction** (L0 to L0), two forms: (a) `PickIntraL0Compaction`, fallback when L0-to-base cannot run: needs at least `trigger + 2` files, merges at least 4 oldest, capped by `max_compaction_bytes`; (b) `PickSizeBasedIntraL0Compaction`, used instead of L0-to-base when `base_size > l0_size * max(10, multiplier) * 2` (rewriting the huge base level is not worth it). Both choose contiguous oldest-first sets so sequence-number ordering stays valid. Cost: about +1 write amplification on the touched bytes, but L0 file count drops without touching the base level.
- **Subcompactions** split one job by key range across threads (up to `max_subcompactions`, default 1; TiKV sets 3). It is the only way to parallelise one L0 job. Irrelevant on 2 CPUs.
- **Speedup before delay**: while writes are normal, compaction gets full slots and an unthrottled rate once L0 files reach about 8 (= `min(2*trigger, trigger + (slowdown - trigger)/4)`), or pending bytes pass a fraction of the soft limit.

### 4.2 Dynamic level bytes

- Static sizing (L1 = base, Ln = base x 10^(n-1)) has a worst-case space amplification of about 1.11 only if the last level is exactly full; if it is not, the data sits in a middle level and amplification can exceed 2. Dynamic sizing sets the last level's target to its actual size and each upper level to that divided by the multiplier, so about 90% of data is in the last level and levels whose target would be below `base / multiplier` stay empty (L0 compacts straight into the first useful level). Source: CIDR17 §3.1.
- Numbers (FAST21): in a random-write benchmark dynamic leveling limited space overhead to 13% against more than 25% for static leveled, with a worst case of 90% for static versus stable for dynamic. For Meta's UDB database, space footprint halved when InnoDB was replaced by RocksDB (CIDR17: RocksDB uses less than half of InnoDB's storage, writes 10-15% of what InnoDB writes, with 10-20% more reads).
- Side effect that matters for tail latency: with a small database the base level is small, so an L0-to-base job rewrites little. Zeta's L1 = 4 memtables is already small and fixed, so for databases up to about 4 memtables x 10 x 10 (about 10 GiB at 64 MiB memtables) static sizing is about as good; dynamic sizing matters at larger scales and for space bounds. **[analysis]**

### 4.3 Universal (tiered) and FIFO

- Universal merges adjacent-in-time sorted runs. Triggers in order: age (`periodic_compaction_seconds`), space amplification (`max_size_amplification_percent`, estimate = all runs but the oldest / the oldest), size ratio (`size_ratio`, `min_merge_width`, `max_merge_width`), then run count. Major compactions can temporarily double disk usage; `num_levels=1` risks a single SST hitting the 4 GB block limit (one case at about 250 GB with 4K blocks). Source: https://github.com/facebook/rocksdb/wiki/Universal-Compaction
- FAST21 numbers: write amp 16.07 (leveled) vs 4.8 (tiered) vs 2.14 (FIFO), space overhead roughly 9.8% vs 94.4%, but the paper's main point is that space, not write amplification, became the constraint ("for most applications, space utilization was far more important than write amplification"). **[analysis]** Zeta's earlier size-tiered engine had the same trade; tiered's bounded-work-per-merge appeal is real but space doubling during a major merge is poison for predictable ledgers on bounded volumes.
- FIFO: drops the oldest file once the total size exceeds a limit; no rewrite at all. Useful for logs and caches, not for a database of record. Zeta's Raft log is already this.
- YugabyteDB keeps DocDB in **one level** (L0 only, i.e. universal-style) with at most one immutable memtable, and manages several compaction queues with throttling "to avoid compaction storms". Source: https://docs.yugabyte.com/preview/architecture/docdb/lsm-sst/

### 4.4 TTL, periodic compaction, tombstones

- `ttl` and `periodic_compaction_seconds` force old files to be rewritten (so expired data and old-format files get cleaned up). `periodic_compaction_seconds` also gives a bound on how long a file in an old `format_version` lives. **[unverified: defaults]**
- Deletes are tombstones kept until they reach the last level (or until no older data can exist below them). `SingleDelete` may be dropped as soon as it meets its put, valid only if the key was written once and never overwritten (it has a history of subtle bugs when misused **[unverified]**). For ledgers (append-only, keys written once, then purged) this would apply, but it is a footgun.
- `DeleteRange` stores a range tombstone in a separate block per SST and, since 5.18, is "the recommended approach for all known use cases"; large chunks of tombstones slow iterators; `DeleteFilesInRange` drops whole files fast but ignores snapshots; `NewCompactOnDeletionCollectorFactory()` marks files with dense deletions for early compaction (the delete-triggered compaction). Source: https://github.com/facebook/rocksdb/wiki/Delete-A-Range-Of-Keys
- CockroachDB's experience: RocksDB's compaction ignored range deletions, so reclaiming disk space needed a separate "Compactor" workaround; Pebble integrates range deletions into compaction heuristics and iteration can skip over deleted spans. Source: https://www.cockroachlabs.com/blog/pebble-rocksdb-kv-store/
- **[analysis]** Zeta will drop whole partitions or ranges (rebalancing, partition moves, expired data). A "delete range" as a first-class tombstone, and file-level "delete files wholly inside the range" for moved-away partitions, avoids rewriting data that is about to vanish anyway.

### 4.5 Compaction filters

`CompactionFilter` lets the application drop or rewrite keys during compaction (used for TTL and MVCC garbage collection; TiKV's write CF uses one to drop old versions). It is the hook for "delete versions below the GC watermark". The caveat: a filter that runs on the compaction thread is invisible to readers' snapshots unless `IgnoreSnapshots` is chosen deliberately. Source: Delete-A-Range wiki (mentions `IgnoreSnapshots()`). **[unverified: TiKV usage]**

### 4.6 Pebble's alternative for L0

- Pebble organises L0 into **sublevels** (non-overlapping layers); L0 read amplification equals the sublevel count; `L0CompactionThreshold` 4, `L0StopWritesThreshold` 12 sublevels, and `L0CompactionFileThreshold` 500 files. The structure lets the picker take a narrow key interval of L0 for an L0-to-Lbase compaction instead of all of it, and run intra-L0 compactions alongside. Flushes are **split** (`FlushSplitBytes`, default 2 x L0 target file size) at boundaries aligned with Lbase file boundaries, so each L0 file overlaps only a bounded slice of Lbase. Source: Pebble `options.go`, `compaction_picker.go`. **[unverified: structural details beyond what the picker excerpt confirmed]**
- Concurrency scales up when L0 read amp exceeds multiples of `L0CompactionConcurrency` (10) or debt exceeds multiples of `CompactionDebtConcurrency` (1 GiB). Pebble has **no artificial write delays**: it argues delays do not help under open-loop load; it matches the flush rate to the write rate and paces compaction by estimated debt, using hard stops only (`MemTableStopWritesThreshold` 2). Defaults: `BytesPerSync` 512 KiB, `WALBytesPerSync` 0. Source: Pebble `docs/rocksdb.md`, `options.go`.
- Wei et al., EDBT 2025, analyse partial-compaction write amplification and describe `kMinOverlappingRatio` as the greedy write-amp minimiser. Source: https://disc.bu.edu/papers/edbt25-wei

### 4.7 Amplification numbers to keep in mind

- Leveled with ratio 10: write amp about 16 in RocksDB's own measurement (theory: about 10-ish per level pair, so 10-30 is typical per FAST21: "write amplification in the 10-30 range is too high" for flash endurance in some cases); tiered about 4.8; FIFO about 2.1. Read: about 1 I/O per Get with blooms. Space: 10-13% leveled with dynamic levels. All from FAST21 Table 3 and CIDR17.
- CIDR17: per-level compression, with strong compression (zstd) at the last level where about 90% of data sits and none or LZ4/Snappy above, and a shared dictionary, is what took MyRocks to half of InnoDB's space. Larger blocks help compression ratio, with CPU cost on reads. TiKV's default is `["no","no","lz4","lz4","lz4","zstd","zstd"]` with `bottommost-level-compression` zstd. Source: CIDR17 §3.2, TiKV config.

## 5. Flow control and latency (folded from the earlier stall note)

### 5.1 Slowdown versus stop

First match wins, from `GetWriteStallConditionAndCause` (column_family.cc):

1. Stop if unflushed memtables >= `max_write_buffer_number` (default 2).
2. Stop if L0 files >= `level0_stop_writes_trigger` (36).
3. Stop if pending compaction bytes >= `hard_pending_compaction_bytes_limit` (256 GiB).
4. Delay if `max_write_buffer_number > 3` and unflushed >= max-1 (and unflushed - 1 >= `min_write_buffer_number_to_merge`).
5. Delay if L0 files >= `level0_slowdown_writes_trigger` (20).
6. Delay if pending compaction bytes >= `soft_pending_compaction_bytes_limit` (64 GiB).

Pending compaction bytes is an estimate of what the picker would have to rewrite to bring every level back under target. **[unverified: the exact computation in version_set.cc was not re-read.]**

### 5.2 The delay mechanism

- `delayed_write_rate` default 0 = inferred from the rate limiter, else 16 MiB/s; floor 16 KiB/s. The rate is recomputed whenever a flush or compaction finishes: x0.6 when entering delay from a stop, or within 2 L0 files of the stop trigger, or in the last quarter of the soft-to-hard pending span; x0.8 if the debt did not shrink since the last check; x1.25 if it shrank; x1.4 when leaving delay. Source: `column_family.cc` `SetupDelay`, `write_controller.cc` (earlier note).
- Enforcement is a token bucket in bytes with a 1 ms refill period: if the batch fits the credit there is no delay, else the writer thread sleeps `bytes_over_budget / rate`, at least 1 ms. So a slowdown is a small sleep proportional to bytes, not a pause.
- The stall ladder with defaults: 4 L0 files starts compaction; 8 lifts compaction rate limits; 20 starts delaying writes; 34+ cuts the rate by 0.6 per step; 36 stops. Flushes run at I/O priority `IO_HIGH`, promoted to `IO_USER` (bypassing the rate limiter) while the controller delays or stops, so flushes are never throttled during a stall.
- Evidence from my earlier benchmarks: RocksDB's worst stall in the 1 M x 1 KiB test was 37 ms, against 0.5-0.9 s for Zeta's hard stall; Zeta's L0 sat at 17-31 runs where RocksDB would already be throttling smoothly. Cause not established; candidates in order of my belief: smaller base-level overlap, faster flush than memtable fill, narrower jobs. The open measurement is RocksDB's own `rocksdb.num-files-at-level0` and compaction stats on the same benchmark.

### 5.3 Threads, pools, sizing

- `max_background_jobs` default 2, split `max_flushes = max(1, jobs/4)`, `max_compactions = max(1, jobs - flushes)`; so 2 jobs = 1 flush + 1 compaction. Flushes run on the HIGH pool, compactions on LOW; a compaction never takes the flush slot. TiKV's default is `max(2, min(cores-1, 9))` jobs and `max-sub-compactions` 3. Source: TiKV config, `db_impl_compaction_flush.cc`.
- `avoid_unnecessary_blocking_io` (default false) defers file deletion and memtable freeing to a background job, because freeing a 64 MiB memtable or deleting files inside a user thread shows up in tail latency. FAST21 adds **rate-limited file deletion** (batch deletes spaced out, because TRIM on file deletion stalls some SSDs). **[analysis]** Zeta's engine removes files in the commit path; consider deferring deletes to the background budget.

### 5.4 Flushing and I/O pacing

- `PickMemtablesToFlush` takes all immutable memtables up to a point and one merging iterator writes one L0 file, so with `min_write_buffer_number_to_merge` > 1 several memtables become one file (overwrites collapse, fewer L0 files). Steady-state L0 size is estimated as `write_buffer_size x min_write_buffer_number_to_merge x level0_file_num_compaction_trigger` (Tuning Guide).
- `bytes_per_sync` default 0; with a rate limiter set it becomes 1 MiB. When set, `RangeSync` (`sync_file_range` with WRITE, no wait, on Linux **[unverified]**) starts writeback once that many bytes accumulate beyond the last sync point, never within the last 1 MiB. `strict_bytes_per_sync` false by default. Every output SST is fsynced at close, plus a directory fsync per job. Pebble uses 512 KiB. Zeta syncs every 8 MiB (E-0049).
- Rate limiter: token bucket, `refill_period_us` 100 ms, `fairness` 10, priorities `IO_USER` > `IO_HIGH` (flush) > `IO_LOW` (compaction), only for flush and compaction writes (not WAL), **off by default**; TiKV defaults `rate-bytes-per-sec` to 10 GiB with auto-tuning on. So the baseline that beat Zeta did not rely on pacing.

### 5.5 The write buffer manager

`WriteBufferManager` tracks memtable memory across column families and DB instances, can charge it to the block cache (so one budget covers memtables, index, filter and data blocks), and triggers flushes of the largest memtable when over budget; with `allow_stall` it can also stall writers. It is what Kafka Streams uses for bounded memory. Source: `options.h`, Kafka Streams memory docs. **[unverified: the `allow_stall` detail]** Zeta's analogue is a single memory budget (R-K8S-4: derive from the container limit) split between memtables, block cache and in-memory index/filters.

### 5.6 What TiKV did about it

TiKV disabled RocksDB's own stalls (huge thresholds) because a stalled raftstore thread misses ticks, and throttles at the scheduler instead: a discard probability that is a smoothed sigmoid of pending compaction bytes, AIMD on L0 and memtable counts, and a 100 MB pending-write reservoir returning `ServerIsBusy` (RFC 0067; see research/tikv.md §5). **[analysis]** The same principle for Zeta: the engine computes a deterministic "pressure" number and the layer above (replica admission) acts on it; the engine itself never sleeps.

## 6. Durability and recovery

### 6.1 WAL recovery modes

`wal_recovery_mode` default `kPointInTimeRecovery` (since 6.6): replay stops at the first corrupt record and the DB opens at that earlier consistent point, intended for replicated systems that can fetch the rest from peers. The others: `kTolerateCorruptedTailRecords` (ignore errors only at the log tail, a heuristic), `kAbsoluteConsistency` (any error fails open), `kSkipAnyCorruptedRecords` (salvage, disaster recovery). Source: https://github.com/facebook/rocksdb/wiki/WAL-Recovery-Modes , `options.h`.

**[analysis]** Zeta's model (engine recovers to exactly its durable tag, Raft replays the rest, any bad checksum is corruption except a torn manifest during a commit) is stricter and simpler than RocksDB's four modes and needs no knob. RocksDB's `kPointInTimeRecovery` choice is the same idea expressed for a WAL: stop at the first inconsistency, let replicas fill the gap.

### 6.2 MANIFEST and VersionEdit

- The MANIFEST is a log of `VersionEdit` records (new files, deleted files, log number, last sequence, column-family add/drop, comparator name) appended to the current `MANIFEST-<n>`; a `Version` is the state after replaying them. Edits can be grouped atomically (`kInAtomicGroup`, since 5.16), applied on recovery only if the whole group decodes. When the log exceeds a size, a **new MANIFEST is written with a snapshot of the current state**, `CURRENT` is updated to point to it, the directory is synced, and the old one is purged only after that succeeds. Unknown record types are skippable by older binaries (forward compatibility). Source: https://github.com/facebook/rocksdb/wiki/MANIFEST
- Defaults: `max_manifest_file_size` 1 GiB (header: now mainly the minimum for an auto-tuned rotation size), `manifest_preallocation_size` 4 MiB. Each edit is one append plus one sync of the manifest file, so cost is O(edit), not O(live files). `verify_sst_unique_id_in_manifest` (default true) checks that a file opened is the file the manifest believes it is; `paranoid_checks` (default true) fails open if an SST cannot be opened; `best_efforts_recovery` (default false) opens at the latest valid state per column family. Source: `options.h`.
- **Compare with Zeta**: Zeta writes the whole manifest on each change, then syncs the directory, removes the old one, and syncs again: O(live files) bytes written and about 3 durable steps per flush or merge. With few files that is fine; with thousands of partitions and many files it grows linearly and sits on the critical path of every flush and compaction install (where tail latency is decided). **[analysis]**

### 6.3 Checkpoints and backup

`Checkpoint::CreateCheckpoint` makes an openable copy by hard-linking SSTs (copying the WAL and MANIFEST), near-instant on the same file system. `BackupEngine` copies SSTs incrementally into a backup directory, with checksum verification and file sharing between backups. **[unverified: from memory]**. For Zeta, a checkpoint at an applied index (hard links of immutable runs plus a manifest) is the natural source of a Raft snapshot, and runs being immutable is what makes it nearly free (same observation as in research/tikv.md §7.1.3).

### 6.4 Ingesting external SST files

- `IngestExternalFile` places a prebuilt SST in the lowest level where its key range overlaps nothing in that level or above (nor the outputs of running compactions); it is copied or hard-linked into the DB directory; writes are briefly blocked so a consistent sequence number can be assigned; if the file's range overlaps the memtable, the memtable is flushed first. The sequence number is assigned through a global-seqno field (before 5.16 this was always a random write into the file; since 5.16 `write_global_seqno=false` keeps it in the MANIFEST instead). `ingest_behind` puts files in the bottom level with seqno 0, skipping duplicate keys (universal compaction only). `IngestExternalFiles` is all-or-nothing across column families. Source: https://github.com/facebook/rocksdb/wiki/Creating-and-Ingesting-SST-files
- TiKV uses it for snapshot apply and bulk import. Its known cost was blocking ingestion stalls on foreground writes (tikv/tikv: non-blocking flush and range latches took P99.99 write-thread wait from 25 ms to 2 ms; see research/tikv.md §5).
- **[analysis]** For Zeta, `replace_all` for Raft snapshot installs is exactly this: stream the leader's immutable runs, verify a file-level checksum, link them into the level structure, and install by one manifest edit. The receiver never builds a memtable. Zeta's invariant that a snapshot install is atomic with the durable tag is a single manifest edit.

### 6.5 Hard-won failure lessons (FAST21 §5)

Corruption must be detected early and its origin pinpointed; integrity protection must cover the whole system (block, file, handoff and, planned, application-level checksums); and errors must be treated differently by kind (a failed flush is a soft error that can retry, corruption is not). RocksDB has `Status::Severity` levels and auto-recovery for soft errors (e.g. out of space). Source: FAST21 §5.

## 7. Features relevant to a database built on top

### 7.1 Column families

Separate memtables, SST sets, and options per family, sharing one WAL and one MANIFEST. TiKV uses three (default, lock, write) with different options (e.g. lock CF: no compression, trigger 1; write CF: `whole-key-filtering` false). Atomic cross-CF write via one `WriteBatch`; atomic flush needed without WAL. Source: TiKV config. **[analysis]** Zeta can get the same by key prefix plus per-prefix policy inside one LSM; a separate family is only worthwhile if the lock/intent data has a very different lifetime (short-lived, tiny, hot) from committed data. It probably does for transaction intents (SPEC §3.3); keep that decision for the stage that implements intents.

### 7.2 Merge operator, blob DB, tiered storage, secondary instances

- **Merge operator**: lazy read-modify-write, resolved at read or compaction time; it spares a read before the write. For counters/balances in a ledger it is tempting but would make the balance a function of unflattened operands and interacts badly with MVCC version GC; Zeta's transaction layer should do the read-modify-write. **[analysis]**
- **BlobDB** (key-value separation, as in WiscKey): values at or above `min_blob_size` go to blob files, the SST keeps a pointer; compactions rewrite less data (lower write amp, fewer stalls) at the cost of space amplification until garbage collection (`blob_garbage_collection_age_cutoff` default 0.25, `blob_garbage_collection_force_threshold`, `blob_file_size`, `blob_compression_type`, `blob_cache`); limitations: no secondary instances, no ingestion of blob files, force threshold only for leveled. TiKV enables Titan (its own blob engine) by default since v7.6. Source: https://github.com/facebook/rocksdb/wiki/BlobDB , TiKV config. **[analysis]** Pays off for values above about 1 KiB and heavy overwrites; for 100-200 B ledger records it adds random reads for no gain. Defer until a benchmark with large values.
- **Tiered storage** (hot/warm/cold by data age, via `last_level_temperature` and `preclude_last_level_data_seconds`) and **secondary instances** (read-only followers that tail the primary's MANIFEST and WAL) exist **[unverified: option names from memory]**. Not relevant: Zeta replicates by Raft.

### 7.3 User-defined timestamps and MVCC

- UDT: per-column-family comparator that understands a timestamp suffix; the timestamp sits in the internal key between user key and sequence number. Reads take `ReadOptions.timestamp` and see the newest data at or before it; writes (Put, Delete, SingleDelete, DeleteRange, Merge) take a timestamp; transactions (write-committed only) use `SetReadTimestampForValidation` and `SetCommitTimestamp`. **`full_history_ts_low`** is the per-family GC watermark: compaction may drop versions older than it that no snapshot needs; it only increases, set by `IncreaseFullHistoryTsLow` or `CompactRange`. Without it, all versions are kept. Fixed at column-family creation; `OpenAndTrimHistory` can drop the newest data after recovery. Source: https://github.com/facebook/rocksdb/wiki/User-defined-Timestamp
- FAST21 §6 motivates it: applications otherwise encode the timestamp in the key or value, which defeats file-level pruning; with UDT the min/max timestamp per SST can be recorded, so reads at an old timestamp skip files and GC by timestamp is cheap. Source: FAST21 "Versions and timestamps".
- **[analysis]** Zeta's engine tags versions with a commit sequence number; the SPEC's MVCC (R-STOR-4, R-CONS-2/3, R-CDC-5) wants a snapshot read at an HLC timestamp. Three transferable ideas: (1) the GC watermark must be an explicit monotone value owned by the layer above and persisted, with compaction dropping only versions below it that are shadowed; (2) per-file min/max timestamp in the footer or manifest to skip files for old-timestamp reads and to find files wholly below the watermark; (3) make the timestamp part of the engine's key ordering from the start (not suffix-in-user-key bolted on later), because retrofitting needs a comparator and format change. TiKV does (3) by encoding `commit_ts` into the key (descending) in the write CF, which works but gives the engine no knowledge of it.

### 7.4 Transactions

`OptimisticTransactionDB` (validate at commit that no key changed since the snapshot; no locks) and `TransactionDB` pessimistic (a lock manager with striped lock table, deadlock detection, timeouts; write-committed, write-prepared and write-unprepared policies, the last two to handle two-phase commit memory). A `WriteBatchWithIndex` provides read-your-writes. **[unverified: from memory]** Zeta's transaction protocol is distributed and replicated in the Raft log; RocksDB's local transactions add nothing. The one thing worth noticing: RocksDB's write-prepared policy exists because write-committed buffers a transaction's whole batch in memory until commit, which is Zeta's non-interactive transaction model's natural fit (batches are small and bounded).

## 8. How others use it, tune it, and what they report

| User | Setup | What they report |
|---|---|---|
| **TiKV** | One RocksDB per store, 3 CFs; own Raft Engine for the log; defaults: 128 MiB memtable (data CFs), L0 trigger 4/slowdown 20/stop 36, `compaction-pri` min-overlapping-ratio, `max-sub-compactions` 3, block cache 45% of memory, rate limiter 10 GiB/s auto-tuned write-only, Bloom 10 bits/key, `dynamic-level-bytes` true, Titan on | Stalls hitting raft threads, ingestion stalls, shared-LSM interference between regions, compaction after snapshot apply (research/tikv.md §3, §5). Their cure: disable engine stalls, throttle above the engine; later per-region RocksDB "tablets" (RFC 0093). |
| **CockroachDB / Pebble** | Replaced RocksDB with Pebble, a Go rewrite | cgo overhead and the 350k-line C++ codebase hard to debug; a compaction bug causing an endless loop on one sstable; compaction ignoring range deletions; no L0 sublevels; fixed arena memtable, commit queue, no write delays. Pebble meets or exceeds RocksDB on YCSB (largest on workload C, due to better cache concurrency). Source: Cockroach blog, Pebble docs. |
| **YugabyteDB** | RocksDB fork as DocDB; Raft log replaces the WAL; one level (L0 only); at most one immutable memtable | Compaction queues with throttling to avoid "compaction storms"; auto full compaction when tombstones or obsolete keys hurt reads. Source: Yugabyte docs. |
| **Kafka Streams** | One RocksDB per task store | Memory unbounded by default (50 MB cache per store, scaling with stores); fix is a shared cache plus `WriteBufferManager`; leaking unclosed iterators; malloc fragmentation (use jemalloc). |
| **MyRocks (Meta UDB)** | MySQL on RocksDB | Half the space of InnoDB, 10-15% of its write volume, 10-20% more reads (CIDR17); drove dynamic level bytes, tiered compression, dictionary compression, prefix blooms. |
| **ZippyDB / Meta** | Many stores, many applications | 25+ distinct configurations over 39 deployments; far too many options; moving to auto-adaptivity (FAST21). |

TigerBeetle, for contrast, does not use RocksDB: compaction is interleaved with commits in fixed "beats" sized from the maximum inserts per batch, so debt is bounded by construction and there are no stalls, at the price of a hard cap on per-batch inserts and a fixed LSM shape. **[unverified: from a search summary only; the docs page returned 404]**

## 9. Operational lessons and known pathologies

- **Option explosion.** FAST21: "a common complaint now is that there are far too many options and that it is too difficult to understand their effects"; the optimal configuration depends on both the host system and the application workload; Meta's direction is "automatic adaptivity", acknowledged to carry "significant code maintenance overhead". Zeta's position (no knobs, derive from memory and CPU) is the direction RocksDB is moving to, with 12 years of baggage.
- **Stalls from debt.** Write stalls and L0 pile-ups when flush or compaction falls behind (section 5); TiKV and Pebble both concluded engine-level delays are the wrong layer or the wrong tool.
- **Unbounded memory.** Block cache not counting index/filter by default, pinned blocks above capacity, iterators holding memory, WAL replay of oversize batches (Kafka Streams; Pebble docs).
- **Tombstone pile-ups** make iterators slow and space not reclaimable (section 4.4).
- **Space amplification surprises** in static leveled (up to 90% worst case) and tiered (about 94% measured).
- **Silent corruption** exists at measurable rates (section 3, FAST21).
- **Compaction bugs** that loop (Cockroach) and the difficulty of reasoning about a very large codebase: a finite, deterministic, simulation-tested engine is a feature.
- **Compatibility drag.** Old format versions must stay readable for years; RocksDB finally removed `format_version` 0 and 1 reads.
- **Tuning benefits are workload-specific.** TiKV sets different options for different CFs; Meta runs different configs per application. A single zero-config engine must adapt (dynamic level bytes, auto-tuned rate limiter) instead of asking.

## 10. What Zeta should take (ranked)

Ranking is by expected effect on Zeta's stated top goal, predictable tail latency, then throughput, space and simplicity, weighted down by effort and by approval cost. Flags: **[FORMAT]** touches the on-disk format (human approval, R-STOR-2 compatibility); **[DET]** touches the determinism constraint (everything must be a function of injected time/IO).

1. **A graduated, engine-computed write pressure instead of a hard stall.**
   - What: the decision ladder of 5.1 expressed as a pure function of (frozen memtables, L0 runs, pending compaction bytes), the token bucket and the 0.6 / 0.8 / 1.25 / 1.4 rate factors of 5.2, with the stop only at a much higher mark. Compaction speedup (full slots, no throttle) before any delay.
   - Evidence: RocksDB's worst stall 37 ms vs Zeta's 0.5-0.9 s in the same test; Pebble and TiKV show that where the delay is applied matters (TiKV above the engine).
   - Effect: tail latency, large (stalls become a few-percent throttle); throughput roughly neutral; simplicity: one small state machine.
   - Effort: medium. Format: none. Determinism: the engine must not sleep; return a pressure value or "credit needed" from `make_room` and let the replica/server layer apply it via the injected timer (bucket is a pure function of `(now, bytes)`). Alternatively charge compaction work per write (TigerBeetle-style), also deterministic.
2. **Flush all frozen memtables into one run; bound the L0 job; intra-L0 compaction as the escape valve.**
   - What: `PickMemtablesToFlush` merging behaviour; L0 job input limited to the oldest contiguous runs up to a byte budget (RocksDB `max_compaction_bytes` = 1.6 GiB; Zeta likely 256-512 MiB for a job of about a second); when base overlap is more than about 20x the L0 bytes or L0-to-base cannot run, merge at least 4 oldest L0 runs into one L0 run (`trigger + 2` rule).
   - Evidence: Zeta's own 3 s, 1-2 GB L0 jobs and 17-31 L0 runs; RocksDB `PickIntraL0Compaction`, `PickSizeBasedIntraL0Compaction`; Pebble's narrow L0 picks.
   - Effect: tail latency, large; throughput positive (fewer fsyncs, collapsed overwrites); about +1 write amp on touched bytes.
   - Effort: low (flush merge), medium (picker). Format: none (run ordering and age are kept). Determinism: unaffected (pure picking policy).
3. **Append-only manifest of edits with periodic snapshot rewrite.**
   - What: replace "rewrite whole, sync twice" with `VersionEdit`-style records (add run, remove run, set durable tag, plus an atomic-group marker for a merge install), one append plus one sync per change, rolling to a new manifest at a size bound and pointing `CURRENT` at it; unknown record types skippable.
   - Evidence: RocksDB MANIFEST design (6.2); Zeta's manifest cost grows linearly with files and sits inside every flush and merge install.
   - Effect: tail latency (shorter install, fewer fsyncs) and scalability with R-STOR-5; large when files are many, negligible at today's file counts.
   - Effort: medium. **[FORMAT]**: yes, human gate; cleanest done once, with a version field and skippable unknown records from day one. Determinism: unaffected (fsync points are explicit).
4. **File-level integrity: a whole-file checksum in the manifest, and a misplaced-write guard in block checksums.**
   - What: record each run's whole-file checksum (e.g. a CRC or XXH3 over the file, computed while writing) in its manifest entry; verify it when a run is transferred as part of a Raft snapshot (item 6) and during scrub; mix block offset and file identity into each block CRC so a valid block at the wrong place fails (format_version 6's idea).
   - Evidence: FAST21 §5 corruption rates (one RocksDB-level corruption per 100 PB per quarter, 40% already propagated; 17 mismatches/PB in transfer); format_version 6.
   - Effect: correctness (R-STOR-1) not speed; negligible CPU (checksum is computed while writing). Effort: low-medium. **[FORMAT]**: yes (block trailer and manifest entry). Determinism: unaffected.
5. **Snapshot install by ingesting immutable runs (`replace_all` as an ingest).**
   - What: the sender streams its runs (from a checkpoint at the applied index, hard-linked, no scan); the receiver verifies each file's checksum and installs all of them in one manifest edit, placing them at the lowest non-overlapping level; no memtable involved.
   - Evidence: `IngestExternalFile`, TiKV's snapshot apply (and its ingestion stall problem, which a Zeta design avoids by never involving the memtable or write path beyond a brief install point); research/tikv.md §7.1.3.
   - Effect: removes the O(data) rewrite and the burst of compaction debt after a snapshot; tail latency during rebalancing, large. Effort: medium. Format: none beyond item 3/4 if runs already carry a seqno scheme that can be rebased (RocksDB's global-seqno field is a lesson: decide where the sequence/timestamp for ingested data comes from before writing code). Determinism: unaffected.
6. **Dynamic level sizing (last level = actual size, upper levels = size / 10).**
   - What: `level_compaction_dynamic_level_bytes`.
   - Evidence: CIDR17 and FAST21: space overhead 13% vs 25%+ (worst 90%); smaller base level means smaller L0-to-base jobs.
   - Effect: space and L0-job size; matters once data exceeds about 10 GiB per engine; at smaller sizes static L1 = 4 memtables is already small. Effort: medium-high (level target computation, migration). Format: probably none if the level of each run is already in the manifest; check. Determinism: unaffected. Measure first (see open question in 5.2).
7. **`kMinOverlappingRatio` file picking in L1+ instead of round-robin.**
   - What: choose the file with the lowest next-level-overlap / own-bytes; deterministic tie-break.
   - Evidence: RocksDB and TiKV default; EDBT 2025. Effect: lower write amp for random updates (the common ledger pattern is append-ish and updates account balances: random), so likely meaningful; less fairness (cold files linger; RocksDB adds TTL/periodic triggers for that). Effort: low. Format: none. Determinism: unaffected.
8. **A single memory budget (write buffer manager) and unified cache accounting.**
   - What: derive one budget from the container limit and split it between memtables, block cache and in-memory index/filter; charge memtable bytes to it, cap total frozen memory, and flush the largest memtable when over budget; put index/filter blocks at higher cache priority or pin them.
   - Evidence: `WriteBufferManager`; Kafka Streams memory docs; FAST21 on many instances per host; R-STOR-5 (thousands of partitions per node).
   - Effect: removes OOM and cache-thrash risk, makes behaviour predictable at the container limit; fits R-K8S-4 zero config. Effort: medium. Format: none. Determinism: unaffected (sizes are inputs).
9. **A first-class MVCC watermark and per-file timestamp bounds (UDT ideas).**
   - What: a persisted, monotone GC watermark owned by the transaction layer; compaction drops versions below it that are shadowed; min/max commit timestamp per run in the manifest for skipping files on old-timestamp reads and for finding fully expired files; timestamp as a structural part of the internal key.
   - Evidence: RocksDB UDT and `full_history_ts_low`; FAST21 §6; research/tikv.md §4 on timestamps. Effect: bounded space from versions; fast historical reads; essential to R-STOR-4. Effort: medium, best designed with the HLC work. **[FORMAT]**: yes (key layout, manifest fields). Determinism: unaffected; watermark must come from replicated state, not local time.
10. **Range-tombstone support with delete-triggered compaction and "drop files wholly inside range".**
    - What: a delete-range record per run; compaction heuristics that weight tombstone density; `DeleteFilesInRange`-style fast path for partitions that moved away.
    - Evidence: Delete-A-Range wiki; Cockroach's compactor workaround. Effect: space reclamation and scan latency after partition moves or purges. Effort: medium-high. **[FORMAT]**: yes. Defer until partitions can move.
11. **Per-level compression with a strong codec at the bottom, and Ribbon filters on the bottom levels.**
    - What: none/LZ4 above, zstd on the last level (about 90% of data); Ribbon (about 30% less filter memory, 3-4x construction CPU) only for long-lived bottom levels, Bloom above.
    - Evidence: CIDR17 (half of InnoDB's space), Ribbon blog. Effect: space and cache efficiency; costs CPU in compaction. Effort: low-medium, but compression is a **new dependency** (human gate) and a format flag **[FORMAT]**. Only if space matters; ledger records are small and incompressible keys dominate, so measure.
12. **Two-level (partitioned) index and filter with a pinned top level.**
    - What: split the in-memory index/filter into 4 KiB partitions loaded through the block cache. Evidence: partitioned index wiki (30k vs 23k tps at 2 GB cache). Effect: memory at scale, not latency at small scale. Effort: medium. **[FORMAT]**: yes. Defer until memory per run becomes the limit.
13. **Async or io_uring prefetch for scans and merges, behind the injected I/O interface.**
    - Evidence: RocksDB async I/O blog (scan latency halved, 40-61% lower MultiGet latency, at 6-15% CPU). Effect: scan throughput (W5 is Zeta's weakest workload class on other engines too). Effort: high; determinism: the simulator must model an async completion order. Defer; Zeta's doubling readahead is the 80% solution.

## 11. What Zeta should not take

- **A WAL in the engine, recovery modes, `disableWAL`, `manual_wal_flush`, WAL archiving.** The Raft log is the WAL (E-0046); FAST21 confirms systems with a replication log do not need RocksDB's. Zeta's "recover to exactly the durable tag" is simpler and stricter than four recovery modes.
- **Write groups, pipelined write, `unordered_write`, `two_write_queues`, concurrent memtable insert, skiplist and hash memtables, inline skiplist.** Apply is one ordered thread; a BTreeMap is simpler and deterministic. Revisit only if profiles show memtable insert dominates a single apply thread.
- **Universal or FIFO compaction as the main policy.** Up to 94% space overhead and temporary doubling during major merges (FAST21, Universal wiki); the earlier size-tiered engine paid for this.
- **The rate limiter and `bytes_per_sync` as user knobs**; **Pebble-style "no delays" taken at face value** (see item 1: Pebble avoids delays by making compaction jobs small and parallel, which Zeta should also do via item 2, but an open-loop hard stop at the top is still a latency cliff).
- **Subcompactions** with 2 CPUs (TiKV sets 3 because its machines are large); revisit if Zeta targets many-core nodes.
- **Dozens of options.** Every RocksDB option that is not derived automatically is a defect in a zero-config system (R-K8S-4); FAST21 itself treats this as the project's largest self-inflicted problem.
- **Column families, merge operators, local transactions, secondary instances, tiered storage, backup engine.** Replication, transactions and snapshots are Zeta's own layers over Raft; these are overlapping mechanisms with their own bugs.
- **mmap reads** (cannot be simulated) and **`max_open_files = -1` unbounded file handles** (bound file descriptors explicitly).
- **BlobDB / key-value separation for now.** Revisit only with large values (above about 1 KiB), where Titan/BlobDB is a proven but second-order win; GC adds a second background task that needs its own budget (R-LAT-3).
- **A data-block hash index, `block_align` and the other micro-optimisations**, until a profile shows block search or alignment matters.
- **RocksDB itself or Pebble as the engine.** Both would give years of tuned behaviour and corruption handling, but a C++ or cgo dependency breaks R-EXEC-3 (all I/O and time through injected interfaces), cannot run under the simulator, and is a gated new dependency; Cockroach's own account lists cgo and debuggability as reasons to leave RocksDB. Treat the codebase as a reference, not a candidate.

## 12. Open questions and what to verify next

1. Run the same 1 M x 1 KiB benchmark against RocksDB with `rocksdb.num-files-at-level0` and compaction stats (LOG summaries) to settle why its L0 stays under 20 files at 400 MB/s with one compaction thread (5.2), before investing in dynamic levels (item 6).
2. Confirm the misplaced-write mechanism of format_version 6 in `table/block_based/block_based_table_builder.cc` and the footer code before copying it (item 4).
3. Read `GetWriteStallConditionAndCause` and `RecalculateWriteStallConditions` again at the tag Zeta compares against; defaults here are from `main`.
4. Retrieve the HyperClockCache blog and the `WriteBufferManager` source (`allow_stall`, cache charging) before specifying item 8.

## 13. Source list

- RocksDB wiki: https://github.com/facebook/rocksdb/wiki (pages: Write-Ahead-Log-(WAL), WAL-Recovery-Modes, MANIFEST, MemTable, Pipelined-Write, Block-Cache, Partitioned-Index-Filters, Direct-IO, RocksDB-BlockBasedTable-Format, Universal-Compaction, Leveled-Compaction, Choose-Level-Compaction-Files, Subcompaction, Rate-Limiter, Write-Stalls, RocksDB-Tuning-Guide, Delete-A-Range-Of-Keys, Atomic-flush, Creating-and-Ingesting-SST-files, BlobDB, User-defined-Timestamp)
- Headers: https://github.com/facebook/rocksdb/blob/main/include/rocksdb/options.h , .../table.h , .../advanced_options.h
- Source files read in the earlier pass: db/column_family.cc, db/write_controller.cc, db/compaction/compaction_picker_level.cc, db/db_impl/db_impl_compaction_flush.cc, db/flush_job.cc, file/writable_file_writer.cc (all under https://github.com/facebook/rocksdb/blob/main/)
- Blog: https://rocksdb.org/blog/2021/12/29/ribbon-filter.html ; https://rocksdb.org/blog/2022/10/07/asynchronous-io-in-rocksdb.html ; https://rocksdb.org/blog/2016/01/29/compaction_pri.html
- Papers: Dong et al., Optimizing Space Amplification in RocksDB, CIDR 2017, https://www.cidrdb.org/cidr2017/papers/p82-dong-cidr17.pdf ; Dong et al., Evolution of Development Priorities in Key-value Stores Serving Large-scale Applications: The RocksDB Experience, FAST 2021, https://www.usenix.org/system/files/fast21-dong.pdf ; Wei et al., EDBT 2025, https://disc.bu.edu/papers/edbt25-wei
- Pebble: https://github.com/cockroachdb/pebble/blob/master/docs/rocksdb.md , options.go , compaction_picker.go ; https://www.cockroachlabs.com/blog/pebble-rocksdb-kv-store/
- YugabyteDB: https://docs.yugabyte.com/preview/architecture/docdb/lsm-sst/
- Kafka Streams memory: https://docs.confluent.io/platform/current/streams/developer-guide/memory-mgmt.html
- TiKV config: https://docs.pingcap.com/tidb/stable/tikv-configuration-file ; research/tikv.md in this repository
- TigerBeetle LSM: https://docs.tigerbeetle.com/about/internals/lsm (404 at the time; seen only via a search summary)

## Source reading (2026-12-21)

Added 2026-12-21 from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

Date: 2026-12-21. Companion to rocksdb.md (2026-12-17), which covers the architecture, options, WAL, MANIFEST, leveled picking, write-stall ladder, UDT and the FAST21/CIDR17 numbers. This note only adds source-level detail not already there.

Method: raw files fetched from https://raw.githubusercontent.com/facebook/rocksdb/main/<path> through a summarising fetch tool. Summaries are from a small model and truncated at about 100 KB per file, so line-level claims should be re-checked against source before they enter the spec. Nothing was cloned or built. Marks: **[unverified]** = not seen in a fetched page; **[analysis]** = my reasoning.

Fetch failures: `file/prefetch_buffer.cc` is now `file/file_prefetch_buffer.cc` (fetched); `rocksdb.org/blog/archive.html` returned 404, so the HyperClockCache blog post is still not retrieved. The `WriteController` and picker code were not re-read here.

---

### 1. Memtable and write path

**1.1 Inline skiplist with concurrent insert.** `memtable/inlineskiplist.h`. The key bytes live inside the node allocation (`Node::Key()` returns `&next_[1]`), so there is no key pointer per node. Higher-level next pointers sit at negative offsets before the struct. Height is drawn by `RandomHeight()`: each extra level with probability 1/branching (constructor defaults: max height 12, branching 4, hard cap 32). `InsertConcurrently()` links each level with a CAS on `prev->CASNext`, and on failure re-finds the splice for that level. A `Splice` caches per-level predecessor and successor, and `InsertWithHint()` reuses it. With `allow_partial_splice_fix`, the header states amortised O(log D) for D = distance from the hint, versus O(log N) without.
- Memory ordering: `Next()` is acquire, `SetNext()` is release, `NoBarrier_SetNext()` before publication. `max_height_` is a relaxed atomic because a stale height only costs efficiency.
- Measured effect: none in the fetched sources. **[unverified]** cycles per insert is not given anywhere I read.
- **[analysis] for Zeta**: the important point is not concurrency (apply is single-threaded) but allocation. Zeta's BTreeMap allocates per entry, which breaks R-EXEC-2 (no allocation on the hot path). A bump arena per memtable, freed in one step at flush, gives the same property. A single-writer skiplist from the arena is deterministic if the height RNG is injected. Expected effect: fewer allocator calls per put and no per-node frees at flush; a modest throughput gain and no tail effect unless allocation is on the stall path. Format: none (in-memory only). Effort: low-medium.

**1.2 Write thread (group commit).** `db/write_thread.cc`. `LinkOne()` pushes a writer onto a lock-free CAS list; the first writer on an empty list becomes leader (`JoinBatchGroup`). Waiters escalate through `AwaitState()`: up to 200 pause-instructions of busy spin, then adaptive `std::this_thread::yield()` bounded by `max_yield_usec`, where a yield counts as slow past `slow_yield_usec`; after `kMaxSlowYieldsWhileSpinning = 3` slow yields it stops spinning. The spin decision uses a per-context yield credit with decay 1/1024 (fixed-point, +/-2^17 steps). The group size cap is `max_write_batch_group_size_bytes`, but a small leader gets only `leader_size + cap/8`, so a 1 KB write is not slowed by a 1 MB group. Pipelined memtable insert uses `LaunchParallelMemTableWriters` with `MinParallelSize = 20` and a `sqrt(group)` stride for state changes.
- Measured effect: none in source. **[unverified]** the adaptive-yield gains are reported only in internal benchmarks.
- **[analysis]** Zeta's Raft apply already batches entries, so no thread-level group commit is needed. The size-fairness rule (a small batch must not be held behind a huge one, cap is leader + cap/8) is worth copying when Zeta forms apply batches from the Raft log. Expected effect: latency fairness among small writes during bursts; no change in throughput.

**1.3 Write stall vs. no_slowdown.** From `WriteThread::LinkOne` and the wiki page: stalled writers wait on a condition variable, and `no_slowdown` writers return `Status::Incomplete` immediately; the wiki says a slowdown sleeps about 1 ms per write. Covered in the earlier note's section 5.
- **[analysis]** A 1 ms sleep granularity is the reason RocksDB's delay mechanism is cheap to reason about. Zeta should have the same bounded "credit needed" return rather than a longer sleep.

---

### 2. Block format and index

**2.1 Data block hash index.** `table/block_based/data_block_hash_index.h`. Layout: `[restart intervals] [restart index] [HASH_IDX] [footer]`. `HASH_IDX` is an array of `uint8` buckets holding restart indexes, with `kNoEntry = 255` (empty) and `kCollision = 254`. Max 253 restarts indexed, so blocks with more than 253 restart intervals get no index; blocks must be under 64 KiB because bucket offsets are `uint16`. The footer's most significant bit flags whether the index is present, which keeps old blocks readable. Bucket count is odd, derived from `util_ratio` (default 0.75 = 1.33 buckets/key). On collision the bucket becomes `kCollision` and the lookup falls back to restart-interval binary search.
- Measured effect: none in source. The earlier note marked the overhead figure [unverified].
- **[analysis]** Point lookups in Zeta's 4 KiB blocks search at most a few dozen keys. The gain is CPU in the read path, and only once profiles show block search dominates. It costs a format change [FORMAT]. Defer, as the earlier note said.

**2.2 Index separator shortening.** `table/block_based/index_builder.cc`, `ShortenedIndexBuilder::FindShortestInternalKeySeparator()` and `FindShortInternalKeySuccessor()`. They strip the internal sequence/type suffix, apply the comparator's `FindShortestSeparator` / `FindShortSuccessor` on user keys, and if the shortened user key is logically larger, append `PackSequenceAndType(kMaxSequenceNumber, kValueTypeForSeek)` so ordering among internal keys still holds. `kBinarySearchWithFirstKey` is built with `include_first_key = true`. The default of `index_shortening` was not in the fetched excerpt.
- Measured effect: none in source. **[unverified]** magnitude.
- **[analysis]** Zeta's in-memory block index is per run, so shorter separators cut memory per run directly, which matters for R-STOR-5 (thousands of partitions per node). Expected effect: smaller index, same lookups. Format: index key bytes change [FORMAT]. Effort: low. Note the MVCC trap: separators must still compare correctly with the version suffix (the `kMaxSequenceNumber` append above is the fix).

**2.3 Block checksum and per-file context.** `table/format.cc`, `ComputeBuiltinChecksum()` and `ComputeBuiltinChecksumWithLastByte()`. For XXH3 the checksum hashes every byte except the last (the compression type), and the last byte is folded in by `ModifyChecksumForLastByte`: `checksum ^ (byte * 0x6b9083d9)`. The footer for format_version >= 6 adds `ChecksumModifierForContext(base_context_checksum, footer_offset)` (addition, not XOR), and `Footer::DecodeFrom` rejects a zero modifier. `table/block_based/block_based_table_builder.cc` sets `base_context_checksum` in the `Rep` constructor to a random non-zero value per file (from a thread-local RNG; a TODO says it should differ for related files, suggesting file number and session id).
- So the footer is mixed with the offset and a per-file random value, which is what makes a valid footer from another file or another position fail. I did not see the per-block modifier applied, so the block-level mechanism stays **[unverified]**; the earlier note's claim that "the block checksum is mixed with the block's offset" is therefore only partly confirmed (footer: confirmed; blocks: not seen).
- Measured effect: none in source; FAST21 corruption rates in the earlier note.
- **[analysis]** Adopt a per-file random context in the footer and manifest entry, and check the offset of every block read. It costs one extra constant per block and no CPU to speak of. [FORMAT]. This is the cheapest correctness gain on this list.

**2.4 Partitioned index and filters.** `block_based_table_builder.cc`, `CreateFilterBlockBuilder()` returns `PartitionedFilterBlockBuilder` when `partition_filters` is set, with partition size `metadata_block_size` minus `block_size_deviation`. Index types are built in `NewBuiltinIndexFactoryBuilder`. `kTwoLevelIndexSearch` is rejected together with custom index modes.
- Measured effect: already in the earlier note (wiki: 30k vs 23k tps at a 2 GB cache).

---

### 3. Filters

**3.1 FastLocalBloom (cache-line blocked Bloom).** `util/bloom_impl.h`. Each key picks one 512-bit (64-byte) block with `FastRange32(h1, len_bytes >> 6) << 6` and sets all of its probes inside that block, so a query touches one cache line (`PrepareHash` prefetches it). Probes come from repeated multiplication by the golden ratio `0x9e3779b9`, each taking the top 9 bits as a bit address. AVX2 checks up to 8 probes at once; `0xab25f4c1` is the golden ratio to the 8th power for more. `ChooseNumProbes` picks probes from bits/key thresholds (1 probe up to 2080 millibits, 6 at 10070, 12 at 25501, 24 above 50000).
- Measured effect (source comments): at 10 bits/key with 6 probes, FP about 0.957%, against 0.9535% theoretical for a cache-local filter and 1.138% for the legacy implementation. Limits named in the source: 32-bit hashes start to dominate near 40 M keys at 10 bits/key; 32-bit fastrange breaks near 256 GB per filter.
- **[analysis]** Zeta's filter is a classic bloom at 10 bits/key. A cache-line-blocked bloom gives the same false-positive rate with one cache line per lookup instead of up to 6, and its SIMD check needs no extra storage. Expected effect: lower CPU on the negative-lookup path (the W2 unique-probe pattern in the earlier note); no change in FP. Format: filter block [FORMAT]. Caveat: the 32-bit hash limit matters if a single run ever holds tens of millions of keys; use 64-bit hashes if runs get that big.

**3.2 Ribbon.** Numbers and break-even are in the earlier note (blog 2021-12-29); not re-fetched. **[analysis]** Ribbon trades construction CPU for about 30% less filter memory, which only pays off for long-lived bottom-level runs.

**3.3 Whole-key vs prefix filters.** Not re-read in this pass; the earlier note covers `prefix_extractor` and `whole_key_filtering`. **[unverified]** the exact probe logic in `full_filter_block.cc` (not fetched).

---

### 4. Block cache

**4.1 HyperClockCache.** `cache/clock_cache.cc`. Each slot (`HandleImpl`) is one 64-byte cache line (enforced by `static_assert`) with an atomic `SlotMeta` word holding an acquire counter and a release counter; the refcount is their difference, and the clock countdown lives in the same word. `Lookup` optimistically increments the acquire counter, checks visibility and the hashed key, and undoes the increment on a miss. `Release` bumps the release counter, and when the last reference to an invisible entry goes, a CAS takes ownership and frees it. `Evict` advances a shared clock pointer in steps of 4 so concurrent evictors take disjoint ranges; `ClockUpdate` decrements countdowns, skips pinned slots, and removes an entry with a CAS. Effort is bounded by a pass limit and by `IsEvictionEffortExceeded` (stop when pinned entries seen greatly outnumber entries freed). Probing is double hashing with an odd increment, so every slot is visited, and `displacements` lets a lookup stop early. `AutoHyperClockTable` grows by linear hashing. Measured effect: not in the fetched excerpt; the blog post returned 404 (**[unverified]** the earlier note's recollection of better scaling under many readers).
- **[analysis]** Zeta has few concurrent cache readers per shard (one apply thread plus scans), so the lock-free machinery buys little. The part worth copying is the 64-byte slot with a single atomic word and the bounded clock sweep with an effort cap, which is deterministic if the sweep position is state, not time. Start with a sharded clock under a mutex; only consider the atomic-meta design if a profile shows the lock. Effort: high for HyperClock; medium for a clock (second-chance) policy.

**4.2 Priority and pinning.** The `high_pri_pool_ratio` and `cache_index_and_filter_blocks` behaviour is in the earlier note. **[analysis]** Zeta should not cache the index and filter of a run in the block cache at all if the run count stays small: keeping them pinned per open run, and charging their bytes against the same budget (WriteBufferManager idea), is simpler and avoids the cache-thrash case the earlier note describes.

---

### 5. Iterator and scan path

**5.1 Merging iterator.** `table/merging_iterator.cc`. A min heap (`minHeap_`) for forward and a lazily built max heap (`maxHeap_`) for reverse, to save memory. `NewMergingIterator` returns the child directly when there is one child. Range tombstones go into the same heap as point keys (`InsertRangeTombstoneToMinHeap`); `active_` tracks levels with an open tombstone; `FindNextVisibleKey` / `SkipNextDeleted` skip covered keys, and a covered key can trigger a cascading seek to the tombstone's end key for deeper levels ("adapted from Pebble"). `SwitchToBackward` / `SwitchToForward` are the expensive paths: they clear and rebuild heaps and reseek every non-current child. A `prefix_seek_mode_` flag changes the direction-switch logic. The source has a comment that a sequence of keys from one child is cheap (`replace_top`).
- Measured effect: none in source.
- **[analysis]** For Zeta's 100-record scans over a few runs, a heap of 2-5 children is small, so the heap cost is in the noise next to block reads; the direction switch is the trap if Zeta offers reverse scans. The reusable idea is the cascading seek on a covered key, which avoids stepping through a whole deleted span one key at a time. Expected effect: scans over deleted ranges. Effort: low-medium.

**5.2 Readahead and async prefetch.** `file/file_prefetch_buffer.cc` (the old name `file/prefetch_buffer.cc` is gone). Readahead size starts small and doubles in `TryReadFromCacheUntracked` and `PrefetchAsync` up to `max_readahead_size_`. With `num_buffers_ > 1` the synchronous part uses half the readahead and the rest is prefetched asynchronously. Two buffers (`bufs_[0]`, `bufs_[1]`) let the reader consume one while the next is in flight: `HandleOverlappingAsyncData` copies the spanning part, frees the front buffer and immediately starts a new read. `PollIfNeeded` waits on the file system's `Poll`. If `ReadAsync` returns `NotSupported`, the code falls back to a synchronous read into the same buffer.
- Measured effect (blog, 2022-10-07, from the earlier note): scans of 65,536 nexts 848,858 us to 414,442 us; MultiGet latency down 40-61%; CPU up 6-15%.
- Observation (**[unverified]**, read from the summary): in `PrefetchAsync` the counter `num_file_reads_` is reset to 0 and then compared with `num_file_reads_for_auto_readahead_`; read literally, that comparison can only pass if the threshold is 0 or less. Probably a summary artifact; check the source before relying on it.
- **[analysis]** Zeta's ramp (one block, doubling to 64 blocks) is the synchronous half of this. The async half is the win: while the apply or scan loop consumes block N, read block N+1 through the injected I/O interface, bounded to two buffers per iterator (R-LAT-3). The simulator must model completion order for this to stay deterministic. Expected effect: scan latency for the 100-record case, roughly one saved NVMe round trip per block boundary. Effort: medium-high. Defer until the scan benchmark shows it.

---

### 6. Compaction internals

**6.1 Output cutting by grandparent overlap.** `db/compaction/compaction_outputs.cc`, `CompactionOutputs::ShouldStopBefore()`. A new output file is cut when the bytes of grandparent-level files it would overlap (`grandparent_overlapped_bytes_` + current size) would exceed `max_compaction_bytes`. So the cut is driven by what the next compaction of this output would have to read, not only by file size. Once the iterator is in a gap between grandparent files, the cut also fires after 2-3 boundary crossings when the new overlap exceeds `target_output_file_size / 8` ("skippable" cut); a pre-cut threshold starts at 50% of target size and rises by 5% per boundary crossed, capped at 90%. Cuts never split one user key (`LargestUserKeyEquals`). Subcompaction boundaries are passed in and range tombstones are split across them (`AddRangeDels`).
- Measured effect: not in the fetched source. The picker-side effect (`kMinOverlappingRatio`) is in the earlier note.
- **[analysis]** Zeta cuts output runs at a memtable-sized threshold (the earlier note, section 0). Cutting by next-level overlap bounds the size of any later L_n to L_n+1 job, which is the tail-latency lever the earlier note's item 2 wants (bounded job size). Expected effect: smaller and more uniform merge jobs, fewer 1-3 s stalls behind a single large merge; slightly more files. Format: none (file boundaries live in the manifest already). Determinism: unaffected (pure function of the key stream and the next level). Effort: low. Best combined with the L0-job byte budget from the earlier note.

**6.2 Subcompaction boundaries.** As above; the key trick is that range tombstones at a boundary use a `(user key, kMaxSequenceNumber, kTypeRangeDeletion)` sentinel so the boundary user key can sit in the earlier file. **[analysis]** Irrelevant on 2 CPUs, as the earlier note concluded; keep the sentinel idea for any future split of one compaction across the pool.

**6.3 Trivial moves, intra-L0, kMinOverlappingRatio, periodic compaction.** Covered in the earlier note (section 4.1, 4.4); not re-read here.

---

### 7. Write stalls and flow control (new details only)

- Wiki `Write-Stalls`: a stall condition is per column family but blocks writes to the whole DB. Slowdown means about a 1 ms sleep per write; a full stop blocks the calling thread, unless `no_slowdown`, which returns `Status::Incomplete` at once. `WriteBufferManager` with `allow_stall` stalls all writers when memory is above the soft `buffer_size` until a flush frees memory. Thresholds are the ones in the earlier note (memtables, L0, pending bytes); the wiki log examples use 500 MB soft and 1 GB hard for pending bytes.
- **Why 0.2 ms worst stall is plausible [analysis]**: the stall ladder only sleeps in 1 ms units when a threshold is crossed, and the ladder is tuned so that L0 never reaches the stop trigger in steady state (speedup before delay, earlier note 4.1). A worst case of 0.2 ms means RocksDB almost never sleeps at all in the user's benchmark. The source does not show this; it needs the `rocksdb.num-files-at-level0` and stall statistics, which the earlier note lists as open question 1.
- Zeta's 0.8-3.4 s stall is an admission-control failure (no pressure signal before the hard stop). The fix is item 1 of the earlier note plus item 6.1 here (smaller merge jobs).

---

### 8. User-defined timestamps and MVCC GC

No new source read beyond the earlier note (section 7.3, `full_history_ts_low`, `IncreaseFullHistoryTsLow`, timestamp in the internal key). **[analysis]** The three lessons in the earlier note stand. One addition from section 6.1: the per-output-file cut by grandparent overlap is the same kind of bound that GC needs (old versions drop out during merges that are already bounded), so the two designs compose.

---

### What Zeta should take (new in this pass, ranked)

1. **Cut merge outputs by next-level overlap, not only size** (6.1). Low effort, no format change, bounds job size for tail latency. Expected: smaller, uniform merge jobs; the 1-3 s stall tail should shrink.
2. **Arena-allocate memtable entries** (1.1). Low-medium effort, in-memory only; fixes an R-EXEC-2 violation in the BTreeMap path. Expected: fewer allocator calls per put, no per-node frees at flush.
3. **Per-file random context in footer and manifest, offset check on every block** (2.3). Low effort, [FORMAT], strongest correctness-per-effort item here.
4. **Cache-line blocked Bloom** (3.1). Low-medium effort, [FORMAT] for the filter block; same FP, one cache line per lookup.
5. **Shortened separators with the `kMaxSequenceNumber` fix** (2.2). Low effort, [FORMAT]; smaller in-memory index per run.
6. **Cascading seek over deleted spans in the merge iterator** (5.1). Low-medium effort, no format change.
7. **Async next-block prefetch behind the injected I/O** (5.2). Medium-high, defer until the scan benchmark justifies it.
8. **Pin per-run index and filter against the one memory budget** instead of caching them (4.2). Medium, no format change.
9. Keep out for now: data-block hash index (2.1), HyperClockCache as written (4.1, use a sharded clock first), write groups (1.2, Raft batching covers it).

### Open items

- Re-read `table/block_based/block_based_table_reader.cc` and the block trailer writer for the per-block context checksum (2.3); fetch `full_filter_block.cc` for whole-key and prefix filters (3.3).
- Retrieve the HyperClockCache blog post by searching rocksdb.org (the archive page 404'd).
- Check the `num_file_reads_` observation in `file/file_prefetch_buffer.cc` (5.2) against the source file directly.
- Measure `rocksdb.num-files-at-level0` and stall statistics on the same benchmark (earlier note open question 1), which would confirm or refute the 0.2 ms explanation (7).
