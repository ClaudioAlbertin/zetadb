# MyRocks: a relational schema on an LSM

Dated 2026-12-21. Sources were read on the web only; nothing was cloned or built.
Tags: **[unverified]** = seen only in a search snippet, a secondary page, or memory. **[analysis]** = my reasoning.

Primary code source: `https://raw.githubusercontent.com/facebook/mysql-5.6/fb-mysql-8.0.32/storage/rocksdb/` (the files were read in chunks; the later part of `ha_rocksdb.cc` was only partly reachable).

**Gaps.** The VLDB 2020 PDF (`https://www.vldb.org/pvldb/vol13/p3217-matsunobu.pdf`) is Flate-compressed and could not be decoded by WebFetch. No other mirror was found, so the paper's own numbers are not in this note. The existing notes (CIDR17, FB blog) cover the space and write numbers. The compaction-deletion trigger (`rdb_compact_filter.cc`) returned 404. `update_write_row` / `update_write_sk` bodies were not reached.

---

### 1. Key encoding

**What it is.** Every key starts with a 4-byte index number (`m_index_number`, the global index id). Columns are packed in a memcmp-comparable form, so RocksDB's default comparator orders them correctly. Values that cannot be recovered from the packed key are kept in `unpack_info`. A secondary key is the index tuple plus the primary-key columns as an invisible suffix. Its value is `unpack_info` or empty.

**Where.** `rdb_datadic.h`: `Rdb_key_def` (`covers_key`, `get_infimum_key`, `successor`), `pack_index_tuple`, `pack_record`, `pack_field`, `unpack_record`, `pack_with_varlength_encoding`, `pack_with_varlength_space_pad`, `Rdb_field_packing`. `rdb_datadic.cc`: `Rdb_key_def::setup` ("In most cases, SQL layer puts PK columns as invisible suffix at the end of secondary key"), `pack_record` (writes the index number, then the unpack tag, optional 2-byte covered bitmap, and checksums).

**Why.** Order-preserving keys let one LSM serve point lookups, range scans and covering reads. The unpack data restores the original values, so the packed key can be a compact comparison key.

**Measured effect.** Per-key-entry hidden metadata is 13 bytes (FB blog, via the existing `innodb.md`). [analysis] not measured for Zeta.

**[analysis] For Zeta.** Zeta can use the same split: a memcmp index key for ordering, and the row or PK bytes in the value rather than re-encoding. Make the secondary key self-describing (index id + columns + PK suffix). Then an SK scan gives the PK without a second lookup, and a unique check can compare key prefixes. Store unpack data only for fields that cannot be decoded from the key. Keep the index id as a fixed 4-byte prefix so that a prefix bloom can use it (section 3).

### 2. Secondary index maintenance and unique checks

**What it is.**
- Unique primary-key check: `check_and_lock_unique_pk` reads the latest committed value through an iterator with `m_lock_rows` set. Its comment says `get_for_update()` takes a gap lock on a missing key. It does not set a snapshot.
- Unique secondary check: `check_and_lock_sk` (for `HA_NOSAME` indexes) locks the old key with `get_for_update()` on update, then runs `Rdb_iterator_base::get()` with the user-defined key parts only. It skips the check if any part is NULL. Partial indexes take prefix locks (`acquire_prefix_lock`).
- Non-unique secondary indexes: `update_write_sk` removes the old entry with `SingleDelete`. A non-unique secondary write does not read before writing.
- `can_use_single_delete` returns true for every secondary index. The comment says "Secondary Indexes can always use SingleDelete."
- `skip_unique_check()` returns true when `bulk_load` is set, when relaxed unique checks are on and the table has one key, or when `use_read_free_rpl()` is true. In that case the write is a plain `Put`, with no check.
- `is_blind_delete_enabled()` and the `skip_lookup` path in `get_row_by_rowid` let a primary-key delete skip the fetch.

**Where.** `ha_rocksdb.cc`: `update_row` → `update_write_row` → `get_pk_for_update` → `check_uniqueness_and_lock` → `check_and_lock_unique_pk` / `check_and_lock_sk`, then `update_write_indexes` → `update_write_pk` / `update_write_sk`; `delete_row`; `delete_or_singledelete`; `skip_unique_check`; `can_use_single_delete`. `Rdb_transaction_impl::get_for_update` and `put` / `delete_key` / `single_delete` wrappers.

**Why.** Non-unique secondary writes need no read, so the LSM's write path stays blind. Unique constraints are the only reads on the write path, and they are needed for correctness. `SingleDelete` is cheaper than `Delete` for compaction because it can drop the tombstone together with its one Put.

**Measured effect.** [unverified] Blind secondary writes are the main reason the insert workloads show low write amplification, per the FB blog (the existing `innodb.md` covers the numbers).

**[analysis] For Zeta.**
- Keep non-unique secondary writes blind. Only unique secondary and primary inserts need a point read, and that read is cheap if the bloom filter (section 3) is on.
- Do not reuse `SingleDelete` for MVCC: it assumes one Put followed by one delete per key, and Zeta keeps about 30 s of versions. Use `Delete` plus the compaction filter (section 5).
- The read-free replication path (`use_read_free_rpl`) matches Zeta's Raft apply: if the leader has already checked uniqueness at proposal time, followers can apply blind. That needs a deterministic check, so it has to be settled in the spec before it is built.

### 3. Prefix bloom filters (capped prefix extractor)

**What it is.** The column family's `prefix_extractor` is a capped prefix: the index id plus the fixed-length leading key bytes, up to a cap. A bloom filter on that prefix lets a seek skip SST files that cannot contain the prefix. `Rdb_key_def::setup` caches the extractor for this ("Cache prefix extractor for bloom filter usage later"). `Rdb_transaction_impl::get_iterator` sets `prefix_same_as_start` when the caller wants prefix semantics, and `total_order_seek` when it wants to skip the filter.

**Where.** `rdb_datadic.h` (`m_prefix_extractor`, `get_extractor`), `rdb_datadic.cc` (`Rdb_key_def::setup`), `ha_rocksdb.cc` (`index_read_intern` chooses a prefix filter from the equality length; `is_myrocks_index_empty` and `Rdb_drop_index_thread::run` use `total_order_seek`). Config (MariaDB docs, same design): `rocksdb_override_cf_options` with `prefix_extractor=capped:8` and `whole_key_filtering=0`, plus the counters `Rocksdb_bloom_filter_prefix_checked` and `Rocksdb_bloom_filter_prefix_useful`. Source: `https://mariadb.com/docs/server/server-usage/storage-engines/myrocks/myrocks-and-bloom-filters`.

**Why.** Point lookups and unique checks on an absent key then cost roughly one bloom probe per level, not a block read. Range scans only benefit when the scan's prefix is equal-bound.

**Measured effect.** The VLDB paper (not read) reportedly relies on prefix bloom filters for equal-predicate range scans **[unverified]**. Callaghan's 2021 smalldatum post says bloom filters help but do not remove the seek overhead; QPS varied by up to 5x with LSM shape on `seekrandom` **[unverified: search snippet]**. The Rosetta paper says prefix blooms cannot help short range queries unless data is very sparse **[unverified: search snippet]**.

**[analysis] For Zeta.** Use the 4-byte index id plus the fixed columns as the prefix. Expected effect: large on unique-check misses (the common insert case) and small on 100-record scans, which seek once and then iterate. Keep whole-key filters off for index-prefixed column families, as MyRocks does, to save memory.

### 4. Per-index column families and per-level compression

**What it is.** Each index can live in its own column family (`get_gl_index_id` combines the CF id with the index number). Compression is set per level: none on L0/L1, LZ4 or Snappy in the middle, zstd on the bottommost level, with an optional shared dictionary.

**Where.** `rdb_datadic.h` (`get_gl_index_id`, `m_cf_handle`). Per-level config: TiKV's default in the existing `rocksdb.md` line 162, and the CIDR17 paper (the existing `rocksdb.md`).

**Why.** Compression ratio is highest on the bottom level, where about 90% of the data sits. Upper levels are rewritten often, so cheap compression keeps write amplification down.

**Measured effect.** CIDR17: per-level zstd plus a dictionary halved MyRocks's space versus compressed InnoDB; the existing `rocksdb.md` line 162 has the source.

**[analysis] For Zeta.** Zeta can compress blob files (values ≥ 512 B) with zstd and a dictionary at the bottom level, and leave the upper levels uncompressed. Separate CFs per index would let each index have its own bloom and compression settings, at the cost of more memtables and more background threads.

### 5. TTL, compaction filters and old-version cleanup

**What it is.** `Rdb_compact_filter` is a `rocksdb::CompactionFilter` with `IgnoreSnapshots()` returning true. For each key it reads the index id, drops every key of an index being dropped, and for TTL indexes drops the record when the stored 8-byte timestamp plus the TTL is at or before the expiry timestamp. The expiry timestamp is the oldest live transaction's timestamp, or the current time if that is 0. A stored timestamp of max `uint64` never expires.

**Where.** `https://raw.githubusercontent.com/facebook/mysql-5.6/fb-mysql-8.0.32/storage/rocksdb/rdb_compact_filter.h` (`Rdb_compact_filter::Filter`, `should_filter_ttl_rec`, `Rdb_compact_filter_factory::CreateCompactionFilter`). `rdb_datadic.h`: `m_ttl_duration`, `m_ttl_rec_offset`, `TTL_FLAG`. Drop-index: `Rdb_drop_index_thread::run`. The file `rdb_compact_filter.cc` returned 404, so the body of `Filter` is described from the header. The deletion-triggered compaction (CompactOnDeletionCollector) was not found.

**Why.** Dropping data during compaction costs nothing extra, so DROP INDEX and TTL cleanup never need a separate scan. The snapshot-based expiry timestamp makes it safe to drop data that no open transaction can see.

**Measured effect.** [unverified] Not measured in anything I read.

**[analysis] For Zeta.** This is the direct model for MVCC GC. Make the compaction filter drop each version older than the 30 s horizon, using the oldest-reader timestamp as the cutoff (the same as `oldest txn ts` above). The cut-off must come from the Raft-applied state, not from the local clock, so that replicas drop the same versions (see the determinism rule in CLAUDE.md). Use the filter for index drops as well, instead of a separate delete pass.

### 6. Bulk loading and SST ingestion

**What it is.** A bulk-load transaction buffers keys per index into SST files and ingests them with `IngestExternalFiles`, with the files moved rather than copied and global sequence numbers disabled. It then runs four phases: prepare (finish SST writers), merge (sort buffers, and do unique checks and partial-index materialisation), ingest (group by CF), and commit (mark files so they are not deleted on abort). Partial indexes buffer rows per prefix until a threshold, then write them, and reverse-CF prefixes get a sentinel. `rocksdb_bulk_load` enables it, and `bulk_load_size`, `bulk_load_allow_unsorted`, `bulk_load_allow_sk` and `bulk_load_compression_parallel_threads` tune it.

**Where.** `ha_rocksdb.cc`: `Rdb_transaction::commit_bulk_load`, `ingest_bulk_load_files` (calls `rdb->IngestExternalFiles`, and compacts and retries once for partial indexes), `finish_bulk_load`, `check_duplicate_sk`, `start_bulk_load`, `inplace_populate_sk` (builds a new secondary index with `bulk_load_key`), `rocksdb_check_bulk_load*` validators.

**Why.** An SST written in key order costs one sequential write and no memtable or WAL. Ingestion skips the write path entirely, so the bulk-load cost is close to the disk write.

**Measured effect.** [unverified] Not measured in anything I read.

**[analysis] For Zeta.** Raft snapshot install and bulk import can both use SST ingestion instead of replaying the log. Ingesting at the bottom level avoids rewrites. Keep the unique-check in the merge phase, as MyRocks does, so a duplicate fails the whole ingest.

### 7. Transactions: snapshot reads, row locks, WriteBatchWithIndex

**What it is.** A read-write transaction uses `GetForUpdate` for locking reads, with a per-transaction lock-count limit and a `no_wait` option (lock timeout set to 0). Plain reads use the transaction's snapshot. Writes go into the transaction's write batch with no read first. `Rdb_writebatch_impl` (replication) makes `get_for_update` a no-op that takes no locks. Commit writes a binlog marker into the write batch and calls `commit_no_binlog`. `WriteBatchWithIndex` is included in the header but its use sites were not reached.

**Where.** `ha_rocksdb.cc`: `Rdb_transaction::commit`, `Rdb_transaction_impl::get_for_update`, `put`, `delete_key`, `single_delete`, `get`, `Rdb_writebatch_impl`. Settings `write_batch_max_bytes`, `write_batch_flush_threshold`, `write_batch_mem_free_threshold`.

**Why.** Locks are only taken on the rows a statement reads for update, so most writes carry no lock cost.

**Measured effect.** [unverified] None found.

**[analysis] For Zeta.** Zeta has no interactive transactions, so `GetForUpdate` is not needed. Its equivalent is an apply-time check: the state machine reads the unique key inside the same apply batch, which is deterministic and needs no lock. Keep the write batch bounded (per CLAUDE.md, bounded batches).

### 8. Paper numbers and what MyRocks changed in RocksDB

**What it is.** The VLDB 2020 paper (Matsunobu, Dong, Lee, PVLDB 13(12):3217) reports the migration of Facebook's UDB fleet from InnoDB to MyRocks. The search snippet says the fleet needed less than half as many servers **[unverified]**, that MyRocks was slower than InnoDB on range queries **[unverified]**, and that bloom filters must stay cached in memory **[unverified]**.

**Where.** `https://www.vldb.org/pvldb/vol13/p3217-matsunobu.pdf` (not decodable here). The numbers the existing notes already hold are from CIDR17 and the FB blog: about half the space of compressed InnoDB, 10–15% of its write volume, and 10–20% more reads.

**Why.** The paper explains the changes to RocksDB that made the migration possible, which the existing `rocksdb.md` records as dynamic level bytes, tiered compression, dictionary compression and prefix blooms.

**Measured effect.** See above; the paper's own figures are unverified.

**[analysis] For Zeta.** The main lesson stands: space and write gains come from the LSM layout and compression, and the cost is reads. Zeta should measure reads on its own workload before it trusts the write gain.

### 9. Range-scan performance and mitigations

**What it is.** A range scan opens one iterator per LSM level and reads one block at a time, so the seek cost grows with the number of levels. Readahead (`compaction_readahead_size` and iterator readahead, enabled by `rocksdb_advise_random_on_open` being off) makes sequential reads larger. Iterator creation and `MergingIterator::Seek` are CPU hot spots.

**Where.** smalldatum posts (the Callaghan posts were read through search snippets and fetched pages):
- 2017-11-29 sysbench IO-bound small server, https://smalldatum.blogspot.com/2017/11/sysbench-io-bound-small-server-myrocks_29.html: full-scan throughput 0.68x InnoDB without readahead and 1.31x with it; CPU per row scanned 48.96 (none), 22.73 (readahead), 53.91 (InnoDB-5.6); read throughput 219.6 to 437.6 rMB/s with readahead. The author notes "an iterator open on each level of the LSM tree and RocksDB does page at a time reads".
- 2017-11-03 insert benchmark, Intel NUC, https://smalldatum.blogspot.com/2017/11/insert-benchmark-io-bound-intel-nuc.html: the secondary-index scan took 648 s without readahead and 589 s with it, against 587 s for InnoDB-5.6. CPU per row 16.9 MCPU for MyRocks against 7.6 for InnoDB-5.7.
- 2017-03-03 part 5, https://smalldatum.blogspot.com/2017/03/part-5-sysbench-larger-server-and-io.html: at range-size 10,000, MyRocks (uncompressed) 197 QPS against 381 for InnoDB-5.7; with zlib, 159 against 187.
- 2023-09 MyRocks 5.6 regression, https://mdcallag.github.io/posts_2023/sep23.ibench.56builds.u.html: on the q100 short-range step, `MergingIterator::Seek` rose from 15.96% to 18.90% of CPU, `BlockBasedTableIterator::SeekImpl` from 1.64% to 4.59%, `NewIteratorImpl` from 1.42% to 2.43%, and `ha_rocksdb::position_to_correct_key` from 17.90% to 21.12%. The author gives no root cause.

**Why.** The per-level seek is the fixed cost of every scan. Readahead helps long scans on rotating disks and some SSDs, but it trades latency on short ones.

**Measured effect.** Above, with sources. Readahead roughly doubled full-scan read throughput in the 2017 test, which was IO-bound.

**[analysis] For Zeta.** A 100-record scan is short enough that the per-level seek dominates, as in the q100 profile. Expected levers, in order: reuse iterators across requests instead of creating one per scan (the seek is the cost); keep the prefix bloom on so that equal-prefix scans skip files; use adaptive readahead only past a threshold, because the p99.9 target cares about the tail that readahead can add. On NVMe the gain from readahead should be smaller than in the 2017 HDD-era tests, so measure before enabling it.

---

### Most valuable for Zeta

1. Index-id prefix plus memcmp keys, with a self-describing secondary key (PK suffix) so that index scans give the PK without a second read.
2. Blind secondary writes; a point read only for unique checks, with a prefix bloom so absent-key checks are cheap.
3. Capped prefix bloom with the index id as prefix, whole-key filtering off.
4. Compaction filter as the MVCC GC and index-drop mechanism, with a Raft-applied cutoff (not `SingleDelete`).
5. SST ingestion for bulk load and snapshot install, with the unique check during the merge phase.
6. Per-level compression, zstd and a dictionary at the bottom level only (from CIDR17).
7. Iterator reuse and the per-level seek cost, which dominate 100-record scans.
8. Readahead only after measuring it against the p99.9 target.
