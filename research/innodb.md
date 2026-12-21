# InnoDB: what Zeta can learn from it

Research note for Zeta (Raft-replicated nodes whose state machine is Zeta's own LSM, with the fsynced Raft log as the only WAL). Date: 2026-12-17, extended 2026-12-21.

Method and confidence: I read these MySQL 8.4 reference pages (summarised by a small model on fetch, so exact defaults should be re-checked before they enter the spec):

- Redo log: https://dev.mysql.com/doc/refman/8.4/en/innodb-redo-log.html
- Doublewrite buffer: https://dev.mysql.com/doc/refman/8.4/en/innodb-doublewrite-buffer.html
- Change buffer: https://dev.mysql.com/doc/refman/8.4/en/innodb-change-buffer.html
- Adaptive hash index: https://dev.mysql.com/doc/refman/8.4/en/innodb-adaptive-hash.html
- Multi-versioning: https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html
- Buffer pool: https://dev.mysql.com/doc/refman/8.4/en/innodb-buffer-pool.html

and the Facebook MyRocks blog post for the InnoDB-versus-LSM numbers (https://engineering.fb.com/2016/08/31/core-infra/myrocks-a-space-and-write-optimized-mysql-database/). LOG20 (Haubenschild et al., SIGMOD 2020, https://db.in.tum.de/~leis/papers/rethinkingLogging.pdf) gives the instruction cost of classic ARIES logging. I did not read InnoDB source code. Where a summarised page had no content on a topic (flush lists, I/O capacity, group commit, redo write path) I used memory and say so: **[unverified]**. **[analysis]** marks my own reasoning. I ran nothing.

InnoDB is the classic reference, not a candidate: it exists only inside MySQL and MariaDB, with SQL-layer coupling.

## 0. Shape

```mermaid
flowchart TD
  SQL["SQL layer (MySQL server)"] -->|"row ops"| IDB["InnoDB"]
  IDB --> CB["clustered B+tree per table (primary key = row), 16 KiB pages by default, leaf record = key + DB_TRX_ID (6 B) + DB_ROLL_PTR (7 B) + columns (updated in place)"]
  IDB --> SB["secondary B+trees: key + PK, no hidden fields, delete-mark then insert"]
  IDB --> BP["buffer pool: LRU, midpoint insertion (old sublist 3/8), flush lists, page cleaners, adaptive hash index (hash of index-key prefix to record), change buffer (secondary-index changes)"]
  MT["mini-transaction"] --> RLB["redo log buffer"]
  RLB -->|"group commit, fsync"| RF["redo files (#ib_redo*)"]
  DP["dirty pages"] --> DW["doublewrite files (sequential, one fsync)"]
  DW --> DF["data files (in place)"]
  UNDO["undo logs (rollback segments in undo tablespaces): old row versions for MVCC and rollback, purge later"]
  CKPT["checkpoint LSN advances as page cleaners flush (fuzzy), recovery = redo from checkpoint LSN, then undo"]
```

## 1. Redo log, LSN and checkpoints

- The redo log is a circular set of files in `#innodb_redo`; since 8.0.30 the capacity is `innodb_redo_log_capacity`, changeable at runtime, split over **32 files** of 1/32 capacity each; a checkpoint LSN is written into the file header and the oldest data is truncated as it advances. Recovery scans all files and starts at the latest checkpoint LSN. Capacity default in 8.4 is 100 MB (**[unverified]**: the page showed 100 MB in an example, minimum 8 MB, maximum 128 GB). If the logs are below the limit, dirty pages are flushed less aggressively; above it, flushing gets more aggressive (redo page). That is the same idea as continuous checkpointing in LOG20 §3.4, except that InnoDB ties it to log capacity (a budget that **shrinks or grows the flushing rate**) rather than to log increments.
- The LSN is a byte position in the redo stream. The log is **physiological**: records name a page and describe the change within it, written in mini-transactions that make multi-page structure changes (splits) atomic **[unverified detail]**. This is what allows redo to be applied per page and in parallel, and it is why InnoDB can use **fuzzy checkpoints**: dirty pages are written at any time and the checkpoint LSN is the oldest unflushed page change. LOG20 describes precisely this design as ARIES's strength and its cost: "over 200 k instructions per TPC-C transaction spent for logging in Shore" against 15 k for LeanStore's version, and a single global log that stops scaling at about 4 threads in their implementation (LOG20 §1, §4.1). InnoDB has since reworked its redo path with lock-free log buffer writes in 8.0 **[unverified]**.
- `innodb_flush_log_at_trx_commit`: 1 (default) writes and flushes at every commit, 2 writes to the OS and flushes about once per second, 0 writes and flushes once per second. Group commit batches the fsync of concurrent committers **[unverified: the redo page does not cover it]**. Zeta's rule (R-STOR-3, E-0051) is that no mode acknowledges a write held only in memory, so InnoDB's modes 0 and 2 are what Zeta must not copy, and the lesson from the numbers people publish for MySQL is: always check the value of this knob before comparing against any MySQL figure.
- **Disabling redo logging** is possible for bulk load only (`ALTER INSTANCE DISABLE INNODB REDO_LOG`) and a crash while disabled can leave the instance unrecoverable (redo page).

**What the Raft log could replace.** **[analysis]** InnoDB's redo log is one log per instance, written by many threads with group commit, truncated at the checkpoint LSN. Zeta's Raft log has the same role but is **logical** and **cross-range**. Replacing InnoDB-style redo with it needs the three things listed in leanstore-umbra.md 4.5: page LSNs for idempotent replay, an atomic mechanism for page splits, and protection against torn page writes. InnoDB solves the last one with the doublewrite buffer, not with the log (next section), so even full physiological logging does not repair torn pages by itself.

## 2. Doublewrite buffer

- Before dirty pages go to their place in the data file they are written to doublewrite files (`#ib_<pagesize>_N.dblwr`, two per buffer-pool instance by default: one for the flush list, one for the LRU list) in one large sequential write with a single `fsync`; after a crash a torn page in the data file is repaired from the doublewrite copy, then redo is applied. "It does not double I/O cost" because the first write is sequential and batched (doublewrite page). Modes: `ON`/`DETECT_AND_RECOVER`, `DETECT_ONLY` (write only metadata, detect but not repair), `OFF`. It is automatically disabled on Fusion-io NVMFS with atomic writes.
- The MyRocks authors list it as a cause of InnoDB's write amplification: "InnoDB writes dirty pages twice" (FB blog).
- **[analysis]** Torn writes happen whenever a page is overwritten in place with a write larger than the device's atomic unit; 16 KiB pages exceed the 4 KiB atomic unit of nearly all NVMe drives, so InnoDB pays; with 4 KiB pages on drives that guarantee 4 KiB atomic writes (and an atomic-write-aware file system), it can be switched off. For Zeta's LSM none of this applies, because SSTs are immutable and a torn write damages only a not-yet-referenced file; this is a real advantage of the append-only design and the reason to keep the engine copy-on-write if a B-tree is ever added.

## 3. Buffer pool, flushing and eviction

- LRU with midpoint insertion: 3/8 of the pool (`innodb_old_blocks_pct`=37) is the "old" sublist; pages read from disk enter at the midpoint and become "young" only on a later access after `innodb_old_blocks_time` (1000 ms), so scans do not wipe the hot set. Linear read-ahead triggers at 56 contiguous pages (`innodb_read_ahead_threshold`); random read-ahead is off (buffer pool page).
- Flushing (not on the fetched page, **[unverified: from memory]**): page cleaner threads (default 4) write dirty pages from the flush list, ordered by oldest modification, at a rate derived from `innodb_io_capacity` (default 200, a number from the HDD era and a classic misconfiguration) and capped at `innodb_io_capacity_max` (2000); **adaptive flushing** adapts the rate to the redo generation rate; `innodb_max_dirty_pages_pct` (90) and `innodb_max_dirty_pages_pct_lwm` (10) set when aggressive flushing begins.
- **Stalls.** The well-known InnoDB stall is the redo log filling up before the checkpoint can advance: all user writes wait while the page cleaners catch up ("sync flush" / checkpoint age at its limit **[unverified]**), together with the flush-list and LRU-mutex contention in older versions. The common remedies are larger redo capacity and higher `innodb_io_capacity`, i.e. configuration. The page says: "If the logs are below the limit, dirty pages are flushed less aggressively" (redo page), which is the right feedback loop but reacts on a time scale of seconds.
- Compare with LeanStore, which makes the worker itself do page provisioning in proportion to demand (NVMe23 §3.3), and with an LSM, where the equivalent "log full" condition is a memtable flush or L0 build-up and is paced by R-LAT-3.

## 4. Change buffer and adaptive hash index

- **Change buffer**: changes to secondary-index leaf pages that are not in the buffer pool are cached in memory and merged when the page is next read; the aim is to avoid random reads on write-heavy workloads. Default max 25% of the pool (`innodb_change_buffer_max_size`), at most 50; the buffering setting `innodb_change_buffering` defaults to "none" in the 8.4 page. Downsides listed by the manual: it takes memory from data pages, merges can run for hours after heavy DML and continue after restart, and it brings no benefit when the working set is cached (change buffer page). **[analysis]** It is a poor man's LSM for secondary indexes: batch a random write for later. Zeta's W2 (insert with two secondary keys) already gets this for free from the LSM memtable. This is a point in the LSM's favour when comparing a B-tree against Zeta's ledger workloads: a B-tree needs a special mechanism (and its complexity) to make secondary-index maintenance cheap.
- **Adaptive hash index**: InnoDB watches index searches and builds a hash on index-key prefixes for hot pages, turning B-tree descents into hash lookups when the data fits in memory. It is partitioned (default 8 parts, max 512), has a latch per partition, and the manual warns that it can become a contention point and should be benchmarked on and off (AHI page). **[analysis]** Same shape as LeanStore's swizzling gain (skip the descent) with much more contention. Zeta's block cache plus an in-memory block index already gives one binary search per file; a per-key hash (of recently read keys) is the equivalent, and would only be worth it if profile shows the search is hot.

## 5. MVCC: clustered index with undo

- Each clustered-index record carries `DB_TRX_ID` (6 bytes) and `DB_ROLL_PTR` (7 bytes); clustered records are **updated in place** and the previous version is reconstructed by following the roll pointer into undo logs in rollback segments; insert undo is discarded at commit, update undo only when no snapshot can need it; **purge** removes delete-marked rows and old undo later, and falls behind if inserts and deletes arrive in small batches at similar rates, which "fills the table with dead rows" (MVCC page). Long-running read transactions block undo cleanup, so the manual recommends committing regularly.
- Secondary indexes hold no version fields; an update to an indexed column delete-marks the old record and inserts a new one; a read through a delete-marked or recently-changed secondary page must look up the clustered record to decide visibility, which defeats covering-index reads (MVCC page).
- MyRocks authors quantify the per-record cost: 13 bytes of hidden metadata per primary key entry (FB blog).
- **[analysis]** This is the opposite of Zeta's model (all versions in the same sorted structure, with a snapshot timestamp deciding visibility). The undo approach makes the *latest* version fastest to read and old versions slowest, and puts a hard dependency on a purge process; the LSM approach makes every version equal and relies on compaction to drop old ones. For snapshot reads at an HLC timestamp, CDC and follower reads (R-STOR-4, R-CDC-5), Zeta's approach is more natural. No evidence in these pages that undo-based MVCC outperforms it; the cost is a read-time chain walk and a purge debt (bounded-everything violation: R-LAT-3).

## 6. Group commit and clustering

- Clustering by primary key is the key to InnoDB's read performance: a point read is one B-tree descent; a range scan walks leaf pages that are physically near each other (subject to fragmentation: leaf pages are often only about 50% full after random inserts and online defragmentation rewrites them, per the FB blog). Zeta's hash-partitioned keys within a node already give point-read locality, and short scans use ordered index keys.
- Group commit: concurrent committers share one redo flush; in MySQL 5.6+ this was extended to the binary log (ordered commit stages) **[unverified]**. Zeta's Raft log already does group commit at the log writer.

## 7. Benchmarks

I found **no clean, published, neutral numbers** for InnoDB's per-core throughput or tail latency that can be compared with RocksDB or Zeta; MySQL published figures are almost always sysbench or TPC-C through the SQL layer, with unreported `innodb_flush_log_at_trx_commit` and binlog settings. What I can cite:

- MyRocks vs InnoDB (Facebook's own, vendor-affiliated, LinkBench, identical machines with PCIe flash, more than 24 hours): MyRocks 3.5x smaller than uncompressed InnoDB and 2x smaller than compressed; QPS competitive with both; "orders of magnitude" fewer bytes written; more than 6x faster on HDD; in production the MyRocks tier needed 50% less storage than compressed InnoDB (FB blog). Space and write numbers are on the LSM's side, which is the same result as CIDR17 in rocksdb.md.
- WiredTiger wiki iiBench (2015, vendor): WiredTiger 2.4x to 3x the insert rate of InnoDB (via a search summary, **[unverified]**).
- LOG20: classic ARIES logging in Shore-MT costs over 200 k instructions per TPC-C transaction and saturates with a single log at about 123 k tx/s (4 threads) in an implementation on a modern engine; Aether-style optimisations raise that to 180 k (LOG20 §4.1). These characterise the **design family** InnoDB belongs to, not InnoDB's current code.
- Zeta's own BENCHMARKS.md compares against Postgres, TiKV, Redis, SQLite and FoundationDB, not MySQL.

How Zeta could benchmark it: InnoDB cannot be embedded as a library (the embedded form, HailDB, was abandoned **[unverified]**), and there is no Rust crate. Run MySQL 8.4 (GPLv2) or MariaDB in a Docker container on Linux and drive it with `sysbench` (oltp_point_select, oltp_update_index, oltp_update_non_index) and a unique-key insert test, over the local socket from a Rust client such as `mysql_async` (check licence and version; **[unverified]**). A fair comparison with Zeta needs: `innodb_flush_log_at_trx_commit=1` and `sync_binlog=1` (or binlog off but still durable), `innodb_doublewrite=ON`, one 1 KiB-value table with a primary key and two secondary indexes for W2, compression off, buffer pool equal to Zeta's cache, `innodb_redo_log_capacity` large (say 8 to 16 GiB) and `innodb_io_capacity` set to the drive's real IOPS, single-node versus a single-node Zeta engine. The comparison would measure the SQL layer as much as the engine, so treat it as a ceiling for "a mature disk-based B-tree DBMS", not an engine benchmark.

## 8. Do not take, and take

**Take** (ranked):

1. **Redo capacity as a feedback budget that raises flushing pressure smoothly** (redo page): "above the limit, flush more aggressively". Zeta already truncates the Raft log at the applied/flushed index; make the flush rate a continuous function of Raft-log bytes retained rather than a threshold on memtable count. Effect: smoother tails; effort small; no format change. (Same recommendation as LOG20; this is the production-proven version.)
2. **Scan-resistant cache admission**: insert blocks read by a scan or compaction at the cold end (the "old sublist" with a 1 s promotion delay) so that scans do not flush the hot set. Zeta's block cache should keep compaction and long scans out of the hot set by construction; a one-line policy. No format change.
3. **Doublewrite lesson in reverse: keep the engine append-only.** Evidence: doublewrite page, FB blog. It is the reason in-place B-tree designs need either doublewrite or atomic writes, and a recorded reason for not switching engine type.
4. **Observability from the manual:** expose the checkpoint age, log-full waits and purge-lag-like counters (here: compaction debt, retained Raft log bytes, oldest snapshot age). Effort small.

**Do not take:** `innodb_flush_log_at_trx_commit` 0/2 modes (violate R-STOR-3); the change buffer (the LSM memtable already gives the effect); the adaptive hash index (contention, and benefit unproven for Zeta's block structure); undo-log MVCC (Zeta's version-in-key model fits snapshots at timestamps, CDC and follower reads better); knobs like `innodb_io_capacity`, `innodb_max_dirty_pages_pct`, read-ahead thresholds (Zeta's goal is zero config: derive them from measured device speed instead).

## 9. Could a B+tree like this beat Zeta's LSM on ledger workloads?

**[analysis]**, from the facts above:

- Small updates to hot keys: InnoDB updates the clustered record in place; many updates to the same page are absorbed in the buffer pool and written once per flush, with redo giving durability. That is very efficient for hot keys, as in an LSM memtable. But each update also writes redo, undo and, after flush, a 16 KiB page (twice, with doublewrite), so a ledger of 100-byte updates writes far more bytes than the same updates in an LSM (FB blog: "orders of magnitude" fewer writes for MyRocks, on a different, larger-than-memory workload).
- Point reads: one descent from a cached root to a leaf: very good in memory, comparable to Zeta's index-plus-block search; out of memory, one I/O per read for the B-tree vs up to one per level (with bloom filters, about 1 for leveled, FAST21 Table 3 in rocksdb.md) for the LSM.
- Short scans: B-tree leaves, adjacent pages: good, same as LSM blocks.
- Secondary indexes (W2): need the change buffer to avoid random reads; LSM does not.
- Space: 50% full leaves after random inserts and 13 B per record of MVCC fields (FB blog); Zeta's measured 1.03 to 1.2 GB for 1 GB of data is better than that.
- Latency stability: InnoDB's stall model (redo fill, page cleaner lag) is the same class of problem as WiredTiger's and is the reason people tune it.

Verdict: no evidence here that an InnoDB-style engine would beat Zeta's LSM on its target workloads on write amplification or space; a modern buffer-managed B-tree (leanstore-umbra.md) is the stronger challenger on reads, and its advantage is for data larger than memory on NVMe, which Zeta's benchmarks have not yet explored.

## 10. Verdict on adopting InnoDB outright

No. It cannot be used without MySQL (C++, GPLv2, no library form, no Rust binding), has its own redo log and doublewrite (everything Zeta wants to avoid), has no simulation hooks (threads, clocks, file I/O through the OS), and is in-place with torn-page machinery. Value is as a reference for what mature disk-based OLTP does.

## Source reading (2026-12-21)

Added 2026-12-21 from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

### InnoDB (page compression, compressed-page modification log)

Sources: https://dev.mysql.com/doc/refman/8.0/en/innodb-page-compression.html and https://dev.mysql.com/doc/refman/8.0/en/innodb-compression-internals.html (both read). The redo log, doublewrite, change buffer, adaptive hash index and flushing are already in innodb.md, so they are not repeated here.

#### 5.1 Transparent page compression with hole punching
- **What.** A page is compressed on write. If the result fits within the page size minus one filesystem block, it is written and the freed tail is punched out of the sparse file. Otherwise the page is written uncompressed. The size is tracked as `FS_BLOCK_SIZE`, `FILE_SIZE` and `ALLOCATED_SIZE`. Requires block size × 2 ≤ page size.
- **Measured.** No ratio given in the doc. Compression works only where the filesystem supports hole punching.
- **[analysis] for Zeta.** Zeta's LSM blocks could be compressed and punched into the file on Linux, for space savings with no change to the logical format. The stated limit (the compressed block must be smaller than page minus one filesystem block) fits Zeta's 4 KiB-aligned blocks poorly, so this is an option only for larger blocks. Measure the CPU cost on the read path first; it is not free at p99.9.

#### 5.2 Modification log instead of recompressing on each change
- **What.** Each compressed B-tree page keeps an uncompressed log of recent changes. Small inserts and updates append to the log. When the log is full, the page is uncompressed, the changes applied, and the page recompressed. If the result does not fit, the node splits and the operation is retried. Padding adapts to the observed split rate. Before a recompressed page is written, a copy is put in the redo log.
- **[analysis] for Zeta.** Zeta's blocks are immutable, so this exact pattern does not apply to the LSM. It would apply to any in-place index structure Zeta adds for secondary indexes: write an append log into a block and rewrite the block only when full, rather than recompressing per update.

#### 5.3 Adaptive LRU for compressed and uncompressed copies
- **What.** The buffer pool may hold a compressed copy, an uncompressed copy, both, or neither. Under I/O-bound load it evicts the uncompressed copy and keeps the compressed one. Under CPU-bound load it evicts both, giving memory to hot pages.
- **[analysis] for Zeta.** A two-tier block cache (compressed and decompressed) with a switch driven by measured CPU and I/O wait. The default should be uncompressed, since decompression on a hit costs p99.9 latency.

#### 5.4 Not measured
The InnoDB pages give no throughput or ratio numbers, so nothing in this section has a measured effect [unverified].

---
