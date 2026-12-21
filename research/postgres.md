# PostgreSQL storage, and B-trees against LSM-trees on SSDs

Research note for Zeta. Date: 2026-12-21. Part 1 covers what Postgres stores and what it costs, and the measured comparisons of B-trees and LSM-trees; part 2 covers techniques read from the Postgres source. Gathered from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

## Part 1: storage, write amplification and modern B-trees

Date of research: 2026-12-21. Sources were fetched or searched on that date. Items marked **[unverified]** could not be confirmed from a fetched page. **[analysis]** marks my own reasoning.

---

### 1. Heap pages, tuple layout, HOT, fillfactor, FSM, visibility map

**Pages and tuple layout**
- Tables and indexes are arrays of fixed-size pages, usually 8 kB, settable at compile time. Source: https://www.postgresql.org/docs/current/storage-page-layout.html
- Page header (PageHeaderData) is 24 bytes. Item pointers (ItemIdData) are 4 bytes each. Source: same.
- Heap tuple header (HeapTupleHeaderData) is 23 bytes on most machines (t_xmin 4, t_xmax 4, t_cid/t_xvac 4 overlaid, t_ctid 6, t_infomask2 2, t_infomask 2, t_hoff 1). Source: same.
- The page does not give a numeric TOAST threshold. Source: same, which points to the TOAST section.

**HOT (heap-only tuples)**
- HOT applies only when both conditions hold: (1) the update changes no column referenced by any index (summarizing indexes such as BRIN excepted), and (2) the old row's page has enough free space for the new version. Source: https://www.postgresql.org/docs/current/storage-hot.html
- Indexes keep pointing at the original item identifier, which becomes a redirect to the oldest version that may still be visible. Dead intermediate versions are removed during normal operation, including during SELECTs, and their item identifiers are reused. VACUUM is not required for this. Source: same.
- Lowering `fillfactor` makes HOT more likely but is not required, because new rows migrate to pages with free space. Source: same.
- Monitoring: `pg_stat_all_tables` columns `n_tup_upd` and `n_tup_hot_upd`. Source: same.
- **How often HOT applies in practice:** I found no measured production-wide HOT ratio. Only a vendor slide deck (OtterTune) ties a latency spike to non-HOT updates (100% of that spike), which is not a general measurement. Source: https://www.postgresql.org/docs/current/storage-hot.html (mechanism); no ratio source found. **[unverified]** as a general statistic.
- **[analysis]** For Zeta-like workloads with secondary indexes on updated columns, HOT rarely applies. Any update that touches an indexed column creates index entries for the new version.

**Free space map (FSM)**
- Stored in a separate `<filenode>_fsm` fork. Structured as a tree of FSM pages. The bottom level holds one byte per heap page, representing free space. Upper levels aggregate. Source: https://www.postgresql.org/docs/current/storage-fsm.html
- VACUUM's role in maintaining the FSM is not stated on that page. Source for that: `src/backend/storage/freespace/README`, which the page cites. **[unverified]** details.

**Visibility map (VM)**
- Stored in a `<filenode>_vm` fork. Two bits per heap page: all-visible and all-frozen. Indexes have no VM. Source: https://www.postgresql.org/docs/current/storage-vm.html
- Bits are set only by VACUUM and cleared by any data-modifying operation on the page. Source: same.
- Used by index-only scans, and the VM is about four orders of magnitude smaller than the heap, so it is usually cached. Source: https://www.postgresql.org/docs/current/indexes-index-only-scans.html

---

### 2. B-tree (nbtree): deduplication, bottom-up deletion, splits, index-only scans

**Deduplication (PG13+)**
- Release-notes text not retrieved. The PG13 feature is confirmed through the posting-list references in the PG 14.1 notes. Source: https://www.postgresql.org/docs/release/14.1/
- Cybertec: v12 improved index storage, and v13 added deduplication of index entries. Source: https://cybertec-postgresql.com/en/?p=34914 (search snippet only)

**Bottom-up index deletion (PG14+)**
- Runs during an index operation when a "version churn page split" is anticipated, using the "index unchanged" hint from the planner. It removes obsolete versions of logically unchanged index tuples to avoid a page split. Source: https://www.percona.com/blog/postgresql-14-b-tree-index-reduced-bloat-with-bottom-up-deletion/
- Measured (small synthetic test, 1,000-row table, 4 updates, autovacuum off): `foo_col1_idx` 104 kB (PG13.5) to 88 kB (PG14.1), a 15.4% reduction. `foo_col1_value_idx` 360 kB to 216 kB, a 40.0% reduction. Growth from initial size: 160%→120% and 400%→200%. Source: same.
- Applies to indexes created on PG12 or later; older indexes need REINDEX. Source: Cybertec search snippet (https://cybertec-postgresql.com/en/?p=34914), **[unverified]** on fetched page.
- **Caveat:** the benchmark is small and synthetic. It does not show production tail-latency effects.

**Page splits and index-only scans**
- Index-only scans need an index type that supports them (B-tree always does) and a query that references only indexed or INCLUDEd columns. Source: https://www.postgresql.org/docs/current/indexes-index-only-scans.html
- Index entries carry no visibility info. A heap visit is needed unless the VM all-visible bit is set. Recently modified pages have the bit cleared, so index-only scans help only when a significant fraction of heap pages are all-visible. Source: same.
- Included columns cost space in the index, and are only worth it when the table changes slowly. Source: same.
- B-tree page-split and fillfactor internals: the btree-implementation page returned 404 at the URL I tried. **[unverified]** on specific split behaviour.

---

### 3. WAL: full-page writes, wal_compression, checkpoints, background writer

**Full-page writes (FPW)**
- Default `on`. On the first modification of a page after each checkpoint, the entire page is written to WAL. Turning it off risks corruption after a crash. Source: https://www.postgresql.org/docs/current/runtime-config-wal.html
- A smaller checkpoint interval increases WAL output, partly negating the benefit. Source: https://www.postgresql.org/docs/current/wal-configuration.html
- Measured example (EDB): a 1-hour insert run throttled to 5,000 inserts/s produced about 2 GB of WAL with BIGSERIAL keys and more than 40 GB with UUID keys. Most FPWs occur right after a checkpoint. Source: https://www.enterprisedb.com/blog/impact-full-page-writes
- Measured example (EDB): a uniform UPDATE workload on 8 kB vs 4 kB pages reduced WAL from about 140 GB to about 90 GB. Source: same.
- Measured FPW-off vs FPW-on WAL comparison: **not found**. Source: same, which does not test it. **[unverified]**.
- Mark Callaghan post on FPW/WAL: **not found** in search. Source: search only.

**wal_compression**
- Default `off`. Compresses only full-page images, not row-change records. Methods: pglz (always), lz4 (`--with-lz4`), zstd (`--with-zstd`), and `on` selects the first available of these. Source: https://www.postgresql.org/docs/current/runtime-config-wal.html
- Version of introduction for each method: not stated on the fetched page. **[unverified]**.
- Benchmark (PG19devel, double-write-buffer test, max_wal_size=32 MB): lz4 raised FPW TPS on oltp_write_only from 9,651 to 13,772 (+43%). Without compression the advantage was +102% to +129%, because uncompressed images bloat WAL. Source: https://www.cybrosys.com/research-and-development/postgres/how-to-benchmark-postgresql-walcompression-comparing-off-pglz-lz4-and-zstd (search snippet, third-party; the exact source of these figures should be checked before citing).

**Checkpoint spreading**
- `checkpoint_completion_target` default 0.9. Dirty-buffer writes are spread over that fraction of `checkpoint_timeout`. Setting above 0.9 is not recommended. Source: https://www.postgresql.org/docs/current/wal-configuration.html
- The fetched page is the PG19 "current" docs. No version notes given.

**Background writer**
- Its parameters (bgwriter_delay, bgwriter_lru_maxpages) were not in the fetched pages. **[unverified]** for specifics.

---

### 4. MVCC and VACUUM: cost, bloat, autovacuum tail latency

- An UPDATE or DELETE does not remove the old row version. Space is reclaimed only by VACUUM, and unbounded growth is avoided only if VACUUM runs. A spike in updates can bloat a table to the point that VACUUM FULL or REPACK is needed. Source: https://www.postgresql.org/docs/current/routine-vacuuming.html
- Autovacuum trigger: `vacuum threshold = min(max threshold, base threshold + scale factor × reltuples)`. Insert-triggered vacuum also exists. Source: same.
- Default scale factor, threshold and cost delay values: **not on the fetched page**. Defaults are in postgresql.conf and section 19.10. **[unverified]** numeric defaults.
- Measured tail-latency example: OtterTune vendor slide deck, update-heavy workload, latency rose from 12 ms to 710 ms (60×), throughput dropped 25% during the spike. The deck ties a separate spike to non-HOT updates. Source: search snippet only, vendor material, not verified on a fetched page. **[unverified]**.
- Bloat-driven latency: Tiger Data says p95 latency climbs when dead tuples accumulate faster than autovacuum can clean them. No numbers. Source: https://www.tigerdata.com/blog/preventing-silent-spiral-table-bloat (search snippet).
- No 2024–2025 production postmortem with before/after p99 latency and VACUUM settings was found. Source: search only.

---

### 5. Measured write amplification: Postgres vs MyRocks/InnoDB (Callaghan, smalldatum)

**2024 IO-bound and cached comparison, 8-core / 16 GB server, Postgres 16.2 vs InnoDB 8.0.36 vs MyRocks 8.0.28 (RocksDB 8.7.0)**
Source: https://smalldatum.blogspot.com/2024/03/comparing-postgres-and-mysql-on-insert.html

- Dataset: cached 30M rows; IO-bound 800M rows. One client, up to 3 connections. Page sizes not stated.
- Space at test end (IO-bound): Postgres 192.6 GB, InnoDB 166.4 GB, MyRocks 54.8 GB. Postgres is about 3.5× MyRocks and InnoDB about 3×. The post's own summary says "~4X" for Postgres, which does not match its data.
- KB written per insert (l.i1): exact values not given. The post says Postgres writes about 9× more than MyRocks, and InnoDB about 80× more.
- Relative insert throughput (IO-bound, vs Postgres = 1): l.i1 InnoDB 0.83, MyRocks 11.45. l.i2 InnoDB 18.35, MyRocks 73.55. Cached l.i1 InnoDB 0.86, MyRocks 1.12.
- Range queries (IO-bound, relative QPS): InnoDB 0.42/0.47/0.55, MyRocks 0.07/0.06/0.06. Postgres is the baseline 1.0. Range CPU: InnoDB about 2.6× Postgres, MyRocks about 15×.
- Reads from storage per insert, l.i1: Postgres about 278× MyRocks; InnoDB about 859×.
- Postgres used about 927 inserts/s against a 1,000/s target in the IO-bound case.

**2023 raw numbers, 8-core AMD box (Beelink SER 4700u), 16 GB RAM, NVMe, Postgres 15.1 vs InnoDB 8.0.31 vs MyRocks 8.0.28**
Source: https://smalldatum.blogspot.com/2023/01/insert-benchmark-on-8-core-amd-server.html

- l.i1 (IO-bound, 1 thread), KB written per insert: Postgres 27.239, InnoDB 32.908, MyRocks 0.854.
- KB read per insert: Postgres 11.027, InnoDB 8.166, MyRocks 0.
- Page sizes: MyRocks 8 kB, InnoDB 16 kB, Postgres 8 kB.
- Postgres "doesn't have any IO efficiency optimizations for index maintenance." Source: same.
- Space: not reported in this post.
- **[analysis]** Postgres 27.2 KB/insert vs MyRocks 0.85 KB/insert is about 32×. The 2024 post's 9× figure is from a different setup and version, so the two are not directly comparable.

**Why MyRocks wins on writes (per the 2023 post)**: non-unique secondary index maintenance is read-free for MyRocks. Source: same.

---

### 6. "How to Write to SSDs" (Lee, Ziegler, Leis; arXiv 2603.09927; PVLDB 2026)

Sources: https://arxiv.org/html/2603.09927 (fetched), https://arxiv.org/abs/2603.09927, https://www.vldb.org/pvldb/vol19/p1469-lee.pdf

**Testbed**
- 8 enterprise SSDs from 5 vendors. Main: Samsung PM9A3 (894 GB), filled to ~90%.
- Server 1: 360 GB DRAM, 96-core AMD EPYC 9654P, 64 worker threads. Server 2 (FDP): 500 GB DRAM, 64-core Xeon Gold 6342, 32 workers.
- Workloads: YCSB-A (50/50 read/update, Zipf θ=0.8) and TPC-C. Buffer pool 5–20% of dataset (10% main). Runs until writes reach ≥4× device capacity; metrics from the final hour.

**Out-of-place design ("Z LeanStore")**
- Base is LeanStore, a B-tree engine, with vmcache as buffer pool, supporting 1:N PID-to-offset mapping.
- Placement by estimated page "expected deathtime" (EDT), from a write timestamp in the page header and the last n write timestamps (n=4). Pages with similar EDTs are grouped and packed together. Each group goes to the active zone with the closest average EDT, or a new zone.
- Zones are sized to the SSD's GC unit (512 MB zones, up to 16 open, in the main run).
- Mapping: PID2OffsetTable (PID → offset, compressed size), plus reverse StorageSpace table, ActiveGroupHistory.
- GC: greedy baseline; GDT-based GC sorts valid pages by descending EDT; NoWA-aware GC keeps invalidation balanced across active zones; GC-unit alignment.
- Compression: each 4 KiB page compressed independently (LZ4 or ZSTD), then bin-packed into 4 KiB slots, so each read is one 4 KiB access. Compressed size as % of original: LZ4 TPC-C 49.0%, YCSB 41.2%, Email 40.1%, URL 25.0%, Wiki 31.3%. ZSTD TPC-C 36.5%, YCSB 34.4%, Email 27.4%, URL 14.5%, Wiki 17.8%.

**Optimization ladder (800 GB, YCSB-A, PM9A3)**

| Version | OPS (K) | DB WAF | SSD WAF | Physical writes (B/op) |
|---|---|---|---|---|
| In-place (baseline) | 229 | 2.00 | 2.36 | 4,378 |
| Out-of-place | 230 | 4.06 | 1.94 | 7,274 |
| + compression + page packing | 380 | 0.62 | 1.95 | 566 |
| + GDT | 458 | 0.59 | 1.96 | 1,110 |
| + NoWA | 510 | 0.60 | 1.07 | 606 |
| + GC-unit alignment | 535 | 0.60 | 1.00 | 567 |
| Full design minus compression | 328 | 3.58 | 1.00 | 3,364 |

- Total WAF 800 GB: 4.72 → 0.60 (7.8× reduction). Total WAF 160 GB: 2.33 → 0.53 (4.4×).
- Without compression: total WAF 31% lower than in-place, 2.18× lower than naive out-of-place.
- Hit ratio ~0.92–0.93. CPU 5% (in-place) vs 8.3% (full design).
- Cross-SSD YCSB-A flash-write reduction: 6.2× (Solidigm D7-P5520) to 9.76× (Kioxia CM7-R). Out-of-place SSD WAF ~1 on all but D7-P5520 (1.12). In-place SSD WAF 1.93–2.68.
- Abstract: throughput gain 1.65–2.24×.
- TPC-C (15,000 warehouses, 1.6 TB, FDP SSD A): 2.45× more new-order transactions in the same runtime; for the same count, in-place causes 7.2× more flash writes.

**ZNS and FDP**
- ZNS, YCSB-A at 800 GB: 330.3K OPS vs in-place CNS 156.8K (2.1×) and out-of-place CNS 322.2K (1.03×). At 1,500 GB ZNS is 31% faster than CNS, mainly from lower DB WAF. At matched fill factor, only ~10% faster.
- FDP (SSD A, 1.6 TB): in-place total WAF 3.96, 437K OPS. Out-of-place with NoWA: total WAF 0.57, 541K OPS. With FDP hints instead of NoWA: 0.54, 553K OPS.
- GC-unit inference: FDP SSD A reclaim unit 8,496 MB; WAF reaches 1 at 16 GB zones. Others 4–8 GB. Without FDP/OCP, 32 GB is the recommended safe upper bound.

**Discrepancy noted:** third-party summaries give 9.8× for flash writes; the paper's own figure for the YCSB-A ladder is 7.8× (800 GB). The abstract range is 6.2–9.8×.

**[analysis] Relevance:** the big win is from out-of-place writes plus page placement by update-time grouping, which keeps SSD WAF near 1. This is a write-path design, applicable to either a B-tree or an LSM's output files.

---

### 7. InnoDB vs MyRocks at Meta (Matsunobu, Dong, Lee; PVLDB 13, 2020)

Source: https://www.vldb.org/pvldb/vol13/p3217-matsunobu.pdf (PDF binary not readable by my fetch tool; figures below come from search snippets of the paper and Meta's engineering posts, so exact numbers should be checked in the PDF.)

- Space: MyRocks about 2× smaller than compressed InnoDB. Drivers: RocksDB has no fixed page size (a page compressed to 5 KB uses 5 KB, not InnoDB's 8 KB), and InnoDB stores 13 bytes of uncompressed metadata per record. Source: https://engineering.fb.com/2016/08/31/core-infra/myrocks/ (search snippets; **[unverified]** exact paper wording).
- Writes: Meta reports MyRocks wrote "orders of magnitude less" than InnoDB, and the results depended heavily on workload. Source: same.
- InnoDB's write drawbacks: double-writing dirty pages for crash recovery, and fixed compressed page sizes that leave unused space. Source: same.
- Reads: MyRocks trailed InnoDB on range queries; LSM needs Bloom filter caching in memory. Source: VLDB 2020 PDF (summarised in search).
- On HDD, LinkBench ran more than 6× faster on MyRocks. Source: engineering.fb.com (search snippet).
- Exact write-amplification multiple from the paper: **not verified**. **[unverified]**.

---

### 8. Recent B-tree vs LSM comparisons with numbers

- **Qiao et al., FAST '22** ("Closing the B-tree vs. LSM-tree Write Amplification Gap..."): https://arxiv.org/abs/2107.13987 and https://www.usenix.org/system/files/fast22-qiao.pdf
  - Three B-tree techniques: deterministic page shadowing, localized page modification logging, sparse redo logging. The abstract claims over 10× B-tree write-amplification reduction, with similar or smaller WA and physical space than RocksDB.
  - Their 500 GB test with 15 GB cache: B-tree WA 28 at 8 kB pages and 36 at 16 kB, roughly matching RocksDB at the larger page size. LSM WA rises with dataset size because levels increase. Source: https://www.usenix.org/publications/loginonline/revisit-b-tree-vs-lsm-tree-upon-arrival-modern-storage-hardware-built (search snippet).
  - B-trees can have lower write amplification at record sizes of 1 KB and above. RocksDB's WA depends weakly on record size. Source: FAST '22 PDF (search snippet).
  - Dates: 2021–2022, not 2024–2026.
- **BVLSM (arXiv 2506.04678, 2025):** LSM write-amp reduction on NVMe via WAL-time key-value separation for large values. Not a B-tree comparison. Source: https://arxiv.org/pdf/2506.04678 (search snippet only).
- **Practitioner ranges** (B-tree WA 3–10×, LSM WA 10–30× under heavy compaction, LSM space amp 1.1–1.5×): unsourced. Source: https://systemdesignprimer.substack.com/p/the-write-that-becomes-ten-writes. **[unverified]**.
- No 2024–2026 head-to-head on NVMe with dataset-to-memory ratios was found. Venues to check: FAST, VLDB, SIGMOD, DaMoN. **[unverified]** absence.

---

### Summary of what matters for Zeta

1. Postgres's write cost on inserts with secondary indexes is index maintenance and FPW, not the heap itself. Measured: 27 KB/insert (Postgres 15.1) vs 0.85 KB/insert (MyRocks), 2023 hardware [smalldatum 2023].
2. Out-of-place B-tree writes with EDT-based page placement and per-page compression can bring SSD WAF near 1 and total WAF to about 0.5–0.6 [Lee et al. 2026], which removes the classic B-tree write-amp penalty on SSDs.
3. HOT does not help when a secondary index column changes. Bottom-up index deletion (PG14+) saves index size under churn but is small in the synthetic test.
4. Postgres's range-scan advantage is in the 2024 Callaghan data (MyRocks is about 15× the CPU and 0.06× QPS of Postgres on range scans), so Zeta's LSM scan path needs work.
5. Key unknowns: exact KB/insert numbers from the 2024 post, the MyRocks 2020 paper's WA table, and autovacuum defaults.
</content>
</invoke>

## Part 2: techniques from the source

Research note for Zeta (Rust KV database; fsynced Raft log as only WAL; own leveled LSM with blob files; MVCC with ~30 s history; NVMe; strict p99.9; deterministic simulation). Date: 2026-12-21. Style follows research/innodb.md.

Method: WebFetch of raw files from https://github.com/postgres/postgres (master). Read: src/backend/storage/buffer/README, src/backend/access/nbtree/README, src/backend/access/heap/README.HOT, src/backend/storage/aio/README.md, src/backend/storage/aio/read_stream.c, src/backend/access/transam/README, src/backend/access/transam/xlog.c (first ~100 KB of 354 KB), src/include/storage/checksum_impl.h, src/backend/access/heap/pruneheap.c, src/backend/access/heap/visibilitymap.c, src/backend/access/nbtree/nbtsplitloc.c, src/backend/storage/buffer/bufmgr.c (first ~100 KB of 268 KB). Not reached: the visibility map README, toast_internals' thresholds (in access/heaptoast.h, not fetched), BufferSync body, the tail of xlog.c. Nothing was cloned or built. Page summaries came from a small model, so exact constants should be re-checked against the source before they enter the spec. Facts from the fetched text are cited by file; anything from memory is **[unverified]**; my reasoning is **[analysis]**. I measured nothing: no measured-effect figures were in the pages read, so "measured effect" is mostly "none stated".

### 1. Buffer manager

**Clock-sweep replacement.** Each buffer has a usage counter that rises on pin, capped at a small limit. A hand (`nextVictimBuffer`) sweeps circularly under `buffer_strategy_lock`: pinned buffers are skipped, a nonzero count is decremented, and an unpinned buffer at zero is taken. A dirty victim is written before reuse. Where: src/backend/storage/buffer/README; `GetVictimBuffer()` in bufmgr.c. Why: approximates LRU without a list lock per access. Measured: not in the pages read. **[analysis]** Zeta's block cache could use the same counter-and-hand scheme. It is cheap and lock-light, and it suits a point-read-heavy cache. The cap on the counter limits how long a block survives after its last hit.

**Ring buffers for bulk access.** Bulk reads use a ring of at least 256 KB, grown to `io_combine_limit * effective_io_concurrency` while I/O is in flight. VACUUM uses a ring sized by `vacuum_buffer_usage_limit`. Bulk writes (COPY) use 16 MB. All rings are capped at 1/8 of `shared_buffers`. A ring buffer that is dirtied is dropped from the ring instead of reused. Where: buffer/README, "Buffer access strategies". Why: a sequential scan or compaction must not evict the hot set. **[analysis]** This is the same goal as InnoDB's midpoint insertion, reached by a different route. For Zeta, compaction and range scans should read through a bounded private ring, not the shared block cache. That protects the p99.9 of point reads during compaction.

**Background writer.** It scans forward from the clock hand without moving it, and writes dirty, unpinned buffers with a zero usage count, holding a share-exclusive content lock. Where: buffer/README, "Background writer". **[analysis]** It writes only what the sweep would evict soon, so the foreground rarely has to write. Zeta's flusher can take the same rule: write back the blocks that are about to leave the cache.

**Checkpoint write ordering and spreading.** The checkpoint sorts dirty buffers by buffer tag (`ckpt_buforder_comparator`, `buffertag_comparator` in bufmgr.c, which is the sorted file-and-block order **[unverified: key order from the comparator names]**). Writes are paced so that progress is spread over `checkpoint_completion_target`, using per-tablespace progress slices (`CkptTsStatus`, "to make progress comparable between tablespaces"). After each write, the file's range is queued for kernel writeback (`ScheduleBufferTagForWriteback`, `IssuePendingWritebacks`, GUC `checkpoint_flush_after`). Where: bufmgr.c `BufferSync`, `CkptTsStatus`. The body of `BufferSync` was past the 100 KB I read, so the pacing details are **[unverified]**. **[analysis]** Sorting by block gives the device nearly sequential writes on NVMe too, and kernel writeback hints let the device merge them. For Zeta, the equivalent is that flush output for each sorted run is already sorted by key, which the LSM gives for free. The lesson to take is the pacing: track progress against the planned work, not against wall time.

### 2. Asynchronous I/O (PostgreSQL 18)

**I/O methods.** `io_method` is one of `sync` (the AIO API with synchronous I/O, used for debugging and as fallback), `worker` (I/O handed to worker processes, available everywhere), or `io_uring` (Linux 5.1+, submitted from the issuing process, so fewer context switches). Where: src/backend/storage/aio/README.md. Which one is the default is from memory **[unverified]**. Measured: none stated in the README. **[analysis]** Zeta is Rust with its own I/O interfaces. A `Sync`, `Worker`, and `io_uring` set behind the injected I/O trait matches its determinism rule: simulation uses the sync method, production uses io_uring. The same trait then lets the simulator model asynchronous completion order.

**Handle lifecycle.** `pgaio_io_acquire` always succeeds and a backend may hold only one undefined handle. Completion callbacks (`pgaio_io_register_callbacks`, e.g. `PGAIO_HCB_SHARED_BUFFER_READV`) run in critical sections and may run in any backend, so they never raise errors. The issuer checks its result and reports it itself (`pgaio_result_report`). Partial reads are reissued by the caller. A `PgAioWaitRef` carries a generation, so it stays valid when the handle is reused. Where: aio/README.md, "I/O Handle Lifecycle". Why: completions run on any thread, so errors have to be reported by the owner. **[analysis]** Zeta's I/O completions should be plain data passed to the owner's task, with no error paths inside the completion. The generation-tagged wait reference is worth copying: it makes a stale wait harmless.

**Batching.** `pgaio_enter_batchmode` / `pgaio_exit_batchmode` bracket several I/Os for one submission. The README warns that unsubmitted I/Os can deadlock if this backend waits on a backend that is waiting on one of its unsubmitted I/Os. Where: aio/README.md, "Batching". **[analysis]** The deadlock warning applies to any engine that batches submissions. In Zeta's simulator it must be a checked invariant: never wait on a task while holding unsubmitted I/O.

**Read streams and distance control.** `read_stream.c` runs the look-ahead. Two distances: `readahead_distance` (how far I/O is started) and `combine_distance` (how far blocks are gathered into one read). Both start at 1. A wait for I/O doubles `readahead_distance` (cap `max_pinned_buffers`). Any I/O doubles `combine_distance` (cap `min(io_combine_limit, max_pinned_buffers)`). Hits shrink both by one per read, but only after a holdoff of `max_pinned_buffers` reads since the last I/O. `max_pinned_buffers = (max_ios + 1) * io_combine_limit`. Adjacent blocks are merged into one pending read (`read_stream_look_ahead`), and the read is issued at `combine_distance`, at end of stream, or when nothing is pinned. Where: src/backend/storage/aio/read_stream.c. Measured: none in the file. **[analysis]** This is the best-specified adaptive prefetch I found. For a range scan of 100 records, Zeta's leaf or block fetch can use the same two-distance rule: grow on a wait, grow the merge window on any miss, shrink only after a holdoff. Merging adjacent blocks into one read is directly relevant to Zeta's scan, because LSM blocks of one SST are often adjacent on disk. Expected effect: fewer, larger NVMe reads on 100-record scans, a plausible win on the scan gap. Needs measuring; the fact that Postgres beats Zeta on range scans is consistent with this being a major part of it **[analysis]**.

**Vectored I/O.** `smgrstartreadv()` takes a block count and a page array (aio/README.md). **[analysis]** Zeta's block read path should take a vector of block handles in the same way, so adjacent blocks can merge in one syscall.

### 3. WAL insertion, group commit, full-page writes

**Parallel insertion locks.** `NUM_XLOGINSERT_LOCKS` is 8. Each `WALInsertLock` has an `LWLock`, an atomic `insertingAt`, and `lastImportantAt`, padded to a cache line. `insertingAt` tells a flusher how far in-progress insertions have got, so a flush waits only for insertions to the buffers it is writing. Space is reserved under the `insertpos_lck` spinlock (`ReserveXLogInsertLocation`, advancing `CurrBytePos`), then the record is copied outside it (`CopyXLogRecordToWAL`). Where: src/backend/access/transam/xlog.c. Why: copying a record is much more expensive than reserving its place, so only the reservation is serialised. **[analysis]** Zeta's Raft log has one writer per node, which may be a point in its favour, but the same split pays if the leader serialises entry encoding. Reserve the log slot under a short lock, encode outside it, and let the flusher wait only for the slots below its cut. Expected effect: less contention with many clients, which is not Zeta's current bottleneck; the single-client insert latency is.

**Group commit.** `XLogFlush(record)` returns early if the record is already flushed. Otherwise it waits for in-flight insertions (`WaitXLogInsertionsToFinish`). A backend that fails `LWLockAcquireOrWait(WALWriteLock)` loops back and finds that a peer has flushed its record. `commit_delay` (microseconds, default 0) makes a committer sleep before flushing, but only if `CommitSiblings` (default 5) other transactions are active. After the sleep, insertions are waited for again so the flush covers them. Where: xlog.c `XLogFlush`, `CommitDelay`, `CommitSiblings`. Measured: none in the file. **[analysis]** The default `commit_delay` of 0 is itself a finding: Postgres does not add latency by default, and the group forms naturally from the lock wait. Zeta should do the same. The optional delay only helps when fsync is the bottleneck and many clients are active. For single-client insert latency it must stay 0. Do not copy a fixed delay into Zeta's Raft log path, since it directly adds to p99.9 under light load.

**Full-page writes.** The first WAL record that touches a page after a checkpoint carries the full page image. Detection: the page LSN is older than the redo pointer of the last checkpoint. Replay restores the image instead of redoing the change. Images are added when `full_page_writes` is on or a backup is running. Flags: `REGBUF_FORCE_IMAGE`, `REGBUF_NO_IMAGE`, `REGBUF_WILL_INIT`, `REGBUF_STANDARD`. Where: src/backend/access/transam/README, "Full-page writes". Why: it makes torn-page repair possible from the log alone. **[analysis]** Zeta's LSM has no in-place page writes, so it needs no full-page images for the state machine. It is the cost that a B-tree on the same log would inherit, and it is a strong argument for keeping the engine copy-on-write, as innodb.md already says. Expected cost if a B-tree is added: one full page image per page per checkpoint interval, which shows up in WAL volume and in the p99.9 of the first write after each checkpoint.

**WAL buffer rules.** Each data page carries the LSN of its latest record. Before a dirty page is written, WAL must be flushed to at least that LSN. Where: transam/README, "WAL buffer write rules". Hint-only changes use `MarkBufferDirtyHint`, and with checksums on they emit `XLOG_FPI_FOR_HINT`. Async commit (`synchronous_commit = off`) records the LSN in shared memory and lets the WAL writer flush every `wal_writer_delay`. Where: transam/README. **[analysis]** Zeta has no async-commit option, which is correct under its rule (R-STOR-3). But the hint rule matters for MVCC hint bits: setting a hint on a page should not force a full-page image unless checksums need it.

**wal_compression.** Declared as `wal_compression = WAL_COMPRESSION_NONE` in xlog.c. The compression code was not in the part read. **[unverified]** that it uses lz4 or zstd from memory. **[analysis]** Compressing the Raft log payload is a candidate when the entries are large. Keep it off on the commit path unless a benchmark shows a net win on p99.9.

**Zero-filled WAL pages.** `AdvanceXLInsertBuffer` zeroes each new WAL page and writes a page header. Segment-end padding is zeroed with headers between zero runs, which the comment says helps compressibility. Where: xlog.c. **[analysis]** A cheap rule for Zeta's log: zero the tail of a partial block so that torn tails are recognised by an all-zero record header, not by a CRC alone.

### 4. nbtree

**Lehman-Yao high keys and right-links.** Each page has a right-link and a high key. A search whose key is greater than the high key follows the right-link, repeating if the page split more than once. Pivot tuples only steer; truncated attributes become minus infinity. Heap TID breaks ties, so keys are unique within a level. Where: nbtree/README. **[analysis]** Zeta's B-tree option would take this for concurrent splits without a global latch. The LSM has no equivalent need, but a range scan over an SST index could use the same "follow the sibling" rule if it ever has to read across blocks while a compaction swaps them.

**Suffix truncation.** Pivot tuples drop key attributes not needed to separate the two halves of a split. Truncation is at whole-attribute granularity. Based on Bayer and Unterauer's prefix B-trees. Where: nbtree/README; nbtsplitloc.c. Measured: none in the pages read. **[analysis]** Zeta's index blocks in the LSM can hold shortened separators the same way. This raises fan-out and so cuts the number of index blocks read per point lookup, a direct gain on point-read p99.9.

**Page split location.** `_bt_findsplitloc` picks the split from a few candidates that equalise free space, counting the incoming item, with fillfactor applied on rightmost pages. Truncation is secondary to free space, except with many duplicates. Leaf pages assume a heap TID is appended to the new high key. Where: nbtsplitloc.c header. **[analysis]** Not needed unless a B-tree is built. Its main lesson is to count the incoming item in the split decision, which avoids an immediate second split.

**Deduplication (posting lists).** Equal non-pivot tuples are merged into one posting list of TIDs. It runs lazily, only when a page would otherwise split, and after LP_DEAD items are removed. Where: nbtree/README. Measured: not in the pages read **[unverified]**: the PostgreSQL 13 release notes report large size reductions for duplicate-heavy indexes. **[analysis]** Zeta's secondary indexes are LSM entries keyed by (secondary key, primary key). Equal secondary keys repeat their prefix. Prefix compression in the block format gives most of this for free, and the lazy, only-when-needed rule is the principle to keep.

**Bottom-up index deletion.** Triggered by an executor hint, or by churn in unique indexes. It is heuristic: it may find nothing, and it uses the same WAL record as simple deletion. Where: nbtree/README; "Bottom-up index deletion". **[analysis]** The idea is to clean up versions the heap already knows are dead, only in the page that is about to split. Zeta's compaction can do this: when merging an SST, drop index entries whose version is below the 30 s history horizon, instead of waiting for a full compaction. This is the "kill before split" rule applied to LSM merges.

**LP_DEAD hints.** Plain index scans set LP_DEAD on entries whose heap tuples are dead to all. The bit needs only a share lock. Physical removal needs an exclusive lock. Standbys ignore these bits. Each deletion record carries a snapshot conflict horizon. Where: nbtree/README. **[analysis]** Zeta's MVCC history window (~30 s) gives a clear horizon. A read that finds a version older than the horizon can mark it dead for the next compaction, without writing. That is the same cheap hint, and it needs no extra WAL.

**Rightmost-insert fastpath.** A backend caches the last rightmost leaf it inserted into and skips the descent when it is still rightmost and correct. It needs no interlock because only one rightmost leaf is non-ignorable. Where: nbtree/README. **[analysis]** For Zeta's memtable (a sorted structure), the sequential-key case is the same: keep a finger to the last insert position. It is cheap and helps monotonic keys (time-ordered ledger IDs), which the benchmarks likely use. Expected effect: a shorter search per insert for the sequential-key workload. Needs measuring.

### 5. Heap, HOT, visibility map, FSM

**HOT updates.** An UPDATE is HOT when the new version fits on the same page and no indexed column changes. Values are compared bitwise. The new version is marked heap-only and the old one HEAP_HOT_UPDATED, so the chain keeps one index entry at the root. Where: src/backend/access/heap/README.HOT. Measured: not in the page read. **[unverified]**: Postgres reports large write savings for update-heavy tables with HOT. **[analysis]** Zeta's LSM has no "index entry per version" problem only if the secondary index is keyed by version. Check Zeta's secondary-index design: if an update to a non-indexed field still writes secondary entries, a HOT-style rule (skip the index write when no indexed column changed) saves LSM write amplification directly. That is the single most transferable idea here.

**Redirect line pointers and pruning.** When the root version is dead but later versions live, its line pointer becomes LP_REDIRECT to the next live version, and dead middle versions are unused. Pruning runs on access, conditional on a page hint (`pd_prune_xid`) and on free space being below a threshold, and takes the cleanup lock without blocking. Where: pruneheap.c `heap_page_prune_opt` (threshold `Max(fillfactor free space, BLCKSZ/10)`), `heap_page_prune_and_freeze`, `heap_prune_chain`; README.HOT. Pruning writes WAL (`log_heap_prune_and_freeze`) with a snapshot conflict horizon chosen as the newest of the candidates. The code comment says "Pruning must never leave behind a DEAD tuple that still has tuple storage." **[analysis]** Zeta's version chains are in the LSM, so there is no in-place pruning. The analogue is that the memtable and compaction drop versions older than the horizon on their own, and a point read may do an opportunistic trim of its own block. The important rule is that a version a reader might need is never dropped, and that the drop is guarded by the same horizon the reads use (the 30 s window).

**Fillfactor.** In Postgres it sets the free-space target that triggers pruning. Otherwise only leaf-split fillfactor (nbtsplitloc) has an effect. **[analysis]** Zeta has no pages to fill, so there is no equivalent. An LSM's equivalent is the target size of a block, and that is a fixed design choice, not a knob.

**Visibility map.** Two bits per heap page: all-visible and all-frozen (visibilitymap.c header). A set bit is always true; an unset bit may still be true. Every bit change is WAL-logged with the operation that caused it. Clearing happens under the heap lock in the same critical section as the change. Setting it requires the WAL for the changes that made the page all-visible to be flushed first. The map is one bitmap page per 4 heap pages per byte. Where: src/backend/access/heap/visibilitymap.c. Measured: not in the page read. **[analysis]** Index-only scans use this to skip the heap lookup. Zeta's equivalent is a per-SST or per-block "all keys visible at or below the horizon" bit, computed at compaction. A point read or a 100-record scan can skip reading the value blob when the bit says the newest version is the only one and is committed. Expected effect: fewer blob reads on scans whose values are large (blobs are for values >= 512 B). The bit must be conservative (set only when true) and must be cleared by any write that makes it false.

**Free space map.** Not fetched (the FSM README was not in the read set). **[unverified]**: it is a tree of one-byte free-space categories per heap page. **[analysis]** Not needed by an LSM.

### 6. Checksums and torn writes

**Page checksum.** A 32-bit checksum with 32 parallel partial sums over 4-byte words. Each round is `hash = (hash ^ value) * 16777619 ^ ((hash ^ value) >> 17)`. The 32 sums are XORed together, then reduced to 16 bits, 1..65535 (zero is avoided). The block number is folded in, so a page at the wrong location fails. The stored `pd_checksum` is zeroed during computation. Where: src/include/storage/checksum_impl.h, `pg_checksum_page`. Why: speed, since the page can be read from the OS cache faster than it can be checksummed, and the 32 independent sums hide multiply latency and vectorise (the count 32 fits SSE registers). Measured: not in the page read. **[analysis]** Zeta should checksum blocks with a fast, parallel-friendly hash and include the block's logical position (its file ID and offset), so a block read from the wrong place fails. Keep it out of the hot path if the block is already checked by the file's own footer.

**Torn-page protection.** Postgres relies on full-page writes in WAL, not on a doublewrite area (see transam/README). **[analysis]** This contrasts with InnoDB's doublewrite (innodb.md section 2). Zeta's LSM writes new immutable files and never overwrites in place, so it needs neither. The Postgres lesson for a B-tree option is: the cost is paid in WAL, once per page per checkpoint.

### 7. Other byte- and page-level ideas

**TOAST.** Values are compressed only if the result is more than 2 bytes smaller (`toast_compress_datum`, toast_internals.c). The method is pglz or lz4 (`default_toast_compression`). Chunks are sized by type (`TOAST_MAX_CHUNK_SIZE`). Thresholds (`TOAST_TUPLE_THRESHOLD`, `TOAST_TUPLE_TARGET`) are in access/heaptoast.h, not fetched **[unverified]**: from memory the threshold is about BLCKSZ/4 (about 2 KB at the default page size). **[analysis]** Zeta's blob threshold is 512 B, which is much lower. Two things to take: skip compression unless it saves more than a fixed margin (a small absolute gain is not worth CPU), and make the decision once at write time, so reads never decompress unless the value is read.

**Zero-run and header layout.** The WAL code zeroes page headers so that compressible runs survive (xlog.c, segment padding). **[analysis]** Keep Zeta's block headers at fixed offsets with zero padding, so that the block compresses well if compression is ever added.

### What Zeta should and should not take

Take:
1. **Two-distance adaptive read-ahead with merge of adjacent blocks** (read_stream.c). Most direct gain for 100-record scans. Measure first.
2. **Index-only visibility bit** (visibilitymap.c) as a per-block "newest version is committed and the only one" flag set at compaction. Skips blob reads on scans.
3. **HOT-style rule**: no secondary-index write when no indexed field changed. Check Zeta's secondary-index path first.
4. **Commit delay default 0 with natural group commit** (xlog.c `XLogFlush`, `CommitSiblings`). Keep the single-client path free of added waits.
5. **Ring buffers for scans and compaction** (buffer/README). Protects the point-read p99.9 during compaction.
6. **Clock-sweep with usage counts and a background writer that writes only what is about to leave** (buffer/README). For the block cache.
7. **Sorted, paced flush with kernel writeback hints** (bufmgr.c `BufferSync`). The LSM already produces sorted output; copy the pacing against planned progress.
8. **Kill-before-split for dead index entries** (nbtree bottom-up deletion, LP_DEAD). Maps to dropping old versions during merges.
9. **Suffix truncation of separators** (nbtree). Raises fan-out in LSM index blocks.
10. **Generation-tagged wait references and callbacks that never error** (aio/README). Good fit for the simulator.

Do not take:
- Full-page writes, doublewrite, and per-page WAL. Zeta's immutable files avoid torn writes; a B-tree option would pay for them.
- The heap's in-place pruning and fillfactor. Zeta has no pages to fill.
- A fixed group-commit delay on the Raft path. It adds directly to p99.9.
- Async commit. Excluded by R-STOR-3.

Open: the expected effect of items 1 and 2 needs a Zeta benchmark, not this note. No Postgres number in the pages read is measured on a comparable workload.
