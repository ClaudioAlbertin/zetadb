# WiredTiger: what Zeta can learn from it

Research note for Zeta (Raft-replicated nodes whose state machine is Zeta's own LSM, with the fsynced Raft log as the only WAL). Date: 2026-12-17.

Method and confidence: I read the official architecture guide pages (version 12.0.0 of the docs) for eviction, checkpoint, transactions, cache and block manager, the custom file system page, and the LSM removal ticket. I read the LeanStore-group papers that benchmark WiredTiger (NVMe23, VM23, LS18, LOG20, see leanstore-umbra.md for links). I found only a few web pages for MongoDB's own tail-latency history, mostly Jira tickets and forum posts, which are secondary. The architecture guide warns that it "is not updated in lockstep with the code base" (https://source.wiredtiger.com/develop/arch-index.html). I did **not** read WiredTiger source code, and the log (journal) page of the guide returned 404, so the WAL section is from memory. Items marked **[unverified]** are from memory or secondary summaries; **[analysis]** is my own reasoning. I ran nothing.

Sources used:

- Eviction: https://source.wiredtiger.com/develop/arch-eviction.html
- Checkpoint: https://source.wiredtiger.com/develop/arch-checkpoint.html
- Transactions: https://source.wiredtiger.com/develop/arch-transaction.html
- Cache and page structures: https://source.wiredtiger.com/develop/arch-cache.html
- Block manager: https://source.wiredtiger.com/develop/arch-block.html
- Custom file systems: https://source.wiredtiger.com/develop/custom_file_systems.html
- LSM removal ticket WT-12751: https://jira.mongodb.org/browse/WT-12751

## 0. Shape of WiredTiger

```
 session / cursor API (key-value, with transactions, snapshot isolation, timestamps)
        |
        v
 in-memory B-tree (cache)                      on-disk B-tree file (one .wt file per table)
   WT_REF -> WT_PAGE: image of the disk page       block = page header + data, no overwrite
   + insert skiplists per key gap                  block address cookie = offset, size, checksum
   + per-key update chains (MVCC, newest first)    checkpoint = root + 3 extent lists (alloc/avail/discard)
        |                                                ^
        | eviction (server + worker threads)             | reconciliation: in-memory page -> disk image
        | app threads help above trigger                 |   newest committed value to page, older to
        v                                                |   history store (a B-tree itself)
   history store (older versions)  <-----------------------+
 write-ahead log ("journal"): logical records, optional per table   [unverified]
 checkpoint: consistent snapshot, dirty pages reconciled, metadata + "turtle" file point to it
 recovery = load last checkpoint (+ rollback to stable timestamp) + replay log (if enabled)
```

WiredTiger is a library (C, GPL2/GPL3 dual licence **[unverified]**) developed since 2008, the default MongoDB storage engine since 3.2 (2015) and now maintained by MongoDB.

## 1. In-memory page format differs from disk

- A cached page holds a buffer with the decrypted, decompressed on-disk image plus index structures for binary search. Updates are not made in place on the image: a modified leaf gets a `WT_PAGE_MODIFY`; a row-store leaf has an array of update pointers (one chain per key), and newly inserted keys go to skip lists, one per gap between existing keys (arch-cache).
- Updates to one key form a singly linked list with the newest at the head; deletes are tombstones; readers walk the chain until they find a version visible to their snapshot, then the page image, then the history store (arch-transaction).
- **Reconciliation** turns a dirty in-memory page into a new disk image: the newest committed value goes on the page, older versions go to the history store, obsolete ones are dropped. Pages can split into several disk pages. This is the operation the LeanStore group blames for CPU cost on fast storage: "the conversion between the representations ('reconciliation') becomes CPU expensive with fast storage devices" (NVMe23 §5). It is what makes the in-memory form compact for reads (prefix compression on disk, pointers in memory) but it is also why eviction of a dirty page costs a lot more than writing 4 KiB.
- **[analysis]** This is the same shape as Zeta's LSM memtable-plus-SST split, moved into every leaf: an LSM keeps a global sorted memtable of versions and immutable files; WiredTiger keeps per-page update chains and a rewrite of the page. Zeta's memtable (BTreeMap with versions) is the simpler version of the same idea.

## 2. Block manager and no-overwrite writes

- Each `.wt` file holds blocks: one page plus page and block headers; sizes are multiples of `allocation_size` (default 4 KiB). Blocks are never overwritten in place; a rewritten page goes to a new location "to protect crash recovery" (arch-block).
- Free space: each checkpoint keeps three extent lists (alloc, avail, discard); blocks freed by a checkpoint are reusable only when no older checkpoint still references them, and file truncation works only at the end, so middle holes need **compaction** that rewrites pages (arch-checkpoint, arch-block).
- **Checksums are verified against the address cookie** as well as the buffer: "on read, the checksum must match both the address cookie and the buffer contents" (arch-block). The cookie stores offset, size and checksum, held in the parent page. So a block read from the wrong place, or a stale one, fails at the parent's expectation. This is stronger than a CRC inside the block alone, and is the cheap lost-write detection that rocksdb.md suggests Zeta consider (format_version 6 mixing offset into the checksum). It costs a checksum field in every child pointer, which a B-tree has natively and an LSM would get by storing block checksums in the index (Zeta's in-memory block index could carry it).
- Best-fit allocation by default, first-fit for root pages and compaction. **Torn writes** are not explicitly handled beyond no-overwrite plus checksums (arch-block). Because pages are never overwritten in place, a torn write damages only a block that no valid checkpoint refers to, which is exactly why copy-on-write avoids InnoDB's doublewrite buffer.

## 3. Transactions and MVCC

- Snapshot isolation by default, read committed and read uncommitted available; only snapshot transactions can write. Transactions carry 64-bit user-chosen **timestamps** (read timestamp, commit timestamp, durable timestamp); the application sets global oldest and stable timestamps. An update is visible only if both its transaction id and its timestamp are visible (arch-transaction). Prepared transactions are supported for two-phase commit.
- This is close to Zeta's needs (R-STOR-4: snapshot reads at a timestamp; HLC timestamps; two-phase transactions across partitions): the engine does not know about clocks, the caller supplies timestamps and moves the oldest and stable ones forward. **[analysis]** It confirms the design choice of keeping version visibility keyed by a caller-supplied timestamp rather than a dense local sequence.
- Old versions live in an in-cache update chain until reconciled, then in the **history store**, a separate B-tree keyed by (btree, key, start timestamp); a long-running reader pins history and cache. WiredTiger's own docs list cache pressure from pinned old versions as an eviction trigger (`eviction_updates_*`, below).

## 4. Durability: checkpoints plus an optional log

- **Checkpoint** (arch-checkpoint): a consistent point-in-time that can be recovered. It runs in a snapshot-isolation transaction, takes a checkpoint lock (one at a time), first runs eviction to reduce dirty content so the critical section is short, then reconciles the dirty pages of each tree, writes the history store, flushes all files, and finally writes the metadata with one entry per file; a small "turtle" file records the location of the latest metadata. Two checkpoints are kept. Clean trees are skipped; `checkpoint_threads` > 1 reconciles leaves in parallel. With timestamps (`use_timestamp`) a checkpoint records the stable timestamp and on restart the engine runs **rollback to stable** to discard anything newer.
- **Log**: a logical write-ahead log (records name the table, key and operation), group commit with slots, configurable sync (`sync` on or off, background flush) and per-table enablement; recovery loads the last checkpoint and replays the log after it. **[unverified: the log page 404'd, this is from memory.]** The transaction page says an operation is commit-durable only if its table is logged, otherwise it survives only if it is in the last checkpoint, and mixing logged and unlogged tables in one transaction can break atomicity after a restart (arch-transaction).
- **How MongoDB uses it with replication.** MongoDB replica sets replicate an operation log (oplog) and since 4.0 recover a node by loading the last WiredTiger checkpoint (taken at the stable timestamp, the majority-committed point) and replaying the oplog from there, with WiredTiger's journal enabled or not depending on the collection **[unverified: the Jira tickets WT-3905, WT-5426, SERVER-29213 confirm that checkpoints store the stable timestamp, that recovery runs rollback to stable, and that replication replays the oplog from the checkpoint timestamp; they do not state which collections are journaled]**. This is **the same pattern as Zeta's**: a replicated log is the real WAL; the storage engine only needs consistent checkpoints that record "applied up to here". It is evidence that a B-tree engine can sit under a replicated log without its own durable log, and that the price is (1) checkpoint cost, (2) a recovery path that replays the replication log from the checkpoint, and (3) subtle bugs at the seam (WT-4070: an unjournaled write at the same timestamp as a journaled write produced a duplicate on replay; WT-3998: replay after the recovery timestamp hit a dropped table) **[secondary summary of tickets]**.
- **[analysis]** For Zeta this is the key idea to carry over from the B-tree world: not fuzzy checkpoints (which need physiological logging, see leanstore-umbra.md 4.5), but **consistent copy-on-write checkpoints tagged with a Raft index**. Zeta's LSM has this property natively because an immutable SST flush plus a manifest edit is a consistent checkpoint at an applied index.

## 5. Eviction, and why tail latency suffers

Design (arch-eviction): an **eviction server** walks the trees, picks evictable pages, sorts by last access, keeps the oldest third and puts them in queues (two normal and one urgent); **worker threads** (configurable minimum and maximum, scaled dynamically) evict from the queues. Pages need exclusive access, checked against readers (the guide does not describe hazard pointers; WiredTiger uses them **[unverified]**). Clean pages are dropped; dirty pages go through reconciliation first.

Thresholds: `eviction_target` (workers start), `eviction_trigger` (application threads must evict before doing their own work), `eviction_dirty_target` and `eviction_dirty_trigger` (the same for dirty bytes: application threads are throttled at the dirty trigger), `eviction_updates_target` and `eviction_updates_trigger` (for bytes of in-memory updates). Defaults are not on the guide pages; from secondary sources: target 80% and trigger 95% of the cache, dirty target 5% and dirty trigger 20% **[unverified, from a forum answer and a blog]**.

The stall mechanism: when eviction cannot keep up, application threads are conscripted to evict. They then do reconciliation and writes inside a user request, so latency of that request includes writing out pages. Evidence from MongoDB's own tracker, all secondary: a 3.2 ticket where throughput dropped to zero during eviction, and shrinking the cache shortened but did not remove the drops, and `eviction_dirty_trigger=10`/`target=7` did not cure it; a 3.6 report of minutes of unresponsiveness while the dirty cache is emptied; WT tickets tying insert latency spikes in a TPC-C-style load to high counts of "pages evicted by application threads" and "evictions requiring restoration" (SERVER-29311, SERVER-32547, WT-6664 as listed by a search; I did not open them). MongoDB's manual tells users not to change these parameters without guidance. Checkpoints add to this: the periodic checkpoint (every 60 s in MongoDB by default **[unverified]**) writes all dirty pages and competes with eviction for I/O.

**[analysis]** The pattern is the same one the LeanStore papers solve more elegantly (eviction proportional to demand, no cliff between 95% and 100% full) and the one TigerBeetle avoids by bounded-debt pacing. WiredTiger's counter-measure is a set of knobs, which is the opposite of R-K8S-4. For Zeta the lesson is negative: any design where the **front-end thread pays for dirty-page reconciliation on demand has an unbounded tail**; the memtable-flush design keeps that work on background threads with a budget.

## 6. LSM mode: why it was dropped

WiredTiger had an LSM tree implementation (bloom filters, chunked merges) selectable per table beside the B-tree. It was deprecated for years and **removed in WT-12751, fixed in WiredTiger 12.0.0 / MongoDB 8.1 (resolved Dec 2024)**; the ticket notes the code "is deeply involved with the rest of WiredTiger" and needs experts, and gives **no rationale** (https://jira.mongodb.org/browse/WT-12751). I found no official explanation, so the reasons below are **[analysis]** from the context: MongoDB never used LSM tables; LSM compaction, bloom filters and merge threading had to integrate with checkpoints, timestamps, history store, rollback to stable and the log, an integration cost for a feature nobody in the product used; the project's own early comparison found an LSM of 1.5 to 2x the insert throughput of the B-tree at a fixed 30 k inserts/s target on release 2.3.1, with read results skewed by populate (WiredTiger wiki, "Btree vs LSM", via a search summary). It is not evidence that LSM is slower; it is evidence that supporting two engines inside one MVCC and recovery framework was too expensive. That is itself a lesson for Zeta's idea of keeping two engines behind a trait: keep the contract narrow.

## 7. Benchmarks

Published numbers (none of them from the WiredTiger team's current work, and none with replication):

- **Neutral-ish, LeanStore group, logging off, 4 KiB pages unless noted** (NVMe23 §4.2; hardware EPYC 7713 64 cores, 8 NVMe SSDs; TPC-C 1000 warehouses, 16 GB pool, 160 GB data): WiredTiger 3.2.1 about 40 k tx/s (25 k at 32 KiB pages), vs LeanStore 1.07 M and RocksDB about 10 k. Random lookups: 1.8 M/s (1.3 M at 32 KiB) vs 13.2 M and 2.8 M. Worker threads tuned (256 for lookups, 64 for TPC-C). The WiredTiger version is older than 2023's current.
- In-memory (LS18, 10-core Xeon, 16 KiB pages, no logging, TPC-C 100 warehouses): WiredTiger 2.9 16 k tx/s at one thread, 8.8x speedup at 20 threads; LeanStore 67 k single and 597 k at 20 threads (hyperthreaded).
- vmcache paper (VM23 §5.2-5.3, same hardware): WiredTiger 3.2.1 "trails significantly" in memory and out of memory (data 10x the pool) with 32 KiB leaf pages, and was slower than LeanStore, vmcache and (out of memory) comparable only to LMDB.
- Older third-party: Mark Callaghan (2015 blog) found WiredTiger B-tree beats RocksDB when the database is cached and RocksDB wins when it is not (via search summary, **[unverified]**); the WiredTiger wiki shows 2.4x to 3x the insert rate of InnoDB in iiBench (vendor benchmark, 2015).
- Latency: no WiredTiger p99/p99.9 microbenchmark in a form I can cite; the tail evidence is the stall reports in section 5.

How Zeta could benchmark it: WiredTiger is C. Crates: a `wiredtiger-sys` style binding may exist but I could not verify one that is maintained; **[unverified]**. Build route: compile WiredTiger 11/12 from source with CMake (needs a C compiler, no exotic toolchain, optional snappy/zstd) and use its `wtperf` tool or a small C driver, inside a Linux Docker container. A fair comparison needs: no compression, `log=(enabled=false)` plus checkpoint tagging (the Raft index stored by the application at each checkpoint, mimicking Zeta's mode), a cache sized like Zeta's, `allocation_size` and leaf page sizes of 4 KiB, a single session thread doing sequenced batches (as Zeta's apply thread), and checkpoint frequency fixed. Include a run with the default 60 s checkpoint to see the stall.

## 8. What Zeta should take

Ranked.

1. **Verify child-pointer checksums against the parent (address cookie).** Evidence: arch-block. Effect: detects lost, misplaced and stale blocks, which R-STOR-1 requires and a CRC inside the block cannot detect. Cost: an extra 4 bytes per block in the in-memory index and manifest. Effort: small. Changes the on-disk format (human approval).
2. **Think of recovery as "last consistent checkpoint tagged with the applied index, then replay the replicated log", as MongoDB's replica sets do.** It confirms E-0046. The cost seen there is correctness at the seam, so Zeta should keep the simulator test for "crash between engine flush and Raft log truncation". No change.
3. **Stable and oldest timestamps as the only MVCC interface** (arch-transaction): the engine takes caller-supplied timestamps, the caller moves oldest and stable. Ensure Zeta's GC of versions depends on one "oldest reader" watermark. No format change expected.
4. **Rollback to stable** as a way to drop writes newer than the stable point after recovery. In Zeta Raft already guarantees that applied entries are committed, so it is not needed, but in a future design in which entries are applied before commit (as TiKV's RFC 0112 proposes) it becomes necessary.
5. **Use the history store idea only if it simplifies GC.** WiredTiger keeps one current value in the data file and old versions elsewhere: reads of the newest version pay no version-chain cost. Zeta's LSM keeps all versions interleaved. Benchmark first; probably no.
6. **Do not adopt the eviction tuning surface.** See below.

What Zeta should not take: application threads doing eviction and reconciliation (unbounded tail), the cache-trigger knob set (eviction target/trigger, dirty and updates variants: six knobs for one mechanism), the per-table choice of logging mode (it caused atomicity pitfalls), and a second engine type (LSM) in the same framework. Large pages (32 KiB leaves) do not suit small ledger records (I/O amplification of 8x vs 4 KiB, NVMe23 §2.2).

## 9. Verdict on adopting WiredTiger outright

No.

- **Performance:** in the only independent-ish comparison on NVMe it was slower than RocksDB for TPC-C and lookups at 16 GB pool with logging off, and its tail latency history (section 5) is the opposite of the project's goal.
- **Simulation:** it supports pluggable file systems (`WT_FILE_SYSTEM`, `WT_FILE_HANDLE`), but the guide says nothing about clocks, randomness or thread control, and it runs its own eviction, checkpoint, log-flush and statistics threads and uses wall-clock time for scheduling **[unverified]**. Not deterministic under the simulator without invasive patches.
- **WAL:** it can run without its own log (checkpoint plus caller replay) as MongoDB shows, so that is not the blocker.
- **Licence, maturity:** GPLv2/v3 dual **[unverified]**, which is a problem for linking into a database product; very mature, but no maintained Rust binding I could verify, and a C build in a Rust workspace is a human-gated dependency.
- **Verdict:** keep as a reference design; do not adopt.
