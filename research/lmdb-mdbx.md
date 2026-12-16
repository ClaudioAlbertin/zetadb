# LMDB and libmdbx: what Zeta can learn from them

Research note for Zeta (a Raft-replicated key-value database whose state machine is its own LSM, with the Raft log as the only WAL). Date: 2026-12-17.

## Method and confidence

I fetched and read: the `lmdb.h` header on `mdb.master` (https://raw.githubusercontent.com/LMDB/lmdb/mdb.master/libraries/liblmdb/lmdb.h), the libmdbx README (https://raw.githubusercontent.com/erthink/libmdbx/master/README.md), the redb README benchmark table (which includes LMDB through the `heed` binding; https://raw.githubusercontent.com/cberner/redb/master/README.md) and the redb design document (for the shared copy-on-write ideas). Web search summaries supplied the Dgraph and Howard Chu claims. The LMDB documentation site and the Dgraph blog failed to load, so every LMDB-internals fact not in `lmdb.h` is **[unverified]** (from memory of the LMDB source, Howard Chu's 2011-2013 talks and the libmdbx documentation). My own reasoning is marked **[analysis]**. I ran nothing.

## 0. Shape

```
 readers (many, lock-free)                writer (exactly one, a mutex)
   |  take a reader slot, pin               |  begin: pin newest root
   |  the newest meta page's txn id         |  modify = copy page to a new page, copy parents up
   v                                        v  to a new root ("path copying")
 +--------------------------------------------------------------+
 | one mmap'd file: [meta0][meta1][ pages: branch/leaf/overflow ]|
 |   meta = {root of main tree, root of free-page tree (GC),    |
 |           last page, txn id}                                 |
 |   commit = write dirty pages, fsync, write the *other* meta  |
 |   page, fsync (two syncs; flags relax this)                  |
 +--------------------------------------------------------------+
   free pages tree: for txn N, the pages that txn N made obsolete;
   reusable only when no reader pinned a txn <= N  (the reader table)
```

## 1. Architecture

1. **Copy-on-write B+tree, no WAL, no recovery.** Committed pages are never overwritten, so a crash leaves the previous root intact and "no special recovery is needed" (header comment, `lmdb.h`). The commit point is a single meta-page write. This is the property that makes LMDB attractive and also the source of its write costs.
2. **Single writer, MVCC readers.** One write transaction at a time (a process-shared mutex). Readers never block and never take page locks: a reader records the transaction id it started at in a slot of the reader table (default 126 slots, `mdb_env_set_maxreaders`) and walks the tree as it was. Reads are zero-copy pointers into the mmap.
3. **Free-page reuse and the long-reader hazard.** Pages freed by transaction N go into a free-page tree keyed by N and may be reused only once no reader holds a snapshot older than N. The header names long-lived readers as the main hazard: they pin old pages and "the database can grow quickly under load". This is the same epoch-based reclamation redb uses.
4. **Durability modes** (all from `lmdb.h`):
   - default: fsync data pages, then write and fsync the meta page on every commit (ACID, fully durable);
   - `MDB_NOMETASYNC`: skip the meta fsync; integrity and atomicity preserved, but a crash may undo the last committed transaction;
   - `MDB_NOSYNC`: no flush at all; durable only if the application calls `mdb_env_sync`; a crash can corrupt the database unless the file system preserves write order (and `MDB_WRITEMAP` is off);
   - `MDB_WRITEMAP` (+ `MDB_MAPASYNC`): dirty pages are written through the mmap, the kernel flushes lazily; same corruption risk as `MDB_NOSYNC`; `mdb_env_sync` restores integrity.
   So LMDB offers "fast but may corrupt" or "safe but fsync per commit". It has no mode that is both fast and crash-safe. That gap is exactly what libmdbx closes (section 3).
5. **Limits.** Default maximum key 511 bytes; values up to 4 GiB via overflow pages (a value larger than about a page is stored in contiguous overflow pages **[unverified]**); the map size is fixed at open and must be chosen up front; a database cannot shrink **[unverified]**; the reader table is a lock file shared between processes.

## 2. Why reads are so fast, and why writes are limited

- **Reads** [analysis]: no cache layer of its own (the OS page cache is the cache), no copy out of the page, no decompression or checksum, no bloom filter, no merging of several sources. A point read is a pointer walk through 3 to 4 pages. Writers do not block readers, so read throughput scales with cores (redb's table below: LMDB 6.0 M reads/s on 4 threads, 33.6 M on 32 threads, on a 16-core 9950X3D). The cost is that page faults happen inline in the reading thread, so a cold page is a synchronous disk read with no control over it (`MDB_NORDAHEAD` exists because kernel readahead hurts random reads when the file exceeds RAM). The tail latency of reads is therefore the tail latency of the page cache.
- **Writes** [analysis]: one writer, so no parallelism. Each commit copies a leaf, and every ancestor up to the root, for each distinct leaf modified. A batch of small updates writes whole 4 KiB pages. Then at least one fsync for the data (random writes scattered across the file) and one for the meta page.

## 3. libmdbx: what changed

From the libmdbx README (author's claims, not independently verified):
- Durability modes: default `MDBX_DURABLE`; `MDBX_NOMETASYNC`; `MDBX_SAFE_NOSYNC`, which "avoids database corruption after a system crash contrary to LMDB"; `MDBX_UTTERLY_NOSYNC`, which is LMDB's `MDB_NOSYNC`.
- From my memory of the libmdbx documentation **[unverified]**: in `SAFE_NOSYNC` a commit writes a "weak" meta page that is not fsynced; every so often (bytes or time thresholds set by `mdbx_env_set_syncbytes` and `mdbx_env_set_syncperiod`, or explicit `mdbx_env_sync`) a "steady" commit fsyncs the data and records a steady meta page. After a crash the database rolls back to the last steady point, never to a corrupt state. Because pages not yet synced are never reused to overwrite the last steady snapshot, this is safe.
- Page reclaiming uses a LIFO policy, so recently freed pages (likely still in the page cache and the disk's write-back cache) are reused first. Each commit merges freed pages adjacent to the unused tail of the file.
- Automatic growth and shrinkage through `mdbx_env_set_geometry` (growth step, shrink threshold); LMDB's fixed map size is gone.
- Keys up to 2022 bytes with 4 KiB pages; data-page checks; a bug-fix history that the README presents as the reason for the fork (ReOpenLDAP, 2015).
- Claims 10-20% faster than LMDB on tmpfs, "up to 30%" with some checks relaxed, using ioArena (`make bench-quartet`); no hardware or data set is given on the page. Treat as vendor numbers.
- Caveats: on macOS `F_FULLFSYNC` is the default and slow; long-lived readers still bloat the file; single writer remains.
- Users: Erigon and Reth (Ethereum clients) use MDBX as a database **[unverified]**, with staged, large batched transactions. That is a ledger-like workload, but their writes are batched by design, not 32 small updates per commit.

## 4. Benchmarks

Published numbers, with caveats:

| Source | Setup | Result |
|---|---|---|
| redb README (author of a competitor), Ryzen 9950X3D, Samsung 9100 PRO NVMe; LMDB via heed, 4 GiB map, no flags (so fully durable); key/value sizes not on the page | random reads | LMDB 1.59 M/s vs redb 1.18 M/s, RocksDB 423 k, fjall 360 k |
| same | random range reads | LMDB 933 k scans/s, RocksDB 155 k, fjall 190 k |
| same | individual writes (one durable txn per op) | LMDB 620 txn/s, RocksDB 408 (sync setting not visible in the source), fjall 414 |
| same | small batch writes | LMDB 70.7 k keys/s, RocksDB 205 k, fjall 254 k |
| same | "nosync writes" | LMDB 125 k txn/s, RocksDB 382 k, fjall 595 k |
| same | sorted inserts | LMDB 7.74 M keys/s, RocksDB 518 k |
| same | size uncompacted / compacted | LMDB 3.35 GiB / 742 MiB, RocksDB 558 / 459 MiB |
| Dgraph (Badger authors, 2017) via a search summary, **[unverified]** | random writes | Badger 1.7-22x faster than LMDB and BoltDB |
| Howard Chu (2013), analytical | write amplification | logging designs about 2x, CoW B+tree about 1x plus tree depth; "not measured" |

Reading: **LMDB is 3-4x faster than RocksDB on reads and scans and roughly 3x slower on batched small writes**, and its random write throughput collapses once the data set exceeds RAM, because every write is a random page read plus write. The redb results are the best independent-ish comparison available, but the author sells a competitor and does not publish value sizes or durability settings for the other engines.

**Write amplification for small random writes** [analysis]: take Zeta's benchmark shape: 1 M keys of 1 KiB (about 1 GiB, 250 k leaf pages of 4 KiB). Committing one 1 KiB update writes the leaf plus 2-3 ancestors: about 12-16 KiB, so 12-16x, and one commit per update means two fsyncs. Batching 32 updates per commit (what group commit gives Zeta) writes about 32 leaves and about 33 distinct ancestors (the top two levels are shared): about 260 KiB for 32 KiB, so 8x. If instead the tree is updated in memory and written only every checkpoint (64 MiB of updates = 64 k updates over 250 k leaves, about 58 k distinct leaves touched), the write is about 230 MiB for 64 MiB, 3.6x. LMDB cannot do this: it must write at each commit. A leveled LSM is 10-16x on paper (RocksDB FAST21 Table 3: 16 for leveled), but sequential, large and off the commit path. So B-tree write amplification is comparable to the LSM's for random small writes, not 10x better, and its I/O is random and synchronous. The theoretical advantage is only reached with in-memory coalescing between checkpoints.

**How Zeta could benchmark it.** Rust: `heed` (MIT, wraps liblmdb, builds with `cc` only) or `lmdb-rs`; libmdbx via `libmdbx` crate (C++ build, needs a C++ compiler and CMake-free `cc` build; license Apache-2.0 for the Rust wrapper, OpenLDAP Public License for the library). Fair comparison: key 16 B, value 1 KiB, 1 M keys, data larger than the page cache; run LMDB with `MDB_NOSYNC` or libmdbx `SAFE_NOSYNC` plus a periodic sync at a checkpoint interval equal to Zeta's flush interval, because Zeta's durability comes from the Raft log; also run default fully durable as the baseline; use `MDB_NORDAHEAD`; set map size to 2x data. Measure p99.9 latency of the periodic sync and the bytes written per update from `/proc/<pid>/io`.

## 5. Could a B-tree with the Raft log as WAL beat an LSM for Zeta?

[analysis] The question is whether the apply path can cost less than the memtable-plus-flush-plus-compaction path while keeping tails low. Candidate design: apply in memory to a cache of dirty pages, mark the applied index, and checkpoint periodically (what libmdbx `SAFE_NOSYNC` plus steady commits does).

Pros: reads 2-4x faster than the LSM and scans 2x (E-0044 measured Zeta's scans at 7.8 µs against redb's 3.8 µs in process); no compaction debt, no stall from L0 piling up; space amplification low after compaction; tiny code if you use a library.

Cons, for Zeta's workload (ledgers: many small random updates, point reads, short scans):
1. A checkpoint of a copy-on-write tree must write every dirty leaf and its ancestors and fsync them, as one unit; the unit grows with the checkpoint interval and with the data size. redb shows this directly (E-0037: about 190 ms stall per 64 MiB; 50 ms of CPU plus 130 ms of disk). LMDB has the same structure, with the single writer holding the lock during the sync. The LSM flush is incremental and runs on a thread without blocking apply.
2. Dirty pages cannot be written back without either a lock on the write path or a second copy (a shadow tree). To avoid the stall, the writer must keep applying into a new generation while the old one flushes, which is an LSM memtable with a different layout. So the "B-tree with background checkpoint" converges on a memtable plus an immutable sorted structure, i.e. a two-level LSM.
3. No simulator-friendly I/O: LMDB and libmdbx call `mmap`, `msync`, `fsync` and `pthread` mutexes directly; faults are invisible to the application. Zeta's determinism rule (R-EXEC-3) forbids this; it could only be run as an external dependency outside the simulated core.
4. Random writes beyond RAM: each update is a random page read (read-before-write) that stalls the single applier thread; the LSM does not read before writing.

Verdict: a B-tree engine is a good fit for read-heavy, bounded, in-memory-sized state (etcd, metadata, ledgers whose hot set fits RAM). For a write-heavy ledger with data larger than RAM, an LSM that keeps the commit path free of random I/O remains the better fit. The measurement that would change this verdict: random 1 KiB updates with data 5x RAM, 32 updates per commit, libmdbx `SAFE_NOSYNC` with a 64 MiB steady interval, comparing p99.9 apply latency and bytes written with Zeta's LSM. I would expect libmdbx to lose on sustained throughput and on the steady-commit tail.

## 6. What Zeta should take

1. **Weak/steady commit idea** (libmdbx) as the vocabulary and the safety rule for the engine's durable tag: the engine's applied index is advanced cheaply (weak), and only a periodic steady point is fsynced. Zeta's LSM already does this (manifest rewrite names the durable tag); confirm that crash recovery never reuses a file referenced by the last durable manifest. Effort none to small, no format change.
2. **Cheaper scans from LMDB's layout** [analysis]: leaf pages sit in key order and a scan is a pointer walk. Zeta's 2x scan gap (E-0044) is probably in iterator construction and merging; a fast path for "only one source covers this range" (memtable empty for the range, or one run) would close part of it. Effort small, no format change.
3. **Read-path simplicity as the target**: LMDB shows that a point read can be about 0.6 µs/thread (1.59 M/s) with no cache management. Zeta's 1.10 µs (E-0044) is within 2x; no action beyond tracking.
4. **A long-reader safeguard**: any snapshot that pins old versions (snapshots for CDC, backups, transfers) needs a time limit, as LMDB's long-reader file growth shows. Zeta's LSM equivalent is a snapshot that pins obsolete runs on disk. Cap the age and report it.

**What Zeta should not take**: mmap-based reads (no simulator hook, inline page-fault tail latency, risk of SIGBUS on I/O errors); a single global write lock with synchronous sync inside it; a fixed map size; a design in which the commit path writes random pages.

## 7. Verdict on adopting outright

No. Performance: reads and scans better, writes worse for write-heavy data above RAM. Tail latency: reads depend on the page cache; the sync step stalls the single writer (the E-0037 failure mode in a different form). Simulation: cannot be run under a deterministic simulator (direct mmap and fsync, no VFS hook, C library with its own mutexes). WAL: libmdbx `SAFE_NOSYNC` can do without a WAL of its own, which is a point in its favour. License: LMDB OpenLDAP Public License, libmdbx the same family, both permissive. Maturity: excellent, decades of use. Rust: via bindings only (C code; adds `unsafe`-heavy FFI, which is human-gated). Use only as a benchmark reference.
