# redb: what Zeta can learn from it

Research note for Zeta. redb is a pure-Rust embedded ACID key-value store with a `BTreeMap`-like API: a copy-on-write B+tree, one writer, MVCC readers. Zeta used it as its state machine in stages 1-2 and dropped it (E-0037, E-0042, E-0044). Date: 2026-12-17.

## Method and confidence

Read in full: redb `docs/design.md` (https://raw.githubusercontent.com/cberner/redb/master/docs/design.md), `CHANGELOG.md` (https://raw.githubusercontent.com/cberner/redb/master/CHANGELOG.md), the README benchmark table (https://raw.githubusercontent.com/cberner/redb/master/README.md), the benchmark source's setup part (`crates/redb-bench-compare/benches/lmdb_benchmark.rs`, partial), and Zeta's E-0037, E-0042, E-0044. Fetch summaries were produced by a small model, so exact figures should be re-checked. Items from memory are **[unverified]**; reasoning is **[analysis]**. Nothing was run.

## 0. Shape

```
 write txn (one)                       read txns (many, MVCC, pin a snapshot)
   |  dirty pages kept in write buffer cache (own LRU-ish cache; "pages freed by an
   |  earlier non-durable commit can be reused")
   v
 commit(durability) ---------------------------------------------------------+
   Durability::None       : flip the "primary" slot in memory only; readers see it;
                            a crash rolls back to the last durable commit
   Durability::Immediate  : write dirty pages + checksums, fsync, flip the god byte
   (1PC+C, default)         (one fsync; checksums detect a torn commit on recovery)
   two_phase_commit(true) : fsync data, flip god byte, fsync again
 file: [super-header 512 B][ region0: header + pages ][ region1 ... ]
       two 128-byte commit slots, god byte selects the primary
       trees: user tree, system tree (freed pages, allocator state), one tree per table
       every branch entry carries an XXH3-128 checksum of its child (Merkle tree)
       allocator: buddy, per region; pages freed by txn N reusable once readers <= N are gone
```

## 1. Architecture

1. **Copy-on-write B+tree**; leaves hold key-value pairs, branches routing keys, child page number and checksum; committed pages are never modified in place, dirty pages of the current transaction can be (design.md).
2. **Two commit slots and a "god byte"**: one byte write atomically selects the current slot. Each slot holds the roots (page, checksum, length) and transaction id. This is the same trick as LMDB's two meta pages.
3. **1PC+C**: write all data with its checksums and a monotonically increasing transaction id, one fsync, then flip the primary. Recovery accepts a newer slot only if the whole tree verifies. This halves the fsyncs LMDB and bbolt need (one rather than two) at the price of a checksum verification at recovery and a theoretical checksum-collision risk, hence the optional two-phase commit (added in 2.3).
4. **Non-durable commits.** The commit is visible to readers but kept only in memory; the design document says a non-durable commit may free only pages allocated by an earlier non-durable commit, so as not to destroy the last durable snapshot. This is the "log as WAL, apply without syncing, checkpoint rarely" mode Zeta wanted, and exactly where it broke (section 3).
5. **Free-page tracking**: a bitmap tree and a buddy allocator, with epoch-based reuse after readers end. 3.0 moved the freed list into system tables; 3.0 also lets non-durable transactions reclaim unreferenced pages so long runs of them no longer grow the file (memory use scales with net change, capped near 0.2% of file size per the changelog).
6. **Recovery**: with quick-repair the allocator state is saved at each commit and recovery is fast; without it a clean-shutdown copy is valid only after clean shutdown and otherwise a full tree walk rebuilds the allocator. Zeta turned quick-repair off in E-0037 without benefit.
7. **Savepoints** register as a reader and save allocator state (estimated at 64 kB per GB with 4 kB pages). Persistent savepoints survive restarts.
8. **Pluggable storage backend** (`StorageBackend` trait, `InMemoryBackend`) **[unverified, from memory]**: the only file API the engine needs is read, write-at, set length, sync, which would let a VFS sit under it. Threads: redb does not spawn background threads (the write cache is flushed inside commit) **[unverified]**. If both are true, redb is simulatable in principle, which is more than LMDB or RocksDB offer.

## 2. Versions and changes (changelog)

- 2.0: new file format with O(1) `len()`. 2.1.2: freed pages optimised. 2.2: write cache evicts by recency. 2.3: two-phase commit opt-in, `Paranoid` deprecated. 2.6: v3 format (constant-size savepoints, no 32 TB limit).
- 3.0: v2 dropped; minimum file 2.5 MiB to about 50 KiB; non-durable commits reclaim pages; a later patch fixed `Durability::None` commits slowing over a series of transactions (this is the symptom Zeta hit in 2026 if the version was older; Zeta's version is not recorded in the notes I read). Bulk loads about 15% faster.
- 4.2: durable transactions reuse freed pages in the next write transaction; `Durability::None` commits about 2x faster; ascending inserts use half the space; `retain` and `extract_if` large speedups. 4.3: key separators shorten stored prefixes. 4.5: `ConcurrencyMode`, `try_begin_write`. 4.6: new files about 72 KiB.
- 5.0: byte-range file locks, `no_std`, `CompactionMode::Maximum` (reclaims space inside pages). 5.0.1: `Durability::None` commits faster. 5.0.2 (unreleased at the time of the changelog snapshot): faster recovery and faster large commits.

**Relevance**: several 3.x-5.x changes target precisely the cost Zeta measured (non-durable commits slowing down, reclaiming pages in non-durable runs, faster large commits). Zeta's measurement predates or may not include them. Which redb version E-0037 used is not stated in the entries I read: **re-measure the E-0037 checkpoint stall on the latest release before treating it as final**. The structural cause (a durable commit must write and fsync every page dirtied since the last durable commit, under the single write lock) cannot be removed by those changes, only made cheaper.

## 3. Why Zeta's use failed, and whether it could be fixed

E-0037: after N unsynced commits of 32 updates (50 k records of 1 KiB), one durable commit costs about 50 ms of CPU plus 130 ms of disk, regardless of N for N of 2 000 or more; the file grows from 136 to 272 MiB; the write lock is held throughout. Postgres checkpoints in the background without blocking commits.

[analysis] The root cause is that redb has one write transaction and the durable commit is itself that transaction. A checkpoint is not separable from apply. Fixes inside redb would need either (a) writing dirty pages incrementally in the background before the durable commit (the commit then only flips the god byte and syncs what remains), which redb's cache could do but does not expose; or (b) two redb instances alternating (apply into A while B checkpoints), which doubles reads. Neither is available through the public API. The quick-repair and 2PC settings do not touch this.

## 4. Benchmarks

redb README (author's own; Ryzen 9950X3D, Samsung 9100 PRO NVMe; value sizes and data set size not on the page; the benchmark source sets a shared cache size for all engines, LMDB runs with default (durable) flags, RocksDB compression off with 10-bit bloom filter and an optimistic transaction DB, other engines' sync settings not visible in the part I read):

| operation | redb | LMDB | RocksDB | fjall | SQLite |
|---|---|---|---|---|---|
| bulk load (keys/s) | 608 k | 593 k | 365 k | 390 k | 386 k |
| individual writes (txn/s) | 1.11 k | 620 | 408 | 414 | 142 |
| small batch writes (keys/s) | 79 k | 71 k | 205 k | 254 k | 38 k |
| nosync writes (txn/s) | 88.9 k | 125 k | 382 k | 595 k | 58 k |
| random reads (keys/s) | 1.18 M | 1.59 M | 423 k | 360 k | 370 k |
| random range reads (scans/s) | 522 k | 933 k | 155 k | 190 k | 86 k |
| random reads, 32 threads | 20.3 M | 33.6 M | 2.07 M | 6.55 M | 2.26 M |
| removals (keys/s) | 434 k | 361 k | 367 k | 513 k | 282 k |
| size uncompacted / compacted | 4.00 GiB / 651 MiB | 3.35 GiB / 742 MiB | 558 / 459 MiB | 1.85 GiB | 1.10 GiB / 562 MiB |

sled is not in the README table. I did not find a maintained benchmark of redb against sled; sled is unmaintained and its rewrite stalled **[unverified]**.

What the table says [analysis]: B-trees win reads and scans by 3-4x, the LSMs win batched small writes by 2.5-3x and non-synced writes by 3-5x, and the B-tree's file is 2-9x larger before compaction (4 GiB uncompacted for a 460 MiB payload: free-page fragmentation, the bbolt lesson again). Zeta's own measurement (E-0044) agrees: point reads match, scans 2x better on redb in process, writes tail much worse.

**How Zeta could benchmark it**: Zeta already has the `engine_bench` example and the redb store behind the store interface (removal pending). Crate `redb` (MIT or Apache-2.0, pure Rust, builds with stable). Fair settings: `Durability::None` for apply commits and one `Durability::Immediate` empty commit at the checkpoint interval (this is the E-0037 shape), quick-repair on and off, cache size equal to the LSM's block cache, 1 KiB values, 1 M keys. Include p99.9 of the commit call.

## 5. Could the B-tree with the Raft log as WAL win?

See `research/lmdb-mdbx.md` section 5 for the write-amplification arithmetic. Specific to redb: a non-durable commit is cheap (the hot-path benchmark shows 88.9 k nosync txn/s with 32-key batches possible), so the apply path would be fast if the durable point could happen off-thread. It cannot, hence the stall. A B-tree is not intrinsically worse for ledgers; **redb's single-writer commit structure is**. An engine designed for the job would write dirty pages to a shadow area in the background (page-level versions with a generation counter), and flip a manifest at a checkpoint, which is a copy-on-write B-tree with a background flusher: more complex than the LSM Zeta has, with no clear win beyond scans.

## 6. What Zeta should take

1. **Merkle checksums with a single-fsync commit (1PC+C)** [format change, human-gated]: a root checksum covering everything lets recovery validate the whole durable state, not block by block. Zeta's manifest plus per-block CRCs cover blocks but not "the set of files is the intended set". A manifest checksum chain would catch a lost or swapped file. Small effort, a format change.
2. **Epoch-based page/file reuse is what Zeta already needs for runs** referenced by snapshots; confirm the obsolete-file deletion waits for every snapshot, as redb does for pages.
3. **`CompactionMode`-style explicit compaction** for reclaiming space inside blocks is nothing new, skip.
4. **A scan fast path** (see lmdb-mdbx.md section 6.2): redb's 522 k scans/s against RocksDB's 155 k suggests a 3x ceiling with a sorted, contiguous layout; Zeta's LSM is already 1.2x RocksDB, so the remaining gap is at most 2x.
5. **Re-run E-0037 on current redb** (cheap, one afternoon) so that the record is correct even though the decision stands.

**Not to take**: the single write transaction that includes durability; the in-file allocator state; reliance on `Durability::None` for state that must reach disk at a bounded delay.

## 7. Verdict on adopting outright

It was adopted and abandoned for good reason. Performance: better reads and scans, much worse tail on writes with the E-0037 workload; throughput on 1 node within noise (E-0044). Tail latency: ~190 ms stalls per 64 MiB. Simulation: likely possible (backend trait, no threads), the best of the B-tree engines. WAL-less: yes. License: MIT or Apache-2.0. Maturity: 1.0 since 2023, active, file format changes between majors (2.0, 3.0, 5.0 all changed formats), which is a risk for a system of record. Rust: native. **Not adopting**, unless the owner wants to revisit after a re-measurement on 4.x/5.x.
