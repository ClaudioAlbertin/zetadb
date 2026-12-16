# SQLite and its replicated variants: what Zeta can learn from them

Zeta is a distributed, Raft-replicated key-value database in Rust (fsynced Raft log as the only WAL, own LSM engine, deterministic simulation). Date: 2026-12-17.

## Method and confidence

Read: https://www.sqlite.org/testing.html (primary, fetched) and https://litestream.io/how-it-works/ (fetched). The rest (file format, WAL mode, rqlite, LiteFS, libSQL, Limbo/Turso) is from memory of official docs and READMEs and marked **[unverified]**. My reasoning is **[analysis]**. No benchmarks were run.

## 0. Overview

```
 app -> SQL -> VDBE bytecode -> B-tree layer -> pager -> VFS (os_unix, memvfs, test VFSs) -> file
                                                  |
                              rollback journal OR WAL (-wal + -shm index)

 Replicated variants
   rqlite   : Raft (hashicorp/raft) log of SQL statements; each node a SQLite  -> consensus
   Litestream: tails WAL pages, ships LTX files to object storage (async)       -> DR only
   LiteFS   : FUSE/VFS layer, ships page-level changes per transaction          -> primary/replica
   libSQL   : C fork of SQLite (Turso) with replication hooks, server mode
   Limbo/Turso DB: Rust rewrite, async I/O, aims at SQLite compatibility        -> engine
```

## 1. Storage format and journaling **[unverified]**

- One file of fixed-size pages (default 4096). Tables and indexes are B-trees (table B+trees keyed by rowid, index B-trees). Single writer at a time, many readers.
- Rollback journal: before modifying a page, copy the original into the journal, fsync journal, write the database in place, fsync, delete or truncate the journal. Crash recovery rolls the journal back. Two fsyncs or more per transaction.
- WAL mode: appended page images go to `-wal`, a shared-memory `-shm` index lets readers find the latest version of a page as of their snapshot; a checkpoint copies pages back to the main file. One fsync per commit (with `synchronous=FULL`), readers do not block the writer. Weak spots: the WAL can grow without bound if a long reader prevents checkpoints, and checkpoints that run inline cause latency spikes (a classical SQLite tail-latency problem) **[analysis from known behaviour]**.
- **[analysis]** For Zeta the lesson is negative and instructive: SQLite needs its own WAL because the page file is updated in place. Zeta's LSM is append-only and the Raft log is the WAL, so this machinery is avoided entirely. The one parallel is "WAL growth blocked by a slow consumer", which Zeta must watch for Raft-log truncation blocked by a lagging engine flush.

## 2. Testing culture (the main thing to take)

Source: https://www.sqlite.org/testing.html (primary).

- The test code is about 590 times the size of the library (155.8 KSLOC library against about 92 million lines of test code and scripts, counting generated tests) at version 3.42.0.
- Four independent harnesses: the Tcl suite (51,445 distinct cases, a "veryquick" subset run before every check-in), TH3 (proprietary C harness, about 50 k cases, 2.4 M test instances per coverage run, about 248.5 M in a pre-release soak), SQL Logic Test (7.2 M queries cross-checked against PostgreSQL, MySQL, SQL Server and Oracle), and dbsqlfuzz (about 1 billion mutations a day, mutating SQL and the database file together).
- 100% branch coverage and 100% MC/DC on the core library under TH3, measured with gcov. Defensive branches use `ALWAYS()`/`NEVER()` macros that assert in tests and compile to constants for coverage. `testcase()` macros force both outcomes of sub-conditions. Mutation testing checks that each branch influences output. The authors note the tension: MC/DC discourages defensive code, so fuzzing, now most of the CPU time, finds what coverage cannot.
- Fault injection: out-of-memory (fail the Nth allocation, loop until the operation completes with no injected failure), I/O errors via a test VFS, followed by `PRAGMA integrity_check`; crash tests with a VFS that reorders and corrupts unsynced writes, simulating power loss; compound faults (an I/O or OOM error during crash recovery).
- Fuzzers: AFL until 3.29, OSS-Fuzz since 2016, dbsqlfuzz, and a `fuzzcheck` that replays historic interesting cases on every `make test`.

How this maps to Zeta **[analysis]**: Zeta's deterministic simulator already does the equivalent of the crash and I/O-error VFS, with whole-system scope, which SQLite cannot do. What Zeta may lack, and should copy:

1. **Systematic fault-injection loops at every I/O call site of the engine** ("fail the Nth operation, repeat until the operation passes with no injection"). It gives exhaustive coverage of error paths instead of random seeds. Cheap to build on injected I/O.
2. **Unsynced-write reordering and torn-write model** in the simulated disk (reorder, drop, partially persist unsynced writes at crash). Check the simulator does this at sector granularity, not only per write call.
3. **File-format fuzzing**: mutate valid SSTs, the manifest and Raft log segments, and require "clean error or correct result, never panic/UB or silent wrong data". Pairs with CRC-32C: also test that an undetected flip cannot occur at page-structure level (e.g. a CRC-valid block with an invalid internal offset). SQLite's dbsqlfuzz exists because checksums do not cover logic errors.
4. **Differential testing against a trivial oracle** (SQL Logic Test idea): Zeta's model-based test does this against an in-memory map; also run the engine against RocksDB or redb on the same op stream as an independent oracle for scans and versions.
5. **Branch/MC/DC coverage as an audit, not a gate**: measure with `cargo llvm-cov` on the engine crate in the full tier, review uncovered branches in recovery and compaction code. 100% is not the goal; knowing which recovery branches no seed reaches is.
6. **`ALWAYS`/`NEVER`-style assertions**: Zeta's R-IMPL-3 (assertions on in release) already goes further.
7. **A fast "veryquick" gate before every commit and a long soak** matches Zeta's tiers.

## 3. Replicated variants

### 3.1 rqlite **[unverified]**

- Raft (hashicorp/raft) replicates SQL statements (or batches); each node applies them to its own SQLite database (in memory by default, optionally on disk). The Raft log is the WAL and SQLite is periodically snapshotted (log compaction). Writes go through the leader; reads are weak, strong (through Raft) or none (stale) with optional freshness bound.
- Structure identical to Zeta's stage 2: Raft log is the durable record, the SQLite file is a state machine rebuilt from snapshot plus log. Throughput is low (rqlite docs report hundreds to low thousands of writes/s per node without batching, higher with bulk **[unverified]**) because SQL is parsed and executed single-writer. Not a performance reference.
- Lesson: statement-based replication needs determinism (`RANDOM()`, `NOW()` rewritten by the leader before replication). Zeta replicates already-resolved writes, so it avoids this.

### 3.2 Litestream

Source: https://litestream.io/how-it-works/ (fetched).

- Asynchronous, continuous replication of WAL pages to one object-store replica for disaster recovery. It holds a long-running read transaction so no one else can checkpoint and reset the WAL, reads new WAL pages, and runs checkpoints itself. Since v0.5 pages are packaged into LTX files with transaction IDs; restore checks TXID contiguity. L0 files compact into L1/L2/L3 at 30 s, 5 min and 1 h, with a full snapshot every 24 h by default; retention 24 h.
- RPO is greater than zero by design. Take: **TXID-contiguity checks on restore, and tiered compaction of the change stream with periodic full snapshots** are a clean, simple design for Zeta backups / PITR from the Raft log (compact log segments into snapshots plus deltas in object storage). **[analysis]**

### 3.3 LiteFS **[unverified]**

- A FUSE (later VFS) layer that intercepts page writes, records a per-transaction change set with a checksum chain, and streams them to replicas; leader election via Consul lease. Asynchronous, primary-writer only. The per-transaction checksum chain, which makes divergence detectable cheaply, is worth copying for Zeta's state-machine checksums (verify replicas agree on a rolling state checksum, as CockroachDB does). **[analysis]**

### 3.4 libSQL and Limbo (Turso)

- libSQL: C fork with extensions (replication hooks, `sqld` server, vector search) **[unverified]**.
- Limbo, now Turso Database: a from-scratch Rust implementation aiming at SQLite file and SQL compatibility, async I/O (io_uring on Linux) and a deterministic simulator for testing, which they publicly describe as a core quality tool, plus claims of concurrent writes (MVCC) **[unverified, from Turso blog posts]**. This is the closest ecosystem peer to Zeta's methodology: a Rust database built around deterministic simulation. Worth tracking, not adopting: SQL engine, still beta as far as I know.

## 4. Benchmarks

- SQLite is in BENCHMARKS.md already. The published SQLite "speedtest1" and "faster than the filesystem" numbers are for single-process local use, no replication; not comparable to a 3-replica system.
- No benchmark I can cite for rqlite on matching hardware. rqlite's own docs give figures for 2 or 4 cores **[unverified]**.
- How to benchmark: SQLite is a C library with maintained Rust bindings, `rusqlite` (MIT, bundled feature builds with the C compiler only, no exotic toolchains). Fair comparison needs WAL mode, `synchronous=FULL` (fsync per commit, to match RPO = 0 on a single node), a `WITHOUT ROWID` table keyed by blob, no compression, batched transactions of the same size as Zeta's group commit, a single writer. rqlite runs as a Docker image (`rqlite/rqlite`) for a 3-node Raft comparison, using bulk or queued writes for the best case and one statement per request for the worst. Turso/Limbo: `turso` crate, evolving **[unverified]**.

## 5. What Zeta should take (ranked)

1. **Exhaustive "fail the Nth I/O" loops, torn and reordered unsynced-write simulation, and file-format fuzzing** (SQLite testing page). Effect: correctness, not performance. Effort: small to medium on top of the simulator. No format or protocol change.
2. **Coverage audit of recovery and compaction branches** (llvm-cov in the full tier) and differential testing against a second engine for scan semantics. Effort: small.
3. **Rolling state checksum per range, compared across replicas** (LiteFS idea) to detect silent divergence. Effect: safety. Effort: medium; it adds a field to replicated state or snapshots, so it may touch the on-disk format and wire protocol, needs human approval. **[analysis]**
4. **Log-to-snapshot-and-delta tiering for backup/PITR** (Litestream). Effort: medium, later stage; new format for backups.

## 6. What Zeta should not take

- A page-oriented in-place file with rollback journal or WAL: Zeta would need a second WAL, contradicting the single-WAL design.
- SQL layer, statement replication, FUSE interception, asynchronous replication (Litestream, LiteFS): RPO > 0.
- 100% MC/DC as a hard gate: a cost out of proportion for Zeta's size; use it as an audit.

## 7. Adopting SQLite as the engine outright

No. Single writer, a B-tree that updates pages in place (tail-latency and write-amplification mismatch with an LSM), a built-in WAL and journal that Zeta does not need, and a pluggable VFS that does allow file-system injection but still uses its own threads/mutexes and `time`. Licence is public domain and maturity is unmatched, but performance for 1 KiB blind overwrites at the scale Zeta targets (hundreds of thousands per second) is not its design point. Rust support is through FFI bindings (`rusqlite`).
