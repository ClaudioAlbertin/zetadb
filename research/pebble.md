# Pebble: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust whose Raft log is the only WAL and whose state machine is its own LSM. Date: 2026-12-17, extended 2026-12-21 (measured on Linux the same day, section 9).

This note builds on `research/rocksdb.md` (read it first; it already covers RocksDB's write stalls, leveled compaction and SST format, and mentions Pebble in 1.2, 1.3, 2.2 and 4.6). It does not repeat that material.

## Method and confidence

Read, via a page fetcher that summarises with a small model (so numbers need re-checking against the originals before they go in the spec):

- Pebble `docs/rocksdb.md` (differences from RocksDB): https://github.com/cockroachdb/pebble/blob/master/docs/rocksdb.md
- Pebble `options.go` (defaults and doc comments, first 100 KB of 121 KB): https://raw.githubusercontent.com/cockroachdb/pebble/master/options.go
- Pebble `internal/manifest/l0_sublevels.go` (design comment at the top): https://raw.githubusercontent.com/cockroachdb/pebble/master/internal/manifest/l0_sublevels.go
- Pebble `docs/range_deletions.md`, `docs/memory.md`.
- Cockroach blogs: Pebble introduction https://www.cockroachlabs.com/blog/pebble-rocksdb-kv-store/ ; value separation https://www.cockroachlabs.com/blog/value-separation-pebble-optimization ; 25.3 value separation results https://cockroachlabs.com/blog/value-separation-cockroachdb-25-3-improved-performance ; WAL failover https://www.cockroachlabs.com/blog/write-ahead-log-failover/
- Nightly benchmark page: https://cockroachdb.github.io/pebble/ (names and hardware only, the charts carry the numbers and I could not read them).
- Search summaries for range keys (package docs and the 2021 range-keys RFC, whose raw file I could not fetch) and for the CockroachDB storage layer docs.

I did not read the Go source of the compaction picker, the pacer or the commit pipeline directly. Anything about those beyond the documents above is **[unverified]** (memory) or **[analysis]** (my reasoning). Nothing here was measured by me. Pebble's license is BSD-3-Clause **[unverified]**.

Zeta for orientation: LSM without its own WAL, BTreeMap memtable, 4 KiB blocks with CRC-32C, in-memory index and bloom filter, leveled compaction, manifest rewritten whole, three background threads, every I/O and thread through injected interfaces for deterministic simulation.

## 0. Overview

```mermaid
flowchart TD
  B["batch (indexed, own skiplist)"] -->|"commit pipeline: WAL write (mutex, one batch at a time), lock-free commit queue, memtable apply (concurrent), publish visible seqno, optional fsync"| WAL["WAL (1:1 with a memtable, optional failover to a second disk)"]
  WAL --> MT["memtable: fixed-size arena (4 MiB default, starts 256 KiB, doubles), off the Go heap"]
  MT -->|"oversized batch: flushable batch (sorted once, read as a layer, flushed straight to L0)"| L0
  MT -->|"flush, split at keys into several files (flush splitting)"| L0
  L0["L0 organised as SUBLEVELS: each sublevel = non-overlapping files, newer sublevels shadow older. read amp = max files stacked on any key interval (<= number of sublevels)"]
  L0 -->|"base compaction: tall thin slices of L0 to Lbase (concurrent when intervals disjoint)"| LB["Lbase (default 64 MiB, dynamic) ... L6: point + range-del + range-key spans per file"]
  L0 -->|"intra-L0 compaction: when base is blocked, squash a column of sublevels"| L0
  LB --> SST["sstable = columnar blocks (v2), 4 KiB blocks, bloom per level (progressive bits/key)"]
  LB --> BLOB["big/cold values to blob files (value separation), handles in the sstable"]
  PF["paced flush and compaction (debt-based), no artificial write delays, hard stop only at 12 sublevels"]
```

## 1. Why Cockroach replaced RocksDB

Source: the Pebble blog above.

- Hard-to-debug RocksDB bugs (an endless compaction cycle), in about 350k lines of C++ that a Go team found hard to navigate; Go profilers cannot see across cgo, and the cgo boundary has its own cost.
- RocksDB is general; Cockroach wanted a narrow engine. Example: a "Compactor" workaround existed because RocksDB ignored range deletions in compaction decisions.
- Pebble implements only what Cockroach uses: about 45k lines plus 45k lines of tests (blog, 2020). It stayed bidirectionally compatible with RocksDB 6.2.1 files, so a node could switch engine with a restart and switch back.
- Performance claim: on the six YCSB workloads at the CockroachDB level Pebble "meets or exceeds" RocksDB; in a storage-only comparison the big gap on read-only workload C was attributed to better concurrency in its block and table caches. Data sets fit in memory. No absolute numbers in the text. Vendor-run, charts only.

**[analysis]** The lesson for Zeta is not the language. It is that a small, purpose-built engine whose authors own every line, with RocksDB's file format as a stable reference, can match the incumbent. Zeta is on the same road.

## 2. Write path and memtable

### 2.1 Commit pipeline

From `docs/rocksdb.md`: no leader/follower groups. Each batch is written to the WAL individually under a mutex, then enqueued on a lock-free commit queue that preserves order. Memtable apply runs concurrently across batches. A batch publishes its sequence number by marking itself applied and trimming the applied prefix of the queue; if an earlier batch is still applying, the later one waits for that committer to publish for it. Four steps: WAL write, memtable apply (the most CPU-heavy), bump visible seqno, optional WAL sync (the slowest in wall-clock time).

Relevance: **none for Zeta's apply thread** (one ordered thread fed by Raft; see rocksdb.md 1.2). The useful part is the insight that the visible sequence number is published separately from the write, which is the same split as Zeta's "applied index".

### 2.2 Memtable and large batches

- Fixed-size arena (4 MiB default; the actual size starts at min(256 KiB, size) and doubles per new memtable). One WAL maps to one memtable. Memtable and block cache memory is allocated off the Go heap (C allocator or custom mmap allocator) with leak detection by finalizers in test builds, because the Go GC made resident memory about double RocksDB's (`docs/memory.md`).
- An oversized batch does not grow the arena. It becomes an immutable "flushable batch", sorted once, read as one more layer, and flushed to L0 without passing through a memtable. This also avoids RocksDB's restart loop, where WAL replay of a huge batch exceeds memory.
- Skiplist overhead: at least about 12 bytes per entry, up to about 2x the batch size for tiny records.
- Pebble can act as an on-disk sorter: tiny memtable, WAL off, batches larger than the memtable.

**[analysis]** Zeta can take the flushable-batch idea directly: a Raft entry whose apply would overflow the memtable (a bulk import, a snapshot chunk) is written straight as a run. This is the same as the ingestion path proposed in rocksdb.md section 10 item 5, and it bounds memtable memory (R-LAT-3, "bounded everything").

### 2.3 Flush pacing without WAL pressure

Pebble paces flushes so the flush rate tracks the write rate (from unflushed memtable bytes), with a minimum rate so flushing continues when writes stop. Source: `docs/rocksdb.md`. Compaction pacing is in 4.3.

## 3. L0 sublevels and flush splitting (the main idea)

Problem (RocksDB, also in rocksdb.md 4.1): L0 files overlap, so read amplification equals the file count, and a single L0-to-base job must include every overlapping L0 file, which is one huge, serial compaction. That is the root of RocksDB's write stalls: while it runs, L0 keeps growing.

Pebble's answer, from the design comment in `l0_sublevels.go`:

- Files in L0 are grouped into **sublevels**. Inside a sublevel, files do not overlap. A higher sublevel is newer and shadows lower ones. The number of sublevels is unbounded.
- The key space is cut into **intervals** from the union of all L0 file boundary keys. **Read amplification is the maximum number of files in any single interval**, never more than the sublevel count. This is the health metric (not the file count).
- **Flush splitting**: a flush is cut at chosen user keys into several files so that each interval holds about `flushSplitBytes` per sublevel (default 2 x the L0 target file size, 4 MiB; zero means one file per flush). Split keys are user keys so range tombstones can be truncated. The point of splitting is that later compactions can be thin vertical slices rather than the whole of L0.
- **Base compaction** (L0 to Lbase): pick a seed interval with high depth (files minus files already compacting), seed from its lowest-sublevel file, stack files upward and extend over overlapping Lbase files; avoid intervals blocked by running base compactions. The goal is "thin and tall" compactions that run concurrently on disjoint key ranges. Candidate growth is rejected above 150% of the previous candidate once over 100 MB, and capped at 500 MB (inline constants in the source, per the summary).
- **Intra-L0 compaction**: used when no base compaction can be picked but L0 still scores high. Seeds from the highest sublevel using only files with sequence numbers below `earliestUnflushedSeqNum`, forming an inverted triangle that is then extended to a rectangle. It reduces read amplification without touching Lbase.

Defaults (`options.go`): L0 compaction trigger = 4 sublevels of read amplification (`L0CompactionThreshold`), also 500 files (`L0CompactionFileThreshold`); **hard stop writes at 12 sublevels** (`L0StopWritesThreshold`); `LBaseMaxBytes` 64 MiB; target file size 2 MiB at L0, doubling per level; memtable stop threshold 2.

Compared with RocksDB: RocksDB triggers on file count (4, slow at 20, stop at 36) and has one L0 compaction at a time (rocksdb.md 4.1). Pebble measures the right thing (depth on any key) and can run several L0 compactions in parallel.

**[analysis] for Zeta.** Zeta's L0 is "overlapping runs" with leveled compaction merging into L1 one run at a time. At the benchmark's scale (1 M x 1 KiB keys, 2 CPUs) the L0 stays small, and subcompaction is irrelevant. Two things from sublevels transfer cheaply and without a format change:

1. Use **read amplification at the key** (not file count) as the stall and pacing signal. Zeta can compute "max overlapping L0 runs per key range" from its in-memory index.
2. Cut flushes into several files at key boundaries so L0-to-L1 jobs are small. Zeta's output is already cut at memtable size; cutting a flush the same way yields independent small jobs, which is what bounds tail latency of any single compaction step.

Full sublevel machinery (interval structures, concurrent thin compactions) is only worth it with more than a few background threads.

## 4. Compaction scheduling, concurrency and pacing

- Concurrency: `CompactionConcurrencyRange` default (1, 1), so one compaction by default, and Pebble raises it toward the upper bound under pressure. Pressure signals (`options.go`): L0 read amplification >= `L0CompactionConcurrency` (10) enables extra concurrency; each `CompactionDebtConcurrency` (1 GB) of compaction debt adds one slot; a garbage fraction (deletes and range deletes) of 0.4 allows maximum concurrency (`CompactionGarbageFractionForMaxConcurrency`). Downloads have a separate cap (1). CockroachDB sets the range from CPU count **[unverified]**.
- Pacing: compaction rate throttled to hold an estimate of **compaction debt** (L0 size plus per-level overage weighted by level ratio) near a target, with a minimum rate. There are no artificial write delays: "serve writes as fast as possible" because delay raises open-loop latency without fixing overload (docs/rocksdb.md). The only brake is the hard stop at 12 sublevels or 2 memtables. Cockroach compensates one layer up with admission control keyed to L0 sublevels and flush bandwidth **[unverified: from memory of Cockroach's `admission` package; search found no source I could confirm]**.
- Other compaction triggers in options: read-triggered compactions (`ReadCompactionRate` 16000: allowed seeks = file size / 16000, with read sampling), tombstone-dense compaction (`TombstoneDenseCompactionThreshold` 0.10), virtual table rewrite when 30% of the backing data is unreferenced. Garbage-aware compaction matters for MVCC stores that delete often.
- Zero knobs: Cockroach exposes almost none of these to operators **[unverified]**; they are derived from the store size and CPU count.

**[analysis]** Compare to rocksdb.md section 5: RocksDB slows writes with a computed delay; Pebble does not slow at all and stops at a hard limit; TiKV (rocksdb.md 5.6) moved flow control up into its own layer. For a Raft system the right place is the proposal path: Zeta can refuse or slow proposals before they are in the log, never after (R-LAT-3). Pebble's design is therefore a good model for the engine itself (keep L0 healthy by making jobs small and parallel) and a warning not to rely on engine-internal delays.

## 5. WAL and disk stalls (WAL failover)

CockroachDB 24.1+ can fail over each store's WAL to a second disk when a sync exceeds a threshold (default 100 ms; configurable). It returns to the primary when probe operations are fast again (tens of ms). Before failover, tail latency spiked to seconds during disk stalls; after, it held steady at about 200 ms. Stall detection otherwise kills the node at 20 s (`max_sync_duration`; 40 s recommended with failover). Reads that miss caches still block on the stalled data disk. Sources: the WAL failover blog and docs (https://www.cockroachlabs.com/docs/dev/wal-failover), vendor-reported, no exact before/after numbers.

**[analysis]** In Zeta the Raft log is the WAL, so the analogue is a second log device. More relevant and cheap: Raft already tolerates one slow replica, so a leader whose fsync stalls should step down (or stop taking leases) when sync latency passes a bound, and the engine must never fsync on the apply path. Record in the spec as a latency invariant for the simulator: inject a 2 s fsync on one node and require the cluster's p99 to stay bounded. Not a first priority.

## 6. SST format and the 2025 columnar redesign

- Pebble began as RocksDB-compatible tables (internal key = user key + 7-byte sequence number + 1-byte kind; blocks of 4 KiB; per-level bloom policy, with `DBTableFilterPolicyProgressive` giving L0-L3 16 bits/key, L4 14, L5 10, L6 8: stronger filters on upper, smaller levels, where false positives are most costly).
- Table format v2 and later use **columnar blocks** (`sstable/colblk` package): data is stored by column within a block, so keys, suffixes, values and sequence numbers are separately compressed and can be seeked in constant time, and the index and value blocks use the same format. Cockroach's nightly benchmarks include a "columnar blocks enabled" variant. I found the package docs but no published numbers for the columnar change **[unverified: gains]**.
- Block properties and "MVCC-aware" bloom filters: user supplies a `Split` function, so the filter covers the key prefix without the timestamp suffix and a point read of "latest version of key K" skips files that lack K at any version. This is directly relevant to Zeta's MVCC keys (rocksdb.md 7.3).
- Range deletions (`docs/range_deletions.md`): stored as fragments with tight inclusive bounds; compaction splits them across output files, and the sstable bounds are forced non-overlapping, which makes some deletes "improper" and creates **atomic compaction groups** (files sharing a boundary user key must be compacted together). Pebble also never splits one user key across files. That rule is worth copying (simplifies reads and compaction groups).

## 7. Range keys

Pebble added "range keys" (RFC 2021) as a second kind of range span, parallel to point keys, with their own sequence numbering (never compared with point keys). Semantics: `RangeKeySet`, `RangeKeyUnset` (matches by optional suffix), `RangeKeyDelete` (all suffixes). The suffix is the MVCC timestamp. The motivating use is **MVCC range tombstones**: an iterator can mask point keys inside a range key whose timestamp is below the range key's, so a deleted range of history is skipped without reading it. Source: search summary of the package docs and the Cockroach blog on MVCC range tombstones (https://www.cockroachlabs.com/blog/mvcc-range-tombstones/), not read in full.

**[analysis]** Zeta needs this only when it supports range deletes with MVCC (dropping a partition or table at a timestamp). Until then, whole-run drop for a partition that has moved is simpler (rocksdb.md section 10 item 10). Note the effort: Pebble needed a separate span type through the whole iterator stack and two years of work **[unverified: duration]**.

## 8. Value separation (2025)

Source: Cockroach value separation blog, summarised.

- Separated values live in **blob files**: value blocks, an index block, a footer, all columnar. The sstable keeps a small handle (blob file id, value length, block id, value id), so compaction rewrites keys and handles, not values.
- Threshold: CockroachDB 25.4+ separates values of 256 bytes or more by default, and also separates small but cold, latency-tolerant data such as the Raft log. Preview in 25.3, default on in 25.4.
- **Garbage**: each sstable carries a blob-reference bitmap (run-length encoded) of live values; a "blob file rewrite compaction" unions bitmaps, copies live values to new files and leaves the referencing sstables untouched, using indirection (file id to physical file, block id remapping, removed values replaced by roughly 2-byte placeholders). A **blob reference depth** per sstable bounds how many blob files a scan touches; when too high, compaction writes new blob files, which restores locality.
- Result: about 47% higher throughput on `kv0` with 4 KiB values, "up to 50%" in general, 50-60% for wide rows in the 25.3 post. No hardware, latency or write-amplification numbers are given. Vendor-run. Costs: extra read I/O per separated value, space from dead values, scan locality; AS OF SYSTEM TIME scans can dominate read bandwidth and cut the gain.

**[analysis]** For Zeta's 1 KiB value benchmark this is below the 256 B + large-value sweet spot only partially: write amplification of leveled compaction is about 10-20x on values, so separation would shrink it for 1 KiB values too. But a ledger or payments system has small values (tens to hundreds of bytes); the benefit is then small, and it adds a second garbage collector that needs its own budget (R-LAT-3). Park it; revisit when a benchmark with values over 512 B shows compaction I/O dominating. It would change the on-disk format (human gate).

## 9. Benchmarks

Published, all vendor-run and mostly charts:

| What | Where | Number | Notes |
|---|---|---|---|
| YCSB A-E and insert-only, nightly | https://cockroachdb.github.io/pebble/ | charts only (ops/s, bytes read/written, read amp, write amp) | AWS instances with local SSD; averaged over runs, outliers dropped; zipf except D uniform; variants include columnar blocks, value separation values=1024 |
| `pebble bench write` | same | finds highest sustainable write rate before health heuristic fails (L0 sublevels, L0 files, stalls) | GCP n2-standard-32 with 16 local SSDs in RAID 0. A useful method: maximum sustainable write rate at a bounded L0 health, not peak burst |
| Pebble vs RocksDB (2020) | Pebble intro blog | "meets or exceeds"; big gap on YCSB C | in-memory data set, charts |
| Value separation | Cockroach 25.3/25.4 blogs | +47% (kv0, 4 KiB values), 50-60% wide rows | hardware not stated |
| WAL failover | Cockroach blog | stalls of seconds reduced to a steady ~200 ms | vendor, chart |

No independent comparison against RocksDB that I could find. The Meta/Callaghan RocksDB benchmark scripts (see speedb.md) are the most credible neutral method.

**Measured by Zeta (2026-12-21).** Pebble v2.1.7 through a small Go harness running Zeta's engine benchmark (same keys, seeds, cache size, compression off, no WAL), in a Linux container with 4 CPUs and 1 GiB, 3 rounds; BENCHMARKS.md has the tables and E-0175/E-0176 the context. Pebble was slowest of the three engines almost everywhere: point reads with 4 threads 140 k/s against RocksDB's 656 k and Zeta's 718 k (128 B values), overwrites 650 k against 699 k and 1,464 k, write amplification 4.1× against 2.9× and 2.3×. Its point reads did not scale with threads (122 k on one, 140 k on four); we did not find out why, so this may be a property of the harness or of Pebble's settings rather than of its design **[analysis]**. It was competitive only on scans of 128 B values (17 k against RocksDB's 20 k and Zeta's 12 k). The harness was removed afterwards (E-0177): nothing in it beat RocksDB as a reference point.

**How Zeta could benchmark it.** There is no maintained Rust binding for Pebble and it is Go; do not try cgo or FFI. Build the `pebble` CLI (`go install github.com/cockroachdb/pebble/cmd/pebble@latest`, Go toolchain only, no exotic dependencies **[unverified: current build instructions]**) in a Linux container and use `pebble bench ycsb` and `pebble bench write` on a data directory, or write a small Go program with `pebble.Open`, sync writes, 1 KiB values. For a fair comparison with Zeta: WAL sync off in Pebble (`DisableWAL` true, since Zeta's Raft log carries durability) or compare the apply path only; compression off (`NoCompression`), the block cache set to match Zeta's, one compaction slot, and match the 2 CPU / 2 GiB limit (`GOMAXPROCS=2`, `GOMEMLIMIT`). Note that Pebble's off-heap cache must be counted in the memory limit. Go GC adds tail latency that the engine itself does not have; report the engine-only comparison separately from process-level latency.

## 10. What Zeta should take (ranked)

1. **Health signal and stall policy based on read amplification at the key** (max overlapping L0 runs on any key range), plus **hard stop only at a bound** and stalls refused at the Raft proposal layer. Evidence: Pebble's defaults (compact at 4, stop at 12 sublevels), docs/rocksdb.md on delays. Effect: more predictable tail latency; replaces a file-count heuristic. Effort: low. Format: none. Simulator: pure policy over the in-memory index.
2. **Flush splitting: cut each flush at key boundaries into several files**, so L0-to-L1 jobs are small and independent. Evidence: `l0_sublevels.go` design comment. Effect: shorter individual compaction steps (tail latency), prerequisite for any concurrency later. Effort: low-medium. Format: none (more, smaller files; the manifest must cope with the count, see rocksdb.md item 3). Never split one user key across two files.
3. **Debt-based compaction pacing with a minimum rate, and flush pacing that tracks the write rate.** Evidence: docs/rocksdb.md. Effect: smoother background I/O instead of bursty compaction. Effort: medium. Format: none. Needs the injected clock and I/O budgets, which the simulator already provides.
4. **Flushable batch: an oversized Raft entry goes directly to a run** rather than through the memtable. Evidence: docs/rocksdb.md. Effect: bounded memory, no apply-time cliffs. Effort: low-medium. Format: none.
5. **Compaction concurrency that scales with pressure (1 slot normally, more when L0 depth, debt or garbage passes thresholds).** Evidence: `options.go`. Effect: avoids both idle threads and over-subscription on a 2 CPU node. Effort: low once there is more than one background thread. Format: none.
6. **Progressive bloom bits per key by level (more at upper levels) and a prefix/MVCC-aware filter.** Evidence: `DBTableFilterPolicyProgressive`; Split function. Effect: memory and false-positive rate; relevant when timestamps join the key. Effort: low. Format: filter layout, small change.
7. **Atomic compaction groups and "never split a user key across files".** Evidence: range deletions doc. Effect: correctness simplicity when range deletes arrive. Effort: low. Format: none.
8. **A latency-invariant simulator test for a stalled fsync** (WAL failover lesson): leader steps down when its sync exceeds a bound. Evidence: Cockroach WAL failover (seconds to ~200 ms). Effect: tail latency under disk faults. Effort: medium; touches Raft (human gate).
9. Later, only with evidence: value separation (section 8), columnar blocks (section 6), range keys (section 7). Each changes the format.

## 11. What Zeta should not take

- The **L0 sublevel data structures** (interval index, stacked candidates). Right for a 32-core node with many concurrent compactions; too much machinery for one or two threads. Take the signal and the flush split, not the structure.
- **Pebble's lack of any slowdown**, copied literally. It works for Cockroach because admission control sits above it; without that layer a hard stop is a cliff.
- **Go-specific memory tricks** (off-heap arenas, finalizer leak checks); irrelevant in Rust.
- **RocksDB file compatibility** as a goal; Zeta has its own format and no legacy.
- **Concurrent commit pipeline**; Zeta's apply is single ordered.

## 12. Verdict on adopting Pebble outright

No. It is Go, so it cannot be linked into a Rust workspace without cgo-style FFI or a separate process, and it brings its own goroutine scheduler, GC and file system calls, none of which go through Zeta's injected interfaces (R-EXEC-3): it could not run under the deterministic simulator. Its WAL is mandatory in the normal configuration (`DisableWAL` exists but removes crash recovery, and Pebble's atomicity around memtable flush then relies on its own mechanisms rather than an externally supplied durable index). Performance is credible and its tail-latency design is the best documented among the group, and its license is permissive **[unverified: BSD-3]**, but the language and simulation barriers are decisive. Use it as a reference implementation and as a benchmark target.

## 13. Open questions

1. Read the actual picker (`compaction_picker.go`), the pacer, and the admission-control package to replace the **[unverified]** items in section 4.
2. Obtain numbers from the nightly benchmark charts (the data behind the page) for Pebble vs a RocksDB baseline.
3. Check whether the columnar block format has a published read and size benefit before copying anything from it.

## Source reading (2026-12-21)

Added 2026-12-21 from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

Date: 2026-12-21. Companion to `pebble.md` (not repeated here: L0 sublevels, flush splitting, pacing, flushable batches, progressive bloom, WAL failover basics).

Method: web fetches of `raw.githubusercontent.com/cockroachdb/pebble/master/...`, the Cockroach blogs and docs, and the virtual-sstable RFC (pebble v1.1.5 mirror). No repo cloned, nothing built. Several raw Pebble paths returned 404 or were truncated (`sstable/colblk/doc.go`, `block_property.go`), so some items are from file names or summaries and are marked **[unverified]**. Model summaries of fetched pages were used, so re-check numbers against originals before they enter the spec.

Overview of what matters for Zeta, ranked at the end.

---

### 1. Columnar block format (`sstable/colblk`)

**What.** From format v2 (default in recent Pebble), data blocks store one column at a time, not row by row. The default schema has a prefix column (`DataTypePrefixBytes`, key prefix, bundled and sorted) and a suffix column (`DataTypeBytes`), plus format columns: trailers (uint64 internal-key suffix), prefix-changed bitmap, values, is-value-external bitmap, is-obsolete bitmap (V1); V2 adds tiering and secondary blob-handle columns. Index and value blocks use the same format. Columns are addressed by row index, offsets are chained in the header, and a 4-byte max-key-length lets iterators size buffers up front. Seek: split the key with the comparer's `Split`, binary-search the prefix column, then binary-search the suffixes between the matching prefix row and the next prefix change (found via bitmap). `NextPrefix` skips by scanning bitmap words.
- Source: https://github.com/cockroachdb/pebble/tree/master/sstable/colblk (file list: `data_block.go`, `index_block.go`, `key_value_block.go`, `prefix_bytes.go`, `uints*.go`, `bitmap.go`, `value_liveness_block.go`). `data_block.go` read via raw URL.
- Why: MVCC keys share a long prefix (the user key) and differ in a short suffix (the timestamp). Storing prefixes once per run and suffixes separately makes seeks a binary search over small columns and makes the prefix column compress well, without per-row restart arrays.
- Measured: none found in the sources. Bitmap cost is 1 bit per row; comment estimates a 32 KiB block with ~1300 rows scans its 21 words in ~20 ns. Pebble's blog/bench charts show a "columnar blocks enabled" variant in nightly runs, numbers not readable **[unverified: gains]**.
- **[analysis] for Zeta.** Zeta's MVCC key is `user_key || ts`, so the prefix column is nearly free for multi-version runs. Columnar layout is a *format* change (human-gated; allowed pre-release). Its real win is CPU per point read at 4 KiB blocks: binary search over prefixes then suffixes instead of decoding restart points. Expected: small CPU win on point reads and scans, mostly from fewer comparisons and no per-key allocation. Not worth doing before a benchmark shows block decode in the profile. Keep the idea: "prefix column + bitmap of prefix changes" is a simple structure Zeta can build in Rust with no crate.

### 2. Value separation (blob files), 2025

**What.** Values at or above 256 B (default from CockroachDB 25.4; 25.3 was a preview) are written to blob files. Blob file = value blocks (raw bytes, columnar-ish), index block (block id and value id to offset), footer (CRC, offsets, magic). The sstable stores a value handle: `BlobFileID`, `ValueLen`, `BlockID`, `ValueID`. Each sstable records a **blob reference liveness index**: per referenced blob file, an RLE bitmap of which values this sstable still references. Compaction copies handles unchanged. **Blob-file rewrite compaction** unions the bitmaps for a blob file, copies only live values into new blob files, and leaves referencing sstables untouched; a `BlobFileID` mapping and a block remap column keep old handles valid; removed values become ~2-byte placeholders. **Reference depth**: each sstable records the max number of blob files a scan over it needs; if an output would exceed a high depth, Pebble writes fresh blob files (depth resets to 1). Cold/latency-tolerant regions such as the Raft log are separated even under 256 B. MVCC garbage is separated eagerly.
- Source: https://www.cockroachlabs.com/blog/value-separation-pebble-optimization (read via fetch summary), colblk `data_block.go` (external-value prefix byte, `is-value-external` bitmap).
- Measured (Cockroach, vendor): `kv0`, 4 KiB values, nightly build, about **+47% throughput**, "up to ~50%". 25.3 post: **50-60% throughput for wide rows**, mostly write-heavy. Docs: about **-50% write amplification at about +20% space amplification**. Hardware not given. Historical AS OF scans can dominate read bandwidth and erase the gain.
- **[analysis] for Zeta.** Three parts transfer cleanly and are self-contained: (a) the liveness bitmap per sstable and the "copy only live values, leave handles alone" rewrite; (b) reference depth as the knob that bounds scan fan-out; (c) the eager separation of MVCC garbage (old versions that are about to be GC'd). Zeta's values are 1 KiB in the benchmark; 1 KiB values at ~10-20x leveled write amplification (my estimate **[analysis]**) are the target. For tens-of-bytes ledger values it does not pay. Cost: a second garbage collector with its own budget (R-LAT-3), a format change (human gate), and extra random reads per separated value on the p99.9 path. Recommendation: do not implement now; park it with the 512 B threshold and an explicit benchmark gate (values >= 512 B, compaction bytes dominating the profile).

### 3. Virtual sstables, excise, shared/external sstables

**Virtual sstables.** A virtual sstable has no data of its own: it is a (bounds, backing physical file) pair. Reads are routed to the backing file through the table cache; iterators take lower and upper bounds. `FileMetadata.refs` becomes a pointer shared by physical and virtual tables; the physical file is deleted only when its last virtual sibling is gone. Sizes are estimated by linear interpolation over block counts. Motivation (RFC, 2022): an ingested file that overlaps the *boundaries* of files in L6 but not their data cannot go low in the LSM; the existing file is split into virtual tables around it, and the ingested file lands in L6 (not L0). Limits in the RFC: no splitting in L0, at most two splits per case, only for large files. Source: https://go-mod-viewer.appspot.com/github.com/cockroachdb/pebble@v1.1.5/docs/RFCS/20221122_virtual_sstable.md (status "in progress" in the RFC).
- Known cost: space amplification until the physical file's virtual siblings are compacted; the RFC asks for prioritised compaction of remaining virtual sstables.
- Pebble also has delete-only compactions that drop fully covered files, and `EnableDeleteOnlyCompactionExcises` (experimental) that uses an excise to hint partially overlapping files (options.go).

**Excise and external ingestion.** `IngestAndExcise` (ingest shared sstable metadata plus an excise span) and `IngestExternalFiles` exist in the Go API (pkg.go.dev signatures only). Design doc not read **[unverified: semantics]**.

**Shared storage.** objstorage has a `PreferSharedStorage` option and tracks shared objects by creator ID **[unverified: details]**.

- **[analysis] for Zeta.** Zeta's ranges share one engine and move between nodes via Raft snapshots. Virtual tables give "split a file at a range boundary without rewriting data" (O(1) splits, no copy at a range split), and a snapshot can be ingested as a sorted run that lands deep in the LSM. Expected effect: snapshot ingest and range splits cost metadata only, and the snapshot file avoids L0. Costs: refcounted physical files, a 2-level file lookup on reads, and space amplification until compaction. This is a meaningful win for Zeta's thousands-of-ranges model, but it is a manifest and format change (human gate) and needs the simulator to model file lifetime. Candidate for a proposal in `proposals/`, not for code yet.

### 4. Iterator machinery

- **TrySeekUsingNext** (`iterator.go`): not a function but a flag set by callers via `flags.EnableTrySeekUsingNext()`. It is set only when the previous op was also a SeekGE/SeekPrefixGE and the new key is larger. The internal iterators then step forward with Next instead of re-seeking through the LSM levels; otherwise it falls back to a full seek. Also: `SeekGEWithLimit` is a no-op when the iterator is already at or past the key. [unverified for exact line numbers]. Effect: sequential seeks in a scan avoid one binary search per level (per sstable). **[analysis]** Zeta's 100-record scans are exactly this pattern. Zeta can do the same in its merge iterator: if the next seek key is beyond the current position and within the same block, step instead of seek. Low effort, no format change.
- **Lazy values** (`base.LazyValue`): iterators carry a handle and fetch the value only on `ValueAndErr()`; `findNextEntry` does not fetch; merges and `findPrevEntry` resolve eagerly. **[analysis]** For Zeta, the lazy value is the natural partner of value separation: a scan over keys (and a `get` that only needs existence or version) never touches blob files. Even without separation, returning a handle to the block bytes avoids a copy on the scan path. Effort low; keep the value borrowed for the scope of one callback.
- **Block property filters** (`block_property.go`; fetch of this file failed **[unverified: file details]**): `BlockPropertyCollector` computes per-block properties (for example min and max of a value at block granularity); `IterOptions.PointKeyFilters` and `RangeKeyFilters` are intersected, so every filter must accept a block for it to be read (options.go). `IterOptions.MaximumSuffixProperty` is set for the MVCC case. **[analysis]** This is the best MVCC feature in the set: a collector stores the max or min MVCC timestamp per block (or per table in the index), and a point read `as of T` or a history-bounded scan skips blocks with no versions in range without reading them. For Zeta's ~30 s history window, versions older than the window can be dropped by GC, so the win is in scans that ask for recent versions. Cheap to implement in the index entry (store one `u64` per block). Format change for the index entry only.
- **Readahead**: absent. Read sampling (`maybeSampleRead`) only feeds read-triggered compactions.
- **Bounds**: `*WithLimit` methods are best-effort pauses (`IterAtLimit`), separate from hard bounds; bounds are copied into a buffer. `NextPrefix` is refused on an MVCC upper bound. **[analysis]** Zeta's point and scan APIs already want this shape: keep the limit as a pause, not a bound, so a 100-record scan can resume.

### 5. Cache

- **Block cache**: CLOCK-Pro, 4 x NumCPUs shards, each shard runs CLOCK-Pro independently (package doc of a Pebble cache fork, not upstream; **[unverified: upstream]**). Keys are (id, fileNum, offset): the id namespaces file numbers across Pebble instances, and file numbers are never reused, so evicting a deleted file's blocks is a scan on fileNum. CLOCK-Pro is the patent-free replacement for ARC (package doc of CLOCK-Pro).
- **Manual memory**: the block cache and memtables live off the Go heap (C allocator in the current build; mmap allocator possible). Values are reference counted; the caller must insert or free every allocated value (`Cache.Set` or `Cache.Free`) or it leaks. Motivation: Go's GC made resident memory roughly 2x RocksDB's. Source: https://go-mod-viewer.appspot.com/github.com/cockroachdb/pebble@v1.1.2/docs/memory.md (fetched through search summary).
- **File / table cache**: not found in sources **[unverified]**.
- **[analysis] for Zeta.** Zeta's cache is in Rust, so the Go-heap issue does not apply, but the *sharding* does: a single cache lock on the point-read path is a p99.9 risk with several threads. Use sharded CLOCK (or SIEVE/CLOCK-Pro via a crate) keyed by (file id, block offset). Keying by a never-reused file id gives O(file) eviction with no reverse map. Effort low. Also the refcount-on-value rule maps to Rust `Arc<Block>`: no change to the design, just a note.

### 6. Key encoding

- **MVCC suffix via `Split`**: the comparer defines `Split(key) -> prefix length`, so the suffix (timestamp) is compared separately and the prefix forms its own column (section 1). Filters (bloom) can be built on the prefix only, so a point read "latest version of K" probes one filter key regardless of how many versions exist (rocksdb-era MVCC filters, pebble.md section 6).
- **Abbreviated keys** (`AbbreviatedKey` on the comparer, base package): a fixed-width prefix of the key stored or compared inline to avoid touching the full key in binary search. Source: `comparer.go` re-exports `base.Comparer` but the definitions were not visible in the fetch **[unverified: semantics]**.
- **Prefix compression**: Pebble stores the prefix once per run in the prefix column, and CockroachDB's storage docs say Pebble compresses keys through prefix compression (https://docs.cockroachlabs.com/docs/stable/architecture/storage-layer.md).
- **[analysis] for Zeta.** Zeta needs `Split` for its MVCC key (user key vs 12-byte timestamp suffix), and the bloom filter must hash the prefix. Abbreviated keys matter for 1 M keys: a fixed 8-byte abbreviation of the user key speeds the binary search over index and block keys. Expected: small CPU win on point reads. Low effort; no format change if abbreviations are only in-memory.

### 7. Compaction

From `options.go` (defaults, fetch of the first 100 KB of 121 KB; line numbers not visible):
- **Elision-only**: rewrite an sstable in place to drop obsolete keys (not user-configurable; `private.disableElisionOnlyCompactions`).
- **Delete-only**: drop sstables fully covered by range (and range-key) tombstones, no data copy. Optional excise for partial overlaps (`EnableDeleteOnlyCompactionExcises`, experimental, off).
- **Read-triggered**: `ReadCompactionRate` 16000, `AllowedSeeks = FileSize / ReadCompactionRate`; `ReadSamplingMultiplier` 16 (-1 disables). Files that many reads pass through are compacted.
- **Tombstone density**: `NumDeletionsThreshold` 100 tombstones per block, `DeletionSizeRatioThreshold` 0.5, `TombstoneDenseCompactionThreshold` 0.10 (fraction of dense blocks needed).
- **Scoring**: `UseDeprecatedCompensatedScore` false by default, so the new score is in use; L0 thresholds 4 sublevels / 500 files / stop at 12; `LBaseMaxBytes` 64 MB; `LevelMultiplier` 10; target file size 2 MB doubling per level.
- **Multilevel**: `MultiLevelCompactionHeuristic` (experimental, default `OptionWriteAmpHeuristic`) decides whether a two-level compaction adds a third level to cut write amp; `none` disables it.
- **Concurrency** (from pebble.md section 4): scales with L0 depth, debt and garbage fraction.
- **[analysis] for Zeta.** The triggers that fit a single-threaded background engine are: (a) delete-only drop of whole files at range removal, (b) read-triggered compaction (cheap: a counter per file, sampled), (c) tombstone-density (needs per-block counters; MVCC GC generates many tombstones, so this is directly relevant). Pick two: read-triggered and tombstone-density, both as extra inputs to the existing one-compaction-at-a-time scheduler. Effort low-medium. Multilevel is a write-amp optimisation Zeta does not need yet [unverified: Zeta measurements].

### 8. Disk health and Raft log integration

- **Each Cockroach store runs two Pebble instances** (one for temp distributed-SQL data, one for everything else), sharing a block cache (storage-layer docs). The Raft log is not separated into its own engine in the docs I read. Raft log writes are described as an example workload that benefits from value separation; separated Raft log (a dedicated log engine) was not found **[unverified: whether a separate Raft log store exists in current releases]**.
- **WAL per memtable**: a WAL is paired with each memtable, written at the same time as the memtable insert. Docs say WAL writes are a small share of write bandwidth.
- **WAL failover**: a second disk takes WAL writes when a sync is slow. Default stall threshold 100 ms. Max sync duration default 20 s (40 s recommended with failover). Failover does not block writes to ranges on the stalled disk, but reads that miss the cache still stall (https://www.cockroachlabs.com/blog/write-ahead-log-failover/ summary; https://www.cockroachlabs.com/docs/dev/wal-failover). Vendor-reported numbers: stalls of seconds reduced to a steady ~200 ms (from pebble.md section 5).
- **[analysis] for Zeta.** Zeta has one Raft log which is the only WAL. The engine has no WAL, so failover means "fsync the Raft log on a second device" which is a Raft-layer decision (human gate). The transferable parts are: (a) probe fsync latency and treat a slow fsync as a stall signal (stall threshold 100 ms, kill at 20 s is too late for p99.9); (b) Raft leader steps down or stops leases when its log fsync exceeds the bound. Both belong in R-LAT tests in the simulator.

---

### Ranked for Zeta

1. **Block property / MVCC time filter in the index** (section 4): one `u64` per block, skips history blocks on scans and as-of reads, no crate, format change only in the index entry. Effort low.
2. **TrySeekUsingNext-style stepping in the merge iterator** for sequential scans (section 4): no format change, direct fit for 100-record scans. Effort low.
3. **Virtual tables for splits and snapshot ingest** (section 3): O(1) range splits and snapshot ingest without L0. Biggest structural win for thousands of ranges; manifest change, human gate; write a proposal.
4. **Read-triggered and tombstone-density compaction triggers** (section 7) feeding the single compaction scheduler. Effort low-medium.
5. **Sharded cache keyed by (file id, offset), with a never-reused file id** (section 5). Effort low.
6. **Value separation with liveness bitmaps and reference depth** (section 2): proven gains (+47% at 4 KiB) but park until a benchmark shows compaction bytes dominating at >= 512 B values.
7. **Columnar blocks with a prefix column and bitmap** (section 1): format change, CPU win, benchmark first.
8. **Abbreviated keys and `Split`-based prefix filters** (section 6): in-memory first.
9. **Leader step-down on slow Raft-log fsync** (section 8): simulator invariant; Raft change, human gate.

### Not for Zeta

- Off-heap memory management and the refcount-on-value rule for the cache (Go-specific; Rust gets it from ownership).
- Delete-only excise until virtual tables exist.
- Multilevel compaction heuristic (write-amp tuning that needs measurements Zeta does not have).

### Open items

- Pebble `sstable/colblk/doc.go` and `block_property.go` did not fetch (404 / not read). Re-fetch from the GitHub tree UI to replace the **[unverified]** block-property and format-version details.
- Pebble `compaction_picker.go`, `iterator.go` line numbers, and the virtual-table code (`sstable/virtual.go`?) were not read.
- No measured numbers for columnar blocks, virtual tables or excise were found in any source.
