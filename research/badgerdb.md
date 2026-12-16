# BadgerDB: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, one fsynced Raft log per node as the only WAL, its own LSM as state machine, everything behind injected I/O for deterministic simulation). Date: 2026-12-17.

BadgerDB is Dgraph's embeddable key-value store in pure Go, a WiscKey-style LSM (keys and pointers in the tree, large values in a value log) with serializable snapshot isolation transactions. It is the main production descendant of WiscKey. Background on the paper and the follow-ups is in `research/wisckey-and-value-separation.md`.

## Method and confidence

What I read, and how:

- Source code on the `main` branch of https://github.com/dgraph-io/badger , fetched as raw files and read through a summarising tool: `options.go` (defaults), `value.go` (value log), `txn.go` (oracle and commit), `db.go` (write path). Statements about code behaviour are from those excerpts; where the tool noted that a function was not in the excerpt (for example `vlog.write` and the WAL format) I say so.
- The `v4` package documentation on pkg.go.dev (`RunValueLogGC`, transaction semantics, managed mode), https://pkg.go.dev/github.com/dgraph-io/badger/v4 .
- The README and the GitHub repository metadata (queried 2026-12-16).
- The `badger-bench` repository's log of Badger against RocksDB (`BENCH-rocks.txt`), https://github.com/dgraph-io/badger-bench . This is the only quantitative comparison I found with numbers; it is the vendor's own run.
- Dgraph's original blog posts ("Introducing Badger", "Badger vs LMDB vs BoltDB", "Why we chose Badger over RocksDB") are now redirected; I found only search snippets, so claims from them are marked **[unverified]**.
- The WiscKey paper's content comes via `research/wisckey-and-value-separation.md`.

I ran nothing. **[analysis]** marks my own reasoning.

## 0. Overview

```
 txn.Commit
    |  oracle: conflict check (read-set hashes vs committed write-set hashes since readTs)
    |          assign commitTs, push to writeCh in commitTs order (writeChLock)
    v
 writeCh (1000 requests) --> doWrites goroutine: batch up to 3000 requests, ONE batch in flight
    |
    v  writeRequests(reqs)
    1. vlog.write(reqs): append large values to the active .vlog file (mmap'd), get pointers
    2. for each request: ensureRoomForWrite(); writeToLSM():
         value >= threshold ? memtable gets (key, valuePointer{fid,offset,len}) : (key, value)
         memtable has its OWN WAL (SyncWAL if SyncWrites)
    3. notify waiters, publish updates
    v
 memtable (skiplist, 64 MiB) --full--> flushChan --> flushMemtable --> L0 table (SST, 4 KiB blocks, snappy)
                                                                          |
                                           leveled compaction, 4 compactors, 7 levels, ratio 10
                                           compaction records "discard stats" per vlog file
 vlog files (.vlog, up to ~1 GiB each, entries: header, key, value, CRC32C)
    GC: RunValueLogGC(ratio) picks the file with most discard, rewrites live entries through the normal
        write path (db.batchSet), deletes the file when no iterator holds it
```

## 1. Data layout

1. **LSM tree**: keys carry a commit timestamp suffix (`KeyWithTs`), newer versions sort first, so one key can have several versions; `NumVersionsToKeep` defaults to 1. Blocks default to 4 KiB, bloom filter false-positive rate 1%, block cache 256 MiB, Snappy by default, ZSTD level 1 optional. Source: `options.go` defaults.
2. **Defaults** (from `options.go`): MemTableSize 64 MiB; BaseTableSize 2 MiB; BaseLevelSize 10 MiB; LevelSizeMultiplier 10; MaxLevels 7; NumMemtables 5; NumLevelZeroTables 5; NumCompactors 4; SyncWrites false; DetectConflicts true; ValueLogFileSize just under 1 GiB (must be in 1 MiB to 2 GiB); ValueLogMaxEntries 1,000,000; **ValueThreshold = `maxValueThreshold` = 1 MiB**; VLogPercentile 0.0.
3. **The value threshold is by default effectively "off".** Values up to 1 MiB stay in the LSM tree unless you lower `ValueThreshold` or set `VLogPercentile` (0 to 1), in which case Badger keeps a histogram of written value sizes and moves the threshold to that percentile. The threshold is capped by `maxBatchSize` (15% of the memtable). Source: `options.go`, `db.go`, `value.go` excerpts. **[analysis]** The earlier documented default was a few dozen bytes (the author's ecosystem lore) **[unverified]**; the reversal to 1 MiB suggests the maintainers found pure WiscKey behaviour (everything in the vlog) too costly in reads and scans and made separation opt-in. Evidence: the iteration numbers in §6.
4. **Value log** (`value.go`): each entry is a header (key length, value length, meta bits, user meta, expiry), key, value, and a CRC32 (Castagnoli) trailer. Files are **memory-mapped** and written through the mapping (mapped at 2x `ValueLogFileSize`); a file rotates at the size or at 1,000,000 entries; one transaction's entries stay in a file; offsets are 32-bit. On open it scans the last file and truncates to the last valid entry. Encryption (per-file header with key id and IV) is supported. `VerifyValueChecksum` re-checks the CRC on reads (off by default).
5. **The memtable has its own WAL.** In Badger 2+ each memtable is backed by a log file that is replayed on open (the code path is in `openMemTables`, not shown in the excerpt I read). **[analysis]** Hence a small value is written to the memtable WAL and then again to an L0 table, and a large value is written to the vlog (value plus key) and its pointer to the memtable WAL: Badger spends a fsynced log write on the key side as well, which is exactly the double logging Zeta avoids by having no engine WAL (E-0034). Whether the memtable WAL is skippable I did not find; `SyncWrites` defaults to false.

## 2. Write path (from `db.go`)

- A single `doWrites` goroutine drains a channel of 1000 pending requests, accumulates up to 3000, then writes one batch at a time (`pendingCh` capacity 1). Within `writeRequests` the **vlog is written first** (`vlog.write(reqs)`), then each request is inserted in the memtable via `writeToLSM` with a pointer or inline value (`bitValuePointer` flag), then waiters are notified. The explicit order gives the WiscKey guarantee: a pointer in the LSM tree never precedes its value.
- Transaction size limit: `maxBatchSize` = 15% of MemTableSize (about 9.6 MiB with defaults) and `maxBatchCount`; a larger transaction returns `ErrTxnTooBig`. Keys up to 65,000 bytes, values up to `ValueLogFileSize`.
- Memtable flush: a background goroutine builds an L0 table; on error it retries forever with a 1 s sleep. `NumMemtables` bounds the queue. **[analysis]** This is the "bounded everything" pattern Zeta wants, but note `ensureRoomForWrite` blocks the writer on a condition variable when the flush queue is full: a write stall without a deadline.

## 3. Transactions: serializable snapshot isolation (from `txn.go`)

Badger's transaction layer is the part most relevant outside storage, because Zeta also has MVCC with timestamps and conflict detection.

- **Oracle**: one lock-protected object. Read timestamp = `nextTxnTs - 1`; it then waits (`txnMark.WaitForMark(readTs)`) until every transaction with a commit ts at or below it has finished writing (so a snapshot never sees a half-applied commit). Commit timestamp = `nextTxnTs++`, assigned under the oracle lock *after* conflict validation.
- **Conflict detection**: update transactions record a hash fingerprint (`z.MemHash`, 64-bit) of every key read (`reads`) and every key written (`conflictKeys`). At commit, `hasConflict` scans `committedTxns` entries with `ts > readTs` and aborts if any written fingerprint equals a read fingerprint (`ErrConflict`). That is backward-validated optimistic SSI on the **read set against the write sets of transactions committed during the window**. Two different keys can hash alike and cause a spurious abort. **[analysis]**: hash collision probability at 64 bits is negligible; the real costs are listed next.
- **Read-only transactions** track nothing. `WriteBatch` (blind writes) never conflicts. `DetectConflicts` can be turned off.
- **Costs and limits**: `committedTxns` grows until old readers finish (cleanup uses the `readMark` low watermark; a long-running reader keeps everything); the read set grows with every `Get` and iterator key in an update transaction; commit takes a global lock for conflict check plus channel send, so commit throughput is serialised in a single oracle. **[analysis]** Scans inside an update transaction add every scanned key to the read set; this is why Badger recommends read-only transactions for long iteration.
- **Managed mode**: the caller supplies read and commit timestamps (`OpenManaged`, `NewTransactionAt`, `SetDiscardTs`); versions at or below the discard timestamp can be dropped by compaction. This is how Dgraph layers its own timestamp oracle on top and what Zeta's HLC-based MVCC would need: the engine must accept externally assigned versions and an external GC horizon.
- **Test**: the README says a nightly 8-hour "bank" test with the race detector checks the transactional guarantee.

**[analysis]** Zeta's transactions are decided above the engine (R-CONS and Raft ordering), so Badger's oracle is only a reference. Useful details: the explicit **commit-order = write-channel order** (`writeChLock`) so that the visible watermark advances monotonically; **read-timestamp wait for in-flight commits**; and managed mode's **separation of timestamp assignment from storage**. Zeta already needs the same three.

## 4. Value-log garbage collection

From `value.go` and the `RunValueLogGC` documentation:

- **Discard statistics**: compaction reports, per vlog file, how many bytes of values it saw become obsolete (`updateDiscardStats`), persisted on close. `pickLog` takes the single file with the largest discard, never the active one, and only if discard is at least `discardRatio * fileSize`. If no statistics exist the docs say files are tried in random order and sampled.
- **Caller-driven**: **GC does not run by itself.** The application calls `RunValueLogGC(discardRatio)` (the docs recommend 0.5), usually from a timer; it returns `ErrNoRewrite` when there was nothing to do and `ErrRejected` if one is already running. Only one GC runs at a time. The documentation says each run "causes a spike of activity on the LSM tree".
- **Rewrite**: iterate the file; for each entry look the key up in the LSM tree (`db.get`) and skip it if it is deleted, expired or its current pointer names a different file or offset; the rest are re-submitted through `db.batchSet` (the normal write path, so they get new timestamps' pointers in the memtable and a fresh vlog position); batch size is halved on `ErrTxnTooBig`. Rewrites count value size, not only keys, because memory use was high otherwise (issue #1292 referenced in the code). After the rewrite the file is deleted immediately if no iterator is active, otherwise queued until the iterator count drops to zero.
- **Tombstone safety** (code comment, issue #2286): while a rewrite runs, `gcDiscardTs` is pinned so that last-level compaction does not drop newer versions, otherwise a deleted key could be resurrected by a moved old version.
- **Cost model [analysis]**: per live entry, one random LSM lookup plus one sequential write; per garbage entry only the lookup; a 1 GiB vlog file with 50% garbage rewrites 512 MiB and does 1 M LSM lookups for 1 KiB values. Single-threaded, one file at a time, so GC throughput is bounded by LSM point-lookup speed, and it competes with foreground reads for the block cache.
- **What it costs in tail latency**: no tail-latency data is published. The maintainers' own advice is to trigger GC rarely. The author's note in the benchmark log says GC is expensive and should be run only when it frees a significant amount. Evidence of the risk: the stale "move key" handling and the `gcActive` flag, which exist because GC interacts with compaction correctness.
- **Known operational complaints** (from community issues, not verified here): vlog space does not shrink unless the app calls GC, GC cannot reclaim data in the most recent files, and reclaimed space depends on compaction having already produced discard statistics **[unverified]**.

## 5. Concurrency, memory and platform notes

- Pure Go: Go's garbage collector, goroutine scheduling and mmap'd vlog files mean timing and I/O are not injectable. Reads from an mmap'd file are page faults the process cannot intercept.
- Platform notes (README): directory locking and fsync semantics are POSIX-based; AIX, Windows, Plan9 and WASM have documented limits. Go 1.23 or later; module `github.com/dgraph-io/badger/v4`; Apache-2.0.
- Project status: the repository is active (pushed 2026-12-09, about 15.9 k stars, 101 open issues, default branch `main`; the README says it serves datasets of hundreds of terabytes and the repo path in the XLL paper's bibliography is `hypermodeinc/badger`, which suggests Hypermode now maintains it). The benchmark repository `badger-bench` was archived on 2025-02-10.

## 6. Benchmarks

### 6.1 Published (vendor, 2017)

Source: https://github.com/dgraph-io/badger-bench , `BENCH-rocks.txt` (read through a summarising tool; absolute numbers **[unverified]** against the file). **Vendor benchmark, old RocksDB (v5.1.4), single run per cell.**

Hardware: Amazon i3.large (2 cores, 16 GB RAM, 450 GB NVMe, about 93 K random-read IOPS at 4 KiB). Key counts were sized so the data is large relative to RAM.

| Value size | Keys | Populate time RocksDB | Populate time Badger | Random read RocksDB | Random read Badger | Disk RocksDB | Disk Badger |
|---|---|---|---|---|---|---|---|
| 128 B | 250 M | 39 m | 45 m | about 119 us | about 32 us | 24 GB | 38 GB (5.8 GB SST) |
| 1 KB | 75 M | 78 m | 17 m | about 157 us | about 37 us | 49 GB | about 76 GB (1.7 GB SST + 74 GB vlog) |
| 16 KB | 5 M | 82 m | 7 m | about 215 us | about 40 us | 52 GB | about 77 GB (105 MB SST) |
| 16 B | 1 B | 99 m | about 190 m | not reported | not reported | n/a | n/a |

Iteration of about 2 M keys: with values, RocksDB 5.8 s / 24.9 s / 133 s against Badger 76 s / 102 s / 125 s for 128 B / 1 KB / 16 KB (Badger 13x and 4x slower at 128 B and 1 KB; equal at 16 KB); keys only, Badger took 0.5 to 0.7 s (it reads only the small LSM tree). RocksDB ran out of memory on the 16 KB random-read run and crashed repeatedly, so that figure came from a one-minute run.

Reading these **[analysis]**: (a) the write advantage appears at 1 KB and grows with value size, and reverses for small values (128 B populate 16% slower, 16 B almost 2x slower), which is consistent with every other source in the value-separation note; (b) random reads are 3.7 to 5.4x faster mostly because Badger's LSM tree is small and fits in cache while the RocksDB configuration did not, which is a tuning artefact as much as an architectural one; (c) disk use is 55 to 58% higher for Badger because the value log is not collected during the benchmark; (d) there are no tail-latency numbers, no GC running during the load, and no mixed read/write workload.

### 6.2 How Zeta could benchmark Badger itself

- Badger is Go-only and in-process; there is no maintained Rust binding. It cannot be driven through Zeta's bench harness without a Go shim. Run it as a process in a Linux Docker container with a small Go driver using the same key/value generator as Zeta's bench (the project ships a `badger benchmark` sub-command family, **[unverified]**). A Rust port, `agatedb` (TiKV's Rust implementation of the Badger design, Apache-2.0), exists but its maintenance status is **[unverified]** and I would not use it as a baseline.
- Fair comparison settings: `SyncWrites=false` plus an external fsync to emulate Zeta's group commit (otherwise Badger syncs on its own cadence), `DetectConflicts=false` (Zeta's transactions are above the engine), compression `None`, equal block cache, `ValueThreshold` set explicitly (for example 0, 256 B, 1 KiB, 4 KiB) because the default keeps almost everything inline, and `RunValueLogGC(0.5)` on a timer for sustained overwrite runs. Dataset 3 to 5x RAM.
- Value: one more data point on WiscKey-style behaviour on Zeta's own hardware at 1 KiB, and a check of how GC spikes appear in p99.9. The result would be of interest even though Badger itself is not adoptable.

## 7. What Zeta should take (ranked)

1. **Persist discard statistics from compaction, per value-file, and pick GC victims from them with no per-record lookup.** Evidence: Badger's `discardStats` and `pickLog`. Zeta's variant would be better (per-SST bitmaps, as Pebble) but the principle (compaction is the only component that knows what died, and it already has the keys in memory) is the same. Effect: GC without LSM point lookups, which is what dominates WiscKey/Badger GC cost. Effort: with value separation, medium; none without it. Format change if a persisted sidecar is used (human-gated).
2. **Write the value file before the key pointer, and make the pointer self-validating.** Badger's order (vlog first, then memtable) and its per-entry CRC32C trailer are the recipe: a pointer in the tree never refers to unwritten data, and a read can verify the value independently of block checksums. Zeta's pointer should carry a CRC of the value (R-STOR-1). Effort: low once separation exists.
3. **Commit order = visible-timestamp order, with a low-water mark for readers.** From the oracle: `txnMark` and `readMark` watermarks, and the discard timestamp passed by the caller to compaction. Zeta's MVCC GC horizon should be an explicit input to the engine (managed mode), not engine-internal. Effort: small; likely already the case.
4. **A percentile-based threshold instead of a constant** (`VLogPercentile`): the engine learns the value-size distribution. Probably unnecessary for Zeta; see the value-separation note for the argument for a single constant derived from benchmark data. Keep in mind as a zero-config technique if the workload mix proves to vary. Effort: low.
5. **Bounded GC with one-at-a-time and an explicit "nothing to do" result**; the API shape (`ErrNoRewrite`, one GC in flight) matches R-LAT-3's budgeted background work. Zeta would drive it from the engine's own scheduler tick, not an application timer.
6. **Per-version `discard` marking** (`Entry.WithDiscard`, `NumVersionsToKeep`): old MVCC versions known dead at write time. Relevant if Zeta lets a write say "supersedes earlier versions below ts".

## 8. What Zeta should not take

- **mmap value log files**: no simulator control over faults or latency, page-fault stalls hidden in memory access (the same objection as for LMDB/BoltDB in `research/rocksdb.md`).
- **GC by LSM lookup and by rewriting through the write path** (heavy, serialised, spiky).
- **Application-driven GC** (`RunValueLogGC` from a timer): contradicts zero configuration.
- **A second WAL under the value log** (memtable WAL) in addition to a replication log.
- **A global oracle lock with hash-set read tracking** inside the engine; Zeta decides transactions above it.
- **ValueThreshold left at a 1 MiB default** as an example: it makes "separation" a no-op unless tuned; Zeta should pick one data-driven constant.

## 9. Verdict on adopting it outright

No.

- **Language and runtime**: Go. Embedding in a Rust database means cgo-style FFI or a separate process, plus the Go GC and scheduler, which cannot be placed under Zeta's deterministic simulator. The mmap'd vlog and Go-runtime timing cannot be injected.
- **Own WAL and transactions**: it brings a memtable WAL, an oracle and an SSI layer Zeta does not want (Raft log is the WAL; transactions come from above).
- **Performance**: published numbers are old, vendor-run, against RocksDB 5.1.4, with no tail latency; its default (everything inline up to 1 MiB) makes it a plain LSM unless tuned.
- **Licence**: Apache-2.0 is fine. **Maturity**: used at scale by Dgraph, active repository. **Rust support**: none maintained.
- Value as a reference implementation of WiscKey and as SSI code to read: high. As a dependency: none.

## Sources

- https://github.com/dgraph-io/badger (README, `options.go`, `value.go`, `txn.go`, `db.go` on `main`)
- https://pkg.go.dev/github.com/dgraph-io/badger/v4
- https://github.com/dgraph-io/badger-bench (`BENCH-rocks.txt`)
- Dgraph blog posts via search results: https://discuss.dgraph.io/t/introducing-badger-a-fast-key-value-store-written-natively-in-go-dgraph-blog/1688 ; https://discuss.dgraph.io/t/why-we-choose-badger-over-rocksdb-in-dgraph-dgraph-blog/3928
- WiscKey: https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu
