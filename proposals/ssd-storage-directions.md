# Storage on SSDs: what to prototype and measure

Date: 2026-12-21. Status: asks the owner which prototypes to build. Nothing
here is decided, and no item changes the spec until a prototype has been
measured and the owner agrees.

This proposal ranks the storage ideas worth trying for Zeta's state machine
(the LSM) and for its Raft log. It covers new on-disk structures as well as
better ways to write the existing ones, and it includes ideas that would
reverse decided items. For each it names its source, the expected gain, what
it changes, and how to measure it. The facts behind it are in the research
notes listed at the end. Their figures come partly from summaries, so check
each one against its source before it goes into the spec. Markings:
**[analysis]** is reasoning, **[unverified]** a figure not confirmed from
its source, and **[measured]** a measurement made for this proposal on this
branch.

## 1. Where Zeta stands

The question asked was whether a better approach exists than Zeta's leveled
LSM, given that Postgres, RocksDB, Pebble and ScyllaDB each beat Zeta
somewhere. Each gap measured so far, and what it points to:

| Gap | Evidence | What it points to |
|---|---|---|
| Inserts at 1 request in flight: Postgres 23.5 k/s against Zeta's 20.4 k/s (W2) | BENCHMARKS.md headline; E-0091 | The commit path's fsync and the background writes that compete with it, not the shape of the tree |
| 100-record scans: Postgres 7.7 k/s against Zeta's 5.5 k/s (W4), though Postgres's p99 is 80 ms against 23 ms | BENCHMARKS.md headline | The scan path: runs merged per scan, a seek per run, no prefetch |
| In process, RocksDB writes 3–4× faster, scans 3.3× faster, and stalls at most 0.2 ms against Zeta's 0.8–3.4 s | BENCHMARKS.md, "Storage engine against fjall and RocksDB" | One compaction at a time, output files cut by size only (`lsm/mod.rs` `add_raw`), L0 compacted all at once |
| The log writes 2.7× its content at 1 in flight, and its tail comes from btrfs stalling every sync at once | E-0101, E-0105 | The file system on the log's path |

The literature gives no single structure that wins everywhere:

- **A B-tree writes far more per insert.** Callaghan's insert benchmark
  measured 27.2 KB written per insert for Postgres 15, 32.9 KB for InnoDB
  and 0.85 KB for MyRocks. Its I/O-bound database took 193 GB in Postgres,
  166 GB in InnoDB and 55 GB in MyRocks (`research/postgres.md` §5).
- **But a B-tree scans far more cheaply.** In his 2024 run, MyRocks served
  range queries at about 0.06× Postgres's rate, at about 15× the CPU per
  query (same section).
- **An out-of-place B-tree can close the write gap.** Lee, Ziegler and Leis
  (PVLDB 2026) write LeanStore's B-tree pages out of place: grouped by
  expected death time, compressed per page, and placed in zones the size of
  the SSD's garbage-collection unit. Total write amplification fell from
  4.72 to 0.60 at 800 GB, and throughput rose 1.65–2.24×
  (`research/postgres.md` §6).

**[analysis]** Zeta's measured gaps come from how its engine is built
(stalls, the scan path, no compression, a first-in-first-out cache) and from
the log's file system, not from the choice of an LSM. A better LSM should
close most of them. The one structural rival with strong evidence is the
out-of-place B-tree, so it should be measured against an improved LSM, not
against today's. Hence the order below: fix what the benchmarks already
blame, then hold a contest between structures.

## 2. The list

The entries are ranked within each tier.
- **Tier A:** cheap, and aimed at a gap already measured.
- **Tier B:** the Raft log, for which a prototype exists.
- **Tier C:** structural bets, to be settled by a contest.
- **Tier D:** needs hardware we lack.

Every format change is allowed before the first release, but needs its own
commit and an EVOLUTION entry.

### Tier A: engine techniques aimed at measured gaps

**A1. Smaller compaction jobs, and more than one at a time.**
- *What:*
  - cut a compaction's output file once it overlaps too much of the next
    level, not only when it reaches a set size;
  - split flushes at key boundaries and keep L0 in sublevels, so an L0 job
    takes part of L0 rather than all of it;
  - allow a second compaction when debt grows.
- *From:* RocksDB `compaction_outputs.cc` (`ShouldStopBefore`,
  `max_compaction_bytes`); Pebble `l0_sublevels.go` and its concurrency that
  scales with debt (`research/rocksdb.md`, `research/pebble.md`).
- *Expect:* a worst stall of milliseconds, not seconds; a better p99.9 under
  writes. **[analysis]**
- *Changes:* engine only. A1 overlaps T-037 and the pacing work.
- *Measure:* the engine harness's worst stall and overwrite p99.9 at 128 B
  and 1 KiB values; Zeta's W2 and W5 at 16 in flight.

**A2. A faster scan path.**
- *What:*
  - when a scan moves forward, step each run's iterator from where it was
    instead of seeking it again;
  - reuse iterators;
  - shorten the separator keys in index blocks;
  - read ahead adaptively, merging adjacent blocks into one read;
  - give scans and compaction a small cache slice of their own, so they
    don't evict the point-read working set (see A5).
- *From:*
  - Pebble `TrySeekUsingNext`;
  - RocksDB `merging_iterator.cc` and `index_builder.cc`;
  - Postgres `read_stream.c`;
  - MyRocks: the merge iterator's seek is about 19% of CPU on 100-record
    queries (Callaghan, 2023; `research/myrocks.md` §9).
- *Expect:* a large part of the 3.3× scan gap to RocksDB, and W4 at or above
  Postgres. **[analysis]**
- *Changes:* engine only. Shorter separators change the run format.
- *Measure:* the harness's scan of 100; Zeta's W4; CPU per scan.

**A3. Point reads of blob values read the value alone.**
- *What:* a point read of a blob value today fetches and caches the whole
  32 KiB region around it (`BLOB_REGION` in `lsm/run.rs`). Read only the
  value for a point read, and keep region reads for scans, which use the
  neighbouring values.
- *From:* the Codex branch measured 32 KiB read per 2 KiB point read. That
  measurement is unverified: the branch is untrusted, so re-measure it. The
  region size itself is confirmed in the code.
- *Expect:* up to 16× fewer bytes read per point read of a 2 KiB value, and
  a cache that holds more hot values. **[analysis]**
- *Changes:* engine only.
- *Measure:* the harness's get at 1 KiB and 2 KiB values with the data
  larger than the cache; device bytes read per get.

**A4. Compression.**
- *What:*
  - LZ4 per block on the upper levels;
  - Zstandard with a trained dictionary on the bottom level and in blob
    files;
  - pack compressed blocks so that no value crosses a 4 KiB boundary.
- *From:*
  - MyRocks: per-level compression, which is why it took 55 GB where InnoDB
    took 166 GB;
  - LeanStore 2026: pages compressed to 34–49% of their size, and write
    amplification of 3.58 without compression against 0.60 with it;
  - a 3,000 B value across a page boundary costs 2.73× the reads
    (`research/leanstore-umbra.md`).
  - Zeta compresses nothing today.
- *Expect:* fewer bytes written and less space, typically 2–3× on text-like
  values (less on random bytes), and more of the data in the cache. Costs
  CPU. **[analysis]**
- *Changes:* the run and blob formats.
- *Measure:* the harness with realistic values (not random bytes). Report
  bytes written per operation, space, CPU per operation and read p99.9. Rerun
  the RocksDB comparison with compression enabled on both sides (E-0052
  used incompressible values).

**A5. A cache that resists scans.**
- *What:* replace first-in-first-out eviction with a sharded clock. Reads
  from compaction and long scans bypass the cache or use a small ring, and
  filter and index blocks get priority.
- *From:* TigerBeetle's cache bypass; Postgres's buffer rings and clock
  sweep; RocksDB's cache priorities.
- *Expect:* a stable point-read hit rate while compaction and scans run.
  **[analysis]**
- *Changes:* engine only.
- *Measure:* the W5 mix with the data larger than the cache: hit rate and
  W1 p99.9 with and without concurrent compaction.

**A6. Cheaper filters.**
- *What:*
  - a blocked bloom filter, so all of a key's bits sit in one 64-byte cache
    line (today a probe touches up to 7 lines, `lsm/run.rs` `may_contain`);
  - a prefix filter on the index identifier, so unique checks and index
    seeks skip runs that cannot hold the prefix.
- *From:* RocksDB `FastLocalBloom`; MyRocks's capped prefix extractor.
- *Expect:* less CPU per missed probe; cheaper unique checks in W2.
  **[analysis]**
- *Changes:* the run format.
- *Measure:* get of absent keys, and W2.

**A7. Allocation-free memtable.**
- *What:* hold memtable entries in a pre-allocated arena instead of a
  `BTreeMap` that allocates for every entry (`lsm/memtable.rs`). R-EXEC-2
  already asks for no allocation on hot paths.
- *From:* RocksDB's `InlineSkipList` with an arena; Scylla's log-structured
  allocator.
- *Expect:* less CPU per write and steadier latency. **[analysis]**
- *Changes:* engine only.
- *Measure:* CPU per insert in the harness; W2 at 16 in flight.

**A8. Blob garbage collection by lifetime.**
- *What:*
  - place blob values by expected lifetime, using their recent update
    history;
  - track liveness per blob file with a bitmap;
  - when choosing files to clean, skip files younger than the history
    window and pick by live fraction;
  - pace the cleaning by its backlog.
- *From:* LeanStore 2026's expected-death-time grouping; Pebble's blob
  liveness; Aerospike's defragmentation; SepBIT
  (`research/ssd-and-replicated-storage-2026.md`).
- *Expect:* fewer blob bytes rewritten; less space held by dead values,
  which the Codex branch reported as high (unverified). **[analysis]**
- *Changes:* the blob format and the manifest.
- *Measure:* the harness's overwrite at 1 KiB and 4 KiB values; bytes
  written per overwrite, and space.

**A9. Admission and I/O scheduling.**
- *What:*
  - admit reads by memory and count;
  - model the device's cost per request (operations and bytes);
  - share one I/O budget between the log, foreground reads, flushes and
    compaction, in that order of priority.
- *From:* Scylla's reader concurrency semaphore, and Seastar's `io_queue`
  and `fair_queue` (`research/scylladb-cassandra-storage.md`).
- *Expect:* p99.9 that holds under overload and during compaction.
  **[analysis]**
- *Changes:* the injected I/O layer. Zero-config holds if the cost model is
  measured at startup.
- *Measure:* W5 at rising load; p99.9 against throughput.

### Tier B: the Raft log

**B1. Pre-zeroed, recycled log segments written with direct, synchronous
writes.**
- *What:*
  - allocate and zero the log's segments ahead of time;
  - write them with `O_DIRECT` and `RWF_DSYNC`, each batch starting on a
    fresh page;
  - recycle segments instead of creating files;
  - give each 4 KiB block a CRC and the segment's identifier, so stale data
    in a recycled segment is never mistaken for new.

  A sync then commits data alone, with no file-system metadata.
- *From:* ScyllaDB's commit log does the same (`research/scylladb-cassandra-storage.md`).
  The prototype is `bench/logwrite`, modes `direct-pad` and `direct-tail`.
- *Measured* **[measured]** on this host's VM, 1.2 KB records, no
  background writes, device bytes written per record:

  | Setup | 2 k rec/s | 10 k rec/s |
  |---|---|---|
  | buffered on btrfs, as today | 27.7 KB | 12.3 KB |
  | buffered on ext4 | 6.8 KB | 5.3 KB |
  | direct on ext4 | 2.8 KB | 1.9 KB |

  The btrfs figures include btrfs's own metadata writes. The latency
  figures do not separate the setups: p50 is about 1 ms everywhere, which
  is the virtual disk's flush, and p99.9 varied from run to run by more
  than the differences between setups.
- *Expect:* 2.5–10× fewer bytes written by the log, so less wear and
  bandwidth. The tail improves if the file system was its cause (E-0105).
- *Changes:*
  - the log format;
  - the injected file interface needs aligned buffers and direct writes;
  - a new `unsafe` block is not needed (the prototype has none).

  No new configuration knob.
- *Measure:* the latency on a drive with power-loss protection, where a
  flush costs tens of microseconds rather than a millisecond. This VM
  cannot show it.

**B2. The log on a raw block device.**
- *What:* give the log a raw volume (Kubernetes `volumeMode: Block`) and no
  file system.
- *From:* Aerospike; this proposal's prototype (`raw` setup).
- *Measured* **[measured]**: the same bytes as direct writes on ext4. With
  40 MB/s of background writes at 10 k records/s, p99.9 was 6.8–7.8 ms
  against 14–17 ms for direct writes on ext4, but with only one or two
  quiet runs per setup.
- *Expect:* the lowest tail, with no file system between the log and the
  device. **[analysis]**
- *Changes:* deployment (a block volume beside a file system volume), which
  touches the Kubernetes requirements. This is an owner's decision.
- *Measure:* as B1, on real NVMe.

**B3. Overlapping durable writes; a log per core.**
- *What:* keep several durable writes in flight, and commit them in order
  as each completes.
- *Measured* **[measured]**: worse on this VM (p50 2.7 ms against 1.0 ms),
  because the virtual disk serialises its flushes.
- *Expect:* gains only where a flush is cheap and the device runs several
  at once. **[analysis]**
- *Measure:* only on a drive with power-loss protection. Defer until one is
  available.

### Tier C: structural bets, settled by a contest

Each of these changes what is stored where. Build none before the
contest in section 3 shows it can beat an LSM that has the tier A fixes.

**C1. An out-of-place B-tree per range group.**
- *What:* pages are written to new places, grouped by expected death time,
  compressed and packed, in zones the size of the SSD's garbage-collection
  unit. A page table maps pages to places.
- *From:* LeanStore 2026, which gives the figures in section 1. Redwood
  (FoundationDB) remaps pages on write in the same way and frees space only
  past the oldest snapshot (`research/foundationdb.md`).
- *Expect:* scans of a B-tree with LSM-like write costs, and no compaction
  stalls. The costs are a page table in memory, garbage collection of its
  own, and a design we would write from scratch. **[analysis]**
- *Changes:* reverses Q-5 (decided in E-0046) and replaces the engine. This
  is the largest item on the list.
- *Measure:*
  - first, Bf-Tree (a buffered B-tree with a Rust crate, already wired into
    the harness) and RocksDB against Zeta in the regime matrix;
  - build a C1 prototype only if a B-tree-like engine wins a regime that
    matters, with at most 2× the bytes written.

**C2. History kept apart, in files grouped by expiry.**
- *What:*
  - the main tree holds current versions only;
  - a version that is replaced is moved, at flush or compaction, to a file
    for the window in which it expires;
  - the file is deleted whole once that window has passed the history
    horizon.

  Reads as of a past time look in the main tree first, then in the history
  files covering that time.
- *From:* the Time-Split B-tree, which moves old versions out at page
  splits (`research/on-disk-structures-2026.md` §7). Redwood frees space by
  the history horizon. A version's expiry is known exactly (the time it was
  replaced plus the 30 s window), so it needs no lifetime estimate.
- *Expect:*
  - compaction stops rewriting old versions;
  - scans skip history without checking it;
  - garbage collection becomes deleting files;
  - the files might also serve the change feed.

  All **[analysis]**.
- *Changes:* the engine format and its MVCC layout. No consensus change.
- *Measure:* the harness with a 30 s history: W3 bytes written per update;
  CPU per 100-record scan with history present.

**C3. Data laid out by the role of its keyspace.**
- *What:* the engine knows which keys are records and which are unique or non-unique index entries (R-DATA-7), so the
  engine can lay each out to suit it, with no setting:
  - primary records: leveled;
  - non-unique index entries, which are written blind and read by scans:
    tiered;
  - keys that only grow, such as time-ordered keys: append-only, moved down
    the levels without rewriting.
- *From:* MyRocks keeps a column family per index, chosen by hand.
  Zeta could derive the choice. **[analysis]**
- *Expect:* fewer bytes written per W2 insert, which also writes two index
  entries. **[analysis]**
- *Changes:* the engine learns each keyspace's role.
- *Measure:* W2 bytes written per insert, and W4.

**C4. Tiered compaction on followers, leveled on leaders.**
- *What:* a follower keeps its runs tiered, which costs fewer bytes
  written. Its new leader compacts them into levels.
- *Caveat:* followers now serve follower-mode reads (commit `e4c8a37`), so
  their reads matter too. C5 would answer that.
- *Measure:* the harness's `rocksdb-universal` against `rocksdb`, already
  wired in: bytes written, reads and scans.

**C5. Tiered runs with a key-to-run map in memory.**
- *What:* runs stay tiered. A compact map from each key's fingerprint to
  the run that holds its newest version keeps a point read at one I/O.
- *From:* Chucky (SIGMOD 2021;
  `research/ssd-and-replicated-storage-2026.md`).
- *Expect:* tiering's write costs with leveling's point reads. The cost is
  a few bytes of memory per key. **[analysis]**
- *Changes:* the engine.
- *Measure:* the harness's get and overwrite at 1 M and 10 M keys; memory
  per key.

**C6. Virtual runs.**
- *What:* a run in the manifest that stands for a key subrange of a file.
  Splitting a range, or importing a snapshot as files, then needs no
  rewrite.
- *From:* Pebble's virtual SSTables and excise.
- *Expect:* fast range moves and snapshots under load. It changes no
  steady-state number. **[analysis]**
- *Changes:* the manifest.
- *Measure:* time and bytes to split, and to move a range.

**C7. Time bounds per block, and columnar blocks.**
- *What:*
  - keep each block's oldest and newest commit time in the index, so scans
    as of a time, and the change feed, skip blocks outside it;
  - mark blocks that hold one committed version per key, so scans skip the
    version checks;
  - store keys and values in columns within a block.
- *From:* Pebble's block property filters and columnar blocks; Postgres's
  visibility map.
- *Expect:* less CPU per scan. **[analysis]**
- *Changes:* the run format.
- *Measure:* CPU per 100-record scan with history present.

### Tier D: needs hardware we do not have

**D1. Lifetime hints for flexible data placement (FDP), and files aligned
to the SSD's garbage-collection unit.**
- *What:* tag writes by lifetime (log, L0, deep runs, blob files) so that an
  FDP drive keeps them apart.
- *From:* CacheLib on FDP measured device write amplification of 1.03
  against 1.3; LeanStore 2026 measured 0.54
  (`research/ssd-and-replicated-storage-2026.md` §1.2).
- *Expect:* device write amplification near 1. **[analysis]**
- *Changes:* the injected file interface only.
- *Measure:* needs an FDP drive.

## 3. How to measure

**The contest** runs in `bench/engines`, in process, on a RAM file system,
so it costs the SSD nothing. Bytes written are counted by the process
(`ENGINE_IO_FIELD=wchar`). Its axes:

- **Engines:**
  - Zeta, before and after the tier A items;
  - RocksDB, leveled and tiered (`rocksdb-universal`);
  - Bf-Tree;
  - fjall.
- **Data against cache:** 0.5×, 5× and 50×. Shrink the cache rather than
  grow the data, so the RAM file system can hold it.
- **Values:** 128 B, 1 KiB and 4 KiB, both random and compressible.
- **Operations:** load, overwrite (uniform and skewed), get, get of absent
  keys, scan of 100, and a mix.
- **Metrics:** operations per second, p99.9, worst stall, bytes written per
  operation, space, and CPU per operation.

**Confirming the finalists:** short runs of Zeta's W1–W7 against Postgres,
with a capped write budget, on a host checked quiet before and after each
run. Raft log latency (B1–B3) needs a drive with power-loss protection.
Until one is available, compare only bytes written.

**Method:** five interleaved runs per configuration. A run counts only if
the host was quiet before and after it. 18 of the 45 runs in this
proposal's log rerun were discarded for that reason.

## 4. Decisions for the owner

1. **Which tier A items to build first.** Recommended: A1 (stalls), A2
   (scans), A3 (blob point reads) and A4 (compression). They aim at the
   measured gaps, need no decided item reversed, and make the contest fair.
2. **Whether to adopt B1 for the log now.** It saves bytes on any drive and
   needs no knob. Its latency gain stays unproven until it runs on a drive
   with power-loss protection.
3. **Whether a raw block volume for the log (B2) is acceptable** in
   deployments.
4. **The bar a structural bet must clear** before its prototype is built.
   Proposed: it beats the improved LSM by 1.5× or more on a metric in
   section 1's table, in a regime that matters, without being worse than
   2× on any other metric.

## 5. Not worth trying, and why

- **Keeping values in the Raft log instead of copying them** (KV-Tandem,
  Tidehunter, WiscKey's journal as the value store). E-0102 measured its
  tail and scan costs. Newer papers report large write gains but either
  weaker scans (KV-Tandem 0.8× single-threaded) or uniform keys only
  (Tidehunter) (`research/on-disk-structures-2026.md`).
- **WipDB and UniKV.** Their hash partitions give up range scans, and their
  figures are unverified.
- **Designs for zoned (ZNS) drives only.** FDP gets most of the benefit
  without a zone allocator.
- **Postgres's full-page writes, doublewrite buffer, fillfactor and
  in-place pruning.** Zeta never writes in place, so it has no torn pages
  to guard against.
- **HOT updates.** Zeta already skips index entries that did not change
  (`update_index_entries` in `db.rs`).
- **RocksDB's hash index inside data blocks, and HyperClockCache as
  written.** Try a sharded clock first (A5).

## Sources

The research notes behind this proposal, all dated 2026-12-21 or extended
then:
- new: `research/postgres.md`, `research/myrocks.md`,
  `research/on-disk-structures-2026.md` and
  `research/ssd-and-replicated-storage-2026.md`;
- with "Source reading" sections added: `research/rocksdb.md`,
  `research/pebble.md`, `research/scylladb-cassandra-storage.md`,
  `research/tigerbeetle-lsm.md`, `research/foundationdb.md`,
  `research/leanstore-umbra.md`, `research/aerospike.md` and
  `research/innodb.md`.

The log measurements are in `bench-results/logwrite-*.jsonl` and in
BENCHMARKS.md, "Raft log write path (2026-12-21)".
