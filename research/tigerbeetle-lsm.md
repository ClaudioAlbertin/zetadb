# TigerBeetle's LSM forest: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft, the fsynced Raft log as the only WAL, its own LSM engine, everything under a deterministic simulator). Date: 2026-12-17, extended 2026-12-21.

## Method and confidence

I read, in this pass: TigerBeetle's LSM internals page (https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/lsm.md, also at https://docs.tigerbeetle.com/about/internals/lsm), the header comments of `src/lsm/compaction.zig` and `src/lsm/tree.zig`, `src/constants.zig`, `src/config.zig`, `docs/internals/data_file.md`, `docs/TIGER_STYLE.md`, the changelog (https://raw.githubusercontent.com/tigerbeetle/tigerbeetle/main/CHANGELOG.md, only the first 100,000 of 261,000 characters, so versions older than 0.16.38 are missing), the newsletters of Nov 2024 and Aug 2025, and Jamie Brandon's earlier blog log on TigerBeetle's LSM (https://scattered-thoughts.net/log/0034, undated in my fetch, written when compaction still ran in ticks). I did not read the Zig source beyond the header comments; the page fetcher summarises with a small model, so every number below that comes from a fetched page should be rechecked before it goes into the spec. I could not retrieve the talk "Just In Time LSM Compaction" (P99 CONF) or the IronBeetle episodes; their content reaches me only through newsletter summaries. Items marked **[unverified]** are from memory or secondary summaries. Items marked **[analysis]** are my own reasoning. Nothing was measured by me, and I ran nothing.

Two cautions up front. TigerBeetle is a *specialised* ledger database, not a general key-value store: keys and values inside each tree have fixed sizes, the state machine is deterministic and replicated by Viewstamped Replication (VSR), and it deliberately runs one core. Several of its LSM choices follow from that. Second, the changelog's dates (for example "0.18.0 (2026-11-27)") are what the page shows; I did not cross-check them.

## 0. Summary of the shape

```mermaid
flowchart TD
  CL["clients (batches of up to 8,190 objects#59; 1 MiB message)"] --> VSR["VSR primary: prepare, replicate to backups, commit (op number n)"]
  VSR -->|"WAL = ring of 1024 prepare slots (the replication log, fsynced)"| SM["state machine execute(op n) on ONE thread, no background threads, each commit = one beat"]
  SM --> FOREST
  subgraph FOREST["LSM forest (one per replica, trees grouped into grooves per object type)"]
    MT["mutable table (RAM)"] -->|"swap at bar end"| IT["immutable table (RAM)"]
    IT -->|"flush = part of level-0 compaction"| LV["L0 .. L6 tables (key ranges disjoint within a level + snapshot, growth factor 8)"]
    LV --> TB["a table = 1 index block + sorted value blocks (+ filter blocks)"]
    ML["manifest log: linked list of blocks, compacted every half-bar"]
  end
  FOREST -->|"io_uring, direct I/O"| DF["data file = [superblock x4 copies | WAL ring | grid: array of 512 KiB blocks]"]
  GC["grid cache (default 1 GiB)"] -.-> FOREST
```

The bar and beat clock:

```
 bar  = lsm_compaction_ops beats (32 in production)
 half-bar = 16 beats
 |<------------------------ bar (32 commits) ------------------------>|
 |<------ first half-bar ------>|<------ second half-bar ------------>|
  compact EVEN levels (L0..? see 2.3)   compact ODD levels + flush immutable -> L0
  each beat: do 1/16 of the half-bar's planned work, deterministically
  end of bar: swap mutable and immutable tables
```

## 1. Where the pieces sit

### 1.1 The data file and the grid

- One data file per replica with three zones: a **WAL** (ring buffer of prepares), the **superblock** (four copies; on start the newest one with at least two intact copies is used, because a misdirected read could hide the newest copy), and the **grid**, an array of **512 KiB blocks** that holds every LSM table and manifest block. Source: https://raw.githubusercontent.com/tigerbeetle/tigerbeetle/main/docs/internals/data_file.md and `config.zig` (`block_size` 512 KiB).
- A grid block is identified by a `u64` address plus a `u128` checksum, and **the checksum is stored in the parent** (the manifest entry or index block that references it), not in the block itself. A block written to the wrong place, or a stale but internally valid block, therefore fails verification. Source: data_file.md. This is a Merkle-style chain from the superblock down.
- A **free set** (compressed bitset of unallocated blocks) lives in the grid and is referenced from the superblock. Compactions **reserve** blocks from it for the worst-case output of each half-bar and release the unused remainder at the end (lsm.md, "Free Set reservations"). The grid zone is preallocated; the size limit is capped (`storage_size_limit_max` 64 TiB in the default process config, and a comment says it should not much exceed several TiB).
- The superblock is rewritten only after many blocks accumulate (a checkpoint): "New grid blocks are written to disk as they are allocated" but the superblock update is large and atomic. After a crash the replica restarts from the previous superblock and replays the WAL; determinism reproduces the same state (data_file.md). The checkpoint interval is derived from the journal size: `vsr_checkpoint_ops = journal_slot_count - lsm_compaction_ops - lsm_compaction_ops * ceil(2*pipeline_prepare_queue_max / lsm_compaction_ops)` (constants.zig). With 1024 slots, 32 and a pipeline of 8, that is 1024 - 32 - 32 = 960 ops **[analysis: my arithmetic from the formula and the config values]**.
- **[analysis]** This is structurally Zeta's design: the replicated log is the WAL, and the LSM's durable state is a pointer (superblock) tagged with a log position. TigerBeetle's difference is that the durable tag only advances at checkpoints, every ~960 ops, while Zeta's engine records a tag with each flush. The WAL slot count therefore must cover "ops since last checkpoint plus a bar plus two pipelines" (constants.zig). Zeta's equivalent constraint is that Raft log truncation must not pass the engine's durable tag (and the lag of that tag must be bounded, or the log grows without limit); this is a bound that follows from pacing.

### 1.2 Forest, grooves, trees

- A **forest** is a set of **grooves**; a groove is the object tree plus one LSM tree per secondary index (lsm.md). Each tree has its own mutable and immutable table and its own seven levels but they share the grid, the manifest log, the free set, the cache and the compaction schedule.
- Keys and values within a tree are **fixed-size** types specialised at compile time (the object tree stores 128-byte records; index trees store small composite keys with a tombstone bit). **[unverified from memory: the fixed-size part; the docs I fetched do not state it, but the table-sizing arithmetic in constants.zig — `lsm_table_value_blocks_max = (block_size - header) / 40`, and "62,080 transfers" style examples — assumes it.]** This is what makes "count of values" a usable work unit (section 2.2). Zeta has variable-size keys and values, so its units must be bytes.

## 2. Compaction: the beat and bar machinery

### 2.1 Structure of the tree

- Levels 0 to `lsm_levels - 1` (7), each level up to `lsm_growth_factor` (8) times the table count of the one above; capacity is `growth_factor^(level+1)` tables, asserted to be between 4 and 16 "to limit write amplification" and `lsm_levels` at most 10 "to limit read amplification" (tree.zig). The authors chose 8 over the usual 10 because read amplification is easier to mitigate with caching (constants.zig comment). Source: lsm.md, tree.zig, constants.zig.
- Tables within a level and snapshot have **disjoint key ranges**, so leveled, not tiered. Level 0 is not an overlapping pile of flushed runs: each flush of the immutable table into level 0 is itself a compaction step (the immutable table is the "A" side and the overlapping level-0 tables the "B" side). This keeps level 0 sorted and disjoint (compaction.zig header: "immutable table" as `TableInfoA`). **[analysis: this is the biggest structural difference from RocksDB, whose L0 files overlap and must all be probed; it removes the L0-to-L1 stall class at the price of doing a merge per flush.]**
- The mutable table is sized to hold **one full bar of updates**: `value_count_limit = per-batch value limit * lsm_compaction_ops` (tree.zig). That makes the memtable, and therefore the table size, a compile-time constant (section 2.4).

### 2.2 Beats, bars, half-bars and quotas

- **Beat** = `op % lsm_compaction_ops`, one incremental step; "A compaction tick runs after every commit." **Bar** = `lsm_compaction_ops` beats (32). A bar is split in two **half-bars**: in the first, **even** levels compact; in the second, **odd** levels compact and the immutable table moves into level 0. So at most `ceil(levels/2)` compactions run at once (lsm.md). Source for all of this: lsm.md.
- `half_bar_commence` plans the work: for each level pair (A, B=A+1) pick one table in A (policy: the table that overlaps the **fewest** tables in B, "least overlapping with parent"), plus all overlapping tables in B. If A's table overlaps nothing in B, **move** it by changing its manifest level (no I/O). The **quota** for the half-bar is the total number of input values (A's plus B's). `beat_commence` sets each beat's quota to the smaller of its share and what remains. Source: compaction.zig header.
- **Quotas count input values, not time or bytes read**; they are deterministic, so every replica makes the same progress. Separate counters (`in`, `dropped`, `out`) track what physically happened and may differ between replicas, with `out = in - dropped` (compaction.zig). Manifest changes from a compaction are queued and **applied only at half-bar completion**, in a fixed order, so the visible tree changes at deterministic op numbers.
- **Snapshots as op numbers.** Every table has `snapshot_min`/`snapshot_max`; a compaction started at op X gives its inputs `snapshot_max = Y-1` and its outputs `snapshot_min = Y` with Y = X + half-bar length (lsm.md). So when a compaction's output becomes visible is a function of the op counter. The newer changelog says LSM lookups now use "the actual op number instead of a symbolic snapshot" (0.16.69). Inputs are deleted only when invisible to all live snapshots.
- **Invariant for no stalls**: "at the end of every beat, the mutable table has room for the next beat" (lsm.md). Per-level table limits "may temporarily overflow", for instance when level B is full; the system pays by absorbing the overflow and catching up in later bars. **[analysis: this is the key to why there is no stall. The only thing that can block a write is the mutable table filling up, and it cannot fill up within a bar because it was sized for a bar; the flush of the immutable table is scheduled work inside the same bar. Everything is sized for the worst case up front, so the system is stall-free by construction, at the price of capacity planning.]**
- **Compaction runs on the commit path with no background thread.** The IronBeetle episode title and the 2024 changelog say compaction is "deterministically interleaved with normal execution process" so that "ingress can never outrun compaction" (via the web-search summary of the changelog; I did not read the original line) **[unverified wording]**. The older design (Jamie Brandon's log, 2022-23) ran compaction in fixed "ticks" to fill idle gaps and failed because the number of ticks needed was hard to estimate, the readiness-based interface made tick counts nondeterministic, and work piled up just before the foreground and background tasks synchronised; it was replaced by a completion-based interface in which the commit waits for the beat's I/O. Source: https://scattered-thoughts.net/log/0034.
- **Concurrency inside a beat.** Compaction is an asynchronous pipeline on the same thread (io_uring): reads are queued into four ring buffers (A index: 1; A values: `lsm_compaction_queue_read_max/2`; B index: 2, so the next index prefetches; B values: half the read queue), merging is sequential and CPU work is modelled as a one-slot resource, writes complete in any order (compaction.zig). Production constants: `lsm_compaction_queue_read_max` = `_write_max` = 16, `iops_read_max` 18, `iops_write_max` 17 (constants.zig). A resource pool of blocks (`block_acquire`/`block_release`) bounds memory.
- **Evolution of the scheduler** (changelog, newsletters; these show what was hard):
  - 0.16.51 (Jul 2025): "each tree and level to completion before moving on" rather than interleaving all of them; the Aug 2025 newsletter says this removed suspend-resume cycles that cost context switches, with "up to 20%" better in some scenarios.
  - Nov 2024 newsletter: the scheduler now handles CPU, I/O and memory separately and can run several compactions concurrently; reported about +13% TPS. "Rather than sorting all values at the end of a bar, the database now sorts small chunks within each beat", which lowered P100 latency.
  - 0.16.59 (Sep 2025): LSD radix sort in the mutable table with sorted-run tracking and a k-way merge; benchmark in the changelog: accepted load 414,375 -> 606,258 tx/s, batch p100 115 ms -> 75 ms.
  - 0.17.6 (Jun 2026): "Performs compaction merge incrementally instead of one large merge at the end of a bar, reducing tail latency."
  - 0.16.77: removed I/O stalls at the end of each beat (~4%). 0.17.1: table selection from O(a log b) to O(a+b), "noticeable at 20TB+". 0.18.0: defers coalescing of tiny tables until level 0 is full (less write amplification); compaction reads no longer enter the block cache (~5%). 0.16.73 added write-amplification metrics.
  - Brandon's 2022-23 note: sorting an in-memory buffer at the end of a bar blocked the event loop up to 250 ms. **[analysis]** Even a design built around pacing had its worst stalls in a place nobody paced (sort at bar end). Pacing needs to cover *every* batch-shaped step, not only the merges.

### 2.3 Why even/odd half-bars

Compaction of level A reads A and B and writes B; compaction of B reads B and writes C. Both touching B at the same time would conflict, so levels alternate: in a half-bar all A->B compactions have A even, so B's tables are only inputs of one compaction. The cost is that a level gets a chance to compact once per bar. **[analysis; the docs state the mechanism but not this reasoning.]**

### 2.4 Static memory

- All memory is allocated at startup ("No memory may be dynamically allocated (or freed and reallocated) after initialization") and "put a limit on everything" (TIGER_STYLE.md). For the LSM, this is: grid cache (default 1 GiB; `--cache-grid`), object caches (accounts, transfers) sized to the expected counts, a block pool for compaction (`compaction_block_count_beat_min` is a compile-time minimum), a manifest node pool (`lsm_manifest_memory_size_default` = 8192 nodes of 16 KiB, so 128 MiB; min 1 MiB) and the mutable and immutable tables of every tree (constants.zig). Memory is a function of configuration, never of data size, apart from the manifest pool, which grows with table count and is the reason for the stated ~several-TiB data file limit.
- Operational consequence: the LSM cannot run out of memory or fragment, but the operator must size the cache; the changelog shows continuing work (0.17.9 an experimental `--memory` flag that sizes the caches from assigned memory; 0.18.0 a 128 MiB minimum cache for `--development`).

### 2.5 Manifest log

- A single log shared by all trees and levels records table creation, `snapshot_max` updates, level moves and deletions. Blocks form a linked list (each references the previous; the superblock stores head and tail address and checksum). Updates are flushed incrementally during compaction and fully at checkpoints. The manifest is compacted **every half-bar** by `lsm_manifest_compact_extra_blocks` (1 in production) extra blocks, so that "compaction outpaces production" and the manifest stays bounded and recovery stays fast (lsm.md, constants.zig).
- The in-memory "manifest level" keeps table metadata per level, queryable by snapshot and key range; it is what lookups consult first, then index block, then value block (tree.zig: `lookup_from_levels_cache` uses only cached blocks and returns "possible" if I/O is needed, then `lookup_from_levels_storage` reads index then value blocks level by level).
- Zeta rewrites the whole manifest on each change. That is fine for a few hundred files; with R-STOR-5 (thousands of ranges sharing one engine) and short compaction steps, a manifest change per beat becomes a write of a large file per beat. A log with a periodic snapshot (as RocksDB, and as here) is the standard fix.

### 2.6 Read path and caching

- Lookup: immutable table, mutable table, then each level's candidate tables from the in-memory manifest, using per-table bloom filter blocks and index blocks; a negative result is cacheable as a tombstone (tree.zig). Block cache is a custom set-associative cache (0.16.57 improved it) of grid blocks; a separate "object cache" per tree holds hot objects (accounts at highest priority: about 2 lookups per created transfer) (constants.zig).
- Brandon's note: at scale the filter blocks do not all fit in cache, uniqueness checks on ids cause many serial reads, and compaction evicts useful cache entries. TigerBeetle's later changes (compaction reads bypass the cache; `lookup` from write queues) address it. **[analysis]** A negative-lookup-heavy workload (Zeta's unique-index probes, the W2 pattern) hits the same weakness.
- Value and index blocks are 512 KiB. A point lookup that misses the cache reads a whole value block unless the implementation reads a sub-range **[unverified: I did not find it stated]**; this is workable for TigerBeetle because hot data is in the object cache. It would be a poor fit for Zeta's 4 KiB random-read profile (Zeta's measured strength is point reads). Do not copy the block size.

### 2.7 Scrubbing and repair

- The grid scrubber reads the whole grid in a cycle (`grid_scrubber_cycle_ticks`; the napkin math assumes a 64 TiB file, a 180-day cycle, about 4.32 MiB/s) and repairs bad blocks from other replicas through `get_blocks` requests; repair reads and writes are bounded by `grid_repair_*` constants (constants.zig). Combined with parent-held checksums this is the full R-STOR-1 story. Zeta's R-STOR-1 asks for the same (repair from a replica); TigerBeetle shows the bounded form: reserved I/O slots for repair, a cycle target for scrubbing.

## 3. Why none of this stalls (and what it costs)

- Debt is bounded by construction: per beat, work done = planned quota; per bar, the plan covers every compaction that could be needed for the amount ingested in a bar; the mutable table can never overflow.
- The cost: (a) throughput is capped by the compaction rate and cannot burst. A burst raises per-commit latency uniformly rather than creating one long stall. (b) Everything is provisioned for the worst case: disk space for the full level pyramid, memory for the full block pool. (c) The data model fixes sizes. (d) A single thread bounds CPU: TigerBeetle's page claims it designs for "1 million TPS on a single core" via a maintainer reply in a GitHub issue (https://github.com/tigerbeetle/tigerbeetle/issues/1940, via search summary) **[unverified]**. (e) Compaction work is done at every replica and the data files are deterministically identical (P99 talk summary), which Zeta does not need.

## 4. Benchmarks

Published numbers (all from TigerBeetle or its users; none comparable with Zeta's bench):

| Number | Source | Notes |
|---|---|---|
| accepted load 414,375 -> 606,258 tx/s, batch p100 115 -> 75 ms | changelog 0.16.59 | their own benchmark on unspecified hardware; shows the effect of radix sort, and that p100 for a **batch of 8,190** objects is tens of ms |
| about 988k TPS with only primary indexes | maintainer reply, GitHub issue 1940 (via search snippet) | **[unverified]** vendor; ledger transfers, 128 B objects |
| about 250k writes/s batched vs 105/s unbatched | user report (search snippet) | **[unverified]** |
| p99 748 ms at 5k req/s fixed rate; mean 4,097 TPS; pushed over 100k req/s | SoftwareMill cloud test (https://softwaremill.com/tigetbeetle-vs-postgresql-performance-benchmark-harness-cloud-tests) | third party; client-bound (small requests, not full batches) |
| +13% TPS (scheduler), +20% (complete-before-next), ~4%, ~5%, ~10% (cache bypass) | newsletters, changelog | relative gains of single changes |
| write amplification: not published as a headline figure | the 0.16.73 entry adds a metric | **[unverified]** |

TigerBeetle publishes no "overwrite throughput of the LSM alone" and no stall histogram; its claim is that P100 is predictable, not that it is small. **How Zeta could measure it itself:** TigerBeetle is a Zig binary with no Rust library for the LSM, so it cannot be used as an engine in `bench/engines`. It can only be run as a server (Docker image `ghcr.io/tigerbeetle/tigerbeetle`, `tigerbeetle format` then `tigerbeetle start`; the built-in `tigerbeetle benchmark` command exists **[unverified: flag names]**). Since its API is account/transfer batches, a comparison with a KV store compares different things. The value for Zeta is the *design*, which Zeta should validate by measurement in its own engine: a stall histogram (max, p99.9 of per-apply latency) at a fixed offered rate, using the existing `scripts/bench-engines.sh` harness, before and after pacing.

## 5. What this means for Zeta

### 5.1 Today

E-0052 and E-0054 show Zeta's engine losing on stalls, not on the write itself: median batch 41-45 us (fastest of three engines), worst stall 3.9 s before and 0.5-1.2 s after two workers, against 37 ms for RocksDB and 100-140 ms for fjall. The causes found were a writer flushing memtables itself while the one background thread was inside a long merge, and a writer merging itself with 19 runs. ARCHITECTURE §3.5: merges and flushes run on two `zeta-storage` threads (or at random moments in the simulator); "From 12 runs on, background work merges before it flushes; at 20, writers stall until a merge is done" and backpressure runs before a commit (`make_room`). SPEC §5 says compaction is size-tiered today, and "pacing it deterministically per batch of writes, as in (a), is still to do".

### 5.2 How paced compaction could replace the background threads

The proposal, in the order I would build it **[analysis]**:

**Step 1: make maintenance a function of ingested bytes, not of time.**
- The engine exposes `maintain(budget_bytes) -> Progress`, doing at most `budget_bytes` of merge input (flush counted as input). It already supports running "at random moments" in the simulator, so the interface exists in spirit.
- The apply loop calls it after every applied batch with `budget = c * bytes_applied`, where `c` is the planned input bytes of the current compaction plan divided by the bytes the memtable can still absorb in this "half-bar". So the amount of compaction is proportional to the amount of ingest, deterministic from the op sequence, and independent of wall-clock or thread scheduling. In the simulator the same calls happen at the same logical points.
- Plan at half-bar boundaries: choose the compactions (least-overlap-with-parent per level pair, as TigerBeetle, or Zeta's round-robin), freeze their input sets (Zeta already "claims" input runs), and compute total planned input bytes. This replaces "is any merge worth starting" polling.

**Step 2: define the bar by bytes.**
- TigerBeetle sizes the mutable table for `batch_max * 32` values and fixes the bar at 32 ops. Zeta's batches vary (≤1024 ops / 4 MiB). Instead: the memtable has a fixed byte capacity M; a "bar" is the ingest of M bytes; half-bars at M/2. The pacing invariant is: when the memtable reaches M, all compactions planned for the previous half-bar are complete, so the frozen memtable can be flushed into the tree at once with no wait. Admission control then falls out of the credit rule: if the plan lags, the apply thread does the missing work **itself, bounded to its quota** before applying the next batch (the TigerBeetle choice), or the batch waits a bounded time for the helper thread (step 3).

**Step 3: keep the second core, but make it deterministic.**
- TigerBeetle runs on one core by design; a 2-CPU Zeta node should not leave one idle. A compromise: a storage worker thread executes the *same* quotas, but asynchronously and ahead of need (it pipelines the beat's I/O), and the apply thread only waits at half-bar barriers for the plan to be complete. The simulator runs the worker's steps at injected moments; correctness depends only on the barrier, never on timing. The outcome (set of runs after a half-bar) is a function of the op sequence, which allows a simple model-based test: after op n, the tree shape is X.
- Pure inline (TigerBeetle-like) is the simplest to reason about and should be the first version; the helper thread is an optimisation to be justified by a profile of the apply thread.

**Step 4: what else must be paced** (TigerBeetle's lesson that unpaced batch steps cause the remaining stalls): memtable freeze (`BTreeMap` is already sorted, so no sort at freeze: an advantage over their sort problem); CRC on flush output (E-0054: ~50 of 120 ms in a flush, now hardware CRC per E-0055); manifest rewrite (see 2.5); block-cache eviction bursts; and **level-0 sorted-ness**: if Zeta keeps overlapping L0 runs, a flush is O(1) but reads degrade; TigerBeetle's "flush is a merge into disjoint L0" costs a merge per flush but caps the number of runs at the level count. E-0054 shows scans dropping from 5.3 k/s at 2 runs to 1.5 k/s at 9; disjoint levels would remove that spread.
- **Idle time.** TigerBeetle's compaction advances only with commits. Zeta also needs read-optimising work when idle (to keep scan latency). Drive that from the deterministic tick (the same logical clock Raft uses), with its own small budget: R-LAT-3 requires every background activity to have a bound.

**Effects expected.** Worst write latency bounded at (one quota's work + one apply), set by choosing `c`; not a measurement. Throughput under sustained ingest equals the compaction rate: writers are slowed smoothly instead of stopped. RocksDB's number to beat is 37 ms max (E-0054); a quota of ≈1-2 MiB of merge input per 4 MiB batch is ≈ a few ms at the engine's measured 400-560 MB/s (flush speed from E-0054) **[analysis: not a measurement]**. Paying a bounded 1-3 ms per batch is invisible next to the 1-3.5 ms fsync that dominates Zeta's writes (BENCHMARKS, E-0048).

**Where it differs from TigerBeetle and why that is fine.**
- Zeta replicas need not produce identical files; only the *scheduling* needs to be deterministic for the simulator, and a per-replica plan is allowed to differ between replicas.
- Zeta's units are bytes (variable size), not values.
- Compaction output visibility is tied to the engine's own op counter (`snapshot_min/max` as op numbers). For Zeta MVCC needs HLC timestamps for reads (SPEC R-STOR-4, R-CONS-2), separate from this internal visibility counter; keep them separate.
- Scopes and the manifest: TigerBeetle applies manifest changes only at half-bar completion. Zeta's "claim input runs" already provides atomic installation; install at half-bar end keeps the post-state a pure function of the op history.

## 6. What Zeta should take (ranked)

1. **Byte-credit paced compaction with a half-bar barrier (section 5.2).** Evidence: E-0052/E-0054 stall data; TigerBeetle's design and its changelog. Effect: removes the multi-second stalls (3.9 s -> 0.5-1.2 s so far); target below RocksDB's 37 ms; throughput roughly neutral (the median write is already fastest). Effort: medium-large (a rewrite of the scheduling part of the engine, not of the formats). Format change: **none** (manifest entries unchanged). Needs human approval only if it changes SPEC §5's [DECIDED] wording; it fulfils it. Begin with the inline version, measure, then add the helper thread.
2. **A deterministic, model-testable tree shape** (the post-state after op n is a function of the op history). Effect: simpler simulator tests, reproducible regressions (`ZETA_SEED`), no flaky thread-order bugs. Effort: low once item 1 exists. No format change.
3. **Disjoint L0 (flush as a merge into L0)** or the leveled branch's equivalent. Evidence: TigerBeetle structure; E-0054 shows scan throughput tracks run count. Effect: scans and point reads (fewer probes); cost: more write amplification at flush. Effort: medium. No format change.
4. **Checksums held by the parent, not the block** (grid-style), and a whole-file checksum in the manifest. Evidence: data_file.md (parent-held checksum guards misdirected writes); RocksDB FAST21 corroborates (rocksdb.md section 3). Effect: catches lost/misdirected writes, supports R-STOR-1 repair and snapshot transfer. Effort: low-medium. **Changes the on-disk format: human approval needed.**
5. **Manifest as an append-only log, compacted a bounded amount per beat** (section 2.5). Effect: removes a per-change O(manifest) write; bounded recovery. Effort: low-medium. **On-disk format change: approval needed.**
6. **Reserve-before-use I/O budgets for repair and scrubbing** (`grid_repair_*`, scrubber cycle). Effect: R-STOR-1 repair that cannot starve foreground I/O. Effort: medium, later.
7. **Table selection by "least overlap with parent"** and **table moves without I/O** when no overlap (Zeta has trivial moves already). Effect: lower write amplification for sequential and time-ordered keys. Effort: low.
8. **Cheap observability**: write amplification, table counts, compaction debt as metrics (0.16.73, 0.17.2, 0.17.4 of the changelog). Effort: low; none of it affects formats.

## 7. What Zeta should not take

- **512 KiB blocks**, fixed-size keys and values, comptime-specialised trees: wrong for a general key-value store with 4 KiB random reads.
- **One core, no helper threads**, as a goal: Zeta runs on 2+ CPUs and its reads scale across threads (4-thread get at 405-434 k).
- **Static allocation of all memory** as a hard rule on the first pass: bounded (R-EXEC-2) is enough; make the memtable, the block pool and the cache fixed in size, but do not forbid the allocator.
- **Identical data files across replicas** as a requirement: not needed with Raft and constrains the compaction design.
- **Whole-grid preallocation and the TiB-scale size cap** as a design stance; Zeta shares one engine across thousands of ranges and splits and moves them.
- **Even/odd half-bar alternation** unless profiling shows level conflicts; Zeta's claim-based merge selection may be simpler.
- **Bloom filters sized for a ledger's negative lookups** without measuring Zeta's workloads.

## 8. Verdict on adopting it outright

Not possible and not desirable: there is no embeddable LSM crate (it is Zig inside a replicated state machine; Rust has only a client crate), its keyspace model is fixed-size, and its WAL is its own VSR log, which cannot be swapped for Raft. What is adopted is the **design**: it fits SPEC §5 (a) exactly. Licence: Apache-2.0 **[unverified]**. Its simulator is the VOPR; the idea of "a storage engine that cannot do anything that is not driven by the caller's deterministic loop" is exactly what the simulator requires, and TigerBeetle is the existence proof that a stall-free LSM can be built that way.

## 9. Open questions and what to verify next

- Read the Zig `compaction.zig` body and the P99 talk to confirm the quota formula per beat and how "half_bar_commence" plans when levels are full (the overflow behaviour is the part my sources describe least).
- Confirm table sizing: value block count per table and whether lookups read whole 512 KiB blocks.
- Prototype step 1 on a branch with `maintain(budget)` and compare the stall histogram with `scripts/bench-engines.sh` before changing anything else.
- Decide the credit constant `c` from a write-amplification bound: with growth factor T and L levels, ingesting one byte can require up to about T bytes of merge input per level crossed (T=10, 4 levels gives the 16x of FAST21 Table 3 for RocksDB leveled); `c` must cover the planned worst case or the memtable fills and the writer waits (which is the stall again, now rare and visible).

## 10. Sources

- https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/lsm.md
- https://github.com/tigerbeetle/tigerbeetle/blob/main/src/lsm/compaction.zig and tree.zig (header comments only)
- https://raw.githubusercontent.com/tigerbeetle/tigerbeetle/main/src/constants.zig and src/config.zig
- https://raw.githubusercontent.com/tigerbeetle/tigerbeetle/main/docs/internals/data_file.md
- https://raw.githubusercontent.com/tigerbeetle/tigerbeetle/main/docs/TIGER_STYLE.md
- https://raw.githubusercontent.com/tigerbeetle/tigerbeetle/main/CHANGELOG.md (first 100 k characters)
- https://tigerbeetle.com/newsletters/2024-11-07-october-in-tigerland and https://tigerbeetle.com/newsletters/2025-08-05-july-in-tigerland
- https://scattered-thoughts.net/log/0034 (Jamie Brandon on TigerBeetle's LSM)
- https://docs.tigerbeetle.com/concepts/performance/ (few numbers)
- Zeta: SPEC §5, ARCHITECTURE §3.5, EVOLUTION E-0046, E-0048, E-0052, E-0054, E-0055, BENCHMARKS.md

## Source reading (2026-12-21)

Added 2026-12-21 from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

### TigerBeetle (src/vsr/grid.zig, src/vsr/free_set.zig)

#### 1.1 Checksum held by the parent reference, not the block alone
- **What.** A block is read by `(address, expected_checksum)`. The expected checksum comes from the parent's reference, so a misdirected or stale block fails even when its own header checksum is valid. Results are typed (`invalid_checksum`, `invalid_checksum_body`, `unexpected_checksum`), and bad sector padding is repaired rather than failed.
- **Where.** https://github.com/tigerbeetle/tigerbeetle/blob/main/src/vsr/grid.zig (`read_block_validate`, `ReadBlockResult`).
- **Why.** Silent wrong-block reads are caught at the point of use, not later.
- **Measured.** None in the source.
- **[analysis] for Zeta.** Store the blob checksum in the index entry that points to a blob (value >= 512 B), and the block checksum in the table's index block. A wrong offset then fails loudly instead of returning another key's value. Cost is one hash per read, which is small against an NVMe read.

#### 1.2 Free set reservations, and frees that only take effect after the checkpoint is durable
- **What.** Each job calls `reserve(n)` in deterministic order, then `acquire(reservation)` concurrently, then `forfeit`. `release(address)` never makes a block reusable at once: it goes to `blocks_released` or, if the checkpoint is not yet durable, to a prior-durability map. `mark_checkpoint_durable()` frees them. A shard index (one bit per 4096 blocks) lets `acquire` skip full shards. Encoding is EWAH with trailing zeros dropped, so the encoding does not depend on capacity.
- **Where.** https://github.com/tigerbeetle/tigerbeetle/blob/main/src/vsr/free_set.zig (`FreeSet`, `reserve`, `acquire`, `forfeit`, `release`, `mark_checkpoint_durable`, `encode_chunks`).
- **Why.** The previous checkpoint stays readable after a crash, so recovery can fall back to it. No separate garbage-collection state is needed for that.
- **Measured.** None in the source.
- **[analysis] for Zeta.** This is the cleanest crash-safe rule I have seen for reclaiming SST and blob files: a file replaced by compaction or GC is unlinked only after the manifest that drops it is durable. Zeta's manifest would hold the free set, and reuse would wait for the durable manifest, so a crash cannot leave a live reference to a reused file. The shard index is cheap to add for the blob-file allocator.

#### 1.3 Coalesced reads and bounded I/O queues
- **What.** Reads with the same address and checksum are merged into one in-flight `Read` (`resolves` queue), and the merged read takes the strongest cache policy. Concurrency is capped by `read_iops_max` and `write_iops_max`; excess work waits in `read_pending_queue` and `write_queue`.
- **Where.** grid.zig (`read_block_tick_callback`, `read_block_resolve`, `read_pending_queue`, `write_queue`).
- **Why.** Bounded in-flight I/O keeps tail latency predictable; coalescing removes duplicate reads.
- **Measured.** None in the source.
- **[analysis] for Zeta.** A 100-record scan often lands on the same few blocks, so coalescing those reads helps. A fixed I/O-depth cap per device is also a direct way to hold p99.9 without a fair-share scheduler.

#### 1.4 Scan-resistant block cache with a bypass policy
- **What.** A 16-way set-associative cache keyed by address. Blocks referenced by an ongoing scan are not evicted (`blocks_references`). Each read carries a `CachePolicy`: `cache_bypass`, `cache_lookup_no_admit`, or `cache_lookup_and_admit`.
- **Where.** grid.zig (`SetAssociativeCacheType`, `CachePolicy`, `block_ref`, `block_unref`).
- **Why.** Compaction and scan reads do not push the point-read hot set out of memory.
- **Measured.** None in the source.
- **[analysis] for Zeta.** Compaction and background reads should use `cache_bypass`, and only point reads and short scans should admit. This addresses the p99.9 risk directly, at near-zero cost.

#### 1.5 What is already covered
Static allocation, beats and quotas, the manifest log, and the basic free-set idea are in tigerbeetle-lsm.md. This section adds the reservation protocol, the durability gate, the shard index, and the cache policy.

---
