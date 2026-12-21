# ScyllaDB and Cassandra storage: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft, shared Raft log as the only WAL, own LSM, deterministic simulation). Date: 2026-12-17, extended 2026-12-21.

Builds on `research/rocksdb.md` (leveled, universal and FIFO compaction, write stalls, SST format) and `research/pebble.md` (L0 sublevels, pacing). This note covers what is different here: tiered and hybrid compaction (ICS, UCS), backlog-driven control, the shard-per-core I/O stack, the commitlog, and Cassandra 5's trie formats.

## Method and confidence

Read through a fetcher that summarises with a small model, so exact figures need checking against the originals before the spec relies on them:

- ScyllaDB compaction strategy docs: https://docs.scylladb.com/manual/stable/architecture/compaction/compaction-strategies.html
- ScyllaDB, "Scylla leverages control theory" (compaction controller): https://www.scylladb.com/2018/06/12/scylla-leverages-control-theory/
- ScyllaDB, "Scylla's new I/O scheduler" (2021): https://www.scylladb.com/2021/04/06/scyllas-new-io-scheduler/ ; and "I/O scheduler part 3" (2018): https://www.scylladb.com/2018/04/19/scylla-i-o-scheduler-3/
- ScyllaDB, "Incremental Compaction 2.0" (SAG): https://www.scylladb.com/2021/04/28/incremental-compaction-2-0-a-revolutionary-space-and-write-optimized-compaction-strategy ; plus search summaries of the 2020 ICS blog and slides.
- ScyllaDB shard-per-core page: https://www.scylladb.com/product/technology/shard-per-core-architecture/ ; commit log design wiki: https://github.com/scylladb/scylladb/wiki/Commit-log (an early design note, possibly out of date).
- Cassandra UCS docs: https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/ucs.html
- Cassandra 5.0 trie memtables and BTI: https://cassandra.apache.org/_/blog/Apache-Cassandra-5.0-Features-Trie-Memtables-and-Trie-Indexed-SSTables.html and search summaries of CEP-19, CEP-25 and the ApacheCon 2022 slides by Branimir Lambov.
- ScyllaDB benchmark pages (vendor): https://www.scylladb.com/2021/08/24/scylladb-vs-cassandra-performance-results/ and search summaries.

I did not read ScyllaDB or Cassandra source code. I could not fetch the original ICS 2020 blog (404), the SSTable format post (404) or the Cassandra BTI format spec, so the file-format section leans on memory. Marked **[unverified]** (memory or secondary) and **[analysis]** (my reasoning). Nothing was measured by me, and the benchmarks are vendor-run.

## 0. Overview

```mermaid
flowchart TD
  REQ["CQL/Thrift request"] --> CO["coordinator"]
  CO -->|"replica shard (ScyllaDB: one shard per core, no sharing)"| RS["per shard"]
  RS --> CL["commitlog segment (batch or periodic fsync, default periodic 10 s)"]
  RS --> MEM["memtable (Scylla: row cache + memtable#59; Cassandra 5: trie memtable, off-heap)"]
  MEM -->|"flush (memtable flush controller paces by dirty memory)"| SS["SSTable set, per table: Data + index + filter + statistics + checksums"]
  SS --> COMP["compaction strategy: STCS / LCS / TWCS / ICS (Scylla) / UCS (Cassandra 5), compaction controller: shares of CPU and I/O = f(backlog)"]
  COMP --> SIO["Seastar I/O scheduler: per-shard queues, io classes (commitlog, query, compaction), global capacity rovers shared by shards, bounded concurrency from Little's law"]
```

Both systems are wide-column stores whose replicas do not use consensus for writes (tunable consistency, hinted handoff, repair; LWT uses Paxos in Cassandra and Raft-based consensus in recent Scylla). What matters for Zeta is the storage layer, which has to keep write throughput high with the same compaction constraints as any LSM, but decides things very differently from RocksDB.

## 1. Compaction strategies and their amplification

### 1.1 Size-tiered (STCS) and ScyllaDB's incremental variant (ICS)

- STCS: merge several SSTables of similar size into one. Low write amplification (each byte rewritten about once per tier, `log` of data over memtable size, with a fan-in of 4), high read amplification (a key may be in many tables), and **space amplification up to 2x or more**: a major compaction needs free space equal to its inputs, and overwritten or deleted data lingers until its tier merges. ScyllaDB says temporary space for STCS is about 2x the data (vendor docs and slides).
- ICS (ScyllaDB Enterprise 2019, now the default; STCS is an alias): SSTables are broken into **sorted runs of fixed-size fragments** (1 GB each by default). A compaction of runs reads fragments incrementally, and each input fragment is deleted as soon as the output has consumed it. Temporary space is capped at about **2 x the fragment size per shard** instead of 2 x the data. A 2020 post estimated an average 2 GB overhead per compaction job at default size (via search summary, vendor). A talk reports a 500 GB write-overwrite-major-compaction test where STCS peaks at 2x and ICS shows no visible peak (slide claim, vendor).
- ICS keeps STCS's write amplification, so it does not cure steady-state space amplification from overwrites. ICS 2.0 adds a **Space Amplification Goal (SAG)**: the largest tier behaves like an LCS level (no redundant data inside it), smaller tiers stay tiered, and a "cross-tier" compaction merges the second-largest tier into the largest when the ratio of their sizes exceeds the goal (SAG 1.5 means merge when the second tier is half the largest). Documented guidance: start at 1.75, lower by 0.25 steps, not below 1.25; a goal, not a bound; lower goals cost write amplification. No numbers published in the post (vendor). Source: the ICS 2.0 post.
- ScyllaDB's own table of what to use (docs): ICS default; LCS (160 MB tables, one table per level hit per read, up to ~10% wasted space, about 2x the write I/O, needs about 10x the small SSTable size as temporary space) for read-heavy workloads with many updates; TWCS (size-tiered within time windows, never merges across windows) for time series with one TTL; STCS deprecated.

### 1.2 Unified Compaction Strategy (UCS, Cassandra 5.0)

Source: the UCS docs.

- One parameter, the **scaling parameter W**, selects the read/write trade-off: W < 0 is leveled (fanout `f = 2 - W`, so L10 is W = -8 and emulates LCS), W > 0 is tiered (`f = 2 + W`, so T4 is W = 2 and emulates STCS), W = 0 is balanced. Default **T4**. It can be set per level and changed at any time with only the compactions needed to adapt.
- Levels are defined by the logarithm of SSTable **density** (size divided by the share of the token space it covers), base `f`. Compaction triggers when a level has `t` overlapping SSTables: `t = 2` for leveled, `t = f` for tiered.
- **Sharding**: SSTables are split at token-range boundaries into shards (base shard count 4, growing in powers of two with density), so each compaction works on one shard and many can run in parallel. Target SSTable size 1 GiB, minimum 100 MiB, `sstable_growth` 0.333 to limit the SSTable count (and per-table memory) on huge nodes.
- Overlap sets are merged transitively (default `TRANSITIVE`) and the strategy prefers the bucket with the highest overlap, lowest level first. Unlike LCS, compactions in one level do not block other levels.
- Concurrency: `concurrent_compactors`; a major compaction runs one job per base shard. Space overhead during compaction is not described on the page.

**[analysis]** UCS is the cleanest statement of the design space: leveled and tiered are two settings of one policy, shards make compaction units small and parallel, and the setting can change online. For Zeta this suggests (a) fixed key-range shards inside an engine (aligned to the hash partitions Zeta already has) so no compaction job is larger than one shard; (b) per-level fan-in as a runtime parameter chosen by the engine from observed read/write ratio, not a user knob.

### 1.3 Amplification summary

| Strategy | Write amp | Read amp | Space amp | Notes |
|---|---|---|---|---|
| STCS | low (about one rewrite per tier) | high | 2x+ (temporary and overwrite) | ScyllaDB: deprecated |
| ICS | same as STCS | same | peak temporary space bounded to ~2 fragments per shard; steady overwrite space unchanged | SAG trades write amp for space |
| LCS (Scylla/Cassandra) | high (~2x ICS in Scylla docs) | one table per level | ~10% | many small files |
| TWCS | low | low within windows | low for TTL data | no overwrites or explicit deletes |
| UCS | W-dependent | W-dependent | W-dependent | online switch |

Compare rocksdb.md 4.3 (FAST21: write amplification 16 / 4.8 / 2.1 and space overhead 9.8% / 94.4% for leveled/universal) for the same trade measured on RocksDB.

## 2. Backlog-driven compaction control (Scylla)

Source: "Scylla leverages control theory" (2018).

- **Backlog** is defined as the work remaining to bring a table to zero read and space amplification. Writes add backlog; compaction removes it. Compaction **shares** (a weight for the CPU and I/O schedulers) are set **proportional to the backlog**: the larger the backlog, the more resources compaction gets and the less foreground work gets, until an equilibrium. It is a proportional controller (the post does not describe a PID).
- Each strategy has its own backlog model. For STCS, backlog depends on how many tier steps each SSTable still has to climb, estimated with a base-4 logarithm: `B = sum_i S_i * log4(total / S_i)`, minus bytes already compacted.
- The same release shipped a **memtable flush controller** that sets flush shares from dirty memory (details not in the post).
- Experiment in the post: 1 kB writes at maximum throughput, CPU-bound, compaction CPU settles about 15%. When ingestion doubled (55 to 110 MB/s) the backlog grew, shares rose, and a new equilibrium was reached; p95, p99 and p99.9 stayed bounded and changed smoothly. No hardware or exact latencies given (vendor).
- No hand-tuned compaction rate, no write stall thresholds; the foreground slows only through shares (and eventually through memory backpressure) **[unverified: memory backpressure details]**.

**[analysis]** This is the strongest idea in the group for Zeta's zero-config and tail-latency goals. RocksDB gives knobs (slowdown/stop triggers, rate limiter); Pebble gives thresholds and debt targets; Scylla gives a continuous controller whose only input is a work estimate. The limitation: proportional control reaches an equilibrium where foreground and compaction both run, so p99 depends on the I/O scheduler keeping compaction from hurting reads (section 4). In a single-threaded deterministic simulator the controller is a pure function of (backlog, time), which is easily testable.

## 3. Shard-per-core as it affects the storage layer

Source: Scylla shard-per-core page (marketing level), plus the I/O scheduler posts.

- Each core ("shard") owns a slice of the key space, with its own memtables, SSTables, cache, network queues and I/O and CPU schedulers; shards share nothing and communicate by explicit message passing (Seastar). So there are no locks, no cache-line bouncing, and compaction, flush and reads of one shard never block another.
- A node therefore has N independent LSM trees (N = cores), each with its own compaction controller. Seastar polls its own I/O queue; the thread-per-core model is also deterministic in structure (cooperative tasks, a task quota of 0.5 ms), which is why Seastar can be run under a simulator-like harness **[unverified]**.
- Cost: hot keys cannot be spread over cores; a request that lands on the wrong core is forwarded (cross-shard hop), which Scylla avoids with shard-aware drivers.

**[analysis]** Zeta is Multi-Raft with a shared log and a single node-level engine; its hash-partitioned ranges are the natural analogue of shards. The lesson is the **share-nothing LSM per range group** (or per core group): bounded compaction work per instance, no global lock, independent controllers. A cost to watch is the per-instance fixed memory and file count with R-STOR-5 (thousands of replicas per node), which is why Scylla uses one shard per core, not per partition. A single engine with logical shards (UCS-style) keeps the file count bounded.

## 4. I/O scheduling

Sources: I/O scheduler posts (2018, 2021).

- Requests are tagged with a **priority class** (commitlog writes, compaction reads and writes, query reads). Goal: maximise disk bandwidth while keeping latency low for latency-sensitive work (queries need low single-digit ms) and letting compaction, streaming and decommission absorb slack.
- 2021 design: shards share an **IO group** per NUMA node, which tracks total disk capacity; a shard claims capacity before dispatch and waits if none is free. Head and tail "rovers", advanced with atomic increments, form a sliding window much like TCP congestion control, with fairness between shards. Previous designs had some shards act as I/O coordinators for others (cross-shard latency, static partitioning).
- Concurrency is not hand-tuned: it comes from **Little's law** (concurrency = latency x throughput) over the task quota; with a 0.5 ms quota and 1M IOPS, about 500 requests (with a 1.5 factor); example: a 95k IOPS SSD allows about 70 concurrent 4 kB requests; at 512 MB/s about 3 concurrent 128 kB requests; whichever limit is hit first applies. `iotune` measures the disk once at install and writes bandwidth and IOPS limits **[unverified: not in the pages I read]**.
- Measured (2018 post, vendor): 4 kB reads at parallelism 1 alongside 128 kB writes at high parallelism: read latency average 8 ms to 1 ms, p99 12 ms to 6 ms, p99.9 15 ms to 7 ms, while write throughput stayed at about 515 MB/s. This is exactly the problem of compaction writes starving foreground reads, solved by limiting disk queue depth rather than by throttling the writer.

**[analysis]** Bounding **the disk queue depth** to what the device needs for bandwidth (and no more) is why reads stay fast beside compaction writes: a deep queue creates the queueing latency. Zeta's injected I/O interface can implement an I/O scheduler with classes (Raft log fsync > foreground read > flush > compaction) and a depth limit derived from measured device latency and bandwidth. This is the lever with the largest expected effect on p99 and costs no format change. The simulator can model the device with a latency curve.

## 5. Commitlog

- ScyllaDB: one commitlog per shard (design wiki: one per reactor), segments of bounded size, positions as (segment id, offset); two sync modes: **batch** (a write waits for the sync covering its position; window 2 ms in the sample config) and **periodic** (default; acknowledge immediately and sync every 10 s). Each segment tracks the highest position per table; on memtable flush it is reported back and the segment is recycled or deleted when all tables are clean. Source: commit log wiki and config summary.
- Cassandra: same model; in periodic mode there is a window of acknowledged but non-durable writes if several replicas crash within the sync period; hence replication is the durability.
- **Zeta contrast**: Zeta's acknowledgement is after an fsync on a majority (RPO 0), and the Raft log is the commitlog; the engine tags state with the applied index. Both Scylla and Cassandra's default is not durable on single-node crash, so their commitlog is tuned for throughput; their batch mode is closest to Zeta's group commit. The per-table "highest position" bookkeeping is the same idea as the engine's durable tag, kept per table; Zeta's single tag is simpler.

## 6. SSTable formats

Mostly from memory; the format posts were not retrievable. **[unverified]** unless noted.

- Classic ("BIG") SSTable components: `Data.db` (rows in partition order, compressed in chunks with a `CompressionInfo.db` offset map, per-chunk CRC `CRC.db` and a whole-file `Digest.crc32`), `Index.db` (partition key to data offset), `Summary.db` (sampled index held in memory), `Filter.db` (bloom), `Statistics.db` (min/max timestamps, tombstone histograms, level, repairedAt), `TOC.txt`. Memory cost: summary + bloom + (key cache) per SSTable, which is why the SSTable count is bounded.
- **BTI (Cassandra 5.0, CEP-25)**: the partition index becomes an on-disk **trie of key prefixes** (`Partitions.db`) with a per-partition row index (`Rows.db`) also trie-based, laid out in pages that match disk granularity. It removes the need for an in-memory index summary or key cache, handles very wide partitions, and is "typically around to 2x better" at locating data than the previous index (Apache blog; developer claim, garbled in my fetch). The Data file format is unchanged, so streaming to older nodes still works, but BTI files cannot be read by older versions. Source: Apache blog, search summaries of CEP-25.
- **Trie memtable (CEP-19)**: memtable organised as an in-memory trie, partly off-heap: "up to 30% more data for the same memory allocation" and, in a microbenchmark against a skiplist, 2.5x faster single-threaded insertion and 25-35% more data in the same heap for 10 M entries (ApacheCon 2022 slides by Lambov, microbenchmark, developer-run).

**[analysis]** The idea worth taking is not tries as such but **prefix-compressed keys in memory structures and a page-aligned on-disk index that does not need to be resident**. Zeta keeps the whole block index and bloom in memory (rocksdb.md 2.3); BTI-style or RocksDB-style two-level indexes both solve the memory growth at scale, and a trie also shrinks keys. Not needed at today's data size.

## 7. Benchmarks

All vendor-run, all against Cassandra:

| Claim | Source | Setup | Caveat |
|---|---|---|---|
| ScyllaDB 4.4 vs Cassandra 4.0: 2x-5x throughput on the same 3-node cluster; Cassandra P99 80% to 2,200% higher | https://www.scylladb.com/2021/08/24/scylladb-vs-cassandra-performance-results/ | same hardware, mixed workloads | Scylla's own test |
| 4 ScyllaDB nodes vs 40 Cassandra nodes: 33% more throughput at P99 under 10 ms | search summary of The New Stack / ScyllaDB 2022 | AWS i3.metal vs i3.4xlarge | Cassandra can win at low load |
| ScyllaDB compaction finishes 32x faster | ScyllaDB benchmarks page | vendor | not reproducible from the text |
| Compaction in Scylla "has a much smaller effect on latency" | InfoWorld review of Scylla 2.2 (third party) | qualitative | old version |
| Trie memtable / BTI | Apache blog, ApacheCon slides | microbenchmark | developer-run |

No neutral benchmark of current versions found. Mark Callaghan's RocksDB-style benchmark scripts do not cover these systems.

**How Zeta could benchmark them.** These are servers, not libraries; the storage engines cannot be benchmarked in isolation. Run `scylladb/scylla` and `cassandra:5` Docker images (Linux), single node with replication factor 1, 2 CPUs and 2 GiB (Scylla needs `--smp 2 --memory 2G --overprovisioned 1` and preferably `--developer-mode 1` in containers **[unverified]**), `cassandra-stress` or `scylla-bench` for 1 M keys of 1 KiB, a table with `compression = {}` off, `commitlog_sync: batch` (window 2 ms) on both for a durability comparable to Zeta's fsync, CL=ONE or LOCAL_QUORUM, and Cassandra with a small JVM heap (`-Xmx`) plus off-heap trie memtable. Compare per-node, because they replicate differently from Zeta. Expect Cassandra to be dominated by JVM GC at tail. There is no Rust binding for the engines; a Rust CQL client (`scylla` crate, Apache-2.0 or MIT **[unverified]**) can drive either server.

## 8. What Zeta should take (ranked)

1. **Bounded disk queue depth and I/O classes in the injected I/O layer**, with priority Raft fsync > foreground reads > flush > compaction, and depth derived from device latency and bandwidth (Little's law). Evidence: Scylla scheduler posts (read p99 12 ms to 6 ms and p99.9 15 ms to 7 ms with unchanged write throughput, vendor microbenchmark). Effect: tail latency of reads and the log fsync beside compaction, likely the largest win for the "worst write latency 44-80 ms" figure. Effort: medium. Format: none. Simulator: the scheduler is deterministic logic; the simulated disk needs a queueing latency model.
2. **A backlog-proportional compaction controller (shares or I/O budget = f(backlog))** replacing fixed thresholds. Evidence: control theory post. Effect: smooth tail latency, fewer stalls, zero config. Effort: medium (define backlog for leveled: bytes over target per level, weighted by fan-in). Format: none. Combine with Pebble's debt (pebble.md section 4).
3. **Key-range shards inside the engine as the unit of compaction** (UCS idea): bounded job sizes, parallelism and incremental compaction. Evidence: UCS docs. Effect: tail latency, space (temporary space bounded to shard size, ICS-like). Effort: medium-high. Format: probably none if shards are just compaction groupings with output cut at shard boundaries.
4. **Incremental deletion of compaction inputs / fragment-granular compaction** (ICS): output tables cut at a fixed fragment size and each input fragment released as soon as it is consumed, so temporary space is about two fragments, not the whole job. Evidence: ICS blog and slides (vendor). Effect: space, matters on bounded volumes (rocksdb.md 4.3 warns about doubling). Effort: medium. Format: none; the manifest must allow partial installs (atomic group) per fragment.
5. **A space-amplification goal as the single knob the engine tunes itself** (SAG): compaction fan-in per level chosen to meet a space bound, with write amplification the price. Evidence: ICS 2.0 post. Effect: space predictability. Effort: medium. Format: none.
6. **Online-adjustable fan-in** (UCS scaling parameter) selected from the observed read and write mix. Evidence: UCS docs. Effect: workload fit without restart. Effort: medium. Format: none.
7. **Memtable flush paced by dirty memory** (flush controller) rather than a fixed threshold. Evidence: Scylla 2.2 note; Pebble flush pacing. Effort: low. Format: none.
8. Later: a page-aligned, partly resident index (BTI idea) when memory per run limits scale; changes the format.

## 9. What Zeta should not take

- **Periodic commitlog sync and ack before fsync**, which exist because Scylla and Cassandra do not use consensus on the write path; Zeta is RPO 0.
- **STCS-style space doubling**, **TWCS** (time series only) and **LCS** as defined here (many small files, no concurrency across a level).
- **Thread-per-core with shared-nothing message passing** for the whole system: a rewrite of Zeta's threading model for gains that matter at many cores; the simulator already gives the determinism benefit. Revisit with a measurement at 16+ cores.
- **The JVM-era features** (off-heap tuning, GC flags).
- **Tunable consistency, hints, read repair**: contradict Zeta's consensus model.
- **User-facing compaction strategy choice**; both projects confess it is the hardest thing to operate, and UCS exists to hide it.

## 10. Verdict on adopting ScyllaDB or Cassandra storage outright

Not applicable as a library: both are servers (C++/Seastar and Java). Their storage engines cannot be linked into Zeta, are tied to their own replication and commitlog, and Seastar's runtime owns I/O, time and threads, so the Zeta simulator could not drive them. Licenses: Cassandra Apache-2.0; ScyllaDB moved from AGPL to a source-available license in 2024-2025 **[unverified]**. Use them as design references and as competitors in BENCHMARKS.md, not as components.

## 11. Open questions

1. Read the ICS and UCS source or the CEP-26 design to extract the exact backlog formulas, and the shard-per-core I/O scheduler source (`reactor`, `io_queue`) for the share weights between classes.
2. Find a neutral benchmark of Cassandra 5 UCS vs Scylla ICS; there is none in my sources.
3. Verify the 2024-2025 ScyllaDB license change before listing it.

## Source reading (2026-12-21)

Added 2026-12-21 from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

Date: 2026-12-21. Research only; no repository was cloned or built.

### Method and scope

- Sources were read as raw files from raw.githubusercontent.com (master branches) and the GitHub tree API. Paths below are relative to the repo root (`seastar/` or `scylladb/`).
- Not repeated here (already in `research/scylladb.md` and `research/scylladb-cassandra-storage.md`): I/O classes, backlog controller, ICS/UCS, tablets.
- Measured numbers are scarce in the fetched material. Where a number appears, its source is given. Anything not seen in a fetched page is marked **[unverified]**. Reasoning for Zeta is marked **[analysis]**.
- The ScyllaDB I/O scheduler blog (2021) was fetched directly: https://www.scylladb.com/2021/04/06/scyllas-new-io-scheduler/

---

### 1. Seastar I/O

**S1. Device model from measurement (iotune).** Seastar does not assume device speed. `apps/iotune/iotune.cc` measures read/write bandwidth and IOPS by sweeping I/O depth and buffer size, takes the best IOPS and accepts buffer sizes within 5% of that maximum (around L729-751). A halving search finds the *saturation length*, the smallest request size that reaches bandwidth saturation (L668-690). Results go to `disk_params` keys `read_bandwidth`, `read_iops`, `write_*`, `read_saturation_length` (`include/seastar/core/disk_params.hh`, `src/core/disk_params.cc` L44-51).
- Why: the scheduler's capacity model needs real device numbers.
- Measured effect: none in the fetched files.
- [analysis] Zeta must not add a config knob (CLAUDE.md, zero-config). Run an equivalent short probe at startup or on first open and cache the result in the data dir. The probe must go through the injected I/O interface so the simulator can supply fixed numbers.

**S2. One linear cost unit for the device.** A request's cost is `weight/req_rate + blocks/blocks_rate` (`internal::request_tokens`, `src/core/io_queue.cc` L1488-1506). Reads are the base (128 units); a write's multiplier is `read_rate/write_rate`, so writes are priced relative to reads (`io_queue.hh` L127-136). The throttle formula is `Bw/Bw_max + Br/Br_max + Ow/Ow_max + Or/Or_max <= K` (`io_throttler` comment in `include/seastar/core/io_queue.hh`, around L240-265). IOPS and bandwidth are one budget, not two.
- [analysis] Zeta's device budget can be one number: cost(op) = a + b·bytes, with a and b set from S1 and fsync cost counted separately. This replaces separate read and write caps.

**S3. Token bucket whose burst equals the latency goal.** The bucket accumulates tokens for `latency_goal` (default about 1.5× the task quota, about 0.75 ms; `disk_params.hh` `latency_goal_opt`; `io_queue.hh` L284-290). Refill rate is K ≤ 1. Queue depth therefore follows from device rate × latency goal instead of a hand-set concurrency.
- [analysis] Zeta's concurrency limit for reads and blob I/O can be `rate × latency_goal` and needs no tuning. The 2021 blog gives the same Little's-law argument (`scyllas-new-io-scheduler`, section "Consider a 1GB/s disk").

**S4. Virtual-time fair queue between classes.** Each class keeps `_accumulated += cost / shares`. The next dispatch comes from the class with the smallest accumulated value. A class that wakes from idle is lifted to `last_accumulated − forgiving_factor/shares`, so it cannot monopolise the device after a pause (`src/core/fair_queue.cc` L116-147 for `push_from_idle`, L295-311 for `pop_front`). Requests have a minimum cost of 1 so that huge shares cannot make a class free (L305-309).
- [analysis] Zeta classes: Raft log fsync (needs a guaranteed share, not just a weight), foreground blob and point reads, memtable flush, compaction, blob GC. The idle catch-up bound is the part to copy, because it stops a background burst from starving reads.

**S5. Flow-ratio backpressure.** An EMA of `dispatched/completed` detects when the device returns fewer completions than it was given. Above 1.1, capacity is cut (`src/core/io_queue.cc` L1160-1167 and L1511-1518; threshold in `io_queue.hh` L152).
- [analysis] Zeta can detect a saturated device without knowing its rate, which helps when the cost model from S1 is stale. Add this as a second signal.

**S6. Stall detector.** A request slower than the stall threshold doubles the threshold. Each completion lowers it by 1 ms down to a floor (`io_queue.cc` L1169-1185). Logs the slow request with queue depth.
- [analysis] Cheap observability for R-LAT tails. Use it to name the stalled class in the log.

**S7. Per-shard queues need shared capacity (the 2021 lesson).** Original design: each shard capped at 1/N of the device, which made each request tiny. The blog's math: 1 GB/s, 32 shards, 0.5 ms tick gives 16 KB requests, while the disk needs 128 KB for full throughput (blog, section "Consider a 1GB/s disk"). Later design: an `io_group` shared by shards, with `io_throttler` borrowing and lending capacity (`io_queue.hh` L205-215 for the comment, L217-260 for the class).
- Measured effect: the blog reports more uniform 4 KB latencies and lets one shard use the whole device; no numeric before/after in the fetched text.
- [analysis] Directly relevant to Zeta's thread-per-core design (SPEC R-EXEC-1): a single device budget shared by cores through atomics is needed from the start. Per-core budgets alone repeat the old mistake.

**S8. io_uring backend and polling.** Seastar's `reactor_backend.cc` uses `IORING_SETUP_SQPOLL` (L2135, L2149). Proxy shards attach to a master ring with `IORING_SETUP_ATTACH_WQ`, so a group shares one kernel submission thread and worker pool (L2135). `doc/reactor_backend_asymmetric_uring.md` moves kernel work to dedicated worker cores. The doc says this is unlikely to help I/O-bound work, because many shards queue on one worker core (doc, intro).
- [analysis] For Zeta: share one ring per group of cores, not one per core. SQPOLL burns a core, so use it only if profiling shows submission syscalls matter. Benchmark before adopting.

**S9. Separate DMA alignments for read, write and overwrite.** Seastar keeps four alignments: memory, disk read, disk write, disk overwrite (`src/core/file.cc` L102, L154-157). Since Linux 6.1 the memory alignment can be as small as 4 B (L102). Reads align the front and back and read into an aligned buffer (`dma_read_bulk`, L651-656).
- [analysis] Zeta should query and store the four values per file at open. Overwrites into pre-allocated space need their own (possibly smaller) alignment, which is the basis of C1.

**S10. Append size hint and doubling truncate.** A `sloppy_size_hint` pre-extends the file on first append. After that, truncation doubles the size (`speculative_size = align_up(2 * committed, ...)`, `file.cc` L829, L915-940). Metadata updates on append are therefore rare.
- [analysis] Zeta's Raft log should extend in large steps, and the step should be counted in the background budget.

---

### 2. Commitlog

**C1. Pre-allocate, zero-fill, then O_DSYNC-overwrite.** When the commitlog uses `O_DSYNC`, it creates each segment at full size, zero-fills it in 128 KB writes in the background, syncs metadata once, reopens with `O_DSYNC` and uses the *overwrite* alignment. Hot-path writes therefore touch only allocated blocks and need no metadata commit (`db/commitlog/commitlog.cc` L2560-2650; the comment at L2620-2623 explains why recycled files must keep their old alignment).
- Measured effect: none in fetched text.
- [analysis] This is the right shape for Zeta's single fsynced Raft log: fdatasync on overwritten blocks should cost less than on extending writes. The zero-fill is background work and needs a budget (R-LAT-3). Measure with the perf tier before claiming a gain.

**C2. Recycle segments, and tag every 4 KB block.** Retired segments are renamed to a `Recycled-` name and reused (`_recycled_segments`, `commitlog.cc` L2678-2694, L3264-3320). Format v3 closes each block with a CRC over the block and the segment id (`docs/dev/commitlog-file-format.md`, "Version 3"). A block with a good CRC and a wrong id means "not yet written" or "stale from recycling". A bad CRC means corruption.
- [analysis] Zeta's Raft log can recycle the same way. Recovery needs the per-block id check, otherwise stale tails replay. This changes the on-disk format, which is pre-approved before first release (CLAUDE.md), but log it in EVOLUTION.md and keep it in its own commit.

**C3. Reserve pool that grows only under the disk cap.** A replenisher keeps `max_reserve_segments` ready files. The reserve count grows when it runs empty and total disk stays under the limit (`commitlog.cc` L2185-2199, L2724-2728). An allocation that waits for the disk limit gets a recycled file first (L3445).
- [analysis] Avoids allocation stalls at segment roll, which is a tail-latency event. Keep the reserve bounded (CLAUDE.md "bounded everything").

**C4. Batch mode groups writes behind one sync.** `batch_cycle` waits for earlier pending writes, then writes all buffered entries once. A waiter whose position is already covered returns without writing (`commitlog.cc` L1395-1420).
- [analysis] Zeta's Raft log already batches per Raft ready. Check that the batching also applies to fsync calls queued while one is in flight, not only to entries in the same batch.

**C5. Fragmented entries (format v4).** A large entry can span segments and reuses alignment slack (`commitlog-file-format.md`, "Version 4"). [analysis] Low priority for Zeta: Raft entries are already bounded by the max proposal size.

---

### 3. SSTable index

**I1. Trie of shortest unique prefixes (BTI).** The partition index is a trie whose keys are cut to the shortest prefix that still identifies one leaf. The writer's comment gives the example (`sstables/trie/bti_partition_index_writer.cc` L24-43). Each leaf payload holds the data position and one hash byte from the key (L121-127, L152+). A mismatched hash byte rules out a key without a Data.db read.
- Measured effect: none in fetched text. Cassandra 5 BTI claims are from memory **[unverified]** (see `research/scylladb-cassandra-storage.md`).
- [analysis] Zeta's block index can use shortest separators in a trie. The hash byte is a free negative filter on the index page, so a miss may skip the data block. Compare its size with the bloom filter it may replace before adopting it.

**I2. Page-aligned index with per-page CRC.** BTI pages are 4096 B and nodes never cross a page boundary (`sstables/trie/bti_index.hh` L47-57, L57 `BTI_PAGE_SIZE`). Each page ends with a footer that has a CRC32 over the page (`sstables/trie/bti_page_footer.hh` L11-24). The node writer picks the representation that serialises smallest, given the child positions (`bti_node_sink.cc` L65-68).
- [analysis] A point lookup then reads one index page per trie level, and pages can be cached whole. Zeta's block index should use the same 4 KB rule and a per-page CRC so that corruption is found at the page that holds it. Changing the page size is a format break, as the doc says, so fix it before the first release.

**I3. Index page cache in the allocator, with single loader.** `partition_index_cache` (`sstables/partition_index_cache.hh` L25-30) stores index pages in LSA. Callers hold a weak-referenced `entry_ptr` (L85-100). Entries with no live pointer sit in an LRU and can be evicted. Concurrent misses on one page share one load.
- [analysis] Zeta's index cache should be a bounded LRU keyed by (run, page) with single-flight loading, not a per-run structure resident for the run's lifetime.

**I4. Promoted index with auto-scaling block size.** Promoted-index blocks double in size once a partition has many of them (`sstables/mx/writer.cc` L1085-1110, `desired_block_size *= 2`, counted by `on_promoted_index_auto_scale`). A big partition's index therefore stays bounded.
- [analysis] Zeta can cap index entries per large value or per long range. Useful for scans of 100 records, since the number of index blocks read follows the block size.

**I5. Sharding metadata and stable identifiers in each table.** Each SSTable records the sorted token ranges it contains (`sharding_metadata`, `docs/dev/sstable-scylla-format.md` L114-131). The file has a stable `sstable_identifier` that differs from the generation, which can change when the table moves between shards or nodes (L60-72, L249).
- [analysis] Zeta's runs should store their key range in metadata, so a range split or move can pick files without reading data. Keep the stable id separate from the location id.

---

### 4. Row cache and LSA (log-structured allocator)

**R1. Log-structured memory with compaction of sparse segments.** Memory comes in 128 KiB segments. Allocation bumps a pointer. Freeing marks a hole. When memory is short, the sparsest segments are compacted: live objects are copied out with their migrators and the segment is freed (`docs/dev/lsa.md` L70-95, L244-262, L549-563). A segment is a compaction candidate only if at least 15% is free. Copy cost per byte gained is `U/(1-U)`: 1.5 at 60% utilisation, 5.7 at 85%, 9 at 90% (L553-563). Objects are capped at 10% of a segment (L122, L531).
- Measured effect: none in fetched text beyond the cost table.
- [analysis] Zeta's memtable could be a log-structured arena with copy-compaction. That gives exact memory accounting, no fragmentation, and no allocation on the hot path (R-EXEC-2). Compaction must be paced, and the U/(1−U) curve sets the threshold. Objects that move mean no raw references across a reclaim point, which is a rule Rust's borrow checker can enforce more easily than C++ can.

**R2. Memtable flush by region merge, not copy.** When a memtable is flushed into the cache, `region::merge` moves its segments into the cache region. No objects are copied, and references stay valid (`docs/dev/lsa.md` L747-760, `replica/memtable.cc` L205-216).
- [analysis] If Zeta's memtable and its hot-read cache use the same arena type, promotion of flushed data is a pointer operation.

**R3. Flushed bytes count as reclaimable dirty memory.** A flush reader adds each flushed record's bytes to a counter of memory that compaction will free (`replica/memtable.cc` L542-580, flush_memory_accounter). Writers are throttled by memory that is actually freed, not by a fixed threshold.
- [analysis] Ties the write rate to flush progress. Zeta's write backpressure can use the same measure.

**R4. Row cache with continuity.** Cache entries are "complete" or "continuous" ranges, so a miss inside a continuous range is known to be absent and needs no I/O. Eviction is per row, from one LRU per database (`docs/dev/row_cache.md`, all sections; `db/row_cache.cc`).
- [analysis] Zeta's read path could mark key ranges as fully known after a scan or a compaction. A point read that misses inside such a range returns without touching the runs. Novel for an LSM with Bloom filters, so mark as an experiment.

**R5. Allocating sections retry, with reserves.** Code that may evict is wrapped in an allocating section that can be retried. Reserves are held for critical allocations (`docs/dev/lsa.md` L975-1120, L1118 `hold_reserve`).
- [analysis] Zeta's equivalent is a bounded pool with a reserve that background work cannot touch. Keep it simple.

---

### 5. Compression, checksums, large partitions

**K1. Per-chunk framing with a fixed maximum frame.** SSTable compression uses fixed uncompressed chunks. Each stored chunk has a variable-length frame header, with the maximum frame size derived from the chunk length (`sstables/compress.cc` L88-120). Offsets map logical positions to chunks (`CompressionInfo.db`, `docs/dev/sstable-scylla-format.md`).
- [analysis] Zeta's blob files can use the same scheme: a fixed uncompressed chunk, a bounded frame, and an offset table. A point read decompresses one chunk.

**K2. CRC32 with combine.** Checksums use libdeflate CRC32 (`sstables/checksum_utils.hh` L75-89, `crc32_utils`), with a combine function for splitting work. The code notes that `crc32_combine` is slow and does not prefer it (L72).
- [analysis] Use a CRC32 with hardware support per block (CRC32C where available), and do not combine partial CRCs on the hot path.

**K3. Shared compression dictionaries.** A dictionary is trained on samples and stored per table, then written into `CompressionInfo.db` (`docs/dev/sstable-compression-dicts.md`). Samples are drawn uniformly from the chunk offsets, keeping only chunks that have room for a full sample (`sstables/compress.cc` L551-560, L947-951).
- Measured effect: none in fetched text.
- [analysis] For blob files of values ≥512 B, a per-table dictionary may compress well. Measure the gain on Zeta's own values before adding a format field. A dictionary is a format change, so it needs the pre-release approval path.

**K4. Large-data thresholds with top-N records.** Partition, row, cell and collection thresholds count and record outliers (`db/large_data_handler.cc` L96-160; `docs/dev/sstable-scylla-format.md` `large_data_stats` and `large_data_records`, L181-250). Each SSTable stores the largest values and their keys.
- [analysis] Cheap observability for "large partition" problems. Zeta can keep the same counters per run and expose them in stats.

---

### 6. Shard-per-core layout and cross-shard cost

**H1. Each shard owns its runs.** Each shard's tables live in that shard's files. Migration gives an SSTable a new generation (see I5). Seastar CPU scheduling groups set CPU shares per work type, with default shares of 1000 for each group (`docs/dev/isolation.md` L10-30).
- [analysis] Zeta's per-core runs keep compaction and flush local to a core, with no locks. The cost is that a hot range is capped by one core, which the tablet design in `research/scylladb.md` handles at a higher level.

**H2. Reader concurrency semaphore for p99.9.** Each read takes a permit. It is admitted only when a count slot and 128 KiB of memory are free, and no read is `need_cpu` (`docs/dev/reader-concurrency-semaphore.md`, "Admission", L32-47). Inactive readers are evicted only when that unblocks admission (L48-56). Above a serialize limit (2× memory by default), only one read ("blessed") may take more memory. Above a kill limit, allocation fails (L57-69). Shared memory can be borrowed from a group pool with the limits raised by the borrowed amount (L70-75).
- Measured effect: none in fetched text.
- [analysis] **Strongest fit for Zeta's p99.9 goal.** Admit reads by memory and count, serialise instead of thrashing when memory overshoots, and kill only at a hard limit. Fold it into the injected I/O interface so the simulator can test admission order.

**H3. Logstor: a log-structured key-value engine in ScyllaDB (new).** `docs/dev/logstor.md` (2025-2026 design) describes an alternative engine for key-value tables. Its parts map closely to Zeta's blob files and point reads:
- Primary index: entirely in memory, one B-tree per table ordered by token. An entry holds the token and a 128-bit XXH3 hash of the key with a per-process random seed. The seed is never stored, and recovery recomputes hashes from the stored keys. A read checks the key in the record, so a collision is an error, not a wrong value (logstor.md "Primary Index").
- Segments: 128 KiB, grouped in 32 MB files that are pre-zeroed. Chunks are 4 KiB aligned. A write buffer ring batches writes; only the chunk write touches disk (logstor.md "Architecture", "Data Flow").
- Separator: mixed segments are split by compaction group, so tablet moves copy only one group's records (logstor.md "Segment Manager").
- Compaction: candidates are segments below a utilisation threshold. The threshold is a linear function of free space: 1 at the floor, a configured value at the anchor, a minimum at the ceiling. A job runs next to another only if it reclaims at least 75% of the best per-byte gain (logstor.md "Automatic compaction", items 1-5). CPU shares rise as free space falls.
- Admission: a shard rejects writes that add live bytes above 90% of usable capacity, but still admits deletes and overwrites that shrink the data (logstor.md "Space Level").
- Measured effect: the doc has no numbers; it points to `perf_logstor` and `perf-simple-query --logstor` (logstor.md "Measuring Performance").
- [analysis] Three ideas to take: (a) the compaction threshold as a function of free space, which replaces fixed thresholds; (b) admission that still lets space-freeing writes through; (c) the 75%-of-best gain gate, which bounds compaction jobs. The trade-off to examine: logstor keeps every key in RAM, which costs memory per key. Zeta's LSM keeps only block indexes and filters. Choose by measured key count per node, not by taste.

---

### 7. What Zeta should take (ranked)

1. **H2 reader admission by memory and count, with serialise-then-kill limits.** Direct p99.9 protection. Low format cost.
2. **S2+S3+S4 one device cost model with a latency-goal bucket and virtual-time classes**, shared across cores (S7). Needs a Raft-log class with a guaranteed share.
3. **C1 pre-zeroed, O_DSYNC-overwrite Raft log segments, plus C2 recycling with per-block CRC and id.** Shapes the fsync path. Format change, pre-approved, in its own commit.
4. **H3 logstor compaction threshold as a function of free space, and admission that frees space.** Fits paced background work and bounded compaction.
5. **I1-I2 index as a 4 KB-page trie with a hash byte and per-page CRC.** Cuts point-read I/O. Compare index size with the current bloom filter first.
6. **R1-R2 log-structured memtable arena with region merge into the cache.** Only if memtable allocation shows up in profiles; the design is simple but changes the memory layer.
7. **K3 dictionary compression for blob files**, measured on Zeta's own value sizes first.
8. Not taken: SQPOLL and asymmetric io_uring (S8) until a profile shows the submission path, and continuity-based negative cache (R4) until an experiment shows a miss-heavy workload.

### Open items

- No measured numbers for the I/O scheduler, commitlog recycling or LSA appear in the fetched files. The 2018 and 2021 numbers in `research/scylladb.md` were not re-checked here.
- Not read: `sstables/index_reader.hh` (partition read path I/O count per point read), `db/row_cache.cc` population policy in detail, Seastar `smp` cross-shard message costs (**[unverified]** that it is cheap, from the 2021 blog's "unavoidable latency tax").
- Logstor is recent. Its doc describes internals but gives no benchmark, and it is not clear it is production-ready.
