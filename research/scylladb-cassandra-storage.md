# ScyllaDB and Cassandra storage: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft, shared Raft log as the only WAL, own LSM, deterministic simulation). Date: 2026-12-17.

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

```
 CQL/Thrift request -> coordinator -> replica shard (ScyllaDB: one shard per core, no sharing)
                                         |
   per shard:  commitlog segment (batch or periodic fsync, default periodic 10 s) 
               memtable (Scylla: row cache + memtable; Cassandra 5: trie memtable, off-heap)
                    | flush (memtable flush controller paces by dirty memory)
                    v
               SSTable set, per table:  Data + index + filter + statistics + checksums
                    |  compaction strategy: STCS / LCS / TWCS / ICS (Scylla) / UCS (Cassandra 5)
                    |  compaction controller: shares of CPU and I/O  =  f(backlog)
                    v
               Seastar I/O scheduler: per-shard queues, io classes (commitlog, query, compaction),
               global capacity "rovers" shared by shards, bounded concurrency from Little's law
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
