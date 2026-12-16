# Speedb: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (Raft log as the only WAL, own LSM, deterministic simulation). Date: 2026-12-17.

Builds on `research/rocksdb.md`, which has the RocksDB write stall machinery (section 5) this note compares with.

## Method and confidence

Sources read (via a fetcher that summarises with a small model):

- Mark Callaghan, "Speedb vs RocksDB on a large server", Small Datum, 2024-12-26: https://smalldatum.blogspot.com/2024/12/ (the only independent measurement I found; I read the summary, not the gists with percentiles).
- Speedb repository page: https://github.com/speedb-io/speedb (README feature list, license, activity).
- Search summaries of Speedb's own documentation pages: Dynamic Delayed Writes https://speedb.gitbook.io/enhancements/dynamic-delayed-writes ; Global Delayed Write https://speedb.gitbook.io/speedb-features/global-delayed-write ; Sorted Hash Memtable https://speedb.gitbook.io/speedb-features/sorted-hash-memtable ; Paired Bloom Filter https://speedb.gitbook.io/speedb-features/paired-bloom-filter .
- Press coverage of the Redis acquisition: https://redis.io/press/redis-acquires-speedb-to-supercharge-end-to-end-application-performance-at-lower-cost/ and TechCrunch, 2024-03-21.

The Speedb docs host `docs.speedb.io` redirected me to an unrelated domain (`agora-2.org`) while the `speedb.gitbook.io` addresses redirect to `docs.speedb.io`. I did not follow it. That suggests the documentation domain lapsed and was taken over, which is itself a signal of the project's state. I could not read the Speedb pages directly, so everything about their mechanisms comes from search-result summaries and is **[unverified]** in detail. I did not read the source. **[analysis]** marks my reasoning. Nothing was measured by me.

## 0. What Speedb is and its status

Speedb (Israel; open-sourced November 2022, Apache-2.0) is a RocksDB derivative sold as a "100% RocksDB compatible, drop-in" engine, with a commercial enterprise edition. It was not a GitHub fork: it started as a clone on GitLab (project discussion #271). Features listed in its README: sorted hash memtable, improved delayed write mechanism, paired bloom filter, runtime-changeable options, management of many databases (a global write buffer manager across DBs). The latest version I saw mentioned is 2.8.0 on RocksDB 8.6.7 (DeepWiki summary, possibly stale), so it is **a year or more behind RocksDB 9.x**.

Status: **Redis acquired Speedb on 2024-03-21** (Speedb had been the storage engine of Redis Enterprise auto-tiering since Redis 7.2; first integrated product expected with Redis 8; the Redis CEO said they would not sell a storage engine long term). I found no sign that Speedb's changes were merged into RocksDB, and I found no evidence of releases after 2024 **[unverified: could not see the release list; the repo page showed none]**. Treat Speedb as effectively a vendor-internal engine now.

```
 RocksDB 8.6.7 base  (Speedb 2.8.0)
   + sorted hash memtable   (hash table of buckets -> sorted vectors built in the background)
   + dynamic / global delayed write   (replace RocksDB's stall/slow controller with a rate that follows pressure)
   + paired bloom filter    (claimed ~30% less memory at same false positive rate)
   + runtime option changes, shared write buffer manager across DBs and column families
```

## 1. What it changed

### 1.1 Write stall control ("dynamic delayed writes", "global delayed write")

- Problem it targets: RocksDB's slowdown/stop triggers (rocksdb.md section 5) produce bursts of stalls: writes run at full speed, hit a trigger, stop, resume. Speedb replaces the fixed delay rate with a rate that is recalculated and **lowered linearly as the column family approaches its slowdown limits** (`use_dynamic_delay`, Speedb 2.2.0 per its docs), and from 2.4.0 a **global** delay that coordinates the write buffer manager and all column families, so a shared memory budget slows everyone smoothly rather than stalling one family hard. Source: Speedb docs, via search summary.
- Vendor claim: with `level0_slowdown_writes_trigger=8` and a 256 MB write buffer, a db_bench run was "more stable by 30%" and showed no stalls where plain RocksDB showed many (Speedb docs, vendor).
- A GitHub issue (#786) ties serious stalls to this mechanism: huge (40 GB) L0-to-L1 compactions caused them, and the workaround was to turn off `level_compaction_dynamic_level_bytes` **[unverified: issue text seen only via search summary]**. A smooth delay does not fix a single compaction job that is too large (compare Pebble's thin compactions, pebble.md section 3).

### 1.2 Sorted hash memtable

- A hash table (default 1 M buckets, each bucket up to 10 K keys per vector) with vectors sorted in the background by a worker, to give O(1) inserts and fast point reads and keep seeks reasonable. Construction is expensive (about 8 MB), so a standby memtable is prepared in the background. Built for read-while-writing and seek workloads. Source: Speedb docs, via search summary. No numbers retrieved.
- Contrast with Zeta: a `BTreeMap` memtable already gives sorted order and cheap seeks. The hash approach helps concurrent writers, which Zeta does not have (single apply thread).

### 1.3 Paired bloom filter

- Claims 30% less memory than RocksDB's cache-local bloom at the same false-positive rate (Speedb 2.1.0, docs), arguing that RocksDB's cache-local filter has a worse false-positive rate at high bits-per-key. Vendor claim, no independent benchmark found. RocksDB later made its own changes (Ribbon, new Bloom implementation in format_version 5; see rocksdb.md 2.2).
- **[analysis]** Zeta's bloom is a plain 10 bits/key filter in memory. The relevant fact is that a block-local (cache-line) bloom trades false-positive rate for speed, and the rate at 10 bits/key is about 1% for a classic filter but noticeably higher for a 512-bit cache-local one (about 1.5-2% **[unverified: from memory of the RocksDB bloom analysis]**). A check of Zeta's own filter against its theoretical rate is cheap.

### 1.4 Operations

Runtime option changes and sharing one write buffer manager across DBs (Speedb's `ManagedDBs`/global WBM); equivalent to RocksDB's `WriteBufferManager` (rocksdb.md 5.5). Useful for the "many engines per node" case (R-STOR-5) but Zeta has one engine per node.

## 2. Benchmarks

Independent (the only one): Callaghan, Dec 2024.

- Hardware: Hetzner ax162-s, AMD EPYC 9454P (48 cores, SMT off), 128 GB RAM, two NVMe in software RAID 1, ext4, Ubuntu 22.04. db_bench scripts, 40 threads, 2 MB `compaction_readahead_size`, hyper-clock block cache. Workloads: cached (100 M KV pairs), IO-bound buffered (2 B pairs), IO-bound O_DIRECT (2 B pairs). Versions: Speedb (dynamic delay off and on, "udd0/udd1"), RocksDB 7.3.2 up to 9.9.3.
- Results: similar average throughput in cached and O_DIRECT workloads; RocksDB faster at `fillseq`; on buffered IO-bound overwrite Speedb is faster than RocksDB 8.6 and later (a RocksDB regression caused by readahead limits, issue 12038, partly fixed in 9.9: e.g. RocksDB 8.5.4 277,795 QPS vs 9.9.3 227,068 on update 1).
- **Write stalls**: percentage of time writes stalled on overwrite: Speedb at most 9%, modern RocksDB at least 20% (9.9.3: 25.9%, 22% after a local hack; 8.5.4: 9.0%). Stall events (db_bench total delays): 2,560 vs 12,870 (IO-bound buffered), 27 vs 974 (O_DIRECT). Speedb has less throughput variance on write-heavy tests (judged from charts). Max latency (pmax) at most 57 ms for everything except RocksDB 7.3. p99 values are in gists that I did not read; the author calls the buffered-overwrite differences "less obvious".
- Vendor claims (Speedb): 30% more stable throughput in the global delayed write test; 30% less filter memory. No hardware given in the text I could read.

**Reading.** Speedb's value was real but narrow: fewer and shorter stall events at equal average throughput. It does not show a better p99 in the independent data I could read. RocksDB's own stall code has also moved on since 8.6.

**How Zeta could benchmark it.** Speedb is C++ built from `speedb-io/speedb`; it exposes the RocksDB C API, so it can be reached via a RocksDB-sys-style binding: `rust-rocksdb`/`librocksdb-sys` builds the RocksDB source with `cc` and clang/cmake, and I do not know of a maintained Speedb crate **[unverified; I did not find one in the searches]**. Practical route: build `db_bench` from the Speedb repository in a Linux container (cmake, g++) and run the same Callaghan scripts as for RocksDB. For a fair comparison with Zeta: WAL off (or `manual_wal_flush`, since Raft logs durability), compression off, `use_direct_io_for_flush_and_compaction` matched to Zeta's I/O mode, block cache and write buffer matched, one compaction thread (`max_background_jobs=2`) for the 2 CPU limit, and compare with `use_dynamic_delay` on and off, plus RocksDB 9.x as the baseline.

## 3. What Zeta should take (ranked)

1. **Measure and report "percentage of time writes are stalled" and the count of stall events as first-class metrics** (Callaghan's metrics), in the benchmark harness and the simulator. Evidence: his Dec 2024 post (20% vs 9%). Effect: makes tail-latency regressions visible beyond p99; zero risk. Effort: low. Format: none.
2. **Smooth the stall curve**: the delay on writers grows continuously with pressure (L0 depth, pending compaction bytes, dirty memory), reaching zero throughput only at a hard bound, instead of stop/go. Evidence: Speedb dynamic delay, RocksDB's own computed delay (rocksdb.md 5.2) and Scylla's share controller (scylladb-cassandra-storage.md 2). Apply it at the Raft proposal layer, not inside the engine. Effort: low-medium. Format: none. Risk: Speedb's own issue 786 shows smooth delay does not cure one oversized compaction; pair with flush splitting and small jobs (pebble.md 3).
3. **A global memory budget across memtables, block cache and filters**, as already proposed (rocksdb.md item 8). Speedb's shared WBM confirms the need once there are many engines or ranges. Effort: medium. Format: none.
4. **Compare Zeta's bloom false-positive rate with theory** (Speedb's paired filter claim). Effort: very low. Format: none.

## 4. What Zeta should not take

- **The sorted hash memtable**: designed for multi-writer concurrency and seek-while-writing; Zeta's single apply thread and BTreeMap do not need it, and it has a large fixed cost (about 8 MB per memtable).
- **Paired bloom filter**, until a measurement shows Zeta's filter is a real cost; vendor claim only.
- **Dependence on the project**: after the 2024 acquisition by Redis, a base of RocksDB 8.6, a lapsed documentation domain and no visible merge into RocksDB make it a poor foundation.
- **Runtime option changes**: Zeta wants zero knobs.

## 5. Verdict on adopting Speedb outright

No. It is C++ (a gated new dependency and a build toolchain with clang/cmake), its I/O, time and threads are RocksDB's own `Env` (pluggable at the file system level, but threads and clocks leak through, so it cannot run under the deterministic simulator, R-EXEC-3), it has its own WAL, it is behind current RocksDB, and the independent benchmark shows no throughput gain over RocksDB (fewer stalls only). If a RocksDB-family engine were ever needed as a fallback, current RocksDB is the better choice for maturity and Rust bindings. The same blockers apply to RocksDB (see rocksdb.md section 11). License (Apache-2.0) is not a barrier.

## 6. Open questions

1. Fetch Speedb's documentation from a trustworthy mirror (the gitbook source in the repo) to replace the **[unverified]** details in section 1.
2. Read the percentile gists from Callaghan's post to learn whether Speedb's p99 and p99.9 are better, not only its stall time.
3. Confirm whether any of Speedb's changes were upstreamed, and the date of its last release.
