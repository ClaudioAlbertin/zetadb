# Benchmarks

What Zeta does next to other databases and storage engines. Only results that still say something are here. Why things were measured, and what followed from it, is in [EVOLUTION.md](EVOLUTION.md).

The first table compares all databases with today's method (R-PERF-5, E-0306). The results after it are older and were measured in other ways, so compare numbers only within a table.

To measure, run `scripts/bench/run.sh`, or `scripts/test-perf.sh`, which picks what to run ("Benchmarks" in [CLAUDE.md](CLAUDE.md)). Raw rows go to `bench-results/`, which git ignores. Only those of the tables here are kept, added with `git add -f`, and a new table takes the place of the old one along with its rows. Older sections and rows are in the history of git, up to commit 4b0f66c.

## Setup

- Every database runs in a Linux container (OrbStack VM, arm64), limited to **2 CPUs and 2 GiB** per node. The load generator gets 4 CPUs. All nodes share one SSD.
- The workloads are those of SPEC §4.1.
- Every system acknowledges a write **only once it is durable**:
  - Zeta: Raft log fsync;
  - Postgres: `synchronous_commit=on`;
  - Redis: AOF with `appendfsync always`;
  - TiKV: its default synced Raft log, with one store and one replica, or three
    of each, where a write is acknowledged once two have synced it. Its
    placement driver runs beside the stores with 1 CPU and 1 GiB of its own.
  - FoundationDB: a commit is acknowledged only after its transaction log is
    fsynced, which cannot be weakened. One node with a process per core, `single`
    redundancy, `ssd` storage engine, 1 GiB of page cache.
  - ScyllaDB: `commitlog_sync: batch`, so a write is acknowledged once its commit
    log is synced; on three nodes with a quorum of three replicas.
  - MariaDB: InnoDB's redo log flushed on every commit. Galera (on request) acknowledges once
    every node has a commit but only one has it on disk, a weaker promise
    ([research/mariadb.md](research/mariadb.md)).
- **Remote runs** (from 2026-12-22, `scripts/bench/do.sh`): each
  database node on its own DigitalOcean droplet (default 4 shared vCPUs,
  8 GB, local SSD) and the load generator on another of the same size,
  created for a session and deleted after it. Containers there may use
  the whole server but 1 GB (TiKV's first
  store shares its server with the placement driver), so remote numbers are
  not comparable with local ones, and the overlay network between servers
  adds latency of its own. For each target that finishes, the run records
  every server's fsync latency and CPU steal (`bench-results/<time>.servers.ndjson`); steal
  is averaged over a whole target, with starting and loading, so it
  understates bursts. None of the results below are remote.

## All databases (2026-12-30)

A closed loop over 32 connections with 1 or 64 requests in flight on each, so 32 or 2,048 at once. 200,000 records of 1 KiB, 20 s for each workload after 3 s of warm-up, all on one SSD. **One round only,** to spare the disk; Postgres's W1 to W8 are the medians of two rounds of the day before. The setups for small and large values are left out. Zeta's build cut its log at 64 MiB, which was taken back afterwards: it keeps up to 512 MiB for now, and so takes more memory than it did here (E-0343). Thousands of operations per second, with p99 in ms in brackets.

| | W1 | W2 | W3 | W4 | W5 | W7 | W7z | W8 | W9 |
|---|---|---|---|---|---|---|---|---|---|
| **32 at once, 1 node** | | | | | | | | | |
| **Zeta** | 143.0 (0.6) | 27.3 (2.6) | 27.1 (3.0) | 10.5 (5.7) | 41.0 (3.4) | 23.6 (2.8) | 22.9 (4.5) | 16.1 (4.9) | 27.2 (2.3) |
| Postgres 17 | 94.6 (0.9) | 16.7 (4.4) | 8.0 (11) | 10.6 (68) | 33.7 (6.5) | 16.5 (4.1) | 4.8 (102) | 2.5 (148) | 25.4 (68) |
| MariaDB 11.8 | 78.4 (0.9) | 16.1 (5.1) | 11.0 (8.0) | 7.5 (68) | 38.8 (5.0) | 12.2 (6.3) | 18.1 (4.0) | 6.1 (18) | 4.8 (82) |
| Redis 7 | 187.9 (0.4) | 14.0 (8.8) | 12.5 (9.7) | 2.4 (21) | 11.6 (9.9) | 13.2 (9.2) | 3.5 (17) | 2.5 (20) | 8.3 (6.4) |
| TiKV 8.5 | 36.1 (2.1) | 3.6 (16) | 4.1 (15) | 2.6 (56) | 10.0 (19) | 2.7 (18) | 1.1 (330) | 0.4 (982) | 9.7 (22) |
| FoundationDB 7.4 | 30.5 (4.7) | 4.8 (36) | 4.3 (57) | 1.0 (131) | 8.0 (21) | 6.2 (24) | 1.6 (280) | 0.7 (1,071) | 5.3 (32) |
| ScyllaDB | 139.8 (0.6) | 3.2 (66) | 4.6 (46) | 3.1 (15) | 13.6 (29) | 2.0 (106) | 0.4 (1,673) | 0.3 (3,092) | 3.7 (12) |
| **32 at once, 3 nodes** | | | | | | | | | |
| **Zeta** | 140.3 (0.7) | 14.4 (5.3) | 13.8 (5.3) | 12.9 (5.6) | 32.0 (4.1) | 13.0 (6.0) | 13.7 (5.5) | 10.3 (8.0) | 23.0 (3.4) |
| **Zeta, across groups** |  |  |  |  |  | 9.0 (19) | 8.9 (14) | 5.8 (18) |  |
| Postgres 17, quorum | 91.8 (1.0) | 9.2 (8.0) | 3.7 (34) | 11.3 (67) | 17.2 (16) | 8.1 (8.4) | 2.4 (191) | 1.2 (309) | 25.1 (68) |
| TiKV 8.5 | 41.1 (1.9) | 2.0 (25) | 2.1 (21) | 3.4 (53) | 6.3 (27) | 1.9 (23) | 0.6 (668) | 0.2 (2,169) | 11.6 (5.1) |
| ScyllaDB | 81.4 (1.0) | 1.3 (92) | 2.2 (60) | 2.6 (20) | 7.0 (50) | 1.3 (108) | 0.1 (7,786) | 0.1 (10,035) | 2.8 (20) |
| **2,048 at once, 1 node** | | | | | | | | | |
| **Zeta** | 296.3 (35) | 110.9 (53) | 113.2 (51) | 11.5 (222) | 82.0 (69) | 79.2 (73) | 83.3 (69) | 33.2 (104) | 29.8 (145) |
| Postgres 17 | 182.6 (75) | 11.8 (422) | 9.4 (272) | 11.0 (392) | 37.3 (95) | 16.3 (172) | 5.4 (763) | 2.5 (1,516) | 28.8 (206) |
| MariaDB 11.8 | 77.8 (67) | 15.2 (312) | 10.7 (432) | 7.5 (301) | 39.6 (154) | 8.9 (309) | 15.9 (246) | 6.3 (419) | 4.8 (490) |
| Redis 7 | 545.2 (8.1) | 59.4 (47) | 52.7 (71) | 2.1 (1,013) | 28.3 (170) | 113.8 (30) | 114.2 (32) | 59.8 (59) | 7.4 (309) |
| TiKV 8.5 | 43.6 (115) | 7.8 (486) | 8.0 (499) | 2.7 (1,144) | 13.3 (392) | 4.1 (888) | 0.6 (51,315) | failed | 10.5 (439) |
| FoundationDB 7.4 | 59.3 (89) | 16.9 (472) | 10.2 (646) | failed | 14.6 (886) | 20.1 (326) | 1.3 (22,151) | 0.7 (24,691) | 6.0 (757) |
| ScyllaDB | 241.9 (16) | 11.3 (463) | 13.1 (377) | 1.9 (1,593) | 18.1 (728) | 5.7 (754) | failed | failed | 2.3 (1,411) |
| **2,048 at once, 3 nodes** | | | | | | | | | |
| **Zeta** | 275.8 (34) | 85.8 (48) | 82.2 (61) | 21.4 (232) | 73.8 (83) | 69.6 (71) | 71.0 (64) | 28.9 (120) | 61.2 (85) |
| **Zeta, across groups** |  |  |  |  |  | 34.4 (102) | 29.0 (131) | 14.5 (242) |  |
| Postgres 17, quorum | 182.3 (76) | 9.1 (297) | 3.7 (765) | 11.7 (359) | 17.5 (221) | 8.0 (373) | 2.3 (1,746) | 1.2 (3,114) | 29.2 (203) |
| TiKV 8.5 | 47.5 (108) | 7.9 (460) | 7.3 (607) | 3.1 (1,408) | 14.9 (809) | 4.5 (794) | failed | failed | 10.8 (414) |
| ScyllaDB | 240.2 (18) | 7.5 (1,394) | 3.7 (8,913) | 1.7 (1,923) | 15.9 (1,174) | 3.5 (1,580) | failed | failed | 2.2 (1,384) |

- **Failed:** more than one request in a thousand did, so the result does not count. FoundationDB's scans at 2,048 at once all timed out, after which it answered nothing, so W5 and W7 to W9 were measured again from a fresh start. TiKV's store stopped while the tasks of W9 loaded, so W9 was repeated. The others failed on contended records, in W7z and W8, where requests ran out of time or retries.
- **Across groups:** the keyspaces of a transaction lie in three groups, each led by a different node.
- **At 2,048 at once, latency includes waiting in line,** above all for Postgres and MariaDB, which run one request at a time on each connection. So at most 32 of their writes share a sync of the disk, where 2,048 of Zeta's can.
- **Where others are ahead of Zeta:** Redis in reads, and at 2,048 at once in transfers and orders too, each of which is a script on its one main thread. On one node, Postgres scans as fast, though with a higher p99. On three, it does slightly more filtered scans at 32 at once.
- **W7 and W8 are not transactions in ScyllaDB,** which has none across records. It takes their steps one by one, and others can see one half done.
- **W9 is less work for TiKV and FoundationDB,** which do not filter: their client reads only the 10 records that match, picked by index entries that hold the status. The others go through 100.
- **MariaDB hung** in its first run at 2,048 at once, waiting for writes to the disk that never ended, until the virtual machine was restarted. The numbers are of a second run, which was whole.
- **Zeta's W4 and W9 on three nodes were measured again** the same evening, once strong scans ran on every replica (E-0348): medians of three rounds, otherwise measured the same way. The build before the change, taking turns with it, did 10.2 and 22.6 k at 32 at once and 11.3 and 28.5 k at 2,048. W5 holds a few scans and gained too, but keeps its older number here.
- **Noise.** With one round, differences below about 15 % say nothing. Redis's inserts varied between 4 and 14 k at 32 at once.
- **Raw rows:** `bench-results/20261229-200231.jsonl`, `20261229-233440.jsonl`, `20261230-004702.jsonl`, `20261230-011902.jsonl`, `20261230-012302.jsonl`, `20261230-014114.jsonl`, `20261230-014541.jsonl`, `20261230-014711.jsonl`, `20261230-014942.jsonl`, and for W4 and W9 on three nodes `20261230-190353.jsonl`, `20261230-191311.jsonl` and `20261230-195541.jsonl`. In the second, the rows of MariaDB at 2,048 at once are from before it hung.

## Storage engines (2026-12-21)

Zeta's engine alone, in a process of its own, against RocksDB and Pebble v2.1.7 (E-0176, E-0177, E-0178): `scripts/bench-engines-linux.sh`. A Linux container with 4 CPUs and 1 GiB, so that data beyond an engine's cache is read from the SSD, jemalloc, no synced log. Medians of three rounds in turn. Operations per second, with bytes read from the device for each in brackets. "During writes" is measured at each tenth of the overwrite. Raw rows: `bench-results/engines-20261221-linux-fadv.jsonl`.

4 M keys, 128 B values:

| | Zeta | RocksDB | Pebble |
|---|---|---|---|
| load | **1,552 k** | 747 k | 719 k |
| overwrite | **1,464 k** | 699 k | 650 k |
| get, 4 threads, during writes | **535 k** (2.4 KiB) | 307 k (2.5) | 64 k (2.8) |
| scan of 100, during writes | 6 k (89 KiB) | **13 k** (35) | 8 k (62) |
| get, 1 thread | **200 k** (2.0 KiB) | 163 k (1.7) | 122 k (1.8) |
| get, 4 threads | **718 k** | 656 k | 140 k |
| skewed get, 4 threads | **802 k** | 698 k | 146 k |
| get of absent keys | 991 k | **1,014 k** | 122 k |
| scan of 100 | 12 k (44 KiB) | **20 k** (13) | 17 k (43) |
| write amplification | **2.3×** | 2.9× | 4.1× |
| peak memory, MiB | 552 | **476** | 490 |

1 M keys, 1 KiB values:

| | Zeta | RocksDB | Pebble |
|---|---|---|---|
| overwrite | **990 k** | 477 k | 324 k |
| get, 4 threads, during writes | **400 k** (4.1 KiB) | 192 k (6.9) | 45 k (9.0) |
| scan of 100, during writes | **4 k** (262 KiB) | 3 k (402) | 2 k (470) |
| get, 1 thread | **190 k** (3.0 KiB) | 137 k (3.7) | 100 k (4.2) |
| get, 4 threads | **751 k** | 513 k | 131 k |
| skewed get, 4 threads | **1,200 k** | 704 k | 139 k |
| get of absent keys | **3,777 k** | 1,546 k | 107 k |
| scan of 100 | **8 k** (80 KiB) | **8 k** (93) | 6 k (152) |
| write amplification | **1.5×** | 3.5× | 4.1× |

- **Loads of 1 KiB values are left out.** In about a third of the rounds a load stalled writes for 2–4 s, which sets the median. The other rounds loaded at 0.8–0.97 M a second.
- **Since then** the format of blocks has changed (E-0330), which these numbers do not show.

## Raft log write path (2026-12-21)

A prototype outside Zeta (`bench/logwrite`, `scripts/bench-logwrite.sh`): records of 1.2 KB arrive at random at a set rate, each acknowledged once durable. Bytes written to the device for each record, median of 2–3 runs:

| Setup | 2 k records/s | 10 k records/s |
|---|---|---|
| buffered, btrfs | 27.7 KB | 12.3 KB |
| buffered, ext4 | 6.8 KB | 5.3 KB |
| direct, ext4 | 2.8 KB | 1.9 KB |
| direct, raw device | 2.8 KB | 1.9 KB |

The median latency was about 1 ms in every setup, which is what one flush of the VM's disk costs. Too few quiet runs were left to rank their tails: 18 of 45 overlapped other work. Four direct writes in flight made latency worse (p50 2.7 ms), as the virtual disk runs one flush at a time. What follows from it is in [proposals/ssd-storage-directions.md](proposals/ssd-storage-directions.md) (B1–B3).

## What earlier runs showed

- **Requests in flight decide who wins at inserts.** With one for each of 64 clients, every system waits for its commits, and Postgres inserted more than Zeta on 2026-12-18 (24.2 k against 15.4 k). With 16, Zeta did 73.7 k against 25.0 k: each sync then carries more writes, while Postgres was at its CPU limit already (E-0091, E-0095).
- **Records that many transactions want** (W7z, 2026-12-17): Postgres fell from 20.7 k to 4.4 k transfers a second, and Zeta did 26.5 k (E-0076).
- **Checkpoints did not slow Postgres down.** Every 64 MiB of log cost nothing measurable with data that fits in its buffers (2026-12-18).
- **More than four cores gained nothing** for inserts on one node: 116.8 k with 4 CPUs and 117.8 k with 6, at 4,096 requests in flight. The node waited for the log (2026-12-18).
- **Transactions between groups** halved throughput while they took locks, and made transfers between popular accounts about nine times slower (E-0307). Ordering has replaced the locks since. Both are compared, under equal conditions, in E-0325.
- **Point reads got slower between 2026-12-21 and 2026-12-24,** by 22% on one node. The cause is not known (#108).
