# Benchmarks

What Zeta does next to other databases and storage engines. Only results that still say something are here. Why things were measured, and what followed from it, is in [EVOLUTION.md](EVOLUTION.md).

**Only Zeta and Postgres have been compared with today's method** (R-PERF-5, E-0306, E-0332): two rounds of 20 s for each workload. The other databases are to come (#62). The results after the first table are older and were measured in other ways, so compare numbers only within a table.

To measure, run `scripts/bench/run.sh`, or `scripts/test-perf.sh`, which picks what to run ("Benchmarks" in [CLAUDE.md](CLAUDE.md)). Raw rows go to `bench-results/`, which git ignores. Only those of the tables here are kept, added with `git add -f`, and a new table takes the place of the old one along with its rows. Older sections and rows are in the history of git, up to commit 4b0f66c.

## Setup

- Every database runs in a Linux container (OrbStack VM, arm64), limited to **2 CPUs and 2 GiB** per node. The load generator gets 4 CPUs. All nodes share one SSD.
- The workloads are those of SPEC §4.1.
- Every system acknowledges a write **only once it is durable**:
  - Zeta: Raft log fsync;
  - Postgres: `synchronous_commit=on`;
  - Redis: AOF with `appendfsync always`;
  - SQLite (removed on 2026-12-26, E-0306): WAL with `synchronous=FULL`;
  - TiKV: its default synced Raft log. Up to 2026-12-26 its placement driver
    was left at three replicas by mistake (#166). The one store could hold
    only one, so each record had one copy. Now the script sets one, and
    `tikv3` runs three stores with three replicas, where a write is
    acknowledged once two have synced it. The
    placement driver runs beside the stores with 1 CPU and 1 GiB of its own.
  - FoundationDB: a commit is acknowledged only after its transaction log is
    fsynced. This is the only mode it has; there is no setting to weaken it.
    One node, `single` redundancy (one node holds no replica), `ssd` storage
    engine, 1 GiB of page cache. The results below are of one `fdbserver`
    process and a client with one network thread, which held it back: each
    uses at most one core. The script now runs a process per core and as many
    network threads as the load generator has cores, not measured yet.
  - MariaDB (from 2026-12-21): InnoDB's redo log flushed on every commit
    (MyRocks ran beside it until E-0195). Galera (on request) acknowledges once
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

## Zeta and Postgres (2026-12-29)

A closed loop over 32 connections with 1 or 64 requests in flight on each, so 32 or 2,048 at once. 200,000 records of 1 KiB, medians of two rounds of 20 s after 3 s of warm-up, all on one SSD. The setups for small and large values are left out. Thousands of operations per second, with p99 in ms in brackets. No request failed.

| | W1 | W2 | W3 | W4 | W5 | W7 | W8 |
|---|---|---|---|---|---|---|---|
| **32 at once** | | | | | | | |
| **Zeta, 1 node** | 147.6 (0.6) | 25.4 (3.7) | 27.0 (2.7) | 10.3 (5.5) | 41.2 (3.2) | 20.0 (3.3) † | 14.1 (4.8) † |
| Postgres 17, 1 node | 94.6 (0.9) | 16.7 (4.4) | 8.0 (11) | 10.6 (68) | 33.7 (6.5) | 16.5 (4.1) | 2.5 (148) |
| **Zeta, 3 nodes** † | 143.8 (0.7) | 12.5 (6.9) | 12.5 (5.9) | 10.6 (5.5) | 28.4 (5.6) | 11.5 (9.2) | 9.7 (7.0) |
| **Zeta, 3 nodes, across groups** † | | | | | | 10.0 (9.5) | 6.5 (17) |
| Postgres 17, quorum of 3 | 91.8 (1.0) | 9.2 (8.0) | 3.7 (34) | 11.3 (67) | 17.2 (16) | 8.1 (8.4) | 1.2 (309) |
| **2,048 at once** | | | | | | | |
| **Zeta, 1 node** | 309.5 (30) | 109.8 (51) | 101.2 (61) | 12.1 (202) | 80.8 (81) | 79.9 (71) † | 33.1 (113) † |
| Postgres 17, 1 node | 182.6 (75) | 11.8 (422) | 9.4 (272) | 11.0 (392) | 37.3 (95) | 16.3 (172) | 2.5 (1,516) |
| **Zeta, 3 nodes** † | 321.1 (28) | 87.6 (52) | 80.8 (94) | 11.9 (468) | 67.2 (115) | 65.1 (80) | 27.7 (149) |
| **Zeta, 3 nodes, across groups** † | | | | | | 36.3 (106) | 15.0 (300) |
| Postgres 17, quorum of 3 | 182.3 (76) | 9.1 (297) | 3.7 (765) | 11.7 (359) | 17.5 (221) | 8.0 (373) | 1.2 (3,114) |

- **† One build earlier:** measured on b165167, before the block cache dropped the data of deleted files (E-0342). The other rows of Zeta have that change.
- **Across groups:** the keyspaces of a transaction lie in three groups, each led by a different node.
- **Where Postgres is level or ahead:** scans at 32 at once on one node are level. On three nodes it scans 7 % faster at 32 at once, and at 2,048 its p99 for scans is lower. Its p99 for transfers on three nodes is lower at 32 at once.
- **At 2,048 at once, latency includes waiting in line,** above all for Postgres, which runs one request at a time on each connection.
- **Raw rows:** `bench-results/20261229-200231.jsonl` (Postgres), `20261229-203038.jsonl` (†) and `20261229-220954.jsonl` (Zeta, 1 node, both builds).

## All databases (2026-12-21)

Main at 22e148a. 200,000 records of 1 KiB with two secondary keys, 64 clients with one request in flight each, closed loop, 20 s for each workload after 5 s of warm-up, **one run**. Operations per second, with p99 in ms in brackets. Raw rows: `bench-results/20261221-183716.jsonl`.

| | W1 | W2 | W3 | W4 | W5 | W7 | W8 |
|---|---|---|---|---|---|---|---|
| **Zeta, 1 node** | 189.6 k (1.0) | 33.6 k (5.6) | 27.1 k (12) | 5.9 k (22) | 46.8 k (5.6) | 28.4 k (5.2) | 18.3 k (8.5) |
| **Zeta, 3 nodes** | 189.7 k (1.1) | 19.0 k (9.9) | 13.0 k (16) | 6.1 k (21) | 36.8 k (13) | 17.3 k (13) | 11.4 k (18) |
| Postgres 17, 1 node | 71.6 k (1.8) | 24.1 k (23) | 10.1 k (39) | 7.9 k (83) | 34.7 k (34) | 15.2 k (36) | 2.0 k (388) |
| Postgres 17, quorum of 3 | 70.9 k (1.9) | 12.3 k (20) | 3.3 k (101) | 8.3 k (82) | 16.1 k (47) | 10.6 k (22) | 0.7 k (1,196) |
| MariaDB 11.8 InnoDB, 1 node | 73.9 k (1.7) | 21.1 k (19) | 13.8 k (16) | 6.7 k (84) | 35.3 k (38) | 18.2 k (24) | 5.2 k (47) |
| MariaDB 11.8 MyRocks, 1 node | 58.1 k (56) | 11.5 k (19) | 12.8 k (14) | 2.1 k (108) | 23.9 k (61) | 14.7 k (22) | 1.9 k (387) |
| Redis 7, 1 node | 185.9 k (0.5) | 8.2 k (17) | 10.2 k (15) | 2.2 k (52) | 6.5 k (24) | | 5.9 k (18) |
| SQLite (in process) | 110.9 k (4.1) | 1.1 k (1,664) | 1.2 k (1,737) | 6.3 k (123) | 0.9 k (30) | | 1.0 k (1,660) |
| TiKV 8.5, 1 store | 42.8 k (9.8) | 3.8 k (30) | 4.3 k (30) | 2.5 k (72) | 11.1 k (42) | | 0.3 k (2,630) |
| FoundationDB 7.4, 1 process, 2026-12-18 | 38.9 k (3.3) | 9.0 k (29) | 4.3 k (178) | 0.6 k (154) | 6.6 k (61) | | |

- **What failed:** TiKV had 10 errors in W3 and 4 in W5, and MyRocks 6 in W8. FoundationDB was not in this run, so its row is from three days before, in the same setup.
- **Postgres's other ways to place an order (W8).** The table has the most used one, row locks. SERIALIZABLE without locks, retried, placed 0.6 k a second on one node (p99 759 ms, 552 orders failed for good) and 0.6 k on three (664 failed). Advisory locks in place of row locks placed 1.9 k (p99 136 ms) and 0.9 k (287 ms).
- **Transactions are where the gap is widest.** A Postgres order holds row locks across its round trips, so orders for a hot item run one at a time. Zeta sends one transaction whose bounded adds on stock and credit do not wait for each other (E-0161).
- **Scans (W4) are the one workload where Zeta is behind,** at a quarter of Postgres's p99.
- **It was not equally fair to all.** FoundationDB was held to one core and TiKV set up wrongly (#163, #166). Both are fixed and not measured again.
- **Three nodes share one disk,** so their syncs get in each other's way as they would not on separate machines.
- **Noise.** Writes differ by up to 40% between runs on this disk.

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
