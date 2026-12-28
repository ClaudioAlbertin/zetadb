# Benchmarks

The current results, summarized: "Current headline" below holds the newest
full comparison, and the dated sections after it are the history, newest
first where the date allows, each with its own setup. Analysis lives in
[EVOLUTION.md](EVOLUTION.md) (E-0029, E-0037, E-0038, E-0044, E-0048, E-0049,
E-0091, E-0095, E-0106). Raw results are in
`bench-results/*.jsonl`. To reproduce, run `scripts/bench/run.sh` (it
needs Docker). The commands quoted in older sections use the script it
replaced: `scripts/bench-stage2.sh D R C T1,T2` is now
`SETUPS=Cx1x1024 ROUNDS=1 DURATION=D RECORDS=R scripts/bench/run.sh T1 T2`. Runs before
E-0190 had clients and requests in flight per client (`CONCURRENCY`,
`INFLIGHT`); with one in flight, which nearly all used, clients equal
connections, except that Zeta, Redis, TiKV and FoundationDB shared 8
connections among the clients. From E-0194 to E-0306, `CONNECTIONS` and
`INFLIGHT` set the load; now `SETUPS` does.

## Setup

- Every database runs in a Linux container (OrbStack VM, arm64), limited to
  **2 CPUs and 2 GiB** per node. The load generator gets 4 CPUs.
- The sections below: 200 k records with 1 KiB values, one non-unique and one unique secondary
  key. 64 concurrent clients, 20 s per workload after 5 s of warm-up. Each
  client keeps one request outstanding unless a section says otherwise.
- Every system acknowledges a write **only once it is durable**:
  - Zeta: Raft log fsync;
  - Postgres: `synchronous_commit=on`;
  - Redis: AOF with `appendfsync always`;
  - SQLite (removed on 2026-12-26, E-0306): WAL with `synchronous=FULL`;
  - TiKV: its default synced Raft log. Up to 2026-12-26 its placement driver
    was left at three replicas by mistake (#166). The one store could hold
    only one, so each record had one copy. Now the script sets one, and
    `tikv3` runs three stores with three replicas, where a write is
    acknowledged once two have synced it. `tikv3` is not measured yet. The
    placement driver runs beside the stores with 1 CPU and 1 GiB of its own.
  - FoundationDB: a commit is acknowledged only after its transaction log is
    fsynced. This is the only mode it has; there is no setting to weaken it.
    One node, `single` redundancy (one node holds no replica), `ssd` storage
    engine, 1 GiB of page cache. The results below are of one `fdbserver`
    process and a client with one network thread, which held it back: each
    uses at most one core. The script now runs a process per core and as many
    network threads as the load generator has cores, not measured yet.
  - MariaDB (from 2026-12-21): InnoDB's redo log flushed on every commit
    (MyRocks was set up beside it until E-0195, and never measured). Galera (on request) acknowledges once
    every node has a commit but only one has it on disk, a weaker promise
    ([research/mariadb.md](research/mariadb.md)).
- **How load is offered.** From 2026-12-26 in four setups (R-PERF-5, E-0306),
  each with 32 connections: `typical` has one request in flight on each, `busy`,
  `small` (128 B values) and `large` (16 KiB) have 64. Every value is the median of
  three rounds, given with its range. No section has such results yet. The
  sections below used a closed loop with the number of clients they name, or
  say otherwise. A closed loop's latencies leave out the requests that a
  stalled server kept the clients from sending (coordinated omission), so
  they understate the tail. At 64 in flight they include waiting in line,
  above all in MariaDB, which runs one request at a time per connection, and in Postgres's transactions.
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
  understates bursts. A section says where it ran.

Workloads:

| | |
|---|---|
| W1 | point read by primary key |
| W2 | insert, maintaining two secondary keys |
| W3 | update a value |
| W4 | scan of 100 records via the secondary index (10 with 16 KiB values) |
| W5 | mix: 70% W1, 20% W3, 5% W2, 5% W4 |
| W7 | ledger transfer: move 1–100 between two random accounts of 200,000 and record the transfer, all or nothing, never overdrawing (until 2026-12-26 Zeta, Postgres and MariaDB only) |
| W8 | place an order of 1–5 of 10,000 items (Zipf, so a few are hot) for one of 10,000 customers: check stock and credit, take the stock, charge the customer, record the order and its lines, all or nothing; each system the way its applications do it, Postgres also in its other ways |

## Current headline (2026-12-21)

Every system on W1 to W8, on main at 22e148a: Postgres's W7 transfer
runs as an interactive transaction (E-0181), and no SQL target uses a
stored procedure (E-0180). `bench-results/20261221-183716.jsonl`, one
run, 64 clients with one request in flight each, closed loop.
Throughput in operations per second, p99 latency in ms in brackets.
FoundationDB has no rows in this run. Redis on three nodes ran but is
left out, as it never offered Zeta's guarantee (E-0182). TiKV reported
10 errors in W3 and 4 in W5, and MyRocks 6 in W8; the other cells had
none.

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

The table has Postgres's most used way of placing a W8 order, row locks.
Of its other ways, only advisory locks did better, and not everywhere: SERIALIZABLE
without locks, retried, placed 0.6 k a second on one node (p99 759 ms,
552 orders failing after their retries) and 0.6 k on three (664); advisory
locks in place of row locks placed 1.9 k (p99 136 ms) and 0.9 k
(287 ms), so more on three nodes, and with a lower p99 on both.

W8 is where the gap is widest. Zeta places 9.2 times Postgres's orders
on one node, with a p99 of 8.5 ms against 388 ms, and 16 times on three
nodes; it places 3.1 times what Redis's Lua script does and 3.5 times
MariaDB's InnoDB. A Postgres order holds row locks on the customer and
each item's stock across its round trips, so the orders for a hot item
run one at a time; Zeta's order reads the prices, then sends one
transaction whose bounded adds on stock and credit never wait for each
other (E-0161). As an interactive transaction, Postgres's W7 falls from
21.0 k to 15.2 k, and Zeta leads it 1.9 times on one node and 1.6 times
on three.

W4, the index scan, is Zeta's one loss here: 5.9 k against Postgres's
7.9 k, with a quarter of its p99. That morning's three rounds had Zeta
at 8.6 k against 8.1 k ("Against Postgres after the engine work"
below); whether the build or the host moved it is not known (T-078).
This is one run, and write cells on this host move by up to 40%
between runs.

## Transfers within one range and across ranges (2026-12-27, #52)

W7 over 12 ledgers of 20,000 accounts each, on three nodes sharing one Mac,
with 1, 3, 6 and 12 ranges. The ledgers are spread over the ranges alike in
every case. Only what a transfer crosses differs: nothing (**together**), the
range of its own record (**apart**), or the range of its other account
(**split**). In W7z, split also moves a part of the most popular account's
credits to the second one, so its accounts are slightly less popular.
`scripts/bench/run.sh zeta3p` at 9d5c32a, with 128 requests in
flight, 4 s per workload and 1 s of warm-up. Medians of five rounds, in which
all cases took turns; p99 in ms in brackets. There were no errors, and every
ledger added up. `bench-results/20261227-*.jsonl`.

| Ranges | W7 together | W7 apart | W7 split | W7z together | W7z apart | W7z split |
|---|---|---|---|---|---|---|
| 1 | 26.1 k (11) | | | 28.0 k (10) | | |
| 3 | 29.6 k (10) | 14.1 k (19) | 14.6 k (18) | 28.7 k (11) | 3.4 k (417) | 3.2 k (474) |
| 6 | 28.7 k (11) | 14.7 k (18) | 15.4 k (18) | 28.8 k (11) | 3.2 k (439) | 3.2 k (466) |
| 12 | 28.1 k (11) | 15.0 k (19) | 14.9 k (19) | 29.3 k (10) | 3.3 k (426) | 3.0 k (496) |

- **Crossing halves random transfers** and doubles their median latency, from
  about 4 to 8 ms.
- **It makes transfers between popular accounts about nine times slower,** with
  a p99 about 40 times as long. Within one range popular accounts cost nothing.
- **What crosses does not matter,** only that something does.
- **Nor does the number of ranges,** at this load. One range does 7% to 12%
  less than several in W7, within the spread of the runs.

These are not the most Zeta can do: with 128 requests in flight, throughput
follows from latency. How many ranges a node needs at full load is still
open. The Mac ran on battery, with one core taken by a system service.
Single rounds dipped far below the rest: 12 ranges apart once to 1.0 k and
0.6 k, one range once to 9.8 k, 3 apart once to 8.4 k and 12 together once
to 17.9 k. The cause is not known; as it also hit cases that cross nothing,
other work on the machine is likely.

## Zeta alone, three days later (2026-12-24)

Zeta only, at 4d05307, to see what moved since the headline above
(22e148a). Closed loop, one range, 10 s per workload after 3 s of warm-up;
the headline ran 20 s after 5 s. Two setups, throughput in operations per
second and p99 in ms in brackets:

- **Shared:** 64 requests out over 8 connections, as in the headline, where
  64 clients shared 8 (`CONNECTIONS=8 INFLIGHT=8`). One run,
  `bench-results/20261224-234019.jsonl`. Only this row compares with the
  headline.
- **Own:** 64 connections with one request each, the default since 0b7374c.
  Median of three runs, `20261224-232833`, `-233217` and `-233557`.

| | W1 | W2 | W3 | W4 | W5 | W7 | W8 |
|---|---|---|---|---|---|---|---|
| 1 node, headline | 189.6 k (1.0) | 33.6 k (5.6) | 27.1 k (12) | 5.9 k (22) | 46.8 k (5.6) | 28.4 k (5.2) | 18.3 k (8.5) |
| 1 node, shared | 147.8 k (1.4) | 25.3 k (9.6) | 27.4 k (7.0) | 6.6 k (19) | 38.8 k (8.0) | 23.5 k (9.0) | 17.7 k (9.2) |
| 1 node, own | 118.0 k (1.4) | 22.6 k (11) | 23.4 k (7.8) | 5.3 k (19) | 36.2 k (9.1) | 24.0 k (5.9) | 14.7 k (11) |
| 3 nodes, headline | 189.7 k (1.1) | 19.0 k (9.9) | 13.0 k (16) | 6.1 k (21) | 36.8 k (13) | 17.3 k (13) | 11.4 k (18) |
| 3 nodes, shared | 134.7 k (1.4) | 15.4 k (18) | 10.5 k (31) | 5.5 k (31) | 34.1 k (8.7) | 11.1 k (23) | 10.7 k (16) |
| 3 nodes, own | 128.3 k (1.4) | 13.4 k (21) | 10.5 k (18) | 6.0 k (18) | 29.3 k (13) | 15.0 k (12) | 7.3 k (31) |

Under the same load, point reads (W1) are 22% slower on one node and 29%
on three. Whether the build or the host did it is not known: the builds did
not run side by side, and two other Zeta clusters and a monitoring stack
idled on the same VM this time. Writes are mostly lower too, but by no more
than one run of theirs can differ from the next.

## Full comparison (2026-12-18)

Every system on W1 to W5 and W7: the full tier's
comparison on the build after blob files, replica threads and read gates
(`bench-results/stage2-20261218-085947.jsonl`, one run, 64 clients, one
request in flight each). Throughput in operations per second, p99 latency
in ms in brackets. TiKV reported 8 errors in W3 and 6 in W5; the other cells had none.

| | W1 | W2 | W3 | W4 | W5 | W7 |
|---|---|---|---|---|---|---|
| **Zeta, 1 node** | 176.8 k (1.1) | 20.4 k (8.9) | 15.0 k (13) | 5.5 k (23) | 37.1 k (7.7) | 28.1 k (6.1) |
| **Zeta, 3 nodes** | 174.8 k (1.1) | 9.7 k (20) | 8.6 k (24) | 5.6 k (24) | 26.4 k (13) | 11.0 k (14) |
| Postgres 17, 1 node | 65.8 k (3.4) | 23.5 k (11) | 11.9 k (35) | 7.7 k (80) | 31.3 k (36) | 19.6 k (20) |
| Postgres 17, quorum of 3 | 65.2 k (3.9) | 12.6 k (12) | 3.3 k (129) | 8.0 k (80) | 16.4 k (50) | 12.6 k (11) |
| Redis 7, 1 node | 192.0 k (0.5) | 14.2 k (10) | 12.7 k (11) | 2.2 k (52) | 8.4 k (18) | |
| Redis 7, 3 nodes | 159.6 k (1.0) | 3.5 k (39) | 3.8 k (38) | 2.2 k (38) | 5.7 k (39) | |
| SQLite (in process) | 89.3 k (5.1) | 1.1 k (1,774) | 1.3 k (1,663) | 5.5 k (119) | 1.0 k (651) | |
| TiKV 8.5, 1 store | 37.3 k (19) | 3.8 k (35) | 4.1 k (31) | 2.3 k (78) | 10.0 k (39) | |
| FoundationDB 7.4, 1 process | 38.9 k (3.3) | 9.0 k (29) | 4.3 k (178) | 0.6 k (154) | 6.6 k (61) | |

Against 2026-12-17 (below), Zeta's one-node W2 is higher (20.4 k against
13.9-17.5 k) and W3 level (15.0 k against 16.8-17.3 k), while Postgres's W3
fell from 23.7 k to 11.9 k, so Zeta now leads W3 and W5 but still trails
on W2 at one request in flight. With three nodes Zeta leads W3 and W5 and
trails Postgres's quorum of 3 on W2 and W7 (9.7 k against 12.6 k, and 11.0 k
against 12.6 k).

With 16 requests in flight per client, the newest cells are those of "With
jemalloc" below (Zeta) set against Postgres's cells from "After blob files,
replica threads and read gates" (Postgres was unchanged): one node, W1
274 k against 130 k, W2 78.6 k against 24.0 k, W7 77.2 k against 20.1 k;
three nodes, W2 45.1 k against 12.8 k, W7 51.4 k against 9.4 k (a rerun
of that cell gave 64-65 k). More requests in flight per client are what
let Zeta use its throughput: see the sections below.

The Zeta rerun with jemalloc (2026-12-18, later the same day) is the
newest measurement of Zeta alone; it covers W1, W2 and W7 only, and the
newest W3, W4 and W5 cells are in the table above. The Zeta-only run
after the change feed index is in "Zeta with the change feed index"
below.

## Storage engines on Linux, without the kernel's readahead (2026-12-21, E-0177)

As the section below (a Linux container with 1 GiB and 4 CPUs, jemalloc,
3 interleaved rounds, medians, device bytes per operation in brackets),
with Zeta's run and blob files read without the kernel's readahead
(E-0177) and reads sampled at each tenth of the overwrite ("during
writes"), which cover the level-0 cycle (T-085). Raw rows:
`bench-results/engines-20261221-linux-fadv.jsonl`.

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

Loads of 1 KiB values are left out: in about a third of rounds a Zeta
load stalls writes for 2-4 s (T-086), which sets its median; the other
rounds load at 0.8-0.97 M a second.

## Storage engines on Linux, past the page cache, with Pebble (2026-12-21, E-0176)

The tables below this one ran on a RAM disk, where the page cache holds
every byte: they answer CPU questions only (T-083). These ran in a Linux
container (OrbStack on an M1 Pro) limited to 4 CPUs and 1 GiB of memory,
which caps the page cache too, so data beyond each engine's own cache
costs device reads: `scripts/bench-engines-linux.sh`. The volume is a
file on the Mac's SSD, so compare engines, not hosts. Every engine
allocates with jemalloc. Pebble is v2.1.7, run by a Go harness with
the same workload and settings, since removed (E-0178). Zeta is the build of E-0173; its
aligned column adds E-0175 and blocks aligned to pages (E-0176). Medians of 3 interleaved rounds; device bytes read per
operation in brackets. Raw rows: `bench-results/engines-20261221-linux-je.jsonl`.

1 M keys, 1 KiB values:

| | Zeta | RocksDB | RocksDB blob | Pebble |
|---|---|---|---|---|
| load | **670 k** | 560 k | 465 k | 173 k |
| overwrite | **690 k** | 396 k | 393 k | 129 k |
| get, 1 thread | **178 k** (4.9 KiB) | 147 k (3.9) | 147 k (2.0) | 108 k (3.4) |
| get, 4 threads | **682 k** | 519 k | 564 k | 145 k |
| skewed get, 4 threads | 968 k | 737 k | **1,007 k** | 169 k |
| get of absent keys | **5,507 k** | 1,589 k | 2,358 k | 115 k |
| scan of 100 | 6 k (258 KiB) | **8 k** (79) | 4 k (57) | 6 k (134) |
| write amplification | **1.3×** | 3.2× | 1.4× | 4.1× |

4 M keys, 128 B values:

| | Zeta | Zeta, aligned | RocksDB | Pebble |
|---|---|---|---|---|
| load | **1,638 k** | 1,633 k | 752 k | 753 k |
| overwrite | 1,602 k | 1,535 k | 715 k | 670 k |
| get, 1 thread | 159 k (6.9 KiB) | 170 k (4.1) | **180 k** (1.2) | 143 k (1.2) |
| get, 4 threads | 523 k | 603 k | **658 k** | 177 k |
| skewed get, 4 threads | 533 k | 647 k | **710 k** | 181 k |
| get of absent keys | **2,753 k** | 940 k* | 1,015 k | 128 k |
| scan of 100 | 18 k (81 KiB) | 9 k* (152) | **20 k** (12) | **20 k** (28) |
| write amplification | 3.1× | 2.3×* | 2.9× | 3.9× |

The aligned column (E-0176) is from a later run of 3 rounds,
`engines-20261221-linux-je3.jsonl`. \* Its rounds ended with level 0
holding runs, and the build before's with level 0 empty, which shifts
absent-key reads, scans and write amplification more than alignment
does (T-085): against a round of the build before that ended with level
0 holding runs, the aligned build was faster on every read.

Pebble's 4-thread reads barely beat its 1-thread reads once they reach
the device (p99 270-390 µs); in memory they doubled. Its compaction
never reached zero debt, so settling ended at the 20 s limit with files
left in level 0. Its value separation (blob files) is experimental in v2
and off by default, so it was left off.

## Storage engine against RocksDB and Bf-Tree (2026-12-21)

In process, natively on macOS (M1 Pro), on a RAM disk so that iterating
costs the SSD nothing: `scripts/bench-engines.sh`, the harness in
`bench/engines`. Same setup as the 2026-12-17 comparison (no synced WAL,
no compression, 64 MiB memtable, 256 MiB cache), writes in batches of 100
random keys. Medians of 3 interleaved runs, except where *n* is smaller;
ops/s, with p99.9 latency in µs in brackets. Raw rows:
`bench-results/engines-20261221.jsonl`, labelled by build.

RocksDB runs three ways: leveled, leveled with values of 512 B and more in
blob files (as Zeta keeps them), and universal (tiered). Bf-Tree 0.5 is a
B-tree whose leaves are cached as variable-size mini-pages (VLDB 2024);
its direct-I/O backend exists only on Linux, so it uses buffered files.

1 M keys, 1 KiB values (the `a3` column is Zeta after the fix below):

| | Zeta (a3) | Zeta (base) | RocksDB | RocksDB blob | RocksDB universal | Bf-Tree |
|---|---|---|---|---|---|---|
| load | **1,055 k** (69) | 1,035 k (117) | 740 k (144) | 707 k (201) | 680 k (180) | 86 k (2,073) |
| overwrite | **1,026 k** (57) | 1,018 k (77) | 743 k (142) | 788 k (124) | 647 k (191) | 77 k (1,760) |
| get, 1 thread | **362 k** (13) | 131 k (94) | 274 k (12) | 311 k (10) | 248 k (45) | 246 k (47) |
| get, 4 threads | 857 k (30) | 386 k (58) | 833 k (20) | **902 k** (17) | 818 k (19) | 584 k (87) |
| get of absent keys | **4,761 k** (3) | 4,579 k (4) | 1,644 k (8) | 1,975 k (3) | 1,275 k (37) | 455 k (41) |
| scan of 100 | 9 k (374) | 9 k (189) | **13 k** (408) | 9 k (174) | 10 k (306) | 11 k (248) |
| write amplification, all | **1.3×** | 1.3× | 3.7× | 1.5× | 3.2× | 15.1× |
| worst write, ms | 1.6 | 2.9 | 0.3 | 0.9 | **0.2** | 11.0 |
| on disk, MiB | **1,040** | 1,040 | 1,133 | 1,623 | 1,510 | 2,261 |

4 M keys, 128 B values (inline in every engine; Zeta n=2):

| | Zeta (a3) | RocksDB | RocksDB universal | Bf-Tree |
|---|---|---|---|---|
| load | **1,639 k** (74) | 890 k (159) | 931 k (157) | 447 k (432) |
| overwrite | **1,439 k** (98) | 869 k (175) | 834 k (162) | 389 k (476) |
| get, 1 thread | 301 k (13) | 290 k (10) | 282 k (16) | **436 k** (33) |
| get, 4 threads | 841 k (24) | 848 k (16) | **883 k** (14) | 831 k (77) |
| get of absent keys | **2,927 k** (6) | 1,213 k (8) | 1,131 k (7) | 469 k (6) |
| scan of 100 | **44 k** (45) | 28 k (62) | 21 k (71) | 24 k (194) |
| write amplification, all | 4.4× | 3.1× | **3.0×** | 11.9× |
| worst write, ms | 8.2 | 0.4 | **0.3** | 5.1 |
| on disk, MiB | **801** | 821 | 1,154 | 1,377 |

Since 2026-12-17 Zeta's engine has gained parallel flushes and blob
files, and it now writes faster than RocksDB in every shape. Where it
still loses: the worst write (a stall of milliseconds against RocksDB's
fraction of one), write amplification with small values, and scans of
large values. **Fixed here:** a point read of a blob value read the value's
whole 32 KiB region; it now reads only the value unless the region is
cached, which nearly tripled point reads of 1 KiB values (E-0164). The
B-tree is far behind on writes: Bf-Tree writes 12-15 times the data it is
given, as every dirty 4 KiB leaf is written back whole.

**Values rewritten in key order at the bottom** (E-0165), 1 M keys of
1 KiB, medians of 3 runs against the build before (`head`): scans 9 k →
12 k (RocksDB 13 k), write amplification 1.3× → 2.3× (RocksDB 3.7×),
load 1,054 k → 1,012 k, overwrite 1,024 k → 992 k, point reads unchanged.
Absent-key reads fell from 4.9 M to 3.2 M, but they track how many
level-0 runs happen to remain after settling (3 against 2 here), not the
change. Small values take the same path as before.

**Replaced versions freed in the background** (E-0166), medians of 3
runs: the worst write with 128 B values fell from 15.4 ms to 5.5 ms, and
other cells did not move beyond run-to-run noise (1 KiB scans 14 k).

## Data that fits in the cache, after block heads (2026-12-21, E-0173)

In process on the RAM disk, 1 M keys of 128 bytes (the cache holds
nearly all of it), raw rows in `bench-results/engines-20261221c.jsonl`.
Other load on the machine halved some runs; the ranges are of the runs
it did not touch.

| | Zeta E-0172 | Zeta E-0173 | RocksDB | RocksDB blob | Bf-Tree |
|---|---|---|---|---|---|
| load | 1,678-1,701 k | 1,646-1,708 k | 922-1,029 k | 962-1,029 k | 541-548 k |
| overwrite | 1,628-1,648 k | 1,605-1,638 k | 893-925 k | 890-927 k | 647-672 k |
| get, 1 thread | 759-771 k | 873-904 k | 473-479 k | 462-476 k | **944-1,006 k** |
| get, 4 threads | 2.46-2.57 M | **3.02-3.66 M** | 1.42-1.65 M | 1.61-1.66 M | 2.95 M |
| absent-key reads | 2.44-2.51 M | **2.46-2.52 M** | 1.62 M | 1.65-1.67 M | 0.90 M |
| scan of 100 | 28-29 k | 41-42 k | 37-38 k | 37-38 k | **60 k** |
| write amplification | 1.6x | 1.6x | 1.6x | 1.6x | 6.4x |

Zeta's scans include a merge of level 0 that the scans themselves set
off (E-0173), whose writes the figure above leaves out.

## Engine after level-0 batching and scan spans (2026-12-21, E-0172)

The setup above, 3 interleaved rounds, medians: the build before (E-0171)
against E-0172 and RocksDB's three shapes (raw rows:
`bench-results/engines-20261221b.jsonl`). Throughput per second, p99 in
brackets. The full table, with the worst writes, is in E-0172.

| | E-0171 | E-0172 | RocksDB | RocksDB blob files | RocksDB universal |
|---|---|---|---|---|---|
| 1 KiB load | 962 k | **1,020 k** | 722 k | 747 k | 720 k |
| 1 KiB overwrite | 927 k | **994 k** | 667 k | 713 k | 661 k |
| 1 KiB get, 1 thread | 340 k (9.9 µs) | **426 k** (9.1) | 296 k (5.0) | 330 k (5.1) | 300 k (5.6) |
| 1 KiB get, 4 threads | 950 k (10.4) | **1,229 k** (7.0) | 873 k (8.8) | 961 k (7.5) | 879 k (8.5) |
| 1 KiB scan of 100 | 12 k | **20 k** | 13 k | 8 k | 15 k |
| 1 KiB write amplification | 2.2× | **1.3×** | 3.8× | 1.5× | 3.5× |
| 128 B load | 1,607 k | **1,647 k** | 942 k | 934 k | 957 k |
| 128 B overwrite | 1,449 k | **1,622 k** | 891 k | 881 k | 841 k |
| 128 B get, 1 thread | **358 k** | 356 k | 292 k | 288 k | 278 k |
| 128 B get, 4 threads | 1,000 k | **1,005 k** | 869 k | 872 k | 873 k |
| 128 B scan of 100 | **45 k** | 42 k | 28 k | 27 k | 20 k |
| 128 B write amplification | 4.4× | **3.0×** | 3.1× | 3.1× | **3.0×** |
| 128 B worst write | 1.1 ms | 0.8 ms | **0.3 ms** | **0.3 ms** | **0.3 ms** |

The E-0172 column is the reviewed build (`e161r` in the raw rows). Zeta
leads every throughput figure; it trails on the p99 of a first pass of
single-thread point reads of 1 KiB values (on a second pass it leads,
4.7 µs against 5.6) and on the worst write with 128 B values.

## Against Postgres after the engine work (2026-12-21)

The Stage 2 setup above (Docker, 2 CPUs and 2 GiB per node, 200 k records
of 1 KiB, 64 clients, 20 s per workload), one Zeta node against one
Postgres, 3 interleaved rounds, medians; ops/s with p99 in brackets.
"Start" is the build this session began from (45d3731), "E-0166" the
build after E-0164-E-0166. Raw rows: `bench-results/stage2-20261221-*`.

| | Zeta, E-0166 | Zeta, start | Postgres |
|---|---|---|---|
| W1 read | **194.9 k** (1.0 ms) | 195.6 k (1.0 ms) | 73.5 k (1.9 ms) |
| W2 insert | 32.7 k (6.7 ms) | **34.4 k** (5.8 ms) | 26.3 k (26.7 ms) |
| W3 update | 27.8 k (7.5 ms) | **29.2 k** (7.2 ms) | 12.3 k (34.8 ms) |
| W4 index scan | 7.4 k (17.1 ms) | **8.3 k** (15.8 ms) | 8.0 k (82.0 ms) |
| W5 mixed | 48.8 k (5.1 ms) | **52.8 k** (4.7 ms) | 32.7 k (36.9 ms) |
| W7 transfer | 25.1 k (8.8 ms) | **27.3 k** (7.3 ms) | 20.4 k (40.4 ms) |

The engine changes cost the server 4-11%: value-only point reads kept
its cache cold longer, as all its data fits in the cache (E-0167).
With point reads using whole regions until the cache first evicts, the
start build and the fixed one, with and without the bottom-level rewrite,
are within noise (W2-W5, 3 rounds each):

| | start | fixed | fixed, no rewrite |
|---|---|---|---|
| W2 | 34.5 k (6.0 ms) | 34.7 k (5.7 ms) | 33.5 k (5.8 ms) |
| W3 | 31.8 k (5.7 ms) | 30.9 k (5.4 ms) | 32.3 k (5.3 ms) |
| W4 | 8.2 k (15.8 ms) | 8.1 k (16.0 ms) | 8.2 k (15.8 ms) |
| W5 | 52.8 k (4.9 ms) | 51.0 k (4.8 ms) | 51.1 k (5.5 ms) |

Zeta leads Postgres by 1.3-2.7× in throughput on every workload but W4,
where the two are level (8.1-8.3 k against 8.0 k), with a p99 a fifth of
Postgres's.

With E-0167-E-0169 (cache shards and memtable filters, commit 512ebd8),
3 more rounds, Zeta against Postgres (raw rows:
`bench-results/stage2-20261221-0849*`, `-0855*`, `-0900*`):

| | Zeta | Postgres | Zeta ÷ Postgres |
|---|---|---|---|
| W1 read | **196.1 k** (1.0 ms) | 73.5 k (1.9 ms) | 2.7× |
| W2 insert | **33.3 k** (6.5 ms) | 26.0 k (27.7 ms) | 1.3× |
| W3 update | **29.8 k** (6.5 ms) | 11.7 k (38.2 ms) | 2.5× |
| W4 index scan | **8.6 k** (15.3 ms) | 8.1 k (81.7 ms) | 1.07× |
| W5 mixed | **52.3 k** (5.4 ms) | 33.2 k (35.4 ms) | 1.6× |
| W7 transfer | **23.7 k** (11.3 ms) | 21.0 k (31.9 ms) | 1.13× |

Zeta's W4 and W7 fell round by round (W4 9.2 k, 8.6 k, 7.7 k; W7 26.4 k,
23.7 k, 22.0 k) while Postgres's held, so the host drifted during the
runs; the start build's W7 was 27.3 k earlier the same morning. On a
native server (10 cores, RAM disk) the same changes took W4 from 26.3 k
to 31 k requests per second. W4 remains the narrowest lead: its CPU goes
to about 100 primary-key lookups per request, response encoding and the
allocator (TODO T-078).

W4 and W7 alone, the start build against E-0171 (commit e919f3a), 3
interleaved rounds (raw rows: `bench-results/stage2-20261221-0922*` to
`-0927*`, start build first in each pair). Run without the workloads
before them, both score higher than in the full sequence:

| | start | E-0171 |
|---|---|---|
| W4 index scan | 11.6-11.9 k (11.9 ms) | **13.1-13.4 k** (10.7 ms) |
| W7 transfer | 30.8-31.9 k (5.6 ms) | 30.6-31.2 k (5.2 ms) |

In process after E-0171 (RAM disk, 3 interleaved runs, ops/s):

| 1 M × 1 KiB | Zeta | RocksDB, blob files |
|---|---|---|
| get, 1 thread | 330-364 k (p99 10 µs) | 333-345 k (p99 4.5 µs) |
| get, 4 threads | 923-987 k | 999-1,020 k |
| scan of 100 | 12.7-16.2 k | 9.0-9.3 k |

At 4 M × 128 B, point reads from 4 threads went from 881-897 k to
1,003-1,019 k (RocksDB levelled: 848 k).

## Raft log write path (2026-12-21)

A prototype of the log's write path (`bench/logwrite`, run by
`scripts/bench-logwrite.sh`) on this host's Linux VM, outside Zeta:
1.2 KB records arriving at random (Poisson) at a set rate, each acknowledged
once durable, written:
- buffered and then `fdatasync`ed, as today;
- or with `O_DIRECT` and `RWF_DSYNC` into a pre-zeroed ring, each batch
  starting on a fresh page.

The file systems were btrfs (the VM's own disk), ext4 on a loop device, and
a raw loop device with no file system. Bytes written were counted on the
device under the file system. A run counted only if the host and the VM
were quiet before and after it.

Bytes written to the device per record, no background writes, median of
2-3 runs:

| Setup | 2 k records/s | 10 k records/s |
|---|---|---|
| buffered, btrfs | 27.7 KB | 12.3 KB |
| buffered, ext4 | 6.8 KB | 5.3 KB |
| direct, ext4 | 2.8 KB | 1.9 KB |
| direct, raw device | 2.8 KB | 1.9 KB |

The btrfs figures include its metadata, which the VM's disk counters cannot
separate. The median was about 1 ms in every setup: that is the cost of one
flush to the VM's virtual disk.

p99.9 latency at 10 k records/s with 40 MB/s of other writes on the same
disk was:
- 6.8-7.8 ms for the raw device;
- 14-17 ms for direct writes on ext4;
- 26-135 ms for buffered writes on ext4;
- 8-121 ms for buffered writes on btrfs.

Too few quiet runs survived to rank these. Of the 45 runs in the rerun, 18
overlapped other work and were discarded.

Keeping four direct writes in flight made latency worse here (p50 2.7 ms),
since the virtual disk runs one flush at a time. Raw results:
`bench-results/logwrite-*.jsonl` ("vmquiet" checked only the VM; its
latencies may include other work on the host). The proposal is in
[proposals/ssd-storage-directions.md](proposals/ssd-storage-directions.md)
(B1-B3).

## Zeta with the change feed index (2026-12-19)

The one run the owner approved after the change feed index (E-0133),
Zeta only, same setup as the 2026-12-18 full comparison (`bench-results/stage2-20261219-011957.jsonl`,
64 clients, one request in flight, every keyspace keeping a feed).
Throughput, p99 in ms in brackets, against Zeta's cells of that comparison:

| | W1 | W2 | W3 | W4 | W5 | W7 |
|---|---|---|---|---|---|---|
| Zeta, 1 node, with the index | 208.6 k (1.0) | 16.8 k (24) | 29.6 k (7.0) | 8.8 k (15) | 51.6 k (4.8) | 16.8 k (20) |
| Zeta, 1 node, 2026-12-18 | 176.8 k (1.1) | 20.4 k (8.9) | 15.0 k (13) | 5.5 k (23) | 37.1 k (7.7) | 28.1 k (6.1) |
| Zeta, 3 nodes, with the index | 205.1 k (1.0) | 17.1 k (13) | 13.8 k (18) | 8.9 k (15) | 24.8 k (30) | 7.9 k (43) |
| Zeta, 3 nodes, 2026-12-18 | 174.8 k (1.1) | 9.7 k (20) | 8.6 k (24) | 5.6 k (24) | 26.4 k (13) | 11.0 k (14) |

This does not isolate the index's cost. About twenty commits separate
the two builds (HLC commit timestamps, MVCC history, idle-range entries,
the index), each figure is one run on a host whose write numbers move by
up to 40% between runs, and the reads, which the index does not touch,
moved by 17%. The one consistent signal is W7, the transfer, which
writes three records and so three feed entries per transaction: 40%
and 29% lower, with a much longer tail (p99.9 245 ms on three nodes).
The clean measurement is the same build with `--changes on` against
`--changes off`, runs interleaved, which the cluster setting of E-0132
now allows.

## Results (2026-12-17, stage 2), superseded by the full comparison above

Throughput in operations per second, with p99.9 latency in ms in brackets.
Zeta runs on its own LSM engine (E-0046) with the asynchronous log
(E-0048); two rounds, ranges where they differ. The other systems are
from the full tier's run the same day. Superseded: every system was rerun
on 2026-12-18 (full comparison above), and Postgres's W3 and the 3-node W7 and
W2 cells moved a lot.

| | W1 | W2 | W3 | W4 | W5 |
|---|---|---|---|---|---|
| **Zeta, 1 node** | **166–176 k** (1.8–1.9) | 13.9–17.5 k (22–30) | 16.8–17.3 k (22–43) | 6.0–6.1 k (26–27) | **36.1–37.8 k** (16–21) |
| **Zeta, 3 nodes** | **163–172 k** (1.7–1.8) | 8.6–9.4 k (50–53) | 9.9–11.7 k (35–55) | 6.8–6.9 k (24–33) | 29.6–31.0 k (25–29) |
| Postgres 17 | 73 k (71) | 26.5 k (41) | 23.7 k (39) | 8.0 k (94) | 38.8 k (62) |
| Redis 7 | 187 k (1.0) | 12.1 k (29) | 11.3 k (29) | 2.2 k (57) | 13.9 k (26) |
| SQLite (in process) | 108 k (27) | 1.0 k (3,953) | 1.0 k (5,145) | 6.0 k (280) | 2.0 k (1,863) |
| TiKV 8.5, 1 store | 41 k (30) | 4.2 k (45) | 6.1 k (40) | 2.7 k (80) | 9.2 k (69) |
| FoundationDB 7.4, 1 process | 42 k (22) | 8.5 k (40) | 4.0 k (216) | 0.6 k (317) | 6.1 k (93) |

Against the stage-2 baseline on redb (2026-12-16): write tails fell from
90–600 ms to 22–55 ms, 3-node writes rose 30–60%, and the mixed workload
doubled on one node and nearly quadrupled on three.

The script runs W1 to W5 one after another on one cluster. Run alone on a
fresh one-node cluster, W2 reaches 18–26 k (E-0048); why the order costs
that much is not yet known.

## Ledger transfers (W7, 2026-12-17)

Each system does a transfer the way an expert would. Zeta commits one
transaction of two checked adds on the balances, the debit bounded
at zero, plus the transfer record (R-API-7, E-0076): one round trip, no
read, no version condition. Postgres runs one statement that updates both
rows, locked in key order, under a `CHECK (balance >= 0)`, and inserts the
transfer: one round trip. After each run the balances added up to what
they started as. All four rows were run back to back. Postgres now runs
the transfer as an interactive transaction instead, as applications
write it (E-0181), so these Postgres numbers flatter it.

| 64 clients, 20 s | transfers/s | p50 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| Zeta, 1 node | **24.4 k** | 2.4 ms | **7.8 ms** | **37 ms** | 200 ms |
| Postgres 17, 1 node | 20.7 k | **2.1 ms** | 38 ms | 49 ms | **60 ms** |
| Zeta, 3 nodes | **14.5 k** | **3.8 ms** | **14 ms** | **60 ms** | **172 ms** |
| Postgres 17, quorum of 3 | 12.3 k | 4.3 ms | 22 ms | 137 ms | 538 ms |

On 2026-12-17 Zeta led on throughput and on the tail up to p99.9 in both
setups (the 2026-12-18 full comparison has Postgres's quorum of 3 level with
Zeta's three nodes at one request in flight: 12.6 k against 11.0 k);
Postgres kept a slightly better one-node median and worst case. Accounts
are drawn uniformly, so conflicts were rare even before; the gain is the
saved round trip.

With hot accounts (W7z: both accounts drawn from a Zipf distribution,
theta 0.99, so the busiest account is in about 8% of transfers), Postgres's
row locks queue up behind the hot rows, while Zeta's adds do not wait for
each other: they apply in log order.

| W7z, 64 clients, 20 s | transfers/s | p50 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| Zeta, 1 node | **26.5 k** | 2.2 ms | **7.7 ms** | **25 ms** | **130 ms** |
| Postgres 17, 1 node | 4.4 k | **1.4 ms** | 291 ms | 653 ms | 2.2 s |
| Zeta, 3 nodes | **14.9 k** | **3.7 ms** | **15 ms** | **30 ms** | **89 ms** |
| Postgres 17, quorum of 3 | 1.8 k | 3.9 ms | 698 ms | 1.4 s | 2.9 s |

Earlier the same morning Zeta read both balances first and committed on
their versions, two round trips: 19.9 k transfers/s on one node (p99
9.5 ms, max 331 ms) and 13.3 k on three (p99 10.8 ms, max 893 ms).

## More clients (2026-12-18)

W2 and W7 only, the same build and containers, 20 s each, one run per
cell (`WORKLOADS=w2,w7 scripts/bench-stage2.sh 20 200000 <clients>
zeta1,zeta3,postgres,pgsync`). One node, and three: Zeta's Raft group
against Postgres with two standbys and quorum commit. At 64 clients every
system waits on its commits, and throughput is 64 divided by commit
latency (E-0091, E-0093); 256 clients come closer to capacity.

| ops/s (p99) | 64 clients | 256 clients |
|---|---|---|
| W2 insert, Zeta 1 node | 15.5 k (11 ms) | **42.6 k** (14 ms) |
| W2 insert, Postgres 1 node | **24.4 k** (25 ms) | 20.5 k (70 ms) |
| W2 insert, Zeta 3 nodes | 9.6 k (19 ms) | **23.5 k** (27 ms) |
| W2 insert, Postgres 3 nodes | **11.2 k** (24 ms) | 16.1 k (72 ms) |
| W7 transfer, Zeta 1 node | **23.2 k** (10 ms) | **33.9 k** (14 ms) |
| W7 transfer, Postgres 1 node | 20.3 k (35 ms) | 16.8 k (76 ms) |
| W7 transfer, Zeta 3 nodes | 13.0 k (20 ms) | **24.8 k** (22 ms) |
| W7 transfer, Postgres 3 nodes | **13.3 k** (11 ms) | 14.2 k (67 ms) |

Run-to-run spread on this host is about ±10% (W7, one node, 64 clients,
ran 22.7-28.5 k across the alternating runs of E-0093), so 23.2 k against
the 24.6 k of 2026-12-17 is no change. Zeta loses W2 at 64 clients
because the engine's flushes and compactions share the one disk with the
log and slow its fsyncs (E-0091, E-0094); a log on its own volume is
meant to fix that, but this host has only one disk.

## Clients with requests in flight (2026-12-18)

The same 64 clients, each now keeping 1, 4 or 16 requests outstanding on
its own connection, as an application with a pool of connections and many
concurrent requests does (`WORKLOADS=w2,w7 INFLIGHT=<k>
scripts/bench-stage2.sh 20 200000 64 zeta1,zeta3,postgres,pgsync`).
Zeta's client multiplexes requests over its connections and tokio-postgres
pipelines them on each of its 64. One run per cell; the column for 1 is
the run above.

| ops/s (p99) | 1 in flight | 4 in flight | 16 in flight |
|---|---|---|---|
| W2 insert, Zeta 1 node | 15.5 k (11 ms) | **47.2 k** (14 ms) | **64.6 k** (37 ms) |
| W2 insert, Postgres 1 node | **24.4 k** (25 ms) | 26.4 k (41 ms) | 27.1 k (85 ms) |
| W2 insert, Zeta 3 nodes | 9.6 k (19 ms) | **26.9 k** (25 ms) | **46.1 k** (66 ms) |
| W2 insert, Postgres 3 nodes | **11.2 k** (24 ms) | 14.0 k (61 ms) | 12.9 k (310 ms) |
| W7 transfer, Zeta 1 node | **23.2 k** (10 ms) | **38.2 k** (14 ms) | **42.6 k** (46 ms) |
| W7 transfer, Postgres 1 node | 20.3 k (35 ms) | 21.4 k (51 ms) | 22.2 k (87 ms) |
| W7 transfer, Zeta 3 nodes | 13.0 k (20 ms) | **26.7 k** (29 ms) | **36.0 k** (50 ms) |
| W7 transfer, Postgres 3 nodes | **13.3 k** (11 ms) | 13.6 k (49 ms) | 13.1 k (144 ms) |

Postgres is near its ceiling already with one request per client: it
used both its CPUs at 64 (E-0091), and more requests in flight only
lengthen its queue. Zeta was waiting on its commits, not working, so more
requests in flight fill each log fsync instead: with 4 per client it does
1.8 to 2 times what Postgres does, with a lower p99; with 16, 1.9 to 3.6
times. The W2 loss at one request per client is a latency effect, not a
capacity one.

## Postgres checkpointing as often as Zeta (2026-12-18)

Postgres now checkpoints about every 64 MiB of WAL, as Zeta does with its
log (`max_wal_size=128MB`, `checkpoint_completion_target=0.9`), so both
bound crash recovery alike and both write their table data during a run.
Before, a 20 s run ended before Postgres's first checkpoint (T-036). Its
counters confirm it: 15-20 checkpoints per run, all triggered by WAL
volume, about 1 GB of table pages written (loading included). The same
benchmark at 15 s per run (`WORKLOADS=w2,w7 INFLIGHT=<k>
scripts/bench-stage2.sh 15 200000 64 zeta1,zeta3,postgres,pgsync`),
interleaved, stopped early: two runs per cell at 1 in flight, one at 16.
The median, with p99 in brackets.

| ops/s (p99) | 1 in flight | 16 in flight |
|---|---|---|
| W2 insert, Zeta 1 node | 14.7 k (13 ms) | **70.7 k** (38 ms) |
| W2 insert, Postgres 1 node | **25.8 k** (20 ms) | 26.6 k (67 ms) |
| W2 insert, Zeta 3 nodes | 7.2 k (37 ms) | **43.5 k** (54 ms) |
| W2 insert, Postgres 3 nodes | **12.6 k** (16 ms) | 12.3 k (202 ms) |
| W7 transfer, Zeta 1 node | **25.9 k** (8 ms) | **57.6 k** (39 ms) |
| W7 transfer, Postgres 1 node | 21.4 k (28 ms) | 21.3 k (89 ms) |
| W7 transfer, Zeta 3 nodes | 10.7 k (16 ms) | **45.7 k** (59 ms) |
| W7 transfer, Postgres 3 nodes | **11.8 k** (18 ms) | 13.4 k (161 ms) |

Checkpointing every few seconds cost Postgres nothing measurable here:
its numbers match the runs without checkpoints above, within noise. The
200 k-row tables fit in its 512 MB of shared buffers, so each checkpoint
writes a page once however often it changed, and its background writer
spreads those writes out. Zeta's background writes are larger for the
same data (each record is flushed, then rewritten by compaction), which
is why W2's commits still pay for them (E-0091, T-037). At 1 in flight
Postgres still leads W2 by about 1.75 times; at 16 in flight Zeta leads
by 2.7 to 3.5 times. Zeta's 3-node runs at 1 in flight varied by up to
15% between the two runs.

## After moving work off the replica thread (2026-12-18)

With requests in flight, one thread per node, the replica thread, was the
write ceiling at 87-91% of a core (E-0095). Writes are now encoded on the
task that received them, the leader applies its own entries without
decoding them, and point reads no longer copy values. The same runs as
above (`WORKLOADS=w2,w7 INFLIGHT=<k> scripts/bench-stage2.sh 20 200000 64
zeta1,zeta3,postgres,pgsync`), one run per cell; in brackets, the same
cell before the change, from the table above.

| ops/s (p99) | 1 in flight | 4 in flight | 16 in flight |
|---|---|---|---|
| W2 insert, Zeta 1 node | 15.4 k (10 ms) | **46.9 k** (14 ms) [47.2 k] | **73.7 k** (38 ms) [64.6 k] |
| W2 insert, Postgres 1 node | **24.2 k** (28 ms) | 25.9 k (37 ms) | 25.0 k (90 ms) |
| W2 insert, Zeta 3 nodes | 9.8 k (24 ms) | **25.3 k** (27 ms) [26.9 k] | **47.3 k** (57 ms) [46.1 k] |
| W2 insert, Postgres 3 nodes | **13.5 k** (17 ms) | 13.7 k (61 ms) | 13.8 k (152 ms) |
| W7 transfer, Zeta 1 node | **24.0 k** (12 ms) | **41.4 k** (13 ms) [38.2 k] | **57.5 k** (39 ms) [42.6 k] |
| W7 transfer, Postgres 1 node | 21.0 k (27 ms) | 22.0 k (47 ms) | 21.4 k (85 ms) |
| W7 transfer, Zeta 3 nodes | **14.0 k** (13 ms) | **27.3 k** (25 ms) [26.7 k] | **47.2 k** (38 ms) [36.0 k] |
| W7 transfer, Postgres 3 nodes | 13.3 k (13 ms) | 13.2 k (53 ms) | 13.1 k (191 ms) |

The gain is where the replica thread was the limit: with 16 in flight,
W7 rises by 35% on one node and 31% on three, and W2 by 14% on one.
With 1 or 4 in flight Zeta waits on its commits, not on that thread, and
nothing changes beyond noise. Zeta now does 2.7 times Postgres on W7 and
2.9 times on W2 with one node at 16 in flight, and 3.4 to 3.6 times
against Postgres with two standbys.

## With jemalloc (2026-12-18)

Zeta's cells of the comparison below, rerun after the server moved to
jemalloc (E-0106); Postgres is unchanged, so its numbers stand. Same
command with `zeta1,zeta3`, one run per cell, 2 CPUs per node.

| ops/s (p99) | 1 in flight | 16 in flight | 16 in flight, before |
|---|---|---|---|
| W1 point read, Zeta 1 node | 199 k (1.0 ms) | **274 k** (15 ms) | 226 k |
| W1 point read, Zeta 3 nodes | 198 k (1.0 ms) | **271 k** (15 ms) | 230 k |
| W2 insert, Zeta 1 node | 15.9 k (11 ms) | **78.6 k** (46 ms) | 73.1 k |
| W2 insert, Zeta 3 nodes | 8.1 k (25 ms) | 45.1 k (88 ms) | 48.0 k |
| W7 transfer, Zeta 1 node | 21.9 k (13 ms) | **77.2 k** (31 ms) | 63.5 k |
| W7 transfer, Zeta 3 nodes | 8.8 k (17 ms) | 51.4 k (72 ms)* | 52 k |

\* Two runs of this cell alone afterwards gave 65.1 k and 63.8 k (p99
35-44 ms). In them the leader used 1.4 of its 2 cores, its replica
thread 56% busy and the followers' about 52%: three nodes are bound by
fsync and network latency, not by CPU.

The cells at one in flight came out below the run before. They are set
by fsync latency, which this host's disk moves by half between runs:
interleaved A/B runs on one node (ten rounds each for W2, five for W7)
put jemalloc at 14.6 k against glibc's 15.3 k on W2, within the spread
of either (12.5-21.2 k), and at 32.0 k against 29.1 k on W7. With 16 in
flight, Zeta now does 2.1 times Postgres's reads, and 3.3 and 3.8 times
its W2 and W7 on one node.

## After blob files, replica threads and read gates (2026-12-18)

The same comparison after blob files (E-0102), replica threads (E-0103)
and strong reads served on the request's task under a lease (E-0104),
with W1 added: `WORKLOADS=w1,w2,w7 INFLIGHT=<k> scripts/bench-stage2.sh
20 200000 64 zeta1,zeta3,postgres,pgsync`, one run per cell, 2 CPUs per
node as before (so one replica thread per node, one range).

| ops/s (p99) | 1 in flight | 16 in flight |
|---|---|---|
| W1 point read, Zeta 1 node | **183 k** (1.1 ms) | **226 k** (18 ms) |
| W1 point read, Postgres 1 node | 65 k (3.6 ms) | 130 k (83 ms) |
| W1 point read, Zeta 3 nodes | **184 k** (1.1 ms) | **230 k** (18 ms) |
| W1 point read, Postgres 3 nodes | 65 k (3.7 ms) | 130 k (80 ms) |
| W2 insert, Zeta 1 node | 20.0 k (8 ms) | **73.1 k** (41 ms) |
| W2 insert, Postgres 1 node | **23.6 k** (20 ms) | 24.0 k (74 ms) |
| W2 insert, Zeta 3 nodes | 12.1 k (14 ms) | **48.0 k** (98 ms) |
| W2 insert, Postgres 3 nodes | **12.7 k** (13 ms) | 12.8 k (150 ms) |
| W7 transfer, Zeta 1 node | **28.5 k** (6.5 ms) | **63.5 k** (39 ms) |
| W7 transfer, Postgres 1 node | 17.5 k (23 ms) | 20.1 k (92 ms) |
| W7 transfer, Zeta 3 nodes | **12.2 k** (17 ms) | **52 k** (40-46 ms)* |
| W7 transfer, Postgres 3 nodes | 11.4 k (14 ms) | 9.4 k (235 ms) |

\* In this run the cell gave 32.7 k with a 4 s stall (p99.9 4.0 s);
eight reruns of it alone, with the builds from before and after each of
the night's changes, all gave 50-53 k with p99 39-46 ms, so the stall
is not one of the changes. Its cause is not yet known (T-045).

Against the last table: W1 is new, and reads now run on every core, so
Zeta serves 1.8 to 2.8 times Postgres's reads; W2 with one node and one
in flight rises from 15.4 k to 20.0 k (blob files halve its storage
writes), and W7 with one node from 24.0 k to 28.5 k at one in flight and
57.5 k to 63.5 k at sixteen. Postgres still wins W2 with one request in
flight, where each Zeta commit waits for its own fsync. With 16 in
flight Zeta does 3 times Postgres on W2 and W7 with one node, and 3.7
to 5.5 times against Postgres with two standbys.

## Requests in flight and cores (2026-12-18)

W2 over 8 ranges and 16 keyspaces on one node, with jemalloc, at 2, 4
and 6 CPUs, with 64 clients each keeping 1, 4, 16 or 64 requests in
flight (64 to 4,096 in all). Five rounds, the cells interleaved within
each round, 10 s after a 5 s warm-up; medians, no errors.

| ops/s (p50) | 64 in flight | 256 | 1,024 | 4,096 |
|---|---|---|---|---|
| 2 CPUs | 17.1 k (3.1 ms) | 48.4 k (4.7 ms) | 89.4 k (8.7 ms) | 92.7 k (36 ms) |
| 4 CPUs | 18.2 k (2.7 ms) | 45.0 k (4.8 ms) | 98.0 k (8.5 ms) | 116.8 k (29 ms) |
| 6 CPUs | 18.8 k (3.1 ms) | 45.9 k (4.9 ms) | 96.9 k (8.7 ms) | 117.8 k (29 ms) |

Four and six CPUs give the same throughput at every depth: past four
cores the node is not short of CPU. Per thread at 6 CPUs and 4,096 in
flight (112.7 k ops/s), in shares of one core: the six network threads
89% together, the three storage threads 40%, 32% and 28%, the log
writer 24%, the replica threads 24% down to 6%. That is about 3 cores of
6, with no thread near a full core: the node waits, mostly on the one
log's fsyncs, each of which carries more writes as more requests queue,
which is why 4,096 in flight still adds 20% over 1,024 while p50
triples. Eight ranges on six replica threads are uneven (the busiest
does four times the quietest). At 64 in flight a commit takes about
3 ms, and 8 ranges do slightly less than one range did (20.0 k).

Postgres against Zeta (8 ranges) at the same limits, 4 GiB each,
interleaved, three rounds per cell:

| ops/s (p50) | 64 in flight | 1,024 | 4,096 |
|---|---|---|---|
| Postgres, 2 CPUs | **23.4 k** (2.1 ms) | 25.7 k (38 ms) | 25.3 k (158 ms) |
| Zeta, 2 CPUs | 12.0 k (4.4 ms) | **85.4 k** (8.7 ms) | **93.7 k** (35 ms) |
| Postgres, 4 CPUs | **29.6 k** (1.9 ms) | 26.6 k (37 ms) | 29.5 k (137 ms) |
| Zeta, 4 CPUs | 12.5 k (4.3 ms) | **99.9 k** (8.4 ms) | **117.0 k** (29 ms) |
| Postgres, 6 CPUs | **29.8 k** (2.0 ms) | 27.0 k (37 ms) | 29.4 k (137 ms) |
| Zeta, 6 CPUs | 14.4 k (3.5 ms) | **100.1 k** (8.4 ms) | **117.2 k** (29 ms) |

Postgres stops gaining past 4 CPUs too, at about 30 k, bound by its WAL
flushes. From 1,024 in flight Zeta does 3.3 to 4 times Postgres at a
quarter of its latency. At 64 in flight Postgres does twice Zeta, at
half its latency: one Zeta commit takes 3.5-4.4 ms where Postgres's
takes about 2 ms, on the same disk (T-053). Zeta's cells at 64 in flight
vary (7-25 k across all runs today); this run was at the low end of the
first sweep's 17-19 k.

## One range against six (2026-12-17)

Three Zeta nodes, the dataset spread over 12 keyspaces, run as one range
and as six (`scripts/bench-stage2.sh 20 200000 64 zeta3r`, E-0084). Only
the range count differs. One run each.

| ops/s | 1 range | 6 ranges |
|---|---|---|
| W1 point read | 162 k | **212 k** |
| W2 insert | 9.0 k | 9.3 k |
| W3 update | 8.8 k | 8.6 k |
| W4 index scan | 6.2 k | **12.1 k** |
| W5 mixed | 26.3 k | 27.9 k |

Reads and scans gain because each node now leads some ranges and serves
their reads, where one leader served them all. Writes do not gain: the
nodes share one host disk here, so spreading leaders leaves the total
fsync work the same. Write scaling needs nodes on their own disks.

That first run left leaders where elections put them. Rerun after leaders
were spread by preference (E-0089), so each node led two of the six:

| ops/s | 1 range | 6 ranges, leaders spread |
|---|---|---|
| W1 point read | 154 k | **206 k** |
| W2 insert | 9.8 k | 9.3 k |
| W3 update | 8.8 k | 8.0 k |
| W4 index scan | 6.7 k | **9.9 k** |
| W5 mixed | 27.0 k | 27.3 k |

Writes stay flat with three leaders writing at once, which supports the
shared disk as their limit. The two runs differ by up to a fifth on the
same build (W4), so single runs only show large effects.

## Storage engine against fjall and RocksDB (2026-12-17)

In process on macOS, 1 M keys with 1 KiB values, same memory budget, no
compression, no synced WAL (E-0052). Two rounds.

| ops/s | Zeta | fjall 3.1 | RocksDB 11.8 |
|---|---|---|---|
| load / overwrite | 242–296 k / 156–172 k | 306–311 k / 224–226 k | **766–772 k / 741–742 k** |
| worst write stall | **0.8–3.4 s** | 40–98 ms | 0.2 ms |
| get, 1 / 4 threads | 172–194 k / 552–605 k | 215–222 k / 684–745 k | 212–213 k / 762–779 k |
| scan 100 | 3.5–3.9 k | 7.7–7.9 k | **12.8–13.0 k** |

Our engine loses on stalls (one thread flushes and merges in turn) and on
scans (too many runs), not on the write itself. Neither alternative can
run under the deterministic simulator, so the plan is to close the gap,
not to switch.

## Reading the numbers

- **Reads are Zeta's strength.** Strong point reads come within 8% of
  Redis's and run at 2.7× Postgres's at one request in flight (2.1× at
  16), with a far tighter tail. The leader's lease turns a
  consistent read into a local lookup.
- **Writes are bound by the fsync.** On this host one fsync takes 1–3.5 ms
  and dominates the write path (E-0048); without it the same code does
  57 k writes/s on one node. At one request in flight, inserts still trail Postgres
  (20.4 k against 23.5 k) while updates and the mixed workload are ahead
  of it (W5 37.1 k against 31.3 k, at a quarter of its p99.9); with more
  requests in flight, Zeta's writes pull far ahead.
- **FoundationDB** (E-0056) serves a read from one single-threaded storage
  process, so one `fdbserver` uses little more than 1 of its 2 CPUs. Reads
  are level with TiKV and inserts more than twice as fast, but updates are
  level with a far longer tail, and a 100-record scan is 100 point reads plus a range read,
  so W4 is its weakest workload.
- **The 3-node numbers are pessimistic.** All three nodes share one host
  disk, so their fsyncs contend in a way they would not on separate machines.
- **Noise.** On this shared VM disk, write numbers vary by up to ~40% between
  runs.
