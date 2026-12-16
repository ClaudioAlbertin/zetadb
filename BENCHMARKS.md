# Benchmarks

The current results, summarized. Analysis and history live in
[EVOLUTION.md](EVOLUTION.md) (E-0029, E-0037, E-0038, E-0044, E-0048, E-0049). Raw results are in
`bench-results/*.jsonl`. To reproduce, run `scripts/bench-stage2.sh` (it
needs Docker).

## Setup

- Every database runs in a Linux container (OrbStack VM, arm64), limited to
  **2 CPUs and 2 GiB** per node. The load generator gets 4 CPUs.
- 200 k records with 1 KiB values, one non-unique and one unique secondary
  key. 64 concurrent clients, 20 s per workload after 5 s of warm-up.
- Every system acknowledges a write **only once it is durable**:
  - Zeta: Raft log fsync;
  - Postgres: `synchronous_commit=on`;
  - Redis: AOF with `appendfsync always`;
  - SQLite: WAL with `synchronous=FULL`;
  - TiKV: its default synced Raft log.

Workloads:

| | |
|---|---|
| W1 | point read by primary key |
| W2 | insert, maintaining two secondary keys |
| W3 | update a value |
| W4 | scan of 100 records via the secondary index |
| W5 | mix: 70% W1, 20% W3, 5% W2, 5% W4 |

## Results (2026-12-17, stage 2, main)

Throughput in operations per second, with p99.9 latency in ms in brackets.
Zeta runs on its own LSM engine (E-0046), with paced run writes (E-0049).

| | W1 | W2 | W3 | W4 | W5 |
|---|---|---|---|---|---|
| **Zeta, 1 node** | **176 k** (1.6) | 18.1 k (28) | 13.6 k (18) | 7.2 k (23) | 18.2 k (14) |
| **Zeta, 3 nodes** | **172 k** (1.6) | 7.1 k (39) | 6.9 k (156) | 7.0 k (28) | 11.8 k (24) |
| Postgres 17 | 73 k (71) | 26.5 k (41) | 23.7 k (39) | 8.0 k (94) | 38.8 k (62) |
| Redis 7 | 187 k (1.0) | 12.1 k (29) | 11.3 k (29) | 2.2 k (57) | 13.9 k (26) |
| SQLite (in process) | 108 k (27) | 1.0 k (3,953) | 1.0 k (5,145) | 6.0 k (280) | 2.0 k (1,863) |
| TiKV 8.5, 1 store | 41 k (30) | 4.2 k (45) | 6.1 k (40) | 2.7 k (80) | 9.2 k (69) |

Against the stage-2 baseline on redb (2026-12-16), Zeta's write tails fell
from 90–600 ms to 18–156 ms. SQLite's writes stall behind its single write
lock.

## Asynchronous log (branch, 2026-12-17)

Branch `experiment/async-log` (awaiting approval: it changes consensus)
makes the log durable on its own thread and applies entries as soon as a
majority holds them, so the leader's disk is one vote of three (E-0048).
With paced run writes, two rounds each, same containers:

| | W2 | W3 | W5 |
|---|---|---|---|
| Zeta, 1 node | **27.6–28.3 k** (14–16) | **25.1–25.7 k** (14–15) | 37.5–37.9 k (16–21) |
| Zeta, 3 nodes | 12.5–14.5 k (30–43) | 12.9–13.6 k (19–23) | **29.6–33.2 k** (28–42) |

One node now matches or beats Postgres on writes, with a tighter tail;
three nodes double their writes and nearly triple the mixed workload.

## Reading the numbers

- **Reads are Zeta's strength.** Strong point reads match Redis and run at
  2.3× Postgres with a far tighter tail. The leader's lease turns a
  consistent read into a local lookup.
- **Writes are bound by the fsync.** On this host one fsync takes 1–3.5 ms
  and dominates the write path (E-0048); without it the same code does
  57 k writes/s on one node. On main, writes trail Postgres; the
  asynchronous log closes the gap.
- **The 3-node numbers are pessimistic.** All three nodes share one host
  disk, so their fsyncs contend in a way they would not on separate machines.
- **Noise.** On this shared VM disk, write numbers vary by up to ~40% between
  runs.
