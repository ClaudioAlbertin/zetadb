# Benchmarks

The current results, summarized. Analysis and history live in
[EVOLUTION.md](EVOLUTION.md) (E-0029, E-0037, E-0038). Raw results are in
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

## Results (2026-12-16, stage 2)

Throughput in operations per second, with p99.9 latency in ms in brackets.

| | W1 | W2 | W3 | W4 | W5 |
|---|---|---|---|---|---|
| **Zeta, 1 node** | **161 k** (1.6) | 18.5 k (208) | 13.5 k (90) | 7.9 k (26) | 20.6 k (17) |
| **Zeta, 3 nodes** | **168 k** (1.6) | 6.6 k (349) | 7.0 k (598) | 7.4 k (24) | 8.0 k (64) |
| Postgres 17 | 69 k (65) | 23.3 k (44) | 23.6 k (32) | 7.6 k (96) | 36.4 k (63) |
| Redis 7 | 174 k (1.2) | 13.8 k (106) | 24.2 k (15) | 2.0 k (75) | 14.0 k (22) |
| SQLite (in process) | 109 k (20) | 1.1 k (3,942) | 1.2 k (5,337) | 6.7 k (211) | 1.1 k (1,236) |
| TiKV 8.5, 1 store | 38 k (26) | 4.4 k (57) | 5.7 k (141) | 1.7 k (129) | 8.7 k (133) |

SQLite scans ran at 80 k/s on a smaller database in an earlier run. Here
they ran after the insert workload had grown the file, with writers
holding its single write lock.

## Reading the numbers

- **Reads are Zeta's strength.** Strong point reads match Redis and run at
  2.3× Postgres with a far tighter tail. The leader's lease turns a
  consistent read into a local lookup.
- **Writes trail Postgres, and the write tail is the main weakness.**
  - Every 64 MiB of writes, the state machine's storage engine (redb) blocks
    for about 190 ms while it checkpoints, which accounts for the p99.9 and
    p99.99 spikes.
  - The fix is a storage engine that makes state durable in the
    background (ROADMAP, "Storage decision").
- **The 3-node numbers are pessimistic.** All three nodes share one host
  disk, so their fsyncs contend in a way they would not on separate machines.
- **Noise.** On this shared VM disk, write numbers vary by up to ~40% between
  runs.
