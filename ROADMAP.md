# Zeta — Roadmap

Zeta is built in stages. Each stage delivers a **reasonable implementation**
that follows the principles in SPEC §1.4, with tests and benchmarks, and takes
it to **roughly 60–80%**: far enough to confirm or correct the direction. Full
optimization comes later, once more of the system exists. Each stage ends with
EVOLUTION entries recording what it taught us.

Stages are ordered so that each one builds on the previous one and nothing
needs retrofitting. Above all, the testing infrastructure, especially
deterministic simulation, grows with the code from the start.

| Stage | Theme | Status |
|---|---|---|
| 1 | Single-node MVP: data model, storage, wire protocol | first pass done (2026-12-16) |
| 2 | Replication: one Raft group over 3 nodes, log-based write path | next |
| 3 | Multiple ranges, timestamps and transactions | — |
| 4 | Read modes and change data capture | — |
| 5 | Kubernetes and operations | — |
| 6 | Performance and hardening | — |

---

## Stage 1 — Single-node MVP

**Goal:** prove out the data model, key encoding, API and wire protocol on one
node, with durable storage and a test harness that later stages extend.

In scope:
- **Encoding.** Order-preserving tuple encoding (R-DATA-4..6).
- **Data model.** Keyspaces and indexes. Records with a value, a key set and a
  version (R-DATA-1..3, R-DATA-7, R-DATA-9).
- **Operations.** `put`, `get`, `delete`, `add_keys`, `remove_keys`, `get_by`
  and `scan` (primary or index; range or prefix; either direction; limit and
  cursor), with conditions (R-API-1), limits (R-DATA-8) and atomic
  single-record writes, including index entries (R-API-2).
- **Storage.** A provisional storage engine behind a trait, with group commit.
  It runs on a simulated disk in tests. This is a stepping stone, not the
  answer to Q-5.
- **Network.** The native protocol: our own framing around protobuf bodies
  (R-WIRE-1). A server binary and a Rust client.
- **Bounded server.** Request deadlines (R-API-3) and load shedding on bounded
  queues (R-LAT-2).

Tests:
- the reference model, with randomized model-based tests (R-VER-1);
- crash consistency on a simulated disk (R-VER-5);
- tests of the tuple encoding.

Benchmarks:
- W1–W5 against one node over the network;
- the same workloads against single-node Postgres, with
  `synchronous_commit=on`, in Docker on the same machine.

This is a sanity baseline only. It is not R-PERF-1, which needs replication on
both sides.

Out of scope: replication, multiple ranges, multi-record transactions, CDC,
read modes, HLC and MVCC.

### Stage 1 outcome (see E-0026..E-0032)

Everything in scope was built, apart from consistent multi-page scans, which
moved to stage 4. Main findings:

- **The data model, encoding, protocol and reads work.**
  - Point reads beat Postgres: 241k against 163k ops/s; p99.9 of 2 ms against
    35 ms.
  - Scans are on par with Postgres and have a much better tail.
- **Writes lose to Postgres by 5–8×, because of redb's commit.** Every
  durable commit of the copy-on-write tree costs about 10–20 ms.
  - Without fsync, the same write path does 76–106k ops/s.
  - Durability must therefore come from an append-only log, not from tree
    commits. That is the first thing stage 2 builds.

## Stage 2 — Replication (one range, 3 nodes)

- **The write path first.** The Raft log becomes the durable write-ahead log.
  The state machine (the tree) commits without fsync, and checkpoints are
  paced and bounded (R-LAT-3). Repeat the stage 1 write benchmarks.

- **Raft core.** Raft via `raft-rs` (R-IMPL-5), inside a node core that does no
  I/O of its own and that the simulator drives.
- **Simulator.** Deterministic simulation of a whole cluster: network, disks,
  clocks, crashes and partitions (R-VER-2).
- **Availability.**
  - Leaseholder reads with a ReadIndex fallback (R-HA-2).
  - Automatic failover (R-HA-3) and leadership transfer on shutdown (R-HA-4).
  - Zone-aware replica placement (R-HA-1).
- **Verification.** A linearizability checker for single-range histories
  (R-VER-3, partial).
- **Benchmarks.** Write latency with 3 replicas (with injected latency between
  zones), and failover time.

## Stage 3 — Multiple ranges, timestamps and transactions

- **Ranges.** Ranges and the partition map (a meta range). Automatic splits
  by size and by load (R-PART-1..2).
- **Routing.** Smart client routing, with forwarding by any node (R-WIRE-2).
- **Timestamps.** HLC timestamps and MVCC in storage (R-TXN-7, R-STOR-4).
- **Transactions.**
  - Cross-range parallel commit (R-TXN-6).
  - The `txn` API (R-TXN-1..4).
  - Global secondary indexes that stay consistent across ranges (R-DATA-10).
- **Reads.** Multi-range strong reads, with at most one extra round.
- **Verification.** A checker for the full guarantee in R-CONS-1, including the
  permitted R-CONS-7 anomaly, with large clock skew injected.
- **Benchmarks.** W6, and how throughput scales with node count.

## Stage 4 — Read modes and CDC

- **Snapshots and follower reads.**
  - Closed timestamps.
  - Follower reads in the `session`, `bounded` and `as_of` modes
    (R-CONS-3..6).
  - Consistent multi-page scans (R-CONS-2).
- **Change data capture.**
  - Subscribe, resume, watermarks and retention.
  - "Snapshot, then stream" bootstrap (R-CDC-1..6).
  - CDC conformance tests (R-VER-7).

## Stage 5 — Kubernetes and operations

- **Deployment.** The Helm chart, with bootstrap through DNS and zone
  detection (R-K8S-1..5).
- **Operations.**
  - Rebalancing and leader balancing.
  - `zeta zone evacuate` (R-HA-5).
  - Graceful drains.
- **Interfaces.** Metrics, the status endpoint and the gRPC gateway (R-OBS-*,
  R-WIRE-3, R-WIRE-5).
- **Benchmarks.** The real R-PERF-1 comparison on a 3-zone cluster: against
  Postgres with a synchronous standby.

## Stage 6 — Performance and hardening

- **Storage.** Decide the storage engine (Q-5) from what earlier stages
  measured.
- **Execution model.** Thread-per-core execution and io_uring, and a
  zero-allocation hot path (R-EXEC-*).
- **Gates.** Latency gates and the accelerated soak (R-PERF-3).
- **Product.** Security (Q-8), and clients in other languages (Q-15).
