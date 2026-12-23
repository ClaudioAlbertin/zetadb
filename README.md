# Zeta

Zeta is a distributed, strongly consistent key-value database, built to be
the primary system of record for modern applications. It scales
horizontally, survives the loss of a whole availability zone without losing
a committed write, and is designed for low, predictable latency.

Zeta targets the workloads that today default to Postgres or DynamoDB,
including those with the strictest correctness requirements. It is meant to be equally practical to self-host on
Kubernetes and to offer as a managed cloud service.

**Status: early development, not ready for use.** Zeta runs a fixed set
of replicated ranges on one node or more, with transactions across them,
read modes served by any replica, and change feeds. Ranges do not yet
split or move by themselves, and there are no backups. See
[ROADMAP.md](ROADMAP.md).

To use it: the guides to [the Rust client](docs/client.md) and [the Go
client](docs/client-go.md), and [running a Zeta cluster](docs/cluster.md).

## The idea

Most applications know their access patterns: they look records up by id,
by a few secondary keys, and by ranges such as "this tenant's orders, newest
first". They rarely need what makes a relational database hard to operate,
such as SQL, a query planner, and queries that suddenly stop using an index.
Zeta keeps the first and drops the second:
- **Opaque values.** You store bytes; your code owns the schema.
- **Explicit access paths.** Records have a composite primary key and any
  number of secondary indexes, unique or not, which you maintain explicitly
  in each write. Lookups are exact or range scans, always on a key, so every
  query's cost is predictable.
- **Strong consistency by default.** Reads are serializable and never stale,
  and need no special clocks.
- **Atomic single operations**, including all of their index updates.
  Conditional writes give compare-and-set, and transactions span any
  keys, across ranges.
- **Change feeds** stream every change, with watermarks at which a
  consumer holds a consistent copy.

## Goals, in priority order

1. **Correctness.** No acknowledged write is ever lost, and losing a zone
   loses nothing (RPO = 0). Corruption is detected, never returned.
2. **Predictable latency.** A stable p99.9 beats a better median, with no
   background work that causes latency spikes.
3. **Speed and scale.** Beat Postgres on equivalent hardware and durability,
   and scale horizontally with no single leader for the whole cluster.
4. **Operational simplicity.** One Helm chart on Kubernetes, close to zero
   configuration, and automatic recovery from node and zone loss.
5. **Many zones and regions.** Zones are the normal deployment. Across
   regions, losing a whole region loses at most about a second of writes and
   service resumes elsewhere within about a minute.

The full list, with non-goals and principles, is in [SPEC.md §1](SPEC.md).

## How it works

- Each range of keys is a **Raft group** (raft-rs), with three replicas in
  different zones. The Raft log is each node's only write-ahead log; many
  writes share one fsync.
- The leader serves strong reads from a **lease**, without a network round
  trip.
- Clients speak a framed **protobuf** protocol over TCP, find the leader by
  themselves, and retry only what is safe to retry.

Details are in [ARCHITECTURE.md](ARCHITECTURE.md).

## Early numbers

Here is how one replicated range on one node (2 CPUs, 2 GiB, all writes
durable) compares with the same container setup for other databases. 64
clients with one request outstanding each, 200 k records of 1 KiB, 20 s
per workload; operations per second, one run, 2026-12-18 (full results in
[BENCHMARKS.md](BENCHMARKS.md)).

| | Point read | Insert with 2 indexes | Update |
|---|---|---|---|
| Zeta | 177 k | 20.4 k | 15.0 k |
| Postgres 17 | 66 k | 23.5 k | 11.9 k |
| Redis 7 (AOF, fsync always) | 192 k | 14.2 k | 12.7 k |
| TiKV 8.5 (transactional API) | 37 k | 3.8 k | 4.1 k |

With 16 requests outstanding per client, as an application with a
connection pool and many concurrent requests would have (one node, same
setup, one run each, 2026-12-18; Zeta from its rerun with jemalloc,
Postgres from the run that moved its large values to blob files):

| | Point read | Insert with 2 indexes |
|---|---|---|
| Zeta | 274 k | 78.6 k |
| Postgres 17 | 130 k | 24.0 k |

Write numbers on this host vary by up to about 40% between runs, because
they follow the disk's fsync latency. With one request in flight per
client, Postgres still leads on inserts; with more in flight Zeta pulls
well ahead. The full comparison, including three-node clusters, SQLite,
FoundationDB and the earlier history, is in [BENCHMARKS.md](BENCHMARKS.md)
and [EVOLUTION.md](EVOLUTION.md).

## How the project works

Zeta is written **entirely by AI agents**. Humans own the intent (the spec),
and approve a short list of high-stakes changes.

| Document | What it is |
|---|---|
| [SPEC.md](SPEC.md) | What Zeta is. It wins over the code and the tests. |
| [ARCHITECTURE.md](ARCHITECTURE.md) | How the code is built today. |
| [EVOLUTION.md](EVOLUTION.md) | Why things are as they are: every decision, discovery and dead end, append-only. |
| [ROADMAP.md](ROADMAP.md) | The stages and where we are. |
| [TODO.md](TODO.md) | Concrete next steps, deferred work and known issues. |
| [CLAUDE.md](CLAUDE.md) | The rules agents follow. |

Testing is the backbone:
- deterministic simulation of whole clusters (network faults, partitions,
  crashes with torn writes);
- model-based tests against a reference implementation;
- crash-consistency tests;
- benchmarks against other databases in identical containers.

## Building and testing

You need Rust (the version is pinned in `rust-toolchain.toml`) and `protoc`.

```bash
scripts/test-quick.sh
```

This runs formatting, clippy and all tests, in a few minutes. The **full**
tier also needs Docker, for the benchmarks:

```bash
scripts/test-full.sh
```

To start a 3-node cluster locally, run each of these in its own terminal:

```bash
cargo run --release -p zeta-server -- --listen 127.0.0.1:7401 --data n1 --id 1 --peers 1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403
```

```bash
cargo run --release -p zeta-server -- --listen 127.0.0.1:7402 --data n2 --id 2 --peers 1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403
```

```bash
cargo run --release -p zeta-server -- --listen 127.0.0.1:7403 --data n3 --id 3 --peers 1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403
```

Use the Rust client in `clients/rust` or the Go client in `clients/go`.

Building Zeta needs Rust and `protoc`; the tests also need Go.

## License

Not decided yet (SPEC Q-22).
