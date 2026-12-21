# Zeta

Zeta is a distributed, strongly consistent key-value database, built to be
the primary system of record for modern applications. It scales
horizontally, survives the loss of a whole availability zone without losing
a committed write, and is designed for low, predictable latency.

Zeta targets the workloads that today default to Postgres or DynamoDB,
including those with the strictest correctness requirements. It is meant
to be equally practical to self-host on Kubernetes and to offer as a
managed cloud service.

**Status: early development, not ready for use.** A cluster runs on one
node or three, with a fixed set of replicated ranges (every node holds a
copy of each), transactions across them, four read modes served by any
fresh-enough replica, change feeds, a Helm chart, and commands to remove
nodes and evacuate a zone. Ranges do not yet split or move by
themselves, and there are no backups. See [ROADMAP.md](ROADMAP.md).

To use it: [the client guide](docs/client.md) and [running a Zeta
cluster](docs/cluster.md). The website's source is in [site/](site/).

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
  Conditional writes give compare-and-set, bounded atomic add changes
  counters and balances with no read first, and transactions span any
  keys, across ranges.
- **Change feeds** stream every change, with watermarks at which a
  consumer holds a consistent copy.

In Rust, a record with a unique email index, written once and found two
ways:

```rust
db.create_keyspace("users", &[IndexDef::new("by_email", true)]).await?;

db.write(&WriteOp::Put {
    keyspace: "users".into(),
    pk: tuple![1u64],
    value: br#"{"name":"Ada"}"#.to_vec(),
    keys: Some(vec![IndexKey::new("by_email", tuple!["ada@example.com"])]),
    cond: Some(Condition::NotExists),
}).await?;

let ada = db.get("users", &tuple![1u64]).await?;
let same = db.get_by("users", "by_email", &tuple!["ada@example.com"]).await?;
```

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
  writes share one fsync. A write is acknowledged once a majority has it
  on disk; a provisional `--ack memory` setting acknowledges once it is in
  a majority's page cache instead.
- The leader serves strong reads from a **lease**, without a network round
  trip. Commit timestamps come from hybrid logical clocks, so
  cross-range transactions need no timestamp service, and any replica
  that is fresh enough serves the relaxed read modes.
- Storage is Zeta's own **LSM engine**, with MVCC and values of 512 bytes
  or more in separate blob files. In our tests it writes about twice as
  fast as RocksDB, with under half its write amplification for 1 KiB
  values.
- Clients speak a framed **protobuf** protocol over TCP, find the leader by
  themselves, and retry only what is safe to retry.

Details are in [ARCHITECTURE.md](ARCHITECTURE.md).

## Early numbers

One Zeta node against one Postgres 17, each in a container with 2 CPUs
and 2 GiB, every write durable before it is acknowledged. 200 k records
of 1 KiB, 64 clients with one request outstanding each; medians of three
interleaved rounds, 2026-12-21. Operations per second, p99 latency in
brackets.

| | Zeta | Postgres 17 | Zeta ÷ Postgres |
|---|---|---|---|
| Point read | 196.1 k (1.0 ms) | 73.5 k (1.9 ms) | 2.7× |
| Insert with 2 indexes | 33.3 k (6.5 ms) | 26.0 k (27.7 ms) | 1.3× |
| Update | 29.8 k (6.5 ms) | 11.7 k (38.2 ms) | 2.5× |
| Scan of 100 via an index | 8.6 k (15.3 ms) | 8.1 k (81.7 ms) | 1.07× |
| Mixed, 70% reads | 52.3 k (5.4 ms) | 33.2 k (35.4 ms) | 1.6× |
| Ledger transfer | 23.7 k (11.3 ms) | 21.0 k (31.9 ms) | 1.13× |

Postgres ran the transfer as one SQL statement, which favours it; it now
runs as an interactive transaction, as applications write it, and has
yet to be measured that way. The gap widens under pressure (one run
each, earlier builds):
- **Hot accounts:** with transfers concentrated on a few accounts, Zeta
  did 26.5 k a second against Postgres's 4.4 k (p99 7.7 ms against
  291 ms), because its atomic adds do not wait on row locks.
- **Requests in flight:** with 16 outstanding per client, Zeta inserted
  78.6 k records a second against 24.0 k.
- **Three nodes:** with a majority commit on both sides (Postgres with
  two synchronous standbys), 45.1 k inserts a second against 12.8 k.

Write numbers on this host vary by up to about 40% between runs, because
they follow the disk's fsync latency. The comparison with Redis, TiKV,
FoundationDB and SQLite, the storage engine against RocksDB, and
the history are in [BENCHMARKS.md](BENCHMARKS.md) and
[EVOLUTION.md](EVOLUTION.md).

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

Use the Rust client in `crates/zeta-client`. Clients for other languages,
starting with Go, are planned.

## License

Not decided yet (SPEC Q-22).
