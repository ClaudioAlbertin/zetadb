# Zeta — Architecture

> How Zeta is built. [SPEC.md](SPEC.md) says **what** Zeta must do;
> [EVOLUTION.md](EVOLUTION.md) says **why** it is the way it is and how it got
> there; [ROADMAP.md](ROADMAP.md) says **what comes next**. This file describes
> the implementation **as it is today**, plus the intended shape where that
> already constrains today's code. Update it in the same change as the code it
> describes.

**Current state: stage 1, a single-node MVP.** Replication, multiple ranges,
transactions, CDC and read modes do not exist yet (see ROADMAP).

## 1. Overview

```
            client application
                   │  zeta-client (Rust): one multiplexed TCP connection per Client
                   ▼
   ┌──────────────────────────── zeta-server ─────────────────────────────┐
   │  connection task: read frames ─► per-request task (≤1024 in flight)  │
   │        │                                   │                         │
   │        │ reads: run inline on a            │ writes: try_send into   │
   │        │ storage snapshot                  │ bounded queue (8192)    │
   │        ▼                                   ▼                         │
   │   Db::get / get_by / scan          writer thread: drain ≤1024 jobs,  │
   │                                    one Db::write_batch = one commit  │
   └────────┬───────────────────────────────────┬─────────────────────────┘
            ▼                                   ▼
   ┌──────────────────────────── zeta-core ───────────────────────────────┐
   │  Db: catalog, data model, index maintenance, validation, limits      │
   │  layout: records and index entries → one ordered byte keyspace       │
   │  store: the only module that touches redb                            │
   └────────────────────────────────┬─────────────────────────────────────┘
                                    ▼
                redb (copy-on-write B-tree) on a file, or on SimDisk in tests
```

## 2. Crates

| Crate | Responsibility | Depends on |
|---|---|---|
| `zeta-core` | Tuple encoding, data model, engine (`Db`), storage wrapper, reference model, simulated disk, deterministic PRNG. **No async runtime, no direct I/O** except through the storage backend handed to it, so it runs under simulation (R-EXEC-3). | redb |
| `zeta-proto` | The `.proto` schema (the published API), frame header, conversions between wire messages and core types. | zeta-core, prost, bytes |
| `zeta-server` | Network shell: accepts connections, decodes requests, enforces deadlines and bounded queues, runs the writer thread. | zeta-core, zeta-proto, tokio |
| `zeta-client` | Rust client: multiplexed requests over one connection, deadlines. | zeta-core, zeta-proto, tokio |
| `zeta-bench` | Closed-loop load generator for workloads W1–W5 against Zeta or Postgres. | zeta-client, tokio-postgres, hdrhistogram |

Rule: the async runtime (tokio) lives only in shells (`zeta-server`,
`zeta-client`, `zeta-bench`). Anything that must be deterministic belongs in
`zeta-core` and takes its I/O, time and randomness as inputs.

## 3. Data model implementation

### 3.1 Keys

Tuples (`tuple.rs`) use a self-describing, order-preserving encoding:
tag byte per component, escaped variable-length bytes/strings, fixed-width
big-endian numbers with sign/float transforms. All tags are in `0x05..0xFF`,
which reserves bytes below `0x05` as separators for the storage layout and
makes `0xFF` an upper bound for "everything extending this prefix". The
structural `Ord` on `Tuple` is implemented independently of the encoding, and
tests check that the two agree.

### 3.2 Storage layout (`layout.rs`)

Everything lives in **one ordered byte keyspace** (R-PART-1), so that later
stages can split it into ranges without changing formats:

| Entry | Key | Value |
|---|---|---|
| Record | `ks_id(u32) · 0u16 · enc(pk) · 0x02` | `StoredRecord`: format byte, version, key set, value |
| Unique index entry | `ks_id · idx_id(u16) · enc(key) · 0x02` | `enc(pk)` |
| Non-unique index entry | `ks_id · idx_id · enc(key) · 0x02 · enc(pk)` | empty |
| Catalog | `0u32 · 0u16 · name` | `KeyspaceDef` |
| Metadata | `0u32 · 1u16 · name` | e.g. `last_version` |

The `0x02` separator after a key makes exact lookups never match longer keys
and sorts a tuple before its extensions. Tuple bounds map to byte bounds in
`layout::storage_bounds` (prefix semantics, see SPEC R-DATA-6).

Each record stores its own key set, so deletes and key-set replacements can
remove stale index entries without the client listing them (R-DATA-3).

### 3.3 Write path

`Db::write_batch(ops)` runs one redb write transaction:

1. Per op, **validate everything first** (keyspace, keys, limits, the
   condition, existence, unique constraints), then mutate. A failed op leaves
   no trace and does not affect the others in the batch.
2. Versions come from **one counter per database** (`last_version`, persisted
   in the same transaction).
3. Commit durably (fsync). Only then are callers acknowledged.

The server's writer thread drains up to 1024 queued writes into one batch
(group commit), so one commit serves many requests. Catalog changes are
committed on their own.

### 3.4 Read path

Reads take a redb read snapshot and run on the connection's tokio task.
They are concurrent with each other and with the writer. Index scans read the
index entries in order, then fetch each record by primary key from the same
snapshot. Cursors are the last storage key returned; a page is consistent, but
**separate pages are separate snapshots** for now (R-CONS-2 is not yet met).

### 3.5 Storage engine: redb, provisionally

redb is a stepping stone (SPEC Q-5, E-0027). It is confined to `store.rs`.
Settings: `Durability::Immediate`; **quick-repair on** (bounded recovery time,
E-0028). Known limit: write throughput is bound by the cost of each durable
commit (E-0029). The planned fix comes with replication: the Raft log becomes
the durable write-ahead log, state-machine commits stop fsyncing, and
checkpoints are paced.

## 4. Wire protocol

Defined in `crates/zeta-proto/proto/zeta/v1/zeta.proto`. Frames: 16-byte
header (`u32 length · u64 request id · u16 type · u16 flags`) plus one
protobuf message. Requests are multiplexed and may complete out of order.
Bytes fields decode to `bytes::Bytes` (no copy out of the receive buffer); the
conversion into core types currently copies values once.

## 5. Bounding and overload (R-LAT-2, R-API-3)

| Resource | Bound | When exceeded |
|---|---|---|
| Frame size | 8 MiB | connection closed |
| Requests in flight per connection | 1024 | server stops reading the socket (TCP backpressure) |
| Write queue | 8192 jobs | `Overloaded`, immediately |
| Writes per commit | 1024 | rest wait for the next commit |
| Request deadline | client-set, default 5 s | `DeadlineExceeded`; expired writes are never applied |
| Scan page | 1000 records or 4 MiB | page ends; cursor returned |

## 6. Testing architecture

| Test | Where | What it proves |
|---|---|---|
| Encoding properties | `tuple.rs` unit tests | encoding order = structural order; round-trips |
| Model-based | `zeta-core/tests/model_based.rs` | random op sequences give identical results in the engine and the reference model (`model.rs`), including errors, versions, paging |
| Crash consistency | `zeta-core/tests/crash.rs` | on `SimDisk`, crashes at arbitrary I/O points (including mid-commit, torn writes) recover to exactly a committed prefix; acknowledged writes survive |
| End-to-end | `zeta-server/tests/e2e.rs` | real sockets: operations, concurrency, deadlines |
| Benchmarks | `zeta-bench`, `scripts/bench-*.sh` | W1–W5 vs Postgres in identical containers |

`SimDisk` implements redb's `StorageBackend`: writes are volatile until
`sync_data`; a crash keeps the durable image plus a random subset of
unsynced writes (torn at 512-byte sectors); `arm_failure(n)` fails all I/O
after `n` operations. Every random choice comes from `SimRng` and one seed;
`ZETA_SEED=n` reproduces a failure, `ZETA_TEST_SCALE=k` multiplies the seed
count (the full tier uses 20).

Tiers (SPEC §10.1): `scripts/test-quick.sh` (~30 s today),
`scripts/test-full.sh` (scaled tests plus the Postgres benchmark).

## 7. Build and run

- Toolchain pinned in `rust-toolchain.toml`.
- `cargo run -p zeta-server --release -- --listen 127.0.0.1:7400 --data zeta.redb`
- Linux binaries for benchmarks: `scripts/build-linux.sh` (builds in Docker).
- Benchmarks: `scripts/bench-stage1.sh [duration] [records] [concurrency]`;
  results are appended to `bench-results/*.jsonl`.
