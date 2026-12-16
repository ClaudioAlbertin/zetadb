# Redis, Valkey, Dragonfly and KeyDB: what Zeta can learn from them

Zeta is a distributed, Raft-replicated key-value database in Rust (fsynced Raft log as the only WAL, own LSM engine, deterministic simulation). Date: 2026-12-17.

## Method and confidence

I read the pages linked inline (Dragonfly's dashtable and shared-nothing docs, the Dragonfly snapshot blog, the Valkey 8 I/O threading blog). Everything else is from memory of the Redis/Valkey/Dragonfly/KeyDB documentation and papers and is marked **[unverified]**. My own reasoning is marked **[analysis]**. No benchmark was run. Vendor numbers are flagged as such. Dragonfly's VLL doc page did not name VLL, so VLL details are from the paper (He, Zhang, Zhang, Ren, "VLL: a lock manager redesign for main memory database systems", VLDB Journal 2015) **[unverified]**.

## 0. Overview

```
 Redis (classic)                 Valkey 8                      Dragonfly
 +------------------+            +-----------------------+     +-------------------------------+
 | main thread:     |            | main thread: execute  |     | N threads, each = proactor    |
 | epoll, parse,    |            |  commands, owns data  |     |  (io_uring) + shard of data   |
 | execute, write   |            | I/O threads: read,    |     |  fibers: one per connection   |
 | (one core)       |            |  parse, write, free,  |     |  dashtable per shard          |
 +--------+---------+            |  epoll (offloaded)    |     |  coordinator fiber sends      |
          | fork()               +-----------+-----------+     |  messages to owner shards     |
          v                                  | fork()          |  VLL for multi-key txns       |
  child writes RDB (COW)                     v                 |  versioned snapshot, no fork  |
  AOF: append + fsync policy         child writes RDB          +-------------------------------+

 KeyDB: Redis fork with N full worker threads sharing one keyspace under a global-ish lock,
        active-active replication [unverified].
```

## 1. Threading and networking models

### 1.1 Redis: one thread does everything

- Command execution is single-threaded by design: no locks, atomic commands, and one core's worth of throughput. The older threaded-I/O option (Redis 6) offloads socket read/write only. **[unverified]**
- Widely quoted single-core numbers: roughly 100-200 k ops/s per core for small GET/SET without pipelining, bounded by syscalls rather than by the hash table; pipelining gives several times more. **[unverified, vendor docs `redis-benchmark`]**
- Zeta's own cross-database benchmark in BENCHMARKS.md contains Redis; use it, not the folklore.

### 1.2 Valkey 8: threaded I/O, single-threaded execution

Source: https://valkey.io/blog/unlock-one-million-rps/ (Valkey project blog, i.e. vendor-adjacent).

- I/O threads take jobs from the main thread: reading and parsing, writing replies, polling (`epoll_wait`) and freeing memory. Command execution stays on the main thread. The main thread scales the number of active I/O threads with load and keeps each client on one thread for locality.
- Offloading `epoll_wait` mattered: it took over 20% of the main thread's time when done there.
- Result on AWS C7g.16xlarge, 8 I/O threads, 3 M keys, 512-byte values, 650 clients, SET: about 360 k to 1.19 M requests/s (+230%), average latency 1.79 ms to 0.54 ms. The authors say this includes a separate prefetching change. This is a project benchmark on a 64-vCPU machine; do not compare with Zeta's 2-CPU container.
- Lesson **[analysis]**: parsing, syscalls and memory freeing are the real per-request cost for in-memory stores; the data structure operation is cheap. For Zeta the analogue is that the network and (de)serialisation thread, not the engine, becomes the first bottleneck once the log is group-committed.

### 1.3 Dragonfly: shared-nothing, thread-per-core

Source: https://github.com/dragonflydb/dragonfly/blob/main/docs/df-share-nothing.md and the helio library.

- The keyspace is split into N shards, N at most the thread count, each owned by exactly one thread. Threads interact only by message passing, no locks. Each connection is bound to one thread for life and runs as a fiber. A coordinator fiber hashes keys and sends messages to the owning shards.
- Networking uses helio, a fiber library over io_uring (epoll fallback) **[unverified for fallback]**. The docs say a single instance scales vertically to millions of requests per second; the doc gives no numbers itself.
- Dragonfly's own published comparison claims about 25x Redis throughput on large machines (about 3.8 M ops/s on c6gn.16xlarge against ~150 k for one Redis process) **[unverified, vendor benchmark, I could not load the page]**. The honest reading: it beats a single-threaded Redis by roughly the core count, which is not the fair comparison (a Redis Cluster with one process per core exists).
- Cost of the model: multi-key operations across shards need a coordinator and extra latency/CPU (the doc admits "some added CPU and latency").
- Zeta relevance **[analysis]**: Zeta already hash-partitions keys into ranges and runs Multi-Raft. Pinning each range (or a group of ranges) to a thread with no shared mutable state is the same idea, and the deterministic-simulator rule (injected threads) fits message passing much better than locks. This is the strongest architectural idea in this family. Risk: one Raft log per node shared by ranges means a shared log writer, which is fine as a single dedicated I/O actor receiving messages.

### 1.4 KeyDB

- Fork of Redis adding multiple worker threads that all accept connections and execute commands against the shared keyspace guarded by a lock (spinlock around command execution), plus active-active replication and MVCC-style non-blocking reads **[unverified, from README]**. Vendor claims of 5x Redis on one node **[unverified]**. Development has slowed since the Snap acquisition **[unverified]**. Take-away: bolting threads onto a single-threaded core with coarse locking gets limited scaling; both Valkey (execution on one thread) and Dragonfly (partitioning) concluded differently.

### 1.5 Garnet network layer

Covered by the Tsavorite note in another file; skip.

## 2. Data structures

- **Dashtable** (https://github.com/dragonflydb/dragonfly/blob/main/docs/dashtable.md, based on the Dash paper for persistent memory): a directory of segments; a segment has 56 regular and 4 stash buckets of 14 slots (840 records). Insert goes to the home bucket, then the neighbour, then the stash; a full segment splits and only two segments are touched, so growth is incremental and has no rehash spike.
- Overhead 6-16 bytes per item (about 19 at full load) against 16-32 for Redis's chained dict (24-byte entry plus 8-byte bucket pointers, and a second table during resize, about 48N bytes transient). Doc's test: 20 M small items, Dragonfly 1.0 GB in 10.8 s single-threaded, Redis 6 1.73 GB in 16.0 s; with 8 threads Dragonfly 2.43 s. These are author tests in a doc, not independent.
- **[analysis]** Zeta's memtable is a `BTreeMap` with versions, which is ordered (needed for scans). Dashtable is unordered, so it cannot replace it, but it is a good model for the *block index / key-to-location hash* and for any hash-only structure (the lock table, the per-range transaction table, a key-value cache). Its incremental split is the pattern to copy anywhere an in-memory table must grow without a stall.

## 3. Persistence and snapshots

### 3.1 Redis RDB and AOF **[unverified, standard Redis docs]**

- RDB: `fork()`, child serialises the dataset using copy-on-write pages. Costs: the fork itself blocks the main thread for time proportional to page-table size (tens of ms per 10 GB are commonly reported), and under write load COW can inflate memory up to 2x. Dragonfly's blog quotes a 40 GB Redis instance needing up to another 40 GB during BGSAVE (https://www.dragonflydb.io/blog/balanced-vs-unbalanced, vendor).
- AOF: append commands, `appendfsync always | everysec | no`. `always` fsyncs per event-loop batch; `everysec` can lose about a second (so no RPO = 0). AOF rewrite forks again. Redis 7 splits AOF into a base RDB plus incremental files with a manifest (multi-part AOF). Redis's WAIT command gives replica acknowledgement but the replication is asynchronous, so there is no durable consensus: this is the key difference from Zeta's RPO = 0.

### 3.2 Dragonfly: snapshot without fork

Source: https://www.dragonflydb.io/blog/balanced-vs-unbalanced (vendor blog) and the dashtable doc.

- Each entry carries a version; a snapshot takes the next global version and serialises entries older than it, one bucket at a time inside a fiber. A write to a not-yet-serialised bucket first pushes that bucket out to the serialiser, so every entry is written exactly once at its snapshot-time value. Memory overhead stays flat, whatever the dataset size; the dashtable doc says peak memory showed no visible spike while Redis peaked near 3x in its test.
- **[analysis]** This is the in-memory analogue of an LSM or COW B-tree snapshot, where immutability gives it for free. Zeta's engine already has immutable SSTs, so a Raft snapshot is cheap (hard-link the file set at an applied index). The lesson is the *write-before-modify push* for the memtable only, and the principle "snapshot = version + lazy copy, never fork". Never use `fork()` in Zeta (it also breaks the simulator).
- Dragonfly also offers a journal-based replication stream and a per-shard "flow" for snapshot threads (one file per shard) **[unverified]**.

## 4. Transactions across shards: VLL

- VLL (very lightweight locking) replaces a lock table with per-key counters of pending readers/writers kept on the key's own record and a per-shard queue of transactions in arrival order; a transaction that cannot immediately take all its locks waits in order. Dragonfly's variant gives multi-key commands, Lua scripts and MULTI/EXEC strict serialisability using a global transaction id obtained from an atomic counter: every shard schedules the transaction in id order, executes when its turn comes, and a coordinator waits on all shards **[unverified, from the Dragonfly design talks and VLL paper]**.
- Dragonfly applies this to a single process; it has no distributed consensus per transaction. Zeta's cross-range transactions run over Raft; the relevant takeaway is deterministic ordering by id to avoid lock tables and deadlock handling, as in Calvin. **[analysis]** Not a near-term item.

## 5. Testing practice

- Redis tests are Tcl scripts running a real server; Valkey and Dragonfly use Python/pytest plus Jepsen-style external tests for replication **[unverified]**. Neither has deterministic simulation, and Redis Cluster/failover correctness has been the subject of several Jepsen findings (Redis-Raft analysis, 2020, found many bugs in an early Raft module: https://jepsen.io/analyses/redis-raft-1b3fbf6 **[unverified link, from memory]**). Nothing here that Zeta's DST does not exceed.

## 6. Benchmarks

| Claim | Hardware | Workload | Who | Comparable? |
|---|---|---|---|---|
| Valkey 8: 1.19 M rps, 0.54 ms avg | C7g.16xlarge (64 vCPU), 8 I/O threads | SET, 512 B, 650 clients, no persistence stated | Valkey project | No, big machine, in-memory only |
| Dragonfly ~25x Redis | c6gn.16xlarge **[unverified]** | memtier GET/SET | Dragonfly vendor | No |
| Dashtable 1.0 GB vs 1.73 GB, 20 M items | author laptop/server unspecified | insert only | Dragonfly doc | Only qualitatively |

How Zeta could benchmark them itself: all are servers; run in Docker on Linux (`valkey/valkey`, `docker.dragonflydb.io/dragonflydb/dragonfly`, `redis`). Dragonfly needs a recent kernel (5.10+ for io_uring) **[unverified]**. Fair comparison with Zeta needs durability: Redis/Valkey `appendonly yes`, `appendfsync always` (otherwise there is no fsync per ack); Dragonfly has a `--df_snapshot_format`/ journal but no fsync-per-write mode I could confirm **[unverified]**, so it cannot give RPO = 0 and should be shown as a non-durable upper bound only. Use 1 KiB values, no compression, single node (they have no consensus), and name the durability gap in every table. No maintained Rust embedding exists: they are only reachable by the `redis` client crate (MIT/BSD).

## 7. What Zeta should take (ranked)

1. **Shared-nothing, message-passing per-range execution** (Dragonfly). Evidence: Dragonfly docs, Valkey's finding that the main thread saturates on I/O. Effect: throughput per core and tail latency (no lock contention); fits the simulator. Effort: large, an architecture decision (needs SPEC change). No on-disk or wire change.
2. **Offload parsing, syscalls and memory freeing from the thread that drives Raft and apply** (Valkey 8). Evidence above (epoll was 20% of a thread). Effect: throughput. Effort: medium. No format change. Complements the TiKV lesson of never blocking the raft thread.
3. **Incremental-split hash table for any in-memory hash structure** (dashtable) to avoid resize pauses and per-entry allocations (R-EXEC-2). Effect: tail latency, memory. Effort: small to medium. Only if a profile shows a hash table in the hot path.
4. **Version-stamped lazy snapshot, never fork** (Dragonfly). Zeta's immutable SSTs already provide this for the engine; keep it that way when designing Raft snapshots and any memtable snapshot. Effort: none now.
5. **Per-batch fsync grouping as AOF `always` does**: already in Zeta (group commit); confirms the design.

## 8. What Zeta should not take

- `fork()`-based persistence, `appendfsync everysec` semantics, asynchronous replication, or a single global mutex around execution (KeyDB). They conflict with RPO = 0, tail-latency goals and the simulator.
- An unordered-only keyspace: Zeta needs ordered scans.
- Hibernation of the model "one process per core cluster" operationally: Dragonfly and Valkey need user thread tuning; Zeta must choose automatically.

## 9. Adopting outright

Not applicable as storage engines (in-memory, no durable consensus, C/C++ with threads and `fork`). None can run under Zeta's simulator.
