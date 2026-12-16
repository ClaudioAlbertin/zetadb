# Redpanda: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, fsynced Raft log as the only WAL, deterministic simulation). Date: 2026-12-17.

## Method and confidence

Read: Redpanda architecture docs (https://docs.redpanda.com/current/get-started/architecture/), the thread-per-core and memory article (https://www.redpanda.com/blog/tpc-buffers), "Simplifying Redpanda Raft implementation" (https://redpanda.com/blog/simplifying-raft-replication-in-redpanda), the write-caching benchmark post (https://redpanda.com/blog/write-caching-performance-benchmark), Jack Vanlightly's independent re-run (https://jack-vanlightly.com/blog/2023/5/15/kafka-vs-redpanda-performance-do-the-claims-add-up), and Confluent's comparison page (https://www.confluent.io/blog/redpanda-kafka-confluent-comparison/). Not read: the C++ source, Redpanda's original 1 GB/s post (I relied on Vanlightly's and the search summaries for its claims), and the per-release docs for flush defaults. Items from memory are **[unverified]**; my reasoning is **[analysis]**. The fetch tool summarises pages, so figures are as reported by the summary.

## 0. Overview

```
 Kafka API clients  --->  core 0 (accepts connection)
                            | partition router (SPSC queue between cores)
                            v
 +------ one process, one pinned thread per core (Seastar reactor) ------------+
 | core k owns partitions {p}: Raft group per partition, its own log segments, |
 |   memory (heap split per core), network polling, async disk I/O, timers     |
 |   write path: batch -> leader append  || send AppendEntries to followers    |
 |   ack=-1: majority has flushed (fdatasync) -> reply                         |
 |   write caching (opt-in): reply after majority has it in memory, flush later|
 +-----------------------------------------------------------------------------+
 controller partition (Raft over all brokers): topics, ACLs, config, snapshots
```

## 1. Thread and I/O model

1. **Thread per core on Seastar.** One pinned thread per core does network polling, async I/O submission and completion, timers and compute. Cores talk only by explicit message passing over SPSC queues. Memory is split evenly across cores at start; an allocation must be freed on the core that made it. The design target is a blocking budget under 500 microseconds per task, enforced by the reactor printing stacks for tasks that stall (tpc-buffers article).
2. **Request flow.** The core that accepted the connection forwards the request to the core that owns the partition. The metadata cache is replicated on every core, heavier structures live on the destination core.
3. **iobuf**: a reference-counted chain of buffer fragments, so a received batch is parsed and shared zero-copy across cores. Allocations come from a fixed size table (512 B growing about 1.5x per step to 128 KiB) to avoid contiguous large allocations and fragmentation (same article).
4. **Disk I/O**: Seastar does direct, asynchronous I/O (no page cache), with an I/O scheduler that is configured from a disk benchmark done at install (`iotune`) **[unverified: not in the pages I read]**. Confluent says Redpanda writes in 16 kB chunks by default, which demands high-IOPS SSDs (Confluent page; a competitor's claim).
5. **[analysis]** This is the architecture closest to what Zeta's simulation-first rule implies: every core is a deterministic single-threaded event loop with explicit queues, which is exactly what makes FoundationDB-style simulation possible. Seastar is C++ only, but the *shape* (shard by partition/range to a core, explicit SPSC channels, no locks, bounded blocking, per-core memory) can be done with Zeta's injected interfaces. It also shows the cost: a hot partition cannot use more than one core, and cross-core hops add latency (about a queue hop).

## 2. Raft and the write path

1. **Raft per partition**, plus a controller partition replicated on all brokers. Heartbeat every 150 ms; `election_timeout_ms` default 1500 ms; randomised election timeouts (docs state 150-300 ms jitter) (architecture page). Redpanda adds pre-vote, priority-based voting, learners, out-of-band heartbeat generation, flush debouncing and flush coalescing (Raft blog). Heartbeats coalesced per node pair across groups is likely but not confirmed **[unverified]**.
2. **Pipelined replication.** The leader writes locally and sends AppendEntries to followers in parallel with its own flush. Each follower has several requests in flight under a semaphore. The same code path handles `acks=0/1/-1`; only when the request is released differs (after the leader append or after the majority). A `recovery_stm` runs only for lagging followers (Raft blog).
3. **fsync policy.** With `acks=-1` the entry is acknowledged after a majority has fsynced, and readers see it only after that. **Flush debouncing/coalescing** batches many pending flush requests into one `fdatasync`. This is the same group-commit idea Zeta needs; the Raft blog says it reduces the cost of frequent fsyncs but gives no numbers.
4. **Write caching** (24.1, opt-in per topic `write.caching=true` or cluster default): ack after a majority has the data in memory, before fdatasync; each broker flushes when `flush.ms` or `flush.bytes` is hit. Loss scenario stated by Redpanda: data not yet flushed is lost if a majority of a partition's replicas (or the whole cluster) fail simultaneously, such as a multi-AZ outage. They compare this to Kafka's acks=all with the page cache. Benchmark post: 9 x im4gen.8xlarge, 1 KiB messages, idempotent producers, acks=all, linger 1 ms, 5 in flight, OpenMessaging Benchmark: workload 1 (1,395 partitions, 240 producers, about 1.17 GB/s) p99 end-to-end 8.5 ms with write caching versus 113 ms without on EBS (2 x 2 TB gp3 per node); workload 2 (2,000 partitions, about 1.8 GB/s) p99 33 ms on both NVMe and EBS with it; about 10% less CPU. **Vendor benchmark.** The cause of the big gap on EBS is that fsync latency on network disks is the tail; this is the same effect Zeta will see in a Kubernetes cloud volume. **[analysis]** It quantifies what an fsync per commit costs on a cloud volume (roughly an order of magnitude at p99), and so what an RPO = 0 product pays.
5. **Safety of the "relaxed" mode.** The Raft safety argument from Vanlightly's fsync note applies to it directly: a node that loses its unflushed tail can vote and be elected. Redpanda's answer is to document the exposure rather than to change election rules. Zeta should not offer it.

## 3. Failover and tail latency

- Leader failover is a Raft election per affected partition: detection about 1.5 s by default, plus election. Leader balancing and transfer exist **[unverified]**. Controller snapshots every 60 s during rapid updates so that restart is fast (architecture page).
- Tail latency claims: "10x lower tail latencies" as a product goal (tpc-buffers). The mechanisms: no GC, no page cache write-back stalls (direct I/O), preallocated per-core memory, bounded task time, one fsync per batch group. Independent evidence is mixed (next section).
- **[analysis]** Direct I/O with an explicit I/O scheduler gives control but moves the burden to the application: sustained NVMe write latency rises when the drive's internal garbage collection kicks in, and no scheduler fixes that. Vanlightly saw exactly this.

## 4. Benchmarks and the dispute

- **Redpanda's claim** (1 GB/s post, from the search and Vanlightly summaries): 3 x i3en.6xlarge brokers handle 1 GB/s where Kafka needs 9 and shows 10x worse tail latency; Redpanda used a Confluent-derived fork of OpenMessaging Benchmark and says it handled coordinated omission. **[unverified, vendor]**
- **Vanlightly's re-run** (independent, but one engineer's; run on the same three i3en.6xlarge, Java 17, TLS, and Kafka with its fsync-per-batch setting removed, which he argued was unfair to leave on): Redpanda degraded with 50 producers (end-to-end latencies up to about 24 s, best 850 MB/s with TLS); after about 12 hours at 1 GB/s p99 rose to 3.5 s and p99.99 to 26 s, which he tied to rising NVMe write latency; after segment retention began, latency stepped up; with keys at 288 partitions it topped out at 330 MB/s versus Kafka 500; with acks=1 it peaked near 1,400 MB/s against Kafka's 1,900; it could not drain backlogs. He also noted Redpanda won on some tests and that the answer depends on the workload.
- **Confluent's position** (vendor page, competitor): Redpanda degrades over time and with more than 30% disk use, high producer counts, keys, TLS and more than 24 hours, and fsync matters "otherwise, it is possible to lose data during an election". Note the irony: Confluent argues Kafka needs no fsync and that Redpanda's fsync is a cost; Redpanda later shipped write caching, which concedes part of the point.
- What this means: the dispute is a lesson in methodology, not a ranking. Compare at equal durability; run long (24 h+, after retention starts); vary producer count, keys, TLS; report drain-the-backlog behaviour; check disk fill. Zeta's benchmark suite should have these as separate cases. Several of them (long run, fill, steady-state NVMe garbage collection) belong in the extended tier, not quick.

### How Zeta could benchmark it

- Docker: image `redpandadata/redpanda` (single binary, Kafka API on 9092) on Linux. Use `--smp`, `--memory` and `--reserve-memory` to cap resources, `--overprovisioned` for shared hosts (`--mode dev-container` disables fsync-related settings, so do not use it for a fair comparison) **[unverified: flag details]**. Source-available (BSL) license; running a container for a benchmark is fine.
- Rust clients: `rdkafka` (MIT, librdkafka, needs cmake and a C toolchain) for the Kafka API; or the `rpk` CLI.
- Fair configuration with Zeta: RF 3, `acks=all`, write caching **off** (the default for production topics), compression off, idempotence on, same value size, `--smp 2` on the 2 CPU container, same disk; report p50/p99/p99.9 at fixed offered load. The container's 2 CPUs and 2 GiB are small for a Seastar process (Redpanda wants more memory per core), so state that as a caveat.

## 5. What Zeta should take (ranked)

1. **Flush coalescing as the group-commit design**: while one fdatasync is in flight, collect further appends and flush them together, with no timer. Evidence: Raft blog (debouncing/coalescing), plus the 8.5 versus 113 ms p99 gap shows fsync latency dominates tail on cloud disks. Effect: p99 write latency and throughput; no format change. Effort: small if Zeta's log writer is not already doing this (check `ARCHITECTURE.md`: "group commit" exists, so verify that the fsync is never on the same thread as the proposal path and that a second fsync can start the moment the first returns).
2. **Leader appends in parallel with sending to followers** (leader's own fdatasync overlaps with the network round trip, so commit latency is max(local flush, quorum RTT + follower flush), not their sum). Evidence: Raft blog. Effect: about one fsync of latency saved when the leader is the slowest. Effort: medium; consensus logic, so **human approval needed**. Raft permits it as long as the leader counts its own match index only after its flush completes. raft-rs's async-ready API supports it (see tikv.md 1.1).
3. **A bounded per-core, shard-per-range execution model** with explicit SPSC queues and a stall budget (R-LAT-3 is the same idea). Evidence: the blocking budget design; simulation alignment. Effect: tail latency predictability and simulation fidelity. Effort: large, structural; only if Zeta is not already per-core. Not a format change.
4. **A long-run benchmark protocol** (hours, retention and delete active, 50-way concurrency, sustained NVMe) after the dispute. Effect: finds the failure mode before users do. Effort: small; extended tier only.
5. **Per-core memory pools with fixed size classes and refcounted buffer chains** for request batches (zero-copy between cores). Effect: no allocation on hot paths (R-EXEC-2). Effort: medium.
6. **Priority-based leader election / leader balancing** so that leaders sit on the preferred nodes: matches TiKV's PD operators; later.

## 6. What Zeta should not take

- Write caching or any ack-before-fsync mode: contradicts RPO = 0 and the Raft election-safety argument (kafka.md section 1).
- Seastar itself (C++; not usable under Zeta's simulator) and direct I/O without evidence that the page cache is hurting Zeta's tail; also the 1.5 s election default (Zeta wants faster failover), and big partitions-as-Raft-groups scale (see tikv.md on per-group cost).
- Not a storage engine; no adopt-outright verdict. Redpanda's storage is an append log with a Raft per partition and is a server product (BSL), not an embeddable component.
