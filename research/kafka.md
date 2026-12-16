# Apache Kafka: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, one fsynced Raft log per node as the only WAL, deterministic simulation). Date: 2026-12-17.

## Method and confidence

Read: the Kafka design documentation (https://kafka.apache.org/42/design/design/), the KRaft operations page (https://kafka.apache.org/42/operations/kraft/), KIP-98 (https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging), KIP-966 (https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas), KIP-405 (https://cwiki.apache.org/confluence/display/KAFKA/KIP-405%3A+Kafka+Tiered+Storage), Jack Vanlightly's "Why Kafka doesn't need fsync to be safe" (https://jack-vanlightly.com/blog/2023/4/24/why-apache-kafka-doesnt-need-fsync-to-be-safe) and his Kafka vs Redpanda series (https://jack-vanlightly.com/blog/2023/5/15/kafka-vs-redpanda-performance-do-the-claims-add-up). I did not read the Kafka source. Facts from memory or not on the pages I read are marked **[unverified]**; my own reasoning is marked **[analysis]**. The fetch tool summarises pages, so numbers are as the summary reported them.

## 0. Overview

```
 producer (batches per partition, PID + epoch + per-partition sequence)
    |  Produce(batch) to partition LEADER (found via Metadata, cached)
    v
 +---------------- broker (JVM, thread pools: network, I/O, fetcher) ---------------+
 | partition log = segment files + sparse offset/time index                        |
 |   append -> OS page cache (no fsync by default)  --> background writeback       |
 |   follower fetchers PULL from leader (same Fetch API as consumers)              |
 |   high watermark = min log end over ISR; acks=all waits for ISR >= min.insync   |
 | consumers: Fetch served from page cache via sendfile (zero copy, not with TLS)  |
 +---------------------------------------------------------------------------------+
    ^ metadata
 KRaft controller quorum (3 or 5 nodes, Raft over __cluster_metadata, snapshots)
 decides leader / ISR changes for every partition (ISR is NOT Raft per partition)
```

## 1. Log, page cache and fsync

1. A partition is a directory of segment files plus sparse indexes. Appends go to the active segment and land in the kernel page cache; the docs say data is written "without necessarily flushing to disk" and argue that fsync per write costs two to three orders of magnitude of throughput. The docs cite about 600 MB/s sequential versus about 100 kB/s random on a six-disk JBOD. (design page above; the numbers are old.)
2. Kafka relies on the page cache as its only cache: no in-process cache, little JVM heap pressure, and a broker process crash loses nothing because the data is already in the kernel. Only an OS crash or power loss loses unflushed data (Vanlightly, above).
3. Flush knobs exist (`flush.messages`, `flush.ms`, per topic) but are discouraged and default off **[unverified: names from memory; the design page I read does not list them]**. The data-safety story is replication, not disk.
4. Reads: consumers fetch from the page cache; the broker uses `sendfile` so bytes go from cache to NIC without user-space copies, except with TLS where encryption must run in user space. Batches stay compressed end to end; the broker validates but does not recompress (design page).

### The durability debate

- The argument for no fsync (Vanlightly): in Raft, a node that loses an acknowledged suffix in a power cut can win an election with a quorum that does not overlap the write quorum, and acknowledged data is then lost. Kafka avoids that because leader election does not trust the log. The controller chooses among ISR members; a crashed broker is removed from the ISR and may not lead until it has re-fetched from the current leader and rejoined.
- The honest limits he states: simultaneous power loss of all ISR replicas loses data; Kafka calls this a trade-off and recommends spreading replicas across failure domains. A real hole existed up to 3.5: **last replica standing**. If the ISR shrinks to one broker and that broker has an unclean shutdown, it comes back as leader with a shorter log and the followers truncate, so committed data disappears everywhere. KIP-966 (Eligible Leader Replicas) fixes it: the controller keeps an ELR set of out-of-ISR replicas known to have data up to the high watermark, detects unclean shutdowns via a clean-shutdown marker file, and elects only from ISR, then unfenced ELR, with an `unclean.recovery.strategy` (Aggressive, Balanced, None) as the last resort. Recovery then asks replicas for their log state and picks the highest leader epoch, then longest log.
- Confluent's position is the same ("brokers don't need to fsync for correctness"): https://www.confluent.io/blog/redpanda-kafka-confluent-comparison/ (vendor page, claims not independently verified).
- **[analysis]** For Zeta this is a clear **no**. RPO = 0 for ledgers means a majority must hold the entry on stable storage. Kafka's scheme is safe only under assumptions (failures are not correlated, the metadata quorum is correct, the ISR bookkeeping has no bugs, and a bug existed for years). It also needs a separate controller that knows who is in sync, which Raft per partition replaces. But note the real lesson: **fsync and election safety are coupled in Raft**. Anything that acknowledges before fsync (write caching, a "relaxed" mode, apply-before-persist) needs a stated failure model.

## 2. Replication: ISR versus Raft

- Followers pull from the leader. ISR membership: a follower is dropped after `replica.lag.time.max.ms`. `acks=all` completes when every ISR member has the batch and the ISR size is at least `min.insync.replicas`; the high watermark is the minimum log end offset across the ISR; consumers see only up to it. With RF 3 and min ISR 2, one failure is tolerated for both writes and reads.
- A committed record survives as long as one ISR member survives (docs). Compare Raft: survive minority loss, no external metadata needed. ISR can ack with fewer than a majority when the ISR has shrunk (min ISR 1), a configuration Raft does not permit.
- Leader election after failure is done by the **controller**, not by the replicas: lower complexity per partition (no per-partition election timers or heartbeats), and one controller handles tens of thousands of partitions. `unclean.leader.election.enable` (default off since 0.11) trades safety for availability.
- Leader epoch (KIP-101) is used by followers to truncate correctly after leader changes **[unverified]**.
- **[analysis]** ISR replication is a reasonable design for a log with a trusted metadata plane; it is cheaper per partition than Raft, and Zeta's multi-Raft has the same per-group costs TiKV documents (see tikv.md: hibernation, tick coalescing). Zeta should not move to ISR: ISR needs the unfsynced-recovery rules above to be safe, and Zeta's linearizable reads and leases are built on quorum semantics.

## 3. KRaft (metadata)

- The metadata quorum is 3 or 5 controllers running Raft over a single `__cluster_metadata-0` log, held in memory and on disk, compacted into snapshot `.checkpoint` files. Brokers fetch metadata from the active controller instead of reading ZooKeeper. Dynamic voter changes arrived in `kraft.version=1` (4.1). The docs say about 5 GB RAM and 5 GB disk suffice for a typical cluster; they publish no failover times (KRaft page above).
- Reported motivation (KIP-500) was ZooKeeper's partition scaling and slow controller failover (seconds to minutes) **[unverified]**.
- **[analysis]** Zeta's equivalent is the placement/metadata service. The relevant take: one Raft group for metadata, with snapshots, and every node holds the full metadata in memory.

## 4. Client protocol

1. **Batching.** The producer accumulates records per partition and sends a batch when it reaches a size or a time bound; the docs' example is 64 kB or 10 ms. Defaults are `batch.size` 16 KiB and `linger.ms` 0, changed to 5 in Kafka 4.0 (KIP-1030) **[unverified]**. The on-wire batch is also the on-disk batch, with the CRC in its header **[unverified]**, so the broker appends bytes it received with only validation and offset assignment. This end-to-end "one batch is the unit of everything" is the central throughput trick.
2. **Leader discovery.** Clients bootstrap from any broker, fetch Metadata (partition to leader map), cache it, and send to leaders directly; on `NOT_LEADER` they refresh and retry. The producer chooses the partition (key hash or sticky random).
3. **Pipelining.** Several requests per connection may be in flight (`max.in.flight.requests.per.connection`, 5). Original KIP-98 required 1 for idempotence; this was relaxed so that up to 5 in flight are safe with sequence numbers **[unverified: later fix, KAFKA-5494]**.
4. **Idempotence** (KIP-98): each producer instance gets a producer ID (PID) and epoch; each partition has a sequence number per PID, increasing by one per record. The broker keeps the last sequence per (PID, partition) and treats lower numbers as duplicates, and higher-than-expected as `OutOfOrderSequenceException`. It is in memory plus rebuilt from the log and producer snapshot files **[unverified]**; it holds only inside one producer session.
5. **Transactions.** A transaction coordinator (a partition of `__transaction_state`: 50 partitions, RF 3, min ISR 2 by default) assigns PIDs, fences zombies by bumping the epoch for a stable `transactional.id`, tracks partitions added via `AddPartitionsToTxn`, and on `EndTxn` writes commit markers into each partition via `WriteTxnMarkers`. Consumers with `read_committed` skip aborted data using the last stable offset. `transaction.timeout.ms` defaults to 60 s. (KIP-98 page.)
6. **Compaction** keeps the latest value per key, with tombstones kept 24 h by default; the cleaner uses about 24 bytes per key in memory (design page). It is a log-structured KV in miniature, and it is the same job as LSM compaction.

**[analysis]** What matters for Zeta: (a) the exactly-once part is the (client id, epoch, sequence) triple and is cheap, a few bytes per request and a small table per leader. (b) The transaction machinery costs several extra round trips (AddPartitionsToTxn, EndTxn, markers) and a replicated coordinator log; Zeta's own cross-range commit should not copy it.

## 5. Tiered storage (KIP-405)

Rolled segments below the last stable offset are copied oldest-first to remote storage by the leader (index files, producer snapshot and leader epoch cache included); `local.retention.*` is shorter than total retention; reads past local data go through a RemoteFetch path with its own thread pool so that remote slowness does not block produce. Compacted topics and JBOD are unsupported; production-ready since 3.9 (KIP-405 page). **[analysis]** The relevant idea for Zeta is an immutable, rolled Raft-log segment as the unit of archival or snapshot shipping; not needed now.

## 6. Benchmarks

- Kafka's own classic number: 2 million writes/s on three cheap machines (2014 LinkedIn post) **[unverified]**, old and with acks=1 style settings.
- Vanlightly's series ran Redpanda's published 1 GB/s workload on identical hardware, three i3en.6xlarge brokers with Java 17 and TLS, after removing the benchmark's `log.flush.interval.messages=1` (fsync per batch) on the Kafka side, i.e. Kafka without fsync (https://jack-vanlightly.com/blog/2023/5/15/kafka-vs-redpanda-performance-do-the-claims-add-up). Findings as summarised: with acks=1 Kafka reached about 1,900 MB/s (near the 2 GB/s NVMe limit) versus about 1,400 MB/s for Redpanda; Kafka latencies did not degrade over 24 to 36 hours while Redpanda's did; Kafka was healthier with 50 producers, with keys, and when draining backlogs. These are independent but one person's runs; the vendors dispute them (see redpanda.md). Compare: Kafka without fsync versus Redpanda with fsync is not the same durability.
- **Not comparable with Zeta**: these are 1 KiB-and-up streaming throughput tests of a log with no read-your-write semantics, no keyed lookups, and at high concurrency.

### How Zeta could benchmark it

- Run `apache/kafka` (KRaft mode, single or three containers) in Docker on Linux. Use the producer perf tool (`kafka-producer-perf-test.sh`) or the OpenMessaging Benchmark. From Rust: `rdkafka` (MIT, wraps librdkafka, builds with cmake and a C compiler, no exotic toolchain) **[unverified: version]**.
- Fair configuration with Zeta: RF 3, `acks=all`, `min.insync.replicas=2`, **`flush.messages=1`** (fsync per batch, so durability matches Zeta's), compression off, `linger.ms` matched to Zeta's group-commit window, idempotence on, same value size (1 KiB), 3 brokers with the same disk. Report both fsync on and off.
- A Kafka produce is a log append; a Zeta write is a keyed put. Compare **append latency distribution at equal durability**, not "ops".

## 7. What Zeta should take (ranked)

1. **The idempotent-write protocol (client id + epoch + per-client sequence, dedup state on the leader).** Evidence: KIP-98 design; cheap, proven. Effect: retries become safe (needed for payments and ledgers; removes the "was my write applied?" ambiguity after a leader change); no throughput cost; small. Effort: small to medium (the dedup table must be part of the replicated state machine and snapshotted, and the sequence window must survive failover). **Changes the wire protocol and the replicated state, so human approval is needed.** Zeta SPEC should say whether this is already covered.
2. **Batch as the unit end to end**: one client batch is one Raft entry, one log append and one fsync, with CRC checked once and no re-encoding. Effect: throughput, lower CPU. Effort: small if not already so. Wire-format touching.
3. **Producer-side linger with adaptive default** (small, bounded wait for batches; Kafka moved its default from 0 to 5 ms because zero hurts throughput [unverified]). Effect: throughput under load with bounded latency cost. Effort: small, but adds a knob, which CLAUDE.md gates; derive it from observed load instead.
4. **Leader discovery with cached metadata and `NOT_LEADER` hints that carry the new leader** (Kafka returns errors and clients refetch metadata; carrying the hint saves a round trip). Effect: faster failover recovery from the client's side. Effort: small.
5. **Pipelined requests per connection with in-order sequence checks**, up to a bounded depth. Effect: hides RTT; needs rule 1. Effort: medium.
6. **ELR-style unclean-restart detection** as a design check: a node that did not shut down cleanly and lost its fsync tail is exactly what Raft assumes cannot happen. Zeta should keep fsync before ack. Effort: none now; record the reasoning.
7. Rolled-segment immutability and index files for log archival: later.

## 8. What Zeta should not take

- No-fsync acknowledgement; ISR with `min.insync.replicas` below a majority; the transaction coordinator design (extra round trips, a separate replicated log); `sendfile` zero copy (Zeta serves keyed values, not log tails, and uses TLS); page-cache-only caching (Zeta runs under a deterministic simulator with its own I/O interface, and unpredictable kernel writeback harms tail latency **[analysis]**).
- Not a storage engine, so no adopt-outright verdict. Kafka's log is a simple segmented append log, which Zeta already has in the Raft log.
