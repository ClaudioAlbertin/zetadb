# Apache Pulsar and BookKeeper: what Zeta can learn from them

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, one fsynced Raft log per node, deterministic simulation). Date: 2026-12-17. A brief note, as agreed in the task.

## Method and confidence

Read: Pulsar architecture overview (https://pulsar.apache.org/docs/next/concepts-architecture-overview/), BookKeeper concepts (https://bookkeeper.apache.org/docs/getting-started/concepts), BookKeeper configuration reference (https://bookkeeper.apache.org/docs/reference/config), and Vanlightly's fsync note (https://jack-vanlightly.com/blog/2023/4/24/why-apache-kafka-doesnt-need-fsync-to-be-safe), which compares with BookKeeper. The concepts page does not describe quorums, fencing or the last-add-confirmed protocol, so those are **[unverified]**, from memory of the BookKeeper paper and docs. No benchmark was read in primary form. **[analysis]** marks my own reasoning.

## 0. Overview

```
 producer/consumer --> broker (stateless, owns a topic; managed ledger + cache)
                          | write each entry to Qw bookies of the ledger's ensemble,
                          | wait for Qa acks (ack quorum), single writer per ledger
                          v
 +--------------------- bookie (storage node) --------------------------------+
 | journal: sequential WAL, group commit + fsync   (durability)               |
 | entry log: entries of many ledgers interleaved, written sequentially       |
 | ledger index (offsets) + in-memory cache; background flush, GC, compaction|
 | read path uses entry logs + index, NOT the journal (separate disks)        |
 +----------------------------------------------------------------------------+
 metadata (ledger lists, topic ownership): ZooKeeper / Oxia / RocksDB (standalone)
```

## 1. Architecture

1. **Separated serving and storage.** Brokers are stateless: they dispatch, cache, and run replicators; bookies store the data and consumer cursors. A topic is owned by one broker; other brokers redirect. Failover of a topic is moving ownership and opening a new ledger; no data is copied. (Pulsar overview.)
2. **Ledgers** are append-only, single-writer, and immutable once closed. A *managed ledger* is a topic's sequence of ledgers; a ledger is closed and a new one opened on rollover or after a failure. After a writer crash, recovery finalises the ledger so that all readers see the same content (Pulsar overview). The old ledger is fenced by the new writer so that a stale broker cannot keep writing **[unverified]**.
3. **Quorums** (the point of the design) **[unverified]**: a ledger has an ensemble of E bookies, each entry is written to Qw of them and acknowledged to the client once Qa have confirmed; for example E=3, Qw=3, Qa=2. Entries can be striped (E larger than Qw) so write bandwidth scales with bookies. The client, not the servers, runs the replication: it chooses bookies, tracks the last add confirmed, and replaces a failed bookie by *starting a new ensemble segment inside the ledger*, so writes continue without waiting for repair. Entries need no leader election, because the single writer orders them.
4. **Bookie write path**: append to the **journal** (sequential, grouped, fsynced), also add to a buffered entry log and in-memory index, then reply (BookKeeper concepts). The journal is the WAL; entry logs and index are lazily flushed by a sync thread that records a checkpoint (LastLogMark) and lets old journal files be deleted; on restart the journal is replayed. Entry logs interleave many ledgers and are garbage collected, with minor (default threshold 0.2, hourly) and major (0.8, daily) compaction copying live entries.
5. **fsync and group commit.** Defaults from the config reference: `journalSyncData=true` (fsync before ack), `journalMaxGroupWaitMSec=2` (up to 2 ms added to group writes), `journalBufferedWritesThreshold=524288`, `journalAdaptiveGroupWrites=true`, `journalFlushWhenQueueEmpty=false`. Disabling the sync trades durability for speed. The docs state that replication reduces the risk, and Vanlightly notes that BookKeeper with journal disabled has the same exposure as Kafka but weaker (it does not hold data in the page cache across a process crash).
6. **Two I/O classes on separate devices**: the journal on a fast small device (writes only, never read), the entry logs on larger disks for reads. It isolates the latency-critical fsync stream from read and compaction I/O. This is the reason BookKeeper is quoted for steady low write tail latency.
7. **Metadata** moved from mandatory ZooKeeper to a pluggable store: Oxia is recommended for new clusters, ZooKeeper still ships, RocksDB for standalone (overview).
8. Tiered storage offloads closed ledgers to object storage **[unverified]**.

## 2. Consistency and failure model

- No consensus protocol on the data path: correctness comes from a single writer (fenced by metadata on recovery), quorum acks, and deterministic recovery that reads the last confirmed entry from a quorum. The metadata store holds the only consensus **[analysis]**.
- Consequence: failure of one bookie costs nothing but an ensemble change (a metadata write); a broker failure costs ledger recovery plus ownership move, which is tens of ms to seconds **[unverified]**.
- Cost: the client library is the replication engine, so it is complicated and any bug is in the client; operationally, three stateful components (brokers, bookies, metadata store) are a high configuration burden, the opposite of Zeta's zero-config goal.

## 3. Benchmarks

- I found no vendor-neutral primary source in this session. StreamNative and Confluent publish competing Pulsar versus Kafka benchmarks and both are vendor claims **[unverified, not read]**. The Linux Foundation OpenMessaging Benchmark supports Pulsar, Kafka and Redpanda drivers and is the common tool.
- To run: Docker `apachepulsar/pulsar` (standalone embeds a bookie and RocksDB metadata) for a single node; a three-bookie cluster needs several containers and ZooKeeper or Oxia. The `pulsar` Rust crate (pulsar-rs, Apache-2.0, pure Rust async client) exists **[unverified: version]**. Fair configuration with Zeta: E=3, Qw=3, Qa=2, `journalSyncData=true`, journal on the same disk class, compression off, 1 KiB messages. Since Zeta is a KV store and Pulsar is a log, compare only append latency at equal durability.

## 4. What Zeta should take

1. **Isolate the fsync stream from everything else** (separate device or at minimum a separate I/O queue and thread for the log; reads, compaction and snapshots must not queue behind it). Evidence: journal-vs-entry-log split and TiKV's 6.1 write-stall work; Zeta already has three background threads, so this is a check that background writes are rate-limited (R-LAT-3). Effect: p99/p99.9 write latency. Effort: small to medium; no format change. In Kubernetes, a second PVC for the Raft log is a deployment option, not a knob in the product.
2. **Adaptive group commit with a small maximum wait** (`journalMaxGroupWaitMSec` 2 ms default, adaptive). Compare Redpanda's coalescing with no timer. Effect: throughput under load; latency bounded. Effort: small. The default 2 ms is vendor-chosen, not measured here.
3. **Writes never wait for repair**: a failed replica is replaced and writes continue. Raft already provides this with a majority; the lesson is operational: membership changes must not block the write path **[analysis]**.
4. **Immutable log segments with a checkpoint that allows deleting old ones** (LastLogMark). Zeta already has the equivalent (applied index as the durable tag). Verify that log truncation is driven only by that tag.

## 5. What Zeta should not take

- Client-driven replication and ledger fencing via an external metadata store: it replaces Raft with something that needs a second consensus system.
- Three-tier deployment; striping with Qw < E (adds read complexity).
- The journal plus entry-log double write: BookKeeper writes each entry twice (journal and entry log) before GC; Zeta's design of one WAL (the Raft log) and an LSM with no WAL is already leaner.
- Not a storage engine for key lookup: BookKeeper has only offsets by ledger and entry id; no adopt-outright verdict applies. Java only, no use under a deterministic simulator.
