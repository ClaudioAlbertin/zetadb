# Logs on object storage (WarpStream, AutoMQ): what Zeta can learn from them

Research note for Zeta, a distributed key-value database in Rust. Date: 2026-12-17. Short by design.

## Method and confidence

Read: WarpStream's launch post (https://www.warpstream.com/blog/kafka-is-dead-long-live-kafka), AutoMQ's architecture overview (https://docs.automq.com/automq/architecture/technical-advantage/overview) and S3Stream page (https://docs.automq.com/automq/architecture/s3stream-shared-streaming-storage/overview), and Kafka KIP-405 (https://cwiki.apache.org/confluence/display/KAFKA/KIP-405%3A+Kafka+Tiered+Storage). The AutoMQ pages are marketing-level and omit the WAL design, failover and latency; those details are **[unverified]**, from memory. All cost and latency numbers are vendor claims. **[analysis]** is mine.

## 0. Overview

```mermaid
flowchart LR
  subgraph WS["WarpStream"]
    WC["client"] -->|"Kafka protocol"| WA["any stateless agent (Go)"]
    WA -->|"data, batched files"| S3W["S3"]
    WA -->|"batch order, offsets (the log metadata)"| CP["cloud control plane"]
    WN["ack only after data is in S3 AND order committed in the control plane"]
  end
  subgraph AM["AutoMQ"]
    AC["client"] --> AB["broker (Kafka code, stateless)"] --> WAL["WAL (EBS or S3 WAL)"]
    WAL -->|"async upload"| S3A["S3 (+ cache)"]
    AN["ack after WAL is durable, data later moves to S3, reassignment copies nothing"]
  end
```

## 1. WarpStream

- Stateless agents speak the Kafka protocol; any agent can lead any topic or coordinate consumer groups. Data goes straight to object storage; only metadata (the order of batches per partition) goes to WarpStream's control plane, which provides the ordering (launch post).
- Latency, as claimed: produce p99 about 400 ms (acks only after S3 durability and metadata commit), end-to-end p99 about 1 s; a newer "Lightning topics" mode claims about 33 ms median (same page, update note; I did not read how it works and it presumably relaxes durability or adds a faster tier **[unverified]**).
- Cost claim: 5 to 10x cheaper than Kafka in the cloud, because inter-AZ network traffic (over 80% of Kafka's infrastructure cost at scale, per the page) disappears; example: under $15/day inter-AZ fees versus about $641/day for Kafka, with S3 API costs under $40/day (vendor).
- The key trick: many partitions' small batches are combined into one object per flush interval, so S3 request count and cost stay bounded. This is group commit with a very long window (hundreds of ms) and is the source of the latency.

## 2. AutoMQ

- A Kafka fork that reuses Kafka's protocol layer and replaces the log storage with S3Stream: writes land first in a write-ahead log, then go to S3 almost immediately; reads use a cache with prefetch (S3Stream page). The WAL exists because S3 calls take about 100 ms (page). Open source supports S3 as WAL; commercial editions offer others (EBS etc.) **[partly unverified]**.
- Partition reassignment takes seconds because no data moves; brokers are stateless and can use spot instances (overview page).
- **[unverified, from memory]** With an EBS WAL the ack latency is that of a small replicated block write (low single-digit ms), and EBS replication supplies durability; on failover another node reads the failed node's WAL volume and uploads it.

## 3. Relevance and benchmarks

- Both are for streaming, high-throughput and cost-sensitive workloads; they accept latency of 100s of ms or an extra WAL tier. They do not bear on Zeta's p99 write latency goal for a system of record.
- Benchmarks: only vendor claims above. To test: WarpStream is a hosted service (control plane) with a Docker playground agent; AutoMQ has a Docker compose quick start **[unverified]**; the `rdkafka` crate talks to both. A fair comparison with Zeta would not be meaningful for latency; ignore for the benchmark suite.

## 4. What Zeta should take (ranked)

1. **The idea of a durable local WAL tier in front of object storage** matters for a future cold tier or backup/restore for Zeta: ack on the Raft log, ship closed log segments and LSM tables to S3 asynchronously, and keep PITR from them. No change to the write path; effort large; later; the on-disk format is not changed if only immutable files are copied, but a backup format needs approval.
2. **Compute/storage separation as a way to make rebalancing and failover cheap** (no data copy): relevant if Zeta ever needs fast re-replication; with Raft it stays per-group snapshot shipping. The cheap version is to make snapshot/SST files immutable and copyable. Low priority.
3. **Cost framing**: cross-AZ traffic dominates cloud cost; Zeta should measure cross-AZ bytes per write (follower-reads from the local AZ, batch compression between nodes). **[analysis]** Effect: cost not latency; effort small to measure.

## 5. What Zeta should not take

- Object storage on the write path (100 ms class latency), a SaaS control plane, and a metadata ordering service outside the data nodes: all conflict with the latency and zero-dependency goals. Not storage engines; no adopt-outright verdict.
