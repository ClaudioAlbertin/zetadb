# Neon: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, fsynced Raft log as WAL, own LSM). Date: 2026-12-17. Short note: Neon is a case study in separating the log from storage.

## Method and confidence

Read: Neon's architecture overview, its WAL service document in the repository, and its pageserver blog post. The Paxos protocol document and benchmarks were not read; anything about protocol detail beyond "Paxos-based quorum" is **[unverified]**. Reasoning is marked **[analysis]**.
- https://neon.com/docs/introduction/architecture-overview
- https://github.com/neondatabase/neon/blob/main/docs/walservice.md
- https://neon.com/blog/get-page-at-lsn

## 0. Overview

```
 compute (stock Postgres, stateless, local cache RAM + NVMe)
    |  WAL stream (proposer = background worker in Postgres)
    v
 safekeepers x3 (Paxos acceptors, each keeps full recent WAL on local disk)
    |  commit = majority have flushed WAL            -- the only latency-critical write
    v
 pageserver(s): ingest WAL -> in-memory -> ~1 GB delta layers; background image layers;
                compaction + GC; serve GetPage@LSN (walk layers back to an image, replay WAL)
    |
    v
 object storage (S3 / GCS): immutable layer files, long-term WAL; source of durability
 compute --GetPage(page, LSN)--> pageserver on cache miss
```

## 1. How it works

1. **Compute is stateless.** A Postgres instance with no durable state; replaceable at any time. (Architecture overview.)
2. **Commit goes to safekeepers, not storage.** The WAL proposer in the compute node pushes WAL to the safekeepers, which act as Paxos acceptors. A commit is durable when a majority have received and flushed it. Commit latency is a quorum round trip, not a local fsync. Safekeepers do not talk to each other directly; they exchange messages through the compute node. They hold recent WAL only: it is trimmed once S3 has the pages. (WAL service doc.)
3. **Single writer by construction.** The Paxos/crash-recovery algorithm makes sure only one primary streams WAL to the quorum at a time; there is no separate leader election component. **[analysis]** This is the key simplification: consensus is only used to decide *who may append* and to make the log durable, while the compute node is the single writer, much like a Raft leader whose replicated state machine is the database page store.
4. **Pageserver off the commit path.** It receives WAL from a safekeeper over the streaming-replication protocol, buffers it, and writes a delta layer at roughly 1 GB. Image layers (full snapshots of a key range at one LSN) are made in the background, so reads and garbage collection stay cheap. A read `GetPage@LSN` walks backward through layers to the latest image at or before the LSN, collects WAL records above it, replays them and returns the page. (Pageserver post.)
5. **Layer files are immutable** and uploaded to object storage; objects cannot be updated in place, which suits the format. Pageservers can be added to scale read capacity and caching.
6. **Branching and point-in-time restore** are copy-on-write metadata operations: a branch points at a past LSN. Only new data costs space.

## 2. Benchmarks

No numbers were found in the pages read. Neon markets low commit latency from quorum WAL, but I have no measurements; I would not compare against Zeta. Benchmarking would mean running Neon's open-source Docker/compose setup (Apache-2.0 licensed, Rust, builds need Postgres forks and substantial toolchain), which is heavy and Postgres-specific; not worth it for Zeta.

## 3. What Zeta should take (ranked)

1. **Confirmation of Zeta's central choice**: durable log = a quorum write to a small log-only quorum; everything else is a derived, rebuildable view of the log. Zeta's engine without its own WAL (applied Raft index as the durable tag) is the same shape. No change.
2. **Log trimming tied to durable derived state.** Safekeepers trim WAL only after the pageserver/S3 holds the data. Zeta already ties Raft log GC to the engine's durable applied index; keep that rule explicit and tested in simulation for the case of a lagging follower (snapshot vs log).
3. **LSN-addressed reads (read at version) from a layered immutable store.** Zeta's versioned memtable and SSTs could serve `bounded` and `session` reads and CDC catch-up at a given timestamp by the same principle. Effect: consistent follower reads, cheap branches/PITR as a later feature. Effort: medium-large, spec-gated; no format change if versions are already stored.
4. **Separate log-quorum from storage replicas (later option).** A cheap "witness" replica that stores only the Raft log (like a safekeeper) can let a cluster survive a zone loss with 2 full replicas + 1 witness. **[analysis]** Raises tension with R-STOR snapshot/recovery and is a consensus change (gated); mention only as a future cost optimisation.
5. **Tiered cold storage in object storage** for compacted immutable SSTs (backup and PITR). Effort: large; not v1.

## 4. What Zeta should not take

- Postgres-style page storage and WAL replay on read (`GetPage@LSN` reconstruction): Zeta's engine is key-value and replays nothing on reads.
- A separate pageserver tier with network hops on cache misses: adds tail latency, opposite to Zeta's goals; local NVMe is the primary store.
- Object storage as the durability layer: Zeta's RPO = 0 and tail latency goals need local fsynced quorums.
- The compute-as-proposer, safekeeper-as-passive-acceptor design (acceptors never talk to each other): fits a single-writer database; Zeta's multi-Raft needs peer-to-peer elections.
- Adopting the Paxos protocol or code: Zeta is gated on Raft and is not an engine-replacement candidate here, so no adoption verdict applies.
