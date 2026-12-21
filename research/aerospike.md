# Aerospike: what Zeta can learn from it

Research note for Zeta, a Raft-replicated distributed key-value database in Rust whose state machine is its own LSM, with the Raft log as the only WAL. Date: 2026-12-17, extended 2026-12-21.

## Method and confidence

Read (as fetched pages, summarised by a small model, so exact figures deserve a re-check): Aerospike documentation on storage (https://aerospike.com/docs/server/architecture/storage), capacity planning (https://aerospike.com/docs/server/operations/plan/capacity), architecture overview (https://aerospike.com/docs/server/architecture/overview), strong consistency (https://aerospike.com/docs/server/architecture/consistency); the vendor's petabyte benchmark post (https://aerospike.com/blog/petabyte-benchmark/); the LARK paper summary on arXiv (https://arxiv.org/html/2511.01843v1, only the first 100,000 characters of the page were read); and search-result summaries of the Jepsen analysis (https://jepsen.io/analyses/aerospike-3-99-0-3). I did not read Aerospike's source code (the Community Edition server is public C code). Items marked **[unverified]** are from memory or from secondary summaries; **[analysis]** is my reasoning. Nothing was measured by me. Aerospike benchmarks below are vendor benchmarks.

## 0. Overview

```mermaid
flowchart TD
  SC["smart client (C, Java, Go, C#, Python, Node.js, keeps partition map, per-node pools)"] -->|"one hop to the node that owns the partition"| NODE
  subgraph NODE["Aerospike node (shared-nothing, no master)"]
    CM["cluster mgmt: gossip + Paxos-style voting, 4096 partitions [unverified], rebalance by migrations after a membership change"]
    subgraph NS["namespace (a storage and policy domain, configured per namespace)"]
      PI["primary index, in RAM: one entry of 64 bytes per record copy (hash digest to location)"]
      D["data, hybrid memory: raw SSD / NVMe devices, log-structured"]
      WB["write buffer (write block, default 1 MiB [unverified])"]
      DEV["device"]
      CW["copy-on-write: every new version of a record is written to a new place"]
      DF["defragmenter: per-block live-byte accounting, rewrite blocks below a threshold"]
      ALT["alternatives: all data in RAM (optionally persisted), or index on flash (all flash)"]
      D --> WB --> DEV
    end
  end
  REP["replication: sync to replicas inside the cluster, strong consistency mode (Enterprise) uses roster + regimes + LARK per-key logical clocks, not a Raft log"]
```

## 1. Architecture

### 1.1 Hybrid memory architecture

- The default configuration keeps the **primary index in memory** and the data on SSD, with all records of a namespace in one flat key space; no tree of levels, no sorting. Source: storage page.
- **Primary index entry: 64 bytes per record copy.** Sizing formula: 64 B x replication factor x number of records (replication factor defaults to 2). Source: capacity page. So a billion records with two copies cost 128 GB of RAM across the cluster, regardless of value size. This is the cost of getting one device read per get with no search in storage.
- Enterprise options: the primary index in persistent memory, or on NVMe ("all flash", index entries organised in "sprigs" costing 10 bytes of RAM per sprig, with fewer than 64 records per sprig to fit a 4 KiB block). Source: capacity page.
- Storage per record: **39 bytes of fixed overhead** (35 before database 6.0), plus 4 for a TTL, plus set name, key, and per-bin names and type bytes; the total is rounded up to a multiple of 16 bytes. Source: capacity page. So a 1 KiB value costs about 1.06 KiB on disk and about 64 B (times RF) in RAM, a 10 percent total overhead at that size.
- Records are limited to 1 MiB by default, configurable to 8 MiB (`max-record-size`). Source: storage page.

### 1.2 Write path and defragmentation

- Records are stored contiguously; **every new version is written copy-on-write to a new location** in an in-memory write buffer, flushed to the device as a whole block (default write block size 1 MiB **[unverified]**; the capacity page mentions 8 MiB blocks as a configuration and a reserve of 8 write blocks per device). Source: storage and capacity pages. The index entry then points at the new location.
- The **defragmenter** tracks live bytes per block and reclaims a block when its usage falls below `defrag-lwm-pct` (default 50, **[unverified]** in the pages I read except for the planning rule). Surviving records are rewritten to the head of the write stream. The capacity page tells operators to **plan for no more than 50% storage use** (60% for in-memory namespaces from 7.0). Source: capacity page. This is the standard log-structured space-versus-write-amplification trade: with a low-water mark of 50%, steady-state write amplification is bounded around 2 and the device runs half empty.
- A `post-write-cache` (earlier `post-write-queue`) keeps recently written blocks readable from RAM; those blocks are not defragmented while cached. Source: capacity page.
- Durability per write: **commit-to-device** is a namespace option (fsync-equivalent before acknowledging); the default without it relies on replication and a bounded flush delay **[unverified]**, so a node crash can lose recently acknowledged writes unless replicas hold them.
- Cold restart: the index is rebuilt by scanning the devices (slow); Enterprise offers **fast restart** by keeping the index in shared memory across process restarts, and "index checkpoint" files. Source: documentation index in the storage page; mechanism **[unverified]**.

### 1.3 Consistency

- Default mode is available (AP): partitions stay writable during splits and conflicts are resolved by generation or last-update time; XDR replicates between data centres. Source: overview page.
- **Strong consistency mode** (Enterprise): single-record linearizable (or session-consistent) operations. The **roster** lists the nodes expected in the cluster; each partition has a roster-master and a roster-replica; a partition is available in a sub-cluster that has a majority of the roster and holds the roster-master or a replica; a "regime" counter advances on every cluster change and each record stores 6 bits of regime. Writes go to the master, which replicates to **all** replicas; the write is acknowledged only after every replica has committed. Linearizable reads make the master check with its replicas that the regime is current; session consistency (default) has the client track the regime. Source: consistency page.
- Cost, from the vendor: reads can add overhead in periods when partitions are subsets (rolling upgrades); write overhead grows with replication factor above 2. The LARK paper puts the common-path linearizable read cost at about one extra intra-cluster round trip (from Aerospike's 2018 evaluation). Source: LARK page, consistency page.
- **LARK** (arXiv 2511.01843): a log-free replication protocol using per-key logical clocks and duplicate resolution instead of an ordered log; it argues quorum-log systems (Raft, Paxos, VR) must catch up a new leader's log before serving and pay write amplification and log compaction, while LARK keeps serving after a leader change and re-replicates in the background, with about 3 times lower unavailability than majority quorum at RF=2 and 8-10 times lower at RF=3 under independent failures, **by simulation (155 nodes, 4096 partitions), not a physical test**. At 80% utilisation P99 latency rises 1.2 to 7.25 times in its per-partition simulation. Source: LARK page. A vendor-authored paper.
- Jepsen (2018, funded by Aerospike): found two flaws in the earlier homegrown replication algorithm in 3.99.0.3; later versions (3.99.1.x and up) showed no non-linearizable histories in the tests. The release analysed is long out of support. Source: Jepsen summary via search results. I did not read the report itself.

### 1.4 Ordered access

Aerospike has no ordered primary index: records are located by a hash of the key (a 20-byte digest, **[unverified]**) and the index is a hash-based tree of sprigs. It offers secondary indexes (in memory, per set) for queries and a set scan (a full pass over the index). Range queries exist only through secondary indexes. The consequence matches Zeta's hash-partitioned layout, but Zeta additionally requires range scans on index keys inside a range. Source: overview page (primary and optional secondary indexes in RAM); details **[unverified]**.

## 2. Throughput, latency and memory (vendor numbers)

- **Petabyte benchmark** (2021, vendor): 20 AWS i3en.24xlarge nodes (768 GB RAM, 8 x 7500 GB NVMe each), 40 c5n.9xlarge clients, Aerospike Enterprise 5.4.0.2, C client; 500 billion records of user-profile data (1 PB uncompressed, so about 2 KB per record) and 6 billion campaign records (about 250 B); read-only and 80/20 mixes; **4-5 M TPS in total, "sub-millisecond" latency**, no percentiles in the text, record size and commit-to-device setting not stated. Dividing by 20 nodes gives about 200-250 K TPS per node. Source: petabyte-benchmark post. A search summary also lists a 2024-era Graviton4 post with 150 K to over 3 M TPS on i8g.16xlarge clusters; I did not read it.
- The vendor's headline claim is "at least 1 M TPS per node" in best cases; independent users report about 0.45-0.5 M read TPS per node. **[unverified]**, from search-result summaries.
- A vendor-run comparison with ScyllaDB reports sub-millisecond P99 reads (0.92-0.99 ms) at various cache hit rates. Vendor benchmark, hardware and record size not read. **[unverified]**
- Memory per key: 64 B of RAM per record copy, as above. Storage per key: 39 B fixed plus content, rounded to 16.
- Compared with Zeta's measured 378-412 K overwrites per second on 2 vCPU with a Raft log fsync, Aerospike's per-node rate is not comparable: different hardware, no fsync by default, and replication rather than a log fsync as the durability mechanism.

### How Zeta could benchmark it

- **Server in Docker on Linux:** the public image `aerospike/aerospike-server` is the Community Edition (AGPL **[unverified]**), single-copy limits apply and **strong consistency mode is Enterprise only**, which requires a feature-key file **[unverified]**; so only default (AP) mode can be tested without a license, and AP mode is not a fair comparison for a system with RPO = 0.
- **Load tool:** `asbench` (Aerospike's own, ships in the tools package) **[unverified]**. Rust client: crate `aerospike` (Apache-2.0, community-maintained) exists **[unverified]**; the official client list in the overview page does not include Rust.
- Fair config: namespace on a raw device or file with `commit-to-device true`, replication factor 3 and SC enabled (Enterprise trial), compression off, 1 KiB values, 1 M keys, 3 nodes, 2 CPUs, 2 GiB each. The 2 GiB limit matters: the primary index for 1 M keys at RF 3 is about 190 MB, which fits, but at 2 GiB RAM the page and write-buffer defaults (64 MiB `max-write-cache`, 256 MiB `post-write-cache` per device, capacity page) are a large part of the budget.

## 3. What Zeta should take

1. **Live-bytes-per-file accounting to pick compaction candidates cheaply.** Aerospike's defragmenter needs only a per-block live-byte counter, no scan; Zeta could keep a per-SST count of obsolete bytes (updated when compaction outputs show overwrites, or when a tombstone range is installed) so that the compaction picker can choose by garbage ratio, as RocksDB's `compaction_pri` family does in `rocksdb.md`. Evidence: capacity page. Effect: lower write amplification on overwrite-heavy ledgers (the stated 378-412 K overwrite workload); effort medium; the counters live in the manifest, so it would be a **manifest format change (human approval)**. **[analysis]**
2. **Persist the in-memory index across restarts** (Aerospike's fast restart and index checkpoint). Zeta's block index and bloom filter are rebuilt on open; for large nodes this is a restart latency and a cold-read hit. Store them in a sidecar per SST (the filter and index blocks are already in the SST footer in Zeta, so this is probably already covered) and, for the memtable, nothing is needed since the Raft log replays. Check the open path in a benchmark before acting. Effort low; no new format.
3. **Per-key logical clocks, as an idea for read validation** (LARK): not for Zeta's consensus (it uses Raft, human-gated, and the evidence is simulation only), but as a reminder that a ledger can validate a read against a per-key version rather than a lease. Take no action.
4. **Operational lesson:** state the planning rule up front (plan for 50% utilisation) rather than leaving disk-full behaviour to an operator; Zeta's zero-config goal means defragmentation or compaction must self-limit space. Evidence: capacity page. Effort low (docs and a space-amplification metric).

## 4. What Zeta should not take

- A RAM-resident primary index at 64 B per record: it bounds records per node by RAM (1 B records x RF 2 = 128 GB) and contradicts "larger than memory, near zero configuration". Zeta's block index plus bloom filter use roughly 1 to 2 bytes per key.
- Copy-on-write log-structured data with a defragmenter as the *only* storage: 50% planned utilisation is a space cost Zeta does not pay (the measured Zeta engine uses 1.03-1.2 GB for 1.0 GB of data), and the sorted layout is what makes scans possible.
- AP default mode and conflict resolution by last-update time: incompatible with RPO = 0 and the ledger use case.
- The write-all-replicas commit rule of SC mode: it needs a roster and a membership authority to stay available, where Raft's majority rule is simpler and already decided in Zeta. LARK's availability gains (3-10 times lower unavailability) come at the cost of the whole cluster in the availability condition and are simulation-only.

## 5. Verdict on adopting it outright

Not applicable as an embedded engine: Aerospike is a clustered server (C, AGPL Community Edition, the consistency mode that matches Zeta's goals is proprietary Enterprise), not a library, with its own replication and no pluggable I/O. As a **competitor to benchmark**, it is relevant for the point-read path (a 64-byte RAM index gives one device read per get), with the caveats that SC mode needs a license and that vendor tail-latency numbers are not published as percentiles in the pages I read. As a design reference, take the defragmentation accounting and the operating-envelope honesty; leave the architecture.

## Source reading (2026-12-21)

Added 2026-12-21 from a reading of the source code and design documents through the web (nothing cloned or built). The reading was done by a small model and checked only in part: constants and figures should be re-checked against the source before they enter the spec.

### Aerospike (write-block log, defragmentation)

Sources: https://aerospike.com/docs/database/manage/namespace/storage/defrag/ (read) and https://support.aerospike.com/hc/en-us/articles/49939312712731-How-does-Defragmentation-work-in-Aerospike (search snippet). The storage-architecture page returned 404 and 403.

#### 4.1 Fixed write blocks with a post-write cache excluded from defrag
- **What.** Device namespaces are written in fixed-size write blocks (wblocks) of `write-block-size`. Recently written wblocks sit in `post-write-cache`, and defragmentation skips them even when their live fraction is low. The docs say that space in the cache is never reclaimed, so the cache must stay small relative to the device.
- **Where.** defrag page, "Wblock Selection".
- **Measured.** None on the page.
- **[analysis] for Zeta.** This is the rule that matters most for a 30 s MVCC history: the newest blob files are still full of live versions, so defragmenting them is wasted write. Skip the newest N segments, or the segments younger than the MVCC horizon, when picking GC victims.

#### 4.2 Defragmentation by per-block live fraction, with records moved to a fresh block
- **What.** A wblock at or below `defrag-lwm-pct` (default 50%) is queued. Its live records are copied to a new destination block, and the source is freed when drained. The defrag writer uses its own block and bypasses the post-write cache.
- **Measured.** Aerospike's own KB gives conflicting numbers: 2× write amplification at 50% and 4× at 75% in one article, and 10× at 75% in the FAQ. The docs' own log example shows defrag writes at 10.2/s against 43.3/s application writes. The arithmetic for greedy GC (WAF = 1/(1 − u)) gives 2× at u = 0.5, which matches the first figure. The conflicting figures are [unverified].
- **[analysis] for Zeta.** Keep a live-byte count per blob file and pick GC victims by live fraction, the same as Aerospike. The threshold is the knob that trades space for write amplification. Zeta should choose the threshold from a measured WAF curve, not a fixed value.

#### 4.3 Pacing by queue backlog, not by a fixed rate
- **What.** `defrag-sleep` (default 1000 µs) throttles defrag I/O per flush-size read. `defrag-queue-min` delays processing until enough wblocks are queued, and `defrag-startup-minimum` blocks startup if free space is too low. The docs say a growing `defrag-q` means the node is falling behind; then lower the sleep or raise the threshold.
- **[analysis] for Zeta.** Pace background GC against the backlog, with a hard I/O budget, so it runs as paced background work (R-LAT-3) and does not block foreground reads. Zeta already paces compaction; this adds the backlog signal as the input to the pace.

#### 4.4 What is already covered
In-memory index referencing the device (sprig, digest) and the general write-block design are in aerospike.md.

---
