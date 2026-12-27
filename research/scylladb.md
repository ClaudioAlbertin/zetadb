# ScyllaDB: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, shared fsynced Raft log as the only WAL, ranges, leaseholder reads, thread-per-core goal in SPEC §4.3, RPO 0, predictable tail latency). Date: 2026-12-17, how to benchmark it updated 2026-12-26. This note covers ScyllaDB as a database, above its storage layer (the LSM/commitlog side belongs to the engine notes).

## Method and confidence

Read (through a summarising fetch tool, so details need re-checking against the pages):
- Tablets doc: https://opensource.docs.scylladb.com/stable/architecture/tablets.html
- Raft doc: https://opensource.docs.scylladb.com/stable/architecture/raft.html
- LWT doc: https://docs.scylladb.com/manual/stable/features/lwt.html
- "How tablets" (June 2024): https://scylladb.com/2024/06/17/how-tablets and "Why tablets": https://www.scylladb.com/2024/06/13/why-tablets
- Engineering post on strongly consistent tables, Raft per tablet (June 2026): https://www.scylladb.com/2026/06/24/raft-strong-consistency/
- Shard-aware drivers: https://www.scylladb.com/2021/04/27/connect-faster-to-scylla-with-a-shard-aware-port/ and the Rust driver source https://docs.rs/crate/scylla/1.6.0/source/src/routing/sharding.rs (via search snippets only)
- Vendor benchmark overview: https://www.scylladb.com/product/benchmarks/

I did not read the Seastar paper or source, nor the Scylla source. Everything on Seastar and on leaderless replication internals is from memory and marked **[unverified]**. My own reasoning is marked **[analysis]**.

## 0. Shape of ScyllaDB

```mermaid
flowchart TD
  CC["CQL client (token-aware + shard-aware driver#59; tablet-aware in new versions)"] -->|"connect to shard-aware port 19042, client's SOURCE PORT selects the shard: shard = source_port % shards_on_node (so the right core gets the connection)"| NODE
  subgraph NODE["node: Seastar, one thread per core (shard), no shared state"]
    SH["shard 0 | shard 1 | ... | shard N-1: each owns memtables, cache, SSTables, a slice of tokens"]
    XS["cross-shard calls = explicit message passing queues, own userspace I/O scheduler [unverified]"]
    CR["coordinator role: any node/shard that receives a request coordinates it"]
  end
  NODE -->|"leaderless replication: coordinator sends to all RF replicas, waits for CL replies (CL = ONE / QUORUM / LOCAL_QUORUM / ALL ...), hinted handoff, read repair, repair"| RF["replicas (RF)"]
  MT["metadata and topology: Raft group 0 (all nodes#59; schema, topology, tablet map) [since 6.x]"]
  DP["data placement: TABLETS (~5 GB each) mapped to (node, shard) replicas, load balancer moves them"]
  LWT["LWT: Paxos per partition (4 steps, 3 synchronous rounds), new: Raft group PER TABLET for strongly consistent tables (experimental in 2026.2, leader-aware drivers planned 2026.3)"]
```

## 1. Consensus and leadership

1.1 **Data path: leaderless.** A write is sent by the coordinator to all replicas of the key and acknowledged when `CL` replicas have replied (**[unverified]**, general Cassandra/Scylla design; the docs I fetched do not restate it). There is no leader and no per-partition consensus on the ordinary path; conflicts are resolved by per-cell last-write-wins timestamps, which are assigned by the client or the coordinator from wall clocks. Failure detection uses gossip (a phi-accrual style detector **[unverified]**), and bringing replicas back into agreement is done by hinted handoff, read repair and anti-entropy repair **[unverified]**. Nothing is "failed over", so a node loss costs nothing in time for CL QUORUM with RF 3, but consistency is only as good as the CL arithmetic (R + W > RF) and clocks.

[analysis] For a ledger with RPO 0, this means: QUORUM writes (W=2 of 3) are durable on two nodes, but "durable" depends on the commitlog sync mode. **Default commitlog sync is periodic (about 10 s, [unverified: `commitlog_sync: periodic`, `commitlog_sync_period_in_ms: 10000`])**, so the default configuration does not provide RPO 0 even with QUORUM acknowledgements across two nodes (both may lose the last seconds if they crash together, e.g. a zone power failure). Batch sync mode fixes it at a throughput cost. This is exactly the kind of benchmark footgun to avoid (section 6).

1.2 **Raft for metadata and topology (since 5.x/6.0, default for new clusters).** Raft is used as "an alternative to gossip for topology and schema updates and to achieve stronger consistency than the earlier Paxos-based approach". Schema changes are committed to the Raft log and applied in the same order on all nodes. Topology operations are serialised through a single coordinator (the group 0 leader), which allows several nodes to bootstrap concurrently. Raft needs a quorum of all nodes' group 0 members; without it schema and topology changes are blocked while data reads and writes continue where the CL is satisfiable; the docs recommend three DCs and describe a manual recovery procedure for unrecoverable majority loss. (Raft doc.)

1.3 **Why Raft was added after the fact** (Raft doc, "Why tablets"): gossip allowed concurrent conflicting schema changes and could not run parallel bootstraps; coordinated topology changes needed a consensus log. [analysis] An independent system re-discovered the Zeta position: *metadata and placement go through consensus; data consensus is a separate layer*.

1.4 **LWT with Paxos.** A conditional statement runs a four-step Paxos on the partition: prepare (promise carries the previous row, so no separate read round: fewer round trips than Cassandra's separate read), accept (after the IF is evaluated), learn (base-table update) and an asynchronous prune. **Three synchronous rounds.** Serial consistency applies to prepare and accept. Limitations: conditional batches only within one partition, not for counters, mixing LWT and plain writes on the same data is not recommended, timeouts may still have committed (client must read back). `paxos_grace_seconds` default 10 days, same as `gc_grace_seconds`. Until 2025.4 LWT was *not supported on tablet keyspaces*; 2025.4 added it using a per-table Paxos state table. No latency numbers are published on the page. (LWT doc and release notes via search.)

1.5 **Strongly consistent tables: Raft group per tablet (2026).** Opt-in at keyspace level (`consistency = 'global'`, experimental feature `strongly-consistent-tables`), ordinary CQL, **writes go to the tablet's Raft leader, are appended, replicated to a majority, committed, applied; user-supplied timestamps are not accepted**. Each tablet gets its own Raft group, moving a tablet replica moves the Raft server; group 0 stays for global metadata only. A single global group "would become a bottleneck". Leader routing in the first release (2026.2): a follower proxies to the leader (extra hop); leader-aware drivers that learn the leader per tablet are planned for 2026.3, with forwarding as a fallback for stale caches. Reads: today `read_barrier()` (a quorum round that waits for the leader to apply committed entries); "Raft leases" so that the leader can serve reads locally are planned. Migration, split/merge and recovery of such tablets are also slated for 2026.3. No performance figures are given. (June 2026 engineering post.)

[analysis] This is strong external confirmation of the Zeta architecture (Raft per range, client learns leader, lease-based local reads) from a vendor that built the opposite system first, and it shows the retrofit order: forwarding first, leader-aware client second, leases third. It also warns that tablet migration with Raft needs care (they have deferred it to a later release).

## 2. Client communication and routing

- **Shard-aware drivers** (2021): ScyllaDB listens on a second CQL port, 19042 by default (and 19142 for TLS). A driver that wants a connection to shard `s` of a node picks a local source port `P` such that `P % shard_count == s` and connects to 19042; the server maps the connection to that shard. Combined with token-aware routing, a request lands on the replica node *and* the owning core with **no cross-core hop** and one connection pool per shard. NAT breaks the scheme because the server sees a different source port. Driver support varies (Rust, Go, C++, Python, Java 4.x partially). I found no published latency gain figure in my searches (the original blog may have one; **[unverified]**).
- **Tablet-aware drivers** learn replica locations lazily: a request goes to some node; if that node is not a replica, the response carries routing information for the right location, and later requests go there directly. After a migration, the process repeats. Older drivers still work but slower. (How tablets post.) The tablet map itself is a replicated system table and each node has a copy; Raft keeps copies in sync.
- [analysis] Two lessons for Zeta's client library: (a) route to *the owning core*, not just the owning node, because the thread-per-core design makes a wrong-core arrival a cross-thread hop plus queueing; the source-port trick is clever but breaks behind NAT and load balancers, so in Zeta a better mechanism is an explicit "shard id" in the connection handshake or a per-core listening port. (b) Learn locations lazily from error/redirect responses; never require a client to fetch a full table map.

## 3. Partitioning and rebalancing

- Old design: vnodes (static token ranges per node), one node bootstrapped at a time, bootstrap "many hours, sometimes a day" for big nodes. Reasons given for tablets: storage per vCPU doubled between instance generations (i4i vs i3en) so streaming per core takes longer, tiny cells cost CPU, leaderless operators had to coordinate topology operations manually, and static token assignment prevented dynamic data movement. (Why tablets.)
- **Tablets:** each partition maps deterministically to a tablet; a tablet is about **5 GB** of data and is the smallest replication unit; tables get many tablets if large and few if small; tablets split as tables grow (merge is not described); each tablet has replicas on different nodes by RF and is placed on a specific shard. A **load balancer** (runs on one node at a time, restartable from the tablets table) moves tablets across nodes for global balance and across shards within a node, drives migrations, rebuilds and repairs, and serialises transitions through Raft (e.g. no RF change until the previous rebuild finishes). Cleanup after a move is per tablet and does not rewrite SSTables, so it is cheap. Constraints: needs `NetworkTopologyStrategy`; a keyspace cannot be altered into tablets mode; counters, CDC and Alternator were unsupported in tablet keyspaces in 6.2 (LWT in 2025.4); data is not resharded on restart.
- Measured by the vendor: bootstrap about 4x faster in the write scenario and up to 30x in others (3 nodes preloaded with 650 GB per replica, moderate mixed workload, bootstrap three nodes then decommission three, harness scylla-cluster-tests; instance types not stated); a January 2026 vendor post against Cassandra reports 7.2x (9x with cleanup) faster scale-out. Vendor claim: a cluster can double or quadruple throughput in about 15 minutes.

[analysis] The tablet map is the same idea as Zeta's ranges: a deterministic, replicated map of key ranges to replicas. The significant difference is size: **5 GB tablets** target a shard-per-core store where a tablet is the unit of streaming, cleanup and balancing. Zeta's range size is therefore a unit-of-recovery decision: bigger ranges mean fewer Raft groups, slower snapshot catch-up. Scylla's evidence is that moving data in the unit of an SSTable-aligned range without rewriting SSTables is what makes elasticity quick (compare YugabyteDB's post-split compaction, yugabytedb.md §3).

## 4. Consistency levels

Tunable per request: ONE, TWO, QUORUM, LOCAL_QUORUM, EACH_QUORUM, ALL, and SERIAL / LOCAL_SERIAL for LWT. No transactions beyond single-partition LWT and logged batches (**[unverified]** batchlog). Read-your-writes requires R + W > RF. In the new strongly consistent tables, linearizable per tablet (single Raft group), no cross-tablet transaction.

[analysis] The tunable-consistency matrix is the exact opposite of Zeta's SPEC §1.4 philosophy of one strong default. The cost visible in the Scylla material is exactly the one Zeta wants to avoid: operators must pick CL/serial CL, mixed LWT and non-LWT access is declared unsafe, and a timed-out write has an unknown outcome.

## 5. Transactions

- LWT: three consensus-style rounds per conditional write, per partition only (section 1.4).
- Raft tables (experimental): one Raft round per write at the leader; no multi-partition transactions announced.
- No distributed transactions across partitions. [analysis] The most relevant benchmark for Zeta is therefore Scylla LWT vs Zeta single-range write: Paxos 3 rounds vs 1 Raft round.

## 6. Overload protection and tail-latency mechanisms

- **Shard-per-core with message passing** (Seastar) removes locks and gives each core its own queue, so a slow request on core A does not stall core B (**[unverified]**, from the Seastar design). A hot partition, however, is capped by *one* core, which Scylla addresses with load balancing of tablets across shards and by client-side rate limits per partition ("per-partition rate limit" feature **[unverified]**).
- The **Seastar I/O scheduler** gives each scheduling class (foreground reads/writes, compaction, streaming, repair) a share of the per-shard disk bandwidth and enforces per-shard request rates calibrated by `iotune` **[unverified]**, plus a **compaction backlog controller** (a control loop that raises compaction shares as backlog grows) **[unverified]**. [analysis] Same goal as Zeta's R-LAT-3 paced background work; Scylla's controller is feedback-based (reactive), Zeta's is deterministic pacing per unit of foreground work. If Zeta's pacing proves hard to tune, a backlog-proportional controller with a hard cap is the known-good fallback.
- **Speculative retry and hedged reads** at the coordinator (read from another replica if the first is slow) **[unverified]**; a classic tail-latency tool that leaderless systems have for free and Raft leaseholder systems do not (only follower reads at a bounded-stale timestamp can be hedged).
- Backpressure: coordinator limits memory for in-flight requests and sheds with `Overloaded`/timeouts **[unverified]**.

## 7. Benchmarks

All vendor-published, no hardware details on the summary page:
- Aerospike comparison: Scylla sustained **7.5 M inserts/s at 4 ms P99** (hardware and durability not stated on the page); Aerospike held P99 at or below 1 ms at lower throughput.
- Cassandra 2x-5x throughput; CockroachDB "9.3x throughput at 1/4 latency"; MongoDB up to 20x throughput and 68x lower P99; Bigtable "26x throughput"; DynamoDB cost 40.9x-282.5x lower (modelled, not measured).
- Source: https://www.scylladb.com/product/benchmarks/ (all ScyllaDB-run, no consistency/durability settings listed; not independently verified). **Not comparable with Zeta**: unknown RF, CL, commitlog sync mode, hardware.
- Independent numbers: none found in this pass.

**Done (2026-12-22, E-0206):** `scripts/bench/targets/scylla.sh` and `crates/zeta-bench/src/target/scylla.rs`, with the settings below, W7 and W8 as client-side sagas of single-partition LWTs. **Simplified on 2026-12-26 (E-0306).** With tablets, an index needs a keyspace with as many racks as replicas (https://docs.scylladb.com/manual/branch-2026.1/architecture/tablets.html), so the benchmark's three nodes are three racks; a conditional batch returns a row for each conditional statement only (https://docs.scylladb.com/manual/stable/features/lwt.html).

**How Zeta could benchmark it.** Docker image `scylladb/scylla` on Linux, e.g. three containers or three processes with `--smp 2 --memory 1G --overprovisioned 1` (or `--developer-mode 1` only for tests; developer mode turns off I/O checks), RF 3, `NetworkTopologyStrategy` with tablets on or off. **Fair settings for an RPO 0 comparison: `commitlog_sync: batch` (with a small `commitlog_sync_batch_window_in_ms`), write CL QUORUM, read CL QUORUM (or LOCAL_QUORUM), tables with `compression = {}` and no caching beyond the row cache configured to match Zeta's block cache.** Load generators: `scylla-bench` (Go) or `cassandra-stress`. Rust client: the `scylla` crate (scylladb/scylla-rust-driver, version 1.x, Apache-2.0/MIT, async on tokio, built-in shard and tablet awareness, builds with stable Rust). For LWT, test `INSERT ... IF NOT EXISTS`. Alternator (DynamoDB API) is also available in the same image.

## 8. What Zeta should take (ranked)

1. **Core-aware client routing.** Evidence: shard-aware drivers exist precisely to avoid a cross-core hop; the Rust driver implements it. Effect: lower p99 and CPU per request by removing a queue crossing; real for Zeta's thread-per-core goal (SPEC §4.3). Effort: medium (a handshake field giving the connection's target core, per-core listeners or accept-then-hand-over, client pool per core). **Wire protocol: human gate.** Prefer an explicit handshake field to the source-port trick, which breaks behind NAT/Kubernetes services.
2. **Lazy learning of range locations, with redirect hints in the error/response**, never a full map fetch. Evidence: tablet-aware drivers. Effect: cheap cold starts and robust migration. Effort: small. Wire protocol touched (error payload carries the new leaseholder).
3. **Order of retrofits as a roadmap warning**: Scylla's per-tablet Raft shipped with forwarding first, deferred migration/split/merge, and leases last; Zeta should make sure range **split, merge and replica movement are in the first multi-Raft release's DST suite**, not later, because that is where Scylla stopped. Effect: schedule risk. Effort: planning only.
4. **Large, SSTable-aligned data-movement units with cheap cleanup** (no SSTable rewrite on move). Evidence: tablets cleanup design. Effect: fast scale-out without compaction storms (R-PART-2, R-LAT-1). Effort: medium, depends on the engine: ranges that do not span SSTable key boundaries, or a cheap key-range filter on read until compaction. May touch the on-disk format (**human gate**).
5. **Backlog-controller fallback for background work** (compaction/GC): proportional control with a hard budget. Evidence: Scylla's controller **[unverified]**. Effect: insurance for R-LAT-3. Effort: small.
6. **Hedged reads for non-strong read modes** (R-CONS-3: send to a second replica after a delay of p95). Effect: tail-latency cut for stale reads. Effort: small, client-side. No format change.
7. Keep "cluster metadata through consensus, data consensus separate" (already Zeta's choice); cite as independent confirmation in EVOLUTION.

## 9. What Zeta should not take

- Leaderless replication with tunable consistency and last-write-wins timestamps; wrong model for a ledger (SPEC R-CONS-1), and conflicts need CL arithmetic.
- Paxos LWT (3 synchronous rounds per conditional write); Zeta's single-range write is one Raft round.
- Gossip for failure detection or schema.
- A default sync mode that is not RPO 0; never benchmark Scylla with the default commitlog settings against Zeta.
- The source-port shard-selection hack (NAT).
- Two consensus mechanisms for different table kinds (Paxos tables vs Raft tables); Scylla's coexistence of LWT-Paxos, group-0 Raft and per-tablet Raft shows the cost in documentation and limitations (Alternator, CDC, counters unsupported on some).

## 10. Verdict on adopting ScyllaDB

Not as a component: C++ on Seastar, its own runtime and I/O scheduler, cannot be driven by a deterministic simulator, the license changed to source-available in 2025 (The Register: https://www.theregister.com/2025/06/18/scylladb_license_change/; **[unverified details]**), and the replication model does not fit. As a *comparison target* it is worth running with `commitlog_sync: batch`, because its thread-per-core design is the closest published relative to Zeta's performance goals.
