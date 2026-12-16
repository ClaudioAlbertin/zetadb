# YugabyteDB: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, one shared fsynced Raft log per node as the only WAL, own LSM, HLC timestamps, non-interactive transactions, leaseholder reads). Date: 2026-12-17.

## Method and confidence

I read the official YugabyteDB architecture docs (fetched through a summarising tool, so wording and numbers should be re-checked against the pages before they enter the spec) and the published YCSB result pages. I did not read the DocDB source code or the SIGMOD 2022 YugabyteDB paper. Facts without a link, or from my memory of the codebase, are marked **[unverified]**. My own reasoning is marked **[analysis]**. Nothing here was measured by me.

Sources:
- Raft in DocDB: https://docs.yugabyte.com/preview/architecture/docdb-replication/raft/
- Single-row/single-shard transactions, leader leases, hybrid time leases, safe time: https://docs.yugabyte.com/preview/architecture/transactions/single-row-transactions/
- Distributed transactions: https://docs.yugabyte.com/preview/architecture/transactions/distributed-txns/
- Transactional I/O path: https://docs.yugabyte.com/preview/architecture/transactions/transactional-io-path/
- Read restarts and clock skew: https://docs.yugabyte.com/preview/architecture/transactions/read-restart-error/
- DocDB storage: https://docs.yugabyte.com/preview/architecture/docdb/performance/
- Tablet splitting: https://docs.yugabyte.com/preview/architecture/docdb-sharding/tablet-splitting/
- Read replicas: https://docs.yugabyte.com/preview/architecture/docdb-replication/read-replicas/
- Failover demo: https://docs.yugabyte.com/preview/explore/fault-tolerance/macos/
- Flags: https://docs.yugabyte.com/preview/reference/configuration/yb-tserver/
- YCSB: https://docs.yugabyte.com/stable/benchmark/ycsb-ycql/ and https://docs.yugabyte.com/stable/benchmark/ycsb-jdbc/

## 0. Shape of YugabyteDB

```
 client (YSQL = PostgreSQL wire, or YCQL = Cassandra wire; "smart" drivers know the topology)
   |
   v
 +---------------------- YB-TServer (one per node) ------------------------------+
 | Query layer: PostgreSQL fork (YSQL) or CQL layer. Acts as TRANSACTION MANAGER  |
 |   - picks ht_read, sends reads to tablet leaders, writes intents, commits      |
 | DocDB: many tablets per node; each tablet = 1 Raft group (RF 3)                |
 |   +-- tablet peer --------------------------------------------------------+   |
 |   | Raft log (WAL, fsync policy: see 5.2)                                  |   |
 |   | RegularDB  (RocksDB fork, WAL off, MVCC by hybrid time in the key)     |   |
 |   | IntentsDB  (second RocksDB: provisional records of in-flight txns)     |   |
 |   +------------------------------------------------------------------------+   |
 |   server-global block cache, server-global memstore limit                      |
 +--------------------------------------------------------------------------------+
   ^                                             ^
   | heartbeats (tablet reports)                 | transaction status tablets
 YB-Master (3 nodes, itself a Raft group): catalog, tablet placement, load balancer,
   tablet splitting decisions
 Optional: read-replica cluster (non-voting observers, async, timeline consistent)
```

It resembles a TiKV/CockroachDB hybrid: Raft per tablet, a shared (server-wide) cache but one RocksDB per tablet, HLC-style "hybrid time", and a transaction manager living in the node that serves the query.

## 1. Consensus and leadership

1.1 **Raft per tablet.** Each tablet is a Raft group. YugabyteDB started from Apache Kudu's Raft and added enhancements; the docs name leader leases and a pre-voting state during learner mode (raft page above). Writes are applied to DocDB only after a majority accepted them.

1.2 **Leader leases (time-based).** The leader sends a lease interval, example 2 s, with every `AppendEntries` including heartbeats. Followers add it to their own monotonic clock. A newly elected leader cannot serve consistent reads or accept writes until the previous leader's lease has expired; voters report the remaining lease time in `RequestVote` responses, so the new leader knows how long to wait. The safety assumption is bounded drift between monotonic clocks, not synchronised clocks (the docs use 500 us/s as the example, handled by multiplying delays by 1.001). (single-row-transactions page)

1.3 **Hybrid-time leases.** Separately from the leader lease, the leader computes `ht_lease_exp` (current hybrid time plus a fixed duration, example 2 s), replicates it, and thereby holds *exclusive right to assign hybrid times* up to that point; a majority-replicated watermark of these values is used. The purpose is that a new leader can never assign a hybrid time lower than one the old leader may have issued, and that **safe time** for reads can be computed: safe time is the larger of the last committed entry's hybrid time and (first uncommitted entry's hybrid time minus epsilon, or, if nothing is uncommitted, the minimum of current hybrid time and the replicated `ht_lease_exp`). Followers learn safe time through `AppendEntries`, which is what makes follower reads cheap (1.6). [analysis] This is the cleanest published treatment of how a lease and an HLC interact; Zeta's R-TXN-7 invariant ("a leaseholder never serves a read below the commit timestamp of an acknowledged write") needs the same kind of "no timestamps below X will ever be issued" promise on leader change.

1.4 **No-op on election.** A new leader must replicate a no-op entry in its own term before serving up-to-date reads or read-modify-write. (Same condition as Zeta's R-HA-2a and TiKV's local reader.)

1.5 **Failover times.** The distributed-transactions page says a tablet leader failure leads to a new leader "in about 2 seconds", and the transaction latency grows by that amount. The fault-tolerance demo says the whole process "takes approximately 3 seconds" when a node is killed. The node is declared DEAD only after 60 s without a heartbeat (re-replication starts later, as in TiKV, decoupled from failover). `raft_heartbeat_interval_ms` is 500 ms (flag reference). **[unverified]** From memory, a leader is suspected after `leader_failure_max_missed_heartbeat_periods` = 6 missed periods, i.e. 3 s, with the 2 s lease then overlapping; the 2-3 s observed is consistent with a tuned lower value on newer releases; confirm in source before relying on any of these.

1.6 **Follower reads and read replicas.** Follower reads trade freshness for locality; a partitioned follower returns a frozen snapshot until it heals (single-row page). Read replicas are non-voting observers in a separate cluster with their own replication factor, receiving a timeline-consistent copy asynchronously; they add no write latency (read-replicas page). The staleness bound for follower reads is a session setting (`yb_follower_read_staleness_ms`, default **[unverified]** 30 s).

## 2. Client communication and routing

- Clients speak PostgreSQL or Cassandra wire protocols. The *node* the client connects to runs the query layer and acts as transaction manager, so there is an extra hop client -> any TServer -> tablet leader unless the "smart driver" connects to a node with the tablet leader or uses topology-aware load balancing (YugabyteDB smart drivers; I could not fetch the doc page, so details are **[unverified]**). The TServer caches tablet locations from the master and retries on leader change.
- [analysis] The hop through a general-purpose query layer is the main structural latency cost versus a direct client -> leaseholder protocol such as Zeta's. It shows up in the YCSB numbers in section 6: YSQL reads cost 1.5-4 ms mean, YCQL 1-1.6 ms, on the same hardware.

## 3. Partitioning and rebalancing

- Sharding: hash (default for tables with hash-first primary keys, 16-bit hash space) or range. Each table is cut into tablets; with automatic splitting enabled (default since 2.18.0) a new hash-sharded table starts with one tablet per node. Small servers get fewer (up to 2 cores: one tablet per cluster; up to 4 cores: two). (tablet-splitting page)
- **Phased automatic split thresholds**, depending on how many tablets a node already holds: below 1 tablet per node, split above 128 MiB; below 24 per node, split above 10 GiB; beyond that, above 100 GiB. The two children then need a full compaction to drop keys they no longer own, which raises CPU and I/O (the page notes this). `max_create_tablets_per_ts` caps the total; `outstanding_tablet_split_limit` bounds concurrent splits.
- [analysis] The phase design is interesting: tiny ranges early so a new table spreads over nodes quickly, big ranges later to keep per-tablet overhead (Raft heartbeats, memstores, RocksDB instances) bounded. The need for post-split compaction is the cost of one-RocksDB-per-tablet without hard-linked, key-bounded SSTs; **[unverified]** I recall newer versions split by hard-linking files and filtering on read, but the docs page does not say.
- The YB-Master runs the load balancer and moves leaders and replicas. Failure re-replication is slow on purpose (DEAD after 60 s).

## 4. Consistency levels

- Default reads from the leader are up to date. Follower reads are bounded-stale. Read replicas are timeline consistent.
- YugabyteDB gives snapshot and serializable isolation (YSQL also read committed). It is **not** strictly serializable across tablets without waiting: a read at `ht_read` can miss a write whose commit timestamp lies within the clock-skew window, which is handled by **read restarts** (section 5.3), not by commit wait.

## 5. Transactions and their round trips

5.1 **Single-row and single-shard fast path.** A mutation on one row, or rows in one tablet, is one Raft record, so one consensus round trip. It does not touch the transaction status table. Read-modify-write such as `UPDATE ... SET x = x + 1` or `INSERT ... IF NOT EXISTS` is also one round trip, against about four for Cassandra LWT (single-row page). Hybrid times on a tablet's log entries are strictly increasing and serve as MVCC timestamps. This is the same structure as Zeta's R-TXN-3.

5.2 **Distributed transactions** (distributed-txns and transactional-io-path pages):
1. The TServer that received the request becomes the transaction manager. It creates a record in a **status tablet** (itself a Raft group, pending/committed/aborted, plus participants, isolation level, priority). Ideally the status tablet leader is on the same server.
2. It writes **provisional records (intents)** to every participant tablet. Intents live in a separate RocksDB (IntentsDB) beside RegularDB; they also act as persistent locks. Writes to different tablets happen in parallel; each is one Raft round on its tablet. Conflicts abort (fail-on-conflict with random priority) or, in newer versions, wait in queues **[unverified]**.
3. Commit is **one RPC to the status tablet**, whose Raft log makes the committed state durable. The commit hybrid time is taken from the status tablet's clock when the entry is appended. The participants are listed in the commit record.
4. The client is acknowledged. The status tablet then asynchronously tells the participants to apply (replace intents with regular records at the commit timestamp), retries until all acknowledge, and then deletes the status record.
5. The transaction manager heartbeats the status tablet; if it dies the intents expire and the status tablet aborts the transaction.

Critical path for a multi-tablet write transaction: **two sequential consensus rounds** (intents on all participants in parallel, then the commit in the status tablet), plus one client-to-manager hop. Compare Zeta R-TXN-6: intents, transaction record and commit are issued in parallel, one consensus round on the fast path. Zeta saves one round (of the order 1 ms in a zone, several ms across zones). YugabyteDB has the cost of the status tablet being a separate Raft group; a transaction that touches only local data still pays for it. **[unverified]** I recall YugabyteDB added *local* transaction status tables per region (tablespace-based) to avoid cross-region status round trips; Zeta has no analogue today.

5.3 **Reads across tablets and clock skew.** `max_clock_skew_usec` defaults to **500 ms**. A read picks `ht_read` and `global_limit = now + max_clock_skew`. Records after the limit are ignored, records at or before `ht_read` are visible, and records in between force a **read restart** with a later `ht_read`; each tablet reports `local_limit_tablet` to cap further restarts (transactional-io-path and read-restart pages). Users see "Restart read required" and are told to retry; mitigations are `SERIALIZABLE READ ONLY DEFERRABLE` or `yb_read_after_commit_visibility = deferred` (wait out the max skew before reading), a larger output buffer so YSQL can retry internally, or `relaxed` (drops read-after-commit).

[analysis] This is the best argument for Zeta's R-TXN-7 design. The uncertainty-window approach (CockroachDB uses the same idea) either costs retries or makes latency depend on a configured skew bound of hundreds of milliseconds. Zeta's design replaces it by having each leaseholder return its HLC and flag versions in (ts, h_i], with at most one extra round. The price is the documented R-CONS-7 anomaly. YugabyteDB shows what the alternative looks like to operators: a user-visible error class and three different settings to avoid it.

5.4 **Intents DB cost.** Each in-flight transaction writes its data twice (intent, then regular record) and the intents need cleanup. [analysis] A reason to prefer R-TXN-1/2 (no lock outliving the commit protocol) and, if possible, to write intents into the same LSM with a short lifetime.

## 6. Storage layer (brief; the engine is covered elsewhere)

- One RocksDB per tablet (two with IntentsDB), **RocksDB WAL disabled** because the Raft log already journals every change; the engine tracks the Raft sequence id up to which memtables have been flushed, so Raft logs can be garbage collected and replay on restart is bounded. MVCC uses hybrid timestamps encoded in keys, not RocksDB sequence numbers. Block cache is server-wide and scan resistant; memstore limit is server-wide and the memstore holding the oldest hybrid time is flushed first, because it blocks log GC. Bloom filters are key-component aware; SSTs carry min/max hints on key components for range pruning. (docdb performance page)
- This is **exactly Zeta's stage-2 design** (no engine WAL, applied Raft index as the durable tag) and a second major system (after TiKV's RFC 0093) that converged on it. The flush-oldest-first rule is a useful, simple policy for Zeta's memtable flush choice. **[analysis]**

## 7. Overload protection

- Docs list `tablet_server_svc_queue_length` = 5000 (queue of read/write requests per service; excess is rejected). Memory soft limits and a global memstore limit exist **[unverified]**. I found no published admission-control design comparable to DynamoDB's or TiKV's flow control; YugabyteDB leans on queue limits, rejection and client retry.
- Read restarts and transaction conflicts are retried client-side or in the YSQL layer; this converts overload and skew into latency tails.

## 8. Benchmarks

Published by YugabyteDB itself (vendor numbers; YCSB; **no p99 reported**):

| Setup | Workload | Throughput | Read mean | Write mean |
|---|---|---|---|---|
| 3 x c5.4xlarge (16 vCPU, 32 GB, 2 EBS volumes), same AZ, client in AZ, 1 M rows, 32 load / 256 run threads, YCQL | A (50/50) | 108,249 ops/s | 1 ms | 3.5 ms |
| same | B (95/5) | 141,061 | 1.6 ms | 4 ms |
| same | C (read only) | 188,111 | 1.3 ms | - |
| same | F (RMW) | 80,451 | 1 ms | 5 ms |
| same, YSQL via JDBC | A | 37,443 | 1.5 ms | 12 ms |
| same, YSQL | B | 66,875 | 4 ms | 7.6 ms |
| same, YSQL | C | 77,068 | 3.5 ms | - |

Version, replication factor, value size and durability settings are not stated on the pages. Treat as **not comparable**: EBS volumes, 256 client threads (mean latency under heavy queueing), unknown durability. Zeta's own cross-database run (BENCHMARKS.md) uses 2 CPUs per node; scaling by vCPU is not meaningful. A third-party Medium comparison with TiDB reported p99 around 4-7 ms at 16-128 threads, hardware unknown **[unverified secondary]**.

**How Zeta could benchmark it.** Run it as a server: Docker image `yugabytedb/yugabyte` (Linux), three containers or three `yugabyted` nodes with RF 3, constrained to 2 CPUs each. Clients: for YCQL any CQL driver (the Rust `scylla` crate speaks CQL and is Apache-2.0/MIT, builds with stable Rust; **[unverified]** whether it works against YCQL without tweaks), for YSQL `tokio-postgres`. YCSB (Java) is what they use. Fair-comparison settings: replication factor 3; **durable WAL writes on** (**[unverified]** `durable_wal_write` is false by default in older versions with a timed interval flush; verify, because an RPO 0 comparison needs fsync before acknowledgement); block cache sized equal to Zeta's; compression off (`--enable_ondisk_compression=false` **[unverified]** name); use a mean and a p99/p99.9 reported by our own harness, not YCSB's; single-shard keys for the fast path and 2-key cross-tablet transactions separately. No maintained Rust binding exists for DocDB itself; it is not embeddable.

## 9. What Zeta should take (ranked)

1. **Validation, not change: no engine WAL plus Raft index as the flush frontier, flush the oldest memtable first.** Two independent systems (TiKV, YugabyteDB) do this. Effect: simplicity, no double fsync. Effort: none (already done). No format change.
2. **Hybrid-time lease wording for R-HA-2a / R-TXN-7.** Make explicit that a leader's right to issue timestamps ends at a replicated bound, and that a new leaseholder's HLC starts at or above the old bound (old lease end + max offset, or the previous leader's replicated `ht_lease_exp`). Also derive follower/closed-timestamp safe time from the min of (last committed entry time, replicated lease bound). Effect: correctness, cheap follower reads (R-CONS-3). Effort: small spec text plus a DST scenario (leader pause past lease, then new leader issues a lower timestamp). Format impact: lease bound is part of `AppendEntries`/heartbeat messages, so **wire-protocol change, human gate**.
3. **Keep the single-shard fast path as the unmeasured-cost-free path and verify it by test**: one Raft round, no status record, no intents (R-TXN-3). Already planned.
4. **Phased split thresholds** (many small ranges while a table is small, larger later). Effect: faster initial spread and bounded per-range overhead; effort small; no format change. SPEC R-PART-2 only says ranges split by size and load, so the thresholds are open for Zeta to choose.
5. **Use YugabyteDB's read-restart/skew experience as evidence for R-TXN-7**: record in EVOLUTION that the uncertainty-window design needs a 500 ms default skew bound and user-visible restart errors, and that Zeta's one-extra-round design avoids it. Effect: tail latency and API simplicity.

## 10. What Zeta should not take

- A **separate status-tablet Raft group** for every transaction commit; it costs a sequential round that Zeta's parallel commit avoids.
- A **separate IntentsDB**. Doubles writes for transactional data.
- **Query-layer-as-transaction-manager hop** (client -> arbitrary node -> leader). Zeta's client library should talk to the leaseholder directly.
- A **500 ms default clock-skew bound with read restarts** as the cross-range consistency tool.
- **One RocksDB per tablet with post-split compaction**; it makes splits expensive.
- Their configuration surface (hundreds of flags, e.g. per-flag skew, queue lengths), contrary to R-K8S-4.

## 11. Verdict on adopting YugabyteDB or DocDB

Not applicable as an embedded engine: DocDB is not separable from the TServer and Raft layer, is C++ with a RocksDB fork, and cannot run under Zeta's simulator. As a whole system it is a SQL database with a very different surface (PostgreSQL fork). It is useful as a **comparison target** (with fsync verified on) and as a source of design evidence, not as a component. Licence: Apache 2.0 for the core with some features under the Polyform Free Trial licence **[unverified]**.
