# CockroachDB's KV layer: what Zeta can learn from it

Zeta is a distributed key-value database in Rust (multi-Raft, fsynced Raft log as the only WAL, own LSM engine, deterministic simulation, targeting ledgers and payments with RPO 0). This note covers CockroachDB's key-value layer only (ranges, leases, transactions, storage and overload protection), not SQL. Date: 2026-12-17.

## Method and confidence

I read the official architecture docs and Cockroach Labs blog posts listed below. I could not read the SIGMOD paper on leader leases or the design docs in the repository, so lease timing numbers and the raft-engine details are **[unverified]** or secondary. My own reasoning is **[analysis]**. Docs sometimes omit defaults (election timeout, range size); I give those from memory with a marker.

Sources:
- Transaction layer: https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer
- Replication layer: https://docs.cockroachlabs.com/docs/stable/architecture/replication-layer
- Parallel commits: https://www.cockroachlabs.com/blog/parallel-commits/
- Admission control: https://www.cockroachlabs.com/blog/admission-control-in-cockroachdb/
- Leader leases: https://cockroachlabs.com/blog/distributed-database-leader-leases and a third-party review of the paper, https://emptysqua.re/blog/review-scalable-leader-leases-for-multi-consensus-groups-in-cockroachdb/ (secondary)
- Storage layer docs (Pebble write amplification, value separation): https://www.cockroachlabs.com/docs/dev/architecture/storage-layer
- For comparison: research/tikv.md.

## 0. Shape

```
 SQL gateway (any node)                                  txn coordinator lives here:
   DistSender: range cache (key span -> range -> leaseholder hint)   |  tracks write set,
        |  batch of requests per range                                |  heartbeats record,
        v                                                             |  refreshes reads
 +---------------- node (one process, several stores = disks) -------------+
 | admission queues (CPU slots, KV tokens, IO tokens per store)           |
 |   -> replica (range): latches, lock table, timestamp cache             |
 |   -> Raft group per range (leader == leaseholder with leader leases)   |
 |   -> store: Raft log + state in Pebble (LSM); closed timestamp side    |
 |      transport; store liveness fabric between stores                   |
 +------------------------------------------------------------------------+
 ranges: ~512 MiB default, split by size and load [unverified numbers];
 meta1/meta2 ranges map keys to ranges; allocator moves replicas and leases
```

## 1. Ranges, leases and the leader

- Each range is a Raft group with 3 or more replicas. One replica is the leaseholder: it alone serves reads and proposes writes, and it serves reads without going through Raft (replication-layer docs).
- Since v25.2 the default is **leader leases**: the Raft leader is always the leaseholder (except briefly during transfers). Stores "fortify" a candidate; the lease is supported as long as a quorum of stores supports the leader through **store liveness**, a node-to-node liveness mechanism, replacing the node-liveness record stored in a system range (docs, blog). The design has three parts: the liveness fabric (store liveness; TLA+ model in the repository), leader fortification (a Raft change so a leader does not lose leadership unexpectedly) and leader leases (merging leader and leaseholder). Source: leader-leases blog.
- History: first, expiration leases per range (each renewal is a Raft write, expensive at many ranges); then epoch leases tied to a node-liveness record in a system range (cheap, but that range is a single point of failure and a node that can heartbeat liveness while partitioned from its followers keeps a useless lease). Leader leases remove both problems. The paper reports lease-maintenance CPU down by up to 85% at scale (blog; vendor number).
- Disk stalls: with leader leases a node that cannot write to disk cannot keep its store-liveness support, so it loses its leases; a liveness heartbeat does a synchronous disk write first (GitHub issue cited by the review). This is a deliberate fail-stop-on-disk-stall property.
- Failover times: docs say a dead leaseholder's lease moves within "a few seconds", and only once a request needs the range; partitions between leaseholder and followers heal within 20 s; liveness-related unavailability under 1 s (all are vendor-stated, internal tests). The Raft election timeout is scaled by a random factor between 1 and 2, and the docs do not give the base values. From memory the default Raft tick is 200 ms and the election timeout 3 ticks-ish **[unverified]**; the blog gives no precise failover time.
- Quiescence: idle ranges stop ticking (like TiKV hibernation) **[unverified]**; with store liveness, fabric heartbeats are per store pair rather than per range, so a store with a million ranges sends one stream of heartbeats. This is the design TiKV's note called "store-level coalescing" (research/tikv.md, section 1.3).

**For Zeta [analysis].** Zeta's leases today are per range and reads are local. The CockroachDB story is a warning about cost: expiration leases cost a Raft write per renewal per range, and with thousands of ranges that dominates. Store-level liveness with leader fortification is the scalable design; its safety depends on a bounded clock offset. This is consensus and replication logic (human-gated), but should be noted in the spec as the intended route to fast, cheap failover.

## 2. Transactions

Source for this section: transaction-layer docs and the parallel-commits blog.

- **Write intents.** A write is a provisional MVCC value, replicated via Raft, that doubles as an exclusive lock and points at the transaction record. Readers that hit an intent check the record: committed, aborted or pending.
- **Transaction record.** Stored in the range of the transaction's first write; states `PENDING`, `STAGING`, `COMMITTED`, `ABORTED`. A missing record is judged by the intent's timestamp against a liveness threshold; the coordinator heartbeats the record while the transaction lives.
- **Parallel commits.** At commit, the coordinator writes the record as `STAGING` with the list of in-flight writes, in parallel with the intent writes. A transaction is implicitly committed once all listed writes succeeded. The client is acknowledged after one consensus round instead of two; the record is later marked `COMMITTED` and intents are resolved asynchronously. If a coordinator dies, an observer runs a status recovery: it checks each listed write; if any is missing it uses the timestamp cache to block that write and aborts, otherwise it commits. The blog says cross-range commit latency roughly halves and grows at the speed of round-trip time rather than twice that; no absolute numbers are given.
- **Timestamp cache and read refresh.** Leaseholders keep a high-water mark of reads. A write below it has its timestamp pushed above it. A SERIALIZABLE transaction whose timestamp was pushed re-checks (refreshes) its earlier reads at the new timestamp; if something changed it restarts. READ COMMITTED skips this.
- **Uncertainty intervals.** With only bounded clock skew (default max offset 500 ms **[unverified]**), a read that sees a value slightly above its timestamp cannot tell whether it was written earlier; the transaction pushes its timestamp past the value (and may refresh). Reads on the gateway node avoid this.
- **Closed timestamps and follower reads.** A leaseholder promises not to accept writes at or below a closed timestamp that trails the present by a few seconds; followers can serve consistent reads at or below it without contacting the leaseholder. `AS OF SYSTEM TIME` queries use this.
- **Non-blocking transactions and GLOBAL tables.** For read-mostly data, writes are pushed into the future so followers can serve present-time consistent reads; the writer pays by commit-waiting until its clock passes the commit timestamp.
- **Consistency.** Serializable by default, with a statement-level read committed option; linearizable per key, and the docs describe only a weaker "causal reverse" anomaly between independent transactions on disjoint keys **[unverified in detail]**. Isolation is stronger than most stores offer.

**Round trips [analysis].** A one-range write: client to leaseholder, one Raft round (leader to quorum with fsync), reply: about one consensus round plus client hop. A multi-range transaction with parallel commits: intents and staging record written in parallel, so one consensus round latency after the last statement, plus the earlier statements' writes (each write statement is a consensus round unless pipelined; CockroachDB pipelines intent writes **[unverified]**). Reads at the leaseholder are local. Compare TiKV (research/tikv.md section 4): Percolator needs two sequential rounds plus timestamp fetches; async commit gets one.

**For Zeta [analysis].** Zeta's plan (HLC + non-interactive parallel commit) is close to CockroachDB's. Take: the STAGING-record recovery rule; the timestamp cache as an explicit recoverable per-range value (on lease change set it to the lease start or `now + max_offset`); pipelined intents; and the commit status being derivable from the staged write list without the coordinator. Refresh and uncertainty handling are only needed for interactive transactions. If Zeta's transactions are one-shot (all keys known at submit), refresh logic disappears: the coordinator picks a timestamp, and conflicts either wait or abort. Keep the tests for the sticky cases: coordinator death mid-STAGING, and writes arriving after a recovery decided to abort (the timestamp cache blocks them).

## 3. Admission control (the part that matters most for Zeta's stalls)

Source: admission-control blog (v21.2, extended in v22.1); numbers are Cockroach Labs'.

- Work is queued before it runs, in queues that know priority, not in Go's scheduler. Ordering is (tenant, priority, transaction start time): FIFO per priority, coarse fair share between tenants.
- Queues: KV-storage CPU, response from KV, response from DistSQL, and per-store write queues. A higher queue admits only when the lower one is empty.
- CPU uses **slots**: the count adapts every 1 ms from runnable goroutines per CPU (threshold about 32, additive increase and decrease), with grant chaining to avoid bursts. Store writes use **tokens**, because LSM work finishes after the write returns.
- **LSM overload.** Overload shows as read amplification growing (they saw ~1000 sublevels in bad cases). Writes are throttled when the L0 read amplification exceeds a threshold (default 20 sublevels). Tokens are computed in 15 s intervals, then smoothed over 1 s ticks, from the bytes added to and compacted out of L0 **[unverified timing details]**; each write consumes byte tokens in proportion to its size. A node under L0 pressure therefore shapes the rate at which it accepts writes to match what compaction can drain, instead of letting L0 grow and reads degrade. Later versions add similar tokens for flush ("elastic" tokens for background work such as backups, which get only leftover capacity) **[unverified]**.
- **Lock priority inversion:** transactions that hold locks get a priority bump.
- **Epoch-LIFO** under extreme overload with deadlines: work grouped into 100 ms epochs, newest epoch first, so recently arrived work that can still meet its deadline is served rather than stale work. Example: 1 s deadline, 10 ms service time: p50 fell from 671 ms to 96 ms, p75 from 1 s to 184 ms, p99 rose.
- Overhead under 1% CPU. TPC-C, 3000 warehouses, 3 nodes: throughput held about 1050 txn/s with admission control; without it, it fell from 1200 to 400 txn/s within 10 minutes.
- **WAL failover** (v24.x) lets a store write its WAL to a second disk when the first stalls; I could not load the post, so the details are **[unverified]**.

**For Zeta [analysis].** Zeta's worst write stalls are 0.8 to 3.4 s in the in-process benchmark (BENCHMARKS.md), caused by one thread doing flush and compaction in turn. TiKV's note shows the same problem solved by replacing the engine's own stall with a smoothed throttle at the scheduler; CockroachDB does it with byte tokens derived from L0 intake versus compaction. The shared lesson: **the engine should expose a continuous "debt" signal (L0 bytes or runs, memtable count, pending compaction bytes), and the layer above should admit writes at a rate that keeps debt bounded, before the engine hits a hard stall.** A hard stall of a store also stalls its Raft ticks and so looks like a dead leader.

## 4. Raft log and storage

- Raft log and state machine both lived in the same Pebble instance for years; every log entry is written to Pebble's WAL, flushed to an SSTable and compacted. The docs state that most write amplification comes from compactions; WAL writes are a small share. Value separation in Pebble (large values kept out of the LSM tree) cuts write amplification by ~50% at ~20% space cost, and the docs name Raft log entries as a good case (storage-layer docs).
- A separate Raft log engine (an append-only log shared by ranges, like TiKV's Raft Engine) has been designed and partly built; I could not find a primary document, so its status and numbers are **[unverified]**. Reasoning: the same arguments hold as in the TiKV note (no sort needed, no double write).
- Zeta already has the Raft log as its own fsynced log and no engine WAL, which is what both systems are moving towards. Nothing to take besides the confirmation, and the idea of value separation for large values **[analysis]** if Zeta ever stores big values (not at 1 KiB).

## 5. Routing, rebalancing, membership

- Clients connect to any node (gateway). The gateway's DistSender caches range descriptors (key span, replicas, leaseholder hint) and sends a batch to the leaseholder; stale cache or wrong leaseholder returns an error with fresh info and the sender retries (distribution-layer docs; I could not load the page, so this is **[unverified]**). Range descriptors live in meta ranges. This is the "smart gateway" pattern, not a smart client: the SQL gateway is part of the server, so client libraries are thin.
- Rebalancing: the allocator moves replicas for membership changes and for load (the multi-metric allocator, default on, CPU-driven, prefers lease transfers over replica moves); snapshots go over gRPC and can be delegated to a nearby follower; leaseholders are reconsidered every 10 minutes in large clusters (replication-layer docs).
- Membership changes use Raft joint consensus **[unverified]**; ranges split by size and load, merge when small.
- A replica circuit breaker trips after 60 s of failed replication by default (docs).

**For Zeta [analysis].** Zeta hash-partitions, so the meta structure is just a hash-slot table; keeping it small and cached by clients is easy. Use "wrong leader" replies that carry the new leader hint, and the client retries; this needs a wire-protocol decision.

## 6. Benchmarks

I found no neutral, current, comparable published KV-layer numbers.
- Vendor: admission control TPC-C result above (3000 warehouses, 3 nodes, throughput retention); leader leases: up to 85% less lease CPU; parallel commits: roughly half the cross-range commit latency. All are Cockroach Labs' own, with hardware and settings not given in the pages I read.
- CockroachDB publishes TPC-C and "cockroach workload" results elsewhere (for example the annual performance reports) **[unverified, not read]**. Those measure SQL, not the KV layer, and run on large cloud machines, so they are not comparable with Zeta's 2-CPU container.
- Our own measurement: none yet in BENCHMARKS.md.

How Zeta could benchmark it: run `cockroachdb/cockroach` (BSL/CCL licensed; the free "enterprise" license rules apply to production use, not testing) as a 3-node Docker cluster on Linux with `--insecure` and `cockroach workload run kv` (built in; read percentage, block size and concurrency flags) or a Rust Postgres-wire client (`tokio-postgres`, MIT/Apache-2.0, plain Rust) against a table `(k BYTES PRIMARY KEY, v BYTES)` plus two secondary indexes for W1 to W5. That measures SQL plus KV, not KV only; there is no stable client for the KV layer. For a fair comparison: 2 CPUs and 2 GiB per node (it needs more memory; set `--cache` and `--max-sql-memory` small), 1 KiB values, a single region and `num_replicas=3` or 1 to compare with Zeta's one-node run, disable compression (Pebble compression is configurable; check), leave fsync on (the default), and use single-statement implicit transactions for W1 to W4. Expect it to be slower than Zeta by a wide margin on writes because of the SQL layer; say so in any report.

## 7. What Zeta should take

Ranked.

1. **A debt-driven write admission controller above the engine.** Evidence: CockroachDB's L0 byte tokens (v21.2 and later) and TiKV's scheduler throttle (RFC 0067) both fixed stalls that hurt Raft liveness; Zeta's own worst stall is 0.8 to 3.4 s. Effect: large reduction of tail latency under sustained writes; throughput steady state set by compaction rate. Effort: medium (engine exposes debt; proposal path consults a token bucket; a bounded queue returns "busy"). No on-disk or wire change at first (a `Busy` reply is a wire addition, human-gated). Needs a simulator test with a slowed disk.
2. **STAGING-record parallel commit with recoverable status and a recoverable timestamp cache.** Evidence: one consensus round for cross-range transactions, recovery by checking the listed writes. Effect: halves multi-range commit latency compared with two-phase. Effort: large (transaction layer). Wire format and on-disk format changes (a transaction record), so human-gated; consensus-adjacent.
3. **Store-level liveness fabric and leader fortification for leases.** Evidence: the move away from per-range expiration leases and from the single liveness range; 85% less lease CPU. Effect: cheap leases at thousands of ranges, failover in seconds, disk-stall fail-stop. Effort: large, and it is consensus logic (human-gated); formal model (TLA+) already exists in their repository to copy.
4. **Closed timestamps for follower reads and CDC.** Needed only if Zeta wants cheap stale or local reads; moderate effort; wire change.
5. **Epoch-LIFO under overload with deadlines.** Evidence: p50 671 ms to 96 ms in their example. Useful only if requests have client deadlines; effort small once admission queues exist.
6. **Fail-stop on disk stall** (a node that cannot fsync gives up its leases). Cheap and valuable for RPO 0; effort small to medium; a lease rule (human-gated).

## 8. What Zeta should not take

- Interactive SQL-style transactions with refresh and uncertainty restarts, unless Zeta decides to support them; one-shot transactions avoid the complexity.
- Per-range expiration leases (cost grows with range count).
- A separate gateway tier; Zeta's nodes can route directly with hash-slot tables.
- Adopting Pebble or CockroachDB's storage layer: it is Go (no Rust path), cannot run under Zeta's simulator, and still carries its own WAL. Verdict on **adopting a storage engine outright**: no. Pebble's useful ideas (L0 sublevels as an overload signal, value separation, WAL failover) are portable concepts, not code.
