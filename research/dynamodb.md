# Amazon DynamoDB: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, shared fsynced Raft log, leaseholder reads, non-interactive transactions, RPO 0, predictable tail latency, near-zero configuration). Date: 2026-12-17.

## Method and confidence

Primary sources I read in full text (PDF text extracted by me):
- Elhemali et al., "Amazon DynamoDB: A Scalable, Predictably Performant, and Fully Managed NoSQL Database Service", USENIX ATC 2022 (cited as ATC22): https://www.usenix.org/system/files/atc22-elhemali.pdf
- AWS documentation, via a summarising tool: partition key design https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html and global tables https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/V2globaltables_HowItWorks.html

The transactions paper (Idziorek et al., "Distributed Transactions at Scale in Amazon DynamoDB", ATC 2023, https://www.usenix.org/system/files/atc23-idziorek.pdf) I could **not** extract as text (compressed object streams). Everything about it comes from the abstract (https://www.usenix.org/conference/atc23/presentation/idziorek), from A. Jesse Jiryu Davis's detailed review (https://emptysqua.re/blog/review-distributed-transactions-at-scale-dynamodb/), and from a search result quoting the AWS database blog, so all transaction facts are **[unverified, secondary]**. I did not read the Global Tables or MRSC design papers (none are public in detail). My own reasoning is marked **[analysis]**.

DynamoDB is a closed managed service. The architecture below is what AWS has published about it.

## 0. Shape of DynamoDB

```mermaid
flowchart TD
  CL["client / SDK (SigV4 auth, retries with backoff)"] --> RR["request routers (stateless, authenticate with IAM/KMS caches, admission control via local token buckets refilled from GAC, partition map cache fed by MemDS)"]
  RR -.-> GAC["GAC (global admission control): hash ring of token-bucket servers, ephemeral state"]
  RR --> SN["storage nodes: each hosts thousands of partition replicas"]
  SN --> RG["replication group (3 replicas, spread over 3 AZs), Multi-Paxos, ONE leader w/ lease"]
  RG --> SR["storage replica = write-ahead log + B-tree (2 of the 3 normally)"]
  RG --> LR["log replica = recent WAL entries only, no B-tree (added on failure to restore a quorum fast)"]
  SR --> S3["WAL archived to S3 periodically, snapshots to S3 for point-in-time restore"]
  LD["leader: strongly consistent reads + writes, any replica: eventually consistent reads"]
  SN -->|"fed by storage nodes"| MD["metadata: MemDS (in-memory replicated Perkle tree: partition to storage nodes)"]
  AA["autoadmin: fleet/partition health, replace unhealthy replicas, scaling, splits"]
  TX["transactions: transaction coordinators (TC) + replicated ledger, global tables: replicators"]
```

## 1. Consensus and leadership

1.1 **Multi-Paxos per partition, leader with lease.** Replicas of a partition form a replication group using Multi-Paxos for election and consensus. Any replica can trigger an election; a leader keeps leadership while it renews its lease. Only the leader serves writes and strongly consistent reads. A write is acknowledged once a quorum has persisted the log record to local WALs. Eventually consistent reads can be served by any replica. (ATC22 §3)

1.2 **A new leader waits out the old lease.** "The new leader won't serve any writes or consistent reads until the previous leader's lease expires"; this "only takes a couple of seconds" but is a real availability gap (ATC22 §3, §6.2). Software deployments avoid this: **leaders relinquish leadership in advance**, so the new leader does not wait (ATC22 §6.4). This is exactly Zeta's R-HA-4 and the lease rule in R-HA-2a.

1.3 **Log replicas.** Besides storage replicas, a group may include replicas that only persist recent WAL entries (like Paxos acceptors; no B-tree). When a storage replica is unhealthy the leader **adds a log replica to restore the write quorum in seconds**, whereas healing a full storage replica takes minutes (copying the B-tree and WAL). If one of three replicas is unresponsive, adding a log replica is "the fastest way to ensure the write quorum is always met". They run "millions of Paxos groups in a Region with log replicas". The correctness confidence came from a formally specified (TLA+) and model-checked protocol (ATC22 §5.1, §6.1, §5.4).

[analysis] This is the most valuable single idea in the paper for Zeta. With RF 3, after one node fails Zeta is running 2 of 3, where a second failure loses availability, and a second *zone* failure would lose acknowledged data if re-replication has not finished. A log-only learner (a "witness" that holds only the tail of the Raft log) can be admitted in seconds, restoring a 2-of-3 durable quorum while the full replica is rebuilt over minutes. It also lets Zeta tolerate "wait by default" (R-HA-5) with a smaller RPO window. It changes the membership model (voting member without state machine) and so **touches consensus and the wire protocol: human gate**.

1.4 **Gray-failure handling in failure detection.** False positives cause spurious elections, and each election costs the lease wait. DynamoDB's fix: a follower that wants to trigger a failover first asks the other replicas whether they can still reach the leader; if they report a healthy leader, it drops the attempt. They state this significantly reduced spurious elections (ATC22 §6.2). [analysis] This is what pre-vote plus check-quorum approximate in Raft; the explicit "can you still hear the leader" query is a stronger variant that also covers one-way network faults between the follower and the leader only. raft-rs's pre-vote with `check_quorum` should reject a pre-vote when the receiver has heard from a leader within the election timeout, which would give the same effect for free **[unverified: check src/raft.rs]**; confirm in a DST scenario with a one-way partition.

1.5 **Availability SLA:** 99.99% for regional tables, 99.999% for global tables, measured over 5-minute intervals as the fraction of successful requests, with canary clients in every AZ and per-customer alarms (ATC22 §6.3).

1.6 **Metadata availability: avoid bimodal caches.** At launch the router cache hit rate was about 99.75%, but when new routers with empty caches came up, metadata service traffic occasionally spiked to 75 percent (the paper does not say of what capacity), risking cascading failure. Fix: MemDS, a horizontally scaled in-memory replicated store (compressed Perkle tree: Patricia + Merkle, supports floor and ceiling lookups), and a router cache where **every hit also triggers an asynchronous refresh**, so metadata traffic is constant regardless of hit rate (ATC22 §6.6). Storage nodes are the authoritative source of partition membership and push updates; a stale route yields either the latest membership or an error that triggers another lookup.

## 2. Client communication and routing

- SDK -> request router (load-balanced fleet) -> storage node leader. Routers are stateless, authenticate and authorise (IAM, KMS keys cached statically so the service survives dependency outages, "statically stable design"), look up the partition in the MemDS-fed cache and forward. So every request is two hops, client to router and router to leader. (ATC22 §3, §6.5)
- Stale routing is corrected by the storage node (it answers with the latest membership or an error), as in Zeta's `NotLeaseholder` retry.
- [analysis] The router tier exists for multi-tenancy, auth and throttling. Zeta's single-tenant embedded-client model (client library with a range cache, talking directly to the leaseholder) saves one hop; DynamoDB's typical mean of "low single-digit milliseconds" includes that hop.

## 3. Partitioning and rebalancing

- Partitions hold a contiguous part of the key range; the hash of the partition key plus sort key determines placement. Split by size and by throughput; splitting a partition for throughput was found insufficient because of **hot partitions** and **throughput dilution** (when a partition splits for size, its allocated throughput is divided among children, so a hot child ends up with less than before).
- Evolution of throughput isolation (ATC22 §4): static per-partition allocation -> **bursting** (unused partition capacity retained for up to 300 s, token buckets per partition plus one per node) -> **adaptive capacity** (proportional control raising allocations of throttled partitions, "eliminated over 99.99% of throttling due to skewed access", but reactive, so customers had already seen errors) -> **global admission control (GAC)**, with partition-level token buckets *retained as defence in depth*, now capped. Partition limits documented today: 3,000 read units/s and 1,000 write units/s per partition (docs link above).
- Colocation of partitions on storage nodes is an allocation problem; with on-demand mode the autoadmin service **balances consumed capacity** and moves replicas of hot partitions; partition replicas are relocated when a node is nearing its throughput or space limit (ATC22 §4.3).

## 4. Consistency levels

- Reads: eventually consistent (any replica) or strongly consistent (leader). Writes always go through the leader with quorum.
- Transactions: serializable (per the paper's review; not strict serializable).
- Global tables (docs): **MREC** (default) replicates asynchronously across Regions with last-writer-wins conflict resolution, RPO greater than zero; **MRSC** (multi-Region strong consistency) replicates each change to at least one other Region before acknowledging, uses three Regions (three replicas or two plus a witness), gives strongly consistent cross-Region reads and RPO 0, at the price of cross-Region latency. A table cannot mix modes or change mode in place. (global tables page)

## 5. Transactions and their round trips (all **[unverified, secondary]**, see Method)

- **API:** one-shot, not conversational: a batch of Check/Put/Update/Delete with conditions in `TransactWriteItems`, `TransactGetItems` or `ExecuteTransaction`; up to 100 actions, 4 MB aggregate, no two actions on one item (from the review). This is the same shape as Zeta's R-TXN-1.
- **Protocol:** optimistic **timestamp ordering** with 2PC. The request router sends the request to any *transaction coordinator* (TC; coordinators are replicated, a backup takes over if one dies). The TC takes a timestamp from its **local clock**, persists the transaction to a replicated **ledger**, then sends **prepare** to every storage node holding an item, then **commit** (or abort). Prepare on a storage node succeeds only if the item's condition holds, its timestamp is below the transaction's, and no other prepared transaction is set on the item (`ongoingTransaction`); for non-existent items a partition-wide `maxDeleteTimestamp` check applies. No locks are held; skew can cause extra aborts or break external consistency but not serializability. The AWS blog says each item in a write transaction costs **two write operations** (one per phase) and in a read transaction two read operations.
- **Reads (`TransactGetItems`):** no 2PC, because reads would otherwise need replicated timestamp writes: two read passes, abort and retry if an item was prepared or changed in between (review's reconstruction, not specified in the paper).
- **Optimisations stated:** single-partition transactions skip 2PC; later-timestamped overwrites let earlier writes be dropped (Thomas write rule); transactions do not block or abort single-key operations.
- **Performance (paper, figures without absolute axes):** p99 latency of a 50/50 read/write transactional workload stays roughly flat from about 100 k to 1 M transactions/s; latency of `TransactWriteItems` roughly doubles when going from 3 to 100 items; a Java GC effect at the coordinator raises the tail at very high load; no hardware disclosed (review).

Round trips on the critical path: client -> router -> TC (1), TC -> ledger (replicated write, 1 consensus round), TC -> storage nodes prepare (each a consensus round on that partition), TC -> commit (second consensus round on each) -> client. That is **three sequential consensus rounds** for a multi-partition write (ledger, prepare, commit) **[analysis from the reviewed description]**, versus one for Zeta's parallel commit (R-TXN-6) and two for Spanner. DynamoDB accepts it because transactions are a secondary feature behind a non-transactional fast path.

[analysis] What Zeta can take is the **discipline**: transactions must not add latency or abort rate to non-transactional single-key operations (a prepared transaction must not block plain writes on a key; they resolve by timestamp ordering rather than waiting). In Zeta, an intent on a key blocks reads (R-TXN-7 resolves it with one consensus round) and presumably writes; check that plain single-key writes to a key with an intent do not queue behind the whole commit protocol.

## 6. Overload protection (most useful part for Zeta)

- **Layered admission control** (ATC22 §4): (1) router-level token buckets refilled from GAC every few seconds, giving per-table throughput isolation without touching storage nodes; (2) partition-level token buckets kept as defence in depth, capped so one tenant cannot consume a large share of a node; (3) node-level bucket for burst feasibility; (4) request rejection ("throttling") with client SDK retry and exponential backoff.
- GAC state is ephemeral and recomputed on the fly, so any GAC server can be restarted without impact; all GAC servers are an independent hash ring.
- **Predictability over efficiency** (stated lesson): caches may speed things up but must not hide work the system would face without them; the system must always be provisioned to handle the cache-miss case. This is the same principle as the bimodal router-cache fix in 1.6.
- Deployments: read-write (two-step) rollouts so old and new nodes can exchange new message formats, upgrade and *downgrade* tests before every deployment, automatic rollback on error-rate or latency alarms.

## 7. Durability and verification practices (relevant to the DST philosophy)

- Checksums on every log entry, message and log file; every transfer between nodes validated (ATC22 §5.2).
- **Continuous verification of data at rest ("scrub")**: compares the three replicas and compares live replicas with a replica rebuilt offline from archived WAL; called "the most reliable method" against hardware faults, bit rot and software bugs.
- WAL archived to S3 (11 nines) by an agent on each replica with manifest, sequence-hole checks and content checksums; unarchived log is typically a few hundred MB; point-in-time restore for 35 days using snapshots plus archived logs.
- TLA+ specification of the core replication protocol, model checking, failure injection, power-off tests with random nodes, formal methods also for the control plane and transactions.

## 8. Benchmarks

- ATC22 §7 (AWS-run, production service, US East): YCSB workloads A (50/50) and B (95/5), uniform keys, **900-byte items**, scaled from 100 k to 1 M operations/s; p50 and p99 read and write latencies remain nearly constant (the paper shows graphs, not tables, and gives no absolute figures in text that I could extract). Doc claim: "low single-digit millisecond" mean service-side latency for 1 KB items.
- Per-partition ceilings: 3,000 RCU, 1,000 WCU. Numbers about disk, CPU or durability settings are not published; the service always acknowledges after a quorum has the log record on disk.
- Not comparable with Zeta: managed multi-tenant service across AZs, unknown hardware, an unknown number of storage nodes.

**How Zeta could benchmark it.** The real service needs an AWS account and costs money; do not run it from this project. `DynamoDB Local` (Java) is a single-node functional emulator with no performance meaning. ScyllaDB's Alternator (DynamoDB-compatible API on ScyllaDB) can be run in Docker (`scylladb/scylla` with `--alternator-port`) and queried with the Rust `aws-sdk-dynamodb` crate (Apache-2.0, maintained, stable Rust), but then you are benchmarking ScyllaDB, not DynamoDB. I recommend citing the published numbers and comparing structure only.

## 9. What Zeta should take (ranked)

1. **Log-only replicas ("witnesses") to restore the write quorum within seconds after a node loss.** Evidence: ATC22 §5.1/§6.1, millions of groups in production. Effect: durability window after a failure shrinks from minutes (full catch-up/snapshot) to seconds; availability under a second failure improves; no steady-state cost. Effort: large (Raft membership with a log-only voter, log GC rules, handoff when the full replica returns). **Touches consensus, membership and wire protocol: human gate; propose as a stage-3/4 item in ROADMAP.** Note raft-rs has learners but not log-only voters, so the state-machine-less voter must be implemented in Zeta's own layer.
2. **Layered admission control with an explicit hierarchy**: per-tenant/global budget at the edge, per-range budget as defence in depth, node-level budget for background work, immediate `Overloaded` with retry hint (R-LAT-2). Evidence: ATC22 §4 shows the failure of static per-partition limits (hot partitions, dilution) and of reactive control. Effect: tail-latency stability under skew. Effort: medium. Config surface: must stay zero-config (R-K8S-4), so budgets derive from measured node capacity; **new knobs are human-gated**.
3. **Constant-load metadata caches**: client range-cache refreshed asynchronously on every hit (bounded rate), so cold starts of many clients do not stampede the meta range. Evidence: ATC22 §6.6 (75% spike). Effect: removes a cascading-failure mode; effort small; no format change; wire protocol only if a "refresh hint" is added.
4. **Gray-failure check before an election** (ask peers whether they hear the leader). Evidence: ATC22 §6.2. Effect: fewer spurious elections, and each spurious election costs a lease wait of about an election timeout. Effort: small if raft-rs pre-vote with check-quorum already behaves this way; otherwise medium and consensus-gated. First action: write a DST scenario for an asymmetric partition.
5. **Continuous verification of data at rest and archived log**: scrub that compares replicas by checksum and (later) against a state rebuilt from the log. Evidence: ATC22 §5.3 calls it the most reliable defence. Effect: durability confidence for a ledger; costs background I/O (must obey R-LAT-3 budget). Effort: medium; fits the simulator (verify replica state hash at applied index N). No format change if block CRCs already exist (they do).
6. **Rollout discipline**: read-new-format first, write-new-format later, plus downgrade tests, for any wire or disk change. Effect: safe rolling upgrades (R-HA-4). Effort: process plus tests.
7. **Predictability over efficiency**: no cache that hides an unprovisioned path; benchmark cold-cache and cold-router cases.

## 10. What Zeta should not take

- The **router tier** (extra hop) and the separate metadata/autoadmin/GAC microservices; Zeta aims for a single binary with range metadata in its own meta range.
- **Timestamp ordering with local-clock timestamps and a replicated ledger + 2PC** for multi-partition writes (three sequential rounds); Zeta's parallel commit is better.
- **Last-writer-wins global tables** for a ledger system of record; MRSC-style strong replication is the relevant model, and Zeta should handle cross-region later.
- 100 actions / 4 MB transaction limits as a spec number are fine as a *model* for bounded transactions (R-TXN bounds), but they are DynamoDB's choice, not evidence for a particular value.
- Pricing-driven capacity units.

## 11. Verdict on adopting

Not adoptable (managed service). It is the strongest published evidence that a Paxos-per-partition design with leases, log replicas, layered admission control and formal methods can deliver predictable single-digit-millisecond tails at very large scale.
