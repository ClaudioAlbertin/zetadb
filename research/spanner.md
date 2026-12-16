# Google Spanner: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, shared fsynced Raft log, HLC timestamps instead of TrueTime, non-interactive transactions with parallel commit, leaseholder reads, RPO 0, predictable tail latency). Date: 2026-12-17.

## Method and confidence

Primary sources, read in full text by me (extracted from the PDFs):
- Corbett et al., "Spanner: Google's Globally-Distributed Database", OSDI 2012 (cited as OSDI12): https://static.googleusercontent.com/media/research.google.com/en//archive/spanner-osdi2012.pdf
- Bacon et al., "Spanner: Becoming a SQL System", SIGMOD 2017 (cited as SIGMOD17): https://storage.googleapis.com/gweb-research2023-media/pubtools/3851.pdf. I read the text selectively (routing, resharding, restarts, storage), not every section.
- Cloud Spanner performance page, summarised by a tool, so numbers need re-checking: https://docs.cloud.google.com/spanner/docs/performance and the Google Cloud blog on key-value benchmarking.

Anything from memory, or from secondary summaries, is marked **[unverified]**. My own reasoning is marked **[analysis]**. The 2012 paper is 14 years old; Spanner has changed (Colossus-based LSM storage, Ressi columnar format, leader-aware routing), and Google has published little on the current latency profile. Spanner cannot be self-hosted, so its numbers can only be compared by reading.

## 0. Shape of Spanner

```
 client library (session, location cache, leader-aware routing)
        |
        v
 zone (a set of spanservers)                        TrueTime masters (GPS + atomic clocks)
 +-----------------------------------------+        per datacenter; each spanserver polls them
 | spanserver: 100-1000 tablets            |        every 30 s [unverified]; TT.now() = [earliest, latest]
 |   per tablet: ONE Paxos state machine   |
 |     Paxos log + tablet metadata on Colossus  (log written twice: tablet log AND Paxos log, OSDI12)
 |     leader: lock table + transaction manager (for 2PC across groups)
 |     "directory" = unit of data movement, a contiguous key range
 +-----------------------------------------+
 placement driver / zonemasters / location proxies
```

Replication: Paxos group per split (tablet), typically 3-5 replicas in different zones; leader chosen with **10-second time-based leases** (OSDI12 §4.1.1).

## 1. Consensus and leadership

1.1 **Long-lived leader with leases.** A replica extends its lease vote implicitly on every successful write; the leader requests lease votes at the start of its lease and again when it is about to expire. Lease intervals of a given group's leaders are disjoint. A leader may abdicate by releasing the votes. Timestamps for a transaction are assigned *within* the leader's lease. Default lease 10 s (OSDI12 §4.1.1).

1.2 **Failover time.** OSDI12 Figure 5: 5 zones x 25 spanservers, 1,250 Paxos groups, 100 clients issuing about 50 k non-snapshot reads/s, all leaders placed in zone 1. Killing a non-leader zone: no effect. Killing zone 1 with warning (leaders hand off): throughput drop of about 3-4%. Killing zone 1 with no warning: completion rate drops almost to zero, and about 10 seconds later all groups have new leaders; the authors attribute the 10 s to the lease length and say shorter leases would trade availability for lease-renewal traffic. They were designing a mechanism for slaves to release leader leases when the leader fails.

[analysis] Spanner's own data show the shape Zeta must avoid and the shape it already specifies: unplanned failover is bounded by the lease; planned failover (R-HA-4 handoff) is nearly free. Zeta's lease equals roughly the election timeout (R-HA-2a), so its unplanned failover is bounded by about one election timeout plus election, which is why R-HA-3's "<= 2 s" requires an election timeout well under 2 s and a failure detector that is quick but not trigger-happy (see DynamoDB's gray failure handling in dynamodb.md).

1.3 **Paxos is pipelined**, but writes apply in order; they depend on this ordering for timestamps (OSDI12 §2.1). The implementation logs every Paxos write twice (tablet log and Paxos log), called an expedient choice they planned to remedy. Zeta's single shared log with the engine's applied-index tag avoids this.

1.4 **One Paxos group per tablet** after an early design with several state machines per tablet was abandoned for complexity (OSDI12 §2.1).

## 2. Client communication and routing

- A client library with a location cache finds the Paxos group by key range; **reads can go to any sufficiently up-to-date replica** for snapshot reads (the replica checks its `t_safe`), while read-write transactions and the timestamp assignment of strong single-key reads go to the leader (OSDI12 Table 2, §4.1.3).
- SIGMOD17 §3 (distributed execution): the "coprocessor framework" determines which Paxos groups own the data addressed, finds the nearest replica that is up to date enough for the concurrency mode, and **transparently reroutes** when a shard moves or splits, even mid-request. It also hides transient failures by retrying. Server-side failures are hidden by **query restarts**: a restart token lets the query resume where it left off after failure or a rolling upgrade, so applications need no retry loop (SIGMOD17 §5, introduction).
- Range extraction (SIGMOD17 §4): the SQL front end computes the key ranges a query touches before it runs, to decide which servers to involve and to reduce rows scanned and locked.

[analysis] Zeta's R-API requirements already have deadlines and retries. The transferable ideas: (a) resumable continuation tokens for scans that survive resharding and failover (R-CONS-2 snapshot scans fit this naturally: a token is (snapshot timestamp, next key)); (b) route non-strong reads to the nearest sufficiently fresh replica using the safe time the replica already knows.

## 3. Partitioning and rebalancing

- Data are split into directories (key-prefix ranges) that move between Paxos groups for locality and load; the movement runs in the background and moves a directory in the order of seconds, without blocking client operations, using a transaction for the final handover (OSDI12 §2.2; the detail beyond that is **[unverified]**).
- Splits are driven by size and load, same principle as Zeta R-PART-2. SIGMOD17 mentions the storage layer maintaining evenly distributed split points so large shards can be processed in parallel in subshards.
- Spanserver hosts 100-1000 tablets (OSDI12), i.e. per-tablet overhead is accepted at that scale; their Paxos leaders are long-leased so idle groups cost only lease renewal on writes (no heartbeat chatter when idle, since the vote is extended on writes and renewed on demand).

[analysis] "Lease renewed by writes and on demand" is a way to get idle-group cost of nearly zero without hibernation; the price is that a leader that has not written recently must renew its lease before serving the next strong read.

## 4. Consistency levels

OSDI12 Table 2: read-write transaction (strict serializable / external consistency, pessimistic locks at leaders); read-only transaction (predeclared, lock-free, assigned a timestamp at a leader or at the replica with `LastTS`); snapshot read at a client-given timestamp or bound (lock-free, any sufficiently up-to-date replica). Spanner is strictly serializable (**external consistency**: if T2 starts after T1 commits, then ts(T2) > ts(T1)).

How: **TrueTime** `TT.now()` returns an interval `[earliest, latest]`. The commit timestamp `s` is at least `TT.now().latest`, and **commit wait** holds the acknowledgement and lock release until `TT.after(s)`. Average wait is about twice the average uncertainty epsilon. Uncertainty grows as a sawtooth from about 0 to 6 ms between polls to the time masters, plus about 1 ms communication delay, so epsilon is generally below 7 ms and, per the paper, "generally less than 10 ms" overall (OSDI12 §1, §3). Tail excursions come from time master unavailability or overloaded machines and links (§5.3).

**Safe time for replica reads** is `t_safe = min(t_Paxos_safe, t_TM_safe)`. `t_TM_safe` is held back by the earliest *prepared but uncommitted* transaction, so one prepared transaction blocks reads at later timestamps even on unrelated keys; the paper's refinement maps key ranges to prepared-transaction timestamps (§4.2.4). [analysis] Same issue Zeta will have for follower reads in a cross-range commit protocol, and for CDC watermarks (R-CDC-3): a long-lived prepared transaction holds back closed time. Zeta's bounded commit protocol (R-TXN-2) bounds the stall, and key-range refinement is worth designing in from the start.

## 5. Transactions and their round trips

5.1 **Single-group transaction.** Client buffers writes, sends them to the leader, which takes locks, assigns the timestamp, runs one Paxos write; one consensus round. OSDI12 Table 3 (3 replicas, replicas in datacenters under 1 ms apart, 4 KB values, one spanserver per zone with 4 cores/4 GB): **write latency 13.9 +/- 0.6 ms mean** with commit wait on (1 replica: 14.4 ms; 1 replica with commit wait disabled: 9.4 ms; 5 replicas: 14.4 ms). The paper decomposes the 1-replica case as about 5 ms commit wait and about 9 ms Paxos latency. Read-only transaction 1.3 ms; snapshot read 1.2 ms. Throughput on that tiny setup: write 2.2 Kops/s (3 replicas), read-only transactions 13.8 K, snapshot reads 38.5 K. These are 2012 AMD Barcelona cores and Colossus-backed logs, so only the *structure* matters.

5.2 **Multi-group (two-phase commit across Paxos groups).** The client reads at leaders with read locks (wound-wait to avoid deadlock), buffers writes, then chooses a coordinator group and sends a commit message to each participant leader. Each participant *acquires write locks, chooses a prepare timestamp larger than any it has assigned, and logs a prepare record through Paxos* (one consensus round). The coordinator chooses the commit timestamp >= all prepare timestamps, >= its own `TT.now().latest`, then logs the commit record through Paxos (second consensus round), waits out commit wait, and tells participants and the client. Participants log the commit through Paxos and release locks. So the critical path is: parallel prepare rounds, then the coordinator's commit round, then commit wait: **two sequential consensus rounds plus about 2*epsilon**, plus the client-to-coordinator messages. (OSDI12 §4.2.1)

Scalability (Table 4: 3 zones, 25 spanservers each, 2PC participants): 1 participant 17.0 ms mean / 75.0 ms p99; 2: 24.5 / 87.6; 5: 31.5 / 104.5; 10: 30.0 / 95.6; 25: 35.5 / 100.4; 50: 42.7 / 93.7; 100: 71.4 / 131.2; 200: 150.5 / 320.3 (all ms). So 2PC scales gracefully to about 50 participants and degrades visibly past 100. The p99 is 3-4 times the mean even at 1 participant: **tails dominate** (likely from 10 runs of a loaded shared cluster).

[analysis] Zeta's parallel commit (R-TXN-6) is comparable to the "parallel prepare + commit in the same round" optimisation: one consensus round on the fast path, no commit wait. Spanner's design has to hold locks across two rounds plus commit wait; Zeta's non-interactive transactions (R-TXN-1/2) never hold locks beyond the commit protocol, which is how it avoids Spanner's lock waits and wound-wait aborts.

5.3 **Read-only transactions and stale reads.** A read-only transaction picks `s_read = TT.now().latest`, or the `LastTS()` of the one group if it is a single group, and runs at any replica whose `t_safe >= s_read`, taking no locks. This is why reads do not block writers. For a single group, the timestamp assignment must happen at a leader. Stale reads at a past timestamp can be served at any replica with no leader involvement (OSDI12 §4.1.3, §4.2.2). The third read mode in Zeta, `strong`, corresponds to Spanner's read-only transaction at a fresh timestamp; Zeta's non-strong modes correspond to snapshot reads with bounds.

5.4 **Schema changes** are done non-blockingly as a transaction timestamped in the future, so that operations after that timestamp see the new schema (OSDI12 §4.2.3). [analysis] A good pattern for Zeta's index builds and keyspace changes: choose a future HLC timestamp, apply the change at that timestamp on all ranges.

## 6. Overload protection

Little is published in the two papers. OSDI12 notes the evaluation clients "issued sufficiently few operations so as to avoid queuing at the servers" and that operations queue while a leader is unavailable (Figure 5: throughput overshoots after recovery from the queue). SIGMOD17 mentions the coprocessor framework restricting the degree of parallelism to isolate load from multiple queries. Cloud Spanner recommends keeping CPU below about 65% for latency-sensitive regional instances (the key-value benchmarking blog reports 12,500 read QPS per node at 65% CPU and 22,500 per node at near-100% CPU, 1 KB rows, 3 nodes, vendor-run) and offers throughput-optimised writes with a 100 ms batching delay for higher write rates **[unverified details; secondary summary]**. Zeta's R-LAT-1 "80% of rated capacity" is in the same spirit.

## 7. Benchmarks and how to compare

- OSDI12 numbers above (dated, not comparable with modern hardware).
- Cloud Spanner documented estimates per node (regional, SSD, 1 KB single-row operations, vendor documentation): about 22,500 point reads per second per node (read-only replicas add 7,500 each), and about 3,500 writes per second for a regional instance (the page lists this for the whole configuration, not per node); a "throughput optimised writes" mode allows more at the price of batching delay. **[unverified]** because the table text was garbled in my tool. Google states single-digit-millisecond latencies for strong reads and writes across zones **[vendor claim]**.
- Not self-hostable. There is a Cloud Spanner **emulator** (Docker image `gcr.io/cloud-spanner-emulator/emulator`), a single-process functional emulator without performance meaning. Rust: `google-cloud-spanner` crates (Apache-2.0) exist **[unverified]**. A benchmark of the hosted service from a VM in the same region is possible but costs money and measures network and a managed service, so I recommend citing published numbers only.

## 8. What Zeta should take (ranked)

1. **Planned handoff is the cheap path; unplanned failover is bounded by the lease.** Evidence: OSDI12 Figure 5 (3-4% dip with handoff, about 10 s without). Effect: tail latency and R-HA-4/R-HA-3 verification. Action: a DST scenario that kills a leader without warning and checks the time to first successful write against `election_timeout + lease margin`, plus a rolling-restart scenario that checks that handoff leaves no outage longer than one retry. Effort: small (tests). No format change.
2. **Key-range-granular safe time** (`t_safe` held only by prepared transactions that overlap the read's keys) for follower reads, closed timestamps and CDC. Evidence: OSDI12 §4.2.4. Effect: avoids a cluster-wide stall of non-strong reads and CDC watermark by one slow prepared transaction. Effort: medium, when R-CONS-3 follower reads are built. Wire protocol: replicas need prepared-range info or it stays at the leader, so it touches the protocol (**human gate**).
3. **Resumable scan/query tokens that survive resharding and failover** (SIGMOD17 query restarts). Effect: retry-free clients and tail-latency safety during splits and rolling upgrades. Effort: small to medium (token = snapshot timestamp + resume key). Wire protocol change (**human gate**).
4. **Future-timestamped schema/index changes** (OSDI12 §4.2.3). Effect: online index builds without pauses. Effort: medium. Format impact depends on how indexes are versioned.
5. **Keep commit wait as the explicit opt-in** in R-TXN-7's "Later option" and record the measured cost scale: epsilon about 1-7 ms with GPS/atomic clocks, which is a whole-system cost on every write. Evidence: OSDI12 Table 3 (9.4 ms vs 14.4 ms single replica). Effect: shows why not to enable by default on commodity clocks, where epsilon (NTP/PTP) is 10-1000x larger. Effort: none now.
6. **Wide 2PC fan-out is fine up to about 50 participants**; use this as a design bound for the maximum range count a single Zeta transaction may touch (and reject or split beyond it). Evidence: Table 4. Effect: bounded tails. Effort: small, spec number.

## 9. What Zeta should not take

- TrueTime and commit wait by default; GPS/atomic clock hardware is not available on Kubernetes in general.
- Pessimistic read locks with wound-wait in read-write transactions and keepalive messages for open transactions; R-TXN-1/2 deliberately avoid them.
- Logging every write twice (tablet log + Paxos log).
- A 10 s lease. Zeta's lease is tied to a shorter election timeout.
- A separate coordinator group per transaction chosen by the client, if the coordinator can be one of the participant ranges (it already can in R-TXN-6).

## 10. Verdict on adopting

Not adoptable: closed-source, hosted-only. Value is as a source of correct mechanisms and numbers.
