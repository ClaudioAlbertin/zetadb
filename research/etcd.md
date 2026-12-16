# etcd: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft on raft-rs, shared fsynced Raft log, leaseholder reads, RPO 0, predictable tail latency). Date: 2026-12-17. Short note: etcd is a single-Raft-group metadata store, not a competitor for Zeta's workload, but it is the reference Raft deployment and the ancestor of raft-rs.

## Method and confidence

Read (via a summarising fetch tool): performance https://etcd.io/docs/v3.5/op-guide/performance/, tuning https://etcd.io/docs/v3.5/tuning/, limits https://etcd.io/docs/v3.5/dev-guide/limit/. Everything else is from memory and marked **[unverified]**; my reasoning is marked **[analysis]**. I did not read the etcd or raft source.

## 0. Shape

```
 clients (gRPC, etcd client library: round-robin / failover over endpoints)
     |  Put / Range / Txn (compare-and-swap, one Raft entry) / Watch / Lease
     v
 +---------------- etcd member ---------------------------------------------+
 | gRPC server -> etcd raft (etcd-io/raft, library; origin of tikv/raft-rs)  |
 |   WAL (fsync per Ready batch)   +   snapshots (every 10,000 entries)      |
 |   applied entries -> MVCC layer -> bbolt (single-writer B+tree file),     |
 |                       committed in batches (not per entry) [unverified]   |
 +---------------------------------------------------------------------------+
 ONE Raft group for the whole keyspace; 3 or 5 members; learners for safe joins [unverified]
```

## 1. Consensus, leadership, failover

- Defaults: **heartbeat interval 100 ms, election timeout 1000 ms**, same on all members. Guidance: heartbeat about 0.5-1.5x the round-trip time, election timeout at least 10x RTT, maximum election timeout 50 s for global clusters. (tuning page)
- Worst-case unplanned failover is therefore about one election timeout (randomised, 1-2 s) plus the election; the docs themselves describe **disk latency as the main trigger of spurious leader loss**: a slow fsync (another process hogging the disk) means missed heartbeats and temporary leader loss; the suggested mitigation is `ionice -c2 -n0` for the etcd process. [analysis] This is the clearest warning for Zeta: *the fsync of the shared Raft log must be isolated from everything that can stall it* (see tikv.md, store-io pool), and Raft ticks must not be driven by a thread that can block on I/O.
- Snapshots are taken every 10,000 changes by default (`--snapshot-count`); lower it if memory or disk use is too high.

## 2. Reads: ReadIndex vs lease

- Default **linearizable reads use ReadIndex** (quorum confirmation of leadership, then wait for apply); `serializable` reads are answered by any member from local state, possibly stale. Measured numbers below show the price: 1 connection/1 client: linearizable 1,353 reads/s at 0.7 ms vs serializable 2,909 at 0.3 ms; with 1,000 clients: 141,578 vs 185,758 reads/s, 5.5 ms vs 2.2 ms mean.
- etcd had lease-based reads as an option at some point and, to my recollection, relies on ReadIndex as the safe default because lease reads depend on bounded clock drift **[unverified]**. Key leases in etcd (TTL on keys) are a different feature from read leases. [analysis] The measured gap (about 1.3x throughput, 2.5x lower mean latency under load) is the price that Zeta's lease reads (R-HA-2a) avoid, and it matches the SPEC's claim that the lease saves the network round.

## 3. Writes and transactions

- Every write goes through the single leader and one Raft entry; `Txn` is a compare-then-(put/delete/get) executed atomically in one entry. No cross-group transactions because there is one group. [analysis] Same shape as Zeta's single-range fast path (R-TXN-3).
- Batched commits: the Raft layer batches proposals into one WAL fsync; the MVCC store applies and commits to bbolt on a timer or batch limit **[unverified]**. So an acknowledged write is on the WAL of a quorum, but the state machine lags: exactly the "WAL is the log, state machine is derived" design of Zeta, with the cost that etcd keeps two persistent structures (WAL + bbolt file) and periodically needs compaction and **defragmentation** of bbolt **[unverified]**.

## 4. Limits (why etcd is not the target)

- Request size 1.5 MiB default (`--max-request-bytes`), "designed for small key value pairs typical for metadata". Backend storage quota 2 GiB default (`--quota-backend-bytes`), 8 GiB "suggested maximum"; when exceeded, etcd goes read-only with an alarm until compaction and defragmentation (**[unverified]** behaviour). Whole keyspace in one Raft group, one bbolt file, and a memory-resident index.
- No partitioning, no rebalancing, no multi-group: scale is vertical and bounded. [analysis] It shows what the single-group design costs and where Zeta's multi-Raft starts to matter.

## 5. Benchmarks

Published by the etcd project, 3-member cluster on Google Compute Engine, 8 vCPU, 16 GB, **50 GB SSD (network persistent disk, fsync semantics unspecified)**, one 16-vCPU client machine, Ubuntu 17.04, **etcd 3.2.0, Go 1.8.3 (old)**, key 8 B, value 256 B:

| Test | Clients / conns | Throughput | Mean latency |
|---|---|---|---|
| 10,000 writes, leader only | 1 / 1 | 583 writes/s | 1.6 ms |
| 100,000 writes, leader only | 1,000 / 100 | 44,341 writes/s | 22 ms |
| same, all members | 1,000 / 100 | 50,104 writes/s | 20 ms |
| linearizable reads | 1 / 1 | 1,353 reads/s | 0.7 ms |
| linearizable reads | 1,000 / 100 | 141,578 reads/s | 5.5 ms |
| serializable reads | 1,000 / 100 | 185,758 reads/s | 2.2 ms |

No p99 given. Old version and heavily loaded; use only to confirm the order of magnitude: a single Raft group on a network SSD does tens of thousands of writes/s at 20 ms mean when 1,000 clients queue, and about 0.6 ms-1.6 ms for a single outstanding request. For Zeta's own comparison it is the natural baseline for "one Raft group, one fsync batch".

**How Zeta could benchmark it.** Easy: official `quay.io/coreos/etcd` Docker image (Linux), three members, or the single static binary. Built-in `etcd`'s `benchmark` tool (in the repo, `tools/benchmark`) or `etcdctl check perf`. Rust client: `etcd-client` crate (version 0.14-0.15 **[unverified]**, MIT/Apache-2.0, tonic-based, stable Rust). Fair settings: 3 members, write with default fsync on WAL (etcd always fsyncs; do not pass `--unsafe-no-fsync`), `--quota-backend-bytes` raised, 256-1,024 B values, compare with Zeta's single-range (one-group) results rather than the whole-cluster results, linearizable reads vs Zeta strong reads.

## 6. What Zeta should take (ranked)

1. **Operational guidance baked in, not left to the operator**: etcd's timing rules (election timeout >= 10x RTT, heartbeat about RTT, same on all members) are tuned by hand; Zeta should derive the election timeout from measured RTT and fsync latency percentiles at runtime (zero config, R-K8S-4) and clamp it within a spec range. Effect: fewer spurious elections; failover stays within R-HA-3's 2 s. Effort: medium. Consensus logic: human gate for the controller design.
2. **Use etcd's published failure mode as a regression test**: DST scenario "fsync on the log device stalls for 2x the election timeout on the leader": the leader must step down, no stale read may be served, and the lease must lapse. Effort: small, and already needed by tikv.md's list.
3. **Treat a disk-stalled leader like a dead leader**: monitor fsync latency and transfer leadership away when it exceeds a bound. (Also in tikv.md 7.3.)
4. Keep the measured ReadIndex vs serializable gap (about 2.5x mean latency at load) as the justification number in SPEC R-HA-2 when comparing lease reads to ReadIndex fallback.

## 7. What Zeta should not take

- One Raft group for all data, bbolt-style single B+tree with defragmentation, 8 GiB data limits.
- Two persistent structures (WAL + state-machine file, both fsynced separately) without the "no engine WAL" trick; Zeta already has the better design.
- Manual tuning flags (`--heartbeat-interval`, `--election-timeout`, `--snapshot-count`, quota).

## 8. Verdict on adopting

Not applicable as a storage component. etcd's raft library (Go) is the reference for raft-rs semantics (pre-vote, check-quorum, ReadIndex, learners, joint consensus); reading its behaviour is useful for checking raft-rs corner cases **[unverified: raft-rs is a port of an earlier etcd/raft version; features may differ]**.
