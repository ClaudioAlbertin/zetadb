# Proposal: Zeta's architecture after the survey

A synthesis of the notes on databases, logs and consensus in this folder,
for the owner to decide on. Date: 2026-12-17. The storage engine has its
own proposal, [storage-engine.md](storage-engine.md).
Nothing here is decided until it reaches SPEC.md and EVOLUTION.md.

Much of what the survey recommends is already in the spec: Multi-Raft
with pre-vote and check-quorum (R-REPL-2), one shared log per node,
leaseholder reads (R-HA-2), read modes with follower reads (R-CONS-3),
parallel commits (R-TXN-6), hybrid logical clocks (R-TXN-7) and
thread-per-core execution (R-EXEC-1). The survey supports those choices;
the proposals below are what it adds.

## 1. Consensus: keep Multi-Raft and raft-rs

```
 option                      one-region commit     verdict
 Multi-Raft (today)          1 majority RTT+fsync  keep
 Multi-Paxos / VSR           same                  no gain; switching costs
 EPaxos, Atlas, Tempo,       same in one region;   only help across regions;
   Accord, CURP              saves WAN RTTs        EPaxos has had safety bugs
 chain replication, Hermes   writes wait on the    no: a slow node stalls writes
                             slowest replica
 Calvin, SLOG, Detock        ordering round + exec maybe later, as a fast path
 own implementation          same                  not yet
```

Sources: [consensus-paxos-family.md](../research/consensus-paxos-family.md),
[consensus-leaderless.md](../research/consensus-leaderless.md),
[chain-replication.md](../research/chain-replication.md),
[deterministic-databases.md](../research/deterministic-databases.md),
[building-our-own-consensus.md](../research/building-our-own-consensus.md),
[raft-rs.md](../research/raft-rs.md), [openraft.md](../research/openraft.md),
[raft-implementations.md](../research/raft-implementations.md).

No protocol commits faster than one majority round trip plus an fsync in
one region, so the consensus protocol is not where Zeta's latency goes:
the log fsync is (E-0048: 87% of the replica thread). Leaderless protocols
only save wide-area round trips, and leader placement near the writers
captures most of that.

raft-rs has pre-vote, check-quorum and joint consensus. Its last release
is from 2023, but its main branch is active: a December 2026 change queues
ReadIndex requests on a new leader instead of dropping them (the surprise
behind E-0036), and its `prost-codec` feature would remove the
rust-protobuf shim (E-0035). openraft is the fallback if raft-rs stalls; it
has no shared-log multi-group support and would mean rebuilding the
replica around an async runtime. Writing our own is not justified yet:
the Jepsen record shows that the layers around a Raft core (membership,
snapshots, leases) are where systems fail, and Zeta has to own those in
any case.

**Proposals:**
- **P1.** Track raft-rs's main branch through a pinned git dependency
  (human-gated: dependency change), and add differential tests that run
  Zeta's replica against a reference model of Raft in the simulator.
- **P2.** Before cross-region work, model latency with `fantoch` (a Rust
  simulator of these protocols) rather than choosing a protocol on
  intuition.

## 2. Correctness under storage faults (needs approval)

| # | Proposal | Evidence |
|---|---|---|
| P3 | **Protocol-aware recovery.** A corrupt log entry is not the same as a missing one: a replica with a corrupt tail stays out of elections until peers repair it, rather than failing hard or, worse, voting with a truncated log. Needs a checksum chain over log entries. | Protocol-aware recovery (FAST 2018), TigerBeetle; Jepsen found TigerBeetle losing acknowledged transfers when a node came back with an empty disk ([tigerbeetle.md](../research/tigerbeetle.md), [quorums-and-clocks.md](../research/quorums-and-clocks.md)). |
| P4 | **Replacement nodes join as learners** and vote only once caught up, so a wiped disk can never form a majority with a stale replica. | Same sources; etcd and raft-rs support learners ([etcd.md](../research/etcd.md)). |
| P5 | **Never acknowledge from memory.** Already R-STOR-3; the survey adds evidence: Kafka needed KIP-966 to stop losing data after unclean leader election, and Redpanda's write caching admits loss ([kafka.md](../research/kafka.md), [redpanda.md](../research/redpanda.md)). | Keep as is. |

## 3. API for ledgers and payments (needs approval)

Ledgers are Zeta's hardest target. Every source on ledgers built on
general-purpose databases shows the same failures: retries that apply a
payment twice, and row-lock collapse on hot accounts
([ledgers-on-databases.md](../research/ledgers-on-databases.md),
[tigerbeetle.md](../research/tigerbeetle.md)).

| # | Proposal | Evidence |
|---|---|---|
| P6 | **Idempotent writes (closes Q-21).** Each client session has an id and a per-session sequence number; the leader keeps the latest replies per session in the replicated state, bounded, and answers a retried request from them. Errors say whether the outcome is definite or unknown. | Kafka's idempotent producer (KIP-98), FoundationDB's `commit_unknown_result`, Jepsen on TigerBeetle's retries ([kafka.md](../research/kafka.md), [foundationdb.md](../research/foundationdb.md)). |
| P7 | **Server-side checked arithmetic.** An `add(field, delta)` operation with bounds (balance never below a limit, never above), applied in log order inside the leader, with a result code per operation, so a hot account needs no read-modify-write round trip and no lock. | TigerBeetle's debit/credit model; under hot-account skew it sustained 4,461 TPS at 32 ms p50 where Postgres managed under 1,000 at over 1 s ([tigerbeetle.md](../research/tigerbeetle.md)). Built first as eight counters per record (E-0076), then as an add on the value itself (E-0147). |
| P8 | **Batches as one log entry.** A client batch of operations is one Raft entry: one append, one fsync, one CRC, no re-encoding. | Kafka, Redpanda, TigerBeetle ([redpanda.md](../research/redpanda.md)). |

P6 and P7 change the wire protocol and the replicated log's contents;
P6 is the most urgent item in this document.

## 4. Latency under load

| # | Proposal | Evidence |
|---|---|---|
| P9 | **Admission control.** Throttle proposals with byte tokens derived from engine debt and log queue depth (the storage proposal's A4), layered: per node, per range, and at the edge per tenant. | CockroachDB, FoundationDB's Ratekeeper, DynamoDB's token buckets ([cockroachdb.md](../research/cockroachdb.md), [dynamodb.md](../research/dynamodb.md)). |
| P10 | **Flush coalescing in the log writer:** while one fsync runs, gather further appends and write them together, with no timer; and keep the log's fsync stream apart from compaction I/O (I/O classes). | Redpanda, BookKeeper ([redpanda.md](../research/redpanda.md), [pulsar-bookkeeper.md](../research/pulsar-bookkeeper.md)). |
| P11 | **Keep network I/O, decoding and freeing off the replica thread**, which only drives Raft and apply. | Valkey 8 freed over 20% of its main thread this way ([redis-family.md](../research/redis-family.md)). |
| P12 | **Store-level liveness and leader fortification** for leases across thousands of ranges: one liveness exchange per node pair instead of per-range lease work. Consensus logic, so gated, and modelled in TLA+ first. | CockroachDB reports up to 85% less lease CPU (vendor) ([cockroachdb.md](../research/cockroachdb.md)). |

## 5. Availability

| # | Proposal | Evidence |
|---|---|---|
| P13 | **Log-only replicas** that restore the write quorum in seconds after a node loss while a full replica rebuilds; later, witnesses in a third zone that store the log but not the state. Gated: membership and protocol. | DynamoDB log replicas, Aurora's quorums ([dynamodb.md](../research/dynamodb.md), [quorums-and-clocks.md](../research/quorums-and-clocks.md)). |
| P14 | **Learn locations lazily in clients** from redirect hints (Zeta's `NOT_LEADER` already carries the leader), with no metadata fan-out on refresh; later, route to the owning core as ScyllaDB drivers do. | [scylladb.md](../research/scylladb.md), [dynamodb.md](../research/dynamodb.md). |
| P15 | **Cross-range fast path for known keys** (Calvin/SLOG-style ordering), only if hot-account transfers across ranges prove a bottleneck after P7. | [deterministic-databases.md](../research/deterministic-databases.md). |

## 6. Verification

Cheap, no approval needed, and each has found real bugs elsewhere:
- **Swizzle-clogging** and **BUGGIFY-style fault points** in the
  simulator ([foundationdb.md](../research/foundationdb.md)).
- **Fail the Nth I/O call** in a loop over every call site, and model
  unsynced writes as torn and reordered ([sqlite.md](../research/sqlite.md)).
- **Fuzz the on-disk files** (runs, manifest, log): checksums do not catch
  logic errors in parsers.
- **Adversarial workloads:** TigerBeetle's simulator missed an index bug
  because its workload was too regular ([tigerbeetle.md](../research/tigerbeetle.md)).
- **Assertions on data read from disk repair or report, never crash:**
  most of Jepsen's TigerBeetle findings were over-strict assertions.
- **Benchmark discipline** from the Redpanda/Confluent dispute: equal
  durability, long runs, retention active, backlogs drained
  ([redpanda.md](../research/redpanda.md)).

## 7. What not to take

- Acknowledging writes that are only in memory or the page cache (Kafka's
  default, Redpanda's write caching).
- Leaderless consensus, VSR as a replacement for Raft, a central timestamp
  oracle, Fast Paxos, erasure-coded Raft (values too small).
- Object storage on the write path (SlateDB, WarpStream: 50-100 ms
  acknowledgements).
- FoundationDB's centralised sequencer and 5-second transaction limit.
- Kafka-style transaction coordinators; Zeta's parallel commits are one
  round.

## 8. Decisions requested

1. P6 (idempotent writes) and P7 (checked arithmetic): approve the design
   direction so that a spec change can be drafted.
2. P3 and P4 (storage-fault recovery, learners): approve as consensus work.
3. P1: approve a pinned git dependency on raft-rs's main branch.
4. P9-P11: no approval needed beyond the spec text for admission control;
   these follow the storage proposal's A1-A4.
5. P12 and P13: later, after stage 3's multi-range work.
