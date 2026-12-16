# Other Raft implementations: what Zeta can learn from them

Survey of etcd/raft, hashicorp/raft, Dragonboat, Apache Ratis, NuRaft (and ClickHouse Keeper), Redpanda's Raft, and CockroachDB's use of etcd/raft, for Zeta, a distributed key-value database in Rust (multi-Raft, shared fsynced Raft log as only WAL, own LSM, deterministic simulation). Date: 2026-12-17; updated 2026-12-16 (later session: release status and a "what a Zeta-owned core should copy" list, section 12).

## Method and confidence

Fetched on 2026-12-17: READMEs of [etcd-io/raft](https://github.com/etcd-io/raft), [hashicorp/raft](https://github.com/hashicorp/raft), [Dragonboat](https://github.com/lni/dragonboat); the [etcd/raft package docs](https://pkg.go.dev/go.etcd.io/raft/v3); Jepsen analyses of [etcd 3.4.3](https://jepsen.io/analyses/etcd-3.4.3), [Redis-Raft](https://jepsen.io/analyses/redis-raft-1b3fbf6), [Redpanda 21.10.1](https://jepsen.io/analyses/redpanda-21.10.1) and [NATS 2.12.1](https://jepsen.io/analyses/nats-2.12.1) (the index of analyses showed none for Consul, Dragonboat, Ratis or ClickHouse Keeper); Redpanda's [replication blog](https://redpanda.com/blog/simplifying-raft-replication-in-redpanda); Cockroach Labs' [scaling Raft](https://www.cockroachlabs.com/blog/scaling-raft/) and [leader leases](https://cockroachlabs.com/blog/distributed-database-leader-leases) posts and the [LeaseGuard paper](https://arxiv.org/abs/2512.15659). Search-only (secondary) items are tagged **[unverified]**; my reasoning is **[analysis]**. Raft code itself was not read.

## 0. Overview

```
 Library only (you write storage, network, threads)      Whole systems with built-in Raft
 +-------------------+  +----------------+               +-------------------------------+
 | etcd/raft  (Go)   |  | raft-rs (Rust) |               | Redpanda (C++/Seastar)        |
 | core only, Ready  |  | port of etcd   |               |   raft group per partition    |
 +--------+----------+  +----------------+               | CockroachDB: etcd/raft fork-ish|
          |  CockroachDB, etcd, TiKV(rs), K8s            | ClickHouse Keeper: NuRaft fork |
 +--------v----------+  +----------------+  +-----------+| Ozone / Ratis (Java)          |
 | hashicorp/raft    |  | Dragonboat     |  | NuRaft    |+-------------------------------+
 | batteries included|  | multi-group,   |  | C++ eBay  |
 | Consul, Nomad,    |  | own engine,    |  +-----------+
 | Vault (Go)        |  | high throughput|
 +-------------------+  +----------------+
```

| System | Language | Style | Multi-group | Pre-vote | Check-quorum / step-down | Lease reads | Async disk |
|---|---|---|---|---|---|---|---|
| etcd/raft | Go | core only | no (CRDB builds it) | yes | yes | yes (with check-quorum) | yes (`AsyncStorageWrites`) |
| hashicorp/raft | Go | batteries included | no | merged 2024 | leader step-down on lost contact **[unverified]** | no | no **[unverified]** |
| Dragonboat | Go | multi-group lib | yes | yes | not mentioned | not mentioned | pipelined |
| Apache Ratis | Java | lib, pluggable | yes (Ozone pipelines) | **[unverified]** | **[unverified]** | **[unverified]** | streaming |
| NuRaft | C++ | lib, async | no | yes | leadership expiration | no | async replication option (can lose data) |
| Redpanda | C++/Seastar | embedded | yes (per partition, per core) | **[unverified]** | **[unverified]** | no | parallel flush and replicate |

## 1. etcd/raft (Go): the reference design

- Core only: leader election, log replication, compaction, membership changes, leadership transfer, ReadIndex, **lease-based reads**, optimistic pipelining, flow control, batching, **parallel leader disk writes**, proposal forwarding, auto step-down when the leader loses quorum, unbounded-log protection. No transport or storage ([README](https://github.com/etcd-io/raft)). 1.2k stars, tens of thousands of clusters daily, claimed most widely used Raft library; users include etcd, Kubernetes, CockroachDB, TiKV (via raft-rs, its port), Dgraph.
- API: `Ready`/`Advance`, now with **`AsyncStorageWrites`**: a request/response interface where `Ready` carries `MsgStorageAppend` and `MsgStorageApply` addressed to a local append thread and a local apply thread; messages to the same target are processed in order, and durable-write responses are delivered only after the write is durable ([package docs](https://pkg.go.dev/go.etcd.io/raft/v3), [PR #8](https://github.com/etcd-io/raft/pull/8) by CockroachDB's N. VanBenschoten). The authors claim lower commit latency and higher throughput; I found no published before/after numbers **[unverified]**.
- Other knobs worth noting: `MaxInflightMsgs` and `MaxInflightBytes`; `MaxUncommittedEntriesSize` (proposals dropped past the limit); `DisableProposalForwarding` (for leaders that stamp proposals with a hybrid-logical-clock time a follower must not assign); `PreVote`; `CheckQuorum`; `ReadOnlyLeaseBased` which "can be affected by clock drift" and needs check-quorum.
- Implementation notes from the README: membership changes take effect on apply (not on append), are refused while an earlier change is uncommitted, and two-node clusters get stuck on removal.
- Correctness: Jepsen's etcd 3.4.3 analysis found key-value operations, including multi-key transactions, **strictly serializable** under partitions, crashes, pauses, clock skew and membership changes; the bugs were in locks and leases built on top (locks did not give mutual exclusion; a server-side bug granted a lock to a waiter whose lease had expired) and in documentation ([Jepsen](https://jepsen.io/analyses/etcd-3.4.3)). That is a good record for the core itself.
- Performance: no library benchmark published. etcd's own limits (database size, write throughput in thousands of ops/s, bound by fsync) say little about the library **[unverified]**.
- Simulator fit: the same as raft-rs (pure state machine, synchronous). Go-specific: goroutine scheduling, so a Zeta simulation would need a Rust port, which is what raft-rs is.

**Lessons for Zeta:** `AsyncStorageWrites` is the design that Zeta reconstructed by hand on raft-rs in E-0048; its message-based append/apply thread split is the cleaner formulation, and the "responses only after durable" rule is exactly Zeta's held-acknowledgement rule. The `DisableProposalForwarding` idea matters if Zeta's leaders assign timestamps (parallel commits, E-0018).

## 2. hashicorp/raft (Go)

- Batteries included: replicated log, FSM, snapshots, dynamic peer sets, non-voting servers (v1.0.0), versioned protocol, pluggable log stores (raft-boltdb, raft-mdb, and a newer `raft-wal` described as designed for Raft logs, about 10% faster than BoltDB in a microbenchmark quoted in a Vault PR) ([README](https://github.com/hashicorp/raft), [search](https://developer.hashicorp.com/vault/docs/upgrade/raft-wal)). Used by Consul, Nomad, Vault.
- **Pre-vote** merged June 2024 (PR #530) ([search summary](https://github.com/hashicorp/raft/pull/530)); long without it. Single group; commit "takes one round trip to half the cluster"; performance "comparable to Paxos", bound by disk and network (README). No published throughput.
- Jepsen: none found in the index for Consul; Consul's own issue tracker has had stale-read and election bugs **[unverified]**.
- Simulator fit: poor; goroutines, wall clock and `time.After` inside.
- **Lesson:** a batteries-included library hides the log storage choice, which in practice became a major performance issue (BoltDB freelist, fsync per append) and needed a purpose-built WAL. This supports Zeta's decision to own the log.

## 3. Dragonboat (Go): multi-group focus

- Self-described as the fastest open-source multi-group Raft on GitHub, with README numbers: 3 nodes, mid-range hardware, in-memory state machine, RocksDB log: about **9 million writes/s at 16-byte payloads, 11 million mixed ops/s at 9:1 read:write**, 2 million with 30 ms RTT; a single group did **1.25 million writes/s at 16 bytes, average latency 1.3 ms, P99 2.6 ms, about 3 cores per server**; P99 at 1 KiB payloads is 25.9 ms; GC pauses sub-millisecond ([README](https://github.com/lni/dragonboat)). **Vendor numbers, 16-byte payloads, hardware and fsync settings not given in the page (the original paper notes NVMe and fsync-enabled runs [unverified])**. Not comparable to Zeta's 1 KiB values.
- Multi-group: "many active groups reduce throughput because requests batch less well; thousands of idle groups have a much smaller effect" (README). That is the key insight for Zeta: **batching efficiency falls with the number of active groups**, so a shared log writer matters more than raw message cost.
- Features: pre-vote, ReadIndex, leadership transfer, non-voting and witness members, snapshotting, pluggable log and transport, a repair tool for shards that lost quorum. Check-quorum and lease read are not listed.
- Testing: "extensively tested", including Jepsen's Knossos linearizability checker with results in a separate repo. No Jepsen report from Jepsen itself (index). Master is an unstable branch heading to v4; last announced release v3.3 was 2021-01, so maintenance looks slow **[unverified: the releases list was empty on the fetched page]**.
- Simulator fit: written for performance with its own goroutine pipelines (task workers, execution engine); not designed for deterministic simulation **[analysis]**.
- **Lessons:** (1) shared per-node log with one fsync across groups, (2) per-stage worker pipelines (step, save, commit, apply) with batching at each stage, (3) witness members and an explicit quorum-loss repair tool, (4) benchmark at several payload sizes: its own table shows latency growing 20x from 16 B to 1 KiB.

## 4. Apache Ratis (Java)

- A highly customisable Raft library; it backs the HA of Ozone Manager and Storage Container Manager. Ozone uses **multi-Raft**: a datanode takes part in several Ratis groups ("pipelines") to use disks and network better ([Ozone docs](https://ozone.apache.org/docs/edge/feature/multi-raft-support.html)).
- Numbers: a Cloudera test (1 master, 8 datanodes with 10 HDDs each, 100 KB files via S3 gateway) found improvement up to about 12 pipelines and disk overload at 15; about 98% of writes finished within 0.2 s, 30% more than with one pipeline ([Cloudera](https://www.cloudera.com/blog/technical/multi-raft-boost-up-write-performance-for-apache-hadoop-ozone.html)). Vendor, HDDs, large writes; not comparable. A Hortonworks slide quotes 110 MB/s for a FileStore example **[unverified setup]**.
- Jepsen: none found. JIRA mentions linearizability and ReadIndex issues (RATIS-1557 appeared in a search) **[unverified]**.
- Simulator fit: Java, threads and Netty; no. **Lesson:** multi-Raft was added to raise disk utilisation, which suggests that for a single fast device one group per node may already saturate it, while for many disks, groups spread load. For Zeta's one shared log it shows the cost side: more groups, more fsync contention unless shared.

## 5. NuRaft (C++, eBay) and ClickHouse Keeper

- Lightweight C++ core used by eBay and, heavily modified, by ClickHouse Keeper (ZooKeeper-compatible). Features: pre-vote (a voter that heard from the leader recently rejects the pre-vote), leadership expiration, priority-based election, dynamic membership, group commit, snapshots, **an async replication mode that the docs warn can lose data** ([eBay](https://innovation.ebayinc.com/stories/nuraft-a-lightweight-c-raft-core/), [ClickHouse FAQ](https://clickhouse.com/docs/resources/support-center/knowledge-base/general-faqs/distributed-consensus), search summary).
- No performance numbers found; ClickHouse claims Keeper uses less memory than ZooKeeper **[unverified]**. No Jepsen found: ClickHouse had Jepsen tests for Keeper written by the ClickHouse team **[unverified]**.
- **Lesson:** a documented "may lose data" async mode is precisely the trade Zeta refused in E-0051; Jepsen's NATS 2.12.1 report shows what such defaults lead to: **roughly 30 s of acknowledged writes lost (131,418 of 930,005 messages) in one power-failure test** because of a two-minute lazy fsync default ([Jepsen](https://jepsen.io/analyses/nats-2.12.1)).

## 6. Redpanda's Raft (C++/Seastar)

- One Raft group per partition, pinned to one core (shard-per-core); a leader heartbeat every 150 ms by default, election timeout 1.5 s ([docs](https://docs.redpanda.com/23.3/get-started/architecture)). Custom extensions mentioned by the team: out-of-band heartbeat generation and **flush debouncing** ([blog](https://redpanda.com/blog/simplifying-raft-replication-in-redpanda)); the exact mechanics of heartbeat multiplexing across groups are not in public prose I found.
- Write path: leader appends to its own log and sends AppendEntries **in parallel with its own flush**; several requests in flight per follower under a per-follower semaphore; `acks=-1` waits for majority fsync; lower acks levels skip waiting for flush; one batcher serves all ack levels with backpressure ([blog](https://redpanda.com/blog/simplifying-raft-replication-in-redpanda)). Same idea as Zeta's early send (E-0044) and async log (E-0048).
- Jepsen on 21.10.1: **bugs in Redpanda's own Raft layer**: entries applied to the state machine before known committed, giving **1,160 conflicting offsets** in one run (fixed in 21.10.3); lost transactional writes when a leader lost and regained leadership and acted as if leadership had been continuous (term not rechecked; fixed 21.11.15); unresolved lost acknowledged messages (9,988 of 11,225 in one run at the time) ([Jepsen](https://jepsen.io/analyses/redpanda-21.10.1)). **Relevance:** the first is exactly the class of bug Zeta's "apply on commit before local persist" invites; Zeta's mutation tests (E-0048) test this directly.
- Performance numbers (from Redpanda's vendor benchmarks, not fetched here) exist; none in the blog fetched.
- Simulator fit: Seastar has a deterministic-testing mode only in part; Redpanda has its own randomized failure injection ("Ducktape") **[unverified]**.

## 7. CockroachDB: etcd/raft at scale, and the 2024 lease work

- Multi-Raft: all of a node's ranges share one scheduler. **Heartbeats are coalesced per node pair**, so heartbeat traffic does not grow with range count; hundreds of thousands of ranges per node; a constant small number of goroutines (3) instead of one per range ([blog](https://www.cockroachlabs.com/blog/scaling-raft/), older design). Quiescence for idle ranges **[unverified]**.
- Raft log writes: moved to a separate engine and then toward `AsyncStorageWrites` via the etcd/raft change above (no numbers found).
- **Leader leases (2024-2025).** Old design: range leases separate from Raft leadership, either expiration-based (one renewal timer per range, expensive) or epoch-based (depends on a node-liveness range, a single point of failure). New design: **Leader Fortification** modifies Raft so a leader is less likely to lose leadership unexpectedly, plus **Leader Leases** that merge leaseholder and Raft leader into one replica. Failure detection moves to a decentralised **store liveness** layer between stores, "O(nodes) not O(ranges)" per its docs; safety formally verified in TLA+; lease-maintenance CPU down **up to 85% at scale** (company-reported, internal testing); network-partition leaseholder recovery under 20 s, liveness-caused outages under a second ([blog](https://cockroachlabs.com/blog/distributed-database-leader-leases), [docs](https://www.cockroachlabs.com/docs/stable/architecture/replication-layer)). A reviewer notes a cost: the lease depends on ongoing quorum support from store liveness, so a node with a stalled disk loses its leases ([review](https://emptysqua.re/blog/review-scalable-leader-leases-for-multi-consensus-groups-in-cockroachdb/)). Mechanism details (store A "supports" store B's leadership for a time window, withdrawal after a delay; candidates need support to win elections) are from memory **[unverified]**.
- **LeaseGuard** (separate paper, arXiv 2512.15659): a TLA+-specified lease protocol for Raft that exploits the guarantees of Raft elections; in LogCabin it cuts consistent reads from a round trip to zero, writes rose from about 1,000 to 10,000/s because they no longer contend with quorum reads, and a new leader serves 99% of reads immediately instead of waiting out a lease ([arXiv](https://arxiv.org/abs/2512.15659)). Python simulation plus LogCabin; academic.
- Simulator fit: CockroachDB has a "datadriven" raft test harness and deterministic tests for the core **[unverified]**; the system as a whole is not deterministic.

**Lessons:** this is the closest prior art to Zeta's problem (leases for thousands of groups on a node, correctness proven wrong by experience). Both CockroachDB and Zeta found that a per-group lease derived from per-group messages is fragile or costly. The remedy they chose, a store-level support protocol with a TLA+ spec, is a design Zeta can copy and test in its simulator.

## 8. Benchmarks summary and comparability

| System | Number | Setup | Comparable to Zeta? |
|---|---|---|---|
| Dragonboat | 1.25 M writes/s, P99 2.6 ms, 1 group, 16 B | 3 nodes, ~3 cores, in-memory SM, vendor | no (16 B, fsync unknown) |
| Dragonboat | 9 M writes/s, many groups | same | no |
| openraft | 3.5 M put/s at 4096 clients | in-memory, no network | no |
| Ratis/Ozone | 98% writes < 0.2 s with 5 pipelines | HDDs, 100 KB | no |
| CockroachDB | -85% lease CPU | internal | only as direction |
| Zeta (E-0048) | 37k W5 1 node, 30k 3 nodes, p50 0.9 ms | 2 CPU container, fsync | baseline |

Common feature: **none of these figures include per-write fsync on a real disk at 1 KiB**, which is what Zeta pays. A fair harness is described in `building-our-own-consensus.md` §7.

## 9. What Zeta should take (ranked)

1. **Store-level liveness and support for leases** (CockroachDB leader fortification + store liveness, or LeaseGuard-style log-based leases). Effect: leases for thousands of groups at O(nodes) message cost, no per-group lease renewal; safe failover reasoning. Effort: large (protocol change + TLA+ + simulator). Format/wire: new wire messages; consensus logic is human-gated. Do it in stage 3 if multi-group arrives.
2. **Message-based async storage interface** (etcd/raft `AsyncStorageWrites`): confirms and cleans E-0048. Effort: small; internal only.
3. **One log writer, one fsync across groups, with a batching stage per pipeline step** (Dragonboat, TiKV raftstore, Redpanda batcher). Effect: removes fsync multiplication in multi-group; Zeta's R-STOR-5. Effort: medium.
4. **`MaxInflightBytes`, uncommitted-size limit and backpressure to clients** (etcd/raft, Redpanda per-follower semaphore). Zeta has 256 appends and 256 MiB: add a bytes bound per follower if absent **[unverified]**.
5. **Witness/learner replicas** (Dragonboat) for cheaper third zones; and a quorum-loss repair tool. Product decisions.
6. **Pre-vote and check-quorum stay on**; hashicorp/raft's late pre-vote shows the cost of omitting it.

## 10. What Zeta should not take

- Any "async replication mode" that may lose data (NuRaft, lazy fsync in NATS, Redpanda low acks): contradicts E-0051.
- Hibernation as default (TiKV), see [tikv.md](tikv.md).
- Copying vendor benchmark methodology (16-byte payloads, in-memory state machine).
- Batteries-included libraries with own log stores (hashicorp/raft, Ratis): Zeta owns its log.

## 11. How to benchmark them

- **etcd/raft:** Go module `go.etcd.io/raft/v3` (Apache-2.0); no server. The `raftexample` in `contrib/` of the etcd repo is a minimal KV server **[unverified path]**. Write a small harness with an fsynced WAL; or benchmark etcd itself (`etcd` + `benchmark` tool) in Docker with `--unsafe-no-fsync=false`.
- **Dragonboat:** Go module `github.com/lni/dragonboat/v3`; its README links benchmark tooling (`dragonboat-example`, "plugin" log DBs) **[unverified]**. Run the default benchmark with 1 KiB payloads and Pebble/RocksDB log with sync on.
- **Ratis:** Maven; `ratis-examples` (FileStore, Arithmetic); run three JVM containers. **[unverified]**
- **NuRaft:** CMake build, includes example and benchmark programs **[unverified]**; or ClickHouse Keeper container with `clickhouse-keeper-bench`, which is a published Docker route.
- **Redpanda:** the official Docker image, `rpk` and `rpk topic produce` / Kafka clients with `acks=all`, `--smp 2 --memory 2G`, fsync default (it flushes on every `acks=-1` batch).
- **hashicorp/raft:** `hraftd` example or Consul's KV in Docker; set `raft-wal` log store.
- For a fair comparison with Zeta: 3 nodes in separate containers with 2 CPUs and 2 GiB, 1 KiB values, the library's log with fsync on, no compression, client batching limited to what Zeta's clients do (64 closed-loop clients), report ops/s, p50, p99, p99.9, max, and run 1, 100, 1,000 and 10,000 groups for the multi-group libraries.

## 12. Update 2026-12-16: release status and what a Zeta-owned core should copy

### 12.1 Release and activity check (GitHub API, 2026-12-16)

| Library | Latest release | Last push | Stars | Reading |
|---|---|---|---|---|
| etcd-io/raft | v3.7.0, 2026-06-23 (v3.6.0 2025-02-05) | 2026-12-11 | 1.2k | actively maintained; the reference core |
| hashicorp/raft | v1.8.0, 2026-09-16 (v1.7.3 2025-03-20) | 2026-11-29 | 9.2k | maintained |
| NuRaft | v3.0.0, 2025-03-31 (v2.1.0 2023-01) | 2026-12-16 | 1.2k | maintained, slowly |
| Apache Ratis | no GitHub releases; JIRA active | 2026-12-16 | 1.5k | maintained (Ozone) |
| Dragonboat | v3.3.8, 2023-09-25 | **2025-07-23** | 5.3k | **slow**: no release in 39 months, last push 17 months ago; this confirms the "maintenance looks slow" line of section 3 |
| raft-rs | 0.7.0, 2023-03-07 | 2026-12-08 | 3.4k | see [raft-rs.md](raft-rs.md) |
| openraft | 0.10.2, 2026-11-30 | 2026-12-16 | 2.1k | see [openraft.md](openraft.md) |

### 12.2 Correctness lineage matters for a port

raft-rs is a port of etcd/raft and inherits its bugs: the reused-ReadIndex-context stale read was fixed in etcd/raft (etcd-io/raft#392, #397, documented in #398) but is still open in raft-rs ([#600](https://github.com/tikv/raft-rs/issues/600)). **[analysis]** A Zeta-owned core that tracks etcd/raft's tracker, `Progress` and read-only code would need a standing check of etcd/raft's issue list. Conversely etcd/raft is the best source of regression tests to port.

### 12.3 What a Zeta-owned core should copy, and from where

| Piece | Copy from | Why |
|---|---|---|
| Message-based async storage interface (append and apply as local messages, responses only after durable) | etcd/raft `AsyncStorageWrites` ([docs](https://pkg.go.dev/go.etcd.io/raft/v3)) | matches E-0048 and E-0051; the cleanest statement of the "held acknowledgement" rule |
| Progress states (probe, replicate, snapshot), inflight window by count **and bytes**, uncommitted-size limit | etcd/raft | flow control with bounds (CLAUDE.md "bounded everything") |
| Pre-vote, check-quorum, leader step-down on lost quorum; leadership transfer that suspends leases | etcd/raft, plus Zeta's E-0036 rules | already on in Zeta; carry the regression tests |
| Read-index with per-leader sequence numbers, not caller-chosen contexts | etcd-io/raft#397 | avoids the #600 class by construction |
| Event in, commands out core, with a separate I/O runtime | openraft `Engine` ([source](https://github.com/databendlabs/openraft/blob/main/openraft/src/engine/mod.rs)); noraft `Node` + `Action` | the shape Zeta's simulator needs |
| Quorum abstraction with separate election and commit quorums, tracked as one `ProgressTracker` | openraft `membership` crate; [quorum-set](https://crates.io/crates/quorum-set) (0.6.2, 2026-11) | flexible quorums, witnesses, learners later |
| Store-level liveness and leader fortification for leases | CockroachDB (section 7), LeaseGuard (arXiv 2512.15659) | P12; specified in TLA+ before code |
| Per-stage batching pipeline (step, save, commit, apply) and one log writer for all groups | Dragonboat, TiKV raftstore | R-STOR-5 |
| Unified log+snapshot membership rule: a configuration takes effect when **applied**, one change at a time | etcd/raft README | avoids the Redis-Raft membership bugs |
| Deterministic message and timer interface with a `Rng` argument | none; Zeta's own (E-0036 patches raft-rs to take the timeout) | R-EXEC-3 |

### 12.4 Relays and delegates

TiKV's leader-to-delegate follower replication, PigPaxos relays, MongoDB chained pull replication and Ratis streaming pipelines are covered in [chained-raft.md](chained-raft.md); none of them is in etcd/raft, hashicorp/raft, openraft or Dragonboat.
