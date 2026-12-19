# Chained Raft, relays and trees: what Zeta can learn from them

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft over raft-rs, 3 replicas across zones, thousands of ranges per node, RPO 0, predictable tail latency, one shared fsynced log per node, deterministic simulation). Date: 2026-12-16. Consensus changes are human-gated; nothing here is a proposal to merge.

## Method and confidence

Searched arXiv (title and abstract queries for "chained raft", chain, relay, secretary, pipelined, hierarchical, pull-based), GitHub (raft-rs, etcd, TiKV, Ratis issues and PRs), the web (patents, vendor docs) and read primary pages where reachable on 2026-12-16: the [PigPaxos abstract](https://arxiv.org/abs/2003.07760), the [BW-Raft abstract](https://arxiv.org/abs/2203.07920), the [HotStuff abstract](https://arxiv.org/abs/1803.05069), the [MongoDB NSDI '21 abstract](https://www.usenix.org/conference/nsdi21/presentation/zhou), PingCAP's [follower-replication blog](https://pingcap.com/blog/how-we-reduced-multi-region-read-latency-and-network-traffic-by-50/), [raft-rs PR #485](https://github.com/tikv/raft-rs/pull/485), [raft-rs PR #249](https://github.com/tikv/raft-rs/pull/249), [etcd PR #11455](https://github.com/etcd-io/etcd/pull/11455), MongoDB's [chained replication manual page](https://www.mongodb.com/docs/current/tutorial/manage-chained-replication/), and the Ratis [RATIS-979](https://issues.apache.org/jira/browse/RATIS-979) and [RATIS-1082](https://issues.apache.org/jira/browse/RATIS-1082) JIRA pages (via search summaries). Full papers were **not** read except abstracts, so every number below is the authors' own, from different hardware, and the protocol details of PigPaxos, BW-Raft, HovercRaft and MongoDB are **[unverified]** beyond their abstracts. Reasoning of my own is marked **[analysis]**.

## 0. Finding: there is no protocol called "Chained Raft"

- arXiv title/abstract searches for "chained raft", "chain" + Raft, "relay" + Raft + leader, and "secretary" + Raft found no paper by that name (2026-12-16). A web search found only a US patent on a *chained commit across shards* that each run Raft ([USPTO 11481385](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/11481385)); that is a transaction-commit chain between replica sets, not a replication topology.
- "Chained" in the literature means one of five different things. The owner's phrase most likely points at the first or second row.

| # | Meaning | Examples | Protocol family |
|---|---|---|---|
| A | **Chain-shaped or tree-shaped data flow inside one consensus group**: the leader sends to one node, which forwards | Chain replication (2004), PigPaxos relays (2021), TiKV follower replication (2019-2022), Ratis streaming pipelines, MongoDB chained sync | CFT, quorum or all-ack |
| B | **Pull instead of push**: a follower fetches from any other member, so chains emerge | MongoDB pull-based consensus (NSDI '21), Kafka followers fetch | Raft-derived |
| C | **Secondary roles that take the leader's fan-out and read work** | BW-Raft secretaries and observers (2022), HovercRaft (EuroSys 2020), ZooKeeper observers | Raft extensions |
| D | **Chained / pipelined phases** in the HotStuff sense: each proposal carries the certificate of the previous one, so one phase per view is pipelined | HotStuff (2018), pipelined HotStuff | **BFT**, not CFT |
| E | **Pipelining of AppendEntries** (several in flight, commit index piggybacked on the next message) | etcd/raft, raft-rs, openraft streaming, Zeta | plain Raft |

## 1. Shapes

```
 star (Raft today)         chain                 relay / delegate (tree)      pull (MongoDB)
 L --> F1                  L --> F1 --> F2       L --> R --> F2               L <-- F1
 L --> F2                                             \--> F3 (same zone)     F1 <-- F2  (F2 syncs from F1)
 leader sends N-1 copies   1 copy out of leader  1 copy per group             any member syncs from any
 commit: majority          commit: tail/all      commit: majority via         commit: majority knows via
 acks direct                                      aggregated acks              upstream position reports
```

## 2. The designs

### 2.1 Chain replication

Covered in [chain-replication.md](chain-replication.md): serial hops and all-replica acks. A chain with Raft's majority quorum is a different thing and is what the next sections consider.

### 2.2 PigPaxos relays

- **Idea:** the leader sends each message to one randomly chosen **relay** per subgroup of followers; the relay forwards to the rest of its subgroup and **aggregates their acknowledgements** into one reply. Relays rotate per operation so no node is a permanent hotspot ([abstract](https://arxiv.org/abs/2003.07760)).
- **Results (authors):** clusters of 5 to 25 nodes; more than 3x the throughput of Paxos and EPaxos with little latency deterioration; throughput maximised with **one** randomly rotating relay group (summary of the paper's text, [Medium review](https://medium.com/@alqahtanisalem/paper-review-of-pigpaxos-consensus-protocol-1e7d935ba479), **[unverified]** against the paper). A relay does more work than a follower: one message in, one out, plus a round trip with every follower in its group.
- **Cost:** one extra hop (relay), and a **timeout for failed relays** (if the relay or a member of its group is slow, the leader needs the other acks via another relay) **[unverified]**.
- **Where it helps:** leader CPU and NIC at N >= 9. With N = 3 the relay would relay to one node; no gain **[analysis]**.

### 2.3 TiKV's follower replication (the closest production precedent)

- **What:** the leader groups peers by data centre (`Group ID`). On each broadcast it picks one peer per remote group as a **delegate** and sends it the entries once; the delegate appends them to its own log and forwards `MsgAppend` to the other members of its group ([PingCAP blog](https://pingcap.com/blog/how-we-reduced-multi-region-read-latency-and-network-traffic-by-50/); [raft-rs PR #485](https://github.com/tikv/raft-rs/pull/485), which adds `MsgGroupBroadcast` and a `forwards` field to `Message`).
- **Result:** the leader's outgoing messages **dropped by half** in the example of five replicas (3 in city A, 2 in city B: the leader sends 1 cross-region copy instead of 2); the blog's "50%" headline combines this with follower reads ([blog](https://pingcap.com/blog/how-we-reduced-multi-region-read-latency-and-network-traffic-by-50/)). Motivation: cross-DC bandwidth and cost.
- **Maturity:** weak. The raft-rs PR #249 (2019) and #485 (2022) are **still open and unmerged**; the etcd port ([etcd PR #11455](https://github.com/etcd-io/etcd/pull/11455)) was **closed unmerged** on 2020-07-09; a search of TiKV master's raftstore `config.rs` on 2026-12-16 found no follower-replication option. So it exists, if at all, only in PingCAP's own builds **[analysis from absence; not verified in TiDB Cloud]**. The blog promised an implementation post I did not find.
- **Lesson:** the only production-scale Raft relay design is a delegate per *group of co-located replicas*, chosen to save **cross-DC bytes**, and it has stayed out of every upstream library for seven years. That is evidence of cost in complexity (log divergence at the delegate, delegate failure, membership changes), not of failure **[analysis]**.

### 2.4 MongoDB: pull-based consensus and chained replication

- MongoDB's protocol derives from Raft but data flows by **pull**: "a replica pulls new data from another replica", started by any replica between any two replicas; the topology is "strongly desired by our users since it has an edge on performance and monetary cost" ([NSDI '21 abstract](https://www.usenix.org/conference/nsdi21/presentation/zhou)).
- In production this is **chained replication**, on by default: secondaries may switch sync source to another secondary based on ping time and replication state; chaining "can offload the primary" but "can also result in increased replication lag"; a node reverts to the primary if its source lags more than `maxSyncSourceLagSecs` (default 30 s) ([MongoDB manual](https://www.mongodb.com/docs/current/tutorial/manage-chained-replication/)). Replica sets of 3 to 7 members.
- **Why it works for MongoDB:** commit-point propagation is a separate message, and a node's majority-commit depends on each member reporting the position it has applied *upstream* to the primary. Writes with majority concern wait on that (details **[unverified]**).
- **Fit for Zeta:** it is a different protocol (pull plus position reporting, with its own proof) and Zeta's leader pipeline and flow control (R-LAT) rely on push. Interesting idea for non-voting followers; too invasive for voters.

### 2.5 Apache Ratis streaming and Ozone

- Ratis adds a **DataStream** path (RATIS-979, resolved in Ratis 3.0.0): client data streams through the replicas in a pipeline outside the Raft log, then a small log entry commits it ("create a transaction once the stream data is replicated to all servers", RATIS-1083). Step one used a star; the plan was a **pipeline "to avoid additional cross rack traffic"** (RATIS-1082, the Ratis streaming doc). Ozone's streaming write pipeline reported roughly **2x (1 client) and 3x (3 clients)** throughput of its old write pipeline (HDDS-4454, via search summary) ([RATIS-979](https://issues.apache.org/jira/browse/RATIS-979), [RATIS-1082](https://issues.apache.org/jira/browse/RATIS-1082)).
- This is large-object data movement (hundreds of KB to MB), where the payload bypasses the log. Zeta's values are small; the payload *is* the log entry.

### 2.6 BW-Raft and HovercRaft

- **BW-Raft** ([arXiv 2203.07920](https://arxiv.org/abs/2203.07920)): **secretary** nodes take over "expensive log synchronization operations from the leader"; stateless **observer** nodes serve reads; claims to keep Raft's guarantees at 50x more nodes and 5-7x smaller resource increments than Multi-Raft on EC2 and Alibaba Cloud. Prototype KV service; spot instances. Academic, no production user known.
- **HovercRaft** (EuroSys 2020, Kogias and Bugnion, [EPFL record](https://infoscience.epfl.ch/record/276586)): extends Raft to remove CPU and I/O bottlenecks and load-balance requests, using the R2P2 transport and optionally in-network multicast on a P4 switch; up to 1 M ops/s on clusters of up to 9 nodes. Needs custom transport and (optionally) switches: irrelevant to Kubernetes.

### 2.7 HotStuff-style chaining (BFT)

- HotStuff is a leader-based **Byzantine** protocol with linear communication ([abstract](https://arxiv.org/abs/1803.05069)). "Chained HotStuff" pipelines its phases so each new proposal carries the quorum certificate of the previous one **[unverified, from memory of the paper]**.
- **[analysis]** The crash-fault analogue already exists in every Raft: an `AppendEntries` carries the leader's commit index, so the next message confirms the previous one, and several are in flight (`max_inflight_msgs`, Zeta E-0044/E-0048). A "chained" CFT protocol would add nothing here. HotStuff-style designs pay for Byzantine tolerance Zeta does not need (threat model: crash faults and storage corruption, not malicious replicas).

### 2.8 Neighbours that are not replication topologies

- **Kafka follower fetching** (KIP-392) and Redpanda/Confluent follower fetching read from a replica in the consumer's zone to avoid cross-zone egress charges ([Confluent docs](https://docs.confluent.io/cloud/current/networking/fetch-from-follower.html)): a *read-path* saving. TiDB follower read does the same ([docs](https://docs.pingcap.com/tidb/dev/follower-read/)). Zeta already lists follower reads (R-CONS-3).
- **Snapshot relay:** CockroachDB lets a follower near the recipient send a snapshot on the leader's behalf and falls back to the leader if it is slow ([replication layer](https://www.cockroachlabs.com/docs/stable/architecture/replication-layer), via search summary). A real relay use with an explicit fallback, and it touches only the snapshot path.

## 3. What each design improves and costs

| Design | Improves | Costs | Slow member | Maturity |
|---|---|---|---|---|
| PigPaxos relay | leader CPU/NIC at N >= 9 | +1 hop; relay does more work | relay timeout, reroute | academic prototype |
| TiKV follower replication | cross-DC bytes (1 copy per remote group), leader messages -50% in 3+2 | delegate log management, +1 hop for the group, complexity | delegate failure must be detected, fall back to leader | fork only; PRs open since 2019 |
| MongoDB chaining | primary load, cross-DC cost | replication lag, commit-point propagation | auto switch of source (30 s lag threshold) | production, own protocol |
| Ratis streaming pipeline | large-payload throughput, cross-rack bytes | data path outside log | pipeline reset | production in Ozone |
| BW-Raft secretaries | leader log-sync load, observer reads | new stateless roles | secretary replaceable | academic |
| HovercRaft | leader CPU/I/O | special transport, switch | n/a | academic |
| HotStuff chaining | BFT latency/complexity | BFT | n/a | irrelevant for CFT |

## 4. Fit with Zeta: 3 replicas in 3 zones, thousands of ranges

Setting: voters in three zones, one per zone, majority 2, RPO 0 with an fsync on every voter that counts (E-0051), early send while the leader fsyncs (E-0044). All numbers below are **[analysis]**, from arithmetic, not measurement.

### 4.1 Bandwidth and cost: zero saving

With one replica per zone, each entry must reach two *other* zones in any topology. A leader-sends-both star, a chain L -> F1 -> F2 and a relay with F1 relaying to F2 **all move the entry across zone boundaries twice**. Relaying saves cross-zone bytes only when two or more replicas of the group share a zone or region, as in TiKV's 3+2 example or a 5-voter group over 3 zones. Illustration: at 30 k writes/s of 1 KiB (the order of E-0048's 3-node W5 result), a group set moves about 61 MB/s across zones, around 5 TB a day, in every topology; at an assumed cross-zone price of about $0.02 per GB both ways **[unverified price]**, that is around $100 a day, unchanged by chaining.

### 4.2 Latency: the majority quorum hides the chain, until a hop is slow

- In a chain L -> F1 -> F2 with majority 2 of 3, commit needs only L and F1, so F2 is off the critical path **while F1 is healthy**; the extra hop is paid by F2 only. But if F1 is slow or down, F2 receives nothing until the leader notices and reroutes, so **a slow F1 stalls both followers**: commit now waits on the leader's failure detector instead of on "either follower". Today's star gives the property R-LAT cares about: *any* one slow or dead follower is invisible. This is the Kafka ISR stall in another shape ([chain-replication.md](chain-replication.md) §5).
- A relay that aggregates acknowledgements adds one hop (about half a zone RTT) to the commit path when the relay is the only path to the quorum **[analysis]**.

### 4.3 Leader CPU: small, and not where Zeta's time goes

Zeta's measured replica-thread cost is 87% fsync, ~5 us per applied op (E-0048). Sending a second copy of a batched message is a fraction of that; batching of many groups into one store-level message (CockroachDB, TiKV, Dragonboat) already makes per-message cost per *node pair*, not per range **[analysis]**. Relays pay off when messages, not fsyncs, are the bottleneck, as in PigPaxos' 25-node setting.

### 4.4 Complexity and verification

A relay or delegate holds a *copy of the log suffix on behalf of the leader*: which prefix may it forward, what if the leader is deposed mid-forward, what if the delegate truncates. raft-rs's PR #485 needed new message types and a `forwards` field. In raft-rs, bugs have recently appeared in far simpler paths (see [raft-rs.md](raft-rs.md) §3b); a new topology would multiply the states the simulator and any proof must cover. It is consensus logic and wire protocol: human-gated twice.

### 4.5 Where a chained or relay design *would* help Zeta (later)

| Case | Why | Shape | When |
|---|---|---|---|
| **Learners / log-only replicas / CDC consumers** (P4, P13 in [proposals/architecture.md](../proposals/architecture.md)) | many non-voting readers of one log; they are off the commit path, so a slow relay cannot stall commits | pull or relay from the nearest follower | stage 3+, measure first |
| **Snapshot transfer to a replacement node** | the leader's NIC and cache are protected; CockroachDB does it | send from nearest follower, fall back to leader | when snapshots stop being a full dump (ROADMAP gap) |
| **Groups of 5+ voters or several voters per zone** (cross-region SPEC items) | the TiKV 3+2 case; real cross-region byte savings | delegate per region | only if cross-region groups ship |
| **Follower reads** | read bytes, not write bytes | read from the same zone | already in the spec |

## 5. What Zeta should and should not take

**Take:**
1. The vocabulary: "chained Raft" is not a protocol; the real choices are star, delegate per co-located group, pull, and a separate data path. Record them as such, so the question is not asked again as one protocol.
2. **Nothing for the voting path.** With one voter per zone every topology moves the same cross-zone bytes, and the star has the best straggler behaviour.
3. **Design hook for later:** keep the replica's transport interface per *destination store*, not per range, so a relay or pull source for *learners and snapshots* could be added without changing the voting protocol.
4. A **cheap simulator experiment** if the question returns: model a 3-replica group and a 5-replica 3+2 group with star, chain and delegate topologies under one slow member, and compare commit-latency tails. A few hundred lines; deterministic; no format or wire change. It would turn the argument in 4.2 into numbers.

**Do not take:**
- Chain or relay topologies among voters of a 3-replica group.
- HotStuff-style designs (Byzantine tolerance Zeta does not need).
- HovercRaft or any switch- or RDMA-dependent design.
- Hermes/all-ack designs (see [chain-replication.md](chain-replication.md)).

**What would change this:** a profile showing leader NIC or message CPU, not fsync, limiting a node at thousands of ranges; or a decision to ship groups with two or more voters in one zone or region (then TiKV-style delegates are the first thing to simulate); or learners and CDC consumers appearing in numbers that load the leader.
