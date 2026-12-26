# OceanBase: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft, one shared log and one LSM engine per node, serializable by default, deterministic simulation). Date: 2026-12-26.

## Method and confidence

Read, all written by OceanBase's own authors:

- **[2022]** "OceanBase: A 707 Million tpmC Distributed Relational Database System", VLDB 15(12): https://www.vldb.org/pvldb/vol15/p3385-xu.pdf
- **[Paetica]** "OceanBase Paetica: A Hybrid Shared-nothing/Shared-everything Database", VLDB 16(12), 2023: https://www.vldb.org/pvldb/vol16/p3728-xu.pdf
- **[PALF]** "PALF: Replicated Write-Ahead Logging for Distributed Databases", VLDB 17(12), 2024: https://www.vldb.org/pvldb/vol17/p3745-xu.pdf
- **[Bacchus]** shared storage on object stores, VLDB 19(12), 2026: https://www.vldb.org/pvldb/vol19/p4089-xu.pdf
- **[Tree-2PC]** tree-structured two-phase commit, VLDB 19(12), 2026: https://www.vldb.org/pvldb/vol19/p4250-xu.pdf
- **[source]** selected files of https://github.com/oceanbase/oceanbase at tag `v4.4.2_CE_BP3`, for defaults and to check the papers.

Also read: an independent review of the 2022 paper by Murat Demirbas (https://muratbuffalo.blogspot.com/2022/11/oceanbase-707-million-tpmc-distributed.html).

**[docs summary]** marks facts from OceanBase's documentation that I saw only as search summaries, because the pages refused automated reading. Check those before relying on them.

Nearly every number here comes from the vendor. I found no Jepsen report and no independent comparison of p99 latency. The papers mostly give averages from closed-loop tests, which hide stalls. Not read: Mercury, the column-store paper (arXiv 2602.07584).

## 0. Overview

```mermaid
flowchart TD
  C["SQL clients (MySQL or Oracle dialect)"] --> P["OBProxy: routes to the likely leader"]
  P --> N1
  P --> N2
  P --> N3
  subgraph N1["Node 1 (one process: SQL, transactions, storage)"]
    S1["Stream 1, leader<br/>one PALF log, one Paxos group"]
    T1["tablets a, b, c ... (thousands)"]
    S1 --- T1
  end
  subgraph N2["Node 2"]
    S2["Stream 1, follower"]
    S2L["Stream 2, leader"]
  end
  subgraph N3["Node 3"]
    S3["Stream 1, follower"]
    S3L["Stream 3, leader"]
  end
  S1 -->|"log"| S2
  S1 -->|"log"| S3
  GTS["Global timestamp service<br/>(its own Paxos group)"] -.->|"snapshots, commit versions"| N1
  GTS -.-> N2
  GTS -.-> N3
```

Every node runs everything. A **tablet** is one table partition with its LSM tree. A **stream** is one replicated log with its transaction engine. Many tablets share a stream, and there are about as many streams as servers.

## 1. Goals and history

1. Started in 2010 as a distributed store for Taobao; carried Alipay from 2014. The goals: scale out on commodity hardware at low cost, survive the loss of a region, and be compatible with classical relational databases, MySQL above all [2022 §1].
2. **It changed its architecture three times:**

| Version | Shape | Why it was left |
|---|---|---|
| 0.5 | One node takes all writes, many hold data | The single writer was the limit, and separate SQL and storage layers added latency and jitter [Paetica §2.1] |
| 1.0-3.x | All nodes equal, **one Paxos group per partition** | Cost of tens of thousands of groups per server (§2) |
| 4.0 (2022) | **One group per stream, many partitions in each**; one binary from a single node to a cluster | current |
| 4.4 | Adds a mode that keeps data in object storage (§6) | current |

3. Lessons they state after ten years [2022 §6]: applications should not use a relational database as a key-value store; every transaction and statement needs a timeout; stored procedures still matter.
4. Large C++ code base, about 10.5k GitHub stars. The licence file at the tag I read is Mulan PubL v2; GitHub's repository page reported Apache-2.0 for the main branch on 2026-12-26.

## 2. From one group per partition to one per stream

This is the most useful part for Zeta.

1. **The problem.** Users had tens of thousands of partitions on a server, each a Paxos group. The groups "consume significant resources for no real purpose" and put the database out of reach of small deployments [PALF §2.2]. Large transactions had one two-phase-commit participant per partition.
2. **The commit cost, on 3.x** [Tree-2PC §8.1]: the commit request took 1.66 ms with 100 participants, 240 ms with 1,000, 7.54 s with 10,000 and more than 1,000 s with 20,000. Production had transactions with more than 11,200 participants. On 4.x the same kind of test stays at about 60 ms.
3. **The change.** Partitions became tablets inside streams. By default each server leads one stream. The minimum production server fell from 16 cores and 64 GB to 4 cores and 16 GB [Paetica §2.3]. Part of that came from other work, such as loading block metadata on demand.
4. **What it costs them** [Tree-2PC §6.3]: a failure hits more partitions at once, balancing is coarser, and hot partitions share one log.
5. **Moving a tablet between streams** is a new protocol with its own problems. If a tablet moves during a transaction, the old stream records the new one as its child, so the commit becomes a tree. One transfer overlapped more than 5,000 active transactions and stalled for hundreds of milliseconds; a transfer now waits until few enough are active, and concurrent transfers are limited.
6. **Idle streams still write.** The leader appends a keep-alive entry about every 100 ms when nothing else is logged, so that readable timestamps advance [source: `ob_keep_alive_ls_handler.cpp`, `_keepalive_interval`]. With few streams that is cheap. **[analysis]** With one group per partition it would not be.

## 3. PALF, the replicated log

1. **Applies before it commits.** The leader changes its in-memory state first, then replicates the log record, and rolls back if that fails. The reasons are transactions larger than memory and statements that must read what their transaction wrote before [PALF §3.1].
2. **Election is separate from the log.** A lease-based election picks the leader by user-set priority, even one that lacks entries. It then fetches the longest log from a majority and replicates it again; the median is 32 ms [PALF §3.4, §8.3]. The lease is 4 s [source: 4 x `MAX_TST`] and dominates failover: under 8 s in total [docs summary].
3. **A deposed leader does not guess.** It becomes a "pending follower" and waits for the new leader's log before telling the transaction engine whether its in-flight entries committed. The outcome stays unknown only if the node crashes or stays cut off [PALF §4.1].
4. **Every log entry carries a timestamp** that rises with the position in the log and is comparable across groups. Follower reads need no separate closed-timestamp mechanism [PALF §4.2], only the keep-alive entries of §2 on idle streams.
5. **Standby databases are independent groups.** A mirror group accepts only the committed entries of its primary, keeps their positions and timestamps, and has its own members. They rejected learners: these cannot easily take over, and changing the standby's members would need the primary [PALF §5.2, §7].
6. **Batching adapts to load.** With little load a batch closes as soon as the I/O thread is free, with much load every 1 ms. The paper decides by batch size; the source switches at 140,000 appends in a second [PALF §6; source: `log_sliding_window`].

## 4. Transactions

1. **Commit takes one round of replication.** The client gets its answer once every participant's prepare record is durable on a majority. The coordinator writes nothing before that answer; recovery rebuilds it from the participants [2022 §4.3]. The 2026 protocol keeps this latency, but its coordinator logs the commit afterwards, so that logs can be reclaimed [Tree-2PC §6.1]. A transaction within one group needs no two-phase commit.
2. **A central timestamp service** gives snapshots and commit versions. The default isolation is read committed; snapshot isolation is available; serializable is not [2022 §4.4].
3. **"Lying participants"** [Tree-2PC §5]. A transaction committed, but the reply to the client was lost. The client sent the commit again. By then the participants had forgotten the transaction, so they voted no, and the client was told that a committed transaction had been aborted. At Alipay this looked like missing data and took a long investigation. Two changes fixed it: participants keep the final decision for a while (30 minutes in the paper), and after that they answer "unknown", which reaches the client as "unknown" and not as "aborted".
4. The new commit protocol has a TLA+ specification covering safety and liveness.

## 5. Storage engine

1. **An LSM tree with a daily major merge.** Small sorted runs collect during the day; at night (02:00 by default) they merge into one baseline at one snapshot, the same on every replica [2022 §3.3; source]; since 4.0 each tenant does so on its own [Paetica §2.3]. Blocks of 2 MB that did not change are reused without I/O. Replicas merge in turn, away from traffic.
2. **Each merge checks correctness.** Afterwards, checksums are compared between replicas, and between a table and its indexes [2022 §6.3; source: `ob_checksum_validator.cpp`]. This finds bugs that block checksums cannot, because the wrong data was written correctly.
3. **Replica types.** Full; data (gets sorted runs from a full replica, keeps no memtable); log only (votes). The TPC-C run used one of each, which cut memtable memory by two thirds and baseline storage by one third [2022 §3.4, §5.2].
4. **Compression.** Column encoding within blocks plus general compression; one Alipay system went from 100 TB on Oracle to 33 TB [2022 §6.2]. In 2022 the column encoding was only in the commercial edition.
5. **Queue-like tables hurt.** Where rows are inserted and deleted all the time, a scan crawls over delete markers although few rows are live. OceanBase added a table mode, extra compactions, and later compaction triggered by slow scans [docs summary: https://en.oceanbase.com/docs/common-oceanbase-database-10000000001973840].
6. **Write throttling** starts at 60% of memtable memory [source]. It used to be 80%, which made the slowdown abrupt [docs summary].

## 6. Object storage (Bacchus)

Data is kept once in object storage, commits go to a three-node log service, and three cache levels sit in front. The authors compute 59% lower storage cost for transactional and 89% for analytical use.

The tails show the price [Bacchus, evaluation]:

| Situation | Shared storage | Local disks |
|---|---|---|
| Warm cache, mean / p99 | 2.51 / 82.7 ms | 1.37 / 57.3 ms |
| Right after the cache is emptied, mean / p99 | 255 ms / 8.32 s | n/a |
| About 10% of reads reach object storage, SELECT p99 | 94 ms | 9.9 ms |

The mean was still 10 ms after 20 minutes and 5 ms after 67.

## 7. Performance

1. **TPC-C, 2020: 707 million tpmC** on 1,557 servers for 8 hours, with under 1% variation [2022 §5]. **[analysis]** That is about 455,000 tpmC per data server, or 7,600 new orders per second on 84 virtual CPUs. It proves scale and steadiness, not efficiency per node. It relied on stored procedures and on partitioning by warehouse. Demirbas is sceptical of it too.
2. **How they kept it steady:** a separate CPU pool for background work and carefully sized memtables [2022 §5.2].
3. **One node** [Paetica]: 1.2 million point reads per second on 64 virtual CPUs, linear up to 32. Against MySQL 8.0: 1.7x on inserts, 2.0x on updates. MySQL's durability settings are not stated.
4. **PALF alone** [PALF §8]: 478,000 appends per second of 512 bytes with 1,500 clients at about 2 ms, 1.48 million with 8,000 clients at 4.8 ms, on three 32-core servers. No p99. Inside OceanBase, under Sysbench and TPC-C, three replicas cost 8.8% of throughput on average against one.
5. **Tree-2PC** reports OceanBase ahead of TiDB 8.1 and CockroachDB 25.4 on TPC-C, but each ran at its default isolation level, and those differ. Not a fair ranking.

## 8. Compared with Zeta **[analysis]**

| | OceanBase 4.x | Zeta |
|---|---|---|
| Unit of replication | Stream, about one led per server | Range (R-REPL-2); a fixed 12 by default today |
| Unit that moves | Tablet, between streams | Range, with its group (splits not built) |
| Log on disk | One per stream | One per node (R-STOR-5) |
| Cross-group commit | One round, participants hold the state | One round, prepared intents and an anchor (R-TXN-6) |
| Timestamps | Central service | Hybrid clocks (E-0024) |
| Default isolation | Read committed | Serializable |
| Apply | Before commit, with rollback | After commit |
| Compaction | Daily major merge off-peak, plus minor ones | Paced, at all hours (R-LAT-3) |
| Failover | Under 8 s [docs summary]; under 30 s in 2022 | Target 2 s (R-HA-3); 250 ms in a test with 10 ms ticks, slower with the default 100 ms |

## 9. What Zeta should take (ranked) **[analysis]**

1. **Before building splits, decide whether the unit that moves must be the unit that replicates.** R-PART-2 leads to many ranges per node, each a Raft group: the design OceanBase ran for years and then undid. The alternative is a small, fixed number of groups per node, with many key spans that move between them.
   - *For:* idle cost no longer grows with the number of spans ([issue 87](https://github.com/ClaudioAlbertin/zetadb/issues/87): 2% of a core with 12 ranges, 9% with 256, E-0279). More records and their index entries stay in one group, so fewer commits span groups. Zeta's nodes already share one engine, so a move between groups on the same nodes could be mostly metadata. Its transactions are short and not interactive, so a move can wait for them to finish instead of needing a commit tree.
   - *Against:* a group failure hits more keys, a hot group is limited by one apply thread, and the move is a new protocol to get right.
   - *Limits of the evidence:* Zeta's groups may be cheaper than OceanBase's were, since they share one log. CockroachDB and TiKV do run one group per range, with extra mechanisms to keep idle ones cheap ([cockroachdb.md](cockroachdb.md), [tikv.md](tikv.md)). So measure first. This would change R-REPL-2, which is decided: **the owner's decision** ([issue 190](https://github.com/ClaudioAlbertin/zetadb/issues/190)).
2. **Compare replicas with each other, and records with their index entries.** Do it at one timestamp, in the background, on a budget. R-STOR-1's checksums catch damaged blocks, not replicas that applied differently. [dynamodb.md](dynamodb.md) and [sqlite.md](sqlite.md) point the same way; three sources make this worth building ([issue 191](https://github.com/ClaudioAlbertin/zetadb/issues/191)).
3. **When a transaction's outcome has been forgotten, say "unknown", never "aborted".** This is a condition to keep, not a gap today. `proposals/forget-markers.md` ([issue 51](https://github.com/ClaudioAlbertin/zetadb/issues/51)) lets participants forget after an hour and refuse older prepares. That is safe now, because a coordinator gives up after 8 s and clients do not resend cross-range transactions. If they ever may (R-PART-5), a refused prepare could repeat a transaction that did commit, which is the "lying participants" case.
4. **Let a deposed leader wait for the real outcome** of its in-flight writes, and answer "unknown" only when it cannot learn it. PALF does this in production; it is the finer alternative named in [issue 97](https://github.com/ClaudioAlbertin/zetadb/issues/97).
5. **Build standby regions (Q-24, R-HA-6) as independent groups** fed with committed entries, not as learners of the primary. Zeta's log holds commands rather than changed bytes, so the standby must run a version that applies them identically.
6. **Test a queue-like workload:** insert at one end, delete at the other, scan from the start. OceanBase needed three mechanisms for it, and Zeta's compaction is triggered by writes, not by slow scans ([issue 192](https://github.com/ClaudioAlbertin/zetadb/issues/192)).
7. **Smaller points.** Log-only replicas (P13 in `proposals/architecture.md`) have a large production user. Reusing unchanged blocks in a merge is an idea for the CPU cost of compaction ([issue 69](https://github.com/ClaudioAlbertin/zetadb/issues/69)). If key spans ever move, limit moves by the number of transactions in flight.

## 10. What Zeta should not take **[analysis]**

- **A daily merge at quiet hours.** It assumes there are quiet hours, and R-LAT-3 rules out letting work pile up.
- **Applying before commit.** It serves large transactions built statement by statement, which Zeta does not have, at the price of rollback.
- **A central timestamp service.** It adds a round trip and a dependency (E-0024).
- **Election apart from the log, with a 4 s lease.** Zeta's target is a failover within 2 s, and it can hand leadership over on purpose.
- **Object storage as the main tier.** The p99 values in §6 conflict with R-LAT-1. It may suit backups and cold data.
- **The 1 ms batch timer and the lock-free log buffer.** They fix contention on ordering; Zeta is limited by applying (E-0288).
- **The breadth:** SQL dialects, analytics, tenants, and hundreds of settings.

## 11. Verdict on adopting OceanBase

Not as a component: it is a full C++ database that cannot run under Zeta's simulator. As a comparison target it is of limited use: it speaks SQL, and its default guarantees are weaker than Zeta's.
