# Durability modes through replication

Date: 2026-12-21

Summary: Most systems that let users trade durability for latency do it through replication rather than by skipping fsync on a single node. PostgreSQL's `synchronous_commit` levels and MongoDB's `w` and `j` options both let the client choose what is waited for: a standby's OS write, a standby's fsync, or only the primary. Kafka's default acknowledges after replication to the in-sync set without fsync, and Redpanda's write caching offers the same "replicated but not yet on disk" acknowledgement as an option. etcd's and CockroachDB's no-fsync switches are explicitly labelled unsafe, and TiKV removed its equivalent. The common failure mode is a node that acknowledged a write, lost it on a crash, and then took part in a later election or commit. Raft's proof assumes persisted state is either fully recovered or lost entirely, so any memory-only acknowledgement needs a recovery argument. Sources are listed inline; unverified facts are marked.

## 1. PostgreSQL

Setting: `synchronous_commit`, default `on`. Values, from the [WAL configuration docs](https://www.postgresql.org/docs/current/runtime-config-wal.html):

| Value | Client is answered after | Loss if primary and standby crash together |
|---|---|---|
| `off` | Nothing; WAL flushed asynchronously (up to 3 x `wal_writer_delay`) | Recent commits, no corruption |
| `local` | Local WAL flush | Commits not yet shipped |
| `remote_write` | Standby has received the commit record and written it to its OS | Standby OS crash loses it |
| `on` | Standby has flushed the commit record to durable storage | Only if both storage copies are corrupt |
| `remote_apply` | Standby has flushed and replayed it, so it is visible to standby queries | As `on`, plus visibility on standbys |

Replication sets: `synchronous_standby_names = 'FIRST 2 (s1, s2, s3)'` is priority-based; `'ANY 2 (s1, s2, s3)'` is quorum-based ([warm standby docs](https://www.postgresql.org/docs/current/warm-standby.html)). The `remote_write` level is the closest PostgreSQL gets to "in memory on a quorum": it waits for OS receipt, not fsync. Asynchronous streaming is the default. The docs say that if the primary crashes, "some transactions that were committed may not have been replicated to the standby server, causing data loss," proportional to the replication delay at failover ([warm standby docs](https://www.postgresql.org/docs/current/warm-standby.html)).

Reads: a standby can lag behind the primary; with `remote_apply` a commit is visible on standbys before the client is answered. PostgreSQL commits do not roll back once acknowledged under `on` or `remote_write`, unless the primary restarts while waiting, in which case the docs say waiting transactions "will be marked fully committed" on recovery ([warm standby docs](https://www.postgresql.org/docs/current/warm-standby.html)).

## 2. MongoDB

- `w: 1` acknowledges after the primary applies the write. "Data can be rolled back if the primary steps down before the write operations replicate" ([write concern](https://www.mongodb.com/docs/manual/reference/write-concern/)).
- `w: "majority"` waits for the oplog write on a calculated majority of data-bearing voting members, and is the default for most deployments ([write concern](https://www.mongodb.com/docs/manual/reference/write-concern/)).
- `j: true` waits for the on-disk journal. It "alone does not guarantee that the write will not roll back" ([write concern](https://www.mongodb.com/docs/manual/reference/write-concern/)).
- Unspecified `j` with `w: "majority"` follows `writeConcernMajorityJournalDefault`, which defaults to `true`. Setting it to `false` makes majority writes acknowledged in memory, and the docs warn that they "could possibly roll back in the event of a transient loss (e.g. crash and restart) of a majority of nodes" ([write concern](https://www.mongodb.com/docs/manual/reference/write-concern/)). This is the closest shipped analogue to "majority in memory".

Rollback: a former primary's unreplicated writes are reverted when it rejoins. Rolled-back insert and update data is written as BSON files under `<dbpath>/rollback/<collectionUUID>/`. Deletes and collection drops are not saved there, and the docs do not describe how to reapply the data ([rollback docs](https://www.mongodb.com/docs/manual/core/replica-set-rollbacks/)).

Reads: `readConcern: "local"` returns data "with no guarantee that the data has been written to a majority ... (i.e. may be rolled back)" ([local read concern](https://www.mongodb.com/docs/manual/reference/read-concern-local/)). `"majority"` returns only majority-acknowledged data, which "are durable and guaranteed to not roll back." For multi-document transactions that guarantee needs a `"majority"` commit ([majority read concern](https://www.mongodb.com/docs/manual/reference/read-concern-majority/)).

## 3. Apache Kafka and Redpanda

- Producer `acks`: `0` does not wait; `1` waits for the leader's local log only; `all` waits for the full in-sync replica set. Default is `all` ([producer config, 4.2](https://kafka.apache.org/42/generated/producer_config.html)).
- `min.insync.replicas` is the minimum in-sync replicas (including the leader) for a write to succeed; default `1` ([topic config, 4.2](https://kafka.apache.org/42/generated/topic_config.html)).
- `unclean.leader.election.enable` defaults to `false` ([topic config, 4.2](https://kafka.apache.org/42/generated/topic_config.html)).
- `flush.messages` and `flush.ms` "force an fsync"; both default to `Long.MAX_VALUE`, so Kafka does not fsync on a schedule by default ([topic config, 4.2](https://kafka.apache.org/42/generated/topic_config.html)). The docs rely on replication for durability ([search summary of Apache docs](https://kafka-options-explorer.conduktor.io/config/flush-messages/) [unverified against the Apache page itself]).

So a Kafka `acks=all` acknowledgement means "in the page cache of every in-sync replica". Jack Vanlightly argues this is safe because Kafka's recovery protocol makes a broker that lost data leave the ISR, refetch from a peer, and rejoin only when caught up. He also says the design loses data if all brokers lose power at once, and that Kafka's last-replica-standing case had an edge case until KIP-966 ([Vanlightly, 2023](https://jack-vanlightly.com/blog/2023/4/24/why-apache-kafka-doesnt-need-fsync-to-be-safe)).

Redpanda disagrees. Its post says "Regardless of the replication mechanism you must fsync() your data to prevent global data loss in non-Byzantine protocols," with a three-node example in which unsynced loss becomes global loss, and says it always fsyncs before answering `acks=all` ([Redpanda, fsync post](https://www.redpanda.com/blog/why-fsync-is-needed-for-data-safety-in-kafka-or-non-byzantine-protocols)). Redpanda also offers write caching: `acks=all` with `write.caching=true` acknowledges "after data is replicated but before it is written to disk," with fsync on the `flush.ms`/`flush.bytes` schedule, and it accepts loss on a correlated failure of the cluster or a majority of the partition's brokers ([Redpanda, write caching](https://www.redpanda.com/blog/write-caching-performance-benchmark)). This is the closest shipped product to Zeta's "majority in memory" mode.

## 4. Raft-based systems: etcd, TiKV, CockroachDB

- etcd: `--unsafe-no-fsync` "Disables fsync, unsafe, will cause data loss," and the docs say unsafe features "may break the guarantees given by the consensus protocol" ([etcd 3.5 configuration](https://etcd.io/docs/v3.5/op-guide/configuration/)). The flag exists for test clusters, not for a production mode.
- TiKV: `raftstore.sync-log` was removed in 5.0; data is always written to disk, and a previously disabled setting is forced to true on upgrade. Sourced from a PingCAP forum post, not the release notes ([PingCAP forum](https://ask.pingcap.com/t/what-command-can-be-used-to-check-if-the-tikv-sync-log-parameter-is-currently-disabled-thank-you/7645)). Raft-engine's own sync behaviour is [unverified].
- CockroachDB: v19.2 docs list `kv.raft_log.disable_synchronization_unsafe` (default `false`), which disables fsync on Raft log writes, and warn of data loss or corruption on crashes, meant for internal testing only ([CockroachDB v19.2 cluster settings](https://cockroachlabs.com/docs/v19.2/cluster-settings), via search snippet). I could not confirm whether it exists in current releases; the v26.3 page was too long to read fully [unverified].

Academic safety: the raft-dev thread "fsync, crashes, and guarantees" (2018) raised exactly the idea of acknowledging before a background fsync. Replies say Raft's proof needs a node's persisted entries to be either fully recovered or lost, since "There is no option for (c) the node can recover X and Y, but not Z," and that partial recovery can yield a different committed history, not merely a rollback. A MongoDB engineer reported that linearizability is violated only after more failures than the system tolerates ([raft-dev thread](https://groups.google.com/g/raft-dev/c/tfLgQfdVLnk)). Alagappan et al., "Protocol-Aware Recovery for Consensus-Based Storage" (FAST 2018), show that unmodified LogCabin and ZooKeeper "can lose data or become unavailable" under storage faults, and propose corruption-tolerant replication ([USENIX](https://www.usenix.org/conference/fast18/presentation/alagappan)). The abstract covers storage faults and corruption, not plain crashes. The Raft paper's rule that current term, vote and log must be on stable storage before answering RPCs is [unverified]: the PDF could not be read in this session.

## 5. Cassandra and ScyllaDB

Cassandra's `commitlog_sync` has `periodic` (ack immediately, sync every `commitlog_sync_period_in_ms`) and `batch` (sync before ack). A crash in periodic mode can lose acknowledged writes within the window; CASSANDRA-13987 reports that not everything is replayable after a process crash in periodic mode ([CASSANDRA-13987](https://issues.apache.org/jira/browse/CASSANDRA-13987)). Consistency levels ONE and QUORUM: ONE acknowledges after one replica responds, QUORUM after a majority [unverified: the consistency-level pages were not readable]. The Cassandra guarantees page says only "Cassandra guarantees data durability by using replicas" ([guarantees](https://cassandra.apache.org/doc/latest/cassandra/architecture/guarantees.html)). ScyllaDB details are [unverified]; the only source found is a forum excerpt showing periodic mode.

## What Zeta should and should not take

- [analysis] Take the PostgreSQL and MongoDB shape: the durability choice is a per-write or per-session option expressed as "what must the acknowledging replicas have done" (OS write versus fsync), not a global unsafe flag. This matches Zeta's opt-in plan.
- [analysis] Take Redpanda's write caching as the nearest precedent for "majority in memory": a replicated, bounded-lag, background-fsync design already shipped, with its loss window stated as correlated failure of a majority.
- [analysis] Do not take etcd's or CockroachDB's no-fsync switch for the Raft log. Their own docs say consensus guarantees may break. Term and vote persistence should stay synchronous in every mode; the raft-dev thread is the reason.
- [analysis] Do not take "async" as a Raft quorum mode without a recovery argument. Acknowledging before a majority has the entry, with a lease for reads, makes the leader's committed set a single point of loss. That is PostgreSQL's async replication, which the docs describe as losing committed work on failover. Split brain is not the main risk if elections still need a quorum with persisted terms; loss of acknowledged data is.
- [analysis] Keep reads honest: MongoDB's local-read caveat shows that reads which can see not-yet-majority data must be opt-in and must say so. Zeta's rule that reads only see majority-committed data should stay the default.
- [analysis] Measure the win before adopting it. Redpanda's own write-caching benchmark is vendor-run; Zeta's benchmark should separate page-cache writes from fsync cost on the target device.
