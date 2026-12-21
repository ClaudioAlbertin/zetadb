# MariaDB: storage engines and Galera, as a benchmark baseline

Research note for Zeta. Date: 2026-12-21.

Why: MariaDB is added to the benchmark comparison (`zeta-bench --target
mariadb`, `scripts/bench/run.sh` targets `mariadb`, `myrocks` and
`galera3`). This note records which engines it offers, which ones are worth
comparing against, and what each setup promises, so that the numbers are
read against the right guarantee. The design of InnoDB itself is in
[innodb.md](innodb.md), and RocksDB's in [rocksdb.md](rocksdb.md).

## Storage engines

MariaDB picks a storage engine per table (`ENGINE=`). The ones its
documentation currently recommends
([overview](https://mariadb.com/docs/server/server-usage/storage-engines/storage-engines-storage-engines-overview),
[choosing an engine](https://mariadb.com/docs/server/server-usage/storage-engines/choosing-the-right-storage-engine)):

| Engine | What it is | Fit as a Zeta baseline |
|---|---|---|
| InnoDB (default) | Clustered B+tree, transactional, row locks, MVCC | Yes: the general-purpose OLTP engine, the counterpart of Postgres's heap |
| MyRocks | RocksDB under MariaDB: an LSM tree, better compression and less write amplification than InnoDB | Yes: an LSM like Zeta's, behind a SQL server |
| Aria | Crash-safe successor to MyISAM, used for temporary and system tables | No: not a transactional OLTP engine |
| ColumnStore | Columnar, for analytics | No: a different workload |

Niche engines (Memory, Archive, CSV, Spider for sharding, S3, Connect,
Sequence) exist too. XtraDB, the Percona fork of InnoDB, is no longer
shipped. Managed services offer fewer: Amazon RDS for MariaDB supports only
InnoDB and MyRocks (10.6 and later)
([AWS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/MariaDB.Concepts.Storage.html)).

MyRocks ships as a plugin library, `ha_rocksdb`, in MariaDB's packages
where it can be built, and is loaded with `plugin_load_add = ha_rocksdb`
([getting started with MyRocks](https://mariadb.com/kb/en/getting-started-with-myrocks/)).
The official Docker image does not appear to include it; an open
docker-library pull request says as much
([MariaDB/mariadb-docker#486](https://www.github.com/MariaDB/mariadb-docker/pull/486)),
and community images add the `mariadb-plugin-rocksdb` package on top of
the official one. The benchmark script does the same.

## Durability settings the benchmark relies on

All **[unverified]** against current documentation, to check before the
numbers are published:

- InnoDB flushes its redo log at every commit with
  `innodb_flush_log_at_trx_commit=1`, the default.
- MyRocks syncs its write-ahead log at every commit with
  `rocksdb_flush_log_at_trx_commit=1`, the default.
- The binary log is off by default in MariaDB, so no second log is synced
  per commit on a single node.
- MyRocks indexes only binary collations unless
  `rocksdb_strict_collation_check` is relaxed, so the benchmark's `ext`
  column is `VARBINARY`.
- MariaDB enforces `CHECK` constraints (since 10.2) and reports a failed
  one as error 4025, `ER_CONSTRAINT_FAILED`; W7 relies on it to refuse an
  overdraft.

## Galera: what a replicated commit promises

**[unverified]** Galera replicates a transaction's write set to every node
at commit and certifies it there in the same total order; the commit
returns once the write set is delivered and certified, and the originating
node has committed it locally. The other nodes apply it, and write it to
disk, afterwards. So:

- **[analysis]** losing one machine loses no acknowledged write, because
  the survivors hold it, as a Raft majority does;
- **[analysis]** losing power to every machine at once can lose it, since
  only one copy was on disk. Zeta and Postgres with quorum commit
  (`pgsync`) acknowledge only once a majority has it on disk. Galera's
  numbers therefore come from a weaker promise, and say so where they are
  reported.
- Galera needs InnoDB; MyRocks does not run under it.
- Every node takes writes, and conflicting writes on different nodes abort
  at certification. The benchmark sends everything to one node, as an
  application with one primary would.

## What Zeta should and should not take

- **Take** **[analysis]**: InnoDB and MyRocks under the same SQL front end
  isolate the cost of the storage engine. Where MyRocks beats InnoDB on
  writes and loses on reads, that is the LSM trade Zeta also makes, and a
  calibration point for Zeta's own engine.
- **Take** **[analysis]**: compare against Galera honestly, by the promise.
  A faster Galera write is not a better one unless it also has two copies
  on disk.
- **Do not take**: per-table engine choice. Zeta has one engine (SPEC §1.4,
  keep it simple); plugging engines in is a cost nobody has measured a need
  for.
