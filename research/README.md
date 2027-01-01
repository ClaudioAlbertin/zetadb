# Research

What we learned from studying other systems and components we might
adopt. Each note is dated, links its sources, marks facts from memory
**[unverified]** and its own reasoning **[analysis]**, and ends with what
Zeta should and should not take. The rules are in
[CLAUDE.md](../CLAUDE.md) ("Keep research").

Notes inform decisions; [SPEC.md](../SPEC.md) and
[EVOLUTION.md](../EVOLUTION.md) record the decisions themselves. Many notes
from December 2026 rest partly on summaries of pages and papers; check a
figure against its source before it goes into the spec.

Design proposals built on these notes live in
[proposals/](../proposals/README.md).

## Storage engines

| Note | Subject | Updated |
|---|---|---|
| [rocksdb.md](rocksdb.md) | RocksDB as a whole: write and read paths, SST format, compaction, flow control, recovery; techniques from its source | 2026-12-21 |
| [myrocks.md](myrocks.md) | MyRocks: a relational schema and its secondary indexes on an LSM | 2026-12-21 |
| [postgres.md](postgres.md) | PostgreSQL storage, its write cost against LSM-trees, out-of-place B-trees on SSDs, techniques from its source | 2026-12-21 |
| [on-disk-structures-2026.md](on-disk-structures-2026.md) | Newer on-disk structures: KV-Tandem, Tidehunter, Jungle, UniKV, WipDB, TSB-tree, ZKV | 2026-12-21 |
| [storage-without-file-systems.md](storage-without-file-systems.md) | BlueStore, SeaStore, Aurora, Socrates, X-Engine, SpanDB, DAOS: what leaving the file system bought | 2026-12-21 |
| [replication-aware-storage.md](replication-aware-storage.md) | Compaction offload and file shipping, durability through replication, log and state deduplication | 2026-12-21 |
| [read-path-techniques.md](read-path-techniques.md) | Perfect hashing on immutable runs, searchable compression, batched lookups, hot-key caches | 2026-12-21 |
| [b-tree-node-layouts.md](b-tree-node-layouts.md) | "B-Trees Are Back" (SIGMOD 2025): node layouts for variable-length keys, and what carries over to LSM blocks | 2026-12-21 |
| [storage-papers-2025-2026.md](storage-papers-2025-2026.md) | A sweep of 2025-2026 storage-engine papers (FAST, SIGMOD, VLDB, OSDI and others) | 2026-12-21 |
| [ssd-and-replicated-storage-2026.md](ssd-and-replicated-storage-2026.md) | SSD interfaces (fsync latency, FDP, atomic writes, io_uring), recent LSM work, replicated log and state machine | 2026-12-21 |
| [pebble.md](pebble.md) | Pebble (CockroachDB): L0 sublevels, flush splitting, compaction pacing; columnar blocks, virtual files, value separation | 2026-12-21 |
| [speedb.md](speedb.md) | Speedb, the RocksDB fork, and what its changes measured | 2026-12-17 |
| [scylladb-cassandra-storage.md](scylladb-cassandra-storage.md) | ScyllaDB and Cassandra storage: compaction strategies, I/O scheduler, SSTable formats | 2026-12-21 |
| [lmdb-mdbx.md](lmdb-mdbx.md) | LMDB and libmdbx: copy-on-write B+tree with mmap | 2026-12-17 |
| [bbolt.md](bbolt.md) | bbolt (etcd's engine) and what etcd learned from it | 2026-12-17 |
| [redb.md](redb.md) | redb, the Rust B-tree Zeta used before its own engine | 2026-12-17 |
| [sanakirja.md](sanakirja.md) | Sanakirja (Pijul's Rust B-tree), briefly | 2026-12-17 |
| [leanstore-umbra.md](leanstore-umbra.md) | LeanStore, Umbra and vmcache: buffer-managed B-trees for NVMe | 2026-12-21 |
| [wiredtiger.md](wiredtiger.md) | WiredTiger (MongoDB): B-tree, checkpoints, eviction | 2026-12-17 |
| [innodb.md](innodb.md) | InnoDB: the classic clustered B+tree with redo and undo | 2026-12-21 |
| [bitcask-halodb.md](bitcask-halodb.md) | Bitcask and HaloDB: log-structured hash stores with an in-memory key directory | 2026-12-17 |
| [forestdb.md](forestdb.md) | ForestDB (Couchbase): HB+-trie | 2026-12-17 |
| [classic-embedded-stores.md](classic-embedded-stores.md) | Berkeley DB, Tokyo and Kyoto Cabinet, Sophia, UnQLite | 2026-12-17 |
| [rust-embedded-stores.md](rust-embedded-stores.md) | canopydb, Nebari, persy, jammdb, heed and Meilisearch's use of LMDB | 2026-12-17 |
| [tigerbeetle-lsm.md](tigerbeetle-lsm.md) | TigerBeetle's LSM forest: compaction paced per batch, static allocation | 2026-12-21 |
| [fjall.md](fjall.md) | fjall, the Rust LSM | 2026-12-17 |
| [sled.md](sled.md) | sled: its first design and the rewrite | 2026-12-17 |
| [surrealkv.md](surrealkv.md) | SurrealKV (SurrealDB's engine), with a deterministic simulation harness | 2026-12-17 |
| [slatedb-tonbo-agatedb.md](slatedb-tonbo-agatedb.md) | SlateDB (LSM on object storage), Tonbo, AgateDB | 2026-12-17 |
| [wisckey-and-value-separation.md](wisckey-and-value-separation.md) | Key-value separation: WiscKey, HashKV, DiffKV, Parallax, and the Raft log as the value log | 2026-12-17 |
| [badgerdb.md](badgerdb.md) | BadgerDB: WiscKey in Go, value-log GC, SSI transactions | 2026-12-17 |
| [titan-terarkdb.md](titan-terarkdb.md) | Titan, TerarkDB, RocksDB BlobDB and Pebble blob files | 2026-12-17 |
| [splinterdb.md](splinterdb.md) | SplinterDB: size-tiered B-epsilon tree | 2026-12-17 |
| [b-epsilon-trees.md](b-epsilon-trees.md) | B-epsilon trees in practice: TokuDB, PerconaFT, BetrFS | 2026-12-17 |
| [pebblesdb.md](pebblesdb.md) | PebblesDB: fragmented LSM with guards | 2026-12-17 |
| [tidehunter.md](tidehunter.md) | Tidehunter, Sui's replacement for RocksDB | 2026-12-17 |
| [faster-tsavorite.md](faster-tsavorite.md) | FASTER and Tsavorite (Garnet): HybridLog hash store | 2026-12-17 |
| [bf-tree.md](bf-tree.md) | Bf-Tree: B-tree with mini-pages (Microsoft, 2024) | 2026-12-17 |
| [bw-tree.md](bw-tree.md) | Bw-Tree and LLAMA: latch-free B-tree, and its critiques | 2026-12-17 |
| [aerospike.md](aerospike.md) | Aerospike: index in memory, data on raw SSD | 2026-12-21 |
| [lsm-research-2015-2026.md](lsm-research-2015-2026.md) | LSM research on tail latency, stalls and tuning: Monkey, SILK, vLSM and more | 2026-12-17 |

## Data structures

| Note | Subject | Updated |
|---|---|---|
| [in-memory-ordered-indexes.md](in-memory-ordered-indexes.md) | Masstree, ART, HOT, Wormhole, skip lists and tries for memtables, and Rust crates | 2026-12-26 |
| [learned-indexes.md](learned-indexes.md) | RMI, ALEX, PGM, LIPP and learned indexes in LSMs | 2026-12-17 |
| [hash-kv-designs.md](hash-kv-designs.md) | MICA, cuckoo hashing (MemC3, libcuckoo), Dash, CLHT | 2026-12-17 |
| [ssd-native-kv.md](ssd-native-kv.md) | KVell, TreeLine, KV-SSDs, ZNS, io_uring and persistent memory | 2026-12-17 |

## Consensus and replication

| Note | Subject | Updated |
|---|---|---|
| [raft-rs.md](raft-rs.md) | raft-rs, the Raft library Zeta uses; main-branch activity and open correctness issues; its measured cost | 2026-12-25 |
| [openraft.md](openraft.md) | openraft, the main Rust alternative | 2026-12-16 |
| [rust-consensus-crates.md](rust-consensus-crates.md) | The Rust field around raft-rs and openraft: noraft, OmniPaxos, Ursula, newcomers; verification findings in both big libraries | 2026-12-16 |
| [raft-implementations.md](raft-implementations.md) | etcd/raft, hashicorp/raft, Dragonboat, Ratis, NuRaft, Redpanda's and CockroachDB's Raft; what a Zeta-owned core should copy | 2026-12-16 |
| [building-our-own-consensus.md](building-our-own-consensus.md) | What writing our own replication would take, and gain; scope, verification, effort; consensus-library recommendation; what raft-rs costs, measured | 2026-12-25 |
| [chained-raft.md](chained-raft.md) | "Chained Raft": relays, delegates, pull-based and pipelined replication (PigPaxos, TiKV follower replication, MongoDB, Ratis, BW-Raft, HotStuff) | 2026-12-16 |
| [consensus-paxos-family.md](consensus-paxos-family.md) | Multi-Paxos, Flexible Paxos, Mencius, Compartmentalized Paxos, VSR | 2026-12-17 |
| [consensus-leaderless.md](consensus-leaderless.md) | EPaxos, Atlas, Tempo, Accord, Fast Paxos, CURP, Gryff | 2026-12-17 |
| [chain-replication.md](chain-replication.md) | Chain replication, CRAQ, Hermes, primary-backup | 2026-12-16 |
| [deterministic-databases.md](deterministic-databases.md) | Calvin, SLOG, Detock; ordering by agreed timestamps (Granola, Skeen) and what it would take in Zeta | 2026-12-26 |
| [quorums-and-clocks.md](quorums-and-clocks.md) | Aurora quorums, erasure-coded Raft, witnesses, leases and clocks | 2026-12-17 |

## Databases and logs

| Note | Subject | Updated |
|---|---|---|
| [tikv.md](tikv.md) | TiKV: Raftstore, Raft Engine, multi-Raft, PD, reads, flow control | 2026-12-16 |
| [foundationdb.md](foundationdb.md) | FoundationDB: unbundled transactions, simulation testing, Ratekeeper | 2026-12-21 |
| [mariadb.md](mariadb.md) | MariaDB as a benchmark baseline: its storage engines (InnoDB, MyRocks) and what a Galera commit promises | 2026-12-21 |
| [cockroachdb.md](cockroachdb.md) | CockroachDB's KV layer: leases, parallel commits, admission control | 2026-12-17 |
| [yugabytedb.md](yugabytedb.md) | YugabyteDB: DocDB, Raft per tablet, hybrid time | 2026-12-17 |
| [oceanbase.md](oceanbase.md) | OceanBase: from one Paxos group per partition to a few log streams per node, its replicated log, commit protocol and storage engine | 2026-12-26 |
| [scylladb.md](scylladb.md) | ScyllaDB above storage: shard per core, tablets, shard-aware drivers | 2026-12-17 |
| [spanner.md](spanner.md) | Spanner: TrueTime, Paxos groups, transactions | 2026-12-17 |
| [dynamodb.md](dynamodb.md) | DynamoDB: Multi-Paxos partitions, admission control, log-only replicas | 2026-12-17 |
| [etcd.md](etcd.md) | etcd: Raft, leases and its limits | 2026-12-17 |
| [olric.md](olric.md) | Olric, a distributed in-memory key-value store | stage 2 |
| [tigerbeetle.md](tigerbeetle.md) | TigerBeetle: VSR, storage-fault tolerance, the ledger data model | 2026-12-17 |
| [ledgers-on-databases.md](ledgers-on-databases.md) | Ledgers built on general-purpose databases: hot accounts, idempotency | 2026-12-17 |
| [neon.md](neon.md) | Neon: Postgres with the WAL and the pages stored apart | 2026-12-17 |
| [kafka.md](kafka.md) | Kafka: log segments, ISR, KRaft, idempotent producers | 2026-12-17 |
| [redpanda.md](redpanda.md) | Redpanda: thread per core, Raft per partition, fsync per batch | 2026-12-17 |
| [pulsar-bookkeeper.md](pulsar-bookkeeper.md) | Pulsar and BookKeeper | 2026-12-17 |
| [object-storage-logs.md](object-storage-logs.md) | WarpStream and AutoMQ: logs on object storage | 2026-12-17 |
| [duckdb.md](duckdb.md) | DuckDB: columnar storage and vectorised execution | 2026-12-17 |
| [sqlite.md](sqlite.md) | SQLite, its testing, and its replicated variants | 2026-12-17 |
| [redis-family.md](redis-family.md) | Redis, Valkey, Dragonfly and KeyDB | 2026-12-17 |
| [durability-modes.md](durability-modes.md) | Trading durability for latency through replication: Postgres, MongoDB, Kafka, Redpanda, etcd, TiKV, CockroachDB, Cassandra | 2026-12-21 |
| [multi-region.md](multi-region.md) | Zones and regions: how CockroachDB, Spanner, YugabyteDB, TiDB and FoundationDB place copies and leaders, what happens when a region fails, distances between regions | 2026-12-30 |
| [benchmark-hosting.md](benchmark-hosting.md) | Hosting for remote multi-node benchmarks: Hetzner Cloud, Better Stack Cloud, AWS EC2 | 2026-12-21 |
