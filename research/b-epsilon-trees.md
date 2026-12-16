# B-epsilon trees in practice (TokuDB, PerconaFT, BetrFS): what Zeta can learn from them

Research note for Zeta (Raft-replicated KV database in Rust with its own leveled LSM, no engine WAL). Date: 2026-12-17.

## Method and confidence

I read: the abstract page of Bender et al., "An Introduction to Be-trees and Write-Optimization", ;login: Oct 2015 (https://www.usenix.org/publications/login/oct15/bender); Percona's blog posts on the future of TokuDB/PerconaFT (https://www.percona.com/blog/future-tokudb-percona/) and TokuDB deprecation (https://www.percona.com/blog/tokudb-support-changes-and-future-removal-from-percona-server-for-mysql-8-0/); search summaries of the MariaDB removal. The BetrFS (FAST 2015, https://www.cs.unc.edu/~porter/pubs/fast15-final.pdf) and ;login: full texts could not be decoded by my tools, so structure and cost formulas below are from memory and marked **[unverified]**. There are no new benchmark numbers in this note that I verified. Reasoning is **[analysis]**.

## 0. Shape

```
 Be-tree node (large, ~4 MiB in TokuDB [unverified])
 +------------------------------------------+
 | pivots (B^e children)  | message buffer  |   buffer holds pending inserts/deletes/upserts
 +------------------------------------------+
        |  buffer full: flush the messages down to the child that gets the most
        v
 child node ... leaf: sorted basement nodes holding the actual key-value pairs
 query: walk root->leaf, apply any pending messages for the key on the way
```

## 1. Architecture

1. **Messages, not in-place updates.** An insert, delete (tombstone) or "upsert" (read-modify-write described as a function) is a message put in the root buffer. When a buffer fills, its messages move to a child, batched. Source: ;login: abstract confirms tombstone messages and the write-optimised claim.
2. **Cost trade (theory)** **[unverified]**: with node size B and fanout B^e, inserts cost O(log_B N / (e B^(1-e))) block transfers amortised and point queries O(log_B N / e). Setting e = 1 gives a B-tree; e = 1/2 gives much cheaper inserts for about 2x slower queries. LSM-trees sit on the same tradeoff curve; the ;login: article's stated purpose is to compare the two.
3. **Large nodes, compression.** TokuDB used big nodes with compression and cache-oblivious layout; its main selling points were insert speed and compression ratio on rotating disks and early SSDs. **[unverified]**
4. **Upserts and range deletes.** BetrFS built a file system on it; the key trick was upserts (blind writes that do not require a read) and range-message operations. Writes to files and renames became message appends. **[unverified]**
5. **Concurrency design.** TokuDB's locking was pessimistic. Percona cited that as a poor fit for MongoDB's optimistic-concurrency design (see 2).

## 2. Why it did not win commercially

Evidence from Percona (primary):
- PerconaFT (the engine as ported to MongoDB) was deprecated for MongoDB 3.2 and removed in 3.4. Reasons they gave: few users; MongoRocks (RocksDB) was the better choice and was proven in production at Parse; MongoDB's internal design fit RocksDB better than Fractal Trees. Source: https://www.percona.com/blog/future-tokudb-percona/
- TokuDB for MySQL was deprecated in Percona Server 8.0 (GA December 2018) in favour of MyRocks, "similar benefits for the majority of workloads", and unsupported from 8.0.28 (May 2022). MariaDB disabled it in 10.5 and removed it in 10.6. A MariaDB ticket reports Percona said they had neither knowledge nor resources to take it over. Source: https://www.percona.com/blog/tokudb-support-changes-and-future-removal-from-percona-server-for-mysql-8-0/ and search results from MariaDB Jira.

**[analysis]** The pattern is organisational and economic more than algorithmic: a small vendor (Tokutek) engine with a closed ecosystem against RocksDB with Meta's backing; the advantage over leveled LSM was largest on rotating disks and shrank on NVMe; compression and write-reduction gains were matched by MyRocks. Nothing I found says the data structure itself is broken. But the deprecation of both ports within a few years is a strong signal for **maintenance risk** of rare structures.

## 3. Benchmarks

No numbers verified. The BetrFS paper compares a Be-tree-backed file system to ext4, btrfs, XFS, ZFS and NILFS2; its headline is large speedups on small random writes and metadata operations, with sequential-read parity needing later work (BetrFS 0.2 etc.) **[unverified]**. Vendor TokuDB claims of 10x to 50x inserts against InnoDB on rotating disk are old and not relevant to NVMe.

How Zeta could benchmark: there is no maintained Rust Be-tree KV crate I know of **[unverified]**. PerconaFT is archived C++ (https://github.com/percona/PerconaFT) and builds only with old toolchains. Not worth the effort. For a realistic Be-tree-like point, SplinterDB (see `splinterdb.md`) is the only living representative.

## 4. What Zeta should take

1. **Upsert / blind update messages as a first-class write type.** Evidence: BetrFS depends on them; in an LSM the equivalent is a merge operand. Effect: Zeta KV puts are already blind; the relevant case is counters and ledger-like read-modify-write, which in Zeta go through transactions anyway. Defer; changes wire protocol and on-disk format if added (approval needed).
2. **The lesson on lifecycle: do not carry a rare data structure alone.** Low effort, high value; it is a reason to keep the engine simple and well understood.

## 5. What Zeta should not take

- A Be-tree engine. Reasons: write amplification in a Be-tree is lower than a B-tree but a good tiered/leveled LSM achieves a similar trade; the Be-tree needs large pages with in-place node rewrites (random I/O and copy-on-write complexity); read latency requires applying buffered messages along the path, which hurts the tail; the one living lineage (SplinterDB) has deviated to size-tiered flush-then-compact precisely because plain buffer flushing rewrites too much. No Rust implementation exists to adopt, and one cannot be argued to beat Zeta's measured engine.

## 6. Verdict on adopting outright

No candidate exists: PerconaFT is archived, C++, tied to old toolchains, uses its own logging and cannot run under a deterministic simulator.
