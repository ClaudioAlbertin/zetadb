# bbolt (BoltDB): what Zeta can learn from it

Research note for Zeta. bbolt is the maintained fork of Bolt, a pure-Go embedded copy-on-write B+tree inspired by LMDB, and it is etcd's storage backend. Date: 2026-12-17.

## Method and confidence

Read: the bbolt README (https://raw.githubusercontent.com/etcd-io/bbolt/main/README.md), the etcd maintenance guide (https://etcd.io/docs/v3.5/op-guide/maintenance/), etcd issue 9222 (defragmentation as a stop-the-world pause), and search summaries of bbolt PR 138 (hashmap freelist), the Alibaba Cloud and CNCF write-up on etcd at scale, and bbolt issue 401. Numbers from search summaries are **[unverified]**. The quoted 2 GiB default and 8 GiB suggested etcd quota did not appear on the page I read, so they are **[unverified]** (from memory of etcd docs). Reasoning is marked **[analysis]**. Nothing was run.

## 0. Shape

```
 etcd MVCC layer (revisions, key index in memory B-tree)
        |  every write = new revision: key "rev" -> value, history kept until compaction
        v
 +-- bbolt: one file, mmap'd, 4 KiB pages ----------------------------+
 |  meta0 | meta1 | freelist | branch/leaf pages ... (nested buckets) |
 |  1 writer / N lock-free readers; commit = write dirty pages + fsync |
 |  then write checksummed meta + fsync                                |
 +---------------------------------------------------------------------+
 etcd batches many raft entries into one bbolt transaction (batch interval 100 ms or 10 000 ops)
 compaction (delete old revisions) -> free pages inside file -> only "defrag" shrinks the file
```

## 1. Architecture

1. Same design as LMDB: copy-on-write B+tree, one writer, MVCC readers, two meta pages with checksums, two fsyncs per commit (README). Keys sorted in nested buckets.
2. **Freelist.** Pages freed are tracked in a freelist stored in the file. The original array freelist made allocation O(n) and release O(n log n); with millions of free pages a single put could take seconds after a bulk delete (PR 138, as summarised). The hashmap freelist (`FreelistMapType`) makes both near O(1); bbolt's own documentation now calls it "faster in almost all circumstances" while the array type "degrades badly" on large, fragmented files. A hashmap does not return the lowest page id, so the file shrinks less. `NoFreelistSync` skips persisting the freelist, trading faster commits for a scan at open.
3. **The file never shrinks.** The README says freed pages are reused internally and deleting data does not reduce the file. Only a rewrite (defragmentation, or `bbolt compact`) returns space. One user cut 211 GB to 29 GB with `bbolt compact` (issue 401, **[unverified]** via summary).
4. **Long read transactions and large write transactions.** README: avoid long reads (they pin pages); bulk random inserts above about 100 000 pairs in one new bucket are discouraged because pages do not split until commit; `DB.Batch()` coalesces concurrent writers into one transaction and may call a function more than once.
5. `DB.NoSync` is the one setting the README admits can corrupt the file.

## 2. What etcd learned

- **Defragmentation is a stop-the-world pause.** The maintenance guide says defragmenting a live member blocks reads and writes; issue 9222 reports about 8 s on an HDD and `Put` calls timing out. It is not replicated, so each member must be defragmented individually. Operators must schedule it. This is the same class of failure as Zeta's redb checkpoint stall (E-0037): a maintenance step that a copy-on-write tree cannot do incrementally.
- **Space limit as a safety valve.** etcd sets a backend space quota, raises a cluster-wide alarm when a member exceeds it, and goes read/delete only until compaction and defragmentation have run. The file size, not the live data size, counts, so fragmentation causes outages. Metrics separate "in use" from "total" size to expose it.
- **Compaction of history and compaction of the file are different problems**: revision compaction frees pages inside bbolt; only defrag gives them back.
- **Freelist scale**: at several GB and millions of free pages the array freelist cost seconds per write (Alibaba: 210 s versus 4 974 s for the same bulk workload, **[unverified]**). A data structure that is fine at 100 MB breaks at 8 GB.
- **etcd's workload is small by design** (a recommended maximum of about 8 GiB). It works because writes are batched into a 100 ms group, not because bbolt scales.

## 3. Benchmarks

No credible published comparison against LSMs exists on current versions. Bolt's author states that random writes can be slow, that LevelDB or RocksDB suit more than about 10 000 random writes per second, and that Bolt suits read- and scan-heavy loads (README). The Dgraph benchmark (Badger authors, 2017, **[unverified]**) reported BoltDB and LMDB far behind Badger on random writes. etcd's own numbers are workload-specific and use batching.

Zeta could benchmark it without Go bindings through `bbolt bench` (the CLI ships with the repository) in a Linux Docker container with a golang image, using `-batch-size` and `-write-mode rnd`, `-value-size 1024`, `NoSync` off for the durable case, and `NoFreelistSync` off. For a fair comparison, equal key count (1 M), 1 KiB values, and fsync at the same cadence as Zeta's flush. In practice there is little to learn that LMDB and redb do not already show, so I would not spend benchmark time on it.

## 4. What Zeta should take

1. **Treat file size, not live size, as the operational metric**: export both and alarm on the ratio. Zeta's LSM has the analogue (space amplification from obsolete runs). No format change.
2. **Never put a maintenance step that rewrites the whole state on the critical path**; the manifest rewrite and the merge as "one unbounded unit of work" (E-0044) are the same risk. Bound merge steps by key range.
3. **Check the scaling of every free-space structure at 100x the test size** (the freelist lesson). The LSM equivalents are the obsolete-file list, the manifest and the block index held in memory.

**Not to take**: the single writer with in-transaction fsync, the array freelist, a never-shrinking file, the reliance on operators running defragmentation.

## 5. Verdict on adopting outright

No. Go, so unusable as a Rust crate; the design has the same checkpoint cost as redb and LMDB; no simulator support; no WAL-less mode (it writes and syncs its own pages every commit; `NoSync` is unsafe). It is valuable only as an operational case study.
