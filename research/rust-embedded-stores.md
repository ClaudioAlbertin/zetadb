# Rust embedded stores (canopydb, Nebari, persy, jammdb, heed): what Zeta can learn from them

Research note for Zeta, a distributed key-value database in Rust whose Raft log is its only WAL. This covers the Rust embedded key-value stores not already in `research/` (redb, sanakirja, fjall, sled and LMDB/mdbx have their own notes). Date: 2026-12-17.

## Method and confidence

Read: canopydb README (https://raw.githubusercontent.com/arthurprs/canopydb/master/README.md) and BENCHMARKS.md (https://raw.githubusercontent.com/arthurprs/canopydb/master/BENCHMARKS.md); Nebari README (https://raw.githubusercontent.com/khonsulabs/nebari/main/README.md); docs.rs pages for persy (https://docs.rs/crate/persy/latest) and jammdb (https://docs.rs/crate/jammdb/latest); heed README (https://raw.githubusercontent.com/meilisearch/heed/main/README.md); Meilisearch's post on patching LMDB (https://www.meilisearch.com/blog/3xfaster-vector-store) and its storage docs (https://www.meilisearch.com/docs/resources/internals/storage). Pages were summarised by a small model, so exact figures should be re-checked. canopydb's design document returned 404, so its internals below come from the README only. Memory items **[unverified]**, reasoning **[analysis]**. Nothing was run.

## 0. Overview

```
 crate      model                                      WAL?              status (as read)
 canopydb   MVCC B+tree, optimistic concurrent writers  optional WAL +    0.1.0 Oct 2024,
            SSI or SI, checkpoints, 1 bg thread/db      periodic ckpt     "do not trust with prod data"
 Nebari     append-only (CoW) B-tree, TreeFile +        txn log file      alpha; format stable, bugs
            Roots with a transaction log                                  possible; sync only
 persy      transactional segments, 2-phase commit,     journal           1.8.1 (2026-06-30), active
            "prepare"/"commit" API
 jammdb     Rust port of bbolt: mmap B+tree, one        none (CoW)        0.11.0 (Nov 2023), quiet
            writer, MVCC readers
 heed       typed safe wrapper over LMDB                none (CoW)        active (Meilisearch)
```

## 1. canopydb

1. **Concurrency**: MVCC with serializable snapshot isolation or plain snapshot isolation. Unlike LMDB and redb it allows **several write transactions concurrently under optimistic concurrency control**, with a conflict error at commit that the caller retries (README).
2. **Layout**: B+tree with prefix and suffix truncation; optional transparent compression of large values; multiple keyspaces per database; several databases can share one WAL and one page cache and commit atomically together through `group_commit` (README).
3. **Durability**: an **optional WAL** makes durable commits cheaper than redb's copy-on-write commits (it appends a log record instead of flushing dirty pages); an asynchronous mode fsyncs the WAL in the background (for example every 500 ms) for throughput. Periodic consistent **checkpoints** bound recovery time. One background thread per database does WAL fsyncs and checkpointing (README). This is exactly the structure Zeta needed when redb failed (E-0037: the durable commit had to write all dirty pages under the write lock): **canopydb separates the checkpoint from the commit**. **[analysis]**
4. **Weak spots**: the README calls it early stage with format breaks possible and says not to trust it with production data; it recommends fjall or RocksDB for write-heavy random workloads. One release in the 14 months before this note (0.1.0 on docs.rs; **[unverified]** whether later tags exist).
5. **License** MIT. Pure Rust.

## 2. Nebari (BonsaiDb's storage)

1. An append-only B-tree in the style of CouchDB's couchstore: a `TreeFile` never overwrites; `Roots` groups several tree files with a transaction log for multi-tree transactions. Readers see only fully flushed data; a torn write at the tail is truncated at open; headers carry transaction ids that are cross-checked against the log, scanning backwards to the last good transaction (README).
2. Isolation is coarse: a tree is accessed exclusively in a transaction, so conflicting transactions on one tree run serially. Compaction is an application-scheduled rewrite that does not block the file but costs I/O. It is **synchronous and blocks the thread** on filesystem access (README).
3. A `Vault` trait transforms each chunk (encryption, compression).
4. No benchmark numbers on the page; a `benchmarks` folder exists in the repository (not read). Maturity: alpha. 
5. Lesson: same trade-offs as ForestDB's append-only B-tree (see `forestdb.md`): simple recovery, path rewrite per update, whole-file compaction. Nothing new for Zeta.

## 3. persy

Transactional storage with explicit two-phase commit (`prepare` then `commit`), designed for embedding where the host application coordinates several resources **[partly verified from the docs.rs example; internals unverified]**. Version 1.8.1 (2026-06-30), 1.8.0 nine days earlier, documentation coverage about 20%, dependencies crc, fs2, unsigned-varint (docs.rs). Licence not shown on that page (I believe MIT/Apache **[unverified]**). The prepare/commit split is mildly interesting for Zeta's transactions across ranges (a participant-side prepare record), but Zeta's consensus layer already provides that. No published benchmarks found.

## 4. jammdb

A Rust port of bbolt (see `bbolt.md`): single-level B+tree in a memory-mapped file, one writer, many lock-free readers, serializable transactions. 0.11.0, 2023-11-04, MSRV 1.63, MIT or Apache 2.0 (docs.rs). Quiet since 2023. No benchmarks found. It inherits bbolt's two known costs (two fsyncs per commit **[unverified]**, free-list growth, and mmap remapping that blocks readers). Nothing to add beyond `bbolt.md`.

## 5. heed and Meilisearch's experience with LMDB

1. heed is a typed, lifetime-checked wrapper over LMDB (MIT; links LMDB, OpenLDAP licence, statically by default). A second crate, `heed3`, builds against LMDB's `mdb.master3` branch, which has encryption at rest (README). It adds no engine behaviour, so its performance is LMDB's (see `lmdb-mdbx.md`). Opening an environment is `unsafe` because mmap'ing a file another process may change cannot be proven safe.
2. **Meilisearch at scale (their documentation and blog):**
   - Single writer: indexing cannot merge in parallel inside the one write transaction; for vector stores they write parallel work into separate files and merge afterwards.
   - Map size: each index has a map size ceiling; older versions failed a batch when the map filled, newer versions resize. The total (number of indexes times map size) must stay under the 128 TiB address space limit. Deleted space is reused inside the file but not returned to the OS, and the final size cannot be predicted (docs).
   - Page cache pollution: scanning the whole vector store to collect item ids "polluted the cache"; loading only needed pages cut one step from about 559 s to 2-3 s, and overall indexing of the vector store was about 3x faster (6 to 20 embeddings per second on a store of nearly 19 M 1024-dimension quantized vectors; page fetches on AWS EBS about 1 ms each). The patch also lets a suspended parent write transaction have nested read-only children across threads, in production since 10 December 2025 (blog; vendor, one workload).
   - Differential indexing (updating bitmaps rather than rewriting) cut the operation count into LMDB, which helps because LMDB's cost per write is high on large pages.
3. Lessons for Zeta: (a) mmap-based stores make memory use opaque to the container limit (page cache counts against cgroup memory) and make tail latency depend on the OS (page faults on a read are blocking); (b) a single write lock turns bulk work into serial work; (c) the fixed map size is a configuration knob, in conflict with the zero-config goal. These match the reasons recorded for leaving redb and for not using LMDB.

## 6. Others found

- **lkv** (docs.rs/crate/lkv): a read-optimised hash-table store; its README, run by its own author on an Apple M2 (24 GB), shows 100 k bulk writes in about 57 ms for LMDB via heed against about 169 ms for redb and about 168 ms for fjall (https://docs.rs/crate/lkv/0.2.1). Self-reported, tiny, unrepresentative of durable commits.
- **emdb**: another young Rust store with a self-run BENCH.md (Windows 11, NVMe) claiming to beat redb on bulk load and individual writes (https://docs.rs/crate/emdb/0.9.5/source/docs/BENCH.md). Treat as unvetted: not read in depth.
- Conclusion: the 2022-2026 landscape of Rust embedded benchmarks is mostly self-reported with different hardware and durability settings; there is no neutral cross-engine study. **[analysis]**

## 7. Benchmarks

The only multi-engine table I could read for canopydb is its own BENCHMARKS.md. Conditions: redb's benchmark suite with slight changes, workload fits in memory, all commits synchronous, 4 GB page cache where applicable, Intel i9-12900H, 32 GB RAM, Linux, turbo disabled, RocksDB in optimistic-transaction mode, sled without transactions. Author-run (canopydb's author), so vendor-class.

Selected rows (milliseconds unless noted; the benchmark's number of keys and key/value sizes are those of redb's `lmdb_benchmark` and are not stated on the page):

| test | redb | LMDB | canopydb | RocksDB | sled | sanakirja |
|---|---|---|---|---|---|---|
| bulk load | 3499 | 1466 | 2858 | 6597 | 7159 | 1544 |
| individual writes | 553 | 879 | **404** | 781 | 1124 | 916 |
| batch writes | 2055 | 905 | 555 | 506 | 1073 | 1411 |
| random reads | 1293 | 859 | 995 | 3397 | 2118 | 1273 |
| random range reads | 1756 | 635 | 1088 | 3070 | 3497 | 827 |
| random reads, 32 threads | 349 | 156 | 234 | 616 | 428 | 12254 |
| removals | 2444 | 1029 | 2279 | 3382 | 3219 | 1457 |
| size before compaction (MiB) | 771 | 583 | 670 | 385 | 462 | 4096 |
| bulk load, 2 MB values | 18050 | 9001 | 19369 | 25578 | 42775 | n/a |

Reading: canopydb is the fastest here at individual synchronous writes (404 ms vs 553 for redb, 879 for LMDB), second to LMDB on reads, and in between on bulk load. RocksDB is the slowest on reads here because the harness uses its optimistic transaction DB and a small data set. These are **single-thread synchronous-commit microbenchmarks that fit in memory**, so they say nothing about compaction stalls or tail latency and cannot be compared with Zeta's 1 M x 1 KiB measurements. The rust-storage-bench part of the same file (Fjall author's harness, 512 MB cache, Zipfian) contains only charts.

**How Zeta could benchmark them**: canopydb, jammdb, persy and heed are crates that build with a stable Rust toolchain; heed needs a C compiler for LMDB. The cleanest way is to implement Zeta's engine trait for canopydb (and heed for LMDB), run Zeta's existing engine benchmark (1 M keys, 1 KiB, overwrite, get on 4 threads, scans, worst write latency), with the Raft log standing in for the WAL: canopydb in its non-durable mode with a periodic checkpoint, LMDB with `MDB_NOSYNC` and explicit sync every 64 MiB of applied data, compression off, a cache sized the same as Zeta's block cache. Cost: about a day per adapter. Worth doing for canopydb only, because it is the only one with the checkpoint-separated-from-commit shape.

## 8. What Zeta should take

1. **Separate the checkpoint from the apply path, and run it as a bounded, incremental background task (canopydb's structure).** This is the lesson that redb's failure and canopydb's design agree on. Zeta's LSM already does this (flush runs in the background), so the action is a check: confirm no foreground path blocks on a flush or manifest rewrite longer than the latency gate, in particular the manifest "rewritten whole on each change", which grows with file count. Effort S to verify; no format change.
2. **Optimistic concurrent writers with commit-time conflict check (canopydb)**: not needed, because Raft serialises the apply of each range. Skip.
3. **Prefix and suffix truncation of separator keys in the block index (canopydb, redb 4.3)**: smaller resident index, effort S, no on-disk change if it only affects the in-memory index; if block index lives in the file it is a format change (human-gated).
4. **Cgroup-aware memory accounting.** Meilisearch's trouble with page-cache and map size is a warning that anything mmap-based hides memory. Zeta's explicit block cache is the right design; keep it.

## 9. What Zeta should not take

mmap and CoW B-trees (jammdb, heed/LMDB, Nebari's whole-file compaction), a library-owned background thread (canopydb) without an injectable executor, a second WAL (canopydb's own WAL duplicates the Raft log), optimistic multi-writer transactions, and any one-release alpha crate as a system of record.

## 10. Verdict on adopting outright

- **canopydb**: promising structure (WAL optional, checkpoints, concurrent writers, key compression) and the only one in this group that suggests a candidate, but 0.1.0 with a "do not use in production" warning, a single maintainer, a background thread and `std::fs` calls that cannot be put under Zeta's simulator without forking, and a B+tree whose random-write behaviour is below LSM at larger-than-memory scale (the README itself says so). **Not now.** Revisit if it reaches 1.0 with a pluggable I/O layer; until then it is a source of ideas.
- **heed/LMDB, jammdb, Nebari, persy**: no. LMDB-family and bbolt-family are covered in their notes; Nebari and persy are small, synchronous, and not designed for a deterministic simulator or for 1 KiB-at-hundreds-of-thousands-ops/s workloads.
