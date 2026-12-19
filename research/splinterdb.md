# SplinterDB: what Zeta can learn from it

Research note for Zeta (a Raft-replicated KV database in Rust whose state machine is its own leveled LSM, with the Raft log as the only WAL, all I/O injected for deterministic simulation). Date: 2026-12-17.

## Method and confidence

What I read, and what I could not read:

- Abstract page and project page of Conway et al., "SplinterDB: Closing the Bandwidth Gap for NVMe Key-Value Stores", USENIX ATC 2020 (https://www.usenix.org/conference/atc20/presentation/conway).
- A machine-readable copy of the full ATC 2020 paper (NSF PAR, https://par.nsf.gov/biblio/10298735/media/xml). The numbers in sections 1 to 5 and 7 below come from it, but I read it through a summarising tool, not line by line. Treat exact figures as **[unverified]** against the PDF (https://www.cs.utexas.edu/~vijay/papers/atc20-conway.pdf) until someone re-checks them.
- Abstract and VMware summary of Conway, Farach-Colton, Johnson, "SplinterDB and Maplets: Improving the Tradeoffs in Key-Value Store Compaction Policy", SIGMOD 2023 (https://research.vmware.com/publications/splinterdb-and-maplets-improving-the-trade-offs-in-lsm-compaction-policy, https://unpaywall.org/10.1145%2F3588726). I did **not** get the full text of this paper; the maplet section rests on the abstract and secondary summaries.
- The GitHub README (https://github.com/vmware/splinterdb): license, status. The repository page does not document durability or the I/O layer.
- Bender et al., "Time To Replace Your Filter: How Maplets Simplify System Design" (arXiv 2510.05518, 2025): only metadata was readable.

**[analysis]** marks my own reasoning. No number here was measured by me; all benchmark numbers are the authors' (an academic group with a commercial lab, VMware Research) on their own hardware.

## 0. Overview

```mermaid
flowchart TD
  IN["inserts"] --> MT["memtable (concurrent B-tree, up to 24 MB), full: becomes a branch at the trunk root (a quotient filter is built for it at that moment)"]
  MT --> ROOT
  subgraph TT["trunk tree (a B-tree-like tree of trunk nodes, fanout ~8-16)"]
    ROOT["root trunk node, branches: b1 b2 b3 ... (each branch = sorted B-tree + quotient filter)"]
    ROOT --> C1["child"]
    ROOT --> C2["child"]
    ROOT --> C3["child"]
    C1 -.-> CD["each child holds its own list of branches for its key range"]
    NF["node full (branches hold ~F x memtable of active data)"] -->|"FLUSH: hand references to the branches down to the child with most pending data (pointer swing, no data copy)"| C1
    NF --> CMP["COMPACT: merge the node's branches into one new branch (background job)"]
  end
  Q["query: walk root to leaf, in each node probe branch filters newest-first, read at most the branches whose filter hits"]
```

## 1. Architecture

### 1.1 The STBε-tree
- A "size-tiered B-epsilon tree": a tree of trees. The trunk is the backbone; each trunk node holds a list of branches (B-trees of key-value pairs). Each branch has a quotient filter. Source: ATC 2020 abstract and design section.
- **Flush-then-compact.** In a B-epsilon tree, flushing a buffer to a child means rewriting data. In SplinterDB a flush only passes references to the branches to the child, so it costs almost no I/O. The merge ("compaction") is a separate step, done afterwards by background jobs for the nodes that received flushes. This is what lets the authors say that compaction is decoupled from flushing and can be parallelised and prioritised. [NSF PAR copy of ATC 2020]
- A node is full when its branches hold F times the memtable size of active data. The flush goes to the child with the most pending items. Typical fanout 8 to 16; 8 in the evaluation. [NSF PAR copy]
- Size-tiering inside each node is what lowers write amplification: each byte is rewritten about once per tree level, instead of up to fanout times per level as in leveled compaction. The price is read and space cost (section 4).

### 1.2 Filters
- Quotient filters (not Bloom filters), about 1 to 2 bytes per key, under 1% false positives at 2 bytes per key. A point query typically needs at most one I/O. Quotient filters can be merged without rehashing the keys, which is the property the 2023 maplet work exploits. [NSF PAR copy]

### 1.3 Concurrency and cache
- Memtable is a highly concurrent B-tree (maximum 24 MB). Hand-over-hand locking with pre-emptive splitting. A clock cache with per-thread hands and distributed reader-writer locks, tuned for many threads on NVMe. [NSF PAR copy]
- Evaluation ran SplinterDB with no background compaction threads: compaction work is done by the application threads in a cooperative way **[unverified]**.

### 1.4 Recovery
- Per-thread logical write-ahead logs tagged with per-leaf generation numbers, used to order replay. The paper describes this scheme but reports no crash-recovery tests, no fsync policy and no recovery time. [NSF PAR copy] **[analysis]** So the durability story is unproven in the literature, and the repository states it is "not recommended for use in production until version 1.0" (https://github.com/vmware/splinterdb).

### 1.5 SplinterDB and Maplets (SIGMOD 2023)
- Replaces filters by **maplets** (a filter that also returns a small value, here which branch/position holds the key). Quotient maplets can be merged and resized without reading the underlying data. That allows data compaction to be lazy (cheap writes) while maplet compaction is aggressive, leaving **one maplet per level**, so a lookup consults one structure per level instead of one filter per branch. Source: abstract (https://unpaywall.org/10.1145%2F3588726).
- Reported: insertion performance equal to plain SplinterDB, up to 9x better than RocksDB on inserts; queries up to 89% better than SplinterDB and 83% better than RocksDB; space overhead on update-heavy workloads 15 to 61%, versus 80 to 117% for RocksDB and up to 137% for plain SplinterDB (VMware summary). Hardware and value sizes not available to me. **[unverified]**

## 2. Benchmarks

Hardware (ATC 2020): Dell R720, 32-core 2.0 GHz Xeon, 256 GiB RAM, 960 GiB Intel Optane 905p NVMe, 4 KiB blocks. Keys 24 B; values mostly 100 B, plus runs at 1 KiB. Memory capped by cgroup to about 10% of the dataset (default 4 GiB; SplinterDB cache 3.25 GiB). Each system at its best thread count. YCSB A to F replayed from traces, plus micro-benchmarks. Compared with RocksDB, PebblesDB (given unlimited memory because of an apparent memory leak), KVell. [NSF PAR copy]

| Measure | SplinterDB vs RocksDB | Note |
|---|---|---|
| Insert throughput | 6 to 10x (abstract); intro says 6 to 28x vs RocksDB and PebblesDB | random inserts 349 k ops/s, sequential 614 k ops/s (430 k to 866 k with logging off) |
| Point queries | 2 to 2.6x | intro: 1.5 to 3x |
| YCSB load | almost 10x | |
| YCSB run (not E) | +40 to +150% | |
| YCSB E (short scans) | about 15% slower at 100 B values, about 15% faster at 1 KiB | |
| Write amplification | about 2x lower (RocksDB 4.1 at 99% sequential inserts) | I/O amplification about 7.5 at 2.0 to 2.4 M inserts/s |
| Insert latency | RocksDB at least 3x worse | read latency comparable |
| Space | about 3x blow-up for random updates (authors' own estimate) | maplets reduce this |

Flags: vendor-affiliated, single device, one memory setting; RocksDB tuning is the authors'; the numbers are for NVMe at a high thread count and a tight memory-to-data ratio, far from Zeta's 2-CPU container. The throughput gain at least partly comes from RocksDB's leveled write amplification at 100 B values; with 1 KiB values the gap narrows (KVell wins inserts there).

### How Zeta could benchmark it
- No maintained Rust binding that I found **[unverified]**; the library is C (Apache-2.0), with a Makefile build and a test/benchmark binary in the repo. Building needs clang and Linux libaio/xxhash **[unverified]**. Realistic route: a Docker image on Linux that builds SplinterDB and runs its own `driver_test`/YCSB style harness, plus a small C shim called from the bench crate.
- Fair comparison needs: sync durability matching a replicated write (or logging off, since Zeta's Raft log is the WAL), compression off, same cache size, 1 KiB values, same key count. The ATC numbers use 100 B values so they should not be quoted as Zeta-relevant.

## 3. What this means for Zeta (analysis)

Zeta's engine has one writer thread (Raft apply), a BTreeMap memtable, leveled compaction with ratio 10 and a deterministic pacing goal (SPEC §5). Zeta's cost problems, from the brief: worst write latency 44-80 ms against 40-44 ms for RocksDB, and overwrite throughput 378-412 k against 438-475 k. Write amplification of leveled compaction matters for sustained writes; Zeta is a ledger DB where reads matter as much.

## 4. What Zeta should take

1. **Make flush a pointer move and compaction a separate, schedulable job.** Zeta's L0 already works this way (flush creates a file, compaction is later). The transferable idea is the explicit split into "free structural change now, pay merge later" with the merge budgeted. Evidence: SplinterDB insert latency at least 3x lower than RocksDB (ATC 2020). Effect: already roughly in place; no new work, but keep it when leveled compaction lands. No format change.
2. **Tiering at upper levels with a leveled last level** (the idea SplinterDB shares with lazy leveling; see `lsm-research-2015-2026.md`). Evidence: write amplification about half of RocksDB (SplinterDB) and the Dostoevsky analysis. Effect: lower write amplification, more tail-latency headroom; costs read amplification and space. Effort medium; no format change (manifest already lists runs per level) but the compaction picker changes. **Prefer to benchmark before adopting** since Zeta's measured loss is on latency, not on write amplification.
3. **Merge-friendly filters (quotient filter or maplet) so that filters are built during compaction without rehashing keys.** Evidence: SIGMOD 2023 (up to 89% faster queries than SplinterDB, 15 to 61% space overhead). Effect: speculative for a leveled LSM that already has one filter per file and an in-memory index; value shows only when many runs per level exist (see item 2). Effort high; changes on-disk format (human approval). Rank low until item 2 is adopted.

## 5. What Zeta should not take
- The B-epsilon-tree trunk structure: it exists to reduce rewrites on NVMe at high thread counts; Zeta has one apply thread and small memory-to-data ratio concerns are secondary. Added complexity (trunk splits, branch lifetimes, per-leaf generation logging) is large.
- SplinterDB's logging scheme: Zeta has no WAL by design (E-0046).
- The 3x space blow-up of size tiering: unacceptable for a default system of record.

## 6. Verdict on adopting it outright

No. Performance claims are strong on NVMe for 100 B values with many threads, but: C code base with no Rust binding that I know of; "not for production" until 1.0; its own WAL and recovery scheme (we would have to disable or bypass it); no pluggable file system, clock or thread layer described, so it cannot run in the deterministic simulator (**[analysis]**, based on the README which describes an io layer only as designed for fast devices); size-tiered space blow-up; Apache-2.0 license is fine. The ideas, not the code, are what Zeta can use.
