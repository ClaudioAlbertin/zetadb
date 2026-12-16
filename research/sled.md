# sled (and marble, komora): what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (Multi-Raft, the fsynced Raft log as the only WAL, its own LSM engine, everything under a deterministic simulator). Date: 2026-12-17.

## Method and confidence

I read the sled README (https://github.com/spacejam/sled), the sled 1.0.0-alpha.117 `ARCHITECTURE.md` (https://docs.rs/crate/sled/1.0.0-alpha.117/source/ARCHITECTURE.md), the marble README and docs.rs page (https://github.com/komora-io/marble, https://docs.rs/crate/marble/latest), the komora-io organisation page, sled's performance-guide page (https://sled.rs/perf.html, which turned out to be a general guide), and fjall's 3.0 post for a third-party remark about sled's fsync behaviour. I could **not** find primary sources for what went wrong with the first design (0.34): the README gives only warnings, and I did not find a postmortem by the author. Everything about the old pagecache's failure modes is therefore marked **[unverified]** or **[analysis]**. No numbers for sled were produced by anyone I could cite except two: the README's "over a billion operations in under a minute" (95% reads, 16 cores, small data set; the README itself says to measure your own workload) and fjall's statement that it excluded sled from several tests because it does not reliably fsync. Fetched pages were summarised by a small model; recheck numbers.

## 0. Shape of the two designs

```
 sled 0.34 (the released line)                 sled 1.0 alpha (main branch rewrite)
 --------------------------------------        ----------------------------------------------
 lock-free tree                                 lock-free B+ index of leaf low keys
   over lock-free page cache (pages =             (concurrent-map crate)
   base + chain of delta fragments,              leaf = up to LEAF_FANOUT (1024) keys,
   Bw-tree-like)                                  RwLock per leaf, zstd-compressed on flush
     over lock-free log (segments,               heap = slab files, size classes ~20% apart
   segment cleaning / GC)                          (marble-like), free slots reclaimed by EBR
 "no fsync guarantee" caveats                    flush epoch = atomic batch:
                                                   write leaves -> fsync heap -> append (low_key,slot)
                                                   metadata batch -> fsync metadata log
                                                 "There is no traditional WAL. There is no LSM."
```

## 1. The first design and what went wrong

What the README says (https://github.com/spacejam/sled): the design is "a lock-free tree on top of a lock-free pagecache on top of a lock-free log"; the page cache scatters partial page fragments across the log and gathers them on read; the project calls itself beta and warns that it "sometimes uses too much space", that the on-disk format will change before 1.0 and needs manual migration through export, and recommends SQLite for reliability, RocksDB for storage price-performance and LMDB for read-mostly multi-process. The README is "out of sync with the main branch which contains a large in-progress rewrite". The rewrite's stated goals are lower space amplification and lower write amplification (garbage-collection overhead) of the storage subsystem, via marble, and a node memory layout that reduces fragmentation and serialisation cost.

Why it struggled **[analysis, from the README's own warnings plus general log-structured page store knowledge; I found no postmortem]**:
- **Fragment chains and whole-page rewrites** make reads gather several fragments and force consolidation; log segments are then cleaned by copying live pages, so GC cost scales with the live fraction of old segments: the two metrics the rewrite targets.
- **Lock-free everything on three levels** (epochs, CAS on page tables, concurrent log reservation) is very hard to make correct; sled's long run of data-loss and corruption bug reports is a widely known pattern **[unverified]**.
- **Durability semantics were soft**: default flush interval, not-reliably-fsync behaviour (fjall's remark), and a format that changed under users. For a system of record this alone disqualifies it.
- **Memory**: a cache whose accounting did not match real allocation, a known complaint **[unverified]**.
- The project stayed pre-1.0 for years; the last stable crate is 0.34.7 **[unverified: release date, around 2021]**; the rewrite lives in `1.0.0-alpha.*` (at least alpha.117 on docs.rs).

## 2. The rewrite: leaves, heap, flush epochs

From ARCHITECTURE.md (alpha.117):

- **Index**: a lock-free B+ tree (the `concurrent-map` crate) keyed by each leaf's lowest key. Leaves are held in memory under a per-leaf `RwLock` (no full RCU on updates, "significantly lower memory pressure" than 0.34). A leaf not in cache costs at most one disk read. Eviction: scan-resistant LRU (`cache-advisor`), 20% of the cache reserved for leaves touched at most once (`entry_cache_percent`).
- **Heap**: files divided into slab slots. A dirty leaf is serialised and zstd-compressed, and written to the **smallest slot that fits**; slot sizes grow about 20% per class, "lower fragmentation than fixed or power-of-two page heaps". Freed slots return to their class only after epoch-based reclamation says nobody can still read them.
- **Flush epochs**: each `flush` advances the epoch; dirty leaves belong to the current epoch and epochs commit in order as atomic batches. A flush: serialise and compress in parallel (rayon), choose slots, write, fsync the heap files (and the directory if they grew), append a metadata batch of `(low_key, slot)` tuples, fsync the metadata log (and its directory), then mark replaced slots for reuse. Metadata is periodically merged into a snapshot file. `Db::apply_batch` is atomic across crashes. A background thread flushes periodically.
- **Recovery**: read the metadata snapshot plus log, rebuild the index from low keys and locations, treat gaps as free slots, discard an incomplete batch.
- **Tradeoffs the author states**: `LEAF_FANOUT` is fixed after first write; large fanout shrinks the index and improves compression but makes each leaf read and rewrite more expensive; small fanout moves toward index-plus-log and costs space and write performance. Objects are written randomly before the metadata commit, "relying on SSD FTLs". Durability is only after a flush. Leaf contention on hot leaves is expected to decrease as the database grows.

Marble (https://github.com/komora-io/marble, docs.rs 16.0.x): a garbage-collecting on-disk object store; keys are non-zero `u64` object ids, values are blobs. `write_batch` is atomic and creates at least one new file; `maintenance()` rewrites live objects out of fragmented files, **generationally** (a `partition_function(id, size)` groups rewritten objects by expected lifetime); marble spawns **no threads and never runs maintenance by itself**, so the caller schedules it; `stats()` reports live percentage and file count to decide when. It is described as "the heap you flush your write-ahead logs into periodically", and as sled's future storage engine. Last repository update November 2025; the komora-io organisation (marble, art, concurrent-map, ebr, tiny-lsm, inline-array) shows activity through April 2026 in `inline-array`.

## 3. Status

- sled: README says beta; stable 0.34.x; 1.0 alpha on main; MSRV 1.62 in the README; ~9.2k stars, last visible commit counts 4,537. License MIT or Apache-2.0. Not production material by the author's own warnings.
- marble: crate 16.0.x, 422 stars, no GitHub releases listed; Apache-2.0 or MIT.
- komora: an organisation, not a product ("declassified industrial stateful system components").

## 4. Benchmarks

- README claim: more than a billion operations in under a minute, 95% reads, 5% writes, 16 cores, small data set. Vendor; no durability setting stated; the README says to measure your own workload.
- fjall's 3.0 benchmarks (Ryzen 9950X3D, 8 GB RAM cap, ext4 on an NVMe SSD) included sled but excluded it from several tests "because it does not reliably fsync" (https://fjall-rs.github.io/post/fjall-3/).
- Nothing for marble.
- **How Zeta could test it**: `sled` 0.34.7 or `1.0.0-alpha.*` and `marble` are pure Rust crates, no C toolchain; license MIT/Apache-2.0. For a fair comparison, call `flush()` per batch (not per-write fsync), no compression (sled's zstd compression is an option in 1.0), same 64 MiB / 256 MiB budgets. Given its status it is not worth adding to the standing harness. Nothing in marble can be benchmarked without a caller-supplied index, since it is only the object store.

## 5. Ideas that suit a deterministic simulator

- **No threads, no maintenance of its own** (marble): the caller decides when to garbage-collect. That is exactly the shape the simulator needs (R-EXEC-3) and the same philosophy as TigerBeetle's caller-driven compaction. Also `stats()` as input to the policy.
- **Flush epoch as an atomic batch with a single commit point** (metadata append): same shape as Zeta's "install new runs and tag in one manifest change".
- **Generational rewriting of fragmented files**, grouping by lifetime: a good alternative for the *blob/large value* path and for Zeta's own compaction output placement.
- Not simulator-friendly: rayon-parallel serialisation, epoch-based reclamation and lock-free structures (real threads); `std::fs` directly; background flush thread.

## 6. What Zeta should take (ranked)

1. **Caller-driven garbage collection with a `stats()` policy input** (marble). It confirms the paced-compaction direction (tigerbeetle-lsm.md). Effort low (an interface convention). No format change.
2. **Size-class slab slots, ~20% apart, for any future out-of-line value or blob store**: lower fragmentation than power-of-two. Effect: space for large values; effort medium; format change if adopted (new file type): approval needed. Only relevant if Zeta adds key-value separation, which nothing measured supports yet.
3. **Generational grouping by lifetime when rewriting** (`partition_function`): put data with similar death times together to cut GC copying. Applies to Zeta's compaction output by level/age; effect: write amplification; effort low-medium. No format change.
4. **Warning, not a feature**: leaf-granular in-place rewrite (a 1024-entry leaf per dirty key) is write-amplified for 1 KiB values; a page-store hybrid is a bad fit for a write-heavy ledger.

## 7. What Zeta should not take

- The Bw-tree-style lock-free page cache and any lock-free reclamation scheme: wrong for a simulator and the source of sled's history.
- The "no WAL, no LSM" leaf store as the engine: random leaf writes, space and write amplification worse than an LSM for small updates, no MVCC (sled has no multi-version storage; Zeta needs timestamps R-STOR-4).
- Reliance on the FTL for random writes.

## 8. Verdict on adopting it outright

No. Pre-1.0 and alpha, soft durability history, no MVCC, real threads and `std::fs` throughout, an unstable on-disk format, and the engine's own flush epoch would duplicate the Raft log's role. Its value is two design ideas (caller-driven GC; slab heap with generational rewrite) and a cautionary tale about lock-free complexity.

## 9. Open questions

- Read the sled issue tracker and the author's talks for the actual failure analysis of 0.34 (space blowup numbers, write amplification) before quoting any claim about "what went wrong"; this note does not have one.
- Check whether marble's file format would suit a Zeta blob store; compare to fjall's value-log (fjall.md).

## 10. Sources

- https://github.com/spacejam/sled, https://sled.rs/perf.html
- https://docs.rs/crate/sled/1.0.0-alpha.117/source/ARCHITECTURE.md
- https://github.com/komora-io/marble, https://docs.rs/crate/marble/latest, https://github.com/komora-io
- https://fjall-rs.github.io/post/fjall-3/ (benchmark remark)
