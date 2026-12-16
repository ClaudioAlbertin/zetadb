# Sanakirja: what Zeta can learn from it

Research note for Zeta. Sanakirja is a Rust transactional on-disk store built on copy-on-write B-trees, written for Pijul (a version-control system). Date: 2026-12-17.

## Method and confidence

Read: the crate documentation (https://docs.rs/sanakirja/latest/sanakirja/). The Pijul Nest repository page contained only a file listing (`sanakirja`, `sanakirja-core`, `sanakirja-core-async`), and I did not read its source or any author write-up or benchmark. Everything about performance, reference counting beyond the header field and fork semantics is **[unverified]** (memory of the Pijul author's description) or **[analysis]**. Nothing was run.

## 1. Design

```
 file: root pages (N versions, 32-byte header + 4064 B user space = 510 u64 slots)
       header: version id, current root index, version count, CRC, file length,
               free-list offset, reference-count DB offset
 writer takes an exclusive lock on the OLDEST version, copies the youngest root onto it,
 readers share-lock the youngest; many roots => several concurrent snapshots
 B-tree generic over page types (BTreePage, BTreeMutPage); storage: mmap or std::alloc memory
 reference counts per page => cheap fork of whole trees (Pijul "channels")
```

Facts from the docs: readers and writers run concurrently, writers exclude each other; a reader locks the youngest committed version and keeps seeing it; a writer waits if readers still hold the oldest version; the file grows automatically; `sanakirja-core` is `no_std`; the root page has a CRC and there is a `CRCError` type.

Differences from LMDB [analysis, from the docs]: a fixed small ring of root versions replaces the reader table; a reference-count database allows a page to belong to several trees (cheap forks), which LMDB lacks; the free list and reference counts are themselves stored as B-trees in the file. Crash behaviour is not described in the documentation I read; presumably like LMDB (commit = sync, then write root) **[unverified]**.

## 2. Benchmarks

None found. The author has said it is comparable to LMDB for reads **[unverified]**. No independent measurements, and it is not in redb's comparison table. Zeta could run it as the `sanakirja` crate (Rust, MIT or Apache-2.0 **[unverified]**, no exotic toolchain) with the same settings as the LMDB note, but I do not recommend spending time.

## 3. What Zeta should take, and verdict

1. **Page reference counts for cheap snapshot forks** is the one idea unavailable elsewhere. For Zeta, an LSM already gets this for free: immutable runs are shared by file between versions, and range splits can hard-link or reference the same run (stage 3). So the idea is already in the design; no action.
2. Nothing else. It shares the single writer, synchronous commit and fixed-root checkpoint cost of LMDB and redb, has a smaller user base and little published verification, and is mmap-based (no simulator hook). **Verdict on adopting: no.** Maturity is limited (used mainly by Pijul), and a system of record should not depend on it.
