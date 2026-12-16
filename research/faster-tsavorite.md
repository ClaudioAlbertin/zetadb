# FASTER and Tsavorite (Garnet): what Zeta can learn from them

Research note for Zeta, a Raft-replicated distributed key-value database in Rust whose state machine is its own LSM, with the Raft log as the only WAL. Date: 2026-12-17.

## Method and confidence

What I read, in full text: the FASTER paper (Chandramouli et al., SIGMOD 2018, https://www.microsoft.com/en-us/research/uploads/prod/2018/03/faster-sigmod18.pdf, cited as FASTER18), and the Garnet paper (Chandramouli et al., PVLDB 19(2), 2025, https://www.vldb.org/pvldb/vol19/p224-chandramouli.pdf, cited as Garnet25), which describes Tsavorite in detail. I also read the Garnet benchmark page (https://microsoft.github.io/garnet/docs/benchmarking/results-resp-bench), the Tsavorite revivification page (https://microsoft.github.io/garnet/docs/dev/tsavorite/reviv) and the FASTER basics page (https://microsoft.github.io/FASTER/docs/fasterkv-basics/). I extracted the PDFs with a small script, so a few number ranges in Garnet25 lost their decimal points; I quote only numbers whose reading is unambiguous and mark the rest. The CPR paper itself ("Concurrent Prefix Recovery", SIGMOD 2019) I did not read; what I say about it comes from Garnet25 section 5.1. Marks: **[unverified]** is memory or secondary summary; **[analysis]** is my reasoning. Nothing here was measured by me. All throughput figures are from the authors (Microsoft Research), not independent.

Zeta today, for orientation: Multi-Raft, one fsynced Raft log per node, lease reads, hash-partitioned keys; own LSM (BTreeMap memtable with versions, 4 KiB blocks, in-memory block index and bloom filter, leveled compaction), engine durability tagged by the applied Raft index, everything behind injected I/O, time and threads.

## 0. Overview

```
 client sessions (RESP, FIFO, one thread per network batch; no thread hand-off)
        |
        v   narrow waist: Read / Upsert / Modify(RMW) / Delete / Scan   (RUMDS)
 +--------------------------- Tsavorite store (one per node, shared by all threads) -----------+
 |                                                                                             |
 |  hash index: 2^k buckets x 64 B = 7 entries x 8 B  (tag | 48-bit log address) + overflow   |
 |        |  entry points at newest record of its hash chain (chain = prev-address links)      |
 |        v                                                                                    |
 |  record log, logical 48-bit addresses, one address space for memory and disk                |
 |                                                                                             |
 |   disk (append-only, IDevice)   |  in-memory circular buffer of pages                       |
 |  <--- older ---                 |  stable/on-disk | read-only | fuzzy | MUTABLE (tail)      |
 |   BeginAddress    HeadAddress --+-- ReadOnlyAddress/SafeReadOnly ---------- TailAddress     |
 |                  (evict below)        in-place update allowed only in the mutable region   |
 |                                                                                             |
 |  read cache (optional second small log between index and main log)                          |
 +---------------------------------------------------------------------------------------------+
        |                                    |
  epoch protection (EPSM state machine)   checkpoint (CPR, version v -> v+1) and DOL
  drives: table resize, page flush/evict,  = deterministic operation log of RUMDS inputs
  checkpoints, slot migration              (this is Garnet's WAL; optional)
```

The stand-out design points: a cache-line-sized latch-free hash index, a log that is both the data store and the cache (in-place update only in the newest region, copy-on-write below it), and epoch protection used as the single mechanism for all rare global events.

## 1. Hash index

- Power-of-two array of 64-byte buckets. Each holds seven 8-byte entries; the eighth word is a 16-bit bucket lock plus a 48-bit pointer to an overflow bucket. An entry is a tag (C bits of the key hash, beyond the bits that picked the bucket) plus a 48-bit log address. Each (bucket, tag) pair has at most one entry, installed with a two-phase latch-free protocol. Source: Garnet25 section 4.4; FASTER18 section 3 (original tentative-bit protocol).
- The entry points at the newest record whose hash falls in that bucket and tag. Records carry a previous-address field, so colliding keys form a reverse-linked chain through the log. A lookup walks the chain comparing full keys. Source: Garnet25 4.4-4.5.
- Sizing: FASTER18 sized the index at #keys/2 entries by default, and at #keys/8 buckets (about one entry per key) in the larger-than-memory runs, so roughly 8-9 bytes of index per key. Shrinking the tag to 1 bit cost under 14% throughput, to 4 bits under 5%, so the tag is not a precious resource. Source: FASTER18 7.1, 7.2.2, 7.3.
- Resize is an epoch state machine: allocate the new table, a barrier phase, threads rehash buckets cooperatively, free the old table. Source: Garnet25 4.4.
- **Ordering:** none. The index is a hash of the key. There is no way to iterate keys in order. See section 7.

## 2. HybridLog

- One logical address space (48 bits) over a disk part (append-only, sequential tail writes, random reads) and a memory part (a circular buffer of fixed-size pages). Source: Garnet25 4.4.
- Regions, from tail to head: a **mutable** region where records are updated in place; a **fuzzy** region between a safe read-only offset and the read-only offset (updates there go to a new record or a delta, to avoid the lost-update anomaly while threads' epochs differ); a **read-only** in-memory region (updates copy to the tail, a read-copy-update); then the **on-disk** part. FASTER18 section 6. A 90:10 split between mutable and read-only worked well; the read-only region acts as a second-chance FIFO, which approximates LRU with no per-record statistics. Source: FASTER18 6.4.
- In the mutable-region experiment, with uniform keys and 56 threads, no more than about 3% of RMWs landed in the fuzzy region, under 1% at a fixed 0.8 factor. Threads refresh their epoch every 256 operations. Source: FASTER18 7.4.3.
- A larger mutable region raises throughput and slows log growth; under Zipf the shaping effect makes this hold even at small factors. Source: FASTER18 7.4.2.
- Records: key and value inline in the page for the string store (8-byte header, then key and value; the paper's example is 24 bytes for an 8-byte key and value). Objects live on the heap and the log holds pointers (the "object store"). Source: FASTER18 7.4.2, Garnet25 4.4. Header size and layout details: **[unverified]**, from memory.
- Space reclamation: **revivification** reuses tombstoned or superseded in-memory records through size-binned free lists (packed address+size in one atomic word, bins in power-of-two sizes); on-disk garbage is collected by **log compaction**, which copies live records from the oldest pages to the tail. Expiration-based GC was assumed in the FASTER18 benchmarks, so the cost of disk compaction is not in its numbers. Source: Garnet25 4.7, the revivification page, FASTER18 7.1.
- Large values: a value that cannot be updated in place (it grew) forces a new record at the tail; the old one becomes garbage. Hence the "filler" word that lets a record shrink and grow within its allocation.

## 3. Epoch protection

- A global epoch counter; every thread enters the current epoch before an operation and leaves it after. A "trigger action" can be registered to run once an epoch is safe, that is, once all threads have moved past it. All rare global changes (page flush and eviction, hash resize, checkpoint phases, hash-slot migration) are phases of one **epoch-protected state machine** (EPSM). Source: Garnet25 3.3, FASTER18 section 2.
- Why it matters: hot-path operations take no lock for these events and need no coordination except reading the current phase. Under the deterministic simulator the same structure is natural, since "a thread has reached a safe point" is a testable event. **[analysis]**

## 4. Durability: checkpoints (CPR) and the operation log

Two mechanisms, either or both, selectable.

- **Checkpoints with CPR.** CPR moves the database from version v to v+1 without stopping threads; the checkpoint is a prefix-consistent snapshot, so for every client session the recovered state includes a prefix of that session's operations (the paper's "monotonicity" property: if r2 is visible then so is the earlier r1). Mechanically in Tsavorite, v+1 threads are forbidden to update unflushed v records in place (they copy), while the v records are flushed. Source: Garnet25 5.1, FASTER18 6.5. Two checkpoint styles exist in FASTER: **fold-over** (flush the log, make it read-only, record the address) and **snapshot** (write the in-memory data to a separate file and keep updating the mutable region). Source: FASTER basics page.
- **Cross-store consistency.** Garnet registers its string store and object store against one state machine, which holds the database version, so both move from v to v+1 atomically. Multi-key transactions pick their version after acquiring locks (strict 2PL), which avoids a drain stall. Source: Garnet25 5.1, 4.6.
- **Checkpoint speed.** Garnet saved a 256 M-key dataset (12-byte keys, 100-byte values) to an 8-NVMe RAID with a measured 32+ GB/s write limit, saturating that limit with io_uring and 8 completion threads, and the paper reports Dragonfly over 4 times slower and Valkey and KeyDB orders of magnitude slower. My extraction lost the exact seconds, so I do not quote them. Vendor benchmark. Source: Garnet25 8.6.
- **Deterministic operation log (DOL).** For per-operation durability Garnet logs the RUMDS-level input of every write (the command, parameters, the database version so replay can skip operations already in a checkpoint, plus any captured nondeterminism such as timestamps or random numbers), in a circular in-memory page buffer, group-committed to a tiered device. A write may either return immediately or wait for commit; commit can be defined as "SSD flushed" while cloud storage is a slower second tier. The DOL is also the replication stream. Source: Garnet25 5.2.
- FASTER18 additionally sketches a WAL-free recovery that treats the HybridLog itself as the WAL, delaying commit to allow a bounded window of in-place updates; it was explicitly left as future work. Source: FASTER18 6.5.
- **Replication in Garnet is primary-secondary log shipping with asynchronous or configurable acknowledgement and gossip-based membership, not consensus.** Source: Garnet25 section 6. It is not a model for Zeta's replication.

### How a Raft log could replace theirs [analysis]

The DOL is structurally a state-machine command log whose entries are deterministic: exactly what a Raft log entry is, and Garnet25 even says non-determinism is captured as input parameters. In a Raft-based Garnet-like design:

1. The Raft log is the DOL. The leader appends the command, a quorum fsyncs it, and every replica applies it to the store in log order.
2. Version v of CPR becomes "applied Raft index N". A checkpoint records N as its tag. Recovery loads the newest checkpoint and replays the Raft log from N+1, exactly Zeta's present engine contract.
3. Because Raft apply is a single ordered stream per range, the monotonicity property CPR pays for (a prefix per client session) is replaced by the stronger "a prefix of the log", which makes CPR's per-thread version-switch machinery unnecessary: one apply thread can flush a fold-over checkpoint at a log boundary. The cheapest FASTER checkpoint, **fold-over**, then looks like "mark the mutable region read-only at an apply boundary and flush up to there", with no copy of the data. **[analysis]**
4. The lease/ReadIndex reads would run on other threads against the shared store, which is the case epoch-protected shared-everything design handles well. Under Zeta's one-apply-thread-per-range model the benefit is moderate; concurrent readers are the case that matters.

## 5. Concurrency and per-core performance

- A single store is shared by all threads; network and parsing layers are shared-nothing, per-session, run on the thread that received the packet. Garnet compared this against a locked store (1-3 Mops/s), a single worker queue (4-4.4 Mops/s), 64 in-process shards (9 Mops/s) and 64 independent processes (17 Mops/s, with routing pushed to clients), against its own 47 Mops/s, on 256 M keys, 8-byte payload, 64 threads, batch size 1024, 1:9 SET:GET, uniform. Source: Garnet25 8.5. Take as a data point for "shared-everything beats per-core sharding under skew", which Zeta's multi-Raft sharding already faces.
- Updates are latch-free only for structure changes (CAS on index entries, fetch-and-add on the tail); records are protected by shared/exclusive bucket locks inside the bucket's spare word. Source: Garnet25 4.5.

## 6. Transactions and scans

- Multi-key transactions: pessimistic 2PL on bucket locks acquired in sorted bucket order, plus optimistic WATCH using a table of 64-bit version counters keyed by hash. Redis-compatible, single-node only. Source: Garnet25 4.6. Not a model for Zeta's distributed transactions.
- **Scan** in RUMDS is a scan of a consistent snapshot with a callback per live record; Garnet uses it for DBSIZE and for KEYS pattern matching, i.e. a full scan with a filter. Source: Garnet25 4.2. FASTER exposes a **log scan** (all records between two addresses, including superseded versions and tombstones, in log order) and **key iteration** (distinct live keys, pull form limited to the read-only address). Source: FASTER basics page. **Neither is ordered by key.** Sorted sets in Garnet are heap objects (red-black trees inside one value) rather than an ordered index of the store. Source: Garnet25 4.4.

## 7. Ordered scans and a hash index next to an ordered structure

Zeta needs index range scans, which FASTER and Tsavorite cannot do: there is no key-ordered traversal anywhere, and Garnet implements KEYS as a full scan with a regular expression. So neither is a candidate for the secondary-index and range-scan side of the engine. They are a candidate for the **point read and point update** side.

Would a hash index for point reads alongside an ordered structure help Zeta? **[analysis]**

- Cost and benefit. The present LSM answers a point read by checking the memtable, then each L0 file and one file per deeper level, each with a bloom filter and a block-index binary search. A global in-memory hash from key hash to (file, block offset) would turn that into one probe and at most one block read. FASTER's index costs about 8-9 B per key (tag plus 48-bit address). At 1 KiB values and 1 M keys, that is 9 MB, trivial; at 1 B keys per node it is 9 GB, which is not. A bloom filter at 10 bits per key is 1.25 B per key; the hash index is about 7 times larger, so it buys fewer I/Os per read at the price of memory and of rewriting entries for every compaction output.
- Zeta's measured gets (405-434 k/s with 4 threads on 2 CPUs, 1 M keys, mostly cached) are already cache-dominated, so the saving would show only for misses or deep levels. The bigger structural limit is that a log-structured hash index has no MVCC history unless each record keeps its version chain, which the in-place update path destroys.
- The cheap version: a hash index over the **memtable and the newest runs** only, replacing the BTreeMap lookup (O(log n) with pointer chasing) for point reads of hot recent data, while the sorted structure stays the authority for scans and flush. That is a micro-optimisation; benchmark before building (SPEC 1.4).
- Hash-partitioning of keys across ranges already removes the one thing hash indexes are good at, spreading load; inside a range, ordered access matters because secondary indexes live in the same engine.

## 8. Benchmarks

Published, all by Microsoft:

| Source | Hardware | Workload | Result |
|---|---|---|---|
| FASTER18 7.2.2 | 2 x Xeon E5-2690 v4, 56 threads, 256 GB RAM, FusionIO NVMe, Windows, C# | YCSB-A style, 250 M distinct 8-byte keys, 8-byte and 100-byte values, data fits in memory, no WAL, no checkpointing, no GC cost | up to 115 M ops/s uniform, 165 M ops/s Zipf (0.99); about 2-3 M ops/s per thread |
| FASTER18 7.2.4 | same | redis-benchmark, 10 clients, localhost, 8-byte values, 250 M keyspace | Redis about 0.9 M gets/s and 0.7 M sets/s |
| FASTER18 7.3 | 14 threads, 27 GB dataset, 100-byte values, 2 GB index | memory budget swept | slower than in-memory as budget shrinks, "steep drop"; compared to RocksDB with WAL off, direct IO |
| Garnet25 8.5 | Azure F72s v2 (72 vCPU, 144 GB), 30 Gbit/s accelerated TCP, Ubuntu 24.04, .NET | RESP YCSB-A, 256 M 8-byte keys, 8-byte values, batch 1024, 64 threads | 47 M ops/s; Valkey at least 20 times lower, 3 times higher P99 (6400 clients, memtier) |
| Garnet25 8.4 | same | 80% GET 20% SET, 1024 keys, 1 to 128 sessions | lower and more stable P99 and P99.9 than Valkey, KeyDB, Dragonfly; values only in figures |
| Garnet25 8.6 | 8 NVMe RAID, 32+ GB/s | SAVE of 256 M keys of 112 bytes | saturates the disk array |

Caveats: the FASTER numbers exclude durability, GC and checkpoints by the authors' own statement; the Garnet numbers are against Redis-family servers on a network, with a network-bound regime ("Garnet saturated the 30 Gbit/s link with 64-byte values at batch 1024"), a custom load generator (Resp.bench) and no fsync-per-write comparison. Nothing here compares to a replicated, fsync-per-commit system, so per-core figures of 2-3 M ops/s must not be set beside Zeta's 0.4 M ops/s overwrites (which include a Raft log fsync path and an LSM with versions). Value sizes were 8 bytes, far from Zeta's 1 KiB where memory bandwidth and the allocator dominate.

Latency: the papers report percentiles only in figures; I found no table. Memory per key: about 8-9 B of index plus about 8 B record header plus key plus value, and the index is per node memory, not per disk. **[analysis]** from the above.

### How Zeta could benchmark it

- **Garnet as a server** in Docker on Linux: official image on the Microsoft container registry (`ghcr.io/microsoft/garnet`) **[unverified]**; MIT license; it speaks RESP, so `redis-benchmark` or `memtier_benchmark` work, the same way Zeta already compares against Redis. Enable the append-only/DOL (`--aof`, with `--aof-commit-freq 0` for commit-per-write **[unverified flag names]**) for a fair "durable" comparison; compression is not involved. Compare single-node only; Garnet cluster replication is not consensus.
- **Embedded Rust:** there is no maintained Rust binding for FASTER or Tsavorite that I can name (an old community crate `faster-rs` wraps the C++ FASTER **[unverified]**). Tsavorite is C#/.NET; it needs a .NET runtime, which is "exotic" for a Rust CI.
- Fair config: fsync on every write (or group commit with the same window as Zeta's Raft log), 1 KiB values, 1 M keys, 2 CPUs, 2 GiB (so most data is on disk: the FASTER paper's weak region, "steep performance drop-off").

## 9. What Zeta should take

1. **Epoch-style safe-point triggers as the one mechanism for rare global events** (table resize, memtable swap, checkpoint, cache eviction). Evidence: Garnet25 3.3, and it is the reason that its hot path has no coordination. Effect: simplicity and tail latency (no stop-the-world phase). Effort: medium, **only worth it if the engine becomes multi-threaded on the apply path**; in the single-apply-thread design it adds nothing. No format or protocol change. Rank 1 as a design principle, not as a task.
2. **Fold-over checkpoint tagged by applied index**: flush at an apply boundary and record one address, no copy. Zeta's manifest-with-applied-index already achieves this for an LSM (flushes are fold-overs); worth recording in EVOLUTION as the same idea. No change.
3. **Second-chance caching from log position, no per-record statistics** (FASTER18 6.4). Zeta's block cache could use a CLOCK or FIFO-with-second-chance to reduce metadata cost; effect: small CPU gain. Low effort, no format change. Needs a benchmark first.
4. **In-place update of hot records** for counter-like keys (ledger balances, sequence numbers): large write-amplification win for hot-key update workloads, but conflicts with MVCC versions and with Raft-applied determinism for snapshots. Not as the default; possibly as a "hot key" fast path in the memtable (update the newest version in place when no snapshot reader needs the old one). Medium effort, **changes the memtable only, not the format**; test with the simulator and snapshot-read invariants.
5. **Revivification-style free-list reuse** applies if Zeta ever builds an in-memory arena memtable (like Pebble's); not for the current BTreeMap.
6. **Deterministic operation log with captured non-determinism** (timestamps, random numbers recorded in the log entry). Zeta already needs it (HLC timestamps in the proposal, SPEC §5); Garnet25 5.2 is a confirmation, no change.

## 10. What Zeta should not take

- The hash-only index as the primary structure: no ordered scans, so no secondary-index or range support (section 7).
- Garnet's replication (primary/secondary, async by default, gossip), its transaction model (single node 2PL on bucket locks) and its slot-migration protocol. Zeta's Raft and range model are stronger on all three.
- The CPR machinery for sessions: unnecessary when apply is an ordered log (section 4).
- Latch-free structure with C#-style optimistic CAS protocols in core crates: it would need `unsafe` and conflicts with the determinism rule that threads are injected.

## 11. Verdict on adopting it outright

No. (1) Cannot serve range scans, which Zeta needs. (2) .NET only: no Rust crate; FFI to a managed runtime is incompatible with the deterministic simulator and the zero-config, small-image goal. (3) The durable-log and checkpoint code assumes its own device abstraction (IDevice) and background threads; the simulator cannot inject them. (4) No MVCC history. (5) Performance at the target data size (larger than memory, 1 KiB values) is the weakest and least documented part of its evidence. The ideas above are the useful output.
