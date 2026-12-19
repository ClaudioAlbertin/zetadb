# Proposal: Zeta's storage engine after the survey

A synthesis of the storage-engine notes in this folder, for the owner to
decide on. Date: 2026-12-17. It proposes, it does not decide: decisions go
to SPEC.md and EVOLUTION.md once agreed.

Status of the engine at the time of writing: leveled LSM without its own
WAL (E-0057 to E-0059, merged 2026-12-16). On Linux, 2 CPUs,
1 M keys of 1 KiB, against RocksDB in the same runs: overwrite 378-412 k
vs 438-475 k ops/s, worst write latency 44-80 vs 40-44 ms, point reads
with 4 threads 405-434 k vs 373-383 k, 100-key scans 11.4-12.9 k vs
9.7-10.1 k, written to disk 2.4-2.8x vs 3.0x the user's bytes.

## 1. The question: build, combine or adopt?

```
                  durable without   runs under the   ordered   Rust   verdict
                  its own WAL       simulator        scans
 RocksDB          yes (WAL off)     no (C++ threads) yes       FFI    reference only
 Pebble           no                no (Go)          yes       no     ideas only
 fjall / lsm-tree journal required  no (std::fs)     yes       yes    no
 SurrealKV        no                partly (in-mem   yes       yes    watch
                                    FS, own sim)
 canopydb         optional WAL      no               yes       yes    too young (0.1)
 redb             yes               maybe            yes       yes    stalls on durable
                                                                      commit (E-0037)
 LMDB / libmdbx   no (mmap+fsync)   no               yes       FFI    no
 Bf-Tree          page-level WAL    no (io_uring)    yes       yes    benchmark only
 FASTER/Tsavorite yes (checkpoints) no (.NET)        no        no     no
 SplinterDB       no                no               yes       no     no
 LeanStore        no                no               yes       no     no
```

Sources: [rocksdb.md](../research/rocksdb.md), [pebble.md](../research/pebble.md),
[fjall.md](../research/fjall.md), [surrealkv.md](../research/surrealkv.md),
[rust-embedded-stores.md](../research/rust-embedded-stores.md), [redb.md](../research/redb.md),
[lmdb-mdbx.md](../research/lmdb-mdbx.md), [bf-tree.md](../research/bf-tree.md),
[faster-tsavorite.md](../research/faster-tsavorite.md), [splinterdb.md](../research/splinterdb.md),
[leanstore-umbra.md](../research/leanstore-umbra.md).

**Recommendation: keep Zeta's own engine.** No candidate meets all three of
Zeta's hard constraints: no WAL of its own (the Raft log is the WAL), the
ability to run under the deterministic simulator, and ordered scans. RocksDB
is the only one that matches Zeta on performance, and adopting it would cost
the simulator's coverage of the storage layer, which is how every engine bug
so far was found. Zeta already matches or beats RocksDB on reads, scans and
space; the remaining gap is write throughput (10-15%) and a few ms of tail.

What would change this: if the measures in proposal A do not close the
write gap within a few iterations, run RocksDB (WAL off) behind the `Vfs`
boundary as a non-simulated production option, and keep Zeta's engine for
the simulator. That doubles the engine surface, so it is a last resort.

**B-trees are not the answer either.** A B-tree checkpointed in the
background under a logical Raft log needs page-level logging and torn-page
protection, which is an own WAL again; the copy-on-write alternative must
write every dirty leaf and its ancestors at a checkpoint, under the write
lock in every engine surveyed (redb's E-0037 stall, bbolt's defrag pause).
Avoiding that stall takes a memtable and an immutable sorted structure:
an LSM. See [innodb.md](../research/innodb.md), [wiredtiger.md](../research/wiredtiger.md),
[lmdb-mdbx.md](../research/lmdb-mdbx.md).

## 2. Proposal A (recommended): sharpen the LSM, no format change

In order of expected value per effort. None changes the on-disk format or
the wire protocol, so none is human-gated; each ships with tests and a
benchmark, as usual.

| # | Change | Evidence | Expected effect |
|---|---|---|---|
| A1 | **Arena memtable.** Keys, values and version chains in pre-sized arenas addressed by u32 offsets, recycled across memtables; exact memory accounting. Safe Rust. | Today every new key allocates three `Vec`s plus tree nodes, against R-EXEC-2; real overhead 130-170 B per entry against the 48 B counted ([in-memory-ordered-indexes.md](../research/in-memory-ordered-indexes.md)). RocksDB and Cassandra use arenas ([rocksdb.md](../research/rocksdb.md)). | Less CPU on the apply thread, memtables that hold what they claim, no allocator stalls. |
| A2 | **Narrow compactions.** Split each flush at level-1 run boundaries (Pebble); bound each level-0 job by bytes; intra-L0 merges when level 1 is large. | A level-0 job rewrote 1-2 GB in about 3 s (E-0057). vLSM reports up to 4.8x lower p99 write latency from keeping every step narrow ([lsm-research-2015-2026.md](../research/lsm-research-2015-2026.md), [pebble.md](../research/pebble.md)). | Bounded work per step, fewer runs in level 0, steadier flush speed. |
| A3 | **Priorities in background work.** Flushes, then level-0 jobs, then deeper ones; deep compactions yield between output runs when a flush waits. | SILK reports p99 gains of up to two orders of magnitude over RocksDB ([lsm-research-2015-2026.md](../research/lsm-research-2015-2026.md)). | The disk and CPU go first to what writers wait for. |
| A4 | **Expose engine debt; throttle above the engine.** The engine reports frozen memtables, level-0 runs and pending compaction bytes; the replica admits proposals against byte tokens derived from them, instead of the engine stalling the apply thread. | CockroachDB's admission control, FoundationDB's Ratekeeper, DynamoDB's token buckets ([cockroachdb.md](../research/cockroachdb.md), [foundationdb.md](../research/foundationdb.md), [dynamodb.md](../research/dynamodb.md)). A stall inside apply also freezes Raft ticks. | Smooth slowdown instead of stops; no leader loss from a busy disk. |
| A5 | **I/O classes in the `Vfs`.** Bounded queue depth with priority: Raft log fsync, reads, flush, compaction. | ScyllaDB's scheduler halved read p99 and p99.9 at unchanged write throughput (vendor; [scylladb-cassandra-storage.md](../research/scylladb-cassandra-storage.md)). | Lower tail for reads and commits under compaction. |
| A6 | **Block cache and index layout.** A pre-sized cache table with CLOCK eviction in place of 16 mutex-guarded hash maps with FIFO; block-index keys in one contiguous buffer; scans and compaction admitted at the cold end. | [in-memory-ordered-indexes.md](../research/in-memory-ordered-indexes.md), [hash-kv-designs.md](../research/hash-kv-designs.md), [wiredtiger.md](../research/wiredtiger.md). | Fewer pointer chases on reads; scans no longer flush the cache. |
| A7 | **Paced compaction** (SPEC §5 option (a), already decided as the direction). Compaction work charged per byte applied, planned per half-memtable, deterministic in the simulator; background threads, if kept, only run ahead of the plan. | TigerBeetle ([tigerbeetle-lsm.md](../research/tigerbeetle-lsm.md) §5 sketches the design for Zeta). | Worst write latency bounded by design rather than measured after the fact. |
| A8 | **Measure at scale.** Add a benchmark at 3-5x memory with 1 KiB and 4 KiB values, the percentage of time writes are stalled (Speedb's metric), and bytes written per phase (done). | Every published win for value separation, B-epsilon trees and SSD-native designs is on larger-than-memory runs; ours fit in the page cache ([wisckey-and-value-separation.md](../research/wisckey-and-value-separation.md)). | Decisions on B and C below rest on numbers that apply. |

A1-A3 come first: they attack the remaining throughput gap and tail
directly. A4 needs a small spec addition (the replica throttles proposals,
R-LAT). A7 is the largest and should follow A2-A3, which it builds on.

## 3. Proposal B: the Raft log as the value log (needs approval)

```mermaid
flowchart LR
  subgraph TODAY["today"]
    T1["Raft log (values)"] -->|"apply"| T2["memtable (values)"] -->|"flush"| T3["runs (values)"] -->|"compact"| T4["runs (values) ..."]
  end
  subgraph B["B"]
    B1["Raft log (values)"] -->|"apply"| B2["memtable (keys + log pointers)"] -->|"flush"| B3["runs (keys + pointers, small)"]
  end
  NOTE["values are read from the log#59; log segments live while referenced#59; a GC relocates live values from old segments"]
```

Every value is already written once, durably, to the Raft log. Writing it
again on flush and on every compaction is the engine's write
amplification. XLL (NSDI 2026, on TiKV) reports 73% less write
amplification and up to 5.5x write throughput by keeping values in the
replication log; Nezha (arXiv 2026) reports similar gains
([wisckey-and-value-separation.md](../research/wisckey-and-value-separation.md)).

Costs: scans read values from scattered log positions (Titan's scans lose
13% at 1 KiB values and break even only near 16 KiB); log truncation
becomes garbage collection, and a log shared by thousands of ranges needs
relocation; snapshots must ship values; the published systems are
single-group and report no tail latency. It changes the log format,
log retention and the engine's format, all human-gated.

**Recommendation:** not now. Decide after A8 shows whether write
amplification is what binds at realistic sizes. One cheap step keeps the
option open and is worth approving early: make the Raft log record format
value-addressable (an op table with value offsets and a CRC per value)
before the log format hardens.

## 4. Proposal C: format hardening (needs approval)

Independent of A and B, the survey found format weaknesses that are
cheapest to fix before there are users:

| # | Change | Evidence |
|---|---|---|
| C1 | **Append-only manifest** (a log of edits with periodic snapshots), instead of rewriting it whole on every flush and compaction; matters once thousands of ranges share one engine. | RocksDB, TigerBeetle ([rocksdb.md](../research/rocksdb.md), [tigerbeetle-lsm.md](../research/tigerbeetle-lsm.md)). |
| C2 | **Misplaced-write protection:** block checksums mixed with the block's offset and file id, or checksums held by the parent (index) entry, so a stale or misdirected block fails verification. | RocksDB format 6, WiredTiger, TigerBeetle; Meta measured one RocksDB-level corruption per 100 PB per quarter, 40% already propagated ([rocksdb.md](../research/rocksdb.md), [wiredtiger.md](../research/wiredtiger.md)). |
| C3 | **Per-run statistics** (live bytes, tombstones, key range) in the manifest, to pick compactions by benefit. | Aerospike, HaloDB, RocksDB's delete-triggered compaction ([aerospike.md](../research/aerospike.md), [bitcask-halodb.md](../research/bitcask-halodb.md)). |
| C4 | **Snapshots by ingesting runs:** a Raft snapshot ships immutable runs that the receiver installs with one manifest edit, instead of rewriting the data. | RocksDB's external file ingestion, TiKV ([rocksdb.md](../research/rocksdb.md), [tikv.md](../research/tikv.md)). |

C1 and C2 together are one format version (manifest format 3, run format
2). R-STOR-2 requires reading the previous version, as format 2 does for 1.

## 5. What not to do

- Adopt mmap-based stores (LMDB, libmdbx, bbolt): page-cache pollution,
  map-size ceilings, no control of I/O, no simulator.
- Latch-free indexes (Bw-Tree): an independent reimplementation lost to ART,
  Masstree and plain B+-trees ([bw-tree.md](../research/bw-tree.md)).
- Learned indexes: Zeta's block index is small and in memory already
  ([learned-indexes.md](../research/learned-indexes.md)).
- Universal or FIFO compaction: up to 94% space overhead
  ([rocksdb.md](../research/rocksdb.md)).
- Reactive auto-tuners with many knobs (ADOC, Speedb's controller): they
  conflict with zero configuration.
- KV-SSDs, ZNS and persistent memory: not available on ordinary Kubernetes
  nodes ([ssd-native-kv.md](../research/ssd-native-kv.md)).

## 6. Decisions requested

1. Agree that Zeta keeps its own engine (section 1).
2. Go ahead with A1-A3 now, then A4 (with its spec addition), A5-A8.
3. Proposal B: defer until A8's measurements; approve the value-addressable
   log record format (or not) when the log format is next touched.
4. Proposal C: approve C1 and C2 as one format change, C3 and C4 later.
