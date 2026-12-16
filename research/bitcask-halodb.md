# Bitcask and HaloDB: what Zeta can learn from them

Research note for Zeta, a distributed key-value database in Rust whose Raft log is its only WAL. Bitcask (Basho, for Riak) and HaloDB (Yahoo/Oath, Java) are log-structured hash tables: an append-only data log on disk, with every key in an in-memory hash table. Date: 2026-12-17.

## Method and confidence

Read in full: the Bitcask paper by Sheehy and Smith, 2010 (https://riak.com/assets/bitcask-intro.pdf, text extracted locally); HaloDB's `docs/benchmarks.md` (https://raw.githubusercontent.com/yahoo/HaloDB/master/docs/benchmarks.md) and `docs/WhyHaloDB.md` (https://raw.githubusercontent.com/yahoo/HaloDB/master/docs/WhyHaloDB.md); Yahoo's announcement via search results (https://developer.yahoo.com/blogs/178262468576/). Page summaries for HaloDB were produced by a small model. HaloDB's throughput and latency charts are images and were not readable, so **no throughput numbers for HaloDB are available to me**. Facts from memory are **[unverified]**; my own reasoning is **[analysis]**. Nothing was run.

## 0. Shape

```
 put(k,v)                                       get(k)
   |                                              |
   v                                              v
 append entry to ACTIVE file ----------+     keydir / index (RAM, hash table)
 [crc|ts|ksz|vsz|key|value]            |       key -> (file id, offset, size[, ts])
   |  (rotate at size threshold)       |          |
   v                                   |          v  ONE read, no tree walk
 immutable files  f1 f2 f3 ...  <------+--------- pread(file, offset, size)
   |
   | merge / compaction (background): rewrite only live entries of
   v  stale-heavy files into new files; write hint file (key,offset,size, no values)
 hint files  --> fast keydir rebuild at startup (no value reads)
```

## 1. Bitcask architecture

1. **A directory with one writer process.** One file is active and appended to; at a size threshold it is closed and becomes immutable forever (paper).
2. **Entry format**: CRC, timestamp, key size, value size, key, value. A delete is a tombstone value, removed at the next merge.
3. **Keydir**: a hash table from every key to a fixed-size record (file id, value position, value size, timestamp). A write appends, then atomically updates the keydir. A read is one keydir lookup plus one disk read; the paper says it never needs more than one seek, and relies on the OS page cache, not an internal cache.
4. **Merge**: iterate over all non-active files and write new files with only the latest version of each key, plus a **hint file** per data file holding positions and sizes but not values. Merge policy (which files, when) is operational, not in the paper.
5. **Recovery**: the data files are the commit log, so there is no replay. On open, the keydir is rebuilt by scanning data files, or the much smaller hint files where they exist. The paper makes no timing claim beyond "much quicker."
6. **Memory**: the keydir must fit in RAM. The paper says only that "well under a GB" suffices for many millions of keys. **[unverified, from memory]** Riak's documentation gave a per-key overhead of about 40 bytes plus the key length, i.e. roughly 50-100 bytes per key in practice; this was the main operational complaint (capacity planning by key count).
7. No compression, no range queries (hash index), no transactions across keys, no snapshots beyond file copy.

## 2. HaloDB architecture

1. Same log-plus-index idea, rewritten in Java so as not to embed an Erlang VM next to the JVM (WhyHaloDB).
2. **Index in native (off-heap) memory**, to avoid GC cost for billions of keys; an optional memory pool needs key sizes declared in advance (search result summary of the README).
3. **Compaction threshold is tunable**: with a 50% stale-data threshold the write amplification is about 2, which Yahoo contrasts with 10-12x for RocksDB under their workload (WhyHaloDB). The price is higher disk use: after 500 M random updates HaloDB used 556 GB against RocksDB's 504 GB (benchmarks.md).
4. **Read amplification is always 1.** Writes touch only the in-memory index, no on-disk metadata.
5. **Recovery**: files that were rolled over are immutable, so after a crash only the last file needs repair. Yahoo reports crash recovery in seconds against more than an hour for Kyoto Cabinet (WhyHaloDB). The benchmarks page also says a start scans all keys to rebuild the index, "a few minutes" depending on key count. These two statements are in tension; the first probably refers to repair of a corrupt file and the second to index rebuild. **[analysis]**
6. No range scans: Yahoo says dropping them avoids the cost of a scan-friendly layout.
7. Production status: used by Yahoo for ad-serving data; the repository has had little activity for years **[unverified]**.

## 3. Benchmarks

Published, with caveats:

| Source | Hardware | Workload | Result |
|---|---|---|---|
| HaloDB benchmarks.md (Yahoo, vendor) | 2x Xeon E5-2680 2.5 GHz (24 cores), 128 GB RAM, one Samsung PM863 SSD, XFS, RHEL 6 | 500 M records, 8-byte keys, 1 KiB values (500 GB, larger than RAM); fill sequential, 640 M random reads on 32 threads, 500 M random updates, fill random, read+update | Sizes only readable: fill sequential HaloDB 503 GB, Kyoto 609, RocksDB 487; after random update HaloDB 556, Kyoto 609, RocksDB 504. Throughput and latency only in chart images. |
| WhyHaloDB (Yahoo, vendor, production) | production boxes, 8-byte keys, about 10 KiB values | 1 ms p99 SLA, 50 k reads/s test | p99 read latency about 10x better than Kyoto Cabinet; 50% more write capacity per box; nightly cleanup from 5 h to 90 min. |
| Bitcask paper (vendor, 2010) | a laptop with slow disks | random writes, dataset over 10x RAM | 5 000-6 000 writes/s, sub-millisecond median read latency, no change at 10x RAM. No fsync-per-write detail given. |

None of these numbers use a modern NVMe, fsync-per-commit durability, or a tail-latency histogram, so they say little about Zeta's target. The one structural number that transfers is **write amplification of about 2 at the cost of about 10% extra space**, which agrees with the textbook log-structured-hash-table analysis. **[analysis]**

**How Zeta could benchmark it.** There is no maintained Rust Bitcask in wide use I can vouch for (several small crates named `bitcask`/`bitcask-rs` exist **[unverified]**). A faithful comparison is cheap to write instead: a 300-line prototype of the log plus `HashMap`, run through Zeta's existing engine benchmark trait. Fair settings: no compression, same fsync policy (none, since the Raft log is the WAL), index memory counted in the space figure, 1 M keys of 1 KiB as in BENCHMARKS.md. Run HaloDB itself only if Java in Docker is acceptable; its value is a reference for merge behaviour, not for adoption.

## 4. What Zeta should take

1. **The hint file idea, for fast restart of any in-memory index (S effort, no format change to the data path).** Zeta's blocks and bloom filter are rebuilt or loaded at open; a compact per-file side file with key digests and offsets makes restart O(index) not O(data). Zeta may already have this via the manifest and index blocks; check before building. **[analysis]**
2. **A hash index for point reads (M effort, new in-memory structure; on-disk format unchanged if the index is derived).** Zeta's key space is hash-partitioned, and many reads are point reads. A resident hash table from key digest (8 bytes) to a sorted-run location replaces bloom filter plus block index search with one probe. Memory cost is the problem: 1 M keys is tiny, 1 B keys is 8-16 GB. Bloom filters cost about 10 bits per key. So a full hash index is about 6-12x the memory of Zeta's present filters. Expected effect: removes the 1-2 extra block lookups in a multi-level read and lowers p99.9 for gets on a deep tree; throughput gain unmeasured. Proposal: prototype behind the engine trait and measure get latency on a 10x-memory data set before deciding. **[analysis]**
3. **Tunable stale-fraction compaction trigger, as in HaloDB (S effort).** HaloDB's 50% threshold gives write amplification near 2. Leveled compaction in Zeta pays more write amplification for space. A per-file "garbage ratio" trigger is a cheap addition to the compaction picker, and a dial that trades space for write amplification and tail latency (fewer compaction bursts). No format change if the garbage ratio is derived from the manifest.
4. **Record the log-structured hash table as a rejected alternative in EVOLUTION.md** with the reasons below.

## 5. What Zeta should not take

- **A Bitcask-style engine as the whole store.** [analysis] Three reasons. First, Zeta needs ordered scans (the benchmark has 100-key scans; ranges, prefix reads and transactions need order), and a hash keydir cannot serve them. Second, memory proportional to key count is incompatible with "close to zero configuration" on Kubernetes: the container memory limit becomes a key-count limit. Third, restart time grows with key count unless hint files exist. Zeta's LSM bounds memory by block cache and index size per run.
- **Using the Raft log as the data log (value-in-log).** The idea is tempting because the Raft log already holds every value: if the Raft segment were also the engine's value store, a write would cost one physical write instead of two (Raft log plus later flush). But the Raft log must be truncated once snapshots and followers allow it, and consensus entries carry term and index metadata, while compaction needs to relocate live values. That is the WiscKey/Titan design (key-value separation) with the value log shared with the WAL. It changes the on-disk format and consensus-log truncation rules, both human-gated, and the benefit exists only for large values. Worth a separate evaluation with 4-16 KiB values, not 1 KiB. Mark as an **[OPEN]** proposal, not something to take now.
- **HaloDB itself**: Java, no range scans, no simulation hooks.

## 6. Verdict on adopting outright

No. A log-structured hash table gives the best read amplification (one) and the best write amplification (about 2), but loses ordered iteration and bounds capacity by RAM. Bitcask's Erlang implementation is unmaintained for practical purposes; HaloDB is Java. Neither runs under a deterministic simulator or exposes a Rust API. The design ideas (hint files, garbage-ratio compaction, hash point index) are adoptable inside Zeta's own engine.
