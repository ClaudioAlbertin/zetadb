# Key-value separation (WiscKey, HashKV, DiffKV, Parallax and relatives): what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, one fsynced Raft log per node as the only WAL, its own LSM as state machine, everything behind injected I/O for deterministic simulation). Date: 2026-12-17, updated 2026-12-18.

Companion notes: `research/badgerdb.md` (WiscKey in production in Go) and `research/titan-terarkdb.md` (Titan, TerarkDB, RocksDB BlobDB, Pebble blob files).

## Method and confidence

What I read, and how:

- WiscKey (Lu et al., FAST 2016, https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu). I extracted text from the PDF myself, but its figures, hardware paragraph and several symbols were lost in extraction, so I quote only numbers that survived or that a secondary summary also gave. Anything not recoverable is marked **[unverified]**.
- HashKV (Chan et al., USENIX ATC 2018, arXiv 1811.10000, HTML at https://ar5iv.arxiv.org/html/1811.10000). Read through a summarising fetch tool; numbers are the tool's extraction of the paper text, so treat exact percentages as **[unverified]** until checked against the PDF.
- DiffKV (Li et al., USENIX ATC 2021, https://www.usenix.org/system/files/atc21-li-yongkun.pdf). I extracted the text of the PDF myself and read the design summary, setup and microbenchmark sections. Co-authored by PingCAP, built on Titan.
- Parallax (Xanthakis et al., SoCC 2021, preprint https://arxiv.org/abs/2106.03840, HTML at https://ar5iv.labs.arxiv.org/html/2106.03840). Summarising fetch tool; the preprint's title differs from the SoCC title, so numbers may differ from the published version.
- Scavenger and Scavenger+ (arXiv 2508.13909, 2508.13935): a recent critique of space amplification in KV-separated trees. Read through a summarising tool (HTML). Used for the cross-system measurements of GC cost, flagged as secondary.
- RocksDB integrated BlobDB: blog https://rocksdb.org/blog/2021/05/26/integrated-blob-db.html and wiki https://github.com/facebook/rocksdb/wiki/BlobDB (summarised by a fetch tool).
- The raft-log-as-value-store papers: XLL (Shawger et al., NSDI 2026, https://www.usenix.org/conference/nsdi26/presentation/shawger; I extracted and read the full text of the PDF) and Nezha (arXiv 2603.09122, https://arxiv.org/html/2603.09122, summarised by a fetch tool, ~100 KB of the text read). PASV (FAST 2022) and PALF (VLDB 2024) are cited from secondary descriptions only.
- Pebble/CockroachDB value separation blog posts (summarised): https://cockroachlabs.com/blog/value-separation-pebble-optimization .
- Zeta's own `SPEC.md` limits table and `ARCHITECTURE.md` §3.3 (log compaction after a 64 MiB checkpoint, 1 GiB log cap, snapshots up to 256 MiB), read by me.

I ran nothing. Items marked **[analysis]** are my own reasoning, including all write-amplification estimates for Zeta.

## 0. The idea in one diagram

```
  classic LSM                              key-value separation
  -----------                              --------------------
  write k,v                                write k,v
     |                                        |
     v                                        +--> value log / blob file  (append, sequential, once)
  memtable (k,v) -flush-> L0 (k,v)            |            ^
     |                      |                 v            | pointer (file, offset, len)
     v  compaction rewrites k AND v          memtable (k, ptr) -flush-> L0 (k, ptr)
  L1 (k,v) ... Ln (k,v)                          |
  every level copies the value                   v  compaction rewrites k and a 12-20 byte pointer
  (leveled: ~10-30x for the value)            L1 (k,ptr) ... Ln (k,ptr)

  read: walk levels, value is in the block   read: walk levels (smaller tree, better cached),
                                                  then ONE extra random read for the value
  scan: values come in key order              scan: values are in write order -> one random read per key
                                                  unless the layout restores locality
  space: garbage dies at compaction           space: garbage in the log needs its OWN garbage collector
```

Three costs are the whole story, and every system in this note is a different bargain among them:

1. an extra read per value (point lookups and scans);
2. a second garbage collector (what is dead, how do I find out cheaply, what does moving the live part cost);
3. extra space until that collector runs.

The gain is that compaction stops copying values, so write amplification of the value falls from roughly the LSM's own factor (RocksDB leveled measures 6 to 15x on updates, see BlobDB numbers below) toward 1 to 2.

## 1. WiscKey (FAST 2016)

### 1.1 Design

- Keys and 8-byte-class value pointers go into a LevelDB LSM tree. Values are appended to a **vLog**, a single log file with `<key size, value size, key, value>` entries. A **head** pointer marks where new values go and a **tail** where garbage collection starts; everything between head and tail is potentially live. Source: WiscKey paper §3.
- **Range queries** use parallel prefetch: when an iterator sees a run of sequential `Next` calls it hands the value addresses to a pool (32 threads in the evaluation) that reads them concurrently into the page cache, because SSDs deliver sequential-read-like bandwidth for parallel random reads of reasonable size. Source: paper §3.3.2 and the evaluation setup as reported at https://codito.in/paper-wisckey-separating-keys-values/ (secondary; the 32-thread figure is from that summary, **[unverified]** against the PDF).
- **Garbage collection**: read a chunk from the tail; for each entry look the key up in the LSM tree and check that its pointer still names this entry; append the live ones at the head and insert their new pointers into the LSM tree; only after the new values are synced and the pointers written, advance the tail (stored in the LSM tree) and free the old space with hole punching (`fallocate`). A crash in the middle loses nothing. Source: paper §3.3.1.
- **Crash consistency without an LSM WAL**: the value is appended to the vLog before the key is inserted, so a surviving key always has a value unless the vLog tail was lost; on a lookup a pointer outside head-tail, or a value whose key does not match, is treated as lost. The LSM's own log is optional: the vLog is itself a log, so on open WiscKey scans the vLog from the last head recorded in the LSM tree and re-inserts the keys. Source: paper §3.3.3 and §3.4. **[analysis]** This is the same trick as Zeta's design (the replication log doubles as the engine's WAL), applied to the engine alone.
- A **write buffer** batches values into large `write()` calls; large appends reach device bandwidth, many small ones do not. Source: paper §3.4.1.

### 1.2 Published results (and what they do not tell us)

The testbed paragraph and figures did not survive my text extraction; I recall two Xeon CPUs, 64 GB RAM and a 500 GB SATA SSD **[unverified]**. The paper's own numbers I could recover, all LevelDB-based (not RocksDB), keys 16 B, compression off, 100 GB data, LevelDB benchmark tool, SSD with about 400 MB/s sequential write and 500 MB/s sequential read:

| Result | Value | Source |
|---|---|---|
| Random load throughput vs LevelDB | LevelDB 2 MB/s (64 B values) to 4.1 MB/s (256 KB values); WiscKey rises with value size and reaches device write bandwidth beyond about 4 KB (sequential load) and about 16 KB (random load); overall 2.5x to 111x faster | paper §4.1.1, as summarised by the USENIX/TOS abstract and https://codito.in/paper-wisckey-separating-keys-values/ |
| Write amplification | LevelDB always above 12; WiscKey falls to nearly 1 once values reach 1 KB | paper §4.1.1 (text) |
| Point lookups | advantage clear from about 1 KB values up; at large values limited only by the device's random-read rate | paper §4.1.2 |
| Range queries, random-loaded | WiscKey worse than LevelDB for small values (the device's parallel random read rate is limited at small requests), better above about 4 KB values; on a sequentially loaded database WiscKey matches LevelDB because values are physically sorted | paper §4.1.2 |
| GC impact on random load | when everything in the collected chunk is invalid, throughput is only about 10% lower; with live data GC writes more and costs more; WiscKey stayed well ahead of LevelDB (I read "at least 70x" in a garbled sentence, **[unverified]**) | paper §4.1.3 |
| YCSB 1 KB and 16 KB values vs LevelDB and RocksDB | WiscKey faster on every workload, but read advantage shrinks under Zipf because hot items are cached; GC always running costs more with small values (more LSM lookups per chunk) | paper §4.2 |
| Worst-case recovery | seconds-scale vLog scan vs LevelDB's 0.7 s for 1 KB values (exact WiscKey figure lost) **[unverified]** | paper §4.1.4 |
| Space | database size after GC close to logical size when metadata per record is small relative to the value | paper §4.1.5 |

Caveats for Zeta: LevelDB has one background thread and a single-writer protocol, so the 100x numbers are against an engine already weak on compaction concurrency; the device is a 2016 SATA SSD with a hot sequential/random bandwidth gap that NVMe narrows; no tail-latency distribution is given. **[analysis]** The robust, transferable claims are the shapes: write amplification of the value drops to about 1 at 1 KB and above; point lookups improve above 1 KB; scans lose below a few KB unless prefetched or physically re-sorted.

### 1.3 Known weaknesses that every follow-up addresses

- GC checks liveness with one LSM lookup per record, and writes new pointers back into the LSM (Badger and early Titan both do this). Scavenger+ attributes about 38% of Titan's GC overhead to the "write index" step (secondary, **[unverified]**).
- The vLog is ordered by write time, not key; GC of a hot region keeps rewriting the same live values.
- Scans on small values are slow.
- Space: until GC runs, every overwrite doubles the value.

## 2. HashKV (ATC 2018): hash-partition the value store

- **Idea**: split the value store into fixed-size segment groups (default 64 MiB main segments plus 1 MiB log segments in over-provisioned reserved space). A value goes to the group selected by hashing its key. All versions of a key therefore end up in the same group, so GC of a group needs no LSM lookup: scan the group, keep the latest version per key. Greedy GC picks the group with most new writes. Source: paper, via https://ar5iv.arxiv.org/html/1811.10000 .
- **Hotness awareness**: during GC, values that survived are moved to a cold log, with a tag left in the group, so cold values are not rewritten on every GC pass.
- **Selective separation**: values under 192 B stay in the LSM tree (128 to 256 B performed best in their sweep).
- **Crash consistency** (journals for the write and GC paths) costs about 6.5% throughput and 4.2% more written bytes.
- **Testbed**: Quad-core Xeon E3-1240v2, 16 GiB RAM, six 128 GB SATA SSDs in RAID-0 (4 KiB chunks), 1 KiB records, 40 GiB load then three 40 GiB Zipf (0.99) update phases, 30% reserved space.
- **Results**: update throughput 6.3 to 7.9x LevelDB, 1.3 to 1.4x RocksDB and 3.7 to 4.6x a vLog design; write traffic 49.6% below vLog; update-phase write amplification 19.7 (vLog), 19.1 (LevelDB), 7.9 (RocksDB). Scans 70% slower than LevelDB at 256 B values and 36% slower at 1 KiB, but 94% faster at 4 KiB. At 64 KiB values it is 10.7% slower than vLog; on YCSB A/F it is 12.5 to 13.9% slower than RocksDB.
- **Costs**: random writes from hashing (load phase 7.9% slower than vLog), reserved space of 10 to 90% is a tuning knob (3.1 to 4.7x vLog throughput as it grows), and small-value scans lose.

**[analysis]** Interesting for Zeta because Zeta already hash-partitions keys into ranges: the hash grouping removes the LSM lookup in GC. But HashKV needs a large main segment per group and reserved space per group; with R-STOR-5 (thousands of partition replicas per node) the reserve alone is thousands of 64 MiB segments. As a per-node (not per-range) structure the idea is workable, but then it loses the "same key lands in the same group" property that Zeta's range-per-engine does not have anyway. I would not copy it. The transferable parts are (a) GC that needs no index lookup because versions of one key are co-located, and (b) cold data is moved once and left alone.

## 3. DiffKV (ATC 2021): order keys fully, values partially, three size classes

- **vTree**: values live in "vTables" organised in levels parallel to the LSM tree. Key compaction triggers value merges, so values become **partially sorted**, coordinated with the key order, giving fast scans without the full rewrite of an LSM. A "compaction-triggered merge" re-sorts values only for ranges compaction already touches; a **lazy, state-aware GC** is deferred.
- **Fine-grained separation by size**: small values (under 128 B) stay in the LSM tree; medium (128 B to 8 KiB) go into the vTree; large (8 KiB and above) go into hotness-aware multi-log vLogs. Thresholds in the evaluation: 128 B and 8 KiB. A vTable is 8 MB and is tagged for GC once more than 30% invalid.
- **Testbed**: 12-core Xeon E5-2650v4, 16 GB RAM, Samsung 860 EVO 480 GB SATA SSD, Ubuntu 18.04, built on Titan (2.1 K lines changed). Value sizes follow a generalised Pareto distribution capped at 128 KB, mean about 1 KB; 100 GB random load, 300 GB of updates, Zipf 0.9; memtable 64 MB, SSTable 16 MB, 10 bits/key bloom, 8 compaction threads, 8 GB block cache. Source: https://www.usenix.org/system/files/atc21-li-yongkun.pdf §5.1.
- **Results vs RocksDB and PebblesDB**: insert 3.8x and 2.7x, update 3.7x and 2.3x, read 2.6x and 3.4x; scan comparable. **Vs Titan**: 3.2x scan throughput, update 1.7x over Titan with foreground GC, similar to Titan with GC disabled; space 18 to 53.7% lower than Titan without or with background-only GC (so GC at last matches RocksDB's space, +11.9% over it under YCSB A). **Tail latency (p99)**: inserts, updates and reads 96.5%, 94.3% and 82.7% lower than RocksDB (the paper's RocksDB shows compaction stalls); scans 50.4% lower p99 than Titan. YCSB: 1.7 to 4.5x RocksDB on everything except E where it ties; 2x Titan on scans.
- **Space split under YCSB A** (a useful sanity check for any design): LSM tree 5%, vTree 63.5%, vLogs 31.5%.
- Vendor caveat: authors include PingCAP engineers and compare against their own Titan.

**[analysis]** The 8 KiB threshold between "sorted enough to scan" and "log-only" matches the repeated finding in this note that values of about 4 to 8 KiB are where separation stops hurting scans. The vTree is the most complex mechanism here (a second LSM-like structure, merge optimisations, lazy GC); it is research quality with a single prototype, and I would not import it.

## 4. Parallax (SoCC 2021): do not separate everything, and reclaim without GC

- Classify by KV size, with the ratio p = key size / KV size: **small** (about 100 B or less, p above 0.2) stay in place; **large** (1 KiB and up, p below 0.02) always go to a log with a segment-based GC (2 MB segments, reclaimed at 10% invalid); **medium** (about 100 B to 1 KiB) use a **hybrid**: separated through the upper levels, then merged **in place** into the last one or two levels, so the log space of medium values is released in bulk without any GC. Source: arXiv preprint, via https://ar5iv.labs.arxiv.org/html/2106.03840 .
- Model: separation reduces I/O amplification by up to about 3x for small, 3 to 6x for medium, 6 to 12x for large pairs.
- Cost of the hybrid: log space for medium values is held until the merge (about 10 to 25% of device capacity when merging at the last level; at most about 6% when merging at the level before it, at the price of higher I/O amplification: 6.8 to 9.6 and throughput 1579 to 1339 Kops/s).
- **Testbed**: Optane P4800X 375 GB, single server, YCSB, RocksDB v6.11.4 and BlobDB with 8 databases and 16 threads, bloom filters off for fairness; keys about 24 B, values about 9, 104 and 1004 B. Results: up to 12.4x and 17.8x throughput (vs RocksDB and BlobDB, which I infer from the abstract, **[unverified]**), I/O amplification down by up to 27x, scans (Run E) RocksDB about 1.43 to 1.48x faster than Parallax and Parallax 7.95x faster than BlobDB.
- Extras: sorted transient segments (sort the log before the merge) raised throughput up to 2.63x and cut I/O amplification up to 4x.

**[analysis]** Parallax's most transferable ideas: (1) the threshold depends on the ratio of key to record, not on an absolute size, so there is no knob; (2) data that reaches the last level is rewritten in place anyway, so for ranges that mostly settle there, GC is replaced by a compaction that is already happening. Its weakness is that it assumes a mostly-settling workload, and the transient log space is unbounded-looking for hot ranges. It is a research prototype (C, Optane, a custom engine rather than RocksDB), not a drop-in.

## 5. RocksDB integrated BlobDB: the production reference

Described fully in `research/titan-terarkdb.md` §4. The numbers that matter here, from Meta's blog (hardware: 18-core Skylake DE 1.6 GHz, 64 GB RAM, two 1.88 TB M.2 SSDs in RAID0; RocksDB at about 6.18.1; six value sizes from 1 KB to 1 MB; about 1 TB of values loaded):

- write amplification: overwrite 1.4 to 1.7 for BlobDB vs 6.1 to 6.8 for leveled (75 to 78% lower) and 5.7 to 6.2 for universal; with a mixed read/write workload 1.4 to 1.8 vs 10.8 to 14.9 for leveled;
- overwrite throughput 2.1 to 3.5x leveled, with leveled and universal stalled 40 to 70% of the time and BlobDB stall-free except at 1 MB values;
- reads matched or beat leveled except range scans at 1 KB and 4 KB.

## 6. Garbage collection: the design space and what it costs

| How GC knows what is dead | Systems | Lookup per record? | Rewrites index? | Cost / catch |
|---|---|---|---|---|
| ask the LSM for each record | WiscKey, Badger | yes (random) | yes (new pointer) | cheap to build; GC speed bound by LSM point lookups; spikes the LSM |
| per-file discardable size from compaction events, sample then rewrite | Titan | sampling | yes (write-back) | needs compaction to report; write-back contends with foreground |
| inherit mapping instead of writing back | TerarkDB | no | no (dependency map) | mapping lookups on read, extra metadata (see titan note) |
| GC is a side effect of compaction: rewriting an SST also copies the live blobs of the oldest N% of blob files | RocksDB BlobDB | no | no (it is already writing the new SST) | reclaim only as fast as compaction reaches the files; age cutoff 25% default; space amplification up to 3.4x measured in Scavenger+ summary for BlobDB on a 4 KB fixed workload **[unverified]** |
| liveness bitmaps in the SST metadata, rewrite blob files without rewriting SSTs | Pebble (CockroachDB 25.x) | no | no (stable blob file ids, remapped blocks) | most recent design, fewest moving parts; blog gives no space or p99 numbers |
| hash-group values so one scan finds latest | HashKV | no | no | reserved space; random writes |
| bulk free at last level | Parallax | no | no | medium values only; transient space |
| compare pointer against the **applied index** | XLL, Nezha (raft-log-as-vlog) | no for Raft entries; yes for live-check | yes | see §8 |

GC and tail latency, from the sources:

- WiscKey measured about 10% lower load throughput when collecting a fully invalid chunk, larger losses with live data; the paper says GC can be throttled (§4.2).
- Badger's own documentation says each GC run "causes a spike of activity on the LSM tree" and only one runs at a time; the Dgraph author warns it is expensive and should run only when it frees a lot (see `research/badgerdb.md`).
- DiffKV and Scavenger report p99 comparisons mostly against RocksDB's compaction stalls, not against KV-separated GC itself; DiffKV with GC enabled matches Titan with GC disabled on p99 writes.
- **No source I found publishes a clean p99.9 under sustained overwrite with GC for any design.** That gap is itself a finding: Zeta would have to measure it (R-LAT-3 budgets background work per tick).
- Space amplification is the common surprise. Scavenger/Scavenger+ (secondary summary) report 2.42 to 2.97x higher space than RocksDB on 8 KB workloads for KV-separated trees, BlobDB 3.4x on a fixed 4 KB workload, and attribute about half of the excess to garbage hidden by delayed compaction of the *index* tree (the index LSM has tiny SSTs and compacts late, so it cannot tell GC which blobs are dead). A 20% GC threshold implies about 1.25x in theory but they measured far more. **[unverified: from a tool summary of the paper.]**

## 7. When does separation pay off? The evidence by value size

Combined across sources (all device and engine differences apply; none of these were measured on Zeta):

| Value size | Evidence | Verdict |
|---|---|---|
| under about 100 to 128 B | Parallax: stay in place (p above 0.2); DiffKV 128 B; HashKV 192 B | do not separate |
| 128 B to 512 B | CRDB defaults to 256 B since v25.4 (up to about +50% throughput claimed, 47% on 4 KiB-value kv0, vendor); HashKV and DiffKV's thresholds sit here; scans lose 36 to 70% (HashKV, 256 B to 1 KiB) | marginal; scan-sensitive workloads lose |
| 1 KB | WiscKey: write amp near 1 vs above 12; BlobDB: 75 to 90% less write amp, scans at 1 KB worse than leveled; Titan YCSB in TiDB docs: update +72% (30,767 vs 17,913 QPS), scan10000 about -67% (175 vs 533) **[unverified: figures from a tool summary of PingCAP docs]**; Badger-bench: 4.5x faster load, 4.2x faster random read, 4x slower full iteration with values at 1 KB and 55% more disk | clear write win, scan loss; the crossover region |
| 4 KB | WiscKey range queries better than LevelDB above 4 KB; HashKV scans +94% at 4 KiB; CRDB kv0 +47% | win on writes, reads, and scans no longer worse |
| 16 KB and up | WiscKey reaches device bandwidth; Titan 32 KB update 5,844 vs 984 QPS (6x); Badger-bench 16 KB write 12x faster, scans equal | large win |

Interpretation **[analysis]**: the two tunable quantities are "how many times would compaction copy this value" (the LSM's write amplification, roughly the number of levels times the size ratio divided by two, so 10 to 30 for leveled with ratio 10) and "how much does one extra read cost compared to the bytes of the value". At 1 KiB on NVMe, a 4 KiB random read costs about as much as a 1 KiB one, so each extra read is worth about four values of bandwidth; below that the penalty per scanned record is large relative to its value. The crossover is therefore in the 1 to 4 KiB range for scan-heavy and about 256 B to 1 KiB for write-heavy workloads. Every production system settled in that range, with different answers: Titan 32 KB (from 1 KB), Badger 1 MiB inline default (see Badger note), CRDB 256 B, BlobDB with no default.

For Zeta's own workloads (BENCHMARKS.md uses 1 KiB records with two secondary indexes): the 1 KiB primary record is in the crossover region. Secondary-index entries carry no or tiny values, so they never separate. W4 (100 records via a secondary index) fetches each record by primary key randomly anyway, so separation barely changes its cost; a primary-key scan would be the one that regresses. **[analysis]**

## 8. Could the Raft log be the value log?

Yes, and two papers from 2026 now do it. This is the section most specific to Zeta.

### 8.1 The duplication

A replicated write today persists its value at least three times locally before compaction even starts: in the Raft log, in the engine's WAL (if any), and at memtable flush. Zeta already removed the engine WAL (E-0034). What remains is: Raft log (1), flush to L0 (1), then compaction rewrites (the LSM's amplification, maybe 8 to 20 with leveled). Key-value separation removes the compaction factor but adds a blob write (2 total before GC). Making the Raft log the value log would remove that last extra write: 1 write (plus GC relocation).

### 8.2 XLL: Cross-Layer Log (Shawger, Jhingran, Arpaci-Dusseau x2, NSDI 2026)

Read in full. Source: https://www.usenix.org/conference/nsdi26/presentation/shawger .

- **System**: TiKV 5.4 modified so that Raft entries and committed values share one append-only log ("XLL"). Raft-LSM and KV-LSM both store **locators** (an 8-byte offset plus 8-byte length) into it instead of values. The Raft layer's append returns the entry's offset (a "nameless append", no coordination), recorded in an in-memory `KeyManager` map; at apply time the state machine computes each value's offset as entry offset plus the byte offset of the value inside the protobuf. Raft-LSM and KV-LSM WALs are disabled.
- **Targeted reads**: Protobuf cannot be read at a field without deserialising the whole message, so they patched the Rust protobuf compiler to emit per-field offsets. Without that, reads cost 7x more data and 36x more CPU ("XLL-SR").
- **Crash recovery**: each Raft entry is appended and fsynced before it is added to Raft-LSM; recovery has two phases: replay the log tail past the last flushed Raft-LSM entry into Raft-LSM, then re-execute commands from the last applied index (flushed atomically with the data) into KV-LSM. It relies on file-system prefix consistency (ext4 ordered mode) and says checksums could be added, not needed for correctness. **[analysis]** Zeta requires checksums (R-STOR-1).
- **GC** (4.2.3): a sequential scan, every two seconds, over the tail of the log. A Raft entry is garbage if its index is at or below the **persisted** applied index *and* none of its values is still referenced by KV-LSM; liveness is checked by a KV-LSM lookup per key comparing the stored offset to the position in the entry. Live entries are appended at the head, the key's locator updated in KV-LSM, then the tail is freed with `fallocate` and old Raft-LSM entries deleted. They flush the KV-LSM memtable before GC so the persisted applied index is current. GC is only evaluated on a write-only YCSB LOAD with 16 KB records and a simulated "live fraction": with 100% live data throughput is reduced but still well above TiKV; write latency unchanged. **No realistic GC workload, no tail-latency percentiles.**
- **Testbed**: five CloudLab r6615 nodes (AMD 9354P, 32 cores, 192 GB RAM, two 800 GB NVMe SSDs, 100 GbE), three-node TiKV plus two client nodes, all data on ext4, memory capped at 32 GB by cgroups, datasets 50 and 100 GB, 1 KB and 16 KB records, go-ycsb.
- **Results**:
  - Write amplification of TiKV-XLL is 1 to 2% above the data size on 64 to 256 MB loads (no compaction), 73% lower than TiKV; CockroachDB and etcd were also at least 2x.
  - YCSB load throughput about 2.9x TiKV for 1 KB records and about 3.2x for 16 KB, up to 5.5x on a write-only workload; against their own "separation only" ablation (two separate logs for Raft and KV, XLL-SO) XLL adds a further benefit that is mostly visible with large values.
  - Reads match the separated design when targeted reads are used; on NVMe, reads are not improved by separation, on SATA SSD they are.
  - Scans: no prefetch implemented; a single-threaded iterator still beat TiKV on YCSB E because of faster Seek.
  - Crash tests: six injected failure points, 10 repetitions each, all keys read back.
- **Limits** (the authors'): single configuration, no checksums, no tail latency, GC heuristic is a fixed 2 s timer, entries must be stored in a format that exposes value offsets, TiKV stored in range-partitioned regions *by key count* because LSM size no longer reflects region size.

### 8.3 Nezha (arXiv 2603.09122, 2026)

Source: https://arxiv.org/html/2603.09122 (tool summary, **[unverified]** in detail).

- "KVS-Raft": the leader appends the Raft entry, writes key, value and (term, index) to a **ValueLog** once, and applies only the **file offset** to the state machine kept in RocksDB. They claim the value goes from at least three writes to one.
- Three storage modules: Active Storage (unordered log files plus RocksDB key to offset), New Storage (fresh log and RocksDB taking all traffic while GC runs) and Final Compacted Storage (a sorted ValueLog with hash index; doubles as the snapshot for follower catch-up). Three GC phases (pre, during, post). Recovery resumes GC from the last key written to the sorted file.
- Testbed: three nodes, Xeon E5-2603 v3, 64 GB RAM, 2 TB SSD, 10 GbE, Go 1.19, a 7.5 K-line prototype. Baselines: Raft+RocksDB, PASV, TiKV (not etcd), Dwisckey, LSM-Raft. Keys 10 B, values 1 KB to 256 KB.
- Averages vs original: put throughput +460%, put latency -59%, get throughput +12.5%, scan throughput +72.6% (but **Nezha-NoGC is 21% slower on gets and 40% slower on scans**: the gain depends on GC having produced the sorted file), recovery time about 33 to 35% shorter. Only averages reported, no tail latency, no measured write-amplification figure; claims a TLA+ proof not included in the paper. It also cites PASV, PALF and LSM-Raft as related.

**[analysis]** Nezha's design is closer to a periodic full rewrite (a compaction of the whole log into a sorted file plus a new epoch) than to incremental GC; with 40 to 80 GB thresholds in its tests it will produce large bursts of I/O, not a bounded budget. Useful as a reminder that the sorted file doubling as snapshot is attractive, not as a design to follow.

### 8.4 Other lineage

- **PASV** (FAST 2022, Huang et al.): removes the storage-engine WAL in MyRocks because the SQL binlog already persists the data (epoch-based passive persistence, partial recovery). The analogue of what Zeta already does; does not address the value copy at flush and compaction. Described only from its abstract and secondary notes **[unverified]**.
- **TiKV roadmap** items found on a fork: "Remove KV RocksDB WAL, use Raft log as WAL of the state machine engine" and the Raft Engine's purge rule that only log entries below the persisted apply state may go. TiKV itself separates the *Raft log store* (Raft Engine) from the KV store and uses Titan only on the KV side, so it does not share values. See `research/tikv.md`.
- **CockroachDB/Pebble** separates the Raft log's smaller values from the main store in its blob files "even when smaller" because the Raft log is rarely read (the 25.4 blog). Whether the Raft log lives in the same Pebble store or a separate one is not stated in what I read **[unverified]**; either way this is a different use of the same mechanism (separate because rarely read), not sharing values with the state machine.
- **Log-is-the-database** designs (Kafka and Redpanda partitions, BookKeeper entry logs with an index, Corfu/Tango shared logs, Delos' virtual log, Aurora's log shipping): in these the log segments are the durable store and an index maps keys or offsets to positions. They are the right lineage for "log as value store" but all treat the *log as the system of record*, with compaction/tiering as the GC, rather than layering a second LSM on top.
- **OceanBase PALF** (VLDB 2024) is a Paxos-replicated WAL as a system component; its 2026 Bacchus follow-up uses it as the shared log for an LSM engine on object storage. Secondary description only **[unverified]**.

### 8.5 What this would mean for Zeta **[analysis]**

Zeta's log is **shared by every range on a node**, compacted after each 64 MiB checkpoint, capped at 1 GiB and the leader compacts past stragglers (snapshots handle those). To make it a value log:

1. **Retention inverts.** Today a log segment can be deleted once every range on it has checkpointed past it. If values are referenced by the engine, a segment is deletable only when every value in it is dead or relocated. A single live 1 KiB value pins a 64 MiB segment. You need relocation (GC) exactly as in XLL, which means the log must hold two kinds of record, Raft entries and relocated values, and truncation can no longer be a simple index prefix per range. This changes the on-disk format of the log (human-gated, and R-STOR-2 versioning applies).
2. **One log, many ranges.** Garbage is per range (a range that stops receiving writes keeps old segments alive; this is the same "who is holding log segments" problem as Raft Engine's purge). XLL and Nezha both evaluate a single Raft group per node. With thousands of ranges per node, liveness bookkeeping is per segment per range.
3. **Reads need value addressability.** Zeta controls its log format, so it can lay each entry out as header, op table (key, value length, value offset), then value bytes, with a CRC per value. This removes XLL's patched-protobuf complexity and makes a pointer `(segment id, offset, length, crc)` of about 16 to 20 bytes enough. **This format work is cheap now and expensive later.**
4. **Followers and snapshots.** Each replica has its own log and its own pointers; a follower that installs a snapshot gets values, not pointers, and writes them into its own log (as a relocated-value record). Zeta's snapshot is a full dump of the engine; with pointers it must dereference every value (a scan with random reads), which is slow for a 256 MiB snapshot unless values are mostly sequential.
5. **Savings relative to the simpler alternative.** The alternative, blob files written at apply or flush time (BlobDB style), writes the value once more (2 writes in total). The marginal gain of XLL over such a separation-only design was visible mainly for large values (16 KB) in the XLL paper; at 1 KB it is a smaller increment over what separation already gives. Expected value write amplification, **[analysis]** rough: current leveled engine around 1 (log) + 1 (flush) + compaction (order 8 to 15 for a dataset of several levels) = 10 to 17; blob files at flush: 1 + 1 + under 1 for keys + 1 to 1.5 GC = 3 to 4; raft log as value store: 1 + GC relocation 0.5 to 1.5 + under 1 for keys = 1.5 to 3.5.
6. **Determinism and risk.** Nothing here needs more than the injected file system. The risk is correctness: crash between log append and engine tag, GC relocation racing with Raft truncation, and conflicting-suffix truncation of uncommitted entries. All are simulator-friendly (the simulator already crashes mid-write), but this is "consensus and replication logic" in CLAUDE.md terms and needs human approval.

Verdict: the idea is sound and has now two independent prototypes, but both are single-group, no-checksum, mostly synthetic-GC. For Zeta it is a second-stage optimisation that is only worth taking *after* the cheaper separation-only design has been measured to be worth it. What to do now is make the log record format value-addressable. See §10.

## 9. Benchmarks and how Zeta could run them itself

Published numbers are summarised above, each with its testbed. None is on a Raft-replicated node with sustained overwrite plus tail percentiles, and none on 1 KiB values with a shared multi-group log.

Ways to try separation without writing it ourselves first:

- **RocksDB BlobDB**: through the `rocksdb` Rust crate (https://crates.io/crates/rocksdb , Apache-2.0; it compiles RocksDB with a C++ toolchain, which Zeta's existing RocksDB comparison already needs). Blob options (`enable_blob_files`, `min_blob_size`, `blob_file_size`, `enable_blob_garbage_collection`, `blob_garbage_collection_age_cutoff`) are in RocksDB's `options.h`; whether each is exposed by the Rust crate version in use must be checked **[unverified]**. Or run `db_bench` with `--enable_blob_files=1 --min_blob_size=... --enable_blob_garbage_collection=1` in a Linux container (db_bench ships with RocksDB). This is the quickest way to get write amplification and p99 numbers for the Zeta workload with comparable settings (WAL disabled to match the Raft-log-only design, compression off, same memory budget, leveled).
- **Titan**: needs the TiKV RocksDB fork (see titan note); only through TiKV or its build; not recommended as a standalone benchmark target.
- **Badger**: `badger benchmark write` and `badger bank` exist in its CLI **[unverified]**; Go only. Useful as a sanity check of the WiscKey result on Zeta's hardware, not as a competitor.
- **fjall / lsm-tree** (Rust): newer versions advertise key-value separation ("blob tree") **[unverified]**; since Zeta's note already found fjall slower than both engines, it is not a good baseline.
- **Fair comparison settings** with Zeta: no engine WAL (RocksDB `disableWAL`, with `atomic_flush` if multiple column families), compression off, equal block cache, a dataset larger than RAM so the device matters, sustained overwrite for long enough that GC runs (minutes at least; measure p99 and p99.9 and the space trace), and a 4 KiB and 1 KiB value case. **Zeta's current published figure (1 M keys of 1 KiB on 2 GiB) fits in the page cache, so it understates the benefit of any write-amplification reduction.** Run the comparison with the dataset at 3 to 5 times RAM.

## 10. What Zeta should take (ranked)

1. **Measure before building: write amplification and disk-bound behaviour at 1 KiB and 4 KiB.** Evidence: all separation wins are on write-bound runs; Zeta's figures (378 to 412 k overwrite ops/s versus RocksDB 438 to 475 k) come from a dataset that fits in page cache. Effect: decides whether anything below is worth it. Effort: small (counters on bytes written by flush and compaction, a larger dataset run). No format change.
2. **Make the Raft log record format value-addressable now, whatever is decided.** Entry layout: header, per-op table of (key length, value length, value offset), per-value CRC-32C, values contiguous. Evidence: XLL had to patch the protobuf compiler to get this; Zeta can do it for free before the format hardens. Effect: no performance change today; keeps the option of pointers into the log (XLL/Nezha) and also helps reading values of long Raft entries without full decode. Effort: low. **Changes the on-disk format of the log: human-gated, and cheapest before the first release.**
3. **If measurement says yes, separate values by a BlobDB/Pebble-style blob file written at flush**, GC driven by compaction with liveness known from the files (per-SST reference counts or bitmaps, as Pebble) and a bounded GC budget per tick. Evidence: BlobDB blog (write amp 1.4 to 1.7 vs 6.1 to 6.8; 2.1 to 3.5x overwrite throughput, 1 KB to 1 MB values), Pebble defaults, Scavenger's warning about index-tree delay. Expected: 2x to 3x lower write amplification at 1 KiB and above, lower compaction stalls; scans regress unless prefetched; space up 10 to 50% until GC (design to cap it). Effort: large (new file type, manifest changes, GC, simulator coverage). **New on-disk format: human-gated.** The threshold must be a constant derived from data (start by trying 512 B, 1 KiB, 4 KiB), not a knob (R-K8S-4).
4. **Never do per-record LSM lookups in GC and never write pointers back.** Evidence: Titan write-back and WiscKey/Badger lookup GC both showed up as the dominant GC cost (Scavenger+ summary, 38% for Titan write index). Effect: avoids GC-induced tail latency. Effort: a design rule.
5. **Parallel value prefetch for scans** (WiscKey) once separation exists, through the injected I/O interface, bounded depth. Evidence: WiscKey needed it for small values; XLL found a single-threaded iterator sufficient for short scans but TiKV scans are short. Effect: recovers part of the 36 to 70% scan loss at 256 B to 1 KiB. Effort: medium.
6. **Raft log as value store** (XLL/Nezha) as a later step after 2 and 3 have measured numbers. Expected: one fewer sequential value write (about 1/3 to 1/2 of the remaining write volume at 1 to 16 KiB), at the cost of the retention and multi-range problems in §8.5. Effort: very large; consensus-adjacent; human-gated.
7. **Eagerly separate old MVCC versions** (CockroachDB does this: obsolete non-latest versions go to blob files so the latest versions stay dense). Relevant when Zeta's versioned memtable/SSTs keep history for snapshot reads. Effort: small once 3 exists. **[analysis]**
8. **Adopt Parallax's ratio idea** (key size over record size) to pick the threshold, if a single constant proves wrong across the 100 B to 4 KiB mix. Low effort.

## 11. What Zeta should not take

- **HashKV's hash-grouped segments and reserved space** (per-group over-provisioning does not fit thousands of ranges per node; random writes; small-value scans slow).
- **DiffKV's vTree and Parallax's transient log merge**: research prototypes; complexity far above what 1 to 2x write amplification buys; single implementations (Titan base, a custom C engine).
- **GC by random LSM lookups** (WiscKey as published, Badger).
- **mmap vlog files** (Badger): breaks the simulator (see badger note).
- **Nezha's whole-store GC epochs** (large bursts, no tail-latency data) and its unverified TLA+ claims.
- **Separating anything below about 256 B**, or index entries.
- **A tunable zoo** (Titan has min blob size, discardable ratio, GC threads, blob cache, level merge, range merge; BlobDB six or more options). Zeta needs one constant and an internal budget.

## 12. Verdict on adopting outright

This note describes ideas, not one engine, so the verdict is per option:

- **WiscKey / HashKV / DiffKV / Parallax code**: research prototypes (LevelDB fork, ustcadsl/diffkv, LSMdb/HashKV, CARV-ICS-FORTH/parallax). None is production-grade, none runs under a pluggable file system and clock, none is in Rust. Not adoptable.
- **BlobDB inside RocksDB** is the only production-grade, supported variant; its adoption question is the RocksDB question (see `research/rocksdb.md`): C++ dependency, threads and time not injectable, WAL optional (it can be disabled), Apache-2.0/GPL-2.0 dual licence. Possible as a *comparison* target, not as the engine.
- The ideas are small enough to implement ourselves inside Zeta's LSM, and the simulator can cover them. That is the recommendation, conditioned on step 1 of §10.

## 13. What Zeta measured (update, 2026-12-18)

Zeta built blob files written at flush, with garbage collected by
compaction (E-0102); its own numbers on one node, 2 CPUs, 1 KiB values
**[measured]**:

- Writes: W2 at 16 in flight +8.5% throughput, storage writes -37%; W3
  (updates, garbage collection active) even, storage writes -35%, disk
  use about +30%.
- Reads: point reads -2%, an index scan of 100 records about -10%, the
  mixed W5 -6%. Caching each value on its own cost far more (W4 -38%,
  W5 -25%): a cold value was its own disk read. Caching blob files in
  32 KiB regions, with a scanning cursor keeping its last region, took
  most of that back. This matches section 7: separation pays for writes
  and costs reads near 1 KiB.

## Sources

- WiscKey, FAST 2016: https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu ; extended TOS version https://research.cs.wisc.edu/adsl/Publications/tos17-lu.pdf ; summary https://codito.in/paper-wisckey-separating-keys-values/
- HashKV, ATC 2018: https://usenix.org/conference/atc18/presentation/chan ; https://arxiv.org/abs/1811.10000 ; code https://github.com/LSMdb/HashKV
- DiffKV, ATC 2021: https://www.usenix.org/conference/atc21/presentation/li-yongkun ; code https://github.com/ustcadsl/diffkv
- Parallax, SoCC 2021: https://arxiv.org/abs/2106.03840 ; code https://github.com/CARV-ICS-FORTH/parallax
- Scavenger and Scavenger+: https://arxiv.org/abs/2508.13909 , https://arxiv.org/abs/2508.13935
- RocksDB BlobDB: https://rocksdb.org/blog/2021/05/26/integrated-blob-db.html , https://github.com/facebook/rocksdb/wiki/BlobDB
- XLL, NSDI 2026: https://www.usenix.org/conference/nsdi26/presentation/shawger
- Nezha: https://arxiv.org/abs/2603.09122 ; code https://github.com/Dshuishui/Nezha
- PASV, FAST 2022: https://www.usenix.org/conference/fast22/presentation/huang ; PALF, VLDB 2024: https://www.vldb.org/pvldb/vol17/p3745-xu.pdf
- CockroachDB value separation: https://cockroachlabs.com/blog/value-separation-pebble-optimization , https://cockroachlabs.com/blog/value-separation-cockroachdb-25-3-improved-performance
