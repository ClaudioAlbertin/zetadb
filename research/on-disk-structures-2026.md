# On-disk structures beyond those in other notes (2024-2026)

Date: 2026-12-21. Workload: ordered keys with composite prefixes, MVCC with a short history window, point reads, 100-record range scans, secondary indexes, values 100 B to 2 KiB, NVMe, strict p99.9 goals.

Marking: [unverified] = could not verify from a fetched page (taken from a search snippet or abstract-only page, or not fetched). [analysis] = my reasoning, not a source.

Notes on sourcing: several full PDFs (Jungle, WipDB, TSB-tree, FAST'27 eBay) returned raw binary through the fetch tool and could not be read. For those, the facts below come from landing pages, abstracts or search snippets, and are flagged as such.

---

### 1. Tidehunter: WAL as the permanent value store, with small lazily-flushed key index

- Design: the write-ahead log is the permanent store for values and is never rewritten. Small, lazily flushed index tables map keys to WAL positions. Writes are lock-free (atomic allocation, parallel copy). An optimistic index exploits uniform key distributions for single-round-trip lookups. Epoch-based pruning reclaims space without blocking writes. Value compaction is eliminated. Source: https://arxiv.org/abs/2602.01873
- Headline numbers (1 TB dataset, 1 KB values, uniform keys): 830K writes/s, 8.4x RocksDB and 2.9x BlobDB; point queries 1.7x; existence checks 15.6x. Source: https://arxiv.org/abs/2602.01873
- Testbed: hardware and SSD model not given on the abstract page. [unverified]
- Venue: arXiv preprint submitted 2 Feb 2026. A search snippet lists it as VLDB (PVLDB vol 19). Source: https://www.vldb.org/pvldb/vol19/p3786-zablotchi.pdf (search result) [unverified as VLDB from a fetched page]
- Gain for us: values never move, so value write amplification is near 1. Strong for 100 B to 2 KiB values.
- Cost for us: the index is tuned for uniform keys. Our composite prefixes and 100-record scans will be skewed and range-heavy, and the design says nothing about range scans, MVCC version chains or secondary indexes. [analysis]
- Recommendation: a value-log idea worth borrowing for a "values never rewritten" path, not a full engine. [analysis]

### 2. Jungle: a COW B+-tree per sorted run with a separate value log

- Design: replaces each sorted run in an LSM with a copy-on-write B+-tree that holds keys and references, with values appended to a separate log. The paper tunes the index between update-optimised and space-optimised forms. Source: https://www.usenix.org/conference/hotstorage19/presentation/ahn (abstract)
- Claim: "significantly reduces update cost with consistent lookup cost." The abstract gives no numbers. [unverified: the full text, which I could not read]
- The eBay README claims 4 to 5 times less write amplification than widely used LSM libraries at similar write performance, with no benchmark conditions. Source: https://github.com/eBay/Jungle (project claim, unverified)
- Features relevant to us: ordered binary keys, sequence numbers, snapshot-isolated iterators, persistent sequence-number snapshots (near-zero creation cost), log-store mode, log truncation by sequence number. Source: https://github.com/eBay/Jungle
- Maturity: 248 stars, Apache-2.0. The README gives no maturity level. Source: https://github.com/eBay/Jungle
- A FAST'27 eBay paper describes operating a Raft-based DB on Jungle. The full text could not be read, so no numbers. Source: https://www.usenix.org/system/files/conference/fast27/fast27spring_prepub-ahn.pdf [unverified]
- Gain for us: a sorted run that is itself a B+-tree gives cheap in-run range scans and point lookups, and a value log with near-zero snapshots suits MVCC. [analysis]
- Cost for us: copy-on-write B+-trees produce more write traffic per run than a flat sorted file. We would need to measure. [analysis]

### 3. UniKV: hash index for hot data, sorted LSM for cold data, with partitions

- Design: the hot, recently written KV pairs get an in-memory hash index. Cold KV pairs stay in a fully sorted LSM. Data locality decides which index applies. Range partitioning splits the store into independent partitions. Source: https://adslab.netlify.app/publication/zhang-unikv-2020 (abstract) and https://www.bohrium.com/paper-details/the-design-and-implementation-of-unikv-for-mixed-key-value-storage-workloads/864966478854619463-2486 (search snippet)
- Extended version: IEEE TKDE 2023. Source: https://www.cse.cuhk.edu.hk/~pclee/www/pubs/tkde23unikv_supp.pdf (search result)
- Headline numbers: the abstract only says it "significantly outperforms" LevelDB, RocksDB, HyperLevelDB and PebblesDB under mixed read-write loads. No figures were visible. Testbed: [unverified].
- Gain for us: point reads of hot keys skip LSM levels, which helps p99.9 on the read path. [analysis]
- Cost for us: the hot tier needs the same version history, and scans must merge two indexes. MVCC interaction is not discussed on the pages I read. [analysis]

### 4. WipDB: write-in-place buckets that mimic bucket sort

- Design: partition the key space into buckets and manage each bucket with a miniature LSM. Write amplification is bounded when the key distribution is stable. Source: search snippet from https://par.nsf.gov/biblio/10297551-wipdb-write-place-key-value-store-mimics-bucket-sort (landing page; abstract field empty)
- Venue: ICDE 2021, pp. 1404-1415, DOI 10.1109/ICDE51399.2021.00125. Source: https://par.nsf.gov/biblio/10297551-wipdb-write-place-key-value-store-mimics-bucket-sort
- Claimed numbers (from the search snippet, unverified): write throughput 3 to 8 times over state-of-the-art stores, about 1 Mops/s on one PCIe SSD, write amplification bounded to about 4.15. Source: search result for "WipDB write-in-place key-value store ICDE 2021 SSD" (unverified; full PDF unreadable).
- No independent evaluation found. [unverified]
- Gain for us: bucket-local LSMs bound compaction scope, which helps tail latency. [analysis]
- Cost for us: the design depends on stable key distributions. Our composite prefixes may not give that, and range scans must cross buckets. [analysis]

### 5. Value separation with liveness bitmaps and rewrite of blob files (Pebble, CockroachDB 25.x)

- Design: values of 256 B or more are separated into blob files by default. Rarely read or latency-tolerant keyspaces are separated even when small. MVCC garbage values are separated eagerly. The SSTable keeps a handle (BlobFileID, ValueLen, BlockID, ValueID). Each SST carries run-length-encoded liveness bitmaps per referenced blob file. A blob rewrite ORs the bitmaps and copies only live values. Referencing SSTs are not rewritten, because a stable ID mapping keeps handles valid. Source: https://cockroachlabs.com/blog/value-separation-pebble-optimization (page updated 13 Jan 2026)
- Headline numbers: about 47% throughput gain on kv0/values=4096 (4 KiB values), and "up to ~50%" in general. Smaller values gain less. Source: same page.
- Known weakness: historical `AS OF SYSTEM TIME` scans read a lot of blob data and can offset the gain. Source: same page.
- Gain for us: value separation at 256 B and up fits our 100 B to 2 KiB range, and separating old MVCC versions cuts the cost of keeping a history window. The liveness-bitmap rewrite avoids rewriting SSTs for GC. [analysis]
- Cost for us: our 100 B values are below the default threshold, and scans would read blob files. The page does not say how MVCC history windows interact with blob placement. [analysis]

### 6. KV-Tandem: unordered value store under a thin LSM key index with "LSM bypass"

- Design: an unordered persistent KVS (XDP) holds values. The LSM holds keys and sequence numbers as an ordered secondary index, with a per-entry bit for versioned mode. Bloom filters record only keys that have versioned entries. Point reads check the memtable and filters, and most gets go straight to the KVS with no LSM I/O. Puts are direct unless a snapshot or older version needs versioned mode. Source: https://arxiv.org/html/2411.11091v1
- Testbed: Dell R750, 64-core Xeon Gold 6346, 503 GB DRAM, XDP Flex1 FPGA, four Samsung PM9A3 SSDs (15.36 TB). 9.2 TB fill, 32 B keys, 1 KB values, uniform and some Zipfian keys. Source: same page.
- Headline numbers vs RocksDB 9.3: random writes about 520K qps (3.5x); mixed 940K vs 430K (3.8x); uniform random reads about 2.5M vs 1.79M qps; single-thread scan 540 vs 690 qps (0.8x); scan with concurrent writes 2.7x with 16 workers; scaling scans peak at 2.1K qps vs RocksDB 16.5K at 16 iterators. Space about 9.3 TB for 9.1 TB of data. Source: same page.
- Limitations stated: scan-heavy workloads are weaker, and frequent or long-lived snapshots force versioned writes (disabling bypass and wasting space). Source: same page.
- Caveat: arXiv preprint submitted Nov 2024, with production use claimed by the authors. Source: https://arxiv.org/abs/2411.11091
- Gain for us: this is the closest fit to a point-read-heavy workload with versioned values and short history. Point reads avoid the LSM. [analysis]
- Cost for us: our 100-record scans are the weak case in their own numbers. Long snapshots are a risk for our history window. [analysis]

### 7. Time-Split B-tree (TSB-tree): historical versions migrated to a separate region on split

- Design: a versioned B+-tree. On a node split, it can split by key or by time. A time split moves older versions to a history node. Records valid at the split time appear in both current and historical nodes (some redundancy). Current data must be on random-access storage. Access to a version arbitrarily far back is logarithmic in the number of versions. Sources: search snippets only, from https://www.cs.bu.edu/fac/gkollios/cs591/tsbtree.pdf and https://patents.google.com/patent/US7747589 (the original 1989 paper was not fetched) [unverified for specifics]
- Backup variant (VLDB 1993) can time-split non-full nodes to get the required versions into history nodes. Source: https://www.vldb.org/conf/1993/P380.PDF (search result) [unverified]
- Gain for us: a short history window would mostly stay in current nodes, and older versions migrate to a cheaper file, so point reads of the current version touch smaller pages. [analysis]
- Cost for us: the redundancy and split policy add write amplification, and scans across versions are logarithmic per key. Secondary indexes would need the same split. [analysis]

### 8. ZKV: write-optimised B+-tree with append-only leaves for ZNS SSDs

- Design: a three-level buffer. The core index Z+-Tree keeps internal nodes in memory and leaves append-only. Source: search snippet from https://ranger.uta.edu/~jiang/publication/Journals/2025/ACM-TACO(ZKV).pdf (listed in ACM TACO vol 23, March 2026, per the search result) [unverified from the fetched page]
- Headline numbers (authors' evaluation, real ZNS SSD, YCSB): up to 3.12x insert throughput and 2.53x read throughput over existing buffered B+-tree stores. Matches RocksDB on writes and WiredTiger on reads in three real-world workloads. No independent replication found. Source: search snippet, same URL [unverified]
- Testbed and workloads beyond "ZNS SSD" and "YCSB": [unverified]
- Gain for us: a B+-tree whose writes behave like an LSM and whose reads behave like a B+-tree. Could suit our mixed point-read and scan profile. [analysis]
- Cost for us: ZNS hardware. We target conventional NVMe, so the zone-append idea would need to be mapped to FDP or plain NVMe. [analysis]

### 9. Per-page logs for a B+-tree on computational storage (VLDB, "Breathing New Life into An Old Tree")

- Design: the single large WAL of a B+-tree is replaced by many small per-page logs. Each is about 4 KiB, highly compressible, and bounded to one page. This relies on drives with built-in transparent compression. Source: search snippet from https://par.nsf.gov/servlets/purl/10515268 and https://mail.vldb.org/pvldb/volumes/17/paper/Breathing%20New%20Life%20into%20An%20Old%20Tree%3A%20Resolving%20Logging%20Dilemma%20of%20%24B%5E%7B%2B%7D%24-tree%20on%20Modern%20Computational%20Storage%20Drives (PVLDB 17(2), pp. 134-147; authors Huang, Shen, Shao, Zhang, Chen)
- Benchmark numbers: not seen. [unverified]
- Gain for us: bounded log size per page gives predictable recovery time, which fits a p99.9 goal. [analysis]
- Cost for us: needs computational storage with transparent compression, which we do not assume. Software compression could replace it, but that is CPU cost on the write path. [analysis]

### 10. "How to Write to SSDs": out-of-place LeanStore with write-amplification cuts

- Design: redesigns in-place B-tree LeanStore to write out-of-place, with optimisations that reduce write amplification in the DBMS and SSD layers. Source: https://arxiv.org/abs/2603.09927
- Authors: Bohyun Lee, Tobias Ziegler, Viktor Leis. Submitted 10 Mar 2026, accepted to PVLDB 2026. Source: https://arxiv.org/abs/2603.09927
- Headline numbers: YCSB-A throughput 1.65 to 2.24x, flash writes per op 6.2 to 9.8x lower. TPC-C (15,000 warehouses) throughput 2.45x, flash writes 7.2x lower. Baseline is the original in-place LeanStore, which is my inference. Source: same page.
- Testbed SSD models: not named on the abstract page. [unverified]
- Gain for us: a B-tree that writes out-of-place gets much less flash wear and tail-latency noise from in-place rewrites, and ZNS/FDP support is described. [analysis]
- Cost for us: a single-engine result on OLTP; it does not address scans on composite keys or MVCC history. [analysis]

---

### Reviewed and not recommended for this workload

- ChameleonDB (EuroSys 2021): targets Intel Optane persistent memory (256-byte write units), not NVMe SSDs. Source: https://www.doi.org/10.1145/3447786.3456237 (search result) [unverified beyond the search snippet]
- Blink-hash (PVLDB 2023): in-memory index with hash nodes inside B+-tree leaves; no on-disk design. Source: https://www.vldb.org/pvldb/vol16/p1235-cha.pdf (search result)
- SuRF / FST and RSCAS: succinct tries as filters or content-and-structure indexes. Useful only as filters. Sources: https://people.iiis.tsinghua.edu.cn/~huanchen/publications/surf-cacm.pdf, https://arxiv.org/pdf/2209.05126 (search results)
- Scavenger+ (arXiv 2508.13935, Aug 2025, listed as accepted by IEEE TC 2025): GC and space-aware compaction for KV-separated LSMs. No numbers or testbed on the abstract page. Source: https://arxiv.org/abs/2508.13935
- RASK (arXiv 2601.14129, Jan 2026): a range-keyed index for cloud block stores. It does not clearly describe an on-disk KV engine. Claims: up to 98.9% memory reduction, up to 31.0x throughput. Source: https://arxiv.org/abs/2601.14129
- No MVCC-aware LSM layout paper from 2024 to 2025 was found in the search (Scavenger+, KV-Tandem and CockroachDB are the closest). Source: search only.

### Cross-cutting tool

- Multi-Queue SSD model (Ransom, Lim, Mitzenmacher, arXiv 2507.06349, Jul 2025): a cost model for NVMe queues that the authors apply to RocksDB, saying concurrency enables counter-intuitive designs. Useful for designing the p99.9 benchmark, but no numbers on the abstract page. Source: https://arxiv.org/abs/2507.06349

### Shortlist to pursue (analysis)

1. KV-Tandem (6) for point-read and versioned-value shape, with a scan-path fix.
2. Pebble blob files with liveness bitmaps (5) for values in our size range and for GC without SST rewrites.
3. Tidehunter-style value log (1) for write-heavy paths, paired with an index that handles range scans.
4. Out-of-place B-tree (10) if we keep a B-tree for the current tier, for flash wear and tail latency.
5. TSB-style history split (7) for the short MVCC window, once the original paper can be read.
