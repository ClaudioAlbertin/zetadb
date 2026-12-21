# SSD interfaces, recent LSM work and replicated-log storage (2026): what Zeta can learn

Research note for Zeta (multi-Raft KV database in Rust; one fsynced Raft log per
node shared by thousands of ranges as the only WAL; one shared LSM with blob
files as the state machine; deterministic simulation). Date: 2026-12-21.

This note fills gaps left by `ssd-native-kv.md`, `lsm-research-2015-2026.md`,
`wisckey-and-value-separation.md`, `titan-terarkdb.md` and
`quorums-and-clocks.md`; it does not repeat them. Ideas built on it, ranked,
are in `proposals/ssd-storage-directions.md`.

## Method and confidence

Three research passes using web search and fetched pages. Several paper PDFs
(REMIX, SepBIT, XLL, Tebis, Haas & Leis VLDB 2023) could not be read as text;
their facts come from abstracts and are marked **[unverified]** where the
numbers were not seen. Own reasoning is marked **[analysis]**. Zeta facts come
from reading `crates/zeta-replica/src/log.rs`, `crates/zeta-server/src/logwriter.rs`
and `crates/zeta-core/src/lsm/mod.rs`. Zeta's own measurements made for this
note are in BENCHMARKS.md ("Raft log write path", 2026-12-21).

## 1. SSD interfaces

### 1.1 Durable write latency depends on the drive more than on the software

fdatasync of 16 KB on ext4 (smalldatum, January 2026,
https://smalldatum.blogspot.com/2026/01/ssds-power-loss-protection-and-fsync.html):

| Drive | Power-loss protection | fdatasync µs |
|---|---|---:|
| Samsung PM9a3 (enterprise) | yes | 0.7 |
| Intel D7-P5520 (datacenter) | claimed | 9.8 |
| GCP local NVMe, ext4 | unknown | 28.1 |
| Crucial T500 (consumer) | claimed | 447 |
| Samsung 990 Pro (consumer) | no | 2,783 |

- With power-loss protection (PLP), a flush is acknowledged from
  capacitor-backed cache. Without it, every sync waits for NAND programming.
- Not found: same-drive numbers for O_DIRECT + FUA (`RWF_DSYNC`) against
  fdatasync **[unverified]**.
- A VLDB 2025 study (https://www.vldb.org/pvldb/vol18/p4295-haas.pdf, abstract
  and snippets): host-visible writes are about 15 µs thanks to DRAM buffering
  and NAND programs about 0.5 ms. Erases take several ms and are the main
  source of tail latency, and database WALs are especially exposed. Of five
  similar drive models, two had much worse latency under load **[unverified
  details]**.

**[analysis]** On PLP drives, the fsync term in Zeta's write target
("cross-zone RTT + fsync + 0.5 ms", SPEC §4.1) all but disappears, and the
log's remaining costs are system calls, copies, file-system metadata and
device garbage collection. On consumer drives the sync itself dominates and
group commit is what matters.

### 1.2 Flexible Data Placement (FDP, NVMe TP4146)

- The host tags each write with a placement handle; the drive groups data
  into reclaim units, so data that dies together is erased together.
- CacheLib on FDP (EuroSys 2025, https://arxiv.org/html/2503.11665v1, fetched),
  Samsung PM9D3:
  - device write amplification (DLWA) fell from about 1.3 to 1.03 at 50%
    utilisation, and from about 3.5 to 1.03 at 100%;
  - p99 write latency improved 10× and p99 read latency 1.75× at 100%
    utilisation;
  - the gain disappears once the share of the drive written in one stream
    exceeds the drive's overprovisioning.
- RocksDB on FDP (vendor blogs): Samsung, write amplification 2.95 → 2.02
  (https://semiconductor.samsung.com/news-events/tech-blog/optimizing-rocksdb-write-amplification-on-fdp-ssds/);
  KIOXIA, about 2.2 → 1.0
  (https://www.kioxia.com/en-jp/business/news/2025/20251010-1.html).
  Vendor numbers.
- Linux support: Samsung's NVMe FDP series reached v11 in November 2024
  (https://lists.infradead.org/pipermail/linux-nvme/2024-November/051650.html).
  The maintainers objected
  (https://lists.infradead.org/pipermail/linux-nvme/2024-July/048822.html).
  Whether it is in mainline, and from which release: **[unverified]**.
  io_uring NVMe passthrough can set placement directly.
- ZNS is still maintained (ZenFS, zoned XFS:
  https://www.snia.org/sites/default/files/2025-10/SNIA-SDC25-Hellwig-Zoned-XFS.pdf),
  but FDP is the interface that ships more widely
  (https://arxiv.org/html/2501.00977v1, snippet).

### 1.3 Atomic writes

- ext4 supports single-block atomic writes from Linux 6.13: O_DIRECT,
  `pwritev2(RWF_ATOMIC)`, units given by `statx(STATX_WRITE_ATOMIC)`. It is
  hardware only, with no software fallback
  (https://docs.kernel.org/filesystems/ext4/atomic_writes.html, fetched).
- The block-layer series (John Garry, 2024,
  https://lore.kernel.org/r/20240326133813.3224593-11-john.g.garry@oracle.com)
  maps NVMe AWUPF/NAWUPF to `atomic_write_unit_*` in sysfs. Merge release
  **[unverified]**.
- No published measurement of InnoDB doublewrite or Postgres full-page-write
  savings was found **[unverified]**.
- **[analysis]** Zeta's log records are checksummed and recovery cuts a torn
  tail, so the log does not need atomic writes. Runs and manifests are
  written whole and then synced, so they don't need them either.

### 1.4 io_uring and the NVMe ceiling

- Haas & Leis (VLDB 2023, https://www.vldb.org/pvldb/vol16/p2090-haas.pdf,
  abstract only): one PCIe 4.0 SSD gives over 1M random IOPS; 8 drives give
  at least 10M; existing engines reach a fraction of that.
- io_uring NVMe passthrough measured about 2M IOPS on one core in 2022 patch
  cover letters (https://lore.kernel.org/all/20220805154226.155008-1-joshi.k@samsung.com/,
  snippet; configuration **[unverified]**).

### 1.5 Log on log

"Don't Stack Your Log On My Log" (INFLOW 2014,
https://www.usenix.org/conference/inflow14/workshop-program/presentation/yang,
abstract) argues that a log-structured host layer on a log-structured FTL
multiplies garbage collection. **[analysis]** Zeta's log segments and blob
files are already written sequentially and deleted whole, which is the friendly
case. Mixing short-lived (log, L0) and long-lived (bottom-level runs) data in
the same erase blocks is the unfriendly part, and FDP addresses it.

## 2. LSM work not covered by earlier notes

- **vLSM** (arXiv 2407.15581, 2024, venue unconfirmed,
  https://arxiv.org/abs/2407.15581): blames tail latency on "compaction
  chains". Its fixes are small runs, no tiering at L0, a larger L1→L2 ratio
  and overlap-aware L1 runs. Reports p99 write latency up to 4.8× lower,
  p99 read up to 12.5× lower and write stalls down up to 60%, with similar
  write amplification. Already ranked first in `lsm-research-2015-2026.md`.
  Zeta still compacts all of L0 into L1 at four runs (`L0_TRIGGER`), with one
  background compaction at a time.
- **REMIX** (FAST 2021, https://www.usenix.org/conference/fast21/presentation/zhong):
  a persistent, globally sorted view across sorted runs, so a range scan
  needs no merge heap. Speedups **[unverified]** (PDF unreadable).
- **SepBIT** (FAST 2022, https://arxiv.org/abs/2104.12425): places blocks by
  inferred invalidation time, so cleaning copies less. Deployed at Alibaba
  Cloud. Numbers **[unverified]**.
  **DumpKV** (VLDB 2024,
  https://vldb.org/pvldb/volumes/18/paper/DumpKV%3A%20Learning%20based%20lifetime%20aware%20garbage%20collection%20for%20key%20value%20separation%20in%20LSM-tree):
  lifetime-aware garbage collection of blob files cut GC writes by 26–53% on
  real workloads.
- **Filters**:
  - Chucky (SIGMOD 2021, https://nivdayan.github.io/chucky.pdf): one succinct
    cuckoo filter in place of per-run Bloom filters.
  - Memento (SIGMOD 2025, https://arxiv.org/abs/2408.05625): a dynamic,
    expandable range filter.
  - GRF (SIGMOD 2024,
    https://people.iiis.tsinghua.edu.cn/~huanchen/publications/grf-sigmod24.pdf):
    one probe per range query across all runs.
  - SplinterDB maplets (2025, https://arxiv.org/abs/2510.05518).
  Numbers from abstracts.
- **Lethe** (SIGMOD 2020, https://arxiv.org/abs/2006.04777): bounds how long a
  tombstone may live; much lower space amplification for 4–25% more writes.
- **Compute-bound compaction on NVMe**: AisLSM (arXiv 2307.16693) measured
  CPU at about half of a RocksDB compaction's time **[unverified]**.

## 3. The replicated log and the state machine

- **TiKV raft-engine**
  (https://www.infoq.com/articles/raft-engine-tikv-database, fetched): moved
  Raft logs out of RocksDB into an append-only log with an in-memory index.
  In TPC-C, write I/O fell 23–38% and p99.9 fell 22%. Vendor numbers from one
  run. Zeta already has this design (E-0034).
- **Nezha** (ICDE 2026, https://arxiv.org/html/2603.09122v1, fetched): writes
  the value once, to a value log beside the Raft log, and RocksDB stores
  offsets. Puts were 4.6× faster with 1–256 KB values. Point reads lose 21%
  and scans 40% until GC re-sorts the values. 3 nodes, Go prototype.
- **XLL** (NSDI 2026, https://www.usenix.org/conference/nsdi26/presentation/shawger,
  abstract): a shared log that deduplicates the Raft log and the store in
  TiKV. Write throughput 5.5×, 73% less write amplification. Testbed
  **[unverified]**.
  **[analysis]** Zeta's own log-tree trials (Codex branch, E-0147/E-0148,
  unverified by us) found that once the value index is persistent, tail
  latency and scans lose badly. Both papers report throughput, not p99.9.
- **Leader-only compaction**:
  - Tebis / Talos (EuroSys 2022, https://arxiv.org/abs/2110.09918): the
    primary ships its index to backups. Backup I/O amplification down up to
    3×, CPU down 1.6×, network up 1.3×.
  - RubbleDB (ATC 2023, https://www.usenix.org/conference/atc23/presentation/li-haoyu):
    ships compacted files over NVMe-oF. Up to 1.9× throughput and 93% lower
    tail latency for write-heavy loads.
  Both save follower CPU and read I/O. Neither saves follower write bytes.
- **Erasure-coded consensus**: CRaft (FAST 2020,
  https://www.usenix.org/conference/fast20/presentation/wang-zizhong): about
  66% less storage. FlexRaft (TPDS 2024,
  https://www.cse.cuhk.edu.hk/~pclee/www/pubs/tpds24flexraft.pdf): 45% lower
  commit latency than CRaft. Gains are for large values; no value-size cutoff
  is published.
- **SST shipping for snapshots**: CockroachDB AddSSTable and sideloading,
  TiKV SST snapshots. No published comparison with streaming key-value pairs.
- **Witnesses** (Spanner, Cheap Paxos): vote without holding the state
  machine. No published storage figures.

## 4. What Zeta should take

The ranking, and ideas that go beyond these sources, are in
`proposals/ssd-storage-directions.md`. In short:

1. Treat the file system as part of the log's latency budget. Today's tail
   (E-0105) and the log write amplification measured for this note come from
   file-system metadata and syncs that stall together, not from the device.
2. Shape compaction for the tail (vLSM, SILK) before building any new
   layout.
3. Tag writes with their lifetime (log, L0, deep runs, blob files) so that
   FDP drives can separate them. It costs little and needs no format change.
4. Lifetime-aware blob placement and liveness bitmaps (DumpKV, SepBIT,
   Pebble) for blob garbage collection.

## 5. What Zeta should not take

- ZNS-only designs (ZenFS): FDP gets most of the benefit and needs no
  zone-aware allocator.
- Atomic-write-dependent page formats: nothing in Zeta writes in place.
- Logging values once in the Raft log for small and medium values: the
  measured tail and scan costs outweigh the savings in write bytes
  (`wisckey-and-value-separation.md` §10.4, E-0102).
- NVMe-oF file shipping (RubbleDB): no such fabric in Kubernetes by default.
