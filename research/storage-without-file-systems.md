# Storage systems that left or reshaped the file system: BlueStore, SeaStore, Aurora, Socrates, X-Engine, SpanDB, DAOS

Gathered by a small model through the web and checked only in part; many figures come from abstracts or search snippets and are marked as such. Re-check any figure against its source before it enters the spec.

Date: 2026-12-21. Web research only; nothing cloned, built or run. Sources were fetched where readable. Facts from search snippets or memory are marked [unverified]. My reasoning is marked [analysis]. Already covered in depth in `research/` and not repeated: RocksDB, MyRocks, Postgres, Pebble, ScyllaDB, InnoDB, Bf-tree, Aurora quorums (`quorums-and-clocks.md`), WiscKey value separation, and the SSD notes.

Fetch quality: the CMU PDF of the SOSP 2019 paper, the Socrates PDF, and the X-Engine PDF returned binary or timed out. The ;login article gave only its introduction. The numbers below come from abstracts, the Alibaba blog, and the SpanDB abstract.

## 1. Ceph BlueStore and the SOSP 2019 paper (Aghayev et al.)

- **Why they left the FS.** Ceph's FileStore ran on local file systems for about 10 years. The authors report that this "always leaves significant performance on the table" and adds "accidental complexity". Their three problems: a zero-overhead transaction mechanism is hard on a FS; local metadata performance leaks into the distributed layer; and new hardware arrives slowly through a FS. Source: https://usenix.org/publications/login/mar20/aghayev (introduction only).
- **Mechanisms [unverified, from memory of the paper].** A raw-device allocator; object metadata in RocksDB on BlueFS, a minimal FS that exists only for RocksDB; small overwrites are deferred, written into the RocksDB WAL and applied later; large writes go to newly allocated blocks (copy on write), so there is no data journaling. The FileStore double write is gone.
- **Measured.** The fetched text gives only "outperformed back ends built atop file systems" and 70% of production users adopting it. Exact throughput and write-amplification numbers were not readable [unverified].
- **Costs.** RocksDB on BlueFS and its compaction interacting with the FS allocator; metadata overhead in RocksDB; checksums and space amplification, covered in the later TOS paper. None of this was readable, so it is [unverified].
- **[analysis] For Zeta.** BlueStore is the closest precedent for what Zeta is weighing: the raw-device log and engine, with an LSM used for metadata. Take the rule, not the layering. Zeta has one WAL, so a second LSM for metadata is needless. Keep the deferred-write idea in one form: a small blob value goes into the Raft log record only, and the large value is written once to a new location. Expected effect: removes the FS double write that inflates device writes; the magnitude depends on the value-size mix.

## 2. Ceph SeaStore / Crimson

- **Status.** Crimson is a tech preview. Red Hat Ceph Storage 9.0 is the first release to ship Crimson with SeaStore as the object store. SeaStore is "in early stages" for cephadm. Source: https://docs.redhat.com/en/documentation/red_hat_ceph_storage/9/html/administration_guide/crimson (search snippet).
- **Design.** Seastar, shared-nothing, one reactor per core; SPDK for user-space NVMe. Two backend types: RANDOM_BLOCK for NVMe (overwrites allowed), and ZBD for ZNS SSD or SMR HDD using a segmented layout. Source: https://docs.ceph.com/en/umbrella/_sources/dev/crimson/seastore.rst.txt (snippet).
- **Segment cleaner.** A background task inside the reactor picks a segment, relocates all live extents, then reuses it. A ZNS-style rule: written extents are never overwritten in place. Source: SeaStore docs and 2022 slides (snippet). The slides are dated.
- **Measured.** Not found.
- **Costs.** Still tech preview after roughly 6 years. The cleaner is the place where write amplification hides. The design is also tied to Seastar, which Zeta does not use.
- **[analysis] For Zeta.** The cleaner rule ("relocate all live data before reuse") is the same as Zeta's blob-file GC. The lesson is to put its cost in the LSM's compaction budget (R-LAT-3) and track cleaner write amplification as its own metric. ZNS is not available on the target hardware, so skip it. A raw NVMe path is worth it only after the log experiment shows FS overhead is the bottleneck.

## 3. Amazon Aurora (SIGMOD 2017) and Microsoft Socrates (SIGMOD 2019)

- **Aurora, verified abstract** (https://www.amazon.science/publications/amazon-aurora-design-considerations-for-high-throughput-cloud-native-relational-databases). The design "pushes redo processing to a multi-tenant scale-out storage service". Network traffic falls, recovery is fast, storage nodes agree on durable state asynchronously, and the service ran 18 months in production. No I/O percentages were on the page.
- **Aurora numbers [unverified].** Six copies over three AZs, 4/6 write and 3/6 read quorums. The vendor's SysBench claims are several times MySQL. These are not Zeta-comparable.
- **Socrates, verified from the table of contents** (https://microsoft.com/en-us/research/uploads/prod/2019/05/socrates.pdf). Four tiers: a primary compute node, XLOG (the log service), page servers that apply log records to keep their slice current, and XStore as durable and backup storage. Experiments: production CDB mix, caching behaviour, update-heavy log throughput, and XIO versus DirectDrive. The numbers were not readable.
- **Socrates secondary figure [unverified].** A Microsoft dev blog reports log throughput of 89.8 MB/s against 56.9 MB/s for the full-replica design under update-heavy load. Not checked against the paper.
- **[analysis] For Zeta.** The point that transfers is the separation of the synchronous log from the asynchronous page materialisation. Zeta already does this: the fsynced Raft log is the only commit-path write, and the LSM flush and compaction run off it. Two things to borrow: (a) a page server that applies the log can serve reads from a versioned state without the primary writing pages; for Zeta that means the state machine on each node is rebuilt from the log, which it already is; (b) a checkpoint in shared storage is an object write, not a log write. Expected effect: no new write path, only a clearer rule that nothing but the log is fsynced on commit.

## 4. Alibaba X-Engine (SIGMOD 2019) and PolarDB

- **Design, verified from the Alibaba blog** (https://www.alibabacloud.com/blog/when-databases-meet-fpga-achieving-1-million-tps-with-x-db-heterogeneous-computing_594147). LSM engine behind X-DB. Compaction tasks split into data-block-sized units. L0 to L1 compaction can touch several blocks because L0 ranges overlap. Hot/cold separation: about 99% of reads hit data written in the last seven days; cold data is recompressed and moved to HDD. Data reuse (copying unchanged blocks instead of rewriting them) is claimed in the abstract [unverified detail].
- **Testbed** (same blog): 64-core Xeon E5-2682 v4, 128 GB RAM, Xilinx VU9P FPGA, 40 GB memtable, 40 GB block cache.
- **FPGA results** (same blog and FAST 2020 abstract, https://www.usenix.org/conference/fast20/presentation/zhang-teng): compaction 2 to 5 times faster, system throughput up to 23% higher, up to 31.7% more transactions per watt versus a tuned CPU baseline. Blog-reported: DbBench write-only +40%, YCSB write-only +40%, TPC-C +10 to 15%, SysBench +40% or more. The blog also says compaction uses about 60% of CPU on SSDs and throughput falls more than 40% during compaction in write-only DbBench.
- **Costs.** FPGA hardware, a dedicated pipeline, and failures re-run on CPU. The reuse of blocks fragments the layout, which needs a compaction policy to balance it.
- **[analysis] For Zeta.** Zeta does not have an FPGA, so drop that. The useful parts are (a) compaction work measured as CPU, with a 40 to 60% share, which means the compaction CPU must be isolated from the read and commit threads, and (b) whole-block or whole-file reuse when a level move changes nothing (a trivial move). Expected effect: avoid rewrites on ingest-heavy and level-shift workloads; measure write amplification with and without the move. Do not build a new block layout for it until a profile shows that rewriting is the cost.

## 5. SpanDB (FAST 2021)

- **Design, verified from the abstract** (https://www.usenix.org/conference/fast21/presentation/chen-hao). The WAL and top LSM levels go to a small, fast NVMe SSD. Bulk data goes to cheaper, larger SSDs. WAL writes are parallel through SPDK. Request processing is asynchronous, with polling and less inter-thread synchronisation.
- **Measured, verified from the abstract.** RocksDB throughput up to 8.8 times higher; latency down 9.5 to 58.3%. Against KVell (built for high-end SSDs): 96 to 140% of its throughput at 2.3 to 21.6 times lower latency, on cheaper storage. The testbed was not in the fetched text.
- **Costs.** Two device tiers to provision and fail over; SPDK pins cores and devices in user space. The ACM TOS follow-up adds a file layer (TopFS) for moving data between tiers.
- **[analysis] For Zeta.** The main lesson is the split: the commit-path log on the fastest device, and the engine's upper levels there too. Zeta's log and its state machine already have separate write paths, so this is a test, not a rewrite: put the Raft log on one NVMe and the engine on another, and measure p99.9 commit latency. Expected effect: the log's fsync tail latency is decoupled from compaction. The SPDK part is a larger change; defer it until the log experiment shows the kernel path is the cost.

## 6. DAOS (Intel)

- **VOS design, verified from the release 2.4 README** (https://github.com/daos-stack/daos/blob/release/2.4/src/vos/README.md). Lookup: object, then dkey, then akey, then a single-value or array index. Every update is stored with its epoch. Reads return the newest version at or below the requested epoch. Array values use an extent-validity tree (an R-tree variant over extent and epoch). Aggregation removes hidden versions. Discard rolls back an epoch range.
- **Allocation.** SCM (PMem) holds indexes, metadata and some data. NVMe holds bulk data as SPDK blobs. Crash consistency is a per-thread PMDK undo log, not a WAL. The earlier name "Versioned Block Allocator" did not appear in the README.
- **PMem discontinued.** DAOS 2.4 keeps PMem support and adds a DRAM-backed VOS with a WAL on NVMe, using asynchronous checkpoints, plus metadata-on-SSD as a tech preview. The SC23 workshop slides report metadata performance close to the PMem setup for mdtest stat and read [unverified, from search snippet]. Production numbers were not found.
- **Costs.** Epoch versions grow until aggregation runs; the R-tree lookup is heavier than a point index; the stack is large.
- **[analysis] For Zeta.** Versioned keys (key, epoch) with the newest-visible rule is a clean way to get MVCC snapshots without a separate versions table. Zeta's LSM already sorts by key and sequence number, so the lesson is the aggregation step, which is compaction. The lesson from the PMem loss is to keep the design independent of any one medium: Zeta's engine should not assume persistent memory. Expected effect: none on latency directly; it keeps snapshot reads cheap.

## Lessons for Zeta, ranked

1. **Keep the fsynced log the only commit-path write; push everything else to the background** (Aurora, Socrates, SpanDB). Zeta already does this. Measure that nothing else on the commit path is fsynced.
2. **Measure the FS inflation as a device-write budget**, then decide on a raw log (BlueStore's lesson): the 2.5 to 10 times figure is the trigger, not an opinion.
3. **Split the log and the engine onto separate devices, and test it** (SpanDB). A cheap experiment with a large expected p99.9 effect.
4. **Write the segment cleaner or blob GC cost into the compaction budget, and report it separately** (SeaStore's cleaner, X-Engine's 40 to 60% compaction CPU).
5. **Trivial-move and whole-block reuse in compaction** (X-Engine). Measure write amplification with the move on and off.
6. **Do not put small values in a second WAL** (BlueStore's deferred write idea). Keep the small value in the Raft record only.
7. **Versioned (key, epoch) reads with aggregation as compaction** (DAOS). A clean MVCC design, not a new medium.

## Not done

- The CMU SOSP 2019 PDF, the Socrates PDF, the X-Engine PDF, and the Aurora full paper were not readable. Their BlueStore, Socrates and X-Engine figures are missing or [unverified].
- I did not fetch SeaStore's current cleaner code, PolarDB's later papers, or the DAOS SC23 slides.
- Fresh measurements need the benchmark pause to end, as the user asked.
