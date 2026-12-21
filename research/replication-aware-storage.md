# Storage that exploits replication: compaction offload, durability through replication, log and state deduplication

Gathered by a small model through the web and checked only in part; many figures come from abstracts or search snippets and are marked as such. Re-check any figure against its source before it enters the spec.

Web research only. Nothing cloned, built or run. Existing notes covered and not repeated: Tebis and RubbleDB (ssd-and-replicated-storage-2026.md 3), Nezha and XLL (same), TiKV raft-engine and RFC 0093 (tikv.md), witnesses and erasure-coded Raft (quorums-and-clocks.md), Kafka flush and ISR (kafka.md), fdatasync on PLP drives (ssd-and-replicated-storage-2026.md 1.1), Redpanda acks (redpanda.md).
Markings: **[unverified]** = seen only in a search snippet, a secondary summary or memory. **[analysis]** = my reasoning. Abstract-only figures are noted as such.

## 1. Leader-only compaction, offload

- **Hailstorm** (ASPLOS 2020, Bindschaedler, Goel, Zwaenepoel). Storage engines run on a shared distributed filesystem and offload compaction to less busy nodes. Abstract figures (only the abstract was readable; the PDF is binary here): MongoDB skewed load +60% throughput and up to 5x lower tail latency; range queries up to 22x throughput; OLTP cost savings 47-56%. No compaction-only CPU figure was readable. https://asplos.hosting2.acm.org/wp/wp-content/uploads/2020/abstracts/paper_3_4.html
- **RocksDB remote compaction** (2026 blog on resumable remote compaction, https://rocksdb.org/blog/2026/05/19/resumable-remote-compaction.html). The primary picks input files and sends a serialized input. A stateless worker runs `DB::OpenAndCompact()`, writes output SSTs and returns a result. The primary installs it. Checkpoints are written after each finished output SST, and a retry resumes from the last checkpoint. The post gives no CPU or I/O numbers; it says only "hundreds of gigabytes" of input per job. Divergence: the primary alone decides the output, so a stale or failed worker output is discarded, not merged.
- **eBay FAST '27 deployed-systems paper** (Ahn, Thanka Nadar, Ben-Romdhane). An LSM-derived engine under a replicated distributed DB, with CPU-constrained compaction and "programmable compaction". Abstract lessons: priorities shift to latency stability, predictable recovery and bounded background work. No numbers in the abstract. https://www.usenix.org/conference/fast27/presentation/ahn
- **Divergence and determinism** [analysis]. Shipping or offloading SSTs does not change the state machine (the Raft log is still applied everywhere), so determinism holds at the level of logical content. It does change the physical layout per replica, and the shipped file has to be bound to an applied index and a checksum. Simulation must model file transfer loss, duplication and a worker crash mid-job.

## 2. Durability through replication instead of fsync

- **Redpanda write caching** (vendor blog, https://www.redpanda.com/blog/write-caching-performance-benchmark). With acks=all, the producer is acknowledged after the data is replicated and before the disk write. The text says it reduces CPU by about 10%. On EBS, P99 end-to-end was about 8.5 ms with caching and 113 ms without (9 im4gen.8xlarge nodes, 30-minute OMB runs). NVMe numbers appear only in charts. The text itself says a correlated failure of a majority of brokers hosting a partition could lose a small amount of data.
- **Kafka default**: appends land in the page cache, with no fsync by default; `flush.messages` and `flush.ms` exist but are off by default (see kafka.md).
- **Amazon MemoryDB** (SIGMOD 2024, https://emptysqua.re/blog/review-memorydb/ and https://muratbuffalo.blogspot.com/2024/05/amazon-memorydb-fast-and-durable-memory.html). The primary commits each write to a separate multi-AZ transaction log before acknowledging it, so the in-memory engine is not itself the durability point. The paper claims 11 nines of durability (secondary summary). Whether the log calls fsync is not stated in the material read. It is the closest analogue to Zeta's design: an external, replicated, durable log is the commit point. [analysis]
- **Viewstamped Replication Revisited** (Liskov and Cowling, 2012, https://dspace.mit.edu/handle/1721.1/71763). The protocol persists state through replicated state rather than a local disk, and recovery requires a replica to learn a state at least as recent as its last one. Detail from the abstract and summaries only; the recovery section was not read in full.
- **Risks**:
  - Zheng et al., "Understanding the Robustness of SSDs under Power Fault" (FAST 2013, https://www.usenix.org/conference/fast13/understanding-robustness-ssds-under-power-fault): 13 of 15 SSDs showed failures under power faults, including shorn writes, bit corruption and unserializable writes. Only 3 SSDs plus one enterprise disk met the expected semantics in the 2016 TOCS extension (per search summary, **[unverified]** in detail).
  - Ganesan et al., "Redundancy Does Not Imply Fault Tolerance" (FAST 2017, https://www.usenix.org/conference/fast17/technical-sessions/presentation/ganesan): one local file-system fault can cause data loss or unavailability cluster-wide. The study injects single faults; it does not model correlated power loss. Correlated loss is not measured there.
  - Alagappan et al., "Protocol-Aware Recovery for Consensus-Based Storage" (FAST 2018, https://www.usenix.org/conference/fast18/presentation/alagappan): the CTRL variant of LogCabin and ZooKeeper recovers from storage faults with little overhead. The unmodified systems could lose data or go unavailable. Best paper award.
- **Power-loss protection**: the drive table in ssd-and-replicated-storage-2026.md (1.1) shows that PLP drives make the fsync cost small. [analysis] On PLP drives, fsync-before-ack is cheap enough that the throughput case for quorum-memory acks is weak. Zeta's latency target is best served by fsync on a PLP drive, not by weakening R-STOR-3 or E-0051.

## 3. Deduplicating the Raft log and the state machine

- **Nezha** (ICDE 2026) and **XLL** (NSDI 2026): covered in the replicated-storage note. [analysis] Not repeated here.
- **Kudu** (Apache design docs, https://apache.googlesource.com/kudu/+/refs/tags/1.8.0/docs/design-docs/consensus.md, and KUDU-2195): the replicated consensus log doubles as the tablet WAL. `log_force_fsync_all` is off by default. KUDU-2195 notes that with weaker durability, ordering between the WAL, cmeta and data is not enforced when they are on different disks. Lesson: if Zeta ever splits log and data disks, the ordering must be checked, and the docs are partly out of date **[unverified]**.
- **DLog**: no paper with that name was found. The nearest match is **Delos** (OSDI 2020), a log-structured protocol in which layered engines run as state machines over one shared log **[unverified]**.
- **etcd**: already covered by bbolt.md and etcd.md; nothing new found.

## 4. Lazy apply, witnesses, erasure-coded cold data

- **ELECT** (FAST 2024, https://www.usenix.org/conference/fast24/presentation/ren): an LSM key-value store that replicates hot pairs and erasure-codes cold pairs, with a cold tier. The authors report 56.1% less hot-tier storage overhead than replication, similar read and write performance, and an Alibaba Cloud evaluation against Cassandra. Code: github.com/adslabcuhk/elect. This targets storage cost, not CPU. [analysis] Fit for Zeta: old ledger SSTs, after they stop being hot. Consensus-gated only for the log, not for cold SSTs.
- **Witnesses**: CockroachDB has non-voting replicas, not witnesses. The docs say they do not participate in elections. I found no storage numbers for either CockroachDB non-voters or TiKV witnesses. Gap.
- **Lazy or deferred apply on followers**: no 2023-2026 measured paper found in this pass. Gap.

## 5. 2023-2026 papers on replication-aware LSMs or consensus-aware engines

- **Nezha** (ICDE 2026, arXiv 2603.09122): best match on the consensus-log side.
- **eBay replicated LSM engine** (FAST 2027 prepub, above): best match on the replicated-state-machine side; it is a deployed-systems lessons paper.
- **Lv et al., "Rethinking LSM-tree based Key-Value Stores: A Survey"** (arXiv 2507.09642, 2025): a survey; no replication-specific result.
- **Scavenger+** (arXiv 2508.13935, 2025): space amplification in KV-separated LSMs; no replication.
- No paper matching "replication-aware LSM" by title was found. The search was keyword-based, so this is a coverage gap **[analysis]**.

## Ranked ideas for Zeta

1. **Leader-only compaction with shipped SSTs (Rubble/Tebis model)** as a measured prototype. Cuts compaction CPU from 3x to 1x cluster-wide. Follower write I/O does not drop (RubbleDB), so the gain is CPU and read I/O. Needs a design note first; the wire-level change is human-gated.
2. **Resumable, checkpointed offloaded compaction jobs (RocksDB 2026 design)** as a later option, gated by the zero-config goal.
3. **Keep fsync-before-ack.** The quorum-memory ack (Redpanda write caching, Kafka default) buys about 10% CPU and a large tail gain on EBS, but it breaks RPO=0 and is exactly what FAST 2013 and FAST 2017 make risky. Record as rejected, not as an open question.
4. **MemoryDB-style external durable log as the commit point**: already Zeta's model. Worth checking that its fsync and the replica catch-up path match MemoryDB's behaviour.
5. **Erasure-coded cold SSTs (ELECT)** for old ledger data. Storage saving only; large effort; not before the cold-data story exists.
6. **Power-fault and single-fault injection in the simulator** (Zheng FAST 2013, Ganesan FAST 2017, PAR FAST 2018): inject shorn and lost writes at the log layer, and check that the node repairs from peers. Matches R-VER and CLAUDE.md's Protocol-Aware Recovery gap (building-our-own-consensus.md, item 7).
7. **Kudu's WAL-vs-data ordering warning**: add a check if log and data ever sit on different disks.

## Gaps left open

- Hailstorm and Rubble compaction CPU figures: PDF unreadable here; read the PDFs.
- RocksDB remote-compaction numbers: none published in the blog.
- MemoryDB fsync behaviour and the transaction log internals.
- Lazy follower apply and CockroachDB/TiKV witness storage numbers.
- A proper search for 2023-2026 replication-aware LSM papers beyond keyword matches.
