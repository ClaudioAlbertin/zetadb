# Tidehunter (Mysten Labs, for Sui): what Zeta can learn from it

Research note for Zeta (Raft-replicated KV database in Rust, own leveled LSM, no engine WAL, deterministic simulation). Date: 2026-12-17.

## Method and confidence

Read: the arXiv HTML of Chursin, Kokoris-Kogias, Orlov, Sonnino, Zablotchi, "Tidehunter: Large-Value Storage With Minimal Data Relocation" (arXiv 2602.01873, Feb 2026; also in PVLDB vol 19, https://arxiv.org/abs/2602.01873). I read the first 100,000 of 118,525 characters through a summarising tool; I did not read the last 18,000 (probably related work and conclusion) and did not read the source code. Numbers are the authors' own. Mysten Labs is the vendor and the Sui deployment evidence is from the same team, so treat it as a vendor benchmark. The Sui blog post (https://blog.sui.io/tidehunter-rearchitecting-blockchain-storage-scale/) was seen only as a search excerpt. **[analysis]** is mine.

## 0. Overview

```mermaid
flowchart TD
  W["write(key,value)"] --> S1["1. atomic counter reserves space in the WAL (one synchronous step)"]
  S1 --> S2["2. writer copies entry into mmap'd WAL region (parallel, no lock)"]
  S2 --> S3["3. writer updates in-memory Large Table cell (key to WAL position)"]
  S3 --> WF["WAL files = THE permanent value store (values never rewritten by compaction), async controllers: track completed positions, finalise maps, fsync, delete obsolete WAL files"]
  LT["Large Table: keys hashed/prefixed into CELLS, cell state: Empty | Loaded | Unloaded | DirtyLoaded | DirtyUnloaded (working set may exceed RAM), dirty cell index flushed lazily, append-only, then pointer swung atomically, on-disk index: sorted array of 40-byte entries (32 B key + 8 B WAL position)"]
  LK["lookup: LRU cache to bloom filter to Large Table cell index to read value from WAL, optimistic index: estimate byte offset from key value (uniform keys), read an ~800-entry (~32 KB) window"]
  SN["snapshots store only positions, recovery = load snapshot + replay WAL from the replay point"]
  RL["relocation: re-append live entries, delete whole old WAL files (space only, affects no read latency)"]
```

## 1. Architecture (source: the paper, via summary)
1. **WAL as storage.** Values are written once. Only small index tables map keys to WAL offsets. This removes value compaction, so write amplification is close to 1 for values; Sui reports 10 to 12x with RocksDB (blog excerpt, **[unverified]**).
2. **Write path.** One atomic counter allocates WAL space; clients write to an mmap region and update the Large Table in parallel. Durability: survives process crash once the mmap write completes; surviving kernel crash depends on the async fsync, unless the caller asks for an explicit flush. **[analysis]** This is weaker than Zeta's "acknowledge only after fsync on a majority", but Tidehunter's fsync control is explicit, so not a blocker.
3. **Batches and deletes.** Atomic batches use a batch-start marker with an entry count so recovery can detect partial batches. Deletes are tombstones; the higher WAL position wins.
4. **Keys.** Uniform keys (hashes) use a fixed array of cells; prefixed keys use a growing B-tree of cells. The optimistic index relies on uniform keys, typically converging in one to three reads.
5. **Relocation.** Done at file granularity with a compare-and-set against the last processed position, so relocated entries cannot overwrite newer writes; takes an application filter callback (to drop dead data).
6. **Size.** About 14,000 lines of Rust, about 160 unit tests, about 8 background threads plus flushers.

## 2. Benchmarks (authors', vendor)

Hardware: OpenMetal bare-metal, 2x Xeon Silver 4510 (24 cores/48 threads), 256 GB RAM, one 6.4 TB NVMe. Baselines RocksDB and BlobDB. Method: fill to 1 TB with 32-byte keys, 10 minutes cool-down, 10 minutes measurement; value sizes 64 B, 128 B, 1 KB; uniform and Zipfian access. Durability settings of the baselines were not visible in the part I read **[unverified]**.

| Workload (1 KB values, uniform) | Tidehunter | RocksDB |
|---|---|---|
| writes | 830 k ops/s | 8.4x RocksDB (about 99 k, derived), 2.9x BlobDB (about 286 k, derived) |
| gets | 392 k | 227 k |
| exists | 3.55 M | about 15.6x lower |
| reverse iterator | 400 k | 122 k |
| 50/50 mixed gets | 616 k | 193 k |
| skewed read-only gets | 3.98 M | 4.07 M (even) |

Small values: at 64 B RocksDB wins writes (about 500 k vs 255 k) and uniform gets (223 k vs 88 k); at 128 B writes are even (437 k vs 430 k). Relocation on a delete-heavy 1 TB set: storage 1148 GB down to 335 GB (uniform) at 3 to 4% throughput cost; under skew 1157 to 933 GB. Sui, 150 geo-distributed machines, 6,000 TPS synthetic load: RocksDB disk writes 1 to 4 GB/s and latency degrading over hours; Tidehunter latency stable with disk traffic under 100 MB/s; later 8,500 TPS for five hours. Status January 2026: Sui devnet and some testnet full nodes. No tail-latency percentiles in the portion I read. The authors do not claim iteration is as good as a sorted LSM; ordered scans are not the point.

### How Zeta could benchmark it
The code is Rust; I believe it lives in the Sui repository (MystenLabs) with Apache-2.0 licence **[unverified: not checked]**. It needs mmap and its own threads, so a Docker Linux run with the repo's bench tool is the route; a wrapper crate to Zeta's bench harness would be needed. Fair comparison needs 1 KiB values, hashed 32-byte keys (otherwise it is penalised), explicit fsync on each commit batch, the same cache size.

## 3. What Zeta should take (analysis)

Tidehunter's setting differs from Zeta's in three decisive ways: it assumes uniformly distributed (hashed) keys and gives up sorted scans; it assumes large values (gain appears at 1 KB and up, and reverses at 64 B); and it keeps its own WAL as the store. Zeta has Raft log as WAL, sorted keys within a range, and often small values (ledger rows).

1. **Key-value separation for large values** (WiscKey/BlobDB style; Tidehunter is the strongest recent evidence that it pays at 1 KB). Evidence: 8.4x write throughput, write amplification near 1 for values. Effect: big for values of 1 KiB and above; nothing for small values; scans need value fetches. Effort high; changes on-disk format (human approval). Do not do before a measurement shows write amplification binds at Zeta's real value sizes. Zeta's 1 KiB benchmark is in the range where it could help, but its measured overwrite gap to RocksDB is only 10 to 20%.
2. **"Positions only" snapshots and recovery from a replay point.** Zeta already has this idea: the applied Raft index is the durable tag. No change.
3. **File-granularity space reclamation with a liveness callback.** Applicable if values ever move out of the LSM. Park.

## 4. What Zeta should not take
- The WAL-as-store design directly: Zeta's Raft log is per node and shared across ranges, truncated after snapshots; making it permanent would couple range placement, rebalancing and log retention to value storage.
- The optimistic hash index: Zeta needs ordered scans (11 to 13 k 100-key scans/s today).
- mmap-based writes with deferred fsync: breaks the simulator abstraction and Zeta's durability rule.

## 5. Verdict on adopting outright
No. New (2026), one production adopter, point-lookup oriented, no sorted range scans of the kind Zeta supports, own WAL and durability model, mmap and its own threads (so no deterministic simulation without rework), weaker on small values. Valuable as evidence for key-value separation, and as an example of how Sui's workload (large values, hashed keys) differs from Zeta's.
