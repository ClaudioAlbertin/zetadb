# TigerBeetle: what Zeta can learn from it

Research note for Zeta, a distributed key-value database in Rust (multi-Raft, fsynced Raft log as the only WAL, own LSM engine, deterministic simulator). Date: 2026-12-17.

TigerBeetle's LSM storage engine is covered in `research/tigerbeetle-lsm.md`; this note covers the system above it: replication, fault model, simulator, client protocol, data model and the contention argument. Ledgers built on general-purpose databases are in `research/ledgers-on-databases.md`.

## Method and confidence

I read TigerBeetle's own documentation pages (safety, performance, requests, data modelling, transfer reference, reliable transaction submission, system architecture), its VSR internals page and TIGER_STYLE, the Jepsen report on TigerBeetle, the TigerBeetle post about what the fuzzers missed, and a third-party benchmark write-up (SoftwareMill). The PAR paper PDF could not be rendered here, so only its abstract (USENIX page) is verified; the paper's mechanics are from memory and marked **[unverified]**. Statements about why TigerBeetle chose VSR over Raft are not in the docs I read and are marked. My own reasoning is marked **[analysis]**.

Sources:
- VSR internals: https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vsr.md
- Safety: https://docs.tigerbeetle.com/concepts/safety/
- Performance: https://docs.tigerbeetle.com/concepts/performance/
- Requests: https://docs.tigerbeetle.com/coding/requests/
- Data modelling: https://docs.tigerbeetle.com/coding/data-modeling/
- Transfer reference: https://docs.tigerbeetle.com/reference/transfer/
- Reliable submission: https://docs.tigerbeetle.com/coding/reliable-transaction-submission/
- System architecture: https://docs.tigerbeetle.com/coding/system-architecture/
- TIGER_STYLE: https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md
- Jepsen report: https://jepsen.io/analyses/tigerbeetle-0.16.11
- Fuzzer blind spots: https://tigerbeetle.com/blog/2025-06-06-fuzzer-blind-spots-meet-jepsen/
- PAR paper (FAST 2018): https://www.usenix.org/conference/fast18/presentation/alagappan
- SoftwareMill benchmark: https://softwaremill.com/tigetbeetle-vs-postgresql-performance-benchmark-harness-cloud-tests

## 0. Overview

```
  app / browser                      stateless API service (auth, batching)
  (generates transfer id,   ----->   |  control plane: OLGP DB (names, metadata)
   saves it, retries)                |  data plane:    TigerBeetle client (1 session,
                                     |                 <=1 in-flight request, batches)
                                     v
        +--------------- TigerBeetle cluster (VSR, typically 3-6 replicas) -------------+
        |  primary (view v)  -- prepare(op, timestamp, <=8189 events) --> backups       |
        |     single core executes the state machine, one request at a time (strict      |
        |     serializability); backups write prepare to WAL ring, prepare_ok            |
        |  per replica:  superblock (4 copies) | WAL: 2 rings (headers, prepares)        |
        |                grid (LSM blocks, checksummed, repairable from peers)           |
        |  static memory, io_uring, no dependencies (Zig)                                |
        +--------------------------------------------------------------------------------+
        tested by VOPR (deterministic whole-cluster simulator) and Jepsen
```

## 1. Replication: Viewstamped Replication, not Raft

### 1.1 What VSR gives them

- TigerBeetle implements VSR (the "VRR" revision) with renamed view-change messages (`ExitView`, `JoinView`, `View`). The normal flow: the client sends a request to the primary, the primary assigns an op number and a timestamp, backups write the prepare to their WAL and send `prepare_ok`, and the primary commits once a replication quorum has acked and all earlier prepares are committed. Source: VSR internals.
- A **Start-View-Change** phase runs in normal status too, so a backup that stops hearing the primary can trigger a view change. The docs say this gives liveness under asymmetric partitions and compare it with Raft's PreVote and CheckQuorum.
- **Flexible quorums.** Replication, view-change and nack quorums are configured separately, and the replication quorum is smaller than a majority for larger clusters: 3 replicas use 2/2/2, 5 use 3/3/3, 6 use 3/4/4 (replication/view-change/nack). The intersection rule is that any replication quorum and any view-change quorum overlap. Source: VSR internals table.
- **Persistent view state.** Replicas keep their VSR state (view, log view, checkpoint) in the superblock, so a restarted replica never goes back to an older view. This removes the need for VR's separate recovery protocol.
- **Hash-chained headers.** Each journal header carries a checksum of its predecessor, so the journal can be repaired backward from the head and each header verified against its successor.
- **Replication topology.** Prepares travel along a ring (chain) from the primary rather than fan-out. Jepsen showed the cost: with a ring, one failed node could stall commits and latencies rose by up to several orders of magnitude (about 100 s requests for nearly 1,000 s in one 3-node run); version 0.16.30 cut it to roughly 1-30 s and 0.16.43 added bidirectional replication with a dynamic ring. Source: Jepsen.

### 1.2 Why VSR rather than Raft

The docs I read do not state the rationale. What I recall from the authors' talks is **[unverified]**: (a) VSR's log is the replicated state and it was written for a world of crash-recovery with explicit view changes, which fits their need to put the storage-fault logic *inside* the protocol; (b) Raft's reference design (and most implementations) treats the log as trusted, so a corrupt entry cannot be distinguished from a lost one; (c) VSR's view number and `op` numbering are simpler to reason about for a deterministic simulator; (d) no usable Zig Raft library existed and they have no dependencies. **[analysis]** The decisive point is (b): the protocol, not just the disk layer, must know which entries might have been committed.

For Zeta, which uses raft-rs, the lesson is not to switch protocol (that is a human-gated, large decision) but to make Raft storage-fault-aware: see section 3.

## 2. Storage fault tolerance

### 2.1 The PAR idea

Verified from the USENIX abstract: Protocol-Aware Recovery uses knowledge of the distributed protocol to recover correctly from storage faults; the authors' CTRL system applied to LogCabin and ZooKeeper recovers safely and stays available, whereas unmodified systems can lose data or become unavailable, with little overhead.

From memory **[unverified]** (the paper): generic recovery ("just fetch from a peer") is unsafe in consensus because a corrupted entry on a node may be one that formed part of a committed majority; if the node then votes or is elected with a truncated log, committed data is lost. Systems either crash, truncate the log silently (losing data), or become unavailable. PAR's rules: a node that detects a corrupted log entry must not take part in elections or acknowledge as if intact; it fetches the entry from peers; entries that no node holds intact are only resolved when the protocol can prove they were never committed. Local recovery vs distributed recovery are separated; snapshots are repaired the same way.

### 2.2 How TigerBeetle applies it (verified)

- During a view change, replicas report each header as present, missing, corrupt, blank, or fault. A new primary that collects a **nack quorum of blank headers** for an uncommitted op truncates it. A **corrupt entry is never counted as a nack**, because it might be the very prepare being asked for. Source: VSR internals.
- The WAL is two ring buffers (headers and prepares); entries are overwritten only after a checkpoint. Repair asks for missing or damaged prepares in chronological order, which makes it likelier that older entries still exist elsewhere.
- Grid (data blocks) repair fetches corrupt or missing blocks by address and checksum from peers. All data is immutable, checksummed and hash-chained. Source: Safety page.
- The superblock holds all local non-replicated state in several copies (Jepsen refers to four).
- The documented fault model includes silent corruption, misdirected I/O and "gray" failure; the design assumes the disk will fail. TigerBeetle stays available unless the same data is corrupt on every replica.

### 2.3 What Jepsen found (independent check)

Jepsen (funded by TigerBeetle) injected process crashes, pauses, partitions, clock skew, rolling upgrades and a new file-corruption nemesis, on versions 0.16.11 to 0.16.30. Source: Jepsen report.
- Safety: appeared to meet its claim of strict serializability from 0.16.26 on. Bugs: multi-filter queries omitted results (fixed in 0.16.17), a debug API returned wrong timestamps.
- Storage: "exceptional resilience" to bit flips and corruption across nearly every part of the data file while only a minority of nodes are affected; grid, superblock and client replies recovered from "helical" faults (different corrupted regions on every node). Limits: helical corruption of the **WAL head** on a majority can make the cluster unusable; rolling back all superblock copies is outside the fault model.
- Seven crashes, mostly over-cautious assertions that fire on harmless bit flips in padding or in the superblock copy number. **[analysis]** Lesson for "assert generously": assertions on *untrusted on-disk data* must distinguish "corruption, repair it" from "programmer error, crash".
- Replacing a node that lost all data could lose acknowledged transfers (five in one run) until `tigerbeetle recover` was added in 0.16.43. **[analysis]** Zeta's membership change must never let an empty replacement vote as if it had its old log.
- Client: requests never time out and are retried indefinitely, which turns definite failures into indefinite hangs; Jepsen recommends distinct definite and indefinite errors and timeouts.

### 2.4 Simulator: VOPR

- VOPR runs the real code on a whole simulated cluster under network, storage and process faults, at about 1000x speed, 24/7 on 1,024 cores according to the Safety page. It is one of about 20 fuzzers.
- Lesson from the Jepsen episode: the fuzzer's workload pre-generated disjoint queries, so secondary indexes were always in sync and a probing path was never exercised. The fix was to insert random objects into a detailed model and issue random queries. **[analysis]** A simulator is only as good as its workload and model; Zeta's reference model (R-VER-1) should generate adversarial index/query mixes, and an external Jepsen-style run is worth buying once.

## 3. Execution model

- **Single core, single leader.** Transfers run one at a time on one core in one leader. More nodes add reliability, not throughput. The docs cite "Scalability! But at what COST?" to argue that single-threaded code beats multi-threaded for this workload. Source: Performance page.
- **Static allocation.** All memory is allocated at startup; nothing is allocated or freed afterwards. Claimed benefit: no fragmentation, no OOM, no use-after-free. Every loop and queue has a fixed bound; two assertions per function on average; assertion failure means crash. Source: TIGER_STYLE.
- **Batching.** One user request, up to 8,189 events (the Performance page says 8,190; the Requests page says 8,189 for creates and lookups), is one op: one consensus round, one WAL write, one execution pass. "The cost of replication is paid once per batch." Under light load batches shrink on their own, so latency wins; under heavy load they grow. **[analysis]** The number follows from a 1 MiB message and 128-byte events minus a header (1 MiB / 128 B = 8,192).
- **Zero dependencies**, Zig, io_uring. Transfers and accounts are 128-byte, cache-line-aligned records.
- **Time.** The primary assigns the timestamp of each prepare; replicas exchange ping/pong to synchronise clocks. Clients cannot choose timestamps except for `imported` events. (The Time page did not load; detail unverified.)

## 4. Client protocol and semantics

(Source: Requests page.)
- A client has one **session** and at most one request in flight. Retries within a session receive identical replies (the cluster keeps the last reply per client in the "client replies" zone). A retry of the same body from a different session may get a different reply.
- Requests never time out; the client retries until a reply arrives. Execution is **at most once**, and a request commits all at once, events in order, later events seeing earlier effects, each with its own result code. Requests of different clients never interleave.
- A client library batches many application calls into one request while a reply is pending. Apps should share one client across threads so batches fill.
- Queries (`get_account_transfers`, `query_transfers`, ...) take one filter per request and return up to 8,189 results.
- No authentication or TLS in the server: untrusted callers must go through an API service. **[analysis]** Zeta has to do better because it wants to be directly reachable.

## 5. Data model

(Sources: data modelling and transfer reference.)
- **Account**: id (128-bit, cluster-unique), `ledger` (32-bit partition: all parties of a transfer share it), `code` (16-bit type), `user_data_128/64/32` (indexed), flags (`linked`, `debits_must_not_exceed_credits`, `credits_must_not_exceed_debits`, `history`, `closed`), and four cumulative counters: debits_pending, debits_posted, credits_pending, credits_posted (128-bit unsigned each). **[unverified]**: the account reference page was not fetched; the exact flag list and counter names are from memory, the docs I read only confirm cumulative debits/credits and the two limit flags. The application computes the balance; there is no signed number and no mutable balance field.
- **Transfer**: id, debit_account_id, credit_account_id, amount (u128), pending_id, user_data, `timeout` (seconds), ledger, code, flags, timestamp. Immutable, unique id = idempotency key (`created` first, `exists` afterwards).
- **Flags**: `linked` chains events in a batch so they succeed or fail together (cross-currency exchange); `pending` / `post_pending_transfer` / `void_pending_transfer` implement **two-phase** transfers with optional expiry; `balancing_debit/credit` transfer "up to amount" so a limit is not exceeded (e.g. sweep); `closing_debit/credit` close accounts; `imported` allows historical timestamps for migration (no mixing with normal events in one batch).
- Limits are enforced *by the engine* inside the one-at-a-time execution, so "insufficient funds" is a cheap rejection rather than a lock wait.
- Control plane (names, descriptions, KYC) stays in a general-purpose database; the data plane holds only integers. The docs warn that fetching metadata from the OLGP database on the hot path erases the gain.

## 6. The contention argument

- In the common model, business logic lives in the app and the database holds row locks while it runs ("locks over the network are very expensive"). That is fine at low contention but fails when a few accounts are in many transactions (a fee account, a settlement account, a platform account). Sharding by account does not help because the hot shard is still the bottleneck. TigerBeetle moves the logic into the database, so there is no lock to hold, and amortises consensus over thousands of events. Source: Performance page.
- This is a design argument by a vendor. The independent-ish number is the SoftwareMill benchmark (section 7).
- **[analysis]** Non-interactive transactions (Zeta R-TXN-1/2) already remove the cross-round-trip lock. What remains is the *per-key serialization* inside one partition: if each write to the hot key is its own consensus entry with a read-modify-write, throughput on that key is bounded by (batch size / commit latency) only if Zeta batches the updates of one key into one log entry and applies them in order without a client round trip. That requires server-side operations (see "What Zeta should take").

## 7. Benchmarks

Published numbers (all treat as vendor or semi-vendor unless stated):
- Marketing claims on the site: 100K-500K TPS and 100 ms P100 latency (not a measured table; per a search summary, unverified here). A 2025 newsletter claims "600K TPS". A maintainer says the design target is 1 M TPS on one core; a user report of 988k TPS with only primary indexes enabled is in a GitHub issue (https://github.com/tigerbeetle/tigerbeetle/issues/1940). These are **[unverified]** and hardware is not stated.
- Performance docs: little's-law illustration, about 20 ms for a 10,000-transfer batch vs 50 ms for 100 transfers per request (unverified, from a search summary).
- Third-party gist with 8,191-transfer batches: around 7 ms per batch for the Zig benchmark, 25-59 ms for other clients (https://gist.github.com/batiati/e525b4438288b1e44ba644d5023fbe6a); loopback, single machine, unverified.
- **SoftwareMill (independent engineers, GCP, 2025)**: clients 5x n2-standard-2, databases n2-highmem-4 (4 vCPU, 32 GB), TigerBeetle 3 nodes vs Postgres with primary + 2 synchronous standbys (quorum commit), Docker with io_uring enabled, 5-minute runs, 2-minute warm-up, 3 iterations, Zipfian account skew.

| Skew, offered 5k TPS | System | Achieved TPS | p50 | p99 |
|---|---|---|---|---|
| 1.0 moderate | TigerBeetle | 4,097 | 32 ms | 748 ms |
| 1.0 moderate | Postgres (FOR UPDATE) | 2,890 | 325 ms | 960 ms |
| 2.0 hotspot | TigerBeetle | 4,461 | 32 ms | 560 ms |
| 2.0 hotspot | Postgres (FOR UPDATE) | 753 | 1,306 ms | 2,123 ms |
| 2.0 hotspot | Postgres (atomic update) | 977 | 1,001 ms | 1,821 ms |

With hotspot skew and more client concurrency TigerBeetle held the offered rate up to 100k TPS (101,497), plateaued at about 107k TPS, while Postgres stayed near 700-880 TPS. Note: the achieved TPS under offered 5k is below 5k even for TigerBeetle, and its p99 of 560-750 ms at that load looks high; the article does not explain this and the harness (client concurrency limits, Docker) likely dominates. **[analysis]** Treat as an order-of-magnitude result: contention makes Postgres collapse, TigerBeetle does not.
- Jepsen reports latencies, not throughput; see 2.3.

**How Zeta could benchmark it.** TigerBeetle is a Zig binary with official clients (Rust client crate `tigerbeetle-unofficial` on crates.io, which builds the Zig client and needs the Zig toolchain; check the current version/licence before use; the main project is Apache-2.0). Simpler: run the official release binary in a Linux Docker container (needs `seccomp=unconfined` or equivalent for io_uring, as SoftwareMill did) with `tigerbeetle format` then `tigerbeetle start --addresses=...` for a 3-replica cluster, and drive it with the project's own `tigerbeetle benchmark` command for a vendor-style baseline and with a Rust client for a hot-account workload. Fair comparison with Zeta: same 3 nodes, fsync on, same account distribution (Zipf 1.0 and 2.0), batch sizes reported (1, 100, 8,189), and note that TigerBeetle has no compression or secondary-index cost beyond its indexed fields. Compare *per-account* hot-key throughput, since that is where designs differ. All of this is analysis, I have not run it.

### 7.1 Measured by us (2026-12-17)

TigerBeetle 0.18.1, the official image, three replicas on one OrbStack VM
(one shared host disk, near-zero network latency), 2 CPUs each, driven by
its own `tigerbeetle benchmark` from a 4-CPU container
(`scripts/bench-stage2.sh ... tigerbeetle`). Transfers in batches of 8,189;
latency is per batch, not per transfer.

| Accounts, distribution | Transfers | Transfers/s | Batch p50 | p99 | max |
|---|---|---|---|---|---|
| 10,000 uniform (default) | 1 M | 112,777 | 35 ms | 203 ms | 266 ms |
| 200,000 uniform | 2 M | 73,717 | 42 ms | 501 ms | 666 ms |
| 200,000 Zipf | 2 M | 44,359 | 74 ms | 601 ms | 732 ms |

Findings:
- **It does not fit in 2 GiB.** A replica logs "Allocated 2332MiB during
  replica init" even with `--cache-grid=256MiB`, the smallest it accepts
  without warning, and with `--experimental --memory=512MiB`. With a 2 GiB
  limit the kernel killed replicas as soon as load began (and at start-up
  without `IPC_LOCK`, which otherwise locks all of it). It runs at 3 GiB.
  Static allocation buys predictability at a fixed price in memory,
  whatever the dataset. **[analysis]** Zeta's R-K8S-4 and its principle of
  a small footprint argue against copying that whole.
- Docker needs `--security-opt seccomp=unconfined` for io_uring; `start`
  needs every replica's IP address, not a host name.
- More accounts cost it a third of its throughput (113k to 74k), and hot
  accounts (Zipf) another 40%: its single-threaded state machine applies
  transfers in order, so contention costs time, not aborts.
- Its throughput comes from batching: one request of 8,189 transfers is
  one replication round and one fsync. Per-batch latency of 35-74 ms at
  p50 is the price; a single transfer alone would wait for a whole round.
  **[analysis]** Zeta's comparable path is a batched write request, not
  W2 at concurrency 64.

## 8. What Zeta should take (ranked)

1. **Server-side atomic arithmetic with limits, in a batch (API).** Add an atomic `add(ks, pk, field, delta, min?, max?)`-style operation (or a small expression language: "debit A and credit B unless A < amount", with a per-op result code), which a leader can fold, in order, into a single Raft entry together with all other pending writes to the same partition. Evidence: Section 6 and the SoftwareMill table (hot account 753 vs 4,461 TPS). Effect: hot-key throughput goes from one consensus round per update to thousands of updates per round; removes read-modify-write retries. Effort: medium (state machine op + model + simulation). Changes wire protocol and the Raft log entry format: human approval needed. See `research/ledgers-on-databases.md` for the CAS-only baseline.
2. **Make Raft storage-fault-aware (PAR rules).** Distinguish corrupt from blank on log recovery; a replica with a corrupt tail must not vote or be elected until repaired from peers; a replacement node must start as non-voting learner and must never reuse an old identity with an empty log. Evidence: PAR paper abstract and Jepsen's lost transfers on node replacement. Effect: turns silent loss into availability repair; no throughput cost. Effort: medium-large, touches consensus logic: gated. May change the log format (per-entry checksum chain); SPEC already requires minority corruption tolerance (R-STOR-1), so check how raft-rs and the log handle it.
3. **Hash-chain or checksum every log entry with the previous entry's checksum, and keep client-reply records.** Cheap and enables backward repair. Effect: negligible cost, better corruption detection. Effort: small. Changes on-disk format: gated.
4. **Per-client sessions with cached replies (exactly-once writes).** Spec Q-21 asks for idempotency keys. A bounded per-client reply cache (client id, request number, reply) in the replicated state machine gives retried writes identical replies; ids on creates give natural idempotency. Effect: removes `UNAVAILABLE` ambiguity (R-API-5), which Jepsen flagged in TigerBeetle itself, so also offer **definite vs indefinite** error classes and deadlines (Zeta already has deadlines). Effort: medium. Wire/state-machine change: gated.
5. **Adaptive batching at every layer, bounded and measured.** One fsync per batch is already Zeta's group commit; add client-side coalescing (one in-flight request per connection, batch while waiting) and a cap on batch bytes. Effect: throughput under load, no latency cost when idle. Effort: small-medium; no format change (client library).
6. **Assertions on disk reads that separate corruption from bugs**, plus a mutation-style corruption nemesis in the simulator (flip bits in padding, headers, manifest copies). Effect: avoids Jepsen's seven crashes. Effort: small.
7. **Adversarial reference-model workloads** for index/query paths (random objects, random queries against a model). Effort: small-medium.
8. **Ledger-friendly data conventions in docs**, not in the engine: integer amounts (u128), ledger/code fields, immutable records, balances as separate counter records. Effort: small.

## 9. What Zeta should not take

- **Single-core, single-leader scaling.** Zeta's north star is horizontal scale across partitions; take the batching and the in-engine logic, not the single-leader ceiling. Per-partition execution can be single-threaded and deterministic, which is what Zeta's simulator wants anyway.
- **Replacing Raft with VSR.** Large gated change, loses raft-rs and its ecosystem; the benefit (storage-fault awareness) can be had by hardening Raft recovery. Revisit only if corrupted-log handling in raft-rs proves impossible.
- **Ring replication.** Jepsen showed the tail-latency cost on a single node failure.
- **No client timeouts, no authentication, no TLS.** Zeta needs deadlines (R-API-3) and should be safe to expose.
- **Hard wired fixed schema** (128-byte accounts/transfers). Zeta is a general KV store; only the *operations* are worth taking.
- **Static allocation everywhere.** Adopt for hot paths (already R-EXEC-2); full static sizing conflicts with a general KV workload and Rust ecosystem crates.
- **"Dependency-free" as a goal.** Conflicts with Zeta's "use existing libraries until proven otherwise".
