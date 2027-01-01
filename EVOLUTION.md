# Zeta — Evolution Log

> The project's memory. [SPEC.md](SPEC.md) says what Zeta **is**. This file says **how we got here**: decisions and the reasons for them, discoveries, approaches we tried and dropped, and decisions we reversed. Read it before proposing a significant change, so that we don't repeat a mistake or reopen something already settled without new information.

On 2026-12-28 the owner had this log condensed to about a quarter of its size. Entries that nothing refers to and that held no lesson are gone, so some numbers are missing. The full text is in the history of git, at commit 4b0f66c, and for E-0307 to E-0331 at 7f85cc1, in pull request #223.

## How to write entries

- Write one only for something that matters beyond its change and is recorded nowhere else: how a decision in the spec was reached, a benchmark or experiment result, an insight or dead end, or a reversal. Many changes don't need one.
- **Keep it short,** 60 to 150 words: what was decided or found, why, what was rejected and why, and what still limits us. An important reversal or experiment may take 250. How the work went, which files changed and how it was verified belong in the commit message.
- **Give one to three numbers that decide it,** not every number measured, and say exactly how they were measured ("Say how it was measured" in [CLAUDE.md](CLAUDE.md)). A table has at most four rows.
- Newest last, with the next free number. Numbers are never reused.
- Entries are not rewritten to fit what came later. If one turns out to be wrong, add a new one that says so, and begin the old one with "Superseded by E-…" or "Reversed by E-…". The owner may ask for entries to be rewritten or removed.
- Each has a number, a date and a type:
  - **Decision**: we chose X over Y.
  - **Discovery**: we learned something that wasn't obvious (a performance finding, a bug class, a property of a library).
  - **Experiment**: we measured something to decide.
  - **Dead end**: we tried X and it didn't work. Record why, so nobody tries it again unknowingly.
  - **Reversal**: we undid an earlier decision. Link to the original entry.
  - **Fix**: a bug that escaped tests. Record the root cause and why the tests missed it.

---

## E-0001 · 2026-12-16 · Decision · Project inception

The owner's brief: an ultra-fast key-value database with extremely predictable latency, several keys per byte-blob value, Raft, easy Kubernetes deployment surviving zone loss, minimal setup, probably Rust. All code is written by AI from a spec kept so the code could be regenerated.

## E-0002 · 2026-12-16 · Discovery · "Exact vs range" is the wrong axis; component order is the right one

"Exact vs range" need not be declared: an ordered index serves exact lookups at nearly the cost of a hash index, which only helps point reads and costs write amplification and a second structure. What must be known upfront is the order of components in a composite key. A self-describing, order-preserving tuple encoding (as in FoundationDB) means indexes need no declared types; the only schema is `{name, unique}`. Affects: R-DATA-4..7.

## E-0004 · 2026-12-16 · Decision · No query planner, by design

No query planner, by design: the main cause of Postgres latency surprises is plans switching as statistics drift. Every request names the index and range it reads. Any feature where the server picks an access path contradicts goal #2 and needs explicit sign-off.

## E-0005 · 2026-12-16 · Decision · "RTO = 0" defined as bounded automatic failover

A literal RTO of zero is impossible, since a Raft group that lost its leader must elect a new one. The requirement is automatic failover with no human, bounded at ≤ 2 s (tbd), so it can be tested.

## E-0006 · 2026-12-16 · Decision · Rust, with deterministic simulation testing as a core rule

Rust (no GC pauses, memory safety, strict compiler as a tireless reviewer of AI-written code). Rejected: Zig (better allocation control, but weaker static guarantees and less model training data) and C++ with Seastar (memory safety). Because verification is the bottleneck when AI writes the code, deterministic simulation testing is a rule from day one; adding it later is extremely expensive.

## E-0007 · 2026-12-16 · Decision · Begin with a single Raft group; keep multi-Raft possible

Reversed by E-0009. v0 was to start with a single Raft group and keep multi-Raft possible, because the scale target was not yet known.

## E-0008 · 2026-12-16 · Decision · Positioning: a production replacement for Postgres and DynamoDB

Zeta is positioned as a production replacement for Postgres and DynamoDB at tens to hundreds of thousands of writes per second, without SQL's dynamic features (autovacuum, unindexed queries, query planner) that make databases blow up. The first bar is to beat Postgres with the same durability (a synchronous standby in another zone, RPO 0), including a soak test, because its worst behaviour shows only over time. Affects: §1, R-PERF-1..3.

## E-0009 · 2026-12-16 · Reversal · No single leader: partitioned from day one (reverses E-0007)

Partitioned from day one, with no single leader, because of the scale target and the owner's wish; retrofitting partitioning and cross-partition transactions onto a single group is a classic, costly mistake. Secondary indexes are global (partitioned by index key): scans stay on one range and indexes are strongly consistent, unlike DynamoDB's GSIs. The cost is that most writes become cross-partition transactions, so commit must be fast. Affects: R-PART-1..4, R-STOR-5.

## E-0010 · 2026-12-16 · Decision · Keys can be added to existing records (resolves Q-1)

A record has a primary key plus a changeable key set (`add_keys`, `remove_keys`, without rewriting the value), because the owner wants to add keys to existing values. This also solves backfill, although the server never parses values: creating an index is metadata only and clients populate it. Affects: R-DATA-2, R-DATA-3, R-DATA-7, R-DATA-9.

## E-0011 · 2026-12-16 · Decision · Transactions are non-interactive and cross-partition

Transactions are non-interactive (conditions and writes in one request), cross-partition and strictly serializable; read-modify-write uses version conditions. Why: interactive transactions hold locks while the client thinks, tying tail latency to the slowest client, and all keys known upfront is what deterministic and leaderless protocols need. Optimistic interactive transactions are deferred (Q-14). Affects: R-TXN-1..5.

## E-0012 · 2026-12-16 · Decision · Change data capture is a first-class API

Change data capture is a first-class API with per-record order, resolved-timestamp watermarks and gapless resume. Retention is bounded, with "snapshot, then stream" after expiry, because an unbounded change log is a disk-space failure waiting to happen. Adapters (Kafka, NATS) live outside the core. Affects: R-CDC-1..7.

## E-0013 · 2026-12-16 · Decision · Custom binary protocol with smart clients (resolves Q-4)

A custom binary protocol with smart clients, not gRPC: HTTP/2, protobuf encoding and allocation-heavy libraries make tail latency harder to control, and routing to the right node saves a hop. Amended by E-0019.

## E-0014 · 2026-12-16 · Decision · Zone loss: wait by default; re-replicating is one command (resolves Q-6)

By default, wait for a lost zone to come back. Declaring it permanently lost and re-replicating is a human decision: one explicit command, never automatic. Affects: R-HA-5.

## E-0015 · 2026-12-16 · Decision · No regeneration drills

"Regeneration drills" (delete a component, rebuild it from the spec) were rejected as too slow and expensive for now.

## E-0016 · 2026-12-16 · Decision · Soak test shortened to an accelerated 1 h run (amends E-0008)

The 24 h soak is replaced for now by a 1 h run on a small dataset overwritten at least 10×, comparing p99.9 at start and end: what builds up debt is churn, not wall-clock time. 24 h remains the eventual target.

## E-0017 · 2026-12-16 · Discovery · Leaderless consensus is a poor fit for our read-latency target

Leaderless consensus (Accord, EPaxos) fits the read target poorly: with no lease holder a linearizable read needs a cross-zone quorum round, while a Raft leader lease serves it locally. Also: bimodal tails under contention, blocking behind crashed coordinators, harder batching and membership change, subtle EPaxos recovery bugs. Its benefit is small: with Multi-Raft only the ranges led by a failed node pause, for about a second. Accord shipping in Cassandra 5 was not verified.

## E-0018 · 2026-12-16 · Decision · Multi-Raft with parallel commits (resolves Q-12)

Multi-Raft with parallel commits (owner's choice, per E-0017): every range is a Raft group, leaders and leases spread over all nodes; cross-range transactions use parallel two-phase commit, one consensus round on the fast path (possible because keys are known upfront, E-0011). Leaderless can be revisited behind the R-REPL-1 interface. Affects: R-REPL-2, R-HA-2, R-HA-3, R-TXN-6, R-TXN-7.

## E-0019 · 2026-12-16 · Decision · Protobuf message bodies inside our own framing, plus a gRPC gateway (amends E-0013)

Protobuf message bodies (published `.proto` files) inside our own thin framing, a zero-allocation server decoder that follows the protobuf wire format exactly, and a gRPC gateway for standard tools. Encoding speed is negligible next to network and fsync and schema evolution is good; the real costs are per-field allocation, copies of large `bytes`, and no framing. gRPC on the data path stays rejected for its HTTP/2 tail latency. A hot path can later get a specialized decoder without changing the wire format. Affects: R-WIRE-1, R-WIRE-5.

## E-0020 · 2026-12-16 · Decision · Consistent and stale reads are both first-class (resolves Q-2)

Four read modes: `strong` (default, served locally by the leaseholder), and `session`, `bounded`, `as_of`, served by the nearest replica using closed timestamps. The weaker modes save the cross-zone hop and spread load; a non-strong read never fails for lack of freshness but falls back to the leaseholder.

## E-0022 · 2026-12-16 · Decision · Use an existing Raft library: `raft-rs` (resolves Q-9)

Use `raft-rs`: a pure state machine with no I/O, so it runs unchanged under simulation, and proven in TiKV. `openraft` was rejected mainly because its async runtime abstractions make simulation harder. Risks to watch: allocation per message and entry, cost of thousands of groups, dependencies; record a Discovery before replacing it. Affects: R-IMPL-5.

## E-0024 · 2026-12-16 · Decision · Serializable with no stale reads, without special clocks (resolves Q-18)

Guarantee: serializable everywhere, no stale reads, strictly serializable within a range, with no special clocks and no added latency. Full cross-range strict serializability was rejected because it needs a trusted clock bound with commit-wait (Spanner), a central timestamp oracle (TiDB: single leader, extra round trip), a global sequencer (Calvin) or extra communication per transaction; CockroachDB's uncertainty intervals cause random read restarts.

The one anomaly (R-CONS-7): two transactions on disjoint ranges, one after the other in real time, may be seen in the opposite order by a reader concurrent with both; a condition linking T2 to T1 forces the order. Opt-in commit-wait on bounded-clock clusters is rejected for now, not for good. Affects: R-CONS-1, R-TXN-7, R-VER-3.

## E-0026 · 2026-12-16 · Decision · Staged delivery; ARCHITECTURE.md and ROADMAP.md

Staged delivery: single-node MVP, replication, ranges and transactions, read modes and CDC, Kubernetes and operations, hardening; each about 60–80% of the way before polishing. SPEC says what, ARCHITECTURE how, EVOLUTION why, ROADMAP status.

## E-0029 · 2026-12-16 · Discovery · Durable B-tree commits are the write bottleneck; durability must come from a log

Durable B-tree commits are the write bottleneck; durability must come from an append-only log with group commit, with the tree applied without fsync and checkpoints paced. Stage 1 on redb beat Postgres on reads but lost writes by 5–8× (W3 3,744 against 31,520 ops/s; 64 clients, 4 CPUs): each redb commit fsyncs random pages, about 10–20 ms. Without fsync W3 reached 106,354 ops/s. More concurrency does not help (8.4k at 512).

## E-0031 · 2026-12-16 · Discovery · Benchmark in Linux containers, not on macOS

Benchmark in Linux containers, not macOS, where `F_FULLFSYNC` makes a durable commit take 15–25 ms. Container disks are not production NVMe: numbers are relative only.

## E-0032 · 2026-12-16 · Discovery · Test oracles must compare hidden state; the full tier earns its keep

A crash test oracle compared records but not the version counter and picked the wrong state: compare all hidden state, not just user-visible data. The quick tier's 200 seeds missed it and 4,000 found it, which is why the full tier exists.

## E-0033 · 2026-12-16 · Decision · North star: the best database for applications, and a Postgres contender

North star: the best database for applications, including ledgers and payments, and a contender to replace Postgres; easy to self-deploy and fit for managed services. This opened Q-19 (backups, PITR), Q-20 (multi-tenancy, not to be ruled out), Q-21 (idempotent requests), Q-22 (licence) and Q-23 (online upgrades).

## E-0034 · 2026-12-16 · Decision · Stage 2 write path: the Raft log is the only write-ahead log

The Raft log is the node's only fsynced write-ahead log, segmented with CRC'd records; a torn tail of the last segment is cut, a bad record elsewhere is corruption. The state machine is written without fsync, with the applied index in the same atomic write, so replay starts at the right place; periodic checkpoints make it durable and allow log compaction. Replication is logical (write batches), and the leader proposes all waiting writes as one entry. Snapshots were a full dump bounded at 256 MiB for now.

## E-0035 · 2026-12-16 · Discovery · raft-rs needs protoc 3.x and protobuf 2

`raft-proto` accepts only a protoc reporting 3.x, so `scripts/protoc-compat` fakes the version. raft-rs 0.7 also pins `protobuf` 2 while the rest uses prost. Both go away if raft-rs moves on.

## E-0036 · 2026-12-16 · Discovery · raft-rs `LeaseBased` reads are unsafe; Zeta uses its own lease

raft-rs `LeaseBased` reads are unsafe: the simulator showed stale reads from an isolated leader (up to 73 ms measured). Zeta uses `Safe` ReadIndex and grants its own lease only from a completed round, until `issue_tick + election_ticks - 2`, counted from when the round was issued, so it ends before anyone else can win an election. Also needed:

- a restarted node drops vote and pre-vote requests for its first election timeout;
- no lease during a leadership transfer, which skips the election timeout;
- raft-rs silently drops ReadIndex until the leader commits in its current term (request the lease only after that, retry unanswered rounds);
- it draws timeouts from `thread_rng`, so Zeta overrides them with `set_randomized_election_timeout` for determinism.

Affects: R-HA-2.

## E-0037 · 2026-12-16 · Discovery · redb is a poor fit for "log as WAL, checkpoint rarely"

Superseded by E-0046 (redb removed); the requirement stands: the state machine must make itself durable without blocking apply. redb could not reuse pages freed by unsynced commits, so each checkpoint (every 64 MiB of log) stalled the thread ~190 ms, the whole write tail. More frequent checkpoints, no quick-repair, background fsync, more CPUs and preallocated segments did not help.

## E-0038 · 2026-12-16 · Discovery · Stage 2 against Postgres, Redis, SQLite and TiKV: numbers and lessons

Stage 2 (64 clients, 2 CPUs per node, all durable, shared btrfs disk): Zeta's point reads matched Redis and were 2.4× Postgres; writes were about half of Postgres with a 10× worse write tail, caused by redb (E-0037). Runs varied up to ~40%.

- Every system with a flat write tail (Postgres, Redis, TiKV) keeps state maintenance off the commit path; so must Zeta.
- Group commit is not optional: SQLite without it capped at 1.1 k writes/s with multi-second tails.
- Avoid a central timestamp oracle and 2PC on the single-range path (TiKV: 40 k reads/s, 4–6 k writes/s; R-TXN-6/7).

## E-0040 · 2026-12-16 · Decision · Dependency version bumps are not human-gated

Dependabot PRs, major versions included, auto-merge once the required CI checks (quick tier and cargo-deny) pass, because the owner does not want to approve each update. For new crates see E-0109.

## E-0041 · 2026-12-16 · Discovery · Known security advisories in the dependency tree

cargo-deny ignores 8 RUSTSEC advisories with reasons, so any new one fails CI. The serious one is RUSTSEC-2024-0437 (protobuf 2 via raft-rs 0.7, unbounded recursion on crafted messages) on the consensus path, while the client port accepted Raft frames from anyone (Q-8): authenticate peers or give them a separate port before untrusted clients can reach a deployment. The other seven come through tikv-client, used only by `zeta-bench`.

## E-0042 · 2026-12-17 · Experiment · Zeta's own log-structured engine, behind the store interface

Zeta's own LSM with no WAL of its own (the Raft log is it): memtable with sequence-tagged versions, immutable CRC'd runs with bloom filters, a manifest with the live runs and durable tag, size-tiered merging; it spawns no threads and does all I/O through `Vfs`. RocksDB and fjall were rejected because their threads and direct file access break simulation (R-EXEC-3). Adopted in E-0046. Lessons: `BTreeMap::range` panics on an empty excluded range; merging must take priority above a run count (12) or reads degrade without bound.

## E-0043 · 2026-12-17 · Discovery · Review of the LSM engine: what it found

Review of the LSM found these traps, all fixed:

- A naive merge policy rewrote every byte ~30× at 100 GiB; merging is size-tiered.
- Apply must not merge inside the commit path, and backpressure runs before commit so an error means nothing was applied. Overload should be shed at admission (R-LAT-2), a follow-up.
- A bad newest manifest is torn only if its predecessor still exists; otherwise it is corruption, never a reason to fall back and delete runs. So is a missing run.
- Sync run directory entries before the manifest naming them.
- A directory of another engine must be refused, not opened empty.
- Tests crashed only between operations, so no crash path ran; inject failures at every I/O step. The simulator's `sync_dir` still cannot show POSIX per-entry ordering.

## E-0044 · 2026-12-17 · Experiment · LSM vs redb, measured; sending appends before the fsync

The LSM removed the checkpoint stall: write tails fell 3–10× and 3-node W3 and W5 gained 50–60% throughput over redb; point reads matched, in-process scans cost about 2× (7.8 µs against 3.8 µs). One-node write throughput did not change: the log fsync bounds it. Sending the leader's appends before its own fsync, which raft-rs marks as safe, cut 3-node write p50 by about one fsync (W2 6.5 → 5.6 ms). Recommended adopting the LSM; merges were still one unbounded unit of work.

## E-0045 · 2026-12-17 · Design · What stage 3 asks of the storage engine

What stage 3 needs from the engine and format:

- Thousands of ranges share one engine and log, with no per-range files or fsyncs; each range's applied index is a key in its own data, and a log segment is dropped once all ranges are durable past it.
- A range snapshot install needs a range tombstone plus a new run; splits are then metadata only.
- MVCC: runs must keep (key, timestamp) versions newest first, merges keeping all newer than the retention horizon plus the newest older one. The timestamp is the leaseholder's HLC carried in the log entry, not a local sequence number, so followers can serve `as_of` reads.

Affects: R-STOR-4, R-STOR-5, R-CONS-2/3, R-CDC-5.

## E-0046 · 2026-12-17 · Decision · Adopt Zeta's own LSM; remove redb

The owner adopted Zeta's own LSM and its on-disk format, and removed redb entirely rather than keeping it beside (one engine is simpler to reason about and test). `Db` is the replicated state machine's database: durable only up to its applied index, and the caller replays the log from there.

## E-0047 · 2026-12-17 · Decision · Stage-3 fields in the run format

Before any data existed, run entries gained a kind byte (put, delete, reserved range delete, refused as corrupt until implemented) and a u64 MVCC timestamp (0 until used), so the format need not change for stage 3 (E-0045). Format number stays 1; R-STOR-2 applies from here on.

## E-0048 · 2026-12-17 · Experiment · Asynchronous log persistence and apply on commit

The log fsync took 87% of the replica thread. Raft lets the leader's disk be just one vote (thesis §10.2.1), so: a separate log-writer thread coalesces writes; the leader sends before its fsync, commits when a majority holds the entry and applies at raft-rs's commit index; acknowledgements wait for their write; the state machine never freezes past the persisted index (else recovery finds it ahead of the log). 3 nodes, two rounds: W2 6.1k / 5.4k → 9.5k / 12.7k ops/s, W5 8.8k / 10.4k → 29.6k / 31.0k; single-node writes then matched Postgres.

Lessons: recovery must sync the unsynced tail left in the OS cache by a process-only crash (a bug on main too, missed until the simulator crashed the process alone); raft-rs's persisted index can be fooled in groups of five or more, so our own per-write count also bounds it; an earlier hand-written version of that index survived a mutation the simulator could not see. Open: writer buffers are allocated per batch (R-EXEC-2); rotation, compaction and snapshot installs still wait for the writer on the replica thread (compaction: see E-0086).

## E-0049 · 2026-12-17 · Discovery · Background write bursts stall the log's fsync

Runs were synced only once at the end, so the OS wrote hundreds of MB of dirty pages in one burst and the log fsync stalled behind it (251 ms seen). Runs are now written in 1 MiB chunks and synced every 8 MiB; 3-node W3 p99.9 went from 68.4 / 119.4 to 23.0 / 19.3 ms with unchanged throughput.

## E-0050 · 2026-12-17 · Option · Durability by replication, without a per-write fsync

Option raised, settled by E-0051: acknowledge on a majority's memory and fsync in the background, as Kafka does (without fsync the same code did 57k ops/s instead of 18k on one node). It loses acknowledged writes if a majority loses power before data is written out. Even then votes and terms must be fsynced (a node that forgets can vote twice, breaking safety) and a node that lost its tail must rejoin as a learner. A per-write or per-keyspace choice was also considered; it adds a setting against zero-config (R-K8S-4).

## E-0051 · 2026-12-17 · Decision · Acknowledged writes are always on stable storage

The owner rejected durability by replication without a per-write fsync: no acknowledged write may be lost, even to power loss across a majority, and no mode or setting will trade that for speed (R-STOR-3, R-HA-1). Cut fsync cost by overlapping it (E-0044, E-0048), batching across Raft groups (R-STOR-5) and drives with power-loss protection, never by skipping it.

## E-0052 · 2026-12-17 · Discovery · Our LSM against fjall and RocksDB

Against fjall and RocksDB (in process, macOS, 1 M keys, 1 KiB values): overwrite 156–172 k ops/s against RocksDB's 741–742 k, scans 3.4–3.7× slower. Causes: stalls up to 3.4 s because one background thread flushed and merged in turn (median batch latency was the best of the three), and 9 runs on the read path. Switching engines was rejected: neither runs under the simulator (fjall uses `std::fs` and threads; RocksDB's pluggable environment is not exposed to Rust), and server writes were bound by fsync, not the engine. RocksDB is the target: flush independently of merges, merge in bounded steps, keep fewer runs, profile scans.

## E-0053 · 2026-12-17 · Decision · CI stays small: functional tests only, on Linux

CI is kept small (free plan): quick tier and cargo-deny per change, scaled seeds weekly, never benchmarks or extended. Scaled test commands live in one script because two copies had drifted and lost the LSM test.

## E-0054 · 2026-12-17 · Discovery · Closing the gap to RocksDB: stalls, then reads

Compare engines on Linux: on macOS `F_FULLFSYNC` dominated the profile. Stalls were fixed with two background workers, merges that claim their input runs (newer runs can merge during a long merge) and flushes before merges; slow scans (29 cache-missing blocks per 100 entries) with read-ahead up to 256 KiB, merges not filling the block cache. Overwrite went 135 k → 225–275 k, scan 1.8 k → 5.3 k (RocksDB 406–432 k, 8.1 k). Left: software CRC32C (E-0055), 2 to 9 runs at rest under size-tiered merging (scans 5.3 k/s with 2, 1.5 k/s with 9; leveled or hybrid next), and flush speed.

## E-0055 · 2026-12-17 · Decision · CRC-32C in hardware, through the `crc32c` crate

CRC-32C uses CPU instructions through the `crc32c` crate (owner approved; avoids our own `unsafe`; same checksum on disk), with the old safe implementation kept as a test oracle. Point reads on one thread went from 94–150 k to 136–212 k ops/s. After this, space amplification, not checksums, limited scans at rest: 1.9 GB against RocksDB's 1.15 GB no longer fit in 2 GiB, and scans fell to 2.2 k.

## E-0056 · 2026-12-17 · Discovery · FoundationDB as a benchmark target

FoundationDB added as a benchmark target (one single-threaded `fdbserver`, `single` redundancy, `ssd` engine, fsync always; 64 clients): 42.1 k reads/s, 8.5 k inserts, 4.0 k updates, 585 scans, against Zeta's 170 k reads. One process uses about one of the 2 CPUs, so two processes is the first thing to try before quoting it as FoundationDB's limit. The client needs `libfdb_c` and libclang, hence the `fdb` feature built only by `build-linux.sh`.

## E-0057 · 2026-12-17 · Decision (on a branch) · Leveled compaction

Leveled compaction as in RocksDB (level 0 overlapping, lower levels disjoint, `size_ratio` 10) replaced size-tiered merging; each run's level is in the manifest (format 2; format 1 still opens, R-STOR-2; R-LAT-3).

Why: size-tiered left old versions in older runs (1.9 GB on disk for 1 M keys of 1 KiB against RocksDB's 1.15 GB, too big for the page cache, scans 2.2 k/s), and its single large merges stalled writes. Leveled: 1.07–1.13 GB, scans 10.8 k/s, reads match or beat RocksDB. Writes did not: worst stall 0.5–0.9 s (RocksDB 37 ms), as level 0's compaction takes all of level 0 and what it overlaps in level 1.

## E-0058 · 2026-12-17 · Discovery · Background flushes starved a waiting writer

A writer in `make_room` waited on the flush lock; a storage worker released and retook it before the woken writer ran (the standard mutex is not fair), so the writer stalled until everything was flushed, then flushed once more without rechecking. Fix: waiting writers are counted, background work starts no flush while one waits, and the writer flushes only if the limit is still exceeded (R-LAT-3). Worst write stall 0.5–0.9 s → 187–213 ms, overwrite 302–347 k → 339–395 k ops/s.

## E-0059 · 2026-12-17 · Decision (on a branch) · Two flushes at a time, installed in order

Up to two flushes run at once but install oldest first, because reads look at frozen memtables before level 0 and the durable tag must only grow. A failed older flush makes the newer one remove its run and leave the memtable for later (R-LAT-3).

Why: one flush took about 130 ms per 64 MiB memtable (about half of it fsync) while a writer fills one in about 100 ms; the disk was not the limit. RocksDB-style graduated write delay was not taken: it smooths stalls without raising throughput and the engine cannot sleep (R-EXEC-3). Worst write latency 187–213 ms → 44–80 ms (RocksDB 40–44 ms), no backpressure wait over 20 ms; overwrite still 10–15% behind RocksDB.

## E-0060 · 2026-12-16 · Decision · Principles for performance, footprint and regions; deferred indexes as an idea

The owner added principles: simplicity is the route to performance and reliability, light footprint, performance without compromise (a known, avoidable slowdown is a defect; measurement still decides where effort goes), and design for several zones and regions. Cross-region replication is no longer a non-goal (goal 5, R-HA-6): replicas spread over regions (RPO 0) or asynchronous standbys (about 1 s lost, about 1 min to take over). Those figures follow Aurora Global Database from memory **[unverified]**; check before they become targets. Standby design is open (Q-24). Deferred indexes, filled after the acknowledgement, are an open idea (Q-25) as an explicit per-index choice; R-DATA-10 is unchanged.

## E-0061 · 2026-12-16 · Decision · The research proposals are approved

The owner approved proposals/storage-engine.md and proposals/architecture.md (SPEC §5, Q-21, R-STOR-2, R-REPL-2). Zeta keeps its own engine; A1-A8 go ahead in order. Using the Raft log as the value log (B) is deferred until those measurements; a value-addressable log record format is approved for the next log format change. C1 (append-only manifest) and C2 (misplaced-write protection) are one format change; C3, C4 later. Approved directions: idempotent writes (P6) and checked arithmetic (P7), spec text first; storage-fault-aware recovery and learners (P3, P4); a pinned git dependency on raft-rs main (P1). Store liveness and log-only replicas (P12, P13) wait for stage 3.

## E-0062 · 2026-12-16 · Dead end · Narrow level-0 compactions

Tried, following Pebble (storage proposal A2): cut flushes at level-1 boundaries and compact level 0 one slice at a time, because each level-0 compaction rewrote 280-380 MB. Against the old build (1 M keys of 1 KiB) it wrote 29% more, used more space, loaded 10% slower (474 k → 426 k) and did not improve worst-case latency (56 / 65 ms → 33 / 79 ms). Likely cause **[analysis]**: shallow slices get compacted, so level-1 runs are rewritten for less new data. Revisit with paced compaction (A7), or if a larger-than-memory benchmark (A8) shows long level-0 compactions hurting.

## E-0063 · 2026-12-16 · Discovery · The benchmark's worst latencies are the host disk's

Worst-case latencies of 0.3-0.9 s on the server benchmark came from slow Raft log fsyncs on the host disk (a VM disk flushed to macOS): all three containers stalled together, also with no flush or compaction running, and Postgres with two synchronous standbys showed the same. Not Zeta's. The benchmark cannot measure worst case below this floor; that needs separate machines with their own disks.

## E-0064 · 2026-12-16 · Discovery · Two threaded tests measured the scheduler

Two real-thread tests failed without any engine fault. The starvation test (E-0058) read frozen memtables after the writer returned, while the worker kept flushing (later redone, see E-0072). `concurrent_readers_see_whole_commits` bounded level 0 at the 20-run stall point, but after the last writer passes, already frozen memtables may still flush: the bound is 20 plus `max_frozen`.

## E-0065 · 2026-12-16 · Decision · Keys and values in shared chunks

Writers copy keys and values into 1 MiB `BytesMut` chunks that the memtable slices, with one version inline per key, so a write allocates nothing per key or value (storage proposal A1, R-EXEC-2). Why: each key held three heap buffers, and freeing a flushed 64 MB memtable took milliseconds, often on the writer's thread. Writes 50-70% faster (load 445 k → 637 k / 595 k, overwrite 337 k → 576 k / 510 k; Linux, 2 CPUs). The gain is latency on the writer's thread more than total CPU (2-3% on macOS with I/O taken out).

## E-0066 · 2026-12-16 · Discovery · Shared chunks must count what they hold, not what is live

A slice keeps its whole chunk alive, but the memtable counted only live entries: a batch overwriting one key added a few hundred counted bytes per 8 MiB request and could pin gigabytes on every replica before freezing; aborted commits and abandoned chunk tails also went uncounted. Now every byte copied or abandoned is counted, keys and values of 128 KiB or more get their own allocation (waste at most an eighth of a chunk), and `OVERHEAD` per entry is 128 bytes (R-EXEC-2). Found in review.

## E-0067 · 2026-12-16 · Discovery · The starvation test counts at the moment the writer goes ahead

Superseded by E-0072. `make_room` returned the frozen-memtable count at which it let the writer through, and the test ran two workers; it still depended on scheduling.

## E-0068 · 2026-12-17 · Decision · Durability is to become configurable

The owner wants an optional mode that acknowledges from memory (reversal recorded in E-0070). Benchmarks should cover it, comparing other databases in their relaxed modes too (Postgres `synchronous_commit = off`, Redis `appendfsync everysec`).

## E-0070 · 2026-12-17 · Reversal · Durability may be relaxed by choice

Reverses part of E-0051, which ruled out any mode acknowledging a write held only in memory. R-STOR-3 now allows a relaxed durability mode [PROPOSED], chosen explicitly and never the default: acknowledged once in memory, on disk in the background within a stated bound; it must state its loss window and report the disk lag. The default stays on stable storage on a majority (RPO 0 when a zone is lost), since ledgers and payments need every acknowledged write. Open (Q-26, R-HA-1): a majority in memory or the leader alone, the lag bound, and how to choose it with almost no configuration (R-K8S-4).

## E-0069 · 2026-12-17 · Dead end · Reordering compaction work does not end the stalls at 5 M keys

At 5 M keys of 1 KiB (about 2.5 times a node's 2 GiB), level 0 grew to 60-87 runs, writers stalled 4-22 s and point reads fell to about 21 k/s. Tried (engine benchmark, mostly single runs), then reverted:

- Making writers wait at the 20-run stall bounds level 0 and lifts point reads but halves write throughput.
- Merging level 0 into itself (RocksDB's intra-L0) helps loading but slows scans and costs write amplification (5.0x at 5 M).
- Letting level-0 work run beside a long compaction leaves less CPU and disk for flushes.

Compaction does less work per second than the writes demand, so reordering only moves the stall: writers must be slowed smoothly first (storage proposal A4). Run-to-run spread at 5 M is large (one build once overwrote 443 k/s against 146-147 k/s), so single runs settle little.

## E-0071 · 2026-12-17 · Decision · Pace writes to what storage absorbs

Superseded by E-0345. The leader paces writes (R-LAT-4, provisional; `lsm/pace.rs`, RocksDB-style delayed writes). Past 8 level-0 runs or the frozen-memtable limit, the admitted rate starts at 80% of the arrival rate, falls 20% per 100 ms while debt grows, rises 25% while it shrinks, never below 1 MiB/s. It waits on the request's task, never the replica thread, at most half the time to the deadline, else answers `Overloaded` unexecuted. Engine hard limits remain.

Why: compaction cannot keep up at 5 M keys (E-0069). Pacing at 8 runs cut the 5 M overwrite worst from 11.2-11.7 s to 178 ms and about doubled point reads (21-23 k → 50 k), at lower throughput (146-147 k → 83 k) and more write amplification (3.1x against 1.6-2.6x). Limits of 12 and 16 brought stalls back (1.8 s, 11.1 s). Without pacing even 1 M keys is a coin toss (528 k/s, or 190 k/s with 3.2 s stalls).

Review traps, fixed: refused writes must not reserve rate (pacing went on/off); with no measured rate, start from the writes seen, not the floor; a write admitted with no time to commit got an unknown outcome.

A floor on predictability, to be walked back if something better appears; throughput must come from cheaper compaction.

## E-0072 · 2026-12-17 · Fix · The starvation test drives threads instead of timing them

The writer-starvation test (E-0058, E-0064, E-0067) still failed under the whole quick tier's load. It now holds the background workers' syncs at a gate in a test-only file system and releases them one at a time, so the outcome no longer depends on scheduling.

## E-0073 · 2026-12-17 · Decision · Transactions within one range

A transaction is a list of conditions (on any record, by primary or unique key) and a list of operations, one request and one log entry (`Command::txn`), committed in one consensus round (R-TXN-1..4). An abort lists every failed condition with the record's current version, or else the first failed operation; nothing is applied, but its log index is recorded. Conditions plus operations are limited to 256.

## E-0074 · 2026-12-17 · Decision · A black-box linearizability checker

`zeta_core::linearize` (Wing–Gong with Lowe's memoization, as Porcupine; R-VER-3) sees only what clients saw and checks every simulator run against the reference model. Histories cannot be split per key: one version counter (R-DATA-11) and unique indexes couple keys.

It only finished (about 0.1 s per seed) after three changes: try known outcomes before unknown ones; in the simulator, settle an unknown outcome from the proposal's index and term in the agreed log (matching by content was tried first and either stalled or gave a false violation); place operations that change nothing as soon as possible and never revisit. On real clusters unknown outcomes stay unknown until clients retry idempotently.

## E-0075 · 2026-12-17 · Decision · Idempotent writes through sessions

R-API-6 (Q-21, P6), so a retried write takes effect once: the Raft dissertation's sessions (§6.3), bounded.

- A random 128-bit session id is registered through the log; every write carries `(session, seq)`.
- The reply is remembered in slot `seq mod 1024`, in the same commit as the effects. A retry is not compared with the original (that would need it kept); only a retry of another kind is refused. Fixed slots, not a log of replies, bound memory.
- At most 16,384 sessions, least recently used evicted by a clock in replicated state so replicas agree. An unknown session gets `SESSION_EXPIRED` and is not executed, since running it could apply a retry twice.

Rejected: a per-request idempotency key kept for a time window (needs time in the state machine, unbounded keys, and a later retry runs again silently).

Review traps, fixed: retry after a send only reads, registrations and session writes (a retried `create_keyspace` reported `DEADLINE_EXCEEDED`, which promises it never ran); release a slot on drop; after an attempt that may have run, `OVERLOADED` must be retried, not reported as not run.

Open: replies are state no user can delete, gigabytes in the worst case, so the limits may need to come down.

## E-0076 · 2026-12-17 · Decision · Atomic add with checked arithmetic

R-API-7 (P7): `add` treats a value as an 8-byte little-endian `i64`, adds within optional bounds, never wrapping, and returns the sum; out of bounds fails with `OUT_OF_RANGE` and the old value. A transfer is one transaction of two adds (`min: 0` on the debit): one round trip, no conflicts on hot accounts, where read-then-conditional-commit retried without bound.

A missing record is zero; a value not 8 bytes is refused, not padded. Little-endian because values are never sorted. Wider amounts could be a new operation. W7, uniform accounts: 19.9 k → 24.4 k transfers/s on 1 node, 13.3 k → 14.5 k on 3 (3-node p99 10.8 ms → 14.2 ms).

## E-0077 · 2026-12-17 · Decision · Snapshots fetched in chunks

A Raft snapshot was the whole database in one message, capping state at 256 MiB and stalling both replica threads. Now the message is only a marker, held back from Raft while the follower pulls the state:

- The leader pins one read view (shared by followers, released after 100 idle ticks), serves about 1 MiB per answer, at most 8 chunks per tick (R-LAT-3), and keeps up to twice the log limit so the follower does not need a newer snapshot at once.
- One request in flight. The follower writes chunks straight into new runs and installs them in one manifest commit.

Why pull, not push: the follower knows what it has, and a slow one cannot fill the leader's peer queue. A staging file rewritten at the end was rejected (one unbudgeted step as long as the state, R-LAT-1). Sending run files (needs foreign runs and range tombstones) remains an alternative.

Limits: a transfer slower than writing 2 GiB of log still restarts; the peer queue counts messages, not bytes; a receiving follower holds old and new state.

## E-0078 · 2026-12-17 · Decision · One log shared by every Raft group

All Raft groups on a node share one log, so one fsync covers every group (R-STOR-5, R-REPL-2); a segment per group would mean a file and fsync per group. Each record carries a group id; records without one read as group 1. Entries stay in memory per group, so thousands of groups will need a per-node cap.

Every new segment restates each group's hard state, compaction point and last index (STATE record), so segments can be deleted in any order. Restating the compaction point alone was not enough (found in review): a truncated tail or a snapshot-reset group's entries came back on recovery when the segment with the truncation was deleted and an older one survived. The log has no format version of its own (R-STOR-2). Resets and rotation wait for an fsync holding the store's lock, a stall once groups run on several threads.

## E-0079 · 2026-12-17 · Decision · The leader paces writes by its quorum's storage debt

Pacing (E-0071) saw only the leader's storage. Followers now report their debt once per heartbeat, and the leader paces by the worse of its own and its quorum's (the worst among the healthiest followers that complete a quorum). Not the slowest follower: one bad node would slow every write; it has its own hard limits and snapshots. Not measured with a slow follower disk.

## E-0080 · 2026-12-17 · Discovery · A short real-cluster history check catches little

A short real-cluster linearizability test with leader kills passed two seeded bugs (retries executed again; followers serving reads), which the simulator catches. It only checks that real network, client and server paths add no violation; it is not evidence that replication is right. Stronger checks need long runs with injected faults. E-0084 later found the test never compared a read with a write.

## E-0081 · 2026-12-17 · Decision · A range's state in a shared engine

Provisional (M2). Each range owns a block of 65,536 keyspace ids: the first holds its system data, the rest its keyspaces, so a keyspace lives wholly in one range with its versions and sessions; range 0 is the old layout, no migration. At most 65,535 keyspaces per range.

No range tombstones: a range snapshot installs as one new level-0 run holding the new state plus deletions for old keys it lacks. It is refused while a memtable holds keys of the range (the stage is handed back to retry after a flush) or if the range wrote since the transfer began (old writes would survive, found in review). A replica must not apply entries while its snapshot arrives. A range never freezes the shared memtable.

Acceptable only for fixed ranges: the keyspace id names the range, so splitting inside a keyspace would mean rewriting keys (R-PART-1, R-PART-2) and 65,536 range ids are too few; M3 must move range identity out of keyspace ids. Install memory and work are not bounded (one bloom hash per key, unbounded deletions per chunk, write lock held while waiting for flushes and compactions).

## E-0082 · 2026-12-17 · Decision · Several Raft groups on a node

A `Store` opens the shared engine and log once, with one `Replica` per range (range `r` is log group `r + 1`). It freezes the memtable only when every range's applied entries are durable in the log, and a range compacts its log only up to what a completed freeze made durable. A range stops applying while its snapshot arrives.

Traps found by simulation and review:

- Record the index the state itself holds, not the replica's applied count: empty entries advance only the latter, so the log was compacted too far.
- After an abandoned fetch, apply skipped entries from the log in order.
- A resent snapshot message is a duplicate, not a new transfer.
- With many ranges some leader is nearly always ahead of its fsync, so the freeze never happened (memtable 15 times its size); past twice its size the store waits for the log writer, then freezes.
- A shared range compacts its log only past half its limit, else per-range fsyncs (R-STOR-5).

## E-0083 · 2026-12-17 · Dead end · Sharing read buffers between merged blocks

Tried to cut compaction CPU by letting a merge's blocks share the read buffer instead of copying. No difference beyond run-to-run spread (overwrite 196–227 k → 218–235 k, 1 M keys, 2 CPUs), so dropped: the copy is not what limits compaction.

## E-0084 · 2026-12-17 · Decision · A cluster of fixed ranges, routed by keyspace

R-PART-5: the range count is fixed at cluster creation (`--ranges`, default 1, kept in the data directory), a knob (R-K8S-4) justified only until splits (M4). A keyspace lives in range FNV-1a-64(name) mod count, so no schema change or index write crosses ranges, but one keyspace never spreads. Cross-range transactions are refused until R-TXN-6. Sessions and versions are per range. Clients route by topology and `NOT_LEADER`; nodes do not forward (R-WIRE-2 waits for M3). The frame header's request id names the range.

The E-0080 test chose key and operation from the same bits, so no read was compared with a write; fixed.

Fixed in review: one registration lock per range (one electing range held up all others), and one node-wide pacing debt, the worst (per-range debts flipped pacing on and off).

Results (one run): six ranges raised point reads 162 k → 212 k/s and doubled index scans, writes stayed about 9 k (shared host disk). Open: nothing balances leaders (R-PART-3); W7's two keyspaces may land in different ranges.

## E-0085 · 2026-12-17 · Discovery · A quiet range kept the whole shared log

A range with no traffic never compacted, so no shared-log segment could be deleted. Compacting it was not enough: empty leader entries advance the applied index but not the one recorded in state, which caps compaction. Fix: once closed segments pass the log limit, a range pinning the oldest records its applied index with an empty write, asks for a freeze, and compacts to its durable index without keeping entries for lagging followers (they use snapshots).

## E-0086 · 2026-12-17 · Decision · Compaction rides the next group commit

`compact` hands its record to the log writer without waiting, sharing the next fsync, because per-range fsyncs break R-STOR-5. Segments it frees are deleted only once the record is durable; deleting earlier leaves a gap in a group's log after a crash (the range simulation catches it).

## E-0087 · 2026-12-17 · Decision · Nodes forward requests to range leaders

A request for a range another node leads is forwarded there over one multiplexed connection per peer, because R-WIRE-2 lets any node take any request and only the Rust client handled `NotLeader`. The `NO_FORWARD` frame flag asks for the redirect instead; a forwarding node sets it too, so a request is forwarded at most once. It keeps its deadline and origin; a failure before sending is `NotLeader`, after sending an unknown outcome, `Unavailable` (R-API-5).

Review lessons: take the deadline just before sending (or the leader can execute after the client gave up), refuse as `Overloaded` when the queue is full instead of waiting, and close a connection that answers nothing (half-open). Open: forwarding is unauthenticated (Q-8); failed connects are not remembered.

## E-0088 · 2026-12-17 · Decision · Peers check each other's range count

A node started with fewer `--ranges` than its peers still voted and could lead, placing keyspaces in other ranges, so reads could miss writes. Each peer connection now opens with `MSG_HELLO` carrying the range count, and a mismatch closes it, cutting the node off from Raft. The hello carries no cluster identity (Q-8).

## E-0089 · 2026-12-17 · Decision · Leaders spread over nodes by preference

Elections often put every leader on one node (R-PART-3). Range r prefers voter r mod n in id order, so all nodes agree and leadership never bounces. A leader transfers only after leading for three election timeouts (so it is not handed back to a node that just stopped) and only to a preferred node that is recently active and has the whole log. Zones, load and replica placement are not considered. Under constant writes the move may be delayed until a quiet moment.

## E-0090 · 2026-12-17 · Discovery · A scan bound lost random sessions

Acknowledged writes were lost because the session scan ended at prefix + 0xFF, exclusive, so random session ids starting with 0xFF were forgotten on reload; restarted followers then refused entries the leader executed, and replicas diverged silently. Fixed with `layout::prefix_range`, which bounds by the prefix's successor. Lessons: test data must come from the real distribution (test ids all started 0x00); applying a committed entry must depend only on replicated state, not on an in-memory cache rebuilt from storage.

## E-0091 · 2026-12-17 · Discovery · Where a commit's time goes at 64 clients

Why Postgres won W2 and tied W7 (one node, 2 CPUs):
- A closed loop of 64 clients measured latency, not capacity: at 256 clients Zeta reached 37 k/s on W2 and W7 while Postgres fell to 19.3 k and 15.8 k. So benchmark at several concurrencies, long enough to include Postgres's checkpoints.
- A W7 transfer took about 2.8 ms, about 1.2 ms of it waiting for log fsync.
- W2's fsyncs took 1.4-3.2 ms against W7's 0.7 ms because Zeta's flushes and compactions share the disk. This is disk contention: 50 MB/s of other writes slowed a small fsync from 0.7 to 2.4 ms, synced or not.
- B-epsilon trees or SplinterDB would not help: the data fits in memory, and the cost is fsync latency and hand-offs.

## E-0092 · 2026-12-18 · Decision · Transactions share log entries with writes

A replica pass now puts all writes and transactions for a range into one entry, in arrival order; an aborted transaction rolls back to its savepoint. Kept for simplicity and up to six times fewer entries, although throughput did not change (W7 24.2 k/s at 64 clients and 35.7 k/s at 256, against 24.6 k and 37.0 k), so per-entry work was not the ceiling. A storage error now fails the whole entry. `max_batch` (1024) counts transactions too, of up to 256 parts each, so watch p99. Older binaries cannot read the new entries (Q-23).

## E-0093 · 2026-12-18 · Discovery · Where a commit's time goes

The 1.6 ms E-0091 blamed on hand-offs was mostly applying: hand-offs cost about 0.27 ms, but replies waited until every committed entry of a pass was applied. Sending each entry's results as soon as it is applied took W7 at 64 clients from 24.8 k/s to 26.5 k/s.

Dead ends, too small or no gain:
- Two overlapping log syncs: 24.2 k/s against 25.6 k/s at 64 clients, though they helped in a plain loop. Done safely it needs a file handle per sync thread, since Linux reports a writeback error to only one `fdatasync` per open file description.
- Keeping commit-index-only hard-state changes out of the log: within noise.
- Preallocated segments: fdatasync p50 0.54 ms against 0.57-0.62 ms (but see E-0116).

## E-0094 · 2026-12-18 · Decision · The log may have a volume of its own

Optional `--log-dir` puts the Raft log in its own directory, since on a shared disk flushes and compactions slow log fsyncs (E-0091). It is the one setting R-K8S-4 allows only with a reason. Rejected: I/O priority from user space, which a probe showed does not help (contention is in the device queue and cache flushes; holding writes back starved them). A node refuses to start with segments left in the data directory, or with state but no log, as it would forget votes or writes. Nothing binds a log to its node's data yet (needs a format change, T-005). The gain was not measured: one disk.

## E-0095 · 2026-12-18 · Discovery · The replica thread is the ceiling with requests in flight

With 16 requests in flight the one replica thread ran at 87-91% of a core on 2 and 4 CPUs alike (W7 about 44k/s, W2 about 68k/s). Writes are now encoded for the log on the receiving tokio task, byte for byte as prost would, and the leader applies the ops it kept instead of decoding. W7 at 64 clients x16 went from 44.2k to 55.7k ops/s; W2 was unchanged (the insert path dominates).

## E-0096 · 2026-12-18 · Experiment · Replica threads per group of ranges

Range r driven by thread `r % N`: on 4 CPUs W2 over 6 ranges went from 59.8 k (1 thread) to 72.7 k (4 threads); on 2 CPUs no gain, the node already CPU-bound. It only helps loads spread over ranges. It needed `Lsm::write` to stop holding the write lock for the whole write. Built as the design in E-0103.

## E-0097 · 2026-12-18 · Discovery · Apply's lookups cost memory latency, and W7 is bound by the log again

Dead end: a hash table per cached block cut run lookups from 17% to 7.6% of the replica thread in the profile, but its CPU did not move. The cost is the memory miss on a cold block, which just moves to the key and value read; a hash index beside the memtable's B-tree would be the same. W7 with 16 in flight is bound by log sync latency and variance and by applies delaying the next proposal. What would help: fewer memory accesses per write, applying off the proposing thread (T-039), the log on its own volume (T-005).

## E-0098 · 2026-12-18 · Decision · A node must scale with its cores

The owner's goal of using 4 to 64 cores became R-PERF-4 (proposed): throughput on a load spread over ranges grows roughly linearly from 2 to 64 cores, more cores never make it worse, and no lock, queue or structure on every write unless benchmarked free. The approach is open: replica threads per range group (default candidate, E-0096), thread-per-core (R-EXEC-1), a pipeline, parallel execution within a range, key splitting (T-040).

## E-0099 · 2026-12-18 · Discovery · Postgres's checkpoints cost it little here

Making Postgres checkpoint about every 64 MiB of WAL did not change its numbers beyond noise (W2, 1 in flight: 25.8 k/s against 24.2 k/s), so the comparison was not flattering it; the gap is Zeta's write amplification and commit path (T-037, T-005). Larger-than-memory tables could change this (T-004).

## E-0100 · 2026-12-18 · Discovery · Inline key heads in the memtable

Memtable key comparisons were about 15% of the replica thread (`memcmp` through a pointer). Each tree key now carries its first 16 bytes inline as a zero-padded big-endian `u128`, falling back to full bytes on a tie. W7 (64 clients x16) went from 58.7 k/s to 64.7 k/s, W2 from 71.6 k/s to 73.7 k/s. An adaptive radix tree or skiplist was left out (T-041).

## E-0101 · 2026-12-18 · Discovery · Where W2's disk writes go

One node, 2 CPUs, 2 GB, 64 clients:
- Compaction dominates and grows with the data: 2x the user bytes at 1 GB, 4x at 9 GB, 64% of all disk writes in a 120 s run, because leveled compaction rewrites every 1 KiB value at each level. This led to blob files (E-0102).
- At 1 in flight the log wrote 2.7 times its content to disk, since each small fdatasync rewrites whole 4 KiB pages; preallocation and whole-page or O_DIRECT writes would cut that (T-042).

## E-0102 · 2026-12-18 · Decision · Large values go to blob files

[PROPOSED], merged under a blanket night approval, open to revisiting. Values of 512 bytes or more are written once, at flush, to a blob file; runs hold a 24-byte pointer that compaction copies (manifest format 3), following RocksDB's BlobDB. Compaction collects garbage in files at least half garbage, and a garbage-driven rewrite reaches runs that only move by trivial moves. The threshold is a constant (R-K8S-4).

Rejected: the Raft log as value log (ties log retention, snapshots and the shared log to GC); separating at compaction (values would still be copied once); WiscKey's single value log was passed over.

Lessons: caching each blob value alone cost W4 38% and W5 25%, so cache 32 KiB regions; take a region's length from the file when reading it, since a flush cuts its run before finishing the blob file.

Measured (2 CPUs, 64 clients): W2 x16 +8.5% over 30 s (67.8 k to 73.6 k) and +29% over 90 s, storage writes per op -41% and -44%; W4 -10%, W5 -6%; disk space under W3 overwrites about 30% higher. Reads near the threshold pay a second lookup (T-043).

## E-0103 · 2026-12-18 · Decision · Replica threads, one per core, for groups of ranges

A node runs one replica thread per core, at most one per range; range r is driven by thread r mod n, derived and not a setting (R-PERF-4, R-K8S-4). `Lsm::write_disjoint` locks only to commit, and only thread 0 maintains, with every range locked, so a freeze records exact applied indexes. At 6 CPUs, 8 ranges: W2 76.2 k to 91.0 k, but W1 247 k to 222 k, because each strong read asks its range's thread for a permit (fixed in E-0104).

## E-0104 · 2026-12-18 · Decision · Strong reads under a lease run on the request's task

[PROPOSED] consensus logic, merged under a blanket night approval, open to revisiting. Each replica thread publishes a **read gate** (lease end in real time, commit index of the lease's term, applied index). A read takes a ticket if the lease is open and applied has reached that commit index, reads a snapshot, and keeps the result only if the ticket still holds afterwards; otherwise it asks the thread for a permit. This replaces two thread hops per read.

Safety points for any change: acknowledged writes are applied before the ack; the gate's lease ends one tick before the replica's in real time; the gate closes before anything of a leadership transfer leaves, and closing bumps an epoch so old tickets stay lost.

W1, 64 clients x16: 218 k to 353 k on 6 CPUs with 8 ranges, 156 k to 231 k on 2 CPUs (p99 there 12 to 17 ms).

## E-0105 · 2026-12-18 · Discovery · W2's worst latencies are file-system stalls

W2's p99.9 of 130-450 ms (16 in flight) is the file system (btrfs in the benchmark VM) stalling all syncs at once: log fsyncs and storage syncs stalled equally long in the same windows. The suspected `make_room` never waited, so moving it off the replica thread (T-015) would not help. A separate log file system (E-0094) is the remedy. Recheck on ext4 or XFS on NVMe before acting (T-046).

## E-0106 · 2026-12-18 · Decision · The server allocates with jemalloc

72% of the replica thread's context switches were waits on glibc's arena lock: requests are allocated on tokio threads and freed on the replica thread, and replies the reverse. A branch-free block search changed nothing, since the thread was waiting, not short of CPU. On 6 CPUs W7 at 32 in flight went from 83.2k (glibc) to 111.9k (mimalloc) and 112.1k (jemalloc); on 2 CPUs at 16 in flight from 68.0k to 87.5k. jemalloc was chosen over mimalloc for slightly faster reads and years of use under a Raft database; mimalloc has lower peak memory on reads. Only the server binary uses it. Merged under a blanket night approval, to be revisited. The real remedy is R-EXEC-2.

## E-0107 · 2026-12-18 · Discovery · The linearizability checker pruned by part of a state

A reported violation was a checker bug: its memo key covered only part of each record's content, so viable states looked already ruled out (it could only report false violations). It surfaced once the simulator confirmed gate reads 1-29 ms after reading (E-0104) instead of at the same instant; simulated steps must let time pass between a read and its check.

## E-0108 · 2026-12-18 · Decision · Kubernetes, first slice: an admin endpoint and members from the StatefulSet

- Members come from the StatefulSet's name and size (R-K8S-6), with no discovery protocol that could form a second cluster.
- Ready (R-K8S-5) means every leader is known and the node has caught up once; it then stays ready under load. "Applied all I know committed" was wrong, since a far-behind raft-rs follower only learns commit indexes up to what it holds; compare with the commit index from the leader's appends or a snapshot, after waiting the longest election timeout.
- The admin endpoint (R-WIRE-3, R-OBS-1, R-OBS-3) is a small hand-written HTTP server on its own port; move it to hyper when the gRPC gateway (R-WIRE-5) arrives, still on its own port.
- Knobs: `--admin`, and chart-only `--peer-service`, `--cluster-size`, `--pod-name`.
- Review: the chart's size guard is skipped by `helm template` or a reinstall over kept volumes; E-0110 fixes the cause. Zone detection (R-K8S-3) is not done.

## E-0109 · 2026-12-18 · Process · New crates no longer need approval

The approval rule pushed agents to write code a well-maintained crate already provides. Crates still need restraint and a reason in the commit message, and core crates take only what runs under the simulator (R-EXEC-3).

## E-0110 · 2026-12-18 · Decision · The Raft configuration is data in the log

Voters came from arguments on every start, so a rolling restart from 3 to 5 could elect two leaders in one term. A CONF record now holds each group's `ConfState` (R-REPL-3), restated in every segment; arguments give voters only to a log with none, and otherwise only say how to reach peers. Older logs adopt the voters once (R-STOR-2); downgrades are unsupported.

## E-0111 · 2026-12-18 · Discovery · A rescheduled pod was unreachable for minutes

On Kubernetes, the leader kept connecting to the deleted pod's old address: a connect to a vanished address waits about two minutes before the name is resolved again, and Raft's peer connections had no timeout. Every peer dial now gives up after 1 s, and on Linux `TCP_USER_TIMEOUT` drops a connection with data unacknowledged for 5 s.

## E-0112 · 2026-12-18 · Discovery · A rolling restart stalled every write for 6 s

Senders never read from their one-way peer connections, so they missed a peer closing; a follower's vote went down the dead connection and the election stalled (R-HA-4). The sending side now also reads and redials at once: 5.9 s fell to 141-249 ms. Raft unchanged.

## E-0113 · 2026-12-18 · Decision · Membership changes, and replicas that lost their data

- Members change one at a time (add learner, promote, remove), so no joint configuration; that would only help when moving a live replica.
- A replica that lost its data gets a new identity, joins as learner and replaces the old one: under its old one it could vote twice or lose acknowledged writes. Rejected: "an empty replica must not vote", as Raft counts acknowledgements too and it could only be demoted through the log it would refuse.
- A founded group starts from an empty snapshot at index 1, term 1, so joiners learn the founding voters.
- A CONF_AT record names the change a configuration came from, so replay skips changes already reflected.
- raft-rs trap (found by the simulator): a change whose transition is not `Auto` enters a joint configuration even if single; an `Explicit` one is never left, and later changes silently become empty entries.

## E-0114 · 2026-12-18 · Decision · How a node finds out whether to found the cluster or join it

A replica id is the node's slot (low 16 bits) plus an incarnation (0 for founders, random 32-bit for joiners), kept in a `NODE` file. A node with empty data asks every peer: any "formed" (some range past term 1) makes it join; it founds only when **every** peer answers empty or founding, since with a majority rule two wiped nodes could found over the old cluster (R-K8S-2). "Formed" is read from disk at start and latched, so a restarted node never answers "founding" early. A joiner is not ready until the old replica is replaced. Joiners announce id and address, so a cluster grows without rollout and join waiting on each other; leaders make the changes, and never remove a voter before its successor votes.

Rejected: DNS or an operator (neither knows whether data existed); a random incarnation on every empty start without asking (a first start would be all joiners).

Review found bugs to avoid: "formed" must look at any range's term; removal must depend on who the leader hears from, not on announcements; probe replies carry founding slots; joined nodes keep announcing. Limits: if all nodes that knew the cluster lose data at once it is refounded empty (beyond R-HA-1); shrinking is unsupported.

## E-0115 · 2026-12-18 · Reversal · Benchmarks leave the full tier

The full tier spent most of its time on benchmarks whatever the change was. quick and full are now functional only; a perf tier holds benchmarks and runs only those a change may affect (SPEC §10.1, approved by the owner).

## E-0116 · 2026-12-18 · Decision · A zero-filled runway ahead of the log

Each append past the file's end also committed a new file size: on ext4 a synced 16 KiB append took 1.8-5.7 ms against 0.7-1.4 ms into zero-filled space (btrfs 1.7-2.7 against 0.7-0.96). The log now writes 1 MiB of zeros ahead (`RUNWAY`), and replay treats an all-zero tail as segment end. `fallocate` was rejected: on ext4 the first write still commits metadata. Older builds reject the new segments (owner approved). Not measured end to end.

## E-0117 · 2026-12-18 · Decision · Cross-range transactions by locks first; timestamps in Stage 4

Superseded by E-0317, which took the locks out. Cross-range transactions know all keys upfront (R-TXN-1), so strict two-phase locking gives serializability and real-time order without timestamps (R-TXN-6), and multi-range strong reads validate by re-reading versions (R-TXN-9). HLC and MVCC, with commit timestamps (R-TXN-7), move to Stage 4, where scans, stale and follower reads and CDC ordering first need them (R-CONS-2, R-CONS-3, R-CONS-4, R-CDC-3); until then the R-CONS-7 anomaly cannot occur. The owner approved this change to a [DECIDED] item and also asked to compare against one Raft group with none of this machinery (T-058).

## E-0118 · 2026-12-18 · Design · A range's side of cross-range transactions

Superseded by E-0317, which took the locks out. A prepare runs on a savepoint, records every key read, and rolls back; it locks every user key actually read or written, which stays right as operations change. The intent keeps the computed writes and outcomes, so commit applies exactly them. Writes and reads touching locked keys wait; with no locks nothing is recorded or checked. Markers of resolved or refused transactions stop a late prepare from locking again. Not built: forgetting markers, and deduplicating retries of a whole cross-range transaction (R-API-6).

## E-0119 · 2026-12-18 · Discovery · An attempt aborts only once a part refuses for good

Treating a lost reply or a part that gave way as a refusal was unsound: a late or landed prepare let recovery commit what the coordinator had reported aborted. An attempt aborts only once some part refused for good (a recorded refusal marker); an unknown or yielding part is asked to recover, answering prepared or recording an abort. The random test found it only past its default seed count (seed 51), so it now runs 100 by default and 10,000 in full.

## E-0120 · 2026-12-18 · Design · Servers coordinate cross-range transactions

- The anchor range's node coordinates, not a fixed coordinator.
- A request meeting a lock re-runs with a 1 ms to 8 ms backoff; after 200 ms the waiter recovers the holder (at most 64 per node).
- Once prepares are out, an undecided transaction at its deadline answers unknown, never `DEADLINE_EXCEEDED` (R-API-5, R-API-6); background finishing is capped.
- Age is the coordinator's wall clock; a retried attempt keeps it, so it eventually becomes oldest.
- With no known leader a step tries the other nodes in turn.
- Test lesson: a node killed in-process kept its connections, which answered `NotLeader` for the dead instance; connections now belong to the accept task.

## E-0121 · 2026-12-18 · Discovery · Cross-range transfers over Raft, and giving way to a dead holder

The ranges simulation runs cross-range transfers with dying coordinators and late or lost resolves (catches E-0119's mistake among others). It found a liveness gap: under wait-die only waiters recovered a dead coordinator's locks, so younger transactions gave way forever (commits fell to a twentieth). Giving way to the same transaction across attempts now counts as waiting, so it gets recovered.

## E-0122 · 2026-12-18 · Decision · CDC consumers keep their own cursors

R-CDC-7: the owner chose client-stored cursors (R-CDC-4) over durable named subscriptions and consumer groups, so the server holds no per-consumer state. Those belong in a layer above `subscribe`.

## E-0123 · 2026-12-18 · Design · Commit timestamps, MVCC and CDC: the plan

Stage 4 plan (`proposals/hlc-mvcc-cdc.md`; R-TXN-7):

- Commit timestamps are fixed at apply as `max(leader's stamp, previous + 1)`, so replicas agree and they increase whatever clocks do.
- Record versions stay counters: clients condition on them, and a cross-range part reports them at prepare.
- Resolved timestamps come from the log, held below any unresolved part.
- The engine keeps 30 seconds of versions; a day would slow reads and compaction. (The separate CDC log was replaced by E-0131.)

## E-0124 · 2026-12-18 · Design · Versions in the storage engine

- A newer source must never hold a key at a lower timestamp than an older one, or point reads and merges break. The snapshot-install stamping rule here was reversed by E-0125.
- A key's versions can span blocks: reads and forward scans start at the block before the first that starts with the key (the random model test missed this). Runs are cut only between keys.
- The history horizon follows commit timestamps (30 s behind), not the clock, and is persisted so no read after restart reaches below what compaction dropped.

## E-0125 · 2026-12-18 · Discovery · Snapshots must carry real timestamps

- Stamping all snapshot keys at one timestamp (E-0124, now reversed) lost committed writes: a later resolve can write below it and compaction keeps the stale version. No single stamp works; snapshots carry each key's real commit timestamp, and a deleted key takes that of the version it hides.
- A batch with no operations (a new leader's empty entries) must not move the commit timestamp, or replicas disagree.

## E-0126 · 2026-12-18 · Discovery · A prepare refused on a stale read

A prepare checked conditions before looking for locks, so it refused for good on stale state; it now gives way if any key it read is locked. Found only at seed 82, past the quick tier's 40: hence the scaled run in the full tier.

## E-0127 · 2026-12-18 · Decision · Reads at a timestamp, from the log alone

A range reads at any timestamp between two bounds from stored state, no new protocol. Resolved timestamp: last commit, or below the lowest stored prepare, computed by scanning intents on demand (nothing to rebuild after restart). History floor: the engine horizon or the last installed snapshot if later, recorded per range because the engine is shared. View and bounds come from one engine view. `NotResolved` never reaches a client; below the floor is `SnapshotExpired` (R-CONS-2).

## E-0128 · 2026-12-18 · Decision · Scan pages share their first page's state

Later scan pages read at the first page's commit timestamp (R-CONS-2). An unresolved part met there is reported as `Locked`, so lock wait can recover it. This exposed two E-0127 bugs: an idle range on a shared engine refused reads of its latest state (floor is now the lower of horizon and its last commit, then the install floor if later), and writes with no log index did not store their commit timestamp.

## E-0129 · 2026-12-19 · Discovery · Every commit advances the commit timestamp

Writes with no log index left the commit timestamp unchanged, so two versions of a key could share one. Every commit now advances it.

## E-0130 · 2026-12-19 · Decision · Idle ranges propose entries that only move time

Idle ranges' resolved time stalled follower reads and CDC, so a leader more than a second behind with nothing in flight proposes `Advance` (R-TXN-10; see E-0154). Rejected: CockroachDB's per-node side transport, a second path with its own correctness argument, while per-range entries cost nothing measurable at one range by default (R-PART-5). Revisit with a measurement once there are thousands of idle ranges per node.

## E-0131 · 2026-12-19 · Decision · CDC is a state feed, read from a changes index

CDC means a consumer holds the database's state (current, then changes), not every version. Chosen: a changes index, one entry per record at its latest commit timestamp, with delete markers, about one more secondary index (compared in proposals/cdc.md with block-skipping scan, compacted log, hash-tree sync, learner).

- Rejected: pushing to Kafka or NATS from the core (needs durable tracking and an outage buffer that can stall writes; adapters stay outside, R-CDC-7).
- Rejected: a change log, about 170 GB per replica for 24 h at 10,000 writes/s of 200 bytes.
- Given up: intermediate versions, transaction ids, previous values (Q-17).

## E-0132 · 2026-12-19 · Decision · A change feed can be switched off, per keyspace or for the cluster

Owner-requested `changes` flag per keyspace, since a feed costs about one more secondary index; cluster default `--changes on|off` (on), filled in before proposing so replicas agree (a new knob, R-K8S-4). Fixed at creation: changing it needs a backfill or cleanup nobody asked for.

## E-0133 · 2026-12-19 · Discovery · The change feed index finds old entries from the engine's version timestamps

A write finds the old feed entry from the version timestamp the engine already keeps (E-0125), costing no extra read for a live record. Cross-range parts are indexed at resolve but at the transaction's timestamp, or a feed round could miss them for good. Review found an older bug: savepoint rollback did not restore `write_ts` timestamps (against R-TXN-10).

## E-0134 · 2026-12-19 · Decision · Three rules against stale roadmap and architecture docs

Docs had fallen behind the code; the owner added CLAUDE.md rules (update docs in the same commit, reviewer gets them, end-of-session audit). A mechanical lint was rejected as too narrow.

## E-0135 · 2026-12-19 · Reversal · Diagrams in Mermaid instead of ASCII

The owner reversed E-0026 (ASCII diagrams): Mermaid renders on GitHub and stays diffable. Layouts it cannot draw, like byte positions, stay plain text.

## E-0136 · 2026-12-19 · Decision · Reading a change feed in the core

`Db::changes` pages one keyspace's feed as of the resolved timestamp. Merging keyspaces or ranges belongs in the client (R-CDC-7). `limit` counts entries visited, so progress stays bounded. The history-window limit on rounds (T-062) was removed by E-0138. Review bug: a start above the resolved timestamp must fail with `NotResolved`, not become a watermark.

## E-0137 · 2026-12-19 · Discovery · A record created and deleted in one commit is no change

A commit that created and deleted a record (or a part removing an absent key) emitted a delete (against R-CDC-2). It now reverts its own feed writes rather than rewriting old values, which would restamp them.

## E-0138 · 2026-12-19 · Decision · A change feed round outlives the history window

Rounds limited to 30 s could fail for ever on a large backlog (R-CDC-4). A round past the history continues at the oldest timestamp kept (the newest could starve a slow consumer of watermarks); nothing is missed. A bootstrap skips delete markers only up to its first timestamp, so records already sent get their deletes. Rejected: capping round size, which does not bound a slow consumer.

## E-0139 · 2026-12-19 · Decision · Read modes on the wire

R-CONS-3..6: followers serve from their resolved timestamp (E-0130), no separate closed timestamp; a replica not fresh enough redirects or forwards to the leader (R-WIRE-2), and followers never wait or start recoveries. Rejected: a new error code (duplicates `NOT_LEADER`); waiting on a follower, which costs a cut-off one the read's deadline.

## E-0140 · 2026-12-19 · Decision · Change feeds on the wire

- Clients poll pages; a push stream would need per-subscriber server state (R-CDC-7). Any replica serves.
- Merging ranges by lowest watermark is not exact (a range ahead cannot give back older state), so requests carry `upto` and the client ends all rounds at one timestamp.
- Cursors do not record key bounds, so a resume takes the same ones (see E-0232).
- Review: the per-node page budget (four) must cover only the read, not forwarding.

## E-0141 · 2026-12-19 · Decision · Purging old delete markers

The first batch or `Advance` in each second of commit time purges in the same commit, so replicas agree with no extra task or entries; at most 1024 entries per range (R-LAT-3), so over about 1024 deletes a second keeps markers past a day. A cursor below the purge frontier expires even if nothing between was purged (looser reading of R-CDC-5).

## E-0142 · 2026-12-19 · Decision · The CDC conformance test

R-VER-7 runs in the range simulator, which already has the faults, checking each common watermark against an as-of read.

## E-0143 · 2026-12-19 · Discovery · The linearizability checker fixed blind writes too early

The checker fixed early any operation leaving state unchanged; a blind write (delete of an absent key) can, giving false failures. Only operations changing no state at all (`Model::read_only`) may be fixed early.

## E-0144 · 2026-12-19 · Decision · The meta range: one directory for every keyspace

R-PART-6 (`proposals/multi-raft.md`): the catalog lives in range 0, which also holds data and never splits; proposing schema changes per range was rejected (orders could differ). Placement goes to the range with the fewest keyspaces, not a name hash, so it can change later. Each range leader reconciles its catalog; installs carry a sequence count, as versions alone let a stale install remove an index after a leader change. A schema change is answered only once its range has installed it.

## E-0145 · 2026-12-19 · Decision · Read timestamps from beyond every clock are refused

`session` or `as_of` timestamps more than twice `MAX_CLOCK_JUMP_MS` ahead are refused. A leadership check during `as_of` waits was built and removed: `check_quorum` already bounds them, and nothing measured asked for it.

## E-0146 · 2026-12-19 · Discovery · A leader kept proposals a later leader had truncated

Proposals truncated by a later leader stayed pending in idle ranges, blocking `Advance` (E-0130) and freezing resolved time. Each tick fails old-term proposals the log no longer holds. The simulator found it only after session reads changed its schedule.

## E-0147 · 2026-12-20 · Decision · Structured logs and the remaining node metrics

JSON logs via `tracing` from a background thread with a queue of 10,000 lines, dropping when full, so stderr never blocks (R-OBS-2); level fixed at info (R-K8S-4). Per-subscription CDC lag cannot be reported (no subscriptions); resolved-timestamp lag bounds it (R-OBS-1).

## E-0148 · 2026-12-20 · Decision · A store id pairs the data and log directories

Another node's `--log-dir` looked valid (every single-node cluster is replica 1), so both directories carry a random id in `STORE`. Older data is marked at next start, which cannot catch an already wrong pairing.

## E-0149 · 2026-12-20 · Decision · How a node learns its zone

R-K8S-3: the node reads its Node object (the downward API lacks node labels; ClusterRole `get` on nodes only); `ZETA_ZONE` overrides. An init container with `curl` was rejected. A missing zone does not stop startup.

## E-0150 · 2026-12-20 · Decision · Removing nodes, and evacuating a zone

Explicit removal (T-051, R-HA-5), owner's rules: recorded in the meta range; a removed slot returns only if admitted and with empty data (one rule for all); refused only if the rest would lack a live majority (no floor of three); "live" is heard within two election timeouts (raft-rs's flag resets too often); a removed leader transfers first. While all nodes hold all ranges, evacuating a zone is removing its nodes (T-056). Node commands use the client protocol; the admin endpoint stays read-only.

## E-0151 · 2026-12-21 · Decision · A node removed while down learns it from the meta leader

A node down at removal learns it by probing peers, but only the meta leader may say `removed` (E-0150): a stale peer could make an admitted, wiped node refuse its fresh data.

## E-0152 · 2026-12-21 · Decision · Scans hold their snapshots on the node serving them

The owner chose snapshot holds over a longer history window (T-062): 60 s per page, at most an hour, on the serving node. Rejected: leader leases carried in the Raft log, a replication change for something replicas may differ on. A lost node falls back to the 30 s window.

## E-0153 · 2026-12-21 · Decision · Change feed retention is a setting, carried in each entry, with a disk budget

`cdc_retention` (R-CDC-5, default a day) is an owner-requested knob (R-K8S-4). Each entry carries its leader's retention, since local values would let replicas purge differently. Below 10% free disk, leaders propose at most an hour; a full follower alone shortens nothing.

## E-0154 · 2026-12-21 · Decision · Ranges read at followers are advanced every 200 ms

Owner kept one session timestamp across ranges; advancing every idle range every 200 ms was rejected as unmeasured cost. Instead a leader that serves a follower-eligible read advances at 200 ms lag for 10 s (T-066). Simulator: followers serve 96% of 500 ms `bounded` reads (44% before); `session` reads after another range's write barely gain (3% to 7%).

## E-0155 · 2026-12-21 · Decision · A client named its zone reads from the nodes there

`Client::prefer_zone` reads from live nodes in the given zone (R-CONS-3); stale ones forward, so correctness is unaffected. The application passes the zone rather than the client needing Kubernetes access; the list is not auto-refreshed.

## E-0156 · 2026-12-21 · Discovery · The lease margin holds for clocks up to 5% apart

Lockstep simulator clocks never exercised `LEASE_MARGIN_TICKS` (R-HA-2a, T-048). With per-node clocks, tests pass at 5% drift and fail (stale read) at 30%. R-HA-2 gives no number; 1% would be safe.

## E-0157 · 2026-12-21 · Decision · Bulk operations reuse the single-operation paths

R-API-8: bulk operations reuse single-operation paths. `write_many` items each have their own session origin (applied at most once) and take only free sequence numbers (no deadlock). Delete steps are up to 1000 deletes, not atomic (transactions hold at most 256 parts). Rejected: SST-style ingestion bypassing the log, with no measured bottleneck.

## E-0158 · 2026-12-21 · Discovery · Fixes from the review of stage 4 and bulk operations

- All scan pages, the first included, must go to one node, or the held snapshot (E-0152) is elsewhere.
- Range delete resumes at, not after, the last key (prefix bounds skip (1, x)) and picks keys as a strong read does.
- Batched writes use the same waiting loop as single ones; `Overloaded` items are resent with the same origins.

## E-0159 · 2026-12-21 · Decision · MariaDB joins the benchmark comparison, with two engines

InnoDB (B-tree) and MyRocks (LSM) separate engine from server cost; Aria and ColumnStore are not OLTP. Three-node Galera runs on request, noting its commit is weaker than quorum (research/mariadb.md).

## E-0160 · 2026-12-21 · Decision · Benchmarks measure latency at a rate, and find rated capacity

Closed-loop latency hides stalls (coordinated omission). `--rate` measures from when each request fell due (spinning the last 100 µs, as tokio's timer wakes about a millisecond late); `--slo-p99` finds rated capacity (R-PERF-5 [PROPOSED], R-LAT-1): p99 within target, at most 0.1% failures. The closed loop stays for comparison. MariaDB's pool reset had dropped prepared statements. Open: p99 targets, Poisson arrivals.

## E-0161 · 2026-12-21 · Decision · W8, placing an order, the way each system's applications do it

W7's one-statement transfer flatters Postgres. W8, a simplified TPC-C New-Order, is written as each system's applications would (interactive locking on Postgres; `get_many` plus one transaction of checked adds on Zeta). It should show whether R-TXN-1 suffices or R-TXN-5 is needed. Counting it for R-PERF-1 is the owner's call.

## E-0162 · 2026-12-21 · Decision · Zeta must beat Postgres on rated capacity and at a common rate

Owner: R-PERF-1 requires, on every standard workload, higher rated capacity and lower p99 and p99.9 at a common 80% of the lower capacity, so latency is compared unsaturated (E-0160).

## E-0163 · 2026-12-21 · Experiment · Which storage ideas to try, and the log's write path

Research, nothing decided (`proposals/ssd-storage-directions.md`):

- Gaps to Postgres and RocksDB come from the engine's build (single compaction, scan path, no compression, FIFO cache, blob region reads) and btrfs fsyncs, not from the LSM.
- The strong rival is an out-of-place B-tree (LeanStore write amplification 4.7 to 0.6); reversing Q-5 (E-0046) needs a contest against a fixed LSM first.
- Direct writes to pre-zeroed log segments: 1.9-2.8 KB device writes per 1.2 KB record, against 5.3-6.8 KB (ext4) and 12-28 KB (btrfs) buffered.
- A Codex log-structured engine (p99.9 94-267 ms against 13-17 ms) was not promising; unverified.

## E-0164 · 2026-12-21 · Discovery · Point reads of blob values read only the value

Point reads of blob values read a whole 32 KiB region; now only the value unless cached (scans still read regions). 1 KiB, in-process: 131 k to 362 k/s on one thread, p99.9 94 to 13 µs. Region-on-adjacency for scans made no measurable difference on RAM disk.

## E-0165 · 2026-12-21 · Decision · Values reaching the bottom are rewritten in key order

Reversed by E-0172. Bottom-level compactions rewrote blob values in key order to speed scans (9 k to 12 k/s, write amplification 1.3× to 2.3×, RAM disk); the rewrite and compaction parts are removed. Keeping 1 KiB values inline was also tried: overwrites fell from 1.0 M/s to 460 k/s, write amplification 1.3× to 3.5×.

## E-0166 · 2026-12-21 · Discovery · Freeing replaced versions in the background

Worst writes (8-15 ms) were the writer freeing a flushed memtable on dropping the last reference; replaced versions are now freed in the background. Worst fell from 15.4 ms to 5.5 ms; a spike of about 4 ms with 1 KiB values is untraced.

## E-0167 · 2026-12-21 · Discovery · Value-only point reads slowed a server whose data fits in its cache

E-0164's value-only point reads left the cache cold when all data fit in it (200 MB in 1 GiB), making W2-W7 4-11% slower. Point reads now read whole regions until the cache first evicts (regions later removed, E-0175).
Lesson: measure an engine change in the server too; the in-process harness keeps far more data than cache, the server benchmark far less.

## E-0168 · 2026-12-21 · Discovery · Block cache shards were the index scan's bottleneck

W4's threads were blocked on the 16 block cache shard mutexes, so there are now up to 128 shards of at least 4 MiB (reader-writer locks did as well; more shards is simpler). Native, RAM disk, 64 clients: 26.1-26.5 k → 28.6-29.0 k req/s, but p99 5.3 → 7.0-7.5 ms.

## E-0169 · 2026-12-21 · Decision · Memtables filter point reads by key hash

Point reads probe the active and frozen memtables first and nearly always miss on settled data, so each memtable has a filter over the runs' key hashes. Bits are set before the commit's sequence number is published (release ordering), so a reader that sees a commit sees its bits. W4 native: 28.4-29.0 k → 30.3-31.3 k req/s (+7%).

## E-0170 · 2026-12-21 · Dead end · A cache-line-blocked bloom filter gained nothing measurable

Tried a bloom filter whose 7 bits fall in one 512-bit cache line. W4 (30.8-31.1 k against 31.0-31.2 k) and point reads were within noise, so the format stayed. The probes were not the cost: block search key comparisons and the block index's binary search over heap-allocated first keys were.

## E-0171 · 2026-12-21 · Decision · Search a run's block index by key heads

The block index search compared heap-allocated first keys, about a dozen cache misses per lookup. It now keeps, per block, the 16 bytes after the shared prefix in one array and compares whole keys only on ties. Nothing on disk changes. In process, 4 M × 128 B keys: point reads +18% on one thread, +14% on four.

## E-0172 · 2026-12-21 · Reversal · Level 0 batches by cost; scans read spans instead of values rewritten in key order

Zeta trailed RocksDB on write amplification: E-0165's rewrite of values in key order (1 KiB), and level 0 compacting too early, rewriting a larger level 1 (128 B).
- Level 0 now merges by cost: at least 4 runs holding (with blob bytes) twice level 1, or 12 runs; pacing at 24, stall at 36.
- No value is rewritten for order; flushes write blob files in key order and scans read 8 KiB spans. Past a full cache, values are cached on the second miss.
- Rejected: a 512 MiB byte-only trigger (1 KiB point reads lost a third); a cap of 8 runs (128 B at 3.4×); pacing from 8 runs (overwrites a third slower).
RAM disk, in process: write amplification 2.2× → 1.3× (1 KiB) and 4.4× → 3.0× (128 B).

## E-0173 · 2026-12-21 · Decision · Search blocks by key heads; let scans trigger level-0 compaction

Block searches now compare 4-byte key heads after the shared prefix (nothing on disk changes). 8-byte heads were faster in cache but cost 2-4% past it. Point reads of 1 M × 128 B went from 743-771 k to 883-918 k/s on one thread (RAM disk).
The second half, scans triggering level-0 merges, is reversed by E-0179.
A hash-log store (all keys in memory, values in a log) was measured as a reference: faster point reads past the cache (557 k against 354 k/s), but slower writes and scans, pauses up to 347 ms, and every key must fit in memory, so not a direction.

## E-0174 · 2026-12-21 · Dead end · Prefix-compressed run blocks, for hashed keys

Tried storing only the unshared part of each key, with varint lengths (branch `trial/prefix-blocks`). Disk 326 → 307 MiB (1 M × 128 B) and 858 → 779 MiB (4 M), but cached point reads 7% slower as each block read is expanded. Not kept: hashed keys share about 6 bytes. Revisit for keys with long shared prefixes such as secondary indexes (T-082).

## E-0175 · 2026-12-21 · Decision · One read path for large values

Regions are gone: the region mode in the block cache worked only until the first eviction, so long-running nodes never used it. A point read now reads a value alone and caches it on the second miss; a scan reads an uncached 8 KiB span. Differences on Linux were within noise.

## E-0176 · 2026-12-21 · Decision · Align run blocks to pages; benchmark on Linux with jemalloc

On a device (not a RAM disk) Zeta read 4-16 times RocksDB's bytes per point read and scan.
- Blocks now start on 4 KiB boundaries: 6.3-6.6 → 4.0-4.2 KiB per point read (4 M × 128 B); entries of 2-4 KiB can waste up to half a block.
- The engine benchmark now uses jemalloc (also preloaded for RocksDB); glibc's arenas overstated Zeta's device reads.
- Dropped: a level-0 cap of 8 or 4 instead of 12, which cut 128 B overwrites (1.56-1.76 M/s to 0.90-1.22 M/s at 8, 0.68 M/s at 4).
- Confirmed on device: the value rewrite stays reversed (loads 20-35% slower, 2.3x against 1.3x), prefix compression stays rejected.

## E-0177 · 2026-12-21 · Decision · Run and blob files are read without the kernel's readahead

The kernel's readahead during scans doubled device reads (asked 72 KiB, read 149 KiB) and wasted cache, while cursors already read ahead. Run and blob files are now opened with the `Vfs` `advise_random` hint; the Raft log keeps readahead. Linux, 1 GiB container, 4 M × 128 B point reads on 4 threads: 568 k → 718 k/s.

## E-0178 · 2026-12-21 · Decision · The Pebble harness is removed

The Pebble harness was removed: it trailed RocksDB and Zeta almost everywhere on Linux, and keeping a Go harness in step costs effort. Results and research/pebble.md stay.

## E-0179 · 2026-12-21 · Reversal · Reads no longer trigger compaction

Reverses the scan-triggered compaction of E-0173. It made scans after writes 22% faster but took write amplification from 2.3x to 3.0x (RocksDB 2.9x), rewriting data during reads, which the benchmark had not counted. It also added compaction debt that SPEC §5 option (a) (E-0046) does not provide for. If reads should trigger again: a merge abandoned once write debt appears, or one that merges level-0 runs only with each other. Block heads stay.

## E-0180 · 2026-12-21 · Reversal · No stored procedures in the SQL targets

The owner ruled out stored procedures in the SQL targets (W7, W8): applications keep this logic in their own code, so procedures measure a rare case and flatter SQL by saving round trips. MariaDB and Postgres use interactive transactions.

## E-0181 · 2026-12-21 · Reversal · Postgres's W7 transfer is an interactive transaction

Postgres's W7 transfer as a single CTE statement was replaced by an interactive transaction (four round trips, like MariaDB's), because few applications could write the CTE. W7 numbers from before must be measured again.

## E-0182 · 2026-12-21 · Reversal · Redis is measured on one node only

The Redis setup with two replicas and `WAITAOF 1 1` was dropped: asynchronous replication and non-consensus failover can lose acknowledged writes, so it never matched Zeta's guarantee. Redis is one node with `appendfsync always`.

## E-0183 · 2026-12-21 · Decision · Three opt-in durability modes, to be measured first

Affects: R-STOR-3, R-HA-1, Q-26, Q-24. Proposal (proposals/durability-modes.md) for opt-in modes beside the default: `replicated` (majority page cache), `async` (leader only) and `memory` (never fsynced). Raft's term and vote are fsynced in every mode, since a forgotten vote can elect two leaders. `async` is correct only if reads see committed state alone, versions are never reused after a lost write, cross-range transactions still wait for a majority, and the leader acknowledges only under its lease. Measure before building.

## E-0184 · 2026-12-21 · Decision · The memory-only mode is deferred

The memory-only mode is deferred. If built, it is a wholly ephemeral cluster writing nothing to disk, not a keyspace mode that writes and never fsyncs; restarted nodes rejoin as new members since they cannot remember votes.

## E-0185 · 2026-12-21 · Decision · `replicated` durability, node-wide for now

`replicated` (now `ack` `memory`, E-0187) moves fsyncs to a second log thread; term/vote changes, snapshot installs and freezes still wait. The second thread, page-cache acknowledgement and boot-id detection are reversed by E-0189. Raft assumes a node never forgets, so these remain:
- The leader resets a follower's progress on a rejection below what it thought held (raft-rs drops it as stale).
- A follower takes a heartbeat's commit index only as far as an append of this term confirmed, else raft-rs can panic or commit another term's entries.
- A forgetful node neither votes nor campaigns until confirmed through the leader's commit index (or ten election timeouts pass without a leader). No test yet builds the case of another term's entries (T-088).

## E-0186 · 2026-12-21 · Discovery · A leader can apply its own removal

Affects: R-REPL-4. A voter can be elected with its own removal in its log but unapplied; raft-rs 0.7 keeps it as leader after applying and the next commit panics. A leader that applies its own removal now steps down. It can also happen in a durable cluster (`replicated` seed 61 found it).

## E-0187 · 2026-12-21 · Decision · The durability setting is `ack`: `disk`, `memory`, `leader`

The setting is `ack`, named for what a write waits for: `disk` (majority fsync), `memory` (majority memory; was `replicated`), `leader` (was `async`, not built). The never-on-disk cluster is `ephemeral`.

## E-0188 · 2026-12-21 · Decision · With `--ack memory`, a log behind its fsyncs paces writes

With `--ack memory` nothing slowed writes until the log was 1024 writes behind its fsyncs, then the replica thread blocked, stopping reads and heartbeats and risking an election. Log lag is now part of the storage debt the pacer uses (pressure 1.0 at half the bound), also reported by followers. The writer reports the highest lag of the last 100-200 ms, because the raw sawtooth reset the pacer on every fsync.

## E-0189 · 2026-12-21 · Reversal · `--ack memory` acknowledges from process memory; the recovery fallback stays, with a weaker promise

Affects: E-0185, E-0188, R-STOR-3, R-HA-1, Q-26. Human-approved.
- `memory` acknowledges once the job is queued for the one log writer, not from the page cache (256 clients, fsyncs at most 5 ms apart: W7 42.2k vs 21.8k ops/s, part maybe noise; no clear difference at 64). Page cache may be added later.
- SIGTERM makes the log durable and leaves a `CLEAN` file; a start without it is forgetful, so process crashes forget too.
- A forgetful node still gives up recovering after ten election timeouts without a leader, which can lose committed writes (seed 157). Giving up only when too many voters are forgetful was rejected: ranges stalled for good (seeds 53, 121); fixing that needs learning members from peers and an escape for a node that never returns.
- Promise: acknowledged writes can be lost when a majority fails at once with at least one unclean stop, counting nodes down or cut off while another recovers. The simulator injects only failures within it.
- A recovering node reports not ready, so rolling restarts do not stop a second node.

## E-0190 · 2026-12-21 · Decision · The benchmark varies only the number of connections

Affects: E-0160, R-PERF-5. Concurrency settings meant different things per target, so comparisons compared different loads. `--connections N` (default 64) now opens N connections to any target, each with one request out (more in flight is an option again, E-0194). Older closed-loop numbers for Zeta, Redis, TiKV and FoundationDB (8 shared connections) need a rerun.

## E-0191 · 2026-12-21 · Decision · Three standard value sizes: 128 B, 1 KiB and 16 KiB

Standard value sizes are 128 B, 1 KiB and 16 KiB, with the dataset held at about 200 MiB, not the record count. 100 KB was left for a separate run (near FoundationDB's value limit [unverified]; scans would measure bandwidth). Larger datasets would turn reads into disk reads. Only W1-W5 vary the size.

## E-0192 · 2026-12-21 · Reversal · Every frame is a protobuf message; the hand-written header goes (amends E-0019)

Affects: R-WIRE-1, R-WIRE-2. Amends E-0019: every frame is protobuf, with no hand-written header, so any protobuf tool can read a capture. HLC timestamps are `fixed64`, except `Command.ts` in the log (on-disk format, written by hand in `join_batch`). The public `Frame` holds only request and response; nodes decode a superset `NodeFrame`, so the public schema does not depend on internal messages. Frames over 8 MiB (32 MiB between peers) are refused before reading the body.
A custom format was 2-5x faster to encode, saving roughly 50-100 ns a message; protobuf was kept for the gRPC gateway (R-WIRE-5) and tooling. A borrowing decoder is allowed if decoding shows in a profile.

## E-0192 · 2026-12-22 · Decision · Multi-node benchmarks on DigitalOcean droplets, created per session

Affects: R-PERF-1, R-PERF-5. `scripts/bench/do.sh` creates DigitalOcean droplets per session and deletes them (per-second billing; Hetzner billed per started hour, Fly.io's shared CPUs throttle). x86 builds, 4 vCPU servers and load generator. A cloud firewall is required, or the swarm ports and unencrypted overlay network are open to the internet.

## E-0193 · 2026-12-22 · Decision · Distroless container images

Images end on `distroless/cc-debian12:nonroot` to drop the shell, package manager and their advisories; a shell needs `kubectl debug`. A static musl build was set aside: different DNS resolver, and it would need a benchmark.

## E-0194 · 2026-12-22 · Decision · Requests in flight per connection, back as an option

Affects: E-0190, R-PERF-5. One request per connection could not load the servers (under 40% CPU), so `--inflight K` (default 1) keeps K out per connection, in each client library's style. A large K favours multiplexing protocols; results record `inflight`.

## E-0195 · 2026-12-22 · Reversal · MyRocks leaves the benchmarks

MyRocks was removed from the benchmarks (never measured; image untested). MariaDB is compared with InnoDB only. research/myrocks.md still informs the storage engine.

## E-0196 · 2026-12-22 · Discovery · Lease reads queued without bound under overload

Affects: R-LAT-2. Lease reads bypass the replica thread's input queue where admission control lived, so 65,536 requests queued at about a second median with none refused. A node now counts all client requests in work and refuses past `input_queue` (16384) with `Overloaded`; forwarded and cross-range steps count too and are refused rather than waited on, so no deadlock. About 0.2 s of work still queues; a throughput-derived bound waits for a measurement.

## E-0197 · 2026-12-22 · Discovery · Abandoned cross-range transactions blocked their keys

Affects: R-TXN-6, R-LAT-3. Coordinators that gave up under overload left locks that only a blocked request recovered, after 200 ms each. A transaction older than 10 s (`STALE_AFTER`) is now recovered at once when met, and each node sweeps intents of ranges it leads. Recovery aborts only if not prepared everywhere, so a wrong guess costs a retry, never correctness. Because retries keep their age and deadlines are unbounded, a coordinator stops 8 s after the transaction began (2 s clock margin) with `DeadlineExceeded`.

## E-0198 · 2026-12-22 · Discovery · The capacity search measured its own overload

Affects: R-PERF-5. The rated-capacity search starts in overload, and later steps paid the backlog (about 640 MB of writes), settling at 2,886 ops/s where the closed loop sustained 49,000. It now idles after the closed loop and each failed step for as long as the step lasted; a plain pause was chosen over probing for recovery.

## E-0199 · 2026-12-22 · Discovery · A cross-range step refused as overloaded did not run

Affects: R-TXN-6, R-LAT-2. A request refused as `Overloaded` never ran, but coordinators treated it as unknown, so load started recoveries and aborts that multiplied it. Such a step is now retried with backoff (1 ms doubling to 50 ms, or the server's hint) within its deadline; only then is it unknown.

## E-0200 · 2026-12-22 · Discovery · A recovery that timed out still lacks what it forgot

Affects: R-STOR-3, R-VER-2. A fuzzed `--ack memory` seed (390946348000081) diverged: a recovery that timed out makes `recovering()` false while the node still lacks committed entries, and the simulator's gates then treat it as safe. The fix belongs in the simulation's invariants and was left to the owner (T-091), with a possible consensus question in two-voter groups.

## E-0201 · 2026-12-22 · Discovery · Another term's entry in one's own log does not mean a proposal lost

Affects: R-API-5, R-HA-1. A write answered `NotLeader` (did not run) was later committed: `drop_lost` (E-0146) treated another term's entry in this node's own log as proof of loss. Only a committed entry of another term at that index proves it. The fix (answer unknown outcome) was left to the owner (T-092).

## E-0202 · 2026-12-22 · Discovery · The simulator delivered a removal only while faults ran

Affects: R-VER-2. Simulated nodes learned of decided removals only inside the fault loop, so a late one never reached the leader. At the heal every node now learns of every removal.

## E-0203 · 2026-12-22 · Discovery · Fuzzing `--ack memory` found recoveries that never end

Affects: R-STOR-3, R-VER-2. Fuzzing `--ack memory` failed 9 of the first 31 rounds, with five causes, including two ways a forgetful node's recovery never ends (a snapshot install that never counts as confirmation; a stale leader id that stops the timeout), both deadlocking a two-voter group (T-093); the others are T-091, T-094, T-095 and E-0202. Recovery fixes wait for the owner. Lesson: a new replication mode should get a fuzzing run before it is considered done.

## E-0204 · 2026-12-22 · Discovery · A read checked for locks after its view, not with it

Superseded by E-0317, which took the locks out. Affects: R-CONS-1, R-CONS-6, R-TXN-6. A `session` read right after a cross-range transaction could return the old value (about once in 20 runs under load): the lock count was read after taking the view, so a resolve in between hid the lock. The count is now read around taking the view, with a change counter; the writer publishes more locks before the commit and fewer after, and a snapshot install counts as possibly locked.

## E-0205 · 2026-12-22 · Discovery · A scan read the last values of each blob file one at a time

A scan's 8 KiB span (E-0172) that ran past a blob file's end fell back to reading values one at a time, so scans over the last keys made many blob reads (181 without the fix, at most 60 with it). The span is now clamped to the file length only when it fails.

## E-0206 · 2026-12-22 · Decision · How ScyllaDB is compared

ScyllaDB is compared (research/scylladb.md) on one and three nodes (RF 3, QUORUM), with `commitlog_sync: batch`, since its default (sync every 10 s) is not durable. It has no cross-partition transactions:
- W2 and W3 run with lightweight transactions, and again with plain last-write-wins writes (suffix `-plain`).
- W7 and W8 run as client sagas of one-partition LWTs with step markers; others can see half a transfer. Leaving them out would hide the cost of the pattern applications need.
Experimental Raft tables were not taken (still no cross-partition transactions). Nodes run with `--developer-mode`.

## E-0207 · 2026-12-22 · Discovery · Overload and unknown outcomes, where the paths had split

Four faults had one cause: a request taking several paths was protected on only some.
- Cross-range transactions were never paced (R-LAT-4). All writes now go through `submit_write`; only the prepare is paced, since resolves release locks. Coordinator pacing was rejected: it may lead none of the ranges.
- A batched write could be reported as never run when it may have run.
- Client connections were unlimited; now 4096, a constant, applied only to clients so peers are never locked out.
- A subscription waited for ever on busy servers.

## E-0208 · 2026-12-22 · Discovery · What the fixes of E-0207 broke, found by review

Review of E-0207 found new faults:
- The connection limit refused forwarding connections; they now say hello first.
- A batch with every write redirected must get one `NotLeader` for the batch so the client tries another node.
- A failed resend discarded answers, reporting applied writes as failed.
- Vanished clients held their place under the limit; connections now use TCP keepalive.
Lesson: a limit or error that treats two kinds of caller differently needs a test for each kind.

## E-0209 · 2026-12-22 · Decision · A record's expiry is a deletion made by the log

TTL (R-API-9, [PROPOSED]):
- Expiry is a deletion made by the log, not hidden by reads, where every read path would need a time and could disagree. Records outlive expiry slightly (in a quiet range at most a tick, 100 ms, and a commit).
- The log entry's timestamp decides, so replicas agree; cross-range writes count from the prepare.
- An expiry index (system keyspace index 13), scanned from an in-memory lower bound to skip tombstones; the deletion budget grows with the entry's operations.
- Per record only for now. `add` sets expiry only on creation, for fixed-window counters.
- Record format 2 adds eight bytes; records without expiry stay format 1.

## E-0210 · 2026-12-22 · Discovery · A locked record must not hold up expiry

Superseded by E-0317, which took the locks out. A locked record due to expire filled each entry's budget, so a vanished coordinator's locks stopped all other expiry in the range. It is now passed over, and the budget counts only records deleted: a restarted replica meets locks others have passed, and a shared budget would make replicas delete different records.

## E-0211 · 2026-12-22 · Correction · What passing over a locked record costs

Corrects E-0210: every release lowers the bound, so records still locked are looked at again, each for one lookup of its lock.

## E-0212 · 2026-12-22 · Decision · A prepared part says how long what it found lasts

Superseded by E-0317, which took the locks out. A record expiring between a cross-range part's prepare and the commit (R-TXN-10) would break serializability once expiry hides records (E-0213). Each prepared part reports the earliest expiry it found (`CrossPrepared.until_ms`), and the transaction aborts for retry if its commit timestamp reaches it. A blind `put` over such a record counts as having found it.

## E-0213 · 2026-12-22 · Reversal · Expired records are hidden, and deleted later

Reverses E-0209, where expiry was only a deletion and expired records stayed readable until the log deleted them. The owner wanted exact reads and unhurried deletion: at a timestamp that has reached its expiry a record does not exist (R-API-9).

- Strong reads go by the range's last commit, not the leader's clock, which nothing records: after failover a record reported gone could return. If the clock says a record expired and the log does not, an entry is committed first.
- Later pages read at the first page's timestamp, and the first page must find the range's first later expiry; checking only returned records was wrong.
- Change feeds report the deletion when it happens, as an event at the expiry would have no log entry.
- No measurable cost on a RAM disk.

## E-0214 · 2026-12-23 · Decision · `set_ttl` changes an expiry alone

`set_ttl` changes an expiry alone (R-API-10), so no value is resent behind a conditional retry. The version stays, or renewals would fail others' conditional writes; so `version == v` does not notice a new expiry. The same expiry writes nothing, though two cancelling within one entry may show in a feed (R-CDC-4). The whole record is rewritten: a separate place for expiries would make every read look in two.

## E-0215 · 2026-12-23 · Decision · A condition on a record's value

R-API-1 gains `value == v`, comparing the whole value byte for byte (values stay opaque, no prefixes or fields), with no second size limit. A failure reports the version, not the value. Unlike `version == v`, it misses a value changed and changed back. Range conditions remain a gap (T-102).

## E-0216 · 2026-12-23 · Discovery · Large bulk writes never went through

Large bulk writes exceeded the frame limit (R-WIRE-1), lost the connection on every retry and were reported as possibly applied. Every client must split bulk writes (about 4 MiB a request) and refuse what cannot be split.

## E-0217 · 2026-12-23 · Discovery · Pages could be too large to send

Responses could exceed the frame limit and were requested again forever: feed pages had no byte limit, and scans and `get_many` counted values but not index keys. All now end at 4 MiB of records, keys included.

## E-0218 · 2026-12-23 · Decision · Limits can be settings; the value size is the first

What operators may reasonably want to change is a setting with a good default (principle 7, R-K8S-4); first `--max-value-size`, 1 MiB, per node. It is checked on the request, never as the log is applied, or nodes differing during a rolling restart would diverge. So a retry refused after lowering it has an unknown outcome. Its cap of 4 MiB was reversed by E-0219.

## E-0219 · 2026-12-24 · Reversal · The value size has no limit but the physical one

Reverses E-0218's cap: whoever raises a limit accepts its cost. The maximum is 1000 MiB, since protobuf implementations stop at 2 GiB and a write may carry a value twice; dependent budgets follow the setting.

- Nodes accept anything from each other, or a node with a lower limit would be cut off from the log.
- Clients ask each node its limit; one per cluster would resend what a leader refuses.
- Found: recovery cut the log at a record over 256 MiB as a torn write. Never write what cannot be read back.

## E-0220 · 2026-12-23 · Decision · Client libraries live together, in `clients/`

Clients moved to `clients/`, in one repository with the server (owner's choice over one each), so a protocol change reaches all in one commit. Earlier entries name the old path `crates/zeta-client`.

## E-0221 · 2026-12-23 · Decision · A Go client, kept in step with the Rust one

The Go client (R-WIRE-6) speaks the protocol itself; wrapping Rust needs cgo and per-platform builds and hides goroutines and contexts. Drift is held by a rule and parity tests; behaviour is left to review.

- The client's timeout bounds every call. A connection silent for a second while requests wait is replaced.
- An aborted transaction is an error, or a discarded outcome would pass for a commit.
- `Put.Keys` is a pointer, as nil and empty differ. A zero time to live in `SetTTL` is refused, so a run-out time cannot make a record permanent.

## E-0222 · 2026-12-23 · Correction · The clients say what became of a write

Client errors misled (R-API-5, R-API-6, R-PART-5).

- `Unavailable` meant both "did not run" and "no answer". Unknown outcome is now its own error; after any other, a single write or transaction was not applied.
- Cross-range transactions, for which the server ignores the session (T-059), were resent and could apply twice. Now sent once.

## E-0223 · 2026-12-24 · Correction · Only a leader refuses a request for its size

While nodes differ, only a leader may refuse a request for its size: a follower's lower limit was taken as final. The topology now says which ranges a node leads (`leads`); leaders' addresses alone did not do.

## E-0224 · 2026-12-24 · Decision · Applications meet only the formats' limits

The owner: a limit nobody needs is one more thing to run into. Applications meet only the formats' limits (two bytes, 65,535), and clients split `get_many` and `write_many`. Removing small limits exposed quadratic key comparison, records too large to store and pages of nothing (each visited entry now counts at least 64 bytes). Key size was corrected by E-0238.

## E-0225 · 2026-12-24 · Decision · The server has no default deadline

No server default deadline: both clients always send one. A request without one is refused (`InvalidArgument`).

## E-0226 · 2026-12-24 · Correction · A count had bounded what a write causes

Removed counts had bounded what a write causes: a 2 MB transaction could need 100 GB of memory on every replica and at each replay. Transactions abort past 512 MiB written besides carried values or 2 GiB read, decided by entry and state alone, never a setting. A record's index keys, primary keys counted, may take 256 MiB; a cross-range part 1500 MiB.

## E-0227 · 2026-12-24 · Decision · A node's capacity and times are settings

Values without a physical reason are settings, first those only one node goes by (R-K8S-4). History is at least 10 s for scan snapshots. Left out, as they must be cluster-wide (T-103): election timeout and clock difference (two leaders, refused timestamps) and sessions per range (replicas would drop different ones).

## E-0228 · 2026-12-24 · Decision · Change feeds keep deletions by time, size or both

Deletion markers are kept by time, size or both, replacing an hour-unless-disk-full rule (E-0153) nobody could predict. Leaders propose the retention, so replicas purge alike. The purge now continues in every batch until done; at 1024 entries a second per range, markers piled up for ever. A batch of nothing must purge nothing, as replicas commit those at their own times and would diverge (found in review, not by the simulator). Rejected: a limit per range or keyspace, as the disk is the node's.

## E-0230 · 2026-12-24 · Decision · The client APIs are redesigned before the first release

APIs redesigned per [proposals/client-api.md](proposals/client-api.md) (R-API-11, R-WIRE-6). `put` replaces a record whole, as kept index keys left records findable under stale values; `insert` and `update` cover the other meanings. Go takes functional options, Rust builders. Owner's names: `Increment`, `Require`.

## E-0231 · 2026-12-24 · Decision · The Rust client is an API over a raw layer

Applications use `zeta-client` alone; the protocol-level client stays hidden as `zeta_client::raw` for server tests. An aborted transaction is an error. Feeds wait out passing failures, as consumers' own loops gave up wrongly. No expiry is `None` (Rust) or `NoTTL` (Go); zero is refused (R-WIRE-6).

## E-0232 · 2026-12-24 · Decision · A subscription's cursor records its key bounds

Resuming with wider key bounds silently never delivered what was left out. The cursor now records the bounds and others are refused (R-CDC-4); taking them from the cursor was rejected, as differing ones need refusing anyway.

## E-0233 · 2026-12-24 · Decision · Reads that need not be strong follow the live nodes

Non-strong reads all went to the seeds, often one node (R-CONS-3, supersedes E-0155's client side). Clients list nodes every 10 s in the background. The zone is a handle (`with_zone`, `WithZone`), not a `Connect` option; a scan stays on its node when others change.

## E-0234 · 2026-12-21 · Decision · Zeta is MIT licensed

The owner chose the MIT licence (Q-22): anyone, cloud providers included, may use, change and offer Zeta.

## E-0235 · 2026-12-24 · Discovery · A pause a caller can cut short is a point in time

A pause between polls that restarted each call stalled callers with short timeouts (R-CDC-1). A caller that gives up early is its own test case for every call that waits.

## E-0236 · 2026-12-24 · Decision · Bulk calls take their arguments as the others do

Partly superseded by E-0237. Still in force: `delete_range` takes a key prefix or range, the same as `scan`, so a scan shows what it removes; an empty prefix, or none, is refused. Rejected: `Get` and `Put` of many values (a put of many looks atomic and is not) and `delete_many` (`write_many` does it, with conditions).

## E-0237 · 2026-12-24 · Decision · A batch is independent operations, reads included

Clients have `batch`: independent operations, reads included (R-API-8; supersedes E-0236 on `write_many`, `write_all` and one call for reads and writes). `get_many` stays for its one snapshot; `write_all` is gone. A batch goes to all ranges at once, as writes share a deadline. Running it as one server unit needs a benchmark first.

## E-0238 · 2026-12-24 · Decision · The key size is a setting, 1 KiB by default

Corrects E-0224: `--max-key-size`, 1 KiB by default (R-DATA-8), as keys are written many times. Checked only where a write may store a key, or long keys could not be removed after lowering it.

## E-0239 · 2026-12-24 · Decision · Metrics answer an operator's questions

Each metric must answer an operator's question (R-OBS-1); ids as values and instantaneous queue lengths were removed. A series per range is affordable only while ranges are few (T-110).

## E-0240 · 2026-12-24 · Decision · Metrics for the disk, the cache and the process

Disk access is timed at `vfs.rs`, log and data apart so compaction's fsyncs do not hide the log's. The engine counts and its caller times (R-EXEC-3). Compaction lookups do not count for the cache.

## E-0241 · 2026-12-24 · Decision · A refusal says which limit it met

Every refusal goes through `Gauges::refuse` with its reason, so a new limit cannot forget to count (R-OBS-1, R-LAT-2).

## E-0242 · 2026-12-24 · Decision · Requests are timed by stage, and slow ones explained

Requests are timed by stage, named for what is waited for (R-OBS-4, R-OBS-5; wire change). Nodes exchange durations, not times of day, as clocks differ. A log line for slow requests was chosen over spans, which need a collector and cost on every request (spans came with E-0244).

## E-0243 · 2026-12-24 · Decision · What the logs say, and how often

Logs carry changes and limits reached; counts are metrics (R-OBS-2, R-OBS-3). No line for a leaderless range, as every node would log it. No level setting (reversed by E-0248).

## E-0244 · 2026-12-24 · Decision · Traces are exported to a collector

Traces go to `--trace-collector` (R-OBS-5, R-OBS-6, T-111). The node the client asked exports the whole trace, so one node decides on sampling; no rate setting. OpenTelemetry's crates; hand-written OTLP was rejected by the owner. With a collector every request allocates on the hot path, against R-EXEC-2, unmeasured (T-112).

## E-0245 · 2026-12-24 · Decision · A library writes the metrics page, but does not count

`prometheus-client` writes the metrics page, but counting stays ours: its histograms lock per request and its counters are shared by all threads.

## E-0246 · 2026-12-24 · Decision · A Grafana dashboard, written by a script

The Grafana dashboard is generated by a script, as its JSON cannot be reviewed. Mostly lines over time; per-panel chart forms were rejected by the owner as inconsistent. Never turn a missing answer into 0, and report every error series at 0 or Prometheus misses the first increase. Compare a node only with itself, as scrape times differ.

## E-0248 · 2026-12-24 · Decision · Slow requests are logged at DEBUG, and the level is a setting

Reverses points of E-0243: `slow request` is DEBUG, since traces say more, and `--log-level` turns it on. DEBUG is for Zeta only, as some libraries log each packet.

## E-0249 · 2026-12-24 · Discovery · A request outlives the call that waits for it, in a subscription

Completes E-0235: a caller giving up before the server answered never got a page. A subscription now reads each page in its own task for the next call. A future kept in the subscription was rejected, as it moves only while awaited. Only CI saw it: the test server lacked `TCP_NODELAY`, which mattered on Linux.

## E-0250 · 2026-12-24 · Decision · The meta range holds no keyspaces, and there are 12 others

The meta range holds no keyspaces, so placement does not copy them to every node (R-PART-5, R-PART-6, changes E-0144). 12 other ranges by default, dividing evenly among 2, 3, 4, 6 and 12 nodes; idle they cost a node about 3% of a core and 76 MB (T-114).

## E-0251 · 2026-12-24 · Decision · The log says which replica of a range a node holds

A replica that forgot its vote could elect a second leader, so replica ids are never reused (R-REPL-4). One REPLICA log record makes delete or restart atomic; every segment restates it first. A replica with no applied index has resolved nothing.

## E-0252 · 2026-12-24 · Fix · A snapshot's members are durable before its state

A crash between a snapshot's state and its members left a replica that could elect itself alone or abort at every start. Members are durable first, and their index must be able to go down again. The simulator missed it, never crashing within an install.

## E-0253 · 2026-12-24 · Fix · A recovering node gives up on a leader it no longer hears; the simulator watches what a node lacks

Only `--ack memory` (R-STOR-3, R-HA-3). A recovering node waited forever for a dead leader; it now counts silence from the last heartbeat, at the risk of voting without what it forgot (T-117). The simulator mistook giving up for recovery; it now asks `Replica::lacking()`.

## E-0255 · 2026-12-24 · Discovery · A wait is timed from before the request is handed over

Take a wait's start time before handing the request to another thread (R-OBS-4), or waits come out as zero and go uncounted.

## E-0256 · 2026-12-24 · Decision · Leaders announce themselves to every node

Leaders announce their ranges to every node, so nodes without a replica can route (R-WIRE-2, R-PART-6, T-056). Announcements are the only source; mixing in Raft's word needed reconciliation rules. Re-forwarding on `NotLeader` is unsafe: it does not mean nothing ran (T-092).

## E-0257 · 2026-12-24 · Decision · A node back from a crash asks its leader whether it caught up

Only `--ack memory` (R-STOR-3, R-HA-3). Guessing from later messages whether it caught up could keep a node out of votes forever (T-093); it now does a ReadIndex round. The question names its committed index and the leader counts no earlier acknowledgement above it, or it could commit an entry a majority lacks. A narrow gap remains (T-118). Rejected: dropping the mode, a fixed wait.

## E-0258 · 2026-12-24 · Decision · Clients learn which nodes hold each range

The topology names the voters of each range, and clients spread non-strong reads among them, own zone first (R-WIRE-2, R-CONS-3). Learners are left out, as they would pass reads on.

## E-0259 · 2026-12-24 · Decision · More nodes than replicas, from the start

Ranges live on `--replication-factor` nodes, 3 by default (R-HA-1, R-PART-5, R-K8S-4).

- Founders compare and persist slots, factor and range count, or two groups without a common member could each elect a leader.
- No ranges are created until all founders have recorded themselves, or late ones could leave a range without a majority for good.
- The meta range is on every node, with an odd number of at most five voters.
- Removing a node needs a leader and a live majority in each range it holds, before and after.

## E-0260 · 2026-12-24 · Fix · A range comes back from a snapshot no older than it left

A replica deleted and re-created could get a cached snapshot older than what it deleted; the deletions hid records, replicas diverged and locks stayed for good (R-REPL-4c, E-0125, E-0251). The emptied range keeps its index and asks for a snapshot from there. Rejected: dropping files (the newest hold all ranges) and fresh-only snapshots (no guarantee). Found by the simulator (seed 7).

## E-0261 · 2026-12-24 · Fix · A learner that holds nothing is not caught up

A learner within 64 entries of the leader became a voter, so in a short log an empty one passed. It now has to hold some of the log (R-REPL-4; simulation seed 2018).

## E-0262 · 2026-12-24 · Decision · The meta range says where every replica belongs

The meta range holds one table of where every replica belongs, changed by a command that names the version it was planned against; node announcements alone cannot say a range is to move. Replica ids are node slot plus command index, so they only rise (E-0251), with the node's id beside them to spot lost data. `leaving` replicas stay members until the range reports, so no node deletes one still counted on. Configuration changes record the table version (also in snapshots), so a stale leader cannot undo its predecessor.

## E-0263 · 2026-12-24 · Decision · How replicas move

Moves are decided by three functions that look only at current state (`plan_placement`, `plan_move`, `plan_replica`), shared with the simulator; no multi-step plan to take over. Parts corrected by E-0265.

- Leaving replicas are deleted only after a majority of the new members committed the change, or a stale voter could elect a leader with a deleted replica's vote.
- One table change per range at a time, unless it cannot finish (lost node; replica that lost data; node still holding a leaving replica).
- A node moves one replica at a time (one that lost its data gets all back at once). Balance goes by replica count: nobody has measured that size or load matters.

## E-0264 · 2026-12-24 · Decision · The server moves replicas; a removed node leaves once it is empty

Removing a node only marks it to leave; replicas move as usual and it is out once empty (replaces E-0150 and E-0259 removal rules; R-K8S-5, R-REPL-4b). So no removal can cost a range a needed replica, and it can be taken back. A node that lost data is ready only with all replicas back. A new meta leader listens two election timeouts first; a just-placed replica's node counts as lost after 60 s. Parts corrected by E-0268.

## E-0265 · 2026-12-24 · Discovery · A failed move cost a range a replica that was fine

Corrects E-0263: some moves left a range worse off than staying.

- A target node that died: the move is now undone and the leaving replica named again under its old id (safe, its log and votes are intact).
- "New" replica and carried-out versions depended on the latest change and leader memory; the table now records each range's carried-out version.
- A replica on a removed node stays until the current move ends, or two could replace each other for ever.

The simulation had no disk loss during moves, long outages or zones; it does now.

## E-0266 · 2026-12-24 · Decision · The replication factor changes by a command

The replication factor lives in the placement table and changes by an idempotent command (R-HA-1); `--replication-factor` only sets it at creation, or a change would need every node restarted. The meta range follows it only upwards.

## E-0267 · 2026-12-24 · Decision · A replica takes another's place in one step

Replica swaps use Raft joint consensus (changes E-0113): add-then-remove left four voters, and a zone holding two could stop the range. The leader ends the joint state itself (raft-rs's auto-exit fails if the leader steps down first) and never swaps itself out. A replica counts as moved only after the joint state ended and a majority of new voters committed that.

## E-0268 · 2026-12-24 · Discovery · A node taken back late could hold data it would not start on

Corrects E-0264: a removed node marked its data while the removal could still be taken back, then might refuse to start. It now marks only once the meta range is rid of it and has told it. Readiness waits only for ranges that lost a replica with its data, not replicas taken over from others (R-REPL-4b).

## E-0269 · 2026-12-24 · Fix · A replica could stand for election by outdated members

The log writes the commit index after entries, and raft-rs applies membership at commit: a torn write left two changes with an old commit index, so a follower could win by outdated members, giving two leaders (R-REPL-3).

- On open, a membership change followed by another counts as committed (writing the commit index first would not work).
- A replica with a committed change it has not applied (e.g. fetching a snapshot, seed 65035) neither campaigns nor changes members (`Replica::members_outdated`), but must still vote: holding it back by the election timer left the range leaderless.

## E-0270 · 2026-12-24 · Decision · No bulk load

The owner dropped bulk load, including an import of sorted runs that bypasses the log; many `write_many` batches remain (R-API-8, E-0157).

## E-0272 · 2026-12-24 · Decision · The quick tier compiles with a profile of its own

The quick tier uses a `quick` profile without LTO, which was repeated per test program: test build after a `zeta-core` change fell from 93 s to about 20 s, tests within 6%. The full tier still tests a release. Splitting with `--exclude` recompiles crates (SPEC §10.1).

## E-0273 · 2026-12-24 · Fix · The check for returned nodes looks only at leaders that have applied the removal

`check_removed` (simulator) now checks only leaders that have applied the removal; a deposed or brand-new leader may rightly have old members (R-REPL-4b, seed 30000055, T-095). Was E-0255 before a merge; T-115/T-116 became T-125/T-126.

## E-0274 · 2026-12-24 · Decision · The next steps are GitHub issues, and the board starts agents

Next steps are GitHub issues on the repository's board; moving one to In progress starts an agent through `.github/workflows/board.yml` and label `agent` (a personal project board triggers no workflow; no token stored). Only the owner's account counts. The two-agent limit went (E-0278); TODO.md was replaced (E-0280).

## E-0276 · 2026-12-24 · Discovery · Agents in the cloud cannot set an issue's status

Claude's cloud sessions reach only GitHub's REST API (no GraphQL, `gh issue`, `gh pr`), so agents add a label (`needs-you`, `needs-review`) and the workflow sets status and notifies; waiting for a PR to open would miss second rounds (E-0274).

## E-0277 · 2026-12-24 · Decision · A guard per test server, not a shared watcher

Go runs no cleanup when a test binary times out or is killed, so each test server starts through a shell whose helper kills it when a pipe from the test closes (macOS has no parent-death signal). It replaced one watcher shared by all servers; no server flag for tests alone.

## E-0278 · 2026-12-24 · Decision · No limit on how many agents the board starts

The owner removed the board's limit of two agents (E-0274). Plan and Claude start limits bound them; past those a start is dropped, leaving the issue "In progress" with no agent.

## E-0279 · 2026-12-24 · Discovery · An idle node spent its time waiting for its own locks

Idle CPU was not heartbeats (the guess) but threads asking every replica for log state under one shared lock, and all ten woken after each fsync. Now threads wake only for log writes they await (thread 0 still always, for maintenance and schema changes), log bounds are read lock-free, storage threads sleep until woken. Idle node, RAM disk, 256 ranges: 32% to 9% of a core. Dropped: fewer storage-debt reports (E-0079); little gain, and lost reports would slow writes.

## E-0280 · 2026-12-24 · Decision · GitHub issues replace TODO.md

All open work from TODO.md is now GitHub issues; agents open one for whatever they defer or notice, in Backlog (parallel agents no longer edit one file). Old numbers remain in documents and code:

T-003 #57, T-004 #58, T-005 #59, T-006 #60, T-007 #61, T-008 #62, T-009 #65, T-012 #68, T-013 #69, T-014 #99, T-015 #101, T-019 #70, T-021 #33, T-023 #100, T-024 #66, T-025 #67, T-026 #78, T-027 #77, T-028 #76, T-029 #75, T-030 #74, T-031 #73, T-032 #72, T-033 #71, T-035 #21, T-038 #23, T-039 #24, T-040 #25, T-041 #22, T-042 #32, T-043 #31, T-044 #30, T-045 #29, T-046 #28, T-047 #26, T-048 #27, T-050 #47, T-053 #49, T-054 #46, T-056 #53, T-058 #52, T-059 #50, T-060 #51, T-061 #20, T-062 #64, T-063 #98, T-064 #16, T-065 #18, T-066 #17, T-067 #19, T-068 #54, T-069 #55, T-071 #15, T-072 #12, T-073 #35, T-074 #44, T-075 #45, T-076 #36, T-078 #42, T-079 #43, T-080 #41, T-082 #40, T-084 #37, T-085 #39, T-086 #38, T-087 #11, T-088 #10, T-089 #56, T-090 #9, T-092 #97, T-094 #96, T-096 #90, T-097 #95, T-098 #92, T-099 #94, T-100 #86, T-102 #79, T-103 #80, T-105 #85, T-106 #81, T-107 #14, T-108 #13, T-109 #84, T-110 #83, T-112 #82, T-113 #93, T-114 #87, T-115 #48, T-116 #63, T-117 #89, T-118 #91, T-119 #102, T-120 #34, T-121 #103, T-122 #104, T-123 #105, T-124 #106, T-125 #88 (T-089 is on the gateway).

## E-0281 · 2026-12-24 · Decision · CI runs the full tier for pull requests

CI runs the scaled tests on pull requests touching `zeta-core`, `zeta-replica` or their dependencies, so agents open one after the quick tier; work committed straight to `main` still runs the full tier itself (SPEC §10.1).

## E-0282 · 2026-12-24 · Discovery · Bulk operations are tested under faults

Batches and range deletes are tested under faults (R-API-8). Not reproduced but found while writing: an abandoned range-delete step may run after a later attempt was answered (#120). Bulk clients have their own simulator runs (or regression seeds shift) and keyspaces (exact answers).

## E-0283 · 2026-12-24 · Decision · How the linearizability checker sees reads that may be stale

Possibly stale reads (R-CONS-3..6) need no checker change: their call time is moved back to when the oldest allowed state was current (for `session`, when the last called of the returned operations was called, not returned). The simulator also compares each with the model at its log index. Separate seeds keep regression seeds valid.

## E-0284 · 2026-12-24 · Fix · A test of expired records reads as of their expiry

A test expecting a scan to meet a page of only expired records was flaky; R-API-9 does not say how long they stay stored. A scan as of the expiry moment is timing-independent.

## E-0286 · 2026-12-25 · Decision · One Checks workflow, and merging requires it

One Checks workflow, each job required on `main`: with no named checks, Dependabot merged before CI ran (#131). Skip jobs, not workflows (a path-filtered workflow leaves its check pending). No summary check, so renaming a job means changing the ruleset.

## E-0287 · 2026-12-24 · Discovery · What the check across ranges found

The range simulator checks R-CONS-1 across ranges; clocks must travel with messages (R-TXN-7).

- The code still allows a later write to commit below an acknowledged cross-range transaction, hidden only by clock exchange (#117): widen R-CONS-7 or tell lagging ranges before acknowledging.
- Strong `get_many` over several requests can be stale (#116); simulators do not run it.
- Nothing detects clock drift beyond 1%, so R-HA-2's fallback does not exist (#118).

## E-0288 · 2026-12-25 · Experiment · A Raft of our own would not make Zeta faster

A Raft of our own would not make Zeta faster; R-IMPL-5 stands (`research/building-our-own-consensus.md` §9). On a RAM disk, raft-rs and message encoding are 0.5-7% of replica threads' work, applying 52-85%. raft-rs master and `skip_bcast_commit` (lost 7-14% at 512 in flight) gained nothing. The risk is correctness (#132), which argues for a vendored copy (#61).

## E-0289 · 2026-12-25 · Decision · Zeta builds raft-rs from its own copy

The owner chose our own copy of raft-rs (`third_party/raft-rs`) so fixes can reach Zeta. Base is master `b7a2521`, not 0.7.0; its tests run in the quick tier. `rustc-hash` must stay version 1 (2 reorders members and fails tests). Only reachable bugs are fixed: 613 (E-0290); 611 handled (E-0186); 615 dropped by `Replica`, untested. `cargo deny` may miss advisories against `raft`: watch upstream (#61).

## E-0290 · 2026-12-25 · Fix · A range's only voter sends nothing of a term it could forget

A range's only voter could send entries of a term it had not persisted, crash and reuse the term, leaving a learner with different data (R-REPL-5, raft-rs 613, #132). Fixed inside our raft-rs, which alone knows which ready carries a new term: its messages wait for the log. The simulator missed it (always three or more voters); it shows only when just the voter's disk is slow.

## E-0291 · 2026-12-25 · Decision · raft-rs's messages are encoded with prost

raft-rs uses prost (R-IMPL-4; ends E-0035): rust-protobuf 2 is unmaintained and can recurse without bound on a crafted peer message. Not raft-rs's prost feature, which copies `bytes`, panics on unknown enums and compiles protoc. Log records are byte-identical (`packed = false` on member lists).

## E-0292 · 2026-12-25 · Decision · One pacer, without a lock that writes wait for

One pacer using atomics, so writes no longer take a mutex (R-LAT-4). Rejected: a pacer per range or thread, as all follow one engine's debt and bursts would be refused while others idle; revisit with an engine per core (#25). In simulation it holds debt at 240 MB/s on a 1 GB/s disk, not at twice that (#150).

## E-0293 · 2026-12-26 · Discovery · The rest of an idle replica thread's wait for the log's lock

More of the idle wait on the log lock removed (after E-0279): 256 ranges, RAM disk, 15.5% to 12.3% of a core; compare only builds run side by side. Dropped: debt report inside heartbeat answers (slightly costlier); answers that wrote nothing waiting only for their range's writes (no difference).

## E-0294 · 2026-12-26 · Decision · A node reports its storage debt once, not once per range

A node sends one storage-debt report per heartbeat interval to each leader node, not one per follower replica (E-0079; some 860 a second with 256 ranges). A follower counts only if it answered the leader within an election timeout, or a node that lost data (E-0114) would vouch for its dead replica. Saves messages, not measurable CPU; single rounds misled.

## E-0295 · 2026-12-26 · Decision · The flush waits for the log, not every range

The memtable freezes at once and the flush waits for the last log write before the manifest names its runs (changes E-0082, #30); before, with many ranges it had to lock them all, stopping replica threads (E-0103). Rejected: waiting before locking, as more applied writes are non-durable by then. Gain not measured.

## E-0297 · 2026-12-26 · Decision · Large values may fill the cache's free room

Large values may use free block-cache room (before: an eighth at most; a single value over a shard's eighth, 512 KiB by default, is still never cached); RAM disk W4 rose from 18.3-19.2 k/s to 27.3-27.7 k/s. Measure caches with data that fits too (E-0175 did not). Dropped: merging ranges' log records into one write, delaying node messages or Rust client requests (about 2% or worse); delaying large answers lost index scans 17% (see E-0303).

## E-0298 · 2026-12-26 · Decision · A node coordinates 512 transactions across ranges at once

Superseded by E-0317, which took the locks out. A node limits coordinated cross-range transactions (R-TXN-6), as without a limit retries collapsed throughput; the number 512 is now 1024 (E-0302). Dead end: recovering transactions later (2 s) was worse. A step without proper answer gives back its turn; a silent node keeps it until the deadline (#189).

## E-0299 · 2026-12-26 · Decision · A transaction that gave way waits in line for the lock

Superseded by E-0317, which took the locks out. A transaction that gave way waits in line at that range's leader, holding nothing, instead of pausing and retrying (R-TXN-6). RAM disk, W7z one node: 8.1 k/s, p99 432 ms to 11.6 k/s, 73 ms.

- The next proceeds once the release is queued, not applied; newcomers join the line meanwhile.
- Possible lock holders go first, youngest first (oldest first made circles). Prepares still check locks.
- The next attempt waits until the last one's locks are gone, or it gives way to itself.
- Dead ends: pausing after the wait (W7z 11.6 to 7.2 k/s); preparing the contended range first, alone (4.5-5.7 k/s); fixed lock order costs the same.

## E-0300 · 2026-12-26 · Decision · Reads and single-range writes wait in the same line

Superseded by E-0317, which took the locks out. Single-range writes and reads wait in the same line as transactions (R-TXN-6): hot-record read p99 694 ms to 6 ms. A scan still waits for every lock in its keyspace. The part about reads was replaced by E-0301.

## E-0301 · 2026-12-26 · Decision · A read waits only for the locks from before it

Superseded by E-0317, which took the locks out. A read meeting a lock goes on as of that moment, waiting only for locks from before it (R-TXN-7): later transactions overlap it. Read p99 28 ms to 0.9 ms.

- Wait for all locks held then, not only the one met, and report the timestamp of the state read, or the read or session misses transactions.
- The moment moves at most once on record expiry (R-API-9).

## E-0302 · 2026-12-26 · Decision · A node coordinates 1024 transactions across ranges at once

Superseded by E-0317, which took the locks out. The limit is 1024 (was 512, E-0298), as waiting in line (E-0299) makes more in flight cheaper. Without a limit W8 on three nodes fails. SSD W7: 24.2-25.2 k/s at 512, 25.9-29.4 k/s at 1024; 64 allow only 11.2 k/s. Not 2048: with fast commits p99 worsens for no throughput. Real networks and more cores not measured (#25).

## E-0303 · 2026-12-26 · Reversal · Answers no longer wait to share a socket write

Answers no longer yield once to share a socket write (reverses part of #197). It helped on all macOS cores (228 k/s vs 210 k/s) but not in a 2-CPU container (160 k/s vs 164 k/s), too little for a trial-found rule. Measure any retry with 2 CPUs too.

## E-0304 · 2026-12-26 · Decision · Request steps the simulator should run move to `zeta-replica`

Write admission, pacing wait, queue and deadline moved to `zeta-replica/src/intake.rs`, async functions over a `Shell` trait the simulator implements (R-EXEC-3, #151; #94 and #125 to follow). Rejected: tokio's paused clock (simulators would need the server, and tokio would order tasks); a state machine without futures (needs another driving layer).

## E-0305 · 2026-12-26 · Experiment · A radix tree and a skiplist for the memtable: neither adopted

The memtable stays a locked B-tree (E-0100). Adaptive radix tree: inserts +26% to +63%, point reads +15% to +57%, scans -28% to -41%. Skiplist: two-thread commits +116%, inserts -49%, point reads -57%. Through a server neither was clearly faster (4 cores). Revisit the skiplist if a many-core node hits the lock (#25). Branches `claude/issue-22`, `claude/issue-176`.

## E-0306 · 2026-12-26 · Reversal · Databases are compared at a fixed number of requests out, not at a rate

Databases are compared in a closed loop at fixed requests out, four setups (R-PERF-1, R-PERF-5; replaces E-0160's rated capacity, E-0162's Postgres goal, E-0190's load; amends E-0191): no rate suits throughputs up to 60 times apart, and searching one is slow and fragile. Cost: tail latency is too low when a server stalls, so a fixed rate remains for Zeta alone.

- Postgres goal: more throughput everywhere, lower p99 at 32 x 1. Count connections, not clients. 32 x 64, since 32 x 32 might starve a faster Zeta.
- W6 dropped; all databases run W7/W8; Postgres uses row locks by default. SQLite (no server) and TigerBeetle (too specialized) left.
- ScyllaDB (replaces E-0206 but durability): one partition per record, conditional steps with receipts to settle frequent unknown outcomes. Rejected: skipping W7/W8, one partition for all accounts, plain writes.
- ScyllaDB stays weaker: half-done transfers visible, index may lag, updates raise no version.
- Always benchmark in Docker.

## E-0307 · 2026-12-27 · Experiment · What crossing ranges costs, and how a range could use many cores

Affects: R-TXN-6, R-PART-6, R-PERF-4 (#52).

- On three nodes, a transfer that touches two ranges halves throughput, and between popular accounts it is about nine times slower. The number of ranges makes little difference, so where data is placed matters more than how many ranges there are.
- Applying batches of 128 W7 transfers straight to the engine (no network or log, files in memory): the shared memtable is the limit. One memtable for all scaled 157 k, 176 k, 218 k, 230 k transfers/s with 1, 2, 4, 7 groups of one thread each; a memtable per group gave 149 k, 290 k, 566 k, 794 k; a whole engine per group added little (917 k at 7).
- Within one group, loading each record of a batch once, deciding all in order in memory and writing each changed record once, on 4 threads with the memtable in 4 parts by key, reached 401 k (random accounts) to 595 k (one account in all), against 147 k to 233 k as it was then.
- Deciding is almost free (0.03 µs of about 6 µs per transfer), so a popular record need not be slower. Recording a client's last requests (R-API-6) costs about a quarter.
- Not shown: a server gaining any of this. With 128 requests in flight, W7 did under 30 k/s on three nodes, so waiting limits it, not the cores.

## E-0308 · 2026-12-27 · Experiment · An order between groups instead of locks holds in a simulation

The ordering rules as a state machine (`order.rs`) matched the reference model over 10,000 seeds (R-TXN-6, R-TXN-10, R-CONS-1). Rules that it forced:

- A leader may not give out a time beyond what its log reserves, or a new leader can give two transactions the same place.
- "I have no such transaction" counts only once the leader's own log has it: a deposed leader may have missed that it was finished and forgotten.
- Two leaders of a group may give different answers ("never" or its own part's result). The outcome is the same, but nothing may rely on the same answer twice.
- Reserved time must run ahead of a slow log, or every reservation is too old when it arrives and nothing goes on.
- Of 30 planted mistakes 29 were noticed within 6,000 seeds, the rarest at 4,600. A normal run of 300 seeds does not see them all, so a change to these rules needs a longer run (`ZETA_TEST_SCALE`).

## E-0309 · 2026-12-27 · Experiment · The order between groups holds on real Raft and the real engine

On real Raft and engine, 20,000 seeds with crashes, power loss, cut-off nodes and snapshots ended as if run one by one in the order of places (R-TXN-6, R-TXN-10, R-API-6, R-CDC-3).

- A transaction's place serves as commit timestamp and version; its lowest bits name the group. Followers, change feeds and past reads see what has settled, up to the first undecided transaction, so one stuck transaction holds all of them up.
- A snapshot has to carry what has not settled, deletions too.
- What ran and the fact that it ran must become durable together, or it runs twice after a crash.
- A deposed leader may say a session expired only once its log has the refusal. A remembered reply is final, so any leader may give it.
- A new leader that runs a request the others have finished and forgotten must not treat it as still on its way, or retries are never answered.
- Expired records have to be gone before a group begins ordering. Index changes were refused in an ordered group; E-0312 found new indexes need no place in the order.

## E-0311 · 2026-12-27 · Discovery · Ranges share one memtable, each with a part of its own

Only one range of a node could write into the memtable at a time, and with orders across six ranges the busiest range's thread waited for that lock up to a quarter of its time. Now each has a part of its own (R-PERF-4). Keys start with their range's number, so the parts in order hold all keys in order, and the memtable is still frozen, flushed and recovered as one.

- W8, ordered, one node with six ranges, 2,048 at once: 24,900 to 28,700/s natively on a RAM disk (three rounds), but only 13,900 to 14,400/s in Docker (five rounds of 4 s), where other things limit it first.
- Not built: a memtable for each range with flushes of its own. It would bring more and smaller flushes, and a separate account for each range of what is durable.

## E-0312 · 2026-12-27 · Experiment · Ordered groups do what ranges with locks do

All server and Go client end-to-end tests passed with every range ordered, except two tests of locks (R-TXN-8, R-API-9, R-CONS-3).

- A new index needs no place in the order (unlike E-0309): a schema only grows.
- A snapshot may be behind the installing replica (a deposed leader can have run more), so what it installs must hide later versions: the newer source wins whatever the timestamps say. It must also say what was deleted, or old records show again.
- Every group checks its own conditions, also once another has said no, or the client is not told all that failed (R-TXN-8).
- Time is reserved only while a group is used. Reserving further ahead was rejected: a new leader's timestamps would be further ahead than other nodes accept. So an idle group's clock is up to 0.8 s behind, and before a write with a time to live, or when a record is about to expire, it must first reserve up to now.

## E-0313 · 2026-12-27 · Experiment · Working an ordered transaction out only once gains almost nothing

Keeping what a cross-group part would write between check and decision, instead of running it twice, changed nothing beyond the spread (W8, one node, RAM, 6 ranges: 22,315 to 22,377/s at 64 at once, 26,224 to 26,087/s at 2,048). The groups' threads were not the limit; look at thread-shared locks and per-transaction messages first. It stayed as it is cheap. Lesson (with E-0312): a snapshot has to hide more than the newest version of what it does not have, as a replica ahead reruns transactions as of their own timestamps.

## E-0314 · 2026-12-27 · Experiment · One batch for all that an ordered group has ready, on several cores

All that a group has ready (own transactions, checks of parts, decisions) runs as one batch and one commit on up to four cores (R-PERF-4, ARCHITECTURE §3.5).

- Why: three nodes (2 CPUs, 2 GiB, SSD), before the change: 3 groups lost a quarter to a third against 1. W7 at 2,048 at once: 56,652/s (1 group), 42,503 (3), 39,896 (6). What crossing costs weighs more than the number of groups.
- Gain on one node, one range, RAM: at 2,048, W7 77,190 to 83,620/s, W8 33,046 to 37,986/s. Half the group's thread is now free, but about four and a half cores went to network and answering, so further gains are there or in doing less per transaction.
- Rayon was rejected for a small pool of our own: the replica thread spent 40% of its time waiting for helpers to wake (ours 29%), throughput difference within the spread, one dependency fewer.
- Filling the trees one by one is safe only where nobody reads yet: expiry deletes as of a past moment, and a read could find an index entry without its record. The simulator does not read mid-commit.
- Not measured: three nodes after the change. Gap: operations that rewrite a record without carrying its value do not count towards batch size.

## E-0315 · 2026-12-27 · Experiment · What transactions across ordered groups spend, and what they do not wait for

One node, RAM, short runs that show only large effects (R-TXN-6, R-LAT-3).

- Not built: answering before earlier outcomes are known. Transactions hardly wait for each other: W7 on three groups did 67,100/s over 1,000 accounts and 68,000/s over 200,000.
- Too many at once wasted most work (W8 31,400/s at 512 at once, 11,300/s with p99 2.5 s at 8,192), as a full group refused its part and was retried at once. A line of 1,024 per node (E-0298) gives 27,500/s and p99 325 ms at 8,192.
- A group's bookkeeping stays in memory and is stored only when the memtable freezes, as the log can give it again.
- Blocked threads do not show in a CPU profile: a 20 ms timer per waiting request had runtime threads spending over a quarter of their time on the timer lock. One task now does it (no throughput gain).

## E-0316 · 2026-12-27 · Experiment · Order against locks at equal load, and when something fails

Three nodes (2 CPUs, 2 GiB, containers, SSD), 32 connections with up to 64 requests each (256 for the one-range rows), about 80% of what locks can do, one or two runs each (R-TXN-6, R-HA-3).

- Order wins where ranges are crossed (W7z on 3 ranges p99 6 ms against 44) and most when a node is killed and comes back (p99 1.2–1.6 s against 3.4–6.3 s), as locks first have to be recovered.
- Within one range its median was 1 to 2.5 ms higher, though the plan allowed no measurable loss. The owner took the locks out on the experiment's branch anyway: one mechanism is simpler than two.
- A p99 of 282 ms for W7 on 3 ranges did not recur (E-0317).
- Trap: reusing another workload's data (`--no-load`) made every transfer fail quickly with no error in the results; only the ledger check told.

## E-0317 · 2026-12-27 · Reversal · Ranges order transactions, and the locks go

Reverses the locks of E-0117 and what was built on them (E-0118, E-0204, E-0210, E-0212, E-0298 to E-0301). Every range but the meta range orders from its first log entry; the meta range holds no client data and must work before any range has begun. Lock records, intents, recovery, `--max-batch`, and the errors `Conflict` and `Locked` are gone (R-TXN-2, R-TXN-6, R-TXN-7, R-TXN-9, R-TXN-10).

- Bug: a new leader began at the end of the old one's reserved time (up to 500 ms ahead), so a `bounded` follower read could be older than asked. Now a leader handing over logs how far it got, and none reserves longer than an election takes. The simulator did not compare freshness with real time across a handover.
- Bug: one history horizon for the whole engine let flushes and merges drop versions that a range waiting on an undecided transaction still needed. Each range now holds what it needs. No test had that.
- Test coverage lost: the ordered simulation checks against the reference model, but has three nodes that keep replicas and disks (the lock simulation also had more nodes, moves and lost disks), and it needs the logs, so it cannot check a real cluster from what clients saw.
- Correction to E-0316: three more runs of W7 on three ranges had p99 11, 13 and 19 ms (locks 41 ms).

## E-0318 · 2026-12-28 · Decision · A log is a group, data that moves is a shard

The owner chose **group** for a replicated log with its leader and **shard** for the data that moves between groups (for now one keyspace with its indexes) (R-PART-1, R-PART-2). "Range" keeps only its ordinary meaning, as it was easy to confuse; "lane" was considered for the log. "Range" in earlier entries means group (`--ranges` is `--groups`, `zeta_range_*` is `zeta_group_*`).

## E-0319 · 2026-12-28 · Decision · A shard has a number of its own, and all that is its lies under it

A keyspace id contained its group, as did every stored key, so nothing could change group without being rewritten. The meta group now numbers shards, the definition names the group, and a shard's data lies in one stretch; this replaces the keyspace id blocks of E-0081 (R-PART-1, R-PART-5, R-CDC-1, R-API-9).

- The definition says who owns a shard; a list of the group's shards is in the group's own data, so a snapshot receiver knows what belongs to it.
- One expiry index per shard, with a bound in memory per shard. Taking shards one after the other was wrong: the resolved timestamp stopped before the first record of a shard not yet visited. A transaction tried before a look and carried out after it must lower the bound again.
- Indexes give up 16 of 65,535 ids for a shard's other data; a second number per key would cost two bytes each.

## E-0320 · 2026-12-28 · Decision · Sessions belong to the shard, and transactions across groups are deduplicated

A retry must find the first answer wherever the data is, so sessions and replies moved from group to shard; a transaction uses the session of the first keyspace it names (R-API-6, R-API-8, R-PART-5, T-059). Across groups, the group with the session hears all answers and logs the reply as its own entry.

- That group waits for all answers even after a no, since the reply names every failed condition, so a failed transaction is held up, with what is behind it, while another group has no leader.
- A missing keyspace and "came to nothing" (groups had different places) are not remembered as replies, or a retry could never succeed. A second copy of a cross-group request is refused in the log instead of waiting.
- Rejected: remembering transaction ids for a time (needs a time limit clients can rely on); the coordinator writing the reply as one more transaction (it may stop between the two).
- Cost (one node, RAM disk, 1,024 at once): W7 on 3 groups 75.5 to 63.7 k/s, p99 22.7 to 33.2 ms; W8 31.2 to 29.0; one group unchanged. No single hot spot.

## E-0321 · 2026-12-28 · Decision · A shard is handed over, with an entry in each group's log

A shard moves between two groups on the same nodes by command: the first finishes what it has and logs that it gives the shard, the second logs that it takes it (R-PART-1, R-PART-6, R-PART-8, R-WIRE-2).

- Rejected: the move as one transaction of both groups (it needs its own part, conflict and answer in the order's core). The hand-over only needs the order to say when nothing names the shard. The give alone decides, and each message names the shard's term. The meta group asks and is told but decides nothing about data.
- Waiting cost more than work: 100 to 490 ms per move with 200 ms polling; acting at once, about 6 ms (three nodes in one process, RAM disk, 64 writers).
- Simulation found three bugs (leader taking over without the data, an old snapshot deleting a shard given since, a follower keeping a called-off transaction), all from one fact: two groups on a node can be at different points and either may skip ahead.
- A keyspace that is nowhere is not one that moved: a group keeps the names of what it gave away.
- A review found: a replica asking for a snapshot said nothing else to its leader, which can stall commits with a third node down. The fix rests on reading the code; simulation never hit the case.
- Left behind (#216): data from an earlier owner on a node without a replica of the current group is never deleted.

## E-0322 · 2026-12-28 · Decision · As many groups as nodes, and a report instead of automatic moves

A new cluster has one group per founding node (was twelve): data moves without copy, so spares are not needed, and more groups make more transactions cross (R-PART-5, R-PART-8, R-OBS-7, R-REPL-4a).

- Three nodes (RAM disk, 1,024 at once): 3 groups beat 6 and 12 on writes (W1 187.6 k/s against 172.5 with 12). One node: 1 group does 103.6 k/s in W7 against 64.1 with 3, but W2 111.8 against 137.4; transactions gain far more, so one is the default.
- A constant of three was rejected (a single node pays for useless groups; with five nodes two lead nothing). A joining node takes the number from the cluster, as its peer list would count wrong.
- Zeta reports which keyspaces belong together and moves nothing itself, so performance does not change unexpectedly. Following the report raised W7 from 46.7 to 72.6 k/s (one group: 78.6).
- A move is judged by work saved, not by transactions that stop crossing (by that measure W8 got no advice); a crossing transaction is roughly taken to cost twice as much in each of its groups.
- A cluster begun as one node keeps one group until groups can begin at runtime (E-0323).

## E-0323 · 2026-12-28 · Decision · Groups begin while the cluster runs, and never end

`zeta groups N` sets the number of groups and shards can move to other nodes; extends E-0321 and E-0322 (R-PART-5, R-PART-7, R-PART-8).

- By command: automatic following of node count was rejected, since placement decides which transactions cross. New groups begin empty.
- Groups never end: all others would have to be sure never to ask one again, and its number could then stand for two logs.
- Far moves reuse hand-over, replica move, hand-over. The directory holds only where a shard is to end up, so a new leader needs no memory of a plan.
- A group begins only once all its nodes are up, and all first replicas found it together: founded by fewer, it can be lost with one of them.
- Nodes no longer compare group counts (the `GROUPS` file and hello check are gone).
- Found only by the server's test (simulation has no such code): groups opened late in start-up had no thread, and parts were not sent to nodes that joined after the sender.
- No measurable cost (RAM disk, 1,024 at once). An idle single node on ten cores takes 77 MB instead of 29 MB (eight replica threads). Scaling with more nodes was not measured here.

## E-0324 · 2026-12-28 · Experiment · All of the work on ordering and shards, against the version before it

End (1b4a93d, one group per node) against beginning (8688a80, locks, 12 ranges). Comparing each step only with the one before had hidden losses (R-PERF-1, R-PART-5).

- Transactions gained 2 to 9 times (RAM disk, 1,024 at once, 1 node: W7z 11.7 to 92.1 k/s), largely because data was in fewer groups. E-0325 compares with equal placement.
- Inserts (W2) lost 11 to 16 % and W5 4 to 12 %, not due to the number of groups (#219). On SSD with 2 CPUs, one node: W2 108.7 to 82.8 k/s.
- Capacity grows with nodes for independent data: six nodes write 1.8 to 1.9 times what one does. A group per node gives it 14 to 16 % more with 2 CPUs and loses about 40 % for data used together.

## E-0325 · 2026-12-28 · Experiment · A part that need not wait is entered nowhere, which wins back most of what ordering cost

A part is now entered in the ordering bookkeeping (about ten ordered tables) only if it has to wait (R-TXN-6, R-PERF-1). Records are known by a hash equal in every run, so a collision only causes a needless wait.

- Rejected: a separate path for single-group transactions. It gained the same, but repeated the ordering rules, and every change would have to keep both in step.
- Docker, SSD, 2 CPUs per node, 1,024 at once, one group, against locks with one range: W2 went from −25 % to −11 %, W7 from −9 % to +3 %, W8 from −14 % to −5 %. What is left is in inserts (the unique key holder is looked up twice) and reads.
- Across groups, three nodes, locks with 3 ranges against ordering with 3 groups: W7 19.0 to 38.2 k/s, W7z 2.3 to 37.2, W8 1.5 to 19.8. So ordering costs little within one group and gains 2 to 16 times across groups.

## E-0326 · 2026-12-28 · Dead end · Two ways to look up a unique key more cheaply, which insert no faster

Reversed by E-0329. A one-cache-line bloom filter and skipping the second unique-key lookup made no difference above the noise (W2 97.9 to 98.8 k/s), but both were adopted once the write path was faster. Still of use: the higher write p99 since ordering was mostly the container CPU limit (with two cores of its own, single runs gave about the same p99 again) (but see E-0330 on short runs).

## E-0327 · 2026-12-28 · Reversal · Shards are split, merged and moved on command, not automatically

Shards were to split and merge by themselves by size and load. Now Zeta reports what would help and an operator decides: self-rearranging data changes performance unexpectedly, and predictable performance is a goal (SPEC §1.4, R-PART-2). Spreading replicas and leaders over nodes stays automatic. Automatic sharding may be looked at later, so nothing may rule it out.

The owner also approved, for the main version, ordering in place of locks (R-TXN-6, R-TXN-7) and groups with movable shards (R-PART-1, R-PART-5, R-PART-8, R-REPL-2). "On the branch of the experiment only" from E-0307 on predates this.

## E-0328 · 2026-12-28 · Discovery · Half of what a small request cost was moving its own task about

A trial design inserted 70 % faster; most of the gap was in network tasks, not in transaction ordering (R-PERF-1, R-EXEC-2).

- Causes: a 23 KB task per request (sized for the largest request, held three times) copied on every move; answers written almost one by one; the clock read repeatedly; the standard library's slow hash for keyspaces.
- Result (Docker, SSD, 2 CPUs, 1,024 at once, one node): W1 246.2 to 364.3 k/s, W2 97.5 to 116.7, W3 109.5 to 133.4.
- Dead end: holding log entries back while the disk is busy made 1,500 writes of the log a second instead of about 7,000, but inserts no faster (101 to 108 k/s against 115, single runs), so not kept.

## E-0329 · 2026-12-28 · Experiment · A write needs no task of its own, and looks up and encodes nothing twice

Reverses E-0326 and, for the filter, E-0170 (R-PERF-1, R-STOR-1, R-API-5).

- A single-group write on the leader goes straight from connection to replica thread; a task takes over only for anything more. Alone this halved network CPU but hardly raised throughput. Also: committed entries run as one batch, no second unique-key lookup, one-cache-line filter with XXH3 (run format 3), one fast hash map. Hashes stored in files must use XXH3, whose output is fixed; foldhash promises none.
- Result (Docker, SSD, 2 CPUs, 1,024 at once, one node): W2 113.3 to 142.8 k/s, W7 81.8 to 111.1. Against the trial design: W2, W3, W5 12 to 14 % behind, W7 43 % ahead.
- Lesson: a dead end measured on a slower path is worth another look once the path is faster (the filter now saves about 5 % of insert CPU).
- Dead end: asking the filters for a whole batch's keys up front saved nothing.
- Bugs found, both older: a write without a session waited to its deadline if its leader lost and regained the lead (now answered unknown); a slow log could give a write a time before it arrived, so an expired record was still there for it.

## E-0330 · 2026-12-28 · Decision · Use a block in memory as it lies in the file

Run format 4: a block keeps search heads, offsets, key lengths and timestamp differences in arrays, the shared prefix once, and is searched as it lies, so nothing is built on read. Headers and repeated keys had been about 180 of 445 bytes written per small insert; E-0174 dropped short keys because blocks were then expanded on read.

- Docker, SSD, one node, 2 CPUs, 1,024 at once, 20 s runs, 1,000,000 records: W3 96.6 to 117.3 k/s (see E-0331 on noise in W3), W2 +4 %. Point reads not slower beyond noise.
- Runs of 3 s mislead: level 0 merges every 6 to 15 s, the server then hits its CPU limit and is stopped for up to 280 ms in half a second. A change that wrote less looked worse in every short run. Compare writes only over runs covering several merges; the write p99 in E-0328 and E-0329 says little.

## E-0331 · 2026-12-28 · Decision · Keep the replies to retries in memory until the memtable is flushed

Instead of storing a reply with each write (E-0075), the latest replies and session use times stay in memory; each group sets them aside at freeze and the flush adds them to that memtable. The log can rebuild them until it is trimmed. They are all stored before a snapshot or shard give-away.

- Rejected: storing all at the freeze (pause grows with the number of groups); storing in steps before it (same result, more code); none on disk (a restarted or snapshotted replica would run an old retry twice).
- Review found two bugs no test showed: overlapping flushes could drop a newer reply while an older one of the slot remained, rerunning a retry; a re-registered session got back an older time of use, so replicas could forget different sessions. The random reply test flushes serially and cannot see the first.
- Up to 32 MiB of replies per group in memory, besides those set aside for a flush.
- Throughput all within noise (Docker, SSD, 1,024 at once; a 9 % W3 loss at 20 s was gone at 60 s). Merges handled 536 MB instead of 1,049 in one run and an insert took about 11 % less CPU (both changes together), yet throughput did not follow; the limit is unknown (#67).

## E-0332 · 2026-12-28 · Insight · Writes need at least 20 s per run

Write benchmarks run at least 20 s: level 0 merges every 6 to 15 s saturate a 2-CPU node, so short runs are chance (SSD updates, before vs change: 138.9 vs 135.9 k/s at 3 s, 96.6 vs 107.1 k/s at 20 s, and 3 s runs led to three wrong explanations). A difference below 10 % needs 60 s runs.

## E-0333 · 2026-12-28 · Decision · Benchmarks measure each workload twice, for 20 s

The comparison took 15 hours with four setups and three rounds of a minute (E-0306), so it was never run. The owner chose shorter runs: every tier now measures each workload in two rounds of 20 s, and the comparison leaves out the setups for small and large values unless asked for them (R-PERF-5). `full` keeps all four. By count that is about 3 hours for the comparison and 50 minutes for `full`, neither measured yet.

The price: two rounds show whether they agree but have no real median, and a database that puts work off for longer than 20 s looks better than it is. Less than 20 s was not considered (E-0332). Where the rounds disagree, or for a difference below 10 %, three rounds of 60 s decide.

## E-0334 · 2026-12-28 · Experiment · Across groups order beats locks by 1.3 to 14 times, and `full` measures it now

`full` kept all data in one group, so it could not see what ordering is for (R-TXN-6). The new target `zeta3x` runs W7, W7z and W8 on three nodes with three groups, where every transaction crosses groups.

- Docker, one SSD, 2 CPUs and 2 GiB per node, 1 KiB, two runs of 20 s taking turns, main at 4b0f66c (locks) to 7dc563e (order), k/s: with 2,048 at once W7 16.5 to 36.8, W7z 2.0 to 28.3, W8 1.1 to 14.0; with 32 at once 7.5 to 9.4, 2.8 to 8.8, 1.2 to 6.0. Locks also failed up to 1,925 requests in a run, order none.
- Within one group of three nodes W7 and W8 are about where they were: they wait for the log, not for each other.
- A full disk looks like a hang: 60 s runs of 16 KiB writes need about 50 GB for three nodes, a full node stops, and without a majority every request waits out its deadline (#237). A run in which a node stopped now fails.

## E-0335 · 2026-12-29 · Dead end · Savings read in the code that W1, W2, W3, W5, W7 and W8 do not show

An outside review suggested them from the code. Each was built, tested, and taken out again, since each adds code: a strong read that looks up only its records (history floor in memory); a new log segment without waiting for the disk; no walk over all keyspaces while the directory is unchanged; no compaction planning while the files are unchanged; Raft messages decoded without copies.

- Point reads 298.8 against 304.1 k/s before, transfers 67.8 against 70.7, inserts 106.0 against 106.6: at best nothing (Docker, SSD, one node, 2 CPUs and 2 GB, 2,048 at once, 1 KiB, 200,000 records, two runs of 20 s).
- With 32 at once, transfers looked 20 % slower and inserts 18 % faster in those runs. Three runs of 60 s showed neither.
- Not measured, and where they might still pay: data larger than memory (#238), and thousands of keyspaces.
- Not a dead end, though taken out with them: a memtable that hands out references instead of copies. No scan (W4) was measured here, and the review measured scans of the engine alone up to a hundred times faster with large values and a small limit (#37).

## E-0336 · 2026-12-29 · Decision · Only a record's value goes to the blob file

[PROPOSED] Refines E-0102, which moved the whole record, so every overwrite read the old value for its version, index keys and expiry (#188). Those now stay in the run beside the pointer (run format 5).

- One node, Docker, SSD, 2 CPUs, 1 KiB, 2,048 at once, k/s before and after, each run twice. Overwrites: 65.4 and 65.8 to 105.6 and 107.0 with all data in the cache (200,000 records); 24.0 and 46.7 to 69.5 and 67.8 with four times the memory (4,000,000 records, 1 GiB, 256 MiB of it cache).
- The price is larger runs, so that a read passes more blocks. In the cache, scans of 100 records lose 7 % (10.9 to 10.1) and point reads 1 to 2 %. With four times the memory point reads lose about 12 %.
- Rejected: a copy of those fields in the run while the blob keeps the whole record. Readers would stay simpler, but they would be stored twice.

## E-0337 · 2026-12-29 · Decision · Reads that need the disk leave the network threads

[PROPOSED] A read that missed every cache held up all requests of its thread (#239). It now runs again on one of up to 64 threads that may wait.

- One node, Docker, SSD, 2 CPUs and 1 GiB, 256 MiB of it cache, 1 KiB, 4,000,000 records, W1 for 20 s. With 900 µs added to each read of the disk, as a network volume takes: 2,048 at once 29.4 to 81.8 k/s; at 3,000 a second p99 61.3 to 5.6 ms.
- On the SSD itself, which answers in about a tenth of that, there is little to win: 2,048 at once 91.8 to 94.6 k/s with p99 113 to 200 ms, as reads now queue for a thread; at 30,000 a second p99 4.9 and 2.3 to 2.6 and 1.9 ms, p50 0.14 to 0.23 ms.
- For about 30 s after loading so much, the container host stalls for 2 s, load generator included. Runs at a fixed rate need `WARMUP=30`.

## E-0338 · 2026-12-29 · Dead end · Quicker followers, and old records loaded early, bring nothing measurable

- A follower that confirms what is on its disk before it applies anything (#241), and one that joins entries as leaders do (#249): both on branch `claude/follower-changes`, correct in the simulator. Docker, SSD, three nodes of 2 CPUs and 2 GiB, 1 KiB, 200,000 records, two runs of 20 s taking turns: W2 and W7 in one group, with 32 and with 2,048 at once, and W7, W7z and W8 across three groups with 2,048, all within the spread of the runs. The nodes shared one machine and one SSD, so its fsyncs decided; servers of their own may show more.
- Loading a record before the write that replaces it is applied: since E-0336 there is little to load. With 900 µs added to each read of the disk by the replica thread and data four times the memory, overwrites fell only from 64.0 to 61.3 k/s.
- The memtable that hands out references (E-0335) is back: scans of recent writes take a half to a seventh of the time.

## E-0339 · 2026-12-29 · Decision · A change feed's request waits at the node, in place of push

[PROPOSED] Clients polled quiet feeds every 200 ms, and without any pause while other keyspaces of the group were busy, since each write moved the watermark. Push was the plan (E-0140), but it needs a new kind of frame and state for each subscriber, which R-CDC-7 rules out, and is no quicker than a request that the node holds until there is a change.

- Only a change in the keyspace ends the wait: any write to the group moves the watermark.
- The node that sees the change also sends it. A separate "wait" request would add a round trip, and the next node asked might not have the change yet.
- Subscriptions to several keyspaces still poll. Their watermarks need all feeds at one timestamp, so holding one delays the others, and nobody has measured a need (#16).

## E-0340 · 2026-12-29 · Decision · From what size values are kept apart is a setting, and stays 512 bytes

[PROPOSED] Refines E-0102: `--large-value-size`, as what it trades depends on the workload. Docker, SSD, one node of 2 CPUs and 2 GiB, 200 MiB of data (at 256 bytes 800,000 records), 2,048 at once, two runs of 20 s; k/s apart and in the blocks:

| Value | Scans | Mixed | Overwrites |
|---|---|---|---|
| 256 B | 14.8, 20.0 | 101, 115 | 119, 87 |
| 512 B | 14.7, 19.7 | 103, 103 | 111, 64 |
| 1 KiB | 12.9, 15.3 | 92, 85 | 92, 35 |
| 2 KiB | 10.5, 10.6 | 77, 50 | 72, 13 |

- What decides is what merges rewrite, which grows with the value and the data: with a write buffer of 2 MiB for 400 MiB, an overwrite of 512 bytes wrote 3.1 KB apart and 7.7 KB in the blocks, one of 1 KiB 3.8 and 14.7 KB.
- A RAM disk hides this: there 1 KiB in the blocks lost only a fifth of the overwrites.

## E-0341 · 2026-12-29 · Discovery · A scan loads its records' values together

Values that point reads cached lie anywhere in memory, and an index scan waited for each in turn: 11.7 k/s against 17 k/s if scans had cached them. Now it looks up to 64 records up first and loads their values at once. Docker, SSD, one node, 1 KiB, 2,048 at once, after point reads: 9.0 k/s, 11.7 with records encoded from where they are stored, 13.4 with this too.

Tried and left out:

- Block look-ups without a lock (`arc-swap`): 1 to 2 % less CPU, as 128 shards rarely collide.
- Huge pages for jemalloc: 4 %.
- Several threads for a scan's reads of the disk: a lone scan took half as long, but with 8 or more at once scans were up to a third slower unless two tuned limits said when to do it (#37).

## E-0342 · 2026-12-29 · Discovery · The cache was full of deleted files' blocks

After overwrites, scans stalled for up to 9 s: a node with 2 GiB and a cache of 1 GiB needed 3 GiB, for 200 MiB of data. A heap profile showed why:

- 540 MiB were blocks of files that merges had deleted. They stayed cached until newer ones pushed them out, and now go with the last reader of their file.
- 530 MiB were the log, held in memory too and cut only at half of `--follower-log-size`.

The first fix took 2,048 scans at once after overwrites from 8.7 to 12.1 k/s, p99 from 1.2 to 0.2 s (Docker, SSD). With the log cut at 64 MiB too, the peak fell from 2,044 to 1,322 MiB, but that is held back (E-0343). At 32 at once nothing changed.

Left out, as they saved 5 % at most: fewer arenas for jemalloc (`narenas:8`), returning memory sooner (`dirty_decay_ms`), no padding of large allocations (`disable_cache_oblivious`). An arena for each CPU took more.

## E-0343 · 2026-12-30 · Discovery · A shorter log waits until moving shards are safe with it

Cutting a group's log at the size of the write buffer when nobody is behind, instead of at half of `--follower-log-size`, saves up to 450 MiB (#256). It is held back, as the simulator found that shorter logs, so more snapshots, make an older fault likelier (#264).

- **The fault:** a snapshot of the group that gave a shard says only that it is gone, so a node that goes on from one deletes its copy. If two of three nodes do before the other group has taken the shard, the third has the only one. In 10,000 seeds: once with the present log, twice with the shorter one.
- **Tried:** keeping the log until the other group has the shard. It must end at some size, so one seed in 10,200 still failed, and it made memtables freeze over and over.
- **To do first:** snapshots that carry the shard until it is taken.

## E-0344 · 2026-12-29 · Decision · A scan's filter is a further span

The owner approved [proposals/scan-filters.md](proposals/scan-filters.md): scans can leave out records by any of their keys (R-API-12).

- **A span, not a language of conditions:** whoever can scan can filter, and the rule is one sentence. Values stay opaque.
- **No choice of index:** the scan's own decides order and cost, and two counters show when an index is missing.
- **Rejected:** a limit that counts what is visited, as in DynamoDB, which surprises callers.
- **Learned while building it:** values wait in batches to be loaded together (E-0341), so what is passed over meanwhile has to count after them. Else a page would end at the first of them, and the next pass over the same thousand records again.

W9 measures it. Its tasks have a table of their own, loaded only when it begins, so that the workloads before it keep their data and their numbers.

## E-0345 · 2026-12-30 · Reversal · Write pacing goes by how much room is left

E-0071's pacer lowered the rate only while the debt grew and started late, so under overload writes still stopped. Now they go ahead at the rate of the last ten seconds, times the room left before the hard limit over the room used.

- **Overloaded node** (write buffer of 2 MiB, 128 B values, 200,000 records, 2,048 at once, one node with 2 CPUs and 2 GiB, Docker, SSD, median of three runs of 20 s): p99 of inserts 684 to 240 ms, of updates 525 to 206 ms, with no fewer of either.
- **Normal load does not notice:** without any pacing, storage got at most 18 % of the way to the limit.
- **Dead ends:** a turn fixed on arrival, as writes in line then went on however far storage fell behind; leaving the place of one that gives up empty, which held the others up for seconds; spacing every single write, which cost a fifth of the updates.
- 5, 10 or 20 seconds made no difference in the simulation.

## E-0348 · 2026-12-30 · Decision · Strong scans run on every replica

An experiment without leaders did twice as many scans, as all three nodes ran them. The owner approved taking that over (R-HA-7, #267).

- **Result** (three nodes, 2 CPUs each, 2,048 requests at once): scans +89 %, filtered scans +118 %, W5 +22 %. With 32 at once a scan of one record does 37 % less, and scans beside transfers across groups 21 % less.
- **Only scans.** For a single record, asking the leader costs as much as reading it.
- **An index with the timestamp.** In an idle group a follower learns only once a second that nothing comes before a timestamp.
- **The cursor names the node,** which holds the snapshot. A hash of the scan sent all scans of one shape to one node.
- **Given up:** a strong scan whose pages a load balancer spreads has only the history window, unless the leader served its first page.

## E-0349 · 2026-12-31 · Decision · Regions: one home for all leaders, and a region for each node

The owner approved [proposals/regions.md](proposals/regions.md), which has what was rejected and why: over three regions, all leaders beside the application, and copies as 2+2+1, or 1+1+1 in three near regions as the affordable start.

- **New settings,** `ZETA_REGION` for nodes and `ZETA_ZONE` for clients, as only the platform knows them. Kubernetes fills them in. A region cannot be told from a zone's name, as each cloud has names of its own.
- **Learned:** the simulator's ticks are ten times as fast as real ones, so its usual delays are already round trips of 20 to 300 ms.

## E-0350 · 2026-12-31 · Decision · Homes, and leaders that return under load

Groups are led in the first region of a list that has a node which can take over (R-PART-9). The owner approved this with E-0349. Rejected: a home worked out from measured distances, which do not say where the application runs, and a zone as the home.

- **The table of placements carries the order,** so nodes need no rule about regions, and two nodes that disagree can see whose table is older.
- **Asking for the whole log kept leaders away for good.** In the simulation, under constant writes and with 3 to 7 ms between regions, they never returned. With what the log held one heartbeat ago they were home in about a third of a simulated second, ten times that in real time.
- **A failed transfer cost the lease for the rest of the term.** The leader now has itself elected anew. Without that, it needed over 50 more rounds for its reads in the test.

## E-0351 · 2026-12-31 · Decision · A strong read leaves out what nobody can have seen

A strong read took the present time and waited for every open write before it, about one commit on a busy group. Over regions that is 22 ms or more. Now, if it would have to wait, it reads just before the first open write (R-TXN-7), as the owner approved with [proposals/regions.md](proposals/regions.md).

- **"In the log of a majority" is the test,** not "applied by the leader": a follower can apply a write and show it before the leader does.
- **Found by a test and a review:** how far back such a time lies needs a limit. After a group was without a leader, its last place is older than the history, so a scan failed at its second page.
- **A group must have the shard before the read gets its time.** Otherwise it could be from before the shard's last writes in its former group.
