# Zeta — TODO

Work that is deferred, and issues noticed in passing, so that nothing is
dropped or forgotten. [ROADMAP.md](ROADMAP.md) holds the stages and larger
themes; this file holds the concrete next steps.

How to use it:
- Read it at the start of a session. Add an item whenever you defer work or
  notice a problem you are not fixing now, in the same commit as the work
  that led to it, if there is one.
- One item: an ID (`T-nnn`, never reused), the date it was added, one or two
  lines on what and why, and links to the spec (R-…, Q-…), EVOLUTION (E-…)
  or research it relates to.
- Delete an item when it is done; the commit and EVOLUTION keep the history.
  Move it between sections as its priority changes.
- Items that need the owner's decision or approval say so.

## Now

- T-037 · 2026-12-17 · Decide on key-value separation for values of
  about 1 KiB and up ([research](research/wisckey-and-value-separation.md),
  proposal B in [proposal-storage-engine.md](research/proposal-storage-engine.md)).
  New evidence (E-0091): W2's commits wait on log fsyncs slowed 2-3x by
  the engine's own flushes and compactions; Zeta wrote about 4.8 KB of
  disk per 1 KiB insert, and leveled compaction copies a value more often
  as the data grows. First measure bytes written per insert by log, flush
  and compaction, at today's size and at several times memory (A8, T-004).
  If compaction dominates, prefer blob files written at flush, with
  garbage collected during compaction, over the Raft log as the value
  log: it stays inside the engine, away from log retention, snapshots and
  the log shared by ranges. Separate above one fixed size, not a knob.
  Make the log record value-addressable (an op table with value offsets)
  in the same format change as T-034, which keeps the second option open.
  On-disk format: gated.
- T-034 · 2026-12-17 · Put several transactions in one log entry, as
  plain writes already share one (E-0091). Each W7 transfer is its own
  Raft entry today; at 256 clients the replica thread spends most of its
  time in Raft's per-entry work and caps transfers near 40 k/s with CPU
  to spare elsewhere. Each transaction stays all or nothing and keeps its
  own outcome (R-TXN-1 asks for one entry per transaction at most, not
  one transaction per entry). Changes the replicated command format:
  gated, its own commit.
- T-035 · 2026-12-17 · Cut the hand-offs around a commit (E-0091): at 64
  clients a W7 transfer spends about 0.8 ms in the server outside Raft
  and the log (tokio task, input queue, replica thread, reply channel,
  writer task) and about 0.8 ms between client and server, against 1.2 ms
  waiting for its fsync. Measure each hop, then remove the costly ones.
- T-036 · 2026-12-17 · Benchmark at more than one concurrency, and long
  enough for Postgres to checkpoint (E-0091). At 64 clients both systems
  are latency-bound, so the table compares commit latency, not capacity;
  at 256 the order flips (W7: Zeta 37 k/s, Postgres 15.8 k/s). A 20 s run
  also ends before Postgres writes its table pages, which Zeta pays for
  every few seconds.

- T-021 · 2026-12-17 · Win back the throughput write pacing costs
  (E-0071, R-LAT-4, committed provisionally: walk it back if something
  better turns up). Paced overwrites run at about 200 k/s at 1 M keys
  where an unpaced run that keeps up does 528 k/s, and pacing raises write
  amplification. Make compaction cheaper (T-013), then try paced
  compaction (A7), merging level 0 into itself while level 1 is busy, and
  a soft limit that follows compaction's measured rate. Judge each on at
  least three runs.
## Next

- T-003 · 2026-12-17 · Scans at 5 M keys: 2.3-3.9 k ops/s against
  RocksDB's 5.2 k, point reads close. Profile; likely the block cache
  (FIFO, SipHash per lookup) and readahead. Block cache redesign is A6.
- T-004 · 2026-12-17 · Make the larger-than-memory run (5 M keys of 1 KiB
  in 2 GiB) a standard benchmark, with 4 KiB values too, the share of time
  writers stall and bytes written (A8). Report run-to-run spread: two runs
  of the same build gave 443 k and 147 k overwrites/s.
- T-005 · 2026-12-17 · I/O classes in the `Vfs`: bounded queue depth with
  priority for log fsyncs, reads, flushes, compaction (A5). Measured
  need (E-0091): on the benchmark host, 50 MB/s of other writes on the
  same disk slow a small log fsync from 0.7 to 2.4 ms, synced in steps or
  not, and W2's fsyncs take 1.4-3.2 ms against W7's 0.7 ms for that
  reason. Also consider a longer checkpoint interval than 64 MiB of log,
  and document a separate log volume for Kubernetes.
- T-006 · 2026-12-17 · Append-only manifest and misplaced-write protection
  (C1, C2). On-disk format change, approved; its own commit.
- T-007 · 2026-12-17 · raft-rs: pin to a git revision (P1), and add
  simulator cases for the bugs open upstream: node removal and snapshot
  timing panics (#609-#611), empty ReadIndex (#595)
  ([raft-rs.md](research/raft-rs.md)).
- T-008 · 2026-12-17 · BENCHMARKS.md still shows results from before
  leveled compaction. Refresh it from a full stage-2 run, including the
  3-node Postgres quorum (`pgsync`) and the 3-node Redis shard (`redis3`).

## Later

- T-009 · 2026-12-17 · Relaxed durability (R-STOR-3, Q-26, E-0070): a
  majority in memory or the leader alone, the bound on disk lag, how it is
  chosen. Benchmark it like for like against the others' relaxed modes:
  Postgres with `synchronous_commit = off` (3 nodes too), Redis's 3-node
  shard with `WAIT 1` and `appendfsync everysec` (`redis3` today waits
  for fsyncs with `WAITAOF`), RocksDB without a log sync.
- T-024 · 2026-12-17 · Real-cluster histories are now checked by an
  end-to-end test (E-0080), but it is weak: seeded bugs that the
  simulator catches pass it. Record histories in the benchmark driver
  too, over long runs with faults injected (partitions with a proxy,
  paused processes), where the rare windows actually occur.
- T-025 · 2026-12-17 · Sessions (R-API-6): the client registers a session
  on its first write, one extra round trip per client. A server could
  register implicitly on first use, at the cost of letting an evicted
  session come back unnoticed. Also measure what remembering a reply
  costs per write (one more key in the same engine write). Remembered
  replies can reach gigabytes in the worst case (E-0075): weigh lower
  limits, a byte budget, or a way for a client to end its session.
- T-012 · 2026-12-17 · Storage-fault recovery in the log (P3) and
  replacement nodes joining as learners (P4). Consensus changes: gated.
- T-013 · 2026-12-17 · Compaction is 63% of a write's CPU (E-0065
  profile): CRC 14%, memmove 11%, read syscalls 10%. Candidates: verify
  each block's CRC once, fewer copies in the merge, larger reads.
- T-018 · 2026-12-17 · Runs keep only the newest version of each key. The
  memtable keeps every version, tagged with its commit sequence number,
  but flushes (`Memtable::for_each_latest`) and compactions write one, and
  a run entry's `ts` field is always 0 (`lsm/run.rs`, E-0045, E-0047).
  Stage 3 needs snapshot reads at a timestamp (R-STOR-4, R-CONS-2,
  R-CONS-3, R-CDC-5), so flushes and merges must keep every version newer
  than a retention horizon, plus the newest one older than it, stamped
  with replicated HLC timestamps rather than local sequence numbers.
  Revisit when stage 3 starts, and before any change to what flushes or
  merges write.
- T-019 · 2026-12-17 · Memory grows with the data. Every open run keeps
  its bloom filter (10 bits per key) and its block index in memory
  (`lsm/run.rs`, ARCHITECTURE §3.5). An index entry is a heap-allocated key
  plus offset and length, about 80 bytes per 4 KiB block [analysis], so
  with 1 KiB values the two come to roughly 1–2% of the data: 1–2 GB per
  100 GB stored. That conflicts with a fixed memory budget (R-EXEC-2,
  R-K8S-4) once nodes hold a lot of data. Options: partitioned indexes and
  filters paged through the block cache, as RocksDB does
  (`research/rocksdb.md` §2.3); filter bits budgeted per level (Monkey,
  `research/lsm-research-2015-2026.md`). First measure the real bytes per
  run, and settle how much data a node is meant to hold (the spec does not
  say), since that decides when this matters. Not urgent.
- T-033 · 2026-12-17 · Forwarding (E-0087; a session write retried
  through forwarding is tested): test a forward to a node that lost
  leadership; remember failed connects to a peer for a moment, so
  requests to an unreachable leader fail fast instead of each trying to
  connect. Forwarding runs on tokio sockets, outside the simulator.
- T-032 · 2026-12-17 · A graceful stop within one election timeout of a
  peer's restart leaves its ranges without a leader for an election
  (about 150 ms in tests): the restarted peer refuses every vote for its
  first election timeout, so its lease promises hold (replica.rs), and
  that includes a hand-off candidate's. Granting a vote whose request
  carries Raft's transfer context looks lease-safe: such a candidate
  holds a term only the current leader could have sent it, and that
  leader revoked its lease before sending. It is a consensus change, so
  it needs a simulation case first. Kubernetes readiness gating may make
  it rare in practice (R-HA-4).
- T-031 · 2026-12-17 · Ranges in the server (E-0084; nodes check each
  other's range count since E-0088, and failover and graceful stops
  with several ranges are tested, as is a session evicted in one range).
  Unit-test the client's per-range state.
- T-030 · 2026-12-17 · Simulate crashes inside a pass (between a range
  install and its log reset) and uneven load across ranges (E-0082).
  Compactions no longer sync the log (E-0086).
- T-029 · 2026-12-17 · Range snapshots in a shared engine (E-0081):
  before replicas use them, bound the receiver's memory (cut the run, or
  install several level-0 runs), keep one cursor over the old state
  instead of a scan per entry, budget deletions per chunk, and
  crash-test the install. M3 must move range identity out of keyspace
  ids. (Installs no longer wait for merges under the write lock.)
- T-028 · 2026-12-17 · Shared-log retention (E-0085): a range that pins
  the oldest segment past the log limit now compacts. Still open: the
  log's size is bounded by ranges times their limit, not by one limit
  per node; rewriting a pinning group's few live records forward (Raft
  Engine) would avoid snapshots for lagging followers.
- T-027 · 2026-12-17 · Measure a large snapshot (E-0077): how long a
  follower takes to catch up from 10 GiB, what serving it does to the
  leader's write latency (a latency gate with a snapshot in progress,
  R-VER-4), and whether twice `max_log_bytes` is enough to avoid restarts
  under steady writes. Count snapshot bytes in the peer queues while at
  it: they are bounded in messages, not bytes.
- T-026 · 2026-12-17 · Snapshots send every key (E-0077), so a large
  state costs a full scan on the leader and a full rewrite on the
  follower. Shipping the pinned view's immutable runs instead would copy
  files without decoding them; it needs a way to install runs alongside
  `replace_all_sorted`, and installing only a range needs range
  tombstones (E-0045). Related to T-012. Measure a large snapshot first.

## Issues

- T-014 · 2026-12-17 · The memtable's per-entry overhead (128 bytes,
  E-0066) is an estimate; measure real memory against the counted size.
- T-023 · 2026-12-17 · Open points from the review of write pacing
  (E-0071):
  - nothing checks the server's pacing end to end (refusal before the
    deadline, nothing executed, debt held below the hard limits under
    sustained overload), and the server loop is not under the simulator;
  - the pacer is one mutex shared by every connection, which R-EXEC-1
    rules out once execution is per core.
- T-015 · 2026-12-17 · `make_room` runs on the replica thread, so a write
  stall there also stops Raft ticks (A4 moves throttling above the
  engine).
