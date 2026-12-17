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

- T-021 · 2026-12-17 · Win back the throughput write pacing costs
  (E-0071, R-LAT-4, committed provisionally: walk it back if something
  better turns up). Paced overwrites run at about 200 k/s at 1 M keys
  where an unpaced run that keeps up does 528 k/s, and pacing raises write
  amplification. Make compaction cheaper (T-013), then try paced
  compaction (A7), merging level 0 into itself while level 1 is busy, and
  a soft limit that follows compaction's measured rate. Judge each on at
  least three runs.
- T-022 · 2026-12-17 · A leader paces writes by its own storage debt
  only. A follower that falls behind is not seen, and is caught only by
  its own hard limits on the replica thread (T-015). Report followers'
  debt to the leader, for example with heartbeat responses (replication:
  gated).

## Next

- T-003 · 2026-12-17 · Scans at 5 M keys: 2.3-3.9 k ops/s against
  RocksDB's 5.2 k, point reads close. Profile; likely the block cache
  (FIFO, SipHash per lookup) and readahead. Block cache redesign is A6.
- T-004 · 2026-12-17 · Make the larger-than-memory run (5 M keys of 1 KiB
  in 2 GiB) a standard benchmark, with 4 KiB values too, the share of time
  writers stall and bytes written (A8). Report run-to-run spread: two runs
  of the same build gave 443 k and 147 k overwrites/s.
- T-005 · 2026-12-17 · I/O classes in the `Vfs`: bounded queue depth with
  priority for log fsyncs, reads, flushes, compaction (A5).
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
- T-010 · 2026-12-17 · Ledger workload on Zeta and Postgres alike
  (ROADMAP stage 3). Needs Zeta transactions. TigerBeetle is deferred to
  the far future (ROADMAP, Later).
- T-011 · 2026-12-17 · Server-side checked arithmetic (P7): spec draft
  first; wire and format changes are gated. Idempotent writes (P6) are
  done (R-API-6, E-0075).
- T-024 · 2026-12-17 · Check histories from real clusters for
  linearizability: record them in the benchmark driver, with the Rust
  client's sessions settling unknown outcomes (E-0074, E-0075).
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
- T-020 · 2026-12-17 · Snapshots cap a node's state at 256 MiB. A snapshot
  is one message of at most 256 MiB (ARCHITECTURE §3.3 item 7), so a
  follower that falls behind the compacted Raft log cannot catch up once
  a node holds more. Each snapshot is also rebuilt on the replica thread
  and held whole in a peer queue, which stalls ticks and writes, like
  T-015. Both are on the ROADMAP's stage-2 list. Needed: stream snapshots
  in chunks with flow control, and build them off the replica thread.
  Consider shipping the manifest's immutable runs instead of a dump of
  every key; that needs a way to install runs alongside `replace_all`, and
  installing only a range needs range tombstones (E-0045). Related to
  T-012. Replication logic: gated. Must be done before a node may hold
  more than 256 MiB.

## Issues

- T-014 · 2026-12-17 · The memtable's per-entry overhead (128 bytes,
  E-0066) is an estimate; measure real memory against the counted size.
- T-023 · 2026-12-17 · Open points from the review of write pacing
  (E-0071):
  - writes waiting in `pace` hold their request bodies but are outside
    the queued-bytes budget, bounded only by in-flight requests per
    connection; count them in admission;
  - `Overloaded` carries no retry hint, though the pacer knows the wait
    (R-LAT-2 asks for one; a wire change, so gated);
  - nothing checks the server's pacing end to end (refusal before the
    deadline, nothing executed, debt held below the hard limits under
    sustained overload), and the server loop is not under the simulator;
  - the pacer is one mutex shared by every connection, which R-EXEC-1
    rules out once execution is per core.
- T-015 · 2026-12-17 · `make_room` runs on the replica thread, so a write
  stall there also stops Raft ticks (A4 moves throttling above the
  engine).
