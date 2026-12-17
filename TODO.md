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

- T-001 · 2026-12-17 · Level 0 under heavy ingest. At 5 M keys (2.5x
  memory) level 0 grew to 73 runs and writers stalled up to 11-22 s,
  because a long compaction elsewhere blocked compactions from level 0.
  In progress: compactions from level 0 always get a slot, and level 0
  merges its own runs while level 1 is busy (E-0069, uncommitted).
- T-002 · 2026-12-17 · Gradual write throttling (storage proposal A4,
  architecture P9; approved). Compaction cannot keep up with ingest at 5 M
  keys, and writers then stop dead instead of slowing down. Plan: the
  engine reports its debt (frozen memtables, level-0 runs, compaction bytes
  owed); a deterministic pacer turns it into a wait per write, the admitted
  rate falling as debt grows and recovering as it shrinks, as RocksDB's
  delayed writes do. Needs spec text first (§4.2's promise that compaction
  "can never fall behind far enough to stall"). Then paced compaction (A7).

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
  3-node Postgres quorum (`pgsync`) and TigerBeetle.

## Later

- T-009 · 2026-12-17 · Relaxed durability (R-STOR-3, Q-26, E-0070): a
  majority in memory or the leader alone, the bound on disk lag, how it is
  chosen. Benchmark it against the others' relaxed modes.
- T-010 · 2026-12-17 · Ledger workload on Zeta, Postgres and TigerBeetle
  alike (ROADMAP stage 3). Needs Zeta transactions and a TigerBeetle client
  crate (a new dependency: needs the owner's approval).
- T-011 · 2026-12-17 · Idempotent writes (P6, Q-21) and server-side
  checked arithmetic (P7): spec drafts first; wire and format changes are
  gated.
- T-012 · 2026-12-17 · Storage-fault recovery in the log (P3) and
  replacement nodes joining as learners (P4). Consensus changes: gated.
- T-013 · 2026-12-17 · Compaction is 63% of a write's CPU (E-0065
  profile): CRC 14%, memmove 11%, read syscalls 10%. Candidates: verify
  each block's CRC once, fewer copies in the merge, larger reads.

## Issues

- T-014 · 2026-12-17 · The memtable's per-entry overhead (128 bytes,
  E-0066) is an estimate; measure real memory against the counted size.
- T-015 · 2026-12-17 · `make_room` runs on the replica thread, so a write
  stall there also stops Raft ticks (A4 moves throttling above the
  engine).
- T-016 · 2026-12-17 · Local commits are not pushed to GitHub; only the
  owner pushes.
