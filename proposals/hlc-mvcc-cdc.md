# Proposal: HLC timestamps, MVCC and CDC (Stage 4)

2026-12-19. Status: the plan Stage 4 follows, except CDC (§6, superseded). Requirements: R-TXN-7
[DECIDED], R-STOR-4, R-CONS-2..4, R-CDC-1..7. Prior notes:
[cockroachdb.md](../research/cockroachdb.md) (closed timestamps), [tikv.md](../research/tikv.md)
(resolved ts), [spanner.md](../research/spanner.md) (safe time), E-0045 and T-018
(the run format already has a `ts` field).

## 1. What each piece is for

| Piece | Needed by | Without it |
|---|---|---|
| HLC commit timestamps | everything below | versions are per-range counters, not comparable across ranges |
| MVCC (versions by timestamp) | consistent scans (R-CONS-2), `as_of`/`bounded` reads (R-CONS-3), CDC bootstrap (R-CDC-5) | a scan sees a mix of states |
| Resolved timestamp per range | follower snapshot reads (R-CONS-4), CDC watermarks (R-CDC-3) | no promise about what has arrived |
| Change log per range | CDC (R-CDC-1..5) | nothing to stream from once the Raft log is compacted |

## 2. HLC [analysis]

- A timestamp is a `u64`: wall-clock milliseconds in the high 48 bits, a
  logical counter in the low 16. One clock per node, shared by its ranges,
  whose physical time is injected (the server reads the system clock, the
  simulator its own), so core crates stay deterministic (R-EXEC-3).
- `now()` returns `max(physical << 16, last + 1)`; `observe(ts)` moves the
  clock up to `ts`. A message whose timestamp is more than
  `MAX_CLOCK_JUMP` (500 ms) ahead of the physical clock is refused and
  logged (R-TXN-7), so one bad clock cannot drag the cluster forward.
- **Messages carry it.** Peer frames carry the sender's HLC; log entries
  carry their leader's timestamp; cross-range steps carry the timestamps
  of the commit protocol.

## 3. Commit timestamps [analysis]

- **Stamped by the leader, fixed at apply.** The leader stamps each log
  entry with `now()` when it proposes it. Applying an entry, every replica
  computes its commit timestamp as `max(stamp, previous commit ts + 1)`, so
  it is the same on every replica and strictly increasing within a range,
  across leader changes, whatever the clocks did. Each replica observes it.
- The range persists its last commit timestamp next to its applied index.
- **Record versions stay as they are** (R-DATA-2): a per-record counter
  that clients condition on. The commit timestamp is a separate
  attribute of each change. Reusing it as the version would tie version
  numbers to clocks and change outcomes already reported at prepare time.
- **Cross-range transactions.** Each part's prepare returns its entry's
  commit timestamp `p_i`, kept in its intent. The transaction commits at
  `T = max(p_i)`: the highest HLC among its participants, as R-TXN-7
  requires. The coordinator and a recovery compute the same `T` from the
  intents. A resolve carries `T`; the participant writes the part's
  versions at `T` and observes it. Keys stay locked from prepare to
  resolve, so no other version of them lands in between.

## 4. Resolved timestamp, from the log alone [analysis]

Every entry applied after another gets a larger commit timestamp, so a
replica that has applied up to commit timestamp `c` knows no later entry
will commit at or below `c`. The only changes that land below the
current commit timestamp are cross-range resolves, at `T ≥ p_i`. So:

```
resolved(range) = min(c, min over unresolved intents of p_i - 1)
```

It is computed from the applied state alone, on any replica, with no
extra protocol: it is the range's closed timestamp (R-CONS-4) and its CDC
watermark (R-CDC-3). An idle range's `c` stops moving, so its leader
proposes an empty entry, stamped with its HLC, once its resolved
timestamp lags the clock by more than a second: at most one small entry
per second per idle range, only while idle.

## 5. MVCC in the engine [analysis]

- Every version carries its commit timestamp: in the memtable next to
  the local sequence number, in runs in the existing `ts` field (entries
  already sort by key, then `ts` descending).
- A read at `ts` sees, per key, the newest version at or below `ts`.
  Current reads, the default, read at `u64::MAX`.
- **Retention.** Flushes and compactions keep every version newer than the
  horizon, `now - SNAPSHOT_RETENTION` (30 s, R-CONS-2's default, a
  constant), plus the newest version at or below it, which is dropped only
  if it is a tombstone at the bottom level.
- A replica reads at `ts` only above its **history floor**: the horizon,
  or the commit timestamp of the snapshot it last installed, which carries
  each key's newest version only. Below it a read fails `SnapshotExpired`.

## 6. CDC [analysis]

> **Superseded (2026-12-19, E-0131):** the owner chose a state feed
> read from a changes index instead of this change log; see
> [cdc.md](cdc.md). Kept for the record.

- **Change log.** Applying a commit writes one event per changed record
  into the range's system keyspace, keyed by (commit timestamp, position),
  in the same engine commit, so it is exactly as durable as the change and
  travels in range snapshots. A cross-range part's events are written at
  its resolve, at `T`, which is above the resolved timestamp (§4).
- **Event:** keyspace, primary key, kind (`put`, `keys_changed`,
  `delete`), the new value, keys and counters, the version, the commit
  timestamp and the transaction id (R-CDC-2). Whether the previous value
  is included stays open (R-CDC-2, Q-17); the format leaves room for it.
- **Subscribe** reads a range's log from a cursor (range, commit
  timestamp, position) and streams it, with a watermark whenever the
  resolved timestamp moves. A multi-range subscription merges ranges and
  emits the minimum of their watermarks. Clients keep cursors (R-CDC-7).
- **Retention.** Background work deletes events older than
  `cdc_retention` (24 h), within its budget (R-LAT-3); an older cursor
  fails `CursorExpired`, and the consumer bootstraps again: a scan at `T`,
  then a subscription from `T` (R-CDC-5).
- **Cost.** The log roughly doubles what each write puts in the engine.
  Whether every keyspace pays it, or only those someone subscribes to, is
  a question for the owner before CDC is built.

## 7. Order of work

1. HLC, commit timestamps in log entries and at apply, timestamps on peer
   frames and cross-range steps.
2. MVCC: versions by timestamp in the memtable and runs, retention in
   flushes and compactions, reads at a timestamp, history floor.
3. Resolved timestamps and idle-range entries; consistent scans and
   `as_of` reads on any replica.
4. CDC: change log, subscribe with cursors and watermarks, retention,
   snapshot-then-stream, the R-VER-7 conformance test.

## What Zeta should take, and not

- Take: CockroachDB's idea of closing timestamps through the log, without
  its side transport until idle ranges cost too much; TiKV's resolved
  timestamp as the minimum over unresolved locks.
- Do not take: a timestamp oracle (TiDB) or commit-wait (Spanner), both
  excluded by R-CONS-7; MVCC history as the change feed, which would keep
  24 hours of versions in the engine.
