# Proposal: cross-range transactions (M5)

2026-12-18 · Status: proposal, awaiting the owner's approval of the
human-gated parts (§6). Implements R-TXN-6 and R-TXN-7 [DECIDED], and
R-STOR-4. Draws on [cockroachdb.md](cockroachdb.md) (parallel commits)
and [tikv.md](tikv.md) (Percolator, async commit).

## 1. Where we are

- A keyspace lives wholly in one of a fixed number of ranges (R-PART-5).
  A transaction whose keys span ranges is refused as `InvalidArgument`.
- Within a range a transaction is one log entry: conditions checked
  against the pre-state, then ops in order (R-TXN-8, E-0073).
- The engine keeps versions only in the memtable, by a node-local
  sequence number. Runs keep the newest version, with `ts` always 0
  (T-018). There is no HLC.

The order of M3 (meta range), M4 (splits) and M5 in
[proposal-multi-raft.md](proposal-multi-raft.md) need not hold:
transactions across keyspaces in different fixed ranges exist today and
need M5 alone. M5 keeps working unchanged once ranges split, since it
deals in ranges, not keyspaces.

## 2. Steps

Each step lands on its own, with its tests, and keeps every existing
guarantee.

1. **HLC.** One hybrid logical clock per node, read through the injected
   clock (R-EXEC-3). Every message between nodes carries the sender's
   HLC, and receiving one advances the local clock (R-TXN-7). A clock
   jump beyond `max_clock_jump` (500 ms) is logged and capped, not
   followed.
2. **Commit timestamps.** The leaseholder stamps each write and
   single-range transaction with its HLC when it proposes the entry, and
   the timestamp travels in the log entry, so every replica applies the
   same one. A replica's HLC advances to every timestamp it applies.
3. **MVCC in the engine (T-018).** Versions are keyed by commit
   timestamp instead of the local sequence number. Flushes and merges keep
   every version newer than the retention horizon (`snapshot_retention`,
   30 s) plus the newest older one. Reads take a timestamp; a strong read
   uses the leaseholder's HLC (R-TXN-7). This step also gives R-CONS-2
   snapshot scans their timestamp.
4. **Cross-range commit** (§3), replacing the `InvalidArgument` refusal.
5. **Multi-range strong reads**: the two-round protocol of R-TXN-7.
6. **Conformance.** The simulator runs cross-range transfers with
   coordinator crashes, partitions and clock jumps. Its checker accepts
   exactly the R-CONS-7 anomaly (R-VER).

## 3. The commit protocol

```
 client ──► coordinator (any node)
              │  prepare(txn, its keys, participants), in parallel
              ├──────────────► range A leaseholder (the anchor):
              │                 record STAGING + intents, one log entry
              ├──────────────► range B leaseholder: intents, one log entry
              │◄── ok/abort + HLC ── each, once durable
              │  commit ts = max HLC of the participants
 client ◄─────┘  acknowledged: one consensus round
              │  async, on a budget (R-LAT-3):
              └──► resolve(txn, commit ts | abort) to every participant;
                   the anchor marks the record COMMITTED or ABORTED
```

- **Prepare.** Each participant checks its share of the conditions
  against its latest state and, if they hold, lays an **intent** on every
  key the transaction reads or writes on that range. An intent holds the
  operations and the participant's HLC. Prepare is all or nothing per
  range: either every intent is laid, or none and the reply says why.
- **Anchor and record.** The range of the transaction's first key holds
  the **transaction record**, written as `STAGING` in the same log entry
  as that range's intents. It lists the participants. The record's key
  is the transaction's session id and sequence number (R-API-6), so a
  client retry finds the outcome.
- **Outcome.** The transaction **committed** once every participant has
  durably prepared, with no condition failed. It **aborted** if any
  participant refused (a condition failed: an abort is a result,
  R-TXN-8). The coordinator acknowledges the client as soon as it knows
  which. The commit timestamp is the highest HLC the participants
  returned. Each participant advances its HLC to it on resolve.
- **Resolve.** It turns intents into versions at the commit timestamp,
  or removes them. It runs as background work, on a budget. Nothing
  waits on it except readers and writers that meet an intent.
- **Meeting an intent.**
  - A **reader** resolves it first, as R-TXN-7 requires. It asks the
    anchor for the outcome; if the record is still `STAGING`, it runs
    recovery.
  - A **writer** or a **prepare** waits. Deadlock is avoided by
    **wait-die**, ordered by the transaction's first HLC: an older
    transaction waits for a younger one's intent, and a younger one
    meeting an older one's intent aborts with a retryable conflict, and
    the coordinator retries it with its original timestamp, so it
    eventually becomes the oldest.
- **Recovery** (the coordinator died, or was slow). Whoever needs the
  outcome asks every participant listed in the record whether it
  prepared. A participant that has not prepared records a **refusal** for
  the transaction, through its log, so a late prepare can never succeed.
  Every participant prepared with no failure → committed; otherwise
  aborted. The anchor records the result. A participant's prepare and a
  refusal are ordered by its log, so exactly one wins.

Locks last only while the protocol runs (R-TXN-2), and intents are on
the read set too. The read set must be locked because a transaction's
reads take effect at its commit timestamp, which can be above the HLC at
which a participant checked them: without a lock, another transaction
could write a read key in between.

A transaction confined to one range keeps today's path: one log entry,
no intents, no record.

## 4. What this costs

- **Latency:** one consensus round on the fast path, in parallel across
  ranges, plus one network hop from the coordinator (R-TXN-3).
- **Background work:** one resolve entry per participant, batched with
  other writes.
- **Contention:** a key locked by a cross-range transaction blocks
  writers for one consensus round. Single-range transactions, the common
  case, add no locks.

## 5. Choices this proposal makes (for the spec, as [PROPOSED])

- Prepare locks every key the transaction reads or writes on that range.
- Wait-die by first HLC resolves conflicts between transactions.
- The anchor is the range of the first key. The record is keyed by
  session and sequence number.
- A participant's refusal, through its log, is what makes recovery safe.

None of them touches an [OPEN] item. The interactive transactions of
R-TXN-5 and the opt-in commit wait under R-TXN-7 stay [OPEN] and out of
scope.

## 6. Human-gated changes it needs

| Change | Step | Kind |
|---|---|---|
| Peer messages carry an HLC | 1 | wire protocol |
| Log entries carry a commit timestamp | 2 | on-disk format, replication |
| Runs keep versions by timestamp; retention horizon | 3 | on-disk format |
| Prepare, resolve, recover messages between nodes | 4 | wire protocol |
| Intent, record and refusal records in the log and engine | 4 | on-disk format, replication |
| A client error for a retryable conflict | 4 | wire protocol |

No new configuration knob: `snapshot_retention` and `max_clock_jump` are
constants until a measurement asks otherwise. Each step lands in its own
commit, for review, once approved.
