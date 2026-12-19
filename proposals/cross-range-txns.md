# Proposal: cross-range transactions (M5)

2026-12-18 · Status: approved by the owner, with the HLC and MVCC moved to
Stage 4 (E-0117). Implements R-TXN-6 and R-TXN-9. Draws on [cockroachdb.md](../research/cockroachdb.md) (parallel commits)
and [tikv.md](../research/tikv.md) (Percolator, async commit).

## 1. Where we are

- A keyspace lives wholly in one of a fixed number of ranges (R-PART-5).
  A transaction whose keys span ranges is refused as `InvalidArgument`.
- Within a range a transaction is one log entry: conditions checked
  against the pre-state, then ops in order (R-TXN-8, E-0073).
- The engine keeps versions only in the memtable, by a node-local
  sequence number. Runs keep the newest version, with `ts` always 0
  (T-018). There is no HLC.

The order of M3 (meta range), M4 (splits) and M5 in
[multi-raft.md](multi-raft.md) need not hold:
transactions across keyspaces in different fixed ranges exist today and
need M5 alone. M5 keeps working unchanged once ranges split, since it
deals in ranges, not keyspaces.

## 2. Steps

The first version needs no timestamps (E-0117). Within a range the Raft
log orders everything; across ranges, locks held until the outcome
(strict two-phase locking) give serializability and real-time order. The
HLC and MVCC come in Stage 4, with consistent scans, follower reads and
CDC, which need a timestamp comparable across ranges.

1. **Cross-range commit** (§3), replacing the `InvalidArgument` refusal.
2. **Multi-range strong reads** by validation (R-TXN-9).
3. **Conformance.** The simulator runs cross-range transfers with
   coordinator crashes and partitions, checked for strict
   serializability.
4. **Later (T-058):** compare against a single Raft group for the whole
   keyspace, with none of this, to show that multi-range pays for itself.

## 3. The commit protocol

```mermaid
sequenceDiagram
  participant CL as client
  participant CO as coordinator (any node)
  participant A as range A leaseholder (the anchor)
  participant B as range B leaseholder
  CL->>CO: txn
  CO->>A: prepare(txn, its keys, participants), in parallel
  CO->>B: prepare(txn, its keys, participants), in parallel
  Note over A: record STAGING + intents, one log entry
  Note over B: intents, one log entry
  A-->>CO: ok/abort, each, once durable
  B-->>CO: ok/abort, each, once durable
  CO-->>CL: acknowledged: one consensus round
  Note over CO,B: async, on a budget (R-LAT-3)
  CO->>A: resolve(txn, commit #124#59; abort) to every participant
  CO->>B: resolve(txn, commit #124#59; abort) to every participant
  Note over A: the anchor marks the record COMMITTED or ABORTED
```

- **Prepare.** Each participant checks its share of the conditions
  against its latest state and, if they hold, lays an **intent** on every
  key the transaction reads or writes on that range. An intent holds the
  operations. Prepare is all or nothing per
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
  which.
- **Resolve.** It applies the intents' operations, or removes them. It runs as background work, on a budget. Nothing
  waits on it except readers and writers that meet an intent.
- **Meeting an intent.**
  - A **reader** waits for it to resolve, asking the anchor for the
    outcome; if the record is still `STAGING` and the coordinator is
    gone, it runs recovery.
  - A **writer** or a **prepare** waits. Deadlock is avoided by
    **wait-die**, ordered by the transaction's first attempt: an older
    transaction waits for a younger one's intent, and a younger one
    meeting an older one's intent aborts with a retryable conflict, and
    the coordinator retries it keeping its age, so it eventually becomes
    the oldest.
- **Recovery** (the coordinator died, or was slow). Whoever needs the
  outcome asks every participant listed in the record whether it
  prepared. A participant that has not prepared records a **refusal** for
  the transaction, through its log, so a late prepare can never succeed.
  Every participant prepared with no failure → committed; otherwise
  aborted. The anchor records the result. A participant's prepare and a
  refusal are ordered by its log, so exactly one wins.

Locks last only while the protocol runs (R-TXN-2), and intents are on
the read set too: without a lock, another transaction could write a key
this one checked, between the check and the commit.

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

## 5. Choices this proposal makes (in the spec as [PROPOSED])

- Prepare locks every key the transaction reads or writes on that range.
- Wait-die by age resolves conflicts between transactions.
- The anchor is the range of the first key. The record is keyed by
  session and sequence number.
- A participant's refusal, through its log, is what makes recovery safe.
- Multi-range strong reads validate by reading versions twice.

## 6. Gated changes

Format and protocol changes are approved in advance until the first
release. The owner approved the replication changes: the prepare,
resolve and refusal records, and the messages between nodes that carry
them.
