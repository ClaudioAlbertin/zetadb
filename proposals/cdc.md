# Proposal: CDC as a state feed from a changes index

2026-12-19. Status: chosen and approved by the owner (option 1 below), to be
built in Stage 4. Replaces the per-range change log of
[hlc-mvcc-cdc.md](hlc-mvcc-cdc.md) §6. Spec:
R-CDC-1..7, R-VER-7. Decision record: E-0131.

## 1. What CDC is for

The owner's definition: CDC lets a consumer **hold the same state as the
database**, starting from the current state and following it with
incremental changes. It need not deliver every intermediate version of
a record. A consumer that wants every discrete event keeps up with the
feed, or reads it through an adapter that stores events elsewhere
(Kafka, NATS), outside the core (R-CDC-7).

This removes the main cost of the earlier plan. A change log has to
keep every change for the whole retention window, because the server
keeps no subscriptions (R-CDC-7) and cannot know who will come back;
its size follows the write rate, not the data [analysis]. At 10,000
writes/s of 200-byte records that is about 170 GB per replica for 24 h,
while one hot counter updated 1,000 times a second keeps 86 million
events for one record.

## 2. Options considered [analysis]

| | How it finds changes | Write cost | Read cost per poll | Verdict |
|---|---|---|---|---|
| **1. Changes index** | One entry per record, keyed by its latest commit timestamp, moved on each write | one small index entry per write, and removing the old one | what changed since the cursor | **Chosen** |
| 2. Scan with timestamp metadata | Scan the keyspace, skipping blocks whose newest version predates the cursor | none | grows with the data: compaction mixes old and new keys, so a block with one recent key cannot be skipped | Fine for rare bulk syncs, poor for frequent or many subscribers |
| 3. Compacted change log | Full events, compacted to the latest per key past a short window | a full event per write | what changed | Option 1 plus a short tail of full events; an upgrade if discrete events are wanted later |
| 4. Hash-tree sync | Compare hashes over key ranges, fetch what differs | maintaining hashes | what differs | For repairing drifted replicas, not streaming |
| 5. Learner replica | The consumer runs a non-voting Raft replica | none | as a follower | Replicates Zeta to Zeta; belongs with standby regions (Q-24) |

Prior art, from memory **[unverified]**: CouchDB's changes feed reads
a by-sequence index holding each document once, at its latest revision
(option 1). Kafka's compacted topics keep the latest record per key
(option 3). Dynamo and Cassandra repair replicas with Merkle trees
(option 4). Kubernetes clients list, then watch, and list again when
their position has expired, which is the bootstrap-then-stream shape
used here.

## 3. Design [analysis]

### Changes index

Each range keeps, in its system keyspace, one entry per record of each
keyspace:

```
changes:  sys · CHANGES · ks(u32) · commit_ts(u64 BE) · pk  ->  kind
deleted:  sys · DELETED · ks(u32) · pk                      ->  commit_ts
```

- A write of a record (put, delete, add, key changes, a transaction's
  or a cross-range part's writes) removes the record's entry at its
  previous commit timestamp and adds one at the commit's, in the same
  engine commit, exactly like a secondary index entry. The previous
  timestamp is the stored record's (the engine keeps it with the
  version), or the delete marker's.
- A delete leaves a **marker**: an entry of kind `deleted` in `changes`,
  and its timestamp under the key in `deleted`, so that a later write
  of the key finds and removes it.
- Keyed by keyspace first, so a subscription to one keyspace scans only
  its own entries. A keyspace lives wholly in one range (R-PART-5).
- A cross-range part's entries are written at its resolve, at the
  transaction's commit timestamp, which is above any resolved timestamp
  served before (R-TXN-10).

Cost per write: about one more secondary index (two small keys
touched, no value copied); per delete, two more. Storage: one entry per
live record, plus markers within retention. Cheap enough to be **on by
default**. The owner asked that it can be switched off for the cluster
and per keyspace: `create_keyspace` takes an optional flag, and the
cluster's default applies when it is unset (E-0132).

### Reading the feed

A subscription to a range, from cursor timestamp `c`:

1. `W` = the range's resolved timestamp (R-TXN-10), or one the caller
   names at or below it *(added by E-0140)*; `Db::at(W)` gives a
   view that no later commit changes (E-0127).
2. Scan the chosen keyspaces' entries with `c < commit_ts ≤ W`, in
   timestamp order, read each live record at `W`, and emit it; emit a
   marker as a delete.
3. Emit the **watermark** `W`, whose cursor is `W`.

Why the consumer is exact at each watermark: its state at `c`, plus
every record whose latest change lies in `(c, W]` with its value at
`W`, is the database at `W`. A record changed again after `W` keeps, in
the view at `W`, its entry at or below `W`, so a round never misses
it. Pages of one round share `W`, as scan pages do (R-CONS-2), so a
cursor inside a round is (`W`, position).

- **Bootstrap** is a subscription from the beginning (`c` = 0): every
  live record once, markers skipped. No separate snapshot scan.
- **`from: now`** starts at the current resolved timestamp, with no
  records.
- **Followers** serve feeds: they resolve timestamps on their own,
  idle ranges included (E-0130).
- **Several ranges:** the client library merges ranges and reports the
  lowest of their watermarks. *(Superseded by E-0140: not exact, as a range ahead
  holds a later state; the rounds of all ranges end at one timestamp
  instead.)*

### Retention

Live records need none: their entries stay as long as they do. Only
markers expire: background work removes markers older than
`cdc_retention` (24 h, tbd), within its budget (R-LAT-3), and records
how far it has removed. A cursor below that fails with
`CursorExpired`, and the consumer bootstraps again from the
beginning, which costs one pass over the data.

## 4. What it gives up

- **Intermediate versions.** A record changed several times between
  two rounds is delivered once, at its latest state.
- **Transaction grouping.** Events carry no transaction id: a record
  changed again later moves away from its transaction's other records.
  Watermarks still give transactionally consistent cuts.
- **Previous values** (Q-17): a coalesced feed has none.
- **History during long rounds.** A round reads at one `W` until it
  ends, so a bootstrap of a large keyspace needs history at `W` for its
  whole duration, which is longer than the 30 s window kept today
  (T-062). The lease-based retention sketched in T-062 serves both
  scan cursors and feed rounds.

## What Zeta should take, and not

- Take: the changes index, always on, as the core feed; bootstrap as a
  subscription from the beginning; markers as the only retained data.
- Take later, if wanted: a short window of full events (option 3) for
  consumers that need discrete events while they keep up.
- Do not take: a full change log with a day of retention in the engine;
  pushing to external brokers from the core (it needs durable
  delivery tracking and couples writes to the broker's availability);
  hash-tree sync for streaming.
