# Proposal: Multi-Raft, from one range to many

Date: 2026-12-17. Status: proposal. Steps M1 and M2 are being built
provisionally, under the owner's standing approval for format and
consensus changes. M1 is done (E-0078). M2's storage half is done
(E-0081), taking the proposed answers to questions 1, 2 and 3 (option
b) provisionally, and for question 5 not the proposed range tombstones
but deletions in the installed run. Several groups run on a node under
simulation (E-0082), and the server runs a fixed set of ranges with
clients routing by keyspace (E-0084, R-PART-5): M2 is done, short of its
benchmark. On 2026-12-19 the owner chose option (a) for question 3, with
the meta range assigning placement and a single meta range that never
splits; M3 is built that way (E-0144, R-PART-6). The other questions in
§6 keep their provisional answers.

Zeta today replicates one range: every node holds the whole keyspace in
one Raft group. The spec asks for many ranges, each its own Raft group
(R-PART-1..3, R-REPL-2), sharing one storage engine and one write-ahead
log per node (R-STOR-5). This note proposes how to get there in steps.
Each step can be merged, tested and benchmarked on its own.

Sources: [tikv.md](../research/tikv.md) §1 and §3, [cockroachdb.md](../research/cockroachdb.md),
[raft-implementations.md](../research/raft-implementations.md) §12, and
[raft-rs.md](../research/raft-rs.md) §1 (raft-rs has no multi-group support).
Everything below is **[analysis]** unless a source is named.

## 1. Target

```mermaid
flowchart TD
  subgraph NODE["node"]
    subgraph RTH["replica thread"]
      R1["range 1 [a, f): one RawNode each, own applied index, sessions, versions"]
      R2["range 2 [f, m): one RawNode each, own applied index, sessions, versions"]
      R7["range 7 [m, ∞): one RawNode each, own applied index, sessions, versions"]
    end
    SL["shared Raft log (group id per rec): one fsync for every group in the batch"]
    SE["shared engine: data + range meta (one LSM#59; each range owns a key span)"]
    R1 -->|"entries"| SL
    R2 -->|"entries"| SL
    R7 -->|"entries"| SL
    SL -->|"committed entries, applied unsynced"| SE
  end
```

- A **range** is a key span `[start, end)` of the engine's ordered
  keyspace (`keyspace | index | key`, R-PART-1), a Raft group id, the
  nodes holding replicas, and an epoch bumped by every split or merge.
- A node's replica thread drives every range it holds. One pass collects
  every ready range's entries, writes them to the shared log in one job,
  sends messages, and applies committed entries: group commit across
  ranges, as TiKV's raftstore does ([tikv.md](../research/tikv.md) §1.1).
- Per range, the state machine keeps what the single group keeps today:
  applied index, last version, client sessions, snapshot marker. They
  move from global meta keys to range-local ones.

## 2. Durability with shared storage

This is the hardest part, because today's recovery rests on a single
number: a flushed memtable records the applied index of its last write
(the durable tag), and the log replays from there (E-0034).

With many groups in one engine:
- Each range's writes and its applied index stay in one commit, as today.
  After a crash, each range's durable applied index is read from its own
  meta key, and its log replays from there. A per-engine durable tag is
  no longer needed for recovery; it becomes a check.
- The rule that the state machine is never durable ahead of the log
  (E-0048) becomes: freeze a memtable only when, for every range, what it
  applied is durable in the shared log. With one shared log, a single
  global position decides this: freeze only once the log writer has
  completed every job whose entries were applied.
- A range may compact its log up to the applied index it had at the last
  freeze whose flush completed. The engine reports the flush; the store
  remembers each range's index at freeze time.

## 3. Steps

**M1. A shared, multi-group log.** The log's records carry a group id;
recovery rebuilds a per-group index; a segment is deleted once no group
needs anything in it. Old records (without a group id) read as group 1,
so existing logs stay readable (R-STOR-2). With one group, nothing else
changes. On-disk format: gated, approved in general by the owner.

**M2. Many groups on one node, statically split.** Ranges become a
first-class value with a range-local meta prefix. A store drives several
replicas over the shared log and the shared engine, with the freeze rule
of §2. Ranges are fixed when the cluster is created (a split map given
at bootstrap), replicated on all three nodes, and the server routes each
request to the range holding its key. Requests whose keys span ranges
are refused (cross-range transactions are M5). The simulator runs
several ranges. This step proves the shared-storage design before any
of the moving parts.

M2 splits only at keyspace boundaries, so a range holds whole keyspaces
with all their indexes. Indexes are global (R-PART-1): with a split
inside a keyspace, a record and its index entries can land in different
ranges, and an ordinary write to an indexed keyspace would then need a
cross-range transaction. Splits inside a keyspace wait for M5, or apply
earlier only to keyspaces without secondary indexes. Leaders of
different ranges sit on different nodes (R-PART-3), so even this step
should let write throughput grow with the number of nodes, which W7
across ranges measures.

**M3. The partition map and routing.** A meta range holds the range
descriptors. Clients cache it and route by key (R-WIRE-2). A wrong guess
returns the right range's descriptor. Any node forwards a request it
cannot serve. *As built (E-0144):* range 0 holds a directory of
keyspaces, each placed whole in the range with the fewest, rather than
range descriptors over the key space; clients cache each keyspace's
range. Descriptors come with splits (M4).

**M4. Splits.** A split is a Raft command in the range being split: it
writes the new range's descriptor and meta, and both halves continue on
the same replicas. Splits by size first, then by load (R-PART-2).
Merges come later; TiKV calls them the most intricate part
([tikv.md](../research/tikv.md) §3).

**M5. Cross-range transactions and reads.** Parallel commits (R-TXN-6)
and multi-range strong reads (R-TXN-7). These need HLC timestamps and
MVCC (T-018) first.

**M6. Scale.** Heartbeats coalesced per node pair, idle ranges stop
ticking, and replicas and leaders are rebalanced across nodes (R-PART-2,
R-PART-3, P12).

## 4. What stays the same

- One replica thread per node; the server loop does not change shape.
- raft-rs, one `RawNode` per range, with the same configuration and the
  same lease rules (R-HA-2a), now per range.
- Snapshots (E-0077), per range. Installing one range's snapshot into a
  shared engine replaces only that span: until range tombstones exist
  (E-0045), by deleting the span's keys as the snapshot's runs go in.

## 5. Risks

- **The shared engine couples ranges.** One range's compaction debt
  paces every range's writes (R-LAT-4), and one hot range can fill the
  shared memtable. TiKV moved to an engine per range to escape this
  (RFC 0093, [tikv.md](../research/tikv.md) §1.2). R-STOR-5 rules that out for now;
  M2's benchmark should show whether it matters.
- **Applied ahead of the log** (E-0048) across many groups may delay
  freezes: every range has to be behind the log writer at once.
- **Ranges per node.** Thousands of ranges each holding a `RawNode` and
  ticking cost memory and CPU before M6 makes idle ones quiet.

## 6. Questions for the owner

1. **Sessions across ranges** (R-API-6). A client's writes now land in
   several ranges. Proposed: sessions are per range; a client registers
   its session with each range on its first write there, and the
   remembered reply lives in the range that applied the write. The other
   option, one global session table, would need a cross-range write for
   every request.
2. **Versions** (R-DATA-2). Proposed: a counter per range until HLC
   timestamps replace versions (R-TXN-7). Versions stay unique per
   record and increasing, as the spec asks, but are no longer comparable
   across ranges.
3. **The catalog.** Keyspace and index definitions are needed by every
   range, and every replica of a range must apply a write against the
   same definitions. Proposing a schema change to every range on its own
   does not work: two concurrent changes can be ordered differently in
   different groups, and keyspace ids would diverge. Two options:
   - (a) The catalog lives in the meta range, which assigns ids. A change
     committed there is then proposed into every other range as a
     catalog update carrying the full definition, applied in each
     range's log order. A write to a keyspace a range has not yet heard
     of fails as retryable.
   - (b) For M2 only: each keyspace lives wholly in one range, chosen by
     a hash of its name over a fixed range count, with ids from a block
     per range, so each range keeps the definitions of its own
     keyspaces. Simple and consistent, but one table cannot spread over
     several ranges, so single-table workloads do not scale.

   Proposed: (b) for M2, (a) from M3. **Decided** by the owner on
   2026-12-19: (a), with the meta range placing each new keyspace in the
   range with the fewest, and one meta range (E-0144).
4. **R-STOR-5 versus an engine per range.** Keep the shared engine
   (proposed), and revisit only with M2's measurements.
5. **Installing one range's snapshot** into a shared engine must replace
   only that range's keys, atomically across a crash. Without range
   tombstones (E-0045) it needs either a delete of every old key in the
   span, with a marker so recovery can tell a half-done install, or
   range tombstones first. Proposed: range tombstones first, as part of
   M2.
