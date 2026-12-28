# Durability modes: majority in memory, the leader alone (ephemeral deferred)

Date: 2026-12-21. The modes are the values of one setting, `ack` (what a
write waits for): `disk`, `memory` and `leader` (E-0187; first drafted
as `durable`, `replicated` and `async`). Later the same day, `memory`
moved from the page cache to process memory after benchmarks, and its
recovery fallback was kept with a weaker promise (E-0189); the page
cache reasoning below is the original case. Answers Q-26 (relaxed durability, R-STOR-3) and part
of Q-24 (replicas in other regions). Research:
[durability-modes.md](../research/durability-modes.md).

## Summary

Zeta acknowledges a write once it is fsynced on a majority of replicas
(R-STOR-3, R-HA-1). That is the right default for ledgers, and a cost
other systems let their users opt out of: Postgres is often run with
asynchronous standbys, MongoDB with writes acknowledged by the primary
alone, Kafka relying on replication rather than fsync, and Redpanda's
write caching and MongoDB with `writeConcernMajorityJournalDefault`
off acknowledge a write once a majority holds it in memory, which is
`memory` below (research note, sections 2-3). This proposal
adds three opt-in modes, each a distinct trade:

| Mode | A write is acknowledged once | Loses acknowledged writes when | Gains |
|---|---|---|---|
| `disk` (default) | fsynced on a majority | never (RPO 0) | |
| `memory` | in the page cache of a majority; fsynced within a bound | a majority of machines lose power or their kernel within the bound | the fsync leaves the commit path |
| `leader` | applied by the leader, which holds its lease | the leader fails before a majority has the write | the round trip to a majority leaves the commit path |
| `ephemeral` (deferred; a kind of cluster) | in the memory of a majority; nothing ever written to disk | a majority restarts; a cluster restart empties it | no disk writes at all: a replicated cache |

The recommendation, in order of work: measure with cheap stand-ins,
build `memory` first (small, and it changes no semantics but the
loss window), then `leader`, which changes the most. The owner has
deferred `ephemeral`: it may come later, and then without writing even the
Raft log to disk.

## Where the time goes today **[analysis]**

A write's commit path (ARCHITECTURE §3.3):

```mermaid
sequenceDiagram
  participant L as leader
  participant D as leader's disk
  participant F as followers
  participant FD as followers' disks
  L->>D: append (not awaited)
  L->>F: append entries
  F->>FD: write + fsync
  FD-->>F: durable
  F-->>L: acknowledge
  Note over L: two copies durable: committed, applied, answered
```

Only one fsync is waited for: the second-fastest replica's log fsync.
The engine's fsyncs (flushes, manifests, checkpoints) are already in the
background and paced (R-LAT-3, R-LAT-4). So a commit costs about one
network round trip to the nearest follower plus one fsync.

How much each mode saves depends on which of the two dominates:

| Deployment | Round trip | fsync | `memory` saves | `leader` saves |
|---|---|---|---|---|
| Zones in one region, cloud block storage | 0.3-1 ms | 0.5-2 ms **[unverified]** | about half the latency | most of it |
| Zones in one region, NVMe with power-loss protection | 0.3-1 ms | 20-50 µs **[unverified]** | little | most of it |
| Regions | 10-80 ms | any | little | nearly all of it |
| The benchmark host (OrbStack) | about 0.1 ms | 0.7-3.5 ms (measured, E-0048) | most of it | most of it |

None of the modes raises what the disks can absorb in the long run.
They change latency below saturation, absorb bursts, and, where fsyncs
are few and large, flush more bytes per fsync. The four setups
(R-PERF-5) show the gain: with a fixed number of requests out, a lower
latency is also a higher throughput. **[analysis]**

## Mode 1: `memory` (majority in memory)

**What changes.** A follower acknowledges an append once its log writer
has written the entry to the file (the page cache), before the fsync. A
second thread fsyncs the log continuously, so the disk lags by about one
fsync. The leader counts its own copy the same way.

**Why the page cache and not the process.** (Superseded by E-0189: at
256 clients, acknowledging from process memory was up to 1.5-2× faster
on write-heavy workloads, and the owner chose it.) The difference in latency is
one copy into the kernel, microseconds. The difference in what survives
is large: a process that crashes, is OOM-killed or restarted by a
deploy loses nothing the kernel holds. Those are the failures that hit
every replica at once: replicas apply the same entries deterministically
with assertions on (R-IMPL-3), so a bug that crashes on an entry crashes
all of them within milliseconds. Losing data then needs a majority of
machines to lose power or their kernel within the bound. **[analysis]**

**What must still be fsynced before it is acknowledged.**
- Raft's hard state, when its term or vote changes. A node that forgets
  a vote can vote twice in a term and elect two leaders: that corrupts,
  it does not just lose the last milliseconds. Elections are rare, so
  this costs nothing in steady state.
- Membership changes and snapshots, which are synced at once already.
- The engine's checkpoints may only cover the log as far as it is
  fsynced, as today (the freeze rule): the index Raft is told is
  persisted runs ahead, the index the engine may freeze to does not.

**Amnesia.** A follower whose machine lost power comes back without
entries it acknowledged. Raft assumes that never happens, and raft-rs
ignores a rejection at or below what it believes the follower holds, so
the leader would never resend them. The leader must instead reset its
view of that follower (probe from the follower's hint) when a follower
rejects below its match index, which only `memory` and `ephemeral`
allow. If the leader is still up, nothing is lost. **[analysis]**

Building it (E-0185) showed three more needs. A leader with no new
entries sends only heartbeats, so the follower must say where its log
matches. A heartbeat's commit index must not commit entries that power
loss uncovered, which may belong to another term. And a rebooted node
must not vote or campaign until the leader's appends have confirmed its
log, or it can help elect a node that never had a committed write.

**The bound and pacing.** The log writer may run at most a fixed amount
ahead of the fsync (for example 64 MiB or 1024 jobs); beyond it the
writer waits, which blocks the replica thread as a full writer queue
does today. R-STOR-3 asks for a stated loss window: it is "the writes
of the last fsync, at most the bound", and the lag is reported as a
metric. **[analysis]**

**What a crash loses.** One machine, any number of processes: nothing.
A majority of machines within one fsync of each other: the writes of
that fsync.

## Mode 2: `leader` (the leader alone)

**What changes.** The leader answers a write once it has applied it,
before a majority has it; replication continues in the background. This
is the only mode that makes writes across regions fast.

**What keeps the cluster correct.** Raft itself is unchanged: committed
entries are never lost and replicas never diverge. What a failover can
drop is the tail the old leader acknowledged. Four rules keep anything
from observing that tail as if it were real:

1. **Reads see only committed state.** Other clients, CDC and
   follower reads never see an acknowledged write before a majority
   holds it. A client reading its own write waits for it to commit.
   Otherwise a reader can act on a value that later never existed.
2. **Versions are never reused.** A record's version is a per-record
   counter (R-DATA-2). After a lost write, the next leader would hand out
   the same version for a different write, and a client still holding
   the old one would pass a `version == v` check against the wrong
   record. Versions must carry the term, or be the commit timestamp.
3. **Transactions across ranges wait for a majority** for their prepare
   and commit records; only single-range writes are acknowledged early.
   Otherwise the coordinator can commit a transaction a participant lost.
4. **A leader acknowledges only under its lease, and its backlog is
   bounded.** A leader cut off from the rest stops within one lease, so
   two leaders never both take writes: no split brain. The lease relies
   on the clock-drift bound, still open in the spec, which this mode
   would make mandatory.

**Results before commit.** Zeta's entries hold operations, and their
results (versions, condition failures) come from applying them in log
order. The leader knows that order, but its engine applies only
committed entries. `leader` needs the leader to apply its own entries
when it appends them and keep them invisible until they commit, then
undo them if a new leader truncates them. That is the largest piece of
work here. **[analysis]**

**What a crash loses.** The leader's machine or region: the writes it
acknowledged that no follower had, bounded by the backlog. Anything
else: nothing.

**A stand-in without the work.** One voter and two learners is
asynchronous replication with Raft semantics today: the leader commits
alone and learners follow. It has no automatic failover (a learner
cannot be elected, and one voter cannot change membership after it
fails), much as an asynchronous Postgres standby needs promoting. It is
the right shape for measuring the gain, and possibly a mode in its own
right for standby regions (Q-24).

## Mode 3: `ephemeral` (a replicated cache), deferred

Deferred by the owner; recorded here for when it returns. It is a kind
of cluster, not a keyspace mode: an entirely ephemeral cluster that
writes nothing to disk, not even the Raft log or its vote. Entries and
data live in memory only. A restarted node comes back as a new member
with a new identity, so it can never vote twice in a term, and copies
its ranges from the others. A majority restarting loses the data; a
cluster restart empties it.

A cache also needs to stay within memory: eviction, or record expiry
(TTL, on the roadmap) as the only bound. Without one, `ephemeral` is a
database that loses data, not a cache. **[analysis]**

## How a mode is chosen

A keyspace is the natural unit: an application keeps its ledger durable
and its sessions or cache relaxed. A range, though, holds several
keyspaces, and a Raft group can only have one mode, so keyspaces of
different modes must never share a range. Recommended:

- The mode is part of a keyspace's definition (`create_keyspace`), not
  a server setting, so a cluster still needs no configuration
  (R-K8S-4) and the default stays `disk`.
- A range takes the mode of its keyspaces; placement keeps keyspaces of
  different modes apart.
- A transaction across keyspaces of different modes is as durable as its
  weakest participant, and says so.
- For the first cut and the measurements, a server flag that sets the
  mode for the whole cluster, to be replaced by the keyspace attribute.

## Measuring before building

Two stand-ins give the numbers without the modes:

| Mode | Stand-in |
|---|---|
| `memory` | Zeta's data and log directories on tmpfs: writes reach memory and fsyncs return at once. An upper bound, since `memory` still fsyncs in the background |
| `leader` | one voter and two learners: the leader commits alone, learners replicate behind it |

Run W1-W8 on three nodes, default against each, then build the modes
that earn it and measure them for real.

As run: the tmpfs stand-in filled its 3 GiB in-memory disk partway
through the workloads, and `memory` turned out cheap to build, so
it is measured for real (`zeta3mem`, E-0185) instead. One node
(`zeta1`) remains the bound for `leader`.

## Questions for the owner

1. The four modes and their names. Settled: `ack` with `disk`,
   `memory` and `leader`, and `ephemeral` deferred (E-0187).
2. The mode as a keyspace attribute, with a server flag for the first
   cut.
3. `memory`'s bound: as small as the fsync allows (no timer), or a
   stated time bound such as 10 ms.
4. `leader`: versions carrying the term (a format change) or replaced by
   commit timestamps; and settling the clock-drift bound.
5. `ephemeral`, when it returns: eviction, or TTL as its only bound.
6. Whether one voter with learners should also be a supported way to run
   a standby region (Q-24).

These change replication (when acknowledgements are sent, how a leader
treats a follower that forgot entries) and add a setting, so each mode
goes in commits of its own for review.
