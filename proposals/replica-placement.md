# Proposal: more nodes than replicas

Date: 2026-12-24. Status: approved by the owner on 2026-12-24 with the
answers of §6, after two changes of theirs: a meta range that never holds
keyspaces, and 12 ranges by default. Being built, stage by stage (§5).

Today every node holds a replica of every range, so a cluster of five
keeps five copies and adding nodes adds copies, not capacity (T-056). The
owner asked for a replication factor that can be set, for example 3 in a
cluster of 5 or 100 nodes. This note proposes how.

Everything below is **[analysis]** unless a source is named. It builds on
[multi-raft.md](multi-raft.md), [tikv.md](../research/tikv.md) §1,
[cockroachdb.md](../research/cockroachdb.md) §5 and
[scylladb.md](../research/scylladb.md) §1.

## 1. What it gives, and what it does not

- Each range has as many replicas as the factor says, 3 by default, or
  one per node in a smaller cluster. Replicas and leaders spread evenly
  over all nodes.
- A cluster no larger than its factor keeps a replica of every range on
  every node, as now.
- **One keyspace still lives in one range** (R-PART-5), so one large table
  stays on three nodes however many there are. Adding nodes helps a
  cluster of many keyspaces. Spreading one table needs ranges that split
  (R-PART-2, step M4 of multi-raft.md), which is separate work and needs
  this first.

## 2. Design

### 2.1 The meta range decides, each range's leader carries it out

```mermaid
flowchart LR
  subgraph META["meta range (range 0), a copy on every node"]
    F["replication factor"]
    N["table of nodes: removed, zone"]
    P["placement: range → replica ids"]
  end
  ML["meta range's leader"] -->|"next moves"| P
  P -->|"read from the local copy"| RL["each range's leader"]
  RL -->|"add learner, promote, remove"| G["the range's Raft group"]
  RL -->|"done"| ML
```

- **The meta range is on every node**, but not every copy votes:

  | Nodes in the cluster | Voting copies |
  |---|---|
  | 1 | 1 |
  | 2 | 2 |
  | 3 or 4 | 3 |
  | 5 or more | 5, or the factor if that is higher |

  The other nodes hold a learner, a copy that does not vote. The number
  follows as nodes join and leave. Four nodes have three voters, since a
  fourth would not let the cluster lose any more nodes. Every node then
  still finds keyspaces, removed nodes and placement in its own copy, as
  the code does now. Up to five, because without a majority of them no
  schema change, removal or repair works in the whole cluster. CockroachDB keeps five of its system ranges
  for the same reason
  ([docs](https://cockroachlabs.com/docs/v22.1/configure-replication-zones)).
- **It never holds keyspaces**, or their data would be copied to every
  node. It comes on top of the ranges that `--ranges` asks for, so a
  cluster of one range has that range and the meta range. Today range 0
  does both jobs, which spares a one-range cluster a second Raft group and
  a step on schema changes (E-0144). Keeping them apart always is one rule
  instead of two, and the factor then works with any number of ranges.
- **Placement is a table in the meta range**: for each range its replicas,
  the preferred leader first, and those on their way out. Its leader works
  out the next move and logs the result, not the rule, so replicas never
  have to compute alike.
- **Each range's leader moves its members** towards the table, one change
  at a time (R-REPL-4), then reports the move done. This needs a new
  planner: today's only replaces a replica by another on the same node, and
  takes a removed node's replicas out before it adds any.

### 2.2 Where replicas go

In this order: never two on one node; on different zones while there are
enough zones, otherwise as evenly over zones as possible (R-HA-1); on the
nodes with the fewest replicas; moving as few as possible. A node that
reports no zone counts as a zone of its own. Leaders are balanced the same
way, through the preferred leader.

Founding nodes do not know each other's zones, and must all choose the same
voters, so the first placement goes by slot number alone: range r on slots
r, r+1, r+2 and so on, round the cluster. Before founding, they compare the
full list of slots, the factor and the range count, and found only if all
agree: two different ideas of a range's voters could elect two leaders. The
meta range's leader corrects the placement for zones afterwards, while there
is little data to move. Until then a range can have two replicas in one
zone, an exception to R-HA-1 in a cluster's first moments.

### 2.3 Moving a replica

1. The table names a new replica, and marks the old one as leaving.
2. The new one joins as a learner and fetches a snapshot.
3. Once it has nearly caught up it becomes a voter.
4. The old one is removed. A leader hands over first.
5. Once a majority of the remaining voters has applied the removal, the
   range's leader reports it, and the table drops the old replica.
6. The old replica's node sees that, and deletes the data.

- **A quorum is never given up**: the copy is added before the old one
  goes, and a voter is removed only while a live majority stays.
- **A replica id is never used twice in a range** (R-REPL-4). A placed
  replica's id is the log index of the table entry that placed it. So a
  replica that lost or deleted its data, and with it its votes, can never
  vote again. Three rules keep this true:
  - An entry names the incarnation of the node it was made for. A node that
    lost its disk comes back with another one, so it does not take up its
    old entries: it gets new ones.
  - A node records durably the highest id it deleted in each range, and
    never opens that one or an older one, even if a crash takes its copy of
    the table back in time.
  - Each membership change records the table version it follows, and a
    leader with an older copy of the table proposes nothing.
- **When data may be deleted.** Only when the node's copy of the table is
  newer than the entry that placed the replica, and no longer names it.
  Step 5 makes sure that the others can do without it. A crash halfway
  finishes at the next start.
- **A new replica that goes silent** before the move is done is taken out,
  and another node is chosen. The old one stays until a new one votes.
- **Bounded.** A node receives one replica and sends one at a time, and
  snapshots keep their rate limit (R-LAT-3). Rebuilding missing replicas
  goes before balancing.

### 2.4 Nodes that come, go and fail

| Event | What happens |
|---|---|
| Node added | It gets a copy of the meta range, then takes replicas over from the fullest nodes. |
| Node down | Nothing moves: its ranges run on the replicas left, as decided (R-HA-5). |
| `zeta nodes remove 4` | Its replicas are rebuilt on other nodes, then taken out. If it is still up, it serves until the last has moved, across restarts too; `zeta nodes` shows how many are left. Admitting it again meanwhile cancels the rest. |
| `zeta zone evacuate` | The same for every node of the zone. `--to` rebuilds them in the new zone, `--surviving` in the zones left. |
| Disk lost | The node rejoins empty and gets new replicas of the same ranges (R-REPL-4a). It is not ready until they have replaced the old ones. |
| Fewer nodes left than the factor | Each range has one replica per node, and grows back when nodes join. |

A removal is refused, as now, if the nodes left would not hold a live
majority or would be none. A range that has already lost its majority cannot
move: the removal repairs the others, and `zeta nodes` names it.

### 2.5 Requests

- **Any node still serves any request.** Leaders tell every node which
  ranges they lead, on each change and once a second, so a node without a
  replica forwards to the leader directly, or names it if the client asked
  for that (R-WIRE-2).
- **Clients learn which nodes hold each range** from the topology answer
  and refresh it with their list of nodes. Both clients then send
  `session`, `bounded` and `as_of` reads, scan pages and change feed pages
  only to those, in their own zone first. A client that knows less is
  redirected: slower, never wrong.

## 3. What assumes a replica on every node today

Found by reading the code:

- **Readiness** requires a leader for, and a vote in, every range.
- **Schema changes** wait for the local copy of the keyspace's range to
  install them. The meta range's leader may have none: it must ask that
  range's leader.
- **Cross-range transactions** try one peer after another when a range's
  leader is unknown: up to 97 wasted trips with 100 nodes.
- **Relaxed reads and feeds** go to any live node. With 3 replicas on 100
  nodes, about 97 in 100 would be redirected, all to the leader.
- **Removal** marks a node's data as unusable at once, which would lose
  replicas that have not moved yet.
- **`--cdc-retention-size`** is worked out from all of a node's ranges, on
  the assumption that every node has the same ones.
- **`--ack memory`** counts every range as recovering after an unclean stop.
- **Metrics** would report zeros, and a false lag, for ranges not held.
- **With 100 nodes**, each asks every peer every 10 s whether it was
  removed: about 1,000 new connections a second in all.

A node keeps an empty, silent replica object for each range it does not
hold, as a joining node does now. That avoids creating and dropping ranges
in a running node. A replica's id, one per node today, becomes one per range.

## 4. Alternatives not taken

- **Each range's leader places its own replicas**, from load that nodes
  gossip. It needs a gossip layer and a way to settle conflicting choices.
- **Fixed groups of nodes**: every three nodes form a small cluster of
  their own, as today, and a directory says which group has a keyspace.
  This is the simplest alternative: no range has members of its own to
  manage. But five nodes make one group of three and two idle ones, a
  cluster grows only by whole groups, a lost node can be rebuilt only from
  the two others of its group, and moving a range to a new group needs the
  same moves as here.
- **A placement fixed at creation** (stage 2 alone): far less code, but
  nodes could then only be replaced, never added or removed.
- **A separate placement service**, as TiKV has
  ([tikv.md](../research/tikv.md) §1): another thing to run.
- **Computing placement from a hash**: nothing to store, but every change
  of nodes moves data at once, and a slow or failed move has no record.
- **A meta range only on its voters**: smaller, but every node would need
  another way to follow keyspaces, removed nodes and placement.
- **Moving data off a node that has been down for a while**, by itself:
  the owner decided to wait (R-HA-5).

## 5. Stages

Each stands on its own, in commits of its own, with its spec changes.

1. **Requests on nodes without a replica.** Leader announcements,
   forwarding, readiness, schema changes, topology and both clients.
2. **The factor and the first placement** *(gated)*. A new cluster of 5
   keeps 3 copies. Simulation with 5 nodes and factor 3.
3. **Moves** *(gated)*. Adding, removing and replacing nodes, zone
   evacuation, zones and even counts of replicas and leaders, deleting old
   replicas. The simulator moves replicas under crashes, partitions and lost
   disks, checks linearizability, and checks that no deleted replica votes
   or acknowledges.
4. **Changing the factor** of a running cluster *(gated)*, depending on
   question 1.
5. **Swapping a voter in one step** *(gated)*, depending on question 4.

Helm chart, `zeta` command, metrics and user docs change in the stage that
changes them.

Before stage 3, which changes members far more often than anything does now,
three open problems needed an answer. Two are solved (E-0253): the simulator
seed where a node seemed to miss a membership change, and the failures after a
removal with `--ack memory` that the simulator caused itself. What is left are
simulator cases for the open raft-rs panics on removing members (T-007), and
whether a removed node can still win an election with `--ack memory` (T-117).

## 6. Questions for the owner, answered as proposed

**1. Setting the factor.** Proposed: `--replication-factor`, 3 by default,
in the chart `replicationFactor`. It is used when the cluster is created
and then kept in the cluster, so nodes cannot disagree. Changing it later
is a command, `zeta replication 5`, built as stage 4. The alternative is to
fix it at creation, which leaves out that stage.

**2. The meta range.** Proposed: a copy on every node, up to five of them
voting, and never any keyspaces in it, as the owner suggested. This changes
R-PART-6, which is decided and says that it holds data like any range.

**3. Default number of ranges.** Proposed: 12 instead of 1, as the owner
suggested, besides the meta range. It divides evenly among 2, 3, 4, 6 or 12
nodes. With factor 3, up to 12 nodes each lead a range and up to 36 each
hold one; nodes beyond that would stand idle, so the server warns. **The
number is chosen when the cluster is created and cannot change later** until
ranges split, so a cluster meant to grow past a dozen nodes should start
with more.

What idle ranges cost, three nodes each holding all of them, one run on a
RAM disk on a machine with 10 cores, no clients:

| Ranges | CPU per node, share of one core | Memory per node |
|---|---|---|
| 1 | 1% | 18 MB |
| 2 | 1% | 25 MB |
| 12 | 3% | 76 MB |
| 32 | 4% | 77 MB |
| 64 | 9% | 79 MB |
| 256 | 27% | 85 MB |

Memory seems to follow the replica threads, one per core and at most one
per range, rather than the ranges themselves. Lowering both costs is T-114.

**4. The moment of the swap.** With one change at a time (R-REPL-4), a
range has four voters for a moment, between adding the new one and
removing the old. Any one node may fail then. But if a zone holding two of
the four fails at that moment, the range stops until the zone is back;
nothing is lost. Raft's joint consensus swaps both in one step and closes
that gap; CockroachDB adopted it for this reason
([blog](https://www.cockroachlabs.com/blog/joint-consensus-raft/)), and
raft-rs has it ([raft-rs.md](../research/raft-rs.md)). Proposed: build
moves one change at a time first, then add the swap as stage 5.
The alternative is to leave stage 5 out.

**5. The consensus and membership changes** of §2.1 to §2.4 as a whole.
They change what R-PART-5, R-REPL-4, R-REPL-4a, R-REPL-4b, R-HA-1 (the
exception in §2.2), R-HA-5, R-K8S-5 (ready without a vote in every range)
and R-K8S-6 say today.
