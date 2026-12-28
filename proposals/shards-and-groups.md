# Proposal: shards that move between groups

Date: 2026-12-28. Status: **for the owner to decide**; to be built on the branch of the experiment first. Works out steps 2 and 6 of [ordered-groups.md](ordered-groups.md). Based on a reading of the code as of today. What it says about the code is from there; the rest is **[analysis]**, and nothing of it is measured or simulated yet. A reviewer who had not seen it before looked for schedules that break the first version, and found eight. The move as a transaction and most of the rules in §3 come from that.

## 1. In short

> A **shard** is data: a keyspace with its indexes, for now. A **group** is a replicated log with a leader, and it owns shards. There are about as many groups as nodes, so that each node leads one. A shard changes its group by a transaction, without its data being copied.

Before this, one word, "range", meant both. A keyspace was placed in one of 12 logs when it was created and stayed there for good, wherever load and transactions would rather have had it.

```mermaid
flowchart LR
  subgraph now [Before]
    direction TB
    k1[keyspace a] --> r1[range 1 = log 1]
    k2[keyspace b] --> r2[range 2 = log 2]
    k3[keyspace c] --> r1
  end
  subgraph then [Proposed]
    direction TB
    a[shard a] --> g1[group 1]
    b[shard b] --> g1
    c[shard c] --> g2[group 2]
    c -. can move .-> g1
  end
```

What it is for:

1. **Fewer crossings.** A transaction within one group is one log entry; one across two groups costs about twice the work and several messages. Shards that are used together can be brought together, when an operator decides so (§5).
2. **Three groups on three nodes** instead of 12 logs, each with its own heartbeats, elections and batches.
3. **Growth.** New nodes get groups, and groups get shards. Splitting a shard later (M4) adds nothing new: its halves are shards that can move.

## 2. The idea: the number of a shard says nothing about its place

A keyspace's number contains the number of its log today, and so does every stored key. That one fact is why nothing can move. Instead:

- **A shard gets a number of its own,** never used again, from the meta group. All that belongs to it is stored under this number and nothing else: records, index entries, changes, expiry times, delete markers, its definition, its sessions. It is one stretch of the storage engine.
- **A group stores its own things apart:** how far it has applied its log, its time, and the transactions that wait.
- **The directory says which group owns a shard,** with a **term of ownership** that rises with each move.
- **The shard itself says so too:** one row under its number names its owner and the term, and how far it is complete. It changes in the same write as everything else of a log entry, so a node knows after any crash which group may touch the data.

The stored form of keys hardly changes. Most of the work is that a group's state is several stretches and no longer one: snapshots, wiping and how long old versions are kept all assume one today.

## 3. How a shard moves

**A shard moves only between groups that have their replicas on the same nodes.** All nodes then have its data already, as a node's groups share one storage engine, so nothing is copied. On three nodes this is always so. On more, §4.

**The move is itself a transaction across the two groups.** It touches the whole shard, and like any other it gets one place in the order: before it the shard is A's, after it B's.

```mermaid
sequenceDiagram
  participant M as Meta group
  participant A as Group A
  participant B as Group B
  M->>A: move r to B, if A owns it in term 4
  M->>B: move r from A, if A owns it in term 4
  A->>B: earliest time I can give
  B->>A: earliest time I can give
  Note over A,B: the later one, P, is the place of the move
  A->>A: log "give r at P"
  B->>B: log "take r at P"
  Note over A: runs once everything before P on r is decided
  Note over B: runs once A has given r, then what came for r after P
  B->>M: done, B owns r in term 5
```

There is nothing to close, to hand over or to open again. The rules for transactions already say that nothing overtakes, that a leader who lost its office decides nothing, that a move happens in both groups or in neither, and what a new leader does with half of one. If work on r stays undecided for too long, A refuses the move before it is logged, as it refuses any transaction that cannot get its turn. A stuck partner thus delays a move and never the shard.

What a move needs beyond that:

- **Ownership is a condition.** The move names the term it expects. A late or repeated copy finds another one and does nothing, also after r has moved back.
- **Reads.** A's leader answers no read of r above P. Without this, a read there could miss what B writes.
- **Time and history go with the shard.** Up to which time r is complete, how far back it can be read, and which records are due to expire are facts about r. B may be ahead of A in all of them. B serves r only once it has caught up on what is due.
- **Sessions go with the shard.** A client that sends a write again after a move must get the first answer, not a second write. Answers are therefore stored with the shard, and a transaction on several shards keeps its answer with the first one it names (E-0320). This also protects transactions across groups from running twice, which they were not before. What a leader remembers of r beside that, it forgets when r leaves.
- **Whoever is turned away is told so by the log.** A part of a transaction for a shard that A no longer owns is refused by a log entry, as others are. Otherwise a late copy of it could still run beside the second try.
- **Clients notice a short wait.** The server sends a request on to the new owner, as with a new leader today, and the answer tells the client. Clients keep what they learned for ever at present, so both need a change.

### Nodes that lag behind

This is the hard part. Two groups on one node can be at different points, and either may be rebuilt from a snapshot.

- **B's replica takes r only when A's replica on the node has given it,** so that the data is complete. Until then only r waits there, not the rest of B.
- **If A's replica skipped that point,** because a snapshot took it past, the data of r here is of no use. B's replica then asks for a snapshot of its own. Until it has one, it votes but does not lead: a leader cannot receive a snapshot, and the group would stand still for good.
- **Nothing old lands on something new.** No snapshot and no clean-up touches a shard that this node already has in a later term. This is checked at the moment it takes effect, not when it begins.
- **B's snapshot with r waits for A's replica,** until that one has given r or has recorded for good that it goes on only from a snapshot after that point. Otherwise A's replica could still run old transactions that read r, and would find it changed. The second half matters: if each of two groups waited for the other's snapshot, a node would never recover.
- **All groups of a node are written out together,** as today. The idea of writing them out one by one ([ordered-groups.md](ordered-groups.md), §4) would need another look.

## 4. More nodes than replicas

Two groups may then be on different nodes. No second way to copy data is needed:

1. A gives r to a **temporary group** on A's own nodes. Nothing is copied.
2. The temporary group's replicas move to B's nodes, one at a time, as replicas move today, which the simulation of ordered groups now covers.
3. It gives r to B, and ends.

So one operation, giving shards to a group on the same nodes, does everything: a move, dividing a group, and joining two. What it needs is that groups can begin and end while a cluster runs. Today all are created with the cluster.

**A group may end only when nobody can still ask it anything:** it has forgotten all transactions, and is past the time after which parts are too old to be accepted. Otherwise another group could wait for its answer for ever. Its number is used again later, as there are about a thousand.

## 5. Who decides what moves

**Data follows the number of nodes, and nothing else by itself. Zeta never moves a shard because of how it is used.** Whether two shards share a group decides what a transaction on both costs. If that could change by itself, the same transaction could be faster or slower tomorrow with nobody having done anything, as when a database picks another query plan. The owner rules that out.

- **A new keyspace goes to the group with the fewest,** as today: a fixed rule, and it stays there.
- **There is one group for each node.** When nodes are added, groups begin on them, and shards are handed over until all groups have their share. When a node is to go, its group hands its shards to the others first, and ends. The rule is fixed, and the plan can be seen before it runs.
- **An operator can also move a single shard** with a command, and sees where each one is.
- **Zeta reports, and does not act:** how many transactions cross between which shards, how much each group has to do, and which move would help. The report says what a move would change before anybody makes it.
- **Replicas and leaders** still move by themselves when a node fails, comes or goes, by fixed rules. That keeps data safe and changes nothing about which transactions cross.

Splitting a shard (M4) raises the same question, as transactions within it would begin to cross. R-PART-2 says that splits are automatic. The owner has to decide that before splits are built.

## 6. What was set aside

- **Copying a shard between groups while it is written to.** It needs a second kind of snapshot and a way to catch up, beside the one for replicas.
- **Carrying waiting transactions along.** They hold places from A, and other groups know them as A's. The move simply comes after them.
- **A protocol of its own for the hand-over,** the first version of this proposal: A closes the shard, finishes, gives it away, and B takes it. It needed its own answers to lost messages, new leaders and calling off, and got several of them wrong. As a transaction, a move has them already.
- **Two owners for a while,** as with a write that goes to both. Every rule of the order would need a second version.
- **Moving shards by what is used together,** in the first version of this proposal. It would make performance change without anybody's doing (§5).
- **A fixed number of groups,** as today. It needs nothing new, but then the number is wrong as soon as nodes are added: with one for each node at first, new nodes lead nothing; with twelve from the start, more transactions cross.
- **Leaving out the split of the two notions,** with one log per keyspace. Keyspaces used together could then never share a log, and hundreds of keyspaces would be hundreds of logs.

## 7. What could go wrong

- **Recovery of nodes that lag** has the most cases, as listed in §3. The simulation has to move shards while nodes are rebuilt before any of this counts as working.
- **Many keyspaces** mean many shards, each with some memory of its own: definition, sessions, next expiry. To be measured with 10,000.
- **More sessions.** A client registers one for each keyspace it writes to, not for each log. It needs a round trip on first use, and memory on the servers.
- **One busy keyspace** still cannot do more than one group. Only splitting changes that.
- **Three groups must do what 12 logs do today.** On three nodes seven groups were 1.5 times as fast as one while they shared a memtable (E-0307), which they no longer do in the same way (E-0314). The number stays a setting until this is measured.

## 8. Steps

| Step | What | Done when |
|---|---|---|
| 1 | Names: what is a log is called group in code, metrics and documents. No change in behaviour. **Done (E-0318)** | Tests pass unchanged |
| 2 | Shards get their own numbers and stretch; a group owns several; sessions belong to the shard; the directory names owners. **Done (E-0319, E-0320)** | Simulations pass with several shards in a group; no loss in W1, W7 and W8. Met, but for transactions across groups, which now keep their replies: W7 on three groups loses 16 %, W8 7 % (E-0320) |
| 3 | A shard moves between groups on the same nodes, by hand | The simulation moves shards all the time, with every fault it has, and finds nothing |
| 4 | Three groups on three nodes by default; a report of what crosses and which move would help | After the move it suggests, W7 with its keyspaces apart is as fast as with them together |
| 5 | Groups begin and end while the cluster runs, one for each node; data spreads when nodes are added and gathers when they go | Capacity grows when nodes are added, and a cluster shrinks again without an outage |
| later | Splitting a shard (M4) | |

Steps 2 and 3 are the large ones. Step 4 is where users gain.

## 9. Questions for the owner

1. **The direction:** a move is a transaction between two groups on the same nodes, and temporary groups do the rest?
2. **Sessions per shard** and not per log? The API stays the same.
3. **It changes decided items** when it reaches the main branch: one log per shard (R-REPL-2) and how a keyspace gets its place (R-PART-6), and it rewrites R-PART-5 and R-PART-7.
