# Proposal: shards that move between groups

Date: 2026-12-28. Status: **for the owner to decide**; to be built on the branch of the experiment first. Works out steps 2 and 6 of [ordered-groups.md](ordered-groups.md). Based on a reading of the code as of today. What it says about the code is from there; the rest is **[analysis]**, and nothing of it is measured or simulated yet. A reviewer who had not seen it before looked for schedules that break the first version, and found eight. Most of the rules in §3 come from that. Steps 1 to 5 are built on the branch; §3 says how moves work there, and §4 and §5 how groups begin.

## 1. In short

> A **shard** is data: a keyspace with its indexes, for now. A **group** is a replicated log with a leader, and it owns shards. There are about as many groups as nodes, so that each node leads one. A shard changes its group by an entry in each group's log, without its data being copied.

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

**It is handed over, with one entry in each group's log** (E-0321). The first version of this section made the move a transaction across the two groups. When it was built, a hand-over proved simpler, as the order of transactions then needs to know nothing of moves but when nobody names the shard any more.

```mermaid
sequenceDiagram
  participant M as Meta group
  participant A as Group A
  participant B as Group B
  Note over M: log: r is on its way to B
  M->>A: give r to B
  Note over A: takes no more for r, finishes what it has
  Note over A: log "give r, term 5", at P
  A->>B: r is yours in term 5, from P on
  Note over B: its own time passes P
  Note over B: log "take r, term 5"
  B->>M: B has r in term 5
  Note over M: log: r is in B
```

- **The give decides.** Before it A can go back, and does if it cannot finish in time or a node is down. After it, B gets the shard whatever happens. Everything between follows from the logs, so new leaders go on with it.
- **The term makes messages harmless.** It rises with each move. A late or repeated message names an old one and does nothing, also after r has moved back.
- **Reads and time.** Nothing that A answered about r is later than P, and B does nothing at or before P. So a read misses nothing that is written later.
- **History, expiry and sessions go with the shard.** They lie under its number. Up to when a replica has the full history is noted with the shard. A client that sends a write again after a move gets the first answer, as answers are stored with the shard (E-0320).
- **Clients notice a short wait.** Requests for r wait while it changes hands, and are then sent to B. The answer tells a client that asked A where r is now.

### Nodes that lag behind

This is the hard part. Two groups on one node can be at different points, and either may be rebuilt from a snapshot.

- **B's replica takes r only when A's replica on the node has given it,** so that the data is complete. Until then B's log waits there. A stops taking requests for r only once all its replicas are close behind, and gives only once they have all that came before, so that this is short.
- **If A's replica skipped that point,** because a snapshot took it past, the data of r here is of no use. B's replica then asks for a snapshot of its own. Until it has one, it votes, and if it is elected, it hands over: a leader cannot receive a snapshot, and the group would stand still for good.
- **Nothing old lands on something new.** No snapshot and no clean-up touches a shard that this node already has in a later term. This is checked at the moment it takes effect, not when it begins.
- **B's snapshot with r waits for A's replica,** until that one has given r or goes on only from a snapshot after that point. Otherwise A's replica could still run old transactions that read r, and would find it changed. The second half matters: if each of two groups waited for the other's snapshot, a node would never recover.
- **All groups of a node are written out together,** as today. The idea of writing them out one by one ([ordered-groups.md](ordered-groups.md), §4) would need another look.

## 4. More nodes than replicas

Two groups may then be on different nodes. No second way to copy data is needed:

1. A gives r to a **temporary group** on A's own nodes. Nothing is copied.
2. The temporary group's replicas move to B's nodes, one at a time, as replicas move today, which the simulation of ordered groups now covers.
3. It gives r to B, and ends.

So one operation, giving shards to a group on the same nodes, does everything: a move, dividing a group, and joining two. What it needs is that groups can begin while a cluster runs.

**A group never ends** (E-0323). It could only do so once nobody can still ask it anything, or another group could wait for its answer for ever, and its number could then not simply mean a new log. As built, a group without shards stays as a **spare**: it costs a heartbeat, carries shards to other nodes, and is used again when more groups are wanted.

## 5. Who decides what moves

**Data follows the number of nodes, and nothing else by itself. Zeta never moves a shard because of how it is used.** Whether two shards share a group decides what a transaction on both costs. If that could change by itself, the same transaction could be faster or slower tomorrow with nobody having done anything, as when a database picks another query plan. The owner rules that out.

- **A new keyspace goes to the group with the fewest,** as today: a fixed rule, and it stays there.
- **There are as many groups as the operator says, best one for each node** (`zeta groups N`). When there are to be more, they begin empty, and the operator moves shards there, with the help of the report. When there are to be fewer, the shards of the others go to those that stay. This proposal first had that happen by itself whenever a node comes or goes. But spreading shards decides which transactions cross, so by the reasoning above it is not Zeta's to do.
- **An operator can also move a single shard** with a command, and sees where each one is.
- **Zeta reports, and does not act:** how many transactions cross between which shards, how much each group has to do, and which move would help. The report says what a move would change before anybody makes it.
- **Replicas and leaders** still move by themselves when a node fails, comes or goes, by fixed rules. That keeps data safe and changes nothing about which transactions cross.

Splitting a shard (M4) raises the same question, as transactions within it would begin to cross. R-PART-2 says that splits are automatic. The owner has to decide that before splits are built.

## 6. What was set aside

- **Copying a shard between groups while it is written to.** It needs a second kind of snapshot and a way to catch up, beside the one for replicas.
- **Carrying waiting transactions along.** They hold places from A, and other groups know them as A's. The move simply comes after them.
- **The move as a transaction across the two groups,** as this proposal had it for a while. It would have been a special case in every rule of the order. The first idea of a hand-over had no good answers to lost messages, new leaders and calling off; the one that was built has: only the give decides, and each message names the term.
- **Two owners for a while,** as with a write that goes to both. Every rule of the order would need a second version.
- **Moving shards by what is used together,** in the first version of this proposal. It would make performance change without anybody's doing (§5).
- **A fixed number of groups,** as before. It needs nothing new, but then the number is wrong as soon as nodes are added: with one for each node at first, new nodes lead nothing; with twelve from the start, more transactions cross.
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
| 3 | A shard moves between groups on the same nodes, by hand. **Done (E-0321)** | The simulation moves shards all the time, with every fault it has, and finds nothing |
| 4 | Three groups on three nodes by default; a report of what crosses and which move would help. **Done (E-0322)** | After the move it suggests, W7 with its keyspaces apart is as fast as with them together. Nearly met: 56 % faster than before the move, and 8 % slower than a cluster with one group |
| 5 | The number of groups changes while the cluster runs, by command; shards move to groups on other nodes, and gather when there are fewer groups. **Done (E-0323)** | A cluster grows and shrinks again without an outage: met, in a test from one node to five and back to three. Capacity grows when nodes are added: to be measured on several machines |
| later | Splitting a shard (M4) | |

Steps 2 and 3 are the large ones. Step 4 is where users gain.

## 9. Questions for the owner

1. **The direction:** shards move between two groups on the same nodes without a copy, and temporary groups do the rest?
2. **Sessions per shard** and not per log? The API stays the same.
3. **It changes decided items** when it reaches the main branch: one log per shard (R-REPL-2) and how a keyspace gets its place (R-PART-6), and it rewrites R-PART-5 and R-PART-7.
