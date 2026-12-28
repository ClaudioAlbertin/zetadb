# Proposal: a few ordered logs instead of many ranges and locks

Date: 2026-12-27. Status: **for the owner to decide**. On the branch of the experiment a server orders its ranges and no longer locks (step 5, E-0312, E-0317), and runs what a group has ready in one batch on several cores (step 4, E-0314). Steps 0 and 1 of the plan are measured (E-0307), and the order between groups runs in a simulator, on real Raft logs and the real storage engine (E-0308, E-0309). Worked out by Claude Opus 5.6 and GPT-6.3 Astra in four rounds, in which each attacked the other's designs, then compared with a second plan that Astra made without seeing this one, by two reviewers who were not told whose was whose. Both kept this plan and took two things from the other: a place is agreed **before** anything is logged, and a popular record is worked through in one pass (§4). The authors recommend this direction. All of it is **[analysis]** unless a source is given. It builds on [deterministic-databases.md](../research/deterministic-databases.md) §9a and [oceanbase.md](../research/oceanbase.md).

## 1. In short

> A cluster is a handful of replicated logs, called **groups**, and every node leads some of them. Each group owns stretches of keys, called **shards**, and data that is used together lives in one group. A transaction first gets **one place in the order**, which the groups it touches agree on. Then it is logged with its place, and run there. There are no locks, and Zeta never retries a transaction because of another.

Three changes to what Zeta does today:

1. **Few groups instead of many ranges.** Data in one group needs no coordination with other groups.
2. **Order instead of locks** between groups. Popular records stop being limited by the log.
3. **Many cores per group.** A group runs transactions that do not depend on each other at the same time, with the result of running them one by one. With fewer groups, each has to do more (§4).

What stays: the operations and every guarantee, the format of storage files, raft-rs, the shared physical log and the simulator.

## 2. Why

- **A range does two jobs.** It says where data lives and what is ordered together. So every division of data makes more transactions cross. A new keyspace even goes to the range with the fewest (R-PART-6), so two created one after the other always land apart, with 12 ranges or with 3. Fewer groups help only together with deliberate placement. Splits (M4) would make crossing more common, which is why this comes first.
- **A crossing transaction costs a lot.** A W7 transfer over two ranges makes 12 extra storage writes for locks, intents and markers, counted in `cross.rs`, beside its 3 records and their change-feed entries, and 4 log entries instead of 1.
- **A popular record is held through a log write.** Even with today's early hand-over (E-0299), its next user waits for one round of the log plus messages. No tuning removes that. On three nodes on one Mac, W7 does 20.8k transfers a second between random accounts and 4.4k between popular ones (E-0299). There the accounts share a range and only the transfer's own record is elsewhere, so placing the two keyspaces together already removes the crossing: step 0 measured 29k for both kinds then. Once anything crosses, random transfers drop to half and popular ones to a ninth, whether it is the record or the other account (E-0307).
- **Zeta barely uses its best property:** transactions arrive complete (R-TXN-1), so their order can be fixed before they run.

## 3. The alternatives

How radical could this be? Nothing is released, so everything but the API and its guarantees was open.

| Approach | Idea | Verdict |
|---|---|---|
| A. Evolve | Fewer groups, keep the locks | The control to beat. Popular records stay slow |
| **B. Ordered groups** | Few logs, one order across them | **Recommended** |
| C. One log | A small cluster is one replicated database | Simplest and fast, but a failover stops all writes, and one node leads everything (against R-PART-3). A trial, to learn the ceiling |
| D. Order apart from data | Any log takes any transaction, and every node merges the logs by time and works out the rest (Calvin). The most radical form | Everything waits for the slowest log, and one lost leader stops the cluster |
| E. A transaction layer | Sequencer, conflict checkers, logs and storage as separate roles (FoundationDB) | Popular records cause retries; many roles; a central sequencer |
| F. Replicate results | The leader runs transactions, followers copy their writes | Followers apply 1.6 to 1.8 times as fast (step 1), but the leader has the same problem as before, and dividing the memtable helps both. Not worth more thought |
| Escrow | Reserve amounts instead of records | Excluded by the owner |

## 4. How it works

### Groups and shards

A **shard** is data, and a **group** is the log that owns it. Where this text says *range*, it means what the measurements ran on: a log together with its data. [shards-and-groups.md](shards-and-groups.md) works out how the two are separated and how a shard moves.

A shard is a whole keyspace with its indexes, for now. The directory says which group owns it, with a number that rises whenever it moves, so that an old owner is refused. How many groups there are follows from nodes and cores, never from the amount of data. Several groups are the default even on three nodes, so that every node leads and a failover stops only a part. How keyspaces that are used together get into one group is open. The owner does not want applications to have to say so, for now.

### A transaction in one group

One log entry, as today. Its place is a time of its own: requests that share a log entry get different ones, in their order. It waits only while a crossing transaction on the same records is, or may still be, before it: with being logged until that one's place is known, and with running until it is decided.

### A transaction across groups

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Group A
    participant B as Group B
    C->>A: A's part
    C->>B: B's part
    Note over A,B: each reserves a time, in memory only
    A->>B: 100
    B->>A: 104
    Note over A,B: the highest wins: its place is 104
    Note over A,B: each logs its part with place 104
    Note over A,B: each runs it once all before it on these records is decided
    A->>B: yes
    B->>A: yes
    A->>C: yes
    B->>C: yes
    Note over C: answers the client
    Note over A,B: outcomes go into the log later, many at once
```

1. Each group's leader **reserves a time** for the transaction, in memory, later than any it has reserved or logged, any place it has heard of, and any time it has answered a read at.
2. They exchange these times. **The highest is the transaction's place.** No two groups ever reserve the same time, for example because the group's number is part of it, so every place is unique. Zeta already picks its commit timestamps by the highest (R-TXN-10).
3. Each group **logs its part with that place**. It holds back a part, or a transaction of its own alone, while another transaction on the same records has an earlier reservation, or an earlier place that is not in the log yet. So in every log, transactions on the same record stand in the order of their places. That matters because followers and new leaders see only the log.
4. Once its own part is committed, and everything before it on the same records is decided, each group checks its conditions on that state and says yes, or no and why. **Every answer names the place** the part was logged with.
5. All yes, at the same place: it happened, and the client is told. Otherwise it did not. Outcomes reach the log later, many in one entry.

**The cost** is one round of the log, as today, plus one message for agreeing on the place. If only two groups are involved and the coordinator is on the leader of one, it sends its own time along with the part, the other picks the higher one at once, and there are no more messages in a row than today. But both logs then finish last together, where today one has a head start, so a slow log shows more often.

**On a popular record** the next transaction no longer waits for a round of the log, only for the place of the one before it, and later for answers that usually have arrived. **Deadlock is impossible**: reserving a time waits for no other transaction. After that a transaction waits for those with an earlier place, and, for a limited time, for those that reserved an earlier time and may yet end up later.

**Why agree before logging?** An earlier version logged each group's proposal and learned the place afterwards. The waiting is the same, but the log then held entries whose place had to be asked for after a crash, and a place beyond the time a group had reserved took a second round of the log. Now a log entry says everything about its place.

### What complete transactions make possible

Zeta's transactions arrive whole and never wait for a client. The design rests on that in six ways:

- **The order comes first.** It can be fixed before anything runs, so there is nothing to fight over and nothing to undo.
- **One path for everything.** A single write is a transaction with one operation, and one in a single group has one participant, which needs no messages. Dry runs, locks, intents, giving way and retries because of conflicts all go away.
- **Recovery is running it again.** The same logs give the same result.
- **What can run at the same time** is mostly visible from the requests.
- **A popular record is worked through in one pass.** When many transactions on it are ready, a worker reads it once, computes them one after another in memory, and stores the results together. Each keeps its own result, its change-feed entry and the version that snapshots may need, and the pass stops at the first transaction that is still undecided.
- **Records can be loaded early.** The keys are known while the log is still being written, so records that are not in memory can be fetched meanwhile, and no queue stops for the disk. Every replica can do this by itself, as it changes no result.

**Later, if measured to help: choosing the order.** So far transactions are ordered as they arrive. As the waiting ones are known in full, a leader could put those on the same records next to each other before it reserves their times, which makes the passes longer. A transaction may be overtaken only a limited number of times, and never by one that arrived after it was answered. Step 5 tries this.

**Also later:** a part that can never be refused, such as a put without conditions or unique keys, needs no answer from its group, so others need not wait for one. The place must still be agreed, and nothing may be shown before it is. Few transfers would gain today, as even adding money can fail, if the sum gets too large.

**Not covered:** an application that reads, decides and then writes on a version condition still tries again when somebody was faster. Only operations that let it send the decision itself would change that, as `increment` with a minimum does. That is a question for the API, not for this proposal; [waiting-writes.md](waiting-writes.md) covers a part of it.

### Rules that are easy to get wrong

- **Unique keys.** A delete does not name the index entries it removes, so nobody sees that it competes with an insert of the same unique key, and the insert may be logged first although its place is later. Whoever finds a unique key taken therefore waits until nothing can be logged before its own place any more and everything earlier on the record that has the key is decided, and then looks again. The other way round, a delete with a later place may already have run and freed the key. So unique keys are always looked up **as of the transaction's own place**, from the history. New keys are always named.
- **Strong reads** cover everything the client may have been told of, as a read's time is later than every place the group has logged. A read by unique key also waits for whatever is on its way for the record that has the key, as a delete of that record does not name the key. They wait for each reservation and each undecided transaction on their keys that may be at or before their time. Reads run on other threads than the queue, so it must be visible to them, as locks in storage are today.
- **Follower reads and change feeds** cannot see reservations, which are only in the leader's memory. So the log says up to which time nothing new will be logged, and they progress to there or to the earliest undecided transaction, whichever comes first. This and the outcomes are logged within a fixed time, also in an idle group.
- **Expiry.** Whether a record has expired is judged at a transaction's place, and the background deletion leaves records of undecided transactions alone. Today a time to live counts from when the range prepared (R-API-9).
- **Sessions.** A duplicate is recognized, and old sessions are forgotten, in the order of the log; only the effects of a write follow places. For crossing transactions this came later, with E-0320.
- **Versions** come from the place, not from a counter (§8).

### When something fails

- **What is committed is final, what is only reserved is lost.** A new leader reads the queue with its places from its log, asks the others for their answers, and works out the same result. It starts above every place in its log, which also closes #117. The reservations of the old leader are void.
- **One transaction can be logged with two places.** Group B's leader crashes after it sent its time. Group A logs the transaction with it, while B's new leader reserves a later time and logs that. This is why answers name the place: the transaction then did not happen, and Zeta may try it again. A group compares the place in an answer with its own log at once, even before the transaction's turn has come. Otherwise two groups could wait for each other, as each has it at another position.
- **If a part cannot be logged**, because the reservation was lost or a partner stays silent too long, the group logs a refusal, and the transaction did not happen. Of a part and a refusal, the first in the log counts. Others hear of a refusal **only once it is committed**: a leader that has lost its office could otherwise announce one that never counts. Only then may Zeta try the transaction again, or tell the client that it did not happen. This is after failures, never because of another transaction.
- **Reads and reservations need time reserved in the log.** Neither leaves anything there itself. A new leader would not know up to which time the old one has answered reads, and could still let a write in before one. It could also reserve a time that the old one has already sent to another group, and two transactions would have the same place. The log therefore says, a little ahead, which time later leaders stay above, and whatever would go beyond that waits until a later time is committed. This normally travels with other entries.
- **When a shard moves**, that is itself a transaction across the two groups, with one place: before it the shard is the old group's, after it the new one's ([shards-and-groups.md](shards-and-groups.md), §3).
- **An outcome is remembered** until every group has logged it and no late copy of a part can still be accepted: parts older than a logged limit are refused ([forget-markers.md](forget-markers.md)). Otherwise a late copy could run a transfer twice. A group that has forgotten a transaction answers that it has none. A deposed leader may still ask, as it does not know that its group has logged the outcome, and would take this for "did not happen". So a leader acts on this answer only once its own log says the same, which a deposed one never gets.

### Using all cores

Fewer groups would leave cores idle if each ran its log on one thread, as today. The place in the order solves this as well: **a transaction can run as soon as everything before it on the same records is done**. That is the rule for transactions across groups already, so one scheduler serves both. Until a transaction is published, nobody sees it.

Step 1 changed how the work is divided (E-0307). Handing whole transactions to workers stops helping when many share a record. **Load, decide, write** does not: workers load all records of a batch, one thread decides the transactions in order in memory, and workers write each changed record once. Deciding takes 0.03 µs of about 6 µs per transfer, so what must stay in order is almost nothing.

Step 4 then built it in a simpler form (E-0314): **one batch does everything a group has ready.** Its own transactions, its parts of transactions across groups and those that are decided run together and are stored in one commit. A part that crosses is an ordinary member of the batch. Transactions with a record in common run one after another on one core, the others on several.

- **What limits it is the memtable** that all writes of a node go into. With it shared, seven groups do 1.5 times as much as one; with one for each, 5 times. **So each group gets its own.** More memtables also mean more flushes, which step 1 did not measure.
- **One group on several cores** needs its memtable divided too: in step 1, four workers then did 2.6 to 2.8 times what one thread does, and more added little. As the aim is one group led by each node, this comes first, not second. In a whole server it gains far less, as the network needs most of the processor time (E-0314).
- **It is not urgent.** At the load of step 0 a server waits, and does far less than one thread can apply. What saves waiting comes first: placement, then order.
- **Not planned:** running transactions on a guess and again if it was wrong, which makes the time they take hard to predict; an order for the whole cluster, or anything else that makes all groups wait for the slowest; and giving each core its own part of the storage files.

### Two ideas left out

- **No answers where nodes hold everything.** On three nodes each has the data of all groups and could work out a transaction alone from the logs. But it would have to wait for a copy that lags or is being rebuilt, and it stops working when one moves away. So answers would stay as a second way, and an answer travels with a message that is needed anyway.
- **Bringing the values to the popular record.** One group could compute whole transfers if the others sent it their balances. That would help when the same accounts of two groups keep meeting, where each transfer waits for the one before it to be answered (§5), and hardly anywhere else. It needs a second way to run transactions. It is worth another look if real workloads do this.

### Many at once

Everything two groups tell each other travels in batches: parts, times, answers and outcomes. A batch is whatever has gathered while the last one was under way, so nobody waits for one to fill. Each transaction keeps its own result, so a slow one does not hold up others in its batch.

### What waits in memory

Reservations live only in memory. Decided and undecided transactions do too as far as the design goes, which would save most of the 12 extra writes of a crossing transfer. **As built for step 3** (E-0309), each group also stores them in its engine, a few small rows per transaction, because its log is cut and its snapshots are taken from there. What those writes cost has to be measured in step 5; if it is too much, they can go into checkpoints only.

| State | After a restart |
|---|---|
| Reservations not logged yet | Gone; the transaction is refused and tried again |
| Parts with their places, and the time later leaders stay above | From the log. Snapshots contain them, so the log can be cut as usual |
| Outcomes, until they may be forgotten | From the log and snapshots |
| Other groups' answers | Stored with the transaction, else asked for again |

The memory has a limit. When it is reached, a group refuses new transactions and goes on with those it has. One in a single group is refused at once as `Overloaded`. For one across groups, as others may already have it, the refusal goes through the log like any other, and those have a limit too. Otherwise a late copy of a part could still make it happen after the client was told that it did not.

## 5. What supports this

**The order holds in a crash model.** A small program with 3 groups and 2 records each runs random requests while messages are lost, repeated and reordered, leaders crash, and deposed leaders go on. In 10,000 runs, half of them with badly wrong clocks, there were 135,000 crashes. Every result was the same as running the transactions one by one in their order, no read missed an acknowledged write, reads over two groups included, and nothing got stuck. Ten mistakes planted on purpose were all found, such as announcing a refusal before it is committed. The model and a review together also found three real gaps, now closed in §4: reads need reserved time, a transaction could be logged with two places, and groups must compare places at once.

**Step 3 repeats this in Rust** with what a real group needs (E-0308): unique keys and indexes, conditions, expiry, versions, snapshots of the queue, forgetting outcomes and overload. No run breaks the rules as they now stand in §4. **It then ran on Zeta's own Raft logs and storage engine** (E-0309), with sessions, change feeds and strong reads, through crashes, snapshots and changes of leader. Every version is the transaction's place there, as recommended in §8. Moving ranges is still to come.

The small program is **not a proof**. It covers the numbered steps in §4, refusals and the reserved time for reads. It leaves out indexes, versions, expiry, sessions, change feeds, moving shards, snapshots of the queue, forgetting outcomes and overload, and it learns of commits faster than a real node does. Reviews found gaps in exactly those places. The program is not kept, as step 3 replaces it.

Three earlier versions were dropped: one where the coordinator picks the place, which by estimate would be refused far too often on popular records; one that saved the extra message, which contradicted itself in a model; and one that logged each group's proposal first (§4).

**Popular records gain in a timing model.** It only adds up waiting: 1024 transfers at once, 1 ms for the log, 0.1 ms per message, every transfer crossing, and **CPU counted as free**. So it shows ceilings, not Zeta's speed, and is not comparable to W7 in §2, where the accounts share a range.

| Transfers | Locks, handed over early as today | Agreed order |
|---|---|---|
| From one account to random others | 830/s | not limited by waiting |
| Always between the same two accounts | 830/s | 10,000/s |
| Between accounts of which some are popular | 5,500/s | not limited by waiting |

The same two accounts are slower because each transfer waits for the other group's answer to the one before. For random transfers, waiting limits neither. How much one pass over a popular record gains is a matter of CPU, which this leaves out.

**Steps 0 and 1 are measured in Zeta** (E-0307), and the speed of the order between groups is not.

- **Crossing costs half of random transfers and eight ninths of popular ones,** and the number of ranges hardly matters. That speaks for placing data together first (step 2). For what still crosses, popular records are where order has most to gain.
- **A popular record can be the fastest case.** One account in every transfer does 233k a second in the engine as today, 267k in one pass, and 595k with four workers and a divided memtable.
- **Loading early** makes accounts that are not in memory ten times faster as records are applied today, and four times where four workers load anyway.
- **How many groups a node needs at full load** is still open, as step 0 was limited by waiting.

## 6. What could go wrong

- **It may not be needed.** If placing data together removes most crossings, order between groups gains little. Step 0 shows how much placing gains; steps 2 and 5 decide.
- **A group without a leader** holds up transactions elsewhere that follow its own on the same records, as locks do today. It can also hold back follower reads and change feeds of the groups it shares transactions with. The queue needs a limit, and so does the wait of a read: R-TXN-7 (decided) promises one round of the log, which a chain of undecided transactions can exceed.
- **A slow partner holds things up earlier than locks do:** until a place is agreed, nothing later on the same records can even be logged. The wait has a limit, after which the group refuses the transaction. A failover also loses the reservations its leader held, and those transactions start again.
- **Recovery is subtle.** It is the main reason to build it in the simulator first.
- **Indexes of a divided keyspace.** Which index entry a write removes is known only once the record is read, so the *groups* involved are not known in advance. As long as a keyspace stays whole this cannot happen, but a keyspace then cannot outgrow a group.
- **Chains.** If A is stuck, a transaction of B and C may wait for one of A and B, and one of C and D for that. Locks can do this too, but giving way sometimes breaks the chain, and here nothing does. The limit on waiting work bounds it; step 5 tests how far it spreads.
- **More data per group** means more to copy after a failure, and coarser moves.

## 7. The plan

Grouping was to come before order between groups, because it changes how much still crosses. The owner decided on 2026-12-27 to leave placement as it is for now. Without it, separating shard and group gains nothing until something moves, so step 2 waits and is built together with step 6. Order comes next, over today's ranges, each of which is one log and so can stand for a group.

| Step | What | Decides |
|---|---|---|
| 0, done | Measure 1, 3, 6 and 12 ranges on one build, with W7's two keyspaces together and apart, and a new case with accounts in different ranges (#52) | What crossing costs, and roughly how many groups |
| 1, done | Replay recorded batches without network or Raft: one thread against the scheduler, one memtable against one per group, records loaded early or not, results only. With popular records, also one pass against one by one, and against a bare loop that only computes, as the ceiling | How to use many cores; what a popular record can reach; whether F is worth a thought |
| 2, with step 6 | Separate shard and group in the code, then let a group own several shards. How keyspaces that are used together end up in one group has to be decided first (§4). The locks stay for what still crosses | How much crossing is left |
| 3, done, also with replicas that move, but not with shards that do | Order between groups in the simulator, starting with what the model left out (§5): the rules alone (E-0308), then on Raft and the engine with sessions and change feeds (E-0309). Moving shards comes with step 6, and one pass over popular records with step 4 | Whether the rules are safe, and what the scheduler has to do, one pass over popular records included |
| 4, on the experiment's branch | Built: groups fill their own parts of the memtable at once, and do everything they have ready in one batch on several cores (E-0314). The memtable still freezes and is flushed as one, which stops all groups for a moment; how long was not measured. Then compare one group, one for each node, and many, with records in one group and across | How many groups by default. The aim is one led by each node, so three in a cluster of three |
| 4b, begun | Make a transaction across groups cost about the sum of its parts. What a group knows of its transactions is no longer stored each time it changes, and groups tell each other only yes or no (E-0315), except the one that keeps the reply for the client's session (E-0320). It still costs a group's thread about twice as much. Whatever a group has for another at one time already travels in one message, and what it has to log in one entry, so there is little left to gain from larger batches. What could still be saved is work for each transaction: its groups send each other about five messages each, two of them only to agree that they may forget it. Answers before the outcome of those ahead is known would gain little: transfers over 1,000 accounts run as fast as over 200,000 | Whether many groups can do as much as one |
| 5, on the experiment's branch | Built and compared (E-0316): far better where groups are crossed and when a node fails, but the median within one group is 1 to 2.5 ms higher at 40,000/s, which is still to be worked on. The owner decided to take the locks out there all the same (E-0317). The plan was: order between groups in the server, against the locks on the same build, with #116 and #117 fixed in both. The deciding case is one popular account with partners in **other groups**. If order wins, then try choosing the order (§4) | Whether order replaces locks, and whether arrival order is good enough |
| 6, designed | Move shards, use new nodes, then split automatically (M4): [shards-and-groups.md](shards-and-groups.md) | Whether capacity grows with nodes |

**Order replaces the locks only if**, at equal load up to 80% of what today's version can do:

- it is safe in the simulator;
- one popular account with random partners is at least twice as fast;
- random transfers lose at most 5% of throughput, and their p99 and p99.9 rise by at most 10%;
- point reads, transactions in one group and failover are not measurably worse;
- unrelated work in a group suffers no more from a stalled partner than today.

Then **the lock protocol is deleted**: one mechanism, not two. If not, the other steps stand without it.

## 8. Questions for the owner

1. **The direction:** B, with A as the fallback? It would change three decided items: one group per range (R-REPL-2), how a keyspace gets its range (R-PART-6), and the bound on how long a read waits (R-TXN-7). It also changes R-PART-1 to R-PART-5, R-PART-7, R-TXN-6, R-TXN-9, R-TXN-10, R-API-6, R-API-9 and R-DATA-11, and touches replication logic. Each comes to you for approval when it is due.
2. **May splits (M4) wait** until step 6?
3. **Keyspaces stay whole for now?** A keyspace is then limited to what one group can do, as today. Dividing one needs a decision between global indexes and indexes local to each shard; local ones cannot keep a unique index unique by themselves.
4. **Versions come from the place?** Recommended, as one number then serves versions, reads and change feeds. R-DATA-11 already plans for the commit timestamp to take over. It is known before a transaction runs, so many cores need not wait for a counter. An earlier version of this proposal said that a counter *cannot* stay, because a record could go from version 9 back to 8. That no longer holds, as transactions on one record are now logged in the order of their places, and a counter could be carried along when a record moves. A transaction that writes a record several times gives it one version, as nobody can see the states in between: its operations still run one after another, and all report that version. R-DATA-2, which counts every change, would then count every transaction that changes the record. One of the two reviewers preferred a version for each change.
5. **The limits in §7:** 2 times, 5% and 10%?
