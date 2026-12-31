# Proposal: zones and regions

Date: 2026-12-30, updated 2026-12-31. Status: **approved by the owner on 2026-12-31**, with the answers in §11. [ROADMAP.md](../ROADMAP.md) says what is built.

Builds on [multi-region.md](../research/multi-region.md) (other systems, distances) and on a reading of the code at 4fc54c8, marked **[code]**. The rest is **[analysis]**. The numbers in §2 and §9 are **calculated** from round trips between regions, without the time for disks and processors, which is a few milliseconds at most when a cluster is not busy. No benchmark was run for this.

## 1. In short

> **Three regions, two of them near each other. Five copies: two in the home region, two in the near one, one in the third. All leaders in the home region, beside the application.**

```mermaid
flowchart LR
  APP["application"] -->|"reads, writes"| L
  subgraph H["home region, e.g. Ireland"]
    L["leader<br/>zone a"]
    H2["copy<br/>zone b"]
  end
  subgraph N["near region, e.g. Frankfurt"]
    N1["copy<br/>zone a"]
    N2["copy<br/>zone b"]
  end
  subgraph T["third region, e.g. Virginia"]
    T1["copy"]
  end
  L --> H2
  L -->|"a write waits for one of these"| N1
  L --> N2
  L -.->|"nobody waits for this one"| T1
```

- **Reads** are as fast as in one region: about 1 ms.
- **Writes** take one round trip to the near region longer: about 22 ms between Ireland and Frankfurt, 13 ms between Virginia and Ohio.
- **Losing a whole region loses nothing.** Another region takes over by itself, usually within 1 to 3 seconds. Clients can need up to 5 seconds today to notice (§7).
- **One lost or restarted node** slows things down for some seconds at most. Then the other node at home leads, and all is as before. With three copies, the leader would stay in another region until the node is back.

**Three nodes are the affordable start,** one in each region, best with all three regions near each other (row 3). They survive the loss of a region as well, but a node that restarts at home moves its leaders to another region until it is back. With Ireland, Paris and Frankfurt, reads then take 18 ms and writes 28 ms. Two nodes and `zeta replication 5` later make five of them.

One region with three zones stays the default, and is enough for most applications. Zeta should be spread over regions only if the application has to survive the loss of one.

**This changes the idea this work began with,** one group per region with its leader beside its clients. That idea says where leaders are, not where copies are, and it helps only where data clearly belongs to a region:

- Data that all regions use gains nothing: wherever its leader is, the others are far from it.
- A distant region's own writes stay slow even with the leader beside its clients. In the picture above, a group led in Virginia would need 68 ms for each write, as no other copy is nearer. It takes a second region near that one (§2, row 7).
- Transactions between the groups then cross an ocean.

So: **one home for everything first, and a second home only for data that is used almost only there.** The design allows both.

**What Zeta needs for it** is small, as most parts exist. A node reports its region as it does its zone. An operator names the home region with one command. Leaders and copies are placed by it. Clients choose a node by region. There is one new command, one new variable each for the zone and region of clients, and no new number to tune.

## 2. The constellations compared

Distances: 1 ms between zones, 22 ms Ireland to Frankfurt, 68 ms Ireland to Virginia, 13 ms Virginia to Ohio, 151 ms Virginia to Tokyo. In ms, for an application in the home region, 1 ms from its leader. "Two groups" is a transaction across two groups that are both led there.

| | Constellation | Strong read or scan | Write, or transaction in one group | Two groups | Copies | Copies sent between regions |
|---|---|---|---|---|---|---|
| 1 | **One region, three zones** | 1 | 2 | 3 | 3 | 0 |
| 2 | Three regions far apart, one copy each (Ireland, Virginia, Tokyo) | 1 | 69 | 70 | 3 | 2 |
| 3 | Two near and one far, one copy each | 1 | 23 | 24 | 3 | 2 |
| 4 | **Two near and one far, 2+2+1** | 1 | 23 | 24 | 5 | 3 |
| 5 | Three copies at home, and copies elsewhere that only serve older reads | 1 | 2 | 3 | 3 + 1 for each region | 1 for each region |
| 6 | One group per region, one copy in each of Ireland, Frankfurt and Virginia | 1 | 23, 23 and **69** | see §6 | 3 | 2 |
| 7 | **Two homes on two continents**, each with a near region: Ireland, Frankfurt, Virginia, Ohio | 1 | 23 and 14 | see §6 | 5 | 3 |
| 8 | Two regions, 2+1 | 1 | 2 | 3 | 3 | 1 |

What each survives by itself, without losing an acknowledged write. The pauses are for writes, from the model in §7:

| | Node | Zone | Region | Pause | Afterwards |
|---|---|---|---|---|---|
| 1 | yes | yes | **no**: stops until it is back | 1–2 s | as before |
| 2 | yes | yes | yes | 1–3 s, up to 5 s | already after **one node**. The one in Ireland: Virginia leads, a commit takes 151 ms. The one in Virginia: 204 ms |
| 3 | yes | yes | yes | 1–3 s, up to 4 s | already after **one node**. The one at home: Frankfurt leads, a commit takes 92 ms. The near one: 68 ms |
| 4 | yes | yes | yes | node 1–2 s; region 1–3 s, up to 4 s | after a node: as before, once a node at home leads again (§4). After the home region: Frankfurt leads, a commit takes 92 ms. After the near region: 68 ms |
| 5 | yes | yes | **no**: the copies elsewhere may lack the last moment, and none takes over | 1–2 s | |
| 6 | yes | yes | yes | as 3 | as 3 |
| 7 | yes | yes | yes | as 4 | as 4, for the group led in Ireland. If Virginia is lost, Ohio leads its group, and a commit takes 80 to 99 ms. Losing a whole continent stops its group |
| 8 | yes | yes | only the smaller one; losing the larger **stops** everything | 1–2 s | |

"Commit" is the time from the leader to its majority. An application that is not beside the leader adds its distance to it.

**After losing the home region, three of five copies are left, and one more node down stops the group.** That includes a planned restart. So do not restart nodes then, and if the region will be gone for long, evacuate it (§4).

**Clients in another region** add their distance to the leader to every strong read and write: from Frankfurt in row 4, 22 ms for a read and 44 ms for a write. Reads that may be about a second old are served by their own region's copy in about 1 ms, wherever a region has a copy. In row 7, each group has none in one of the four regions.

**What it costs.** Five copies need two thirds more disk and more work for followers than three, and at least five nodes. A write of 1 KiB sends three copies between regions: at 10,000 writes a second about 30 MB/s, or 80 TB a month. At 0.02 USD per GB **[unverified]**, that is about 1,600 USD.

### Which one to pick

| If | Then |
|---|---|
| losing a region may stop the service until it is back | **1**, one region |
| losing a region must neither lose data nor stop the service | **4**, 2+2+1 |
| the same, but cost matters more than steady latency | 3, with all three regions near each other: a restarted node moves its leaders to another region for a while |
| two continents have data of their own | **7** |
| writes must stay near 1 ms, and a second of lost writes in a disaster is acceptable | a standby region (R-HA-6, Q-24): not designed here, not built |

**Where the third region is.** Far away, it survives more, but writes become slow once one of the near two is lost (68 to 92 ms). If all three are near each other, such as Ireland, Frankfurt and Stockholm, writes stay under 40 ms whatever fails, but a disaster may hit more than one. We recommend a far one where laws on data allow it: the slow phase is short and rare.

**Row 6 was also considered with 2+2+1** for all three groups. The group led in Virginia still writes in 69 ms. Only a near region helps.

### Only two regions

Two regions cannot survive the loss of either one, and no setting changes that. When the connection between them breaks, each side sees the same: the other one is gone. If both went on, they would accept writes that contradict each other. So one side must hold the majority, and if that side is lost, the service stops.

What it does give: the smaller region serves older reads nearby, and has a copy of nearly everything. To go on from it alone, a person would have to decide that the other is gone for good, and accept that the last writes are missing. Zeta has no command for that. **The advice is to put one node in a third region.** It holds a full copy, but no write waits for it.

## 3. What Zeta knows

**A region is learned like a zone.** Each node takes it from `ZETA_REGION`, or on Kubernetes from its node's label `topology.kubernetes.io/region`, on the object it reads for the zone anyway. It reports both to the table of nodes, and shows them in `zeta nodes`, `/status` and `zeta_node_info`.

- **Regions count only once every node has reported one.** Until then, all nodes are one region, so nothing changes for clusters that name none, and nothing moves while a rolling restart introduces them. A node whose label cannot be read keeps the region it last reported. `zeta nodes` shows which ones are missing. (A node without a zone counts as a zone of its own, as today. That errs on the safe side for zones, but for regions it would send clients around the world.)
- **Zones are compared together with their region,** as two regions can both have a zone "a".

**Clients** read `ZETA_ZONE` and `ZETA_REGION` too, unless the application says where it runs (`with_zone`, and a new `with_region`). A client that names neither works as well as one that is far from everything: correctly, and close to the best (§5).

**On Kubernetes** pods carry both labels from version 1.35 on, so an application passes them on with two lines in its manifest and no permissions. Zeta's own nodes go on asking the API server, which works on every version. So nothing needs to be configured in one region.

**Between regions** there is usually one Kubernetes cluster in each. The chart cannot form one Zeta cluster out of those yet: it derives all peers from one StatefulSet. It needs two values: the number of the first node in this cluster, and the list of all nodes. That their pods reach each other is up to the operator, as with CockroachDB. Two things to watch:

- **Restart or upgrade one region at a time.** Kubernetes allows one node down in each cluster and knows nothing of the others, so three upgrades at once can take three of five nodes down.
- **Two clusters must not use the same node numbers.** A node has to refuse to start if another one has its number, and step 8 has to show that it does.

## 4. Homes: leaders and copies

### The one thing an operator says

```
zeta home eu-west-1 eu-central-1
```

**The home is a list of regions, best first.** The first is where leaders should be, the second where they go if that fails. It holds for all groups. A group that differs gets a list of its own:

```
zeta home --group 2 us-east-1 us-east-2
```

- **The owner of a keyspace** names its home when creating it: `home("us-east-1")`. It then goes to a group whose list begins with that region, and creation fails if there is none, naming those there are. A keyspace that names none goes to a group with the cluster's home. An existing keyspace changes its home with `zeta shards move`.
- **Without a home,** leaders are spread over all nodes, as today. In a cluster with several regions, `zeta nodes` then says that a home is missing, because about every keyspace would be led in a region by chance.
- **With three or more regions, the list needs at least two.** The second decides how long writes take, so Zeta should not guess it, and `zeta home` asks for it.
- **How many groups.** One for each node in the home region is enough, so two in the recommended constellation. A new cluster gets one for each node, five here, so the operator sets `groups` to 2 when creating it. More would work, but more transactions would cross groups. When `zeta groups` removes one, its keyspaces go to a group with the same home, and the command fails if none is left.
- **Nodes elsewhere do not lead.** They hold copies, serve scans and older reads to clients near them, and take over. So the two nodes at home do most of the work, and need the processors for it.

### Where copies go

**A region gets at most one of three copies, or two of five.** Then the others are a majority without it. Each region is filled up to that before the next one gets any: first those of the home list, in order, then the others, beginning with the one whose nodes hold the fewest copies. Within a region, copies are spread over zones and then over nodes, as today.

| Copies | Regions | Result |
|---|---|---|
| 3 | 1 | 3, in three zones, as today |
| 3 | 3 | 1+1+1 |
| 5 | 3 | 2+2+1 |
| 3 | 4 or more | 1+1+1: home, near, and one of the others |
| 5 | 4 or more | 2+2+1: home, near, and one of the others |
| 5 | 1 | 5, over its zones, as today |
| 3 or 5 | 2 | 2+1 or 3+2: the rule cannot hold, so the first region gets more, and `zeta nodes` says that losing it stops the group |

**This puts regions before zones.** Two copies can then share a zone while a zone in another region has none, if the home or near region has nodes in one zone only. Both should have two zones.

The order matters: 2+1+1+1 over four regions would survive as much, but with one home node down, each write would wait for a far region.

**Today this can go wrong** **[code]**. Placement looks at zones alone. In a cluster of three regions with three zones each, all three copies of a group can be in one region. And the meta group's voters are chosen without looking even at zones: with six nodes, of which the first three are in one zone, that zone holds three of its five votes. Losing it stops the creation of keyspaces and all repairs, though not reads and writes. The rule above should hold for the meta group too, with the cluster's home.

### Where leaders go, and what happens in a failure

**A group is led by the first of its copies, in the order of its list, that is up and up to date.** Among those in one region, leaders are spread evenly over nodes, and then over zones.

```mermaid
stateDiagram-v2
  direction LR
  A: Leader in Ireland
  B: Leader on the other node in Ireland
  C: Leader in Frankfurt
  D: Leader in Virginia
  A --> B: node lost
  B --> A: node back and up to date
  A --> C: region lost
  C --> A: region back and up to date
  C --> D: only as long as Frankfurt cannot lead
  D --> C: Frankfurt can lead again
```

- **An election chooses whoever is first,** which may be Virginia, even if only a node in Ireland was lost. A leader that is not the first choice hands over once it has led for three election timeouts, about 3 seconds, as today. So for some seconds after any failure of a leader, reads can take up to 68 ms and writes up to 160 ms.
- **When the home region returns,** its nodes catch up first, and then the leaders go back by themselves. Requests then wait for about 0.1 s, as in a planned restart. To keep them where they are, swap the two regions in the list.
- **Planned restarts follow the list too.** Today, a node that shuts down hands over to whoever has the most of the log, which can be Virginia **[code]**.
- **If the connection to the home region comes and goes,** leaders go back and forth with it, every few seconds at worst, and each time requests wait. `zeta_group_away` shows it, and the operator puts another region first.
- **Nothing here looks at load.** The same failure always has the same result.
- **If the home region is cut off but alive,** the others go on without it. Clients within it get no strong reads and no writes until it is connected again, only older reads.
- **If it is gone for good,** `zeta region evacuate eu-west-1` removes its nodes, as `zeta zone evacuate` does for a zone. If the regions left have nodes without a copy, those get one. In a cluster of five nodes there are none, so each group goes on with three copies, two in Frankfurt and one in Virginia. It then survives the loss of a node again, and writes in about 2 ms, but no longer survives the loss of Frankfurt. For that, add nodes in a third region.

**Two flaws today stand in the way** **[code]**:

- A leader hands over only to the first node on its list. If that one is down, it does not look at the second.
- It hands over only while that node has every entry. Under steady writes, a node 22 ms away always lacks the newest ones, so leaders would probably never return to their home. Nearly up to date has to be enough: during a hand-over, the leader takes no new writes, so the node soon has the rest.

**A hand-over that fails must stay rare.** It holds up writes for about a second, and the leader answers no read from its lease until the next term, so each costs a round trip to the near region **[code]**. So the leader hands over only to a node that answered its last heartbeats, waits three election timeouts again after a failure, and then begins a new term to get its lease back. It also follows only a table of placements as new as the one that the other node knows, or two nodes could hand a group to each other.

**What we do not offer:** a zone as the home. Between zones there is about 1 ms, applications usually run in all of them, and what comes after a lost zone would need a rule of its own.

## 5. Reads and scans

### Which node gets a scan

Since #270, clients send strong scans to all copies in turn, in their own zone first. A node that does not lead asks the leader up to where it must read. The guarantee is right, but if a client has no copy in its zone, or does not say where it is, its scan can go to another continent and ask back from there (#272).

**The rule:** send it to the copies in turn that are

1. in the client's zone; if there are none,
2. in the client's region; if there are none,
3. in the leader's region.

```mermaid
flowchart LR
  S["scan"] --> Z{"a copy in<br/>my zone?"}
  Z -->|yes| A["there"]
  Z -->|no| R{"a copy in<br/>my region?"}
  R -->|yes| B["there, in turn"]
  R -->|no| C["the leader's region,<br/>in turn"]
```

**It normally crosses between regions no more often than asking the leader itself would.** The exception is a copy that has not caught up in time: it sends the scan on to the leader, which is a second crossing. In cases 1 and 2, the client's node asks the leader instead of the client, over the same distance. In case 3, the client makes the trip, and the question stays within the leader's region. The records themselves come from nearby in cases 1 and 2, which counts for large scans. Within a region all copies still share the work, which is what #270 gained: up to twice the scans.

**The price:** in the recommended constellation, the strong scans of an application at home run on the two nodes there, not on all five. Scans that may be a little old do as well. If that is not enough, add nodes at home.

Nothing is measured or switched, so the same scan always takes the same way. In a cluster that names no regions, all is as today.

- **#272 is then solved for clusters over several regions.** It stays for zones of one region that are unusually far apart, such as the 10 ms measured there. Rule 1 avoids it for clients that name their zone, if it has a copy.
- **Older reads and change feeds** follow the same rule. **Strong reads of single records** go to the leader, as today.
- **Within one region,** a client in a zone without a copy pays up to one trip between zones more, about 1 ms. It gets that back when the cluster is busy.

### Scans wait for writes they need not see

*Built (#277), with one difference: a read takes the present time first, and the earlier one only if it would have to wait. SPEC R-TXN-7 has the rule. The rest describes how it was before.*

A strong scan takes the present time and then waits for every write of its group that is under way at that moment **[code]**. On a busy group there always is one, so each scan waits for about one commit. In one region, that is hardly noticed. Between regions, it is 22 ms or more, even at the leader. The same holds for a strong read of a record that is just being written.

**A strong read should instead go by the latest write that a client can have seen.** Writes that no majority has yet were shown to nobody, so leaving them out is correct (R-CONS-1). The rule:

1. The leader takes the place, in the order of all transactions, of the latest write in its log that a majority has.
2. It waits for everything at or before that place that is still open, and then reads as of it.

If all writes stay within the group, everything before that place has a majority as well, and nothing is left to wait for. **Three cases still wait,** and need care:

- **A transaction across groups** that a majority has, but whose outcome is not known yet. It may have been confirmed through the other group.
- **A write that stands behind such a transaction on the same record.** It keeps its earlier place, though it is logged later. A read that did not wait for it would return a state that changes afterwards.
- **A transaction whose place is not agreed yet,** if the time reserved for it here is at or before the place of the read.

If a record has expired since that place, the read takes the present time, as today.

"Has a majority" is the right test, and "finished at the leader" is not: a follower can apply a write and show it to a client before the leader has. A strong read would then return less than an older one just did.

**This changes a decided item:** R-TXN-7 says that a strong read takes the present time, or a little earlier if nothing changed since. R-TXN-6 allows it already, asking for a time "later than any place that may have been acknowledged". As it touches the core guarantee, the simulation has to show it with all the cases above, before it counts. Without it, the rest of this proposal works, and scans of busy groups take a commit longer.

### What was rejected

- **An option on each scan** to send it to the leader (an idea in #272). Every application would have to know about distances.
- **Clients that measure** which node is nearest. The way would change with the weather in the network.
- **All scans to the leader,** as before #270. That halves the scans a busy cluster can do.

## 6. Transactions across groups

If two groups are led in different regions, their leaders first agree on a time, one round trip between them, and then both log, each with its own majority. So a transaction takes **the round trip between the two leaders, plus the slower of the two writes**. For a client beside one of them:

| Homes | Own group only | Other region's group only | Both |
|---|---|---|---|
| Ireland and Virginia, each with a near region (row 7) | 23 or 14 | 81 or 90 | **91** |
| the same without Ohio (row 6) | 23 or 69 | 90 or 136 | **137** |

"Both" holds if the near leader coordinates. Today, the leader of the first group that the transaction names does. If that is the distant one, it takes 158 ms instead of 91 (step 9).

*Built (2026-12-31): a client that knows its region sends such a transaction to a leader there.*

- **It costs hardly more than writing to the other region alone.** What is expensive is that the data is there.
- **Records in it are held up.** Until it is decided, a strong read or write of the same record waits, also of clients that are near. So a record that many use, such as a total or a stock level, should not be part of such transactions often.
- **A node coordinates at most 1,024 of them at once** **[code]**, so about 11,000 a second at 91 ms. More than that wait, and are refused if it lasts. That should be enough for transactions that are meant to be rare.
- **Scans may wait as well,** if anything after the transaction was already confirmed.

**How to lay out data:**

1. What is used together in transactions belongs in groups with the same home.
2. What all regions share, such as accounts, belongs in one home. Other regions read it from their own copy where a second of delay is fine.
3. Only data used almost only in one region gets that region as its home.
4. `zeta shards report` shows which keyspaces are used together and whether they cross.

**One table whose rows belong to different regions** is not possible: a keyspace is in one group, so it has one home. That needs shards that split, which is on hold. Without them, use one keyspace for each region, such as `orders_eu` and `orders_us`. The application picks one by the customer's region. It then has to scan both for a list of all orders, and a unique index holds only within each. Transactions across both work.

**What the client should do better:** send such a transaction to a leader in its own region, if one of the groups is led there. That saves one trip between the regions, 68 ms here.

## 7. Timeouts and leases

**The present times fit, and need no setting.** A heartbeat every 0.2 s, an election after 1 to 2 s without one, a lease of about 0.7 s, renewed from 0.3 s on **[code]**:

| What | Holds up to a round trip of | In the recommended constellation |
|---|---|---|
| The lease is renewed before it ends, so strong reads need no other region | about 300 ms to the nearest majority | 22 ms, 92 ms after losing the home region |
| The leader logs in advance up to which time it may number writes, so that a new leader starts above it. Writes do not wait for that | about 150 ms to the nearest majority | the same |
| Elections: a vote takes two round trips, far below 1 s | about 150 ms | 92 ms |

Beyond that nothing breaks; requests then wait for a round trip more now and then. Transactions between leaders more than 100 ms apart also send a few needless reminders.

**How long a failure takes.** From a small model of the election (20,000 runs each, times as above, no disks, no lost messages; it is not Zeta's simulator):

| Lost | Half within | 95 % within | 99 % within |
|---|---|---|---|
| A node, all in one region | 1.2 s | 1.7 s | 1.9 s |
| The leader's node, 2+2+1 | 1.2 s | 1.7 s | 2.6 s |
| The home region, 2+2+1 with Virginia | 1.4 s | 2.9 s | 3.4 s |
| The home region, 2+2+1 within Europe | 1.2 s | 1.7 s | 2.6 s |

Within a region the target of 2 s (R-HA-3) is just about met; the two kills measured on 2026-12-30 took 2.1 and 2.2 s until all requests went through again (single runs, #198). Across regions it is not always, as two nodes far apart more often stand for election at the same time and block each other. **We propose a target of its own for the loss of a region: 5 s.** Shorter timeouts would make it faster, but then a hiccup between regions could cause an election.

**Clients can need longer than the election** **[code]**. A region that vanishes closes no connections. A client gives one up only when a call on it ends, and a call waits for its own timeout, 5 s unless set otherwise. Until then, new calls join it. So clients in the regions left can wait up to about 5 s, and their calls then end without a known outcome. **A client should give a connection up as soon as it has been silent for too long,** while calls still wait on it. That also helps in one region, when a machine disappears. The limit is 1 s today, and stays.

**Two waits should follow the distance:**

*Both built, and clients leave a silent node (#276). SPEC R-HA-7 and ARCHITECTURE, "Snapshots", have how. The rest describes how it was before.*

- A node with a scan waits up to 0.2 s to catch up with the leader. It should wait that long beyond the time the leader's answer took, or at 150 ms it gives up when it is nearly there.
- **Copying a group to a distant node is slow, and can fail for good** **[code]**. One piece of 1 MiB is under way at a time, so each costs a round trip: 100 GB take at least 0.6 hours at 22 ms and 1.8 hours at 68 ms. The leader keeps at most 2 GiB of log meanwhile. If the group writes more than about 300 KiB a second at 68 ms (1 MiB at 22 ms), the copy is too old when it arrives, and starts again. Until that is built, a larger `--follower-log-size` helps. **Several pieces have to be under way at once.** Without this, a lost node in a distant region might never be replaced.

## 8. What people see

**Settings and commands**

| New | Who sets it | Default |
|---|---|---|
| `ZETA_REGION` on nodes | Kubernetes, or the operator elsewhere | none: one region |
| `ZETA_ZONE`, `ZETA_REGION` for clients, or `with_region` | the application's manifest | none |
| `zeta home REGION...`, with `--group N` for one that differs | the operator, once | none: leaders spread evenly |
| `home(...)` when creating a keyspace | the application | the cluster's home |
| `zeta region evacuate` | the operator, after losing one for good | |
| Two chart values, the first node's number and the list of all nodes | the operator, for a cluster over several Kubernetes clusters | one cluster |

The five copies are `zeta replication 5`, and the two groups `zeta groups 2`. Both exist, and both can be set when the cluster is created.

**Is data led in the wrong region?** Clients say in one of 16 requests which region they are in, and nodes count those. The report gets one more part:

```
Where requests come from:

KEYSPACE    LED IN       FROM
  orders    eu-west-1    us-east-1 91 %, eu-west-1 9 %
  accounts  eu-west-1    eu-west-1 97 %, us-east-1 3 %

  orders is used mostly in us-east-1. Group 2 has its home there:
  zeta shards move orders 2
```

It says so whenever another region sends more requests than the one that leads. If no group has its home there, it names the command that gives one a home. **Zeta moves nothing by itself.**

**Metrics,** both for alerts:

- `zeta_group_away{group}`: 1 while a group is led outside the first region of its home. After a failure that is expected; if it lasts, a node at home cannot catch up.
- `zeta_group_survives_region{group}`: 0 if losing one region would stop the group, by where its copies are and which are up.

`zeta nodes` shows the same in words: regions, homes, which groups are away, and which would not survive the loss of a region. How long commits wait for other nodes is in `zeta_request_stage_duration_seconds` already.

## 9. What gets better

An application in Ireland, five nodes and five copies as 2+2+1 over Ireland, Frankfurt and Virginia, five groups. Calculated means over all groups, in ms:

| | Today | With this proposal |
|---|---|---|
| Strong read | 23 | 1 |
| Write | 54 | 23 |
| Strong scan, client names no zone | 56 | 1 to 2 |
| Strong scan, a copy in the client's zone | 24 | 1 to 2 |
| Added to a scan while the group is being written to | 22 or more | 0, unless a transaction across groups is open |

Today's figures are high because leaders are spread over all three regions: a fifth of the groups is led in Virginia, where a write takes 136 ms.

**In one region with three zones,** little changes, as little is lost there. Scans on busy groups no longer wait for a commit. Clients learn their zone by themselves. The meta group survives the loss of any zone.

## 10. Steps

In order of benefit (step 10 may come at any time), after the first, which the others need. Each is one pull request, with its changes to the spec, both clients and the documents. "Gated" marks what needs the owner's approval: it changes a decided item, touches consensus, membership, leases or failover, or adds a setting.

| Step | What | Gated | Done when |
|---|---|---|---|
| 1 | **Regions are known.** Nodes learn their region, and clients their zone; clients need theirs only in step 4. Shown in `zeta nodes`, `/status`, metrics. | yes, setting | A cluster shows its regions; a client on Kubernetes 1.35 needs only the manifest |
| 2 | **Homes and leaders.** `zeta home`, the home of a keyspace, leaders by the list, also in planned restarts; the flaws of §4 | yes | The simulation loses and returns regions under constant writes, leaders end where the list says, and failed hand-overs do not repeat at once. For this, its nodes get regions with set distances between them |
| 3 | **Copies by region,** the meta group's voters too; `zeta region evacuate`; `zeta_group_survives_region` | yes | In the simulation, losing any one region of three stops no group |
| 4 | **Scans by region** (#272) | no | Both clients' tests show the three cases |
| 5 | **Strong reads do not wait for writes that nobody can have seen** | yes | The simulation covers each case of §5, also a follower that is ahead of its leader, and fails if one is left out |
| 6 | **Copies over long distances,** several pieces at once; the scan's wait | yes | In the simulation, a node 150 ms away takes over a group that is being written to |
| 7 | **The report** of where requests come from, `zeta_group_away` | no | It names a keyspace led in the wrong region |
| 8 | *Waits.* **The chart** over several Kubernetes clusters; the guide "Over several regions" | yes, setting | One Zeta cluster over three local Kubernetes clusters |
| 9 | **The near leader coordinates** transactions across regions | no | A test counts the trips |
| 10 | **Clients give up silent connections** at once (§7). Useful in one region too, and independent of the rest | no | In both clients' tests, a node that falls silent holds calls up for little more than 1 s |

**Do not recommend several regions to users before steps 1 to 4, 6 and 10,** nor without a private network between them: Zeta has no encryption or authentication yet (Q-8).

**One measurement** is worth making after step 5, in Docker with added delay as on 2026-12-30: reads, scans and the mixed workload with 22 ms and 68 ms between nodes, 20 s each, and three kills of the home region, timed from a client. It would confirm §9 and settle the target of 5 s. #273 should be understood before, as it may distort the result: in the same run, Postgres' reads, which ask no other node either, also had single ones of up to 6.5 ms. So the simulated delay may play a part.

## 11. Decisions

**The owner's answers, 2026-12-31:** yes to 1 to 6, but for the chart over several Kubernetes clusters (step 8), which waits. 7 stays open: a standby region that may fall behind a little would need a way for a person to switch to it, which is a design of its own. 8 is not built now.

| | Question | Recommendation |
|---|---|---|
| 1 | **Which constellation do we recommend and build for?** | 2+2+1 over three regions, two of them near, with one home. One region with three zones stays the default |
| 2 | **Homes:** an ordered list of regions for the cluster, another for a group that differs. Leaders go there, and return by themselves after a failure | Yes. It changes the principle that every node leads (R-PART-3, R-REPL-2, SPEC §1.2): with a home, only its nodes do. It also changes R-PART-5 (who gets the lead, and when) and the decided R-PART-6 (which group a new keyspace goes to) |
| 3 | **Copies:** no region may hold so many that losing it stops a group, as far as there are enough regions. Also for the meta group | Yes. It puts regions before zones in R-HA-1, and copies are no longer spread evenly over all nodes (R-PART-7). It changes who votes in the meta group, which is in the decided R-PART-6 |
| 4 | **Strong reads** as of the latest write a client can have seen, instead of now | Yes, once the simulation shows it. It changes the decided R-TXN-7, and R-HA-7 with it |
| 5 | **Time to recover** from losing a region: 5 s as clients see it, next to 2 s within a region (R-HA-3) | Yes. No setting for timeouts |
| 6 | **New settings:** the region of nodes, zone and region of clients, two chart values. The latter also change how a cluster is founded, which goes by one StatefulSet today (R-K8S-1, R-K8S-6) | Yes. All are optional in one region |
| 7 | **Standby regions** with about a second of loss (R-HA-6, Q-24) | Leave open. 2+2+1 meets the goals for the loss of a region (SPEC §1.2) without loss. A standby is for those who have only two regions, or cannot accept slower writes |
| 8 | **Groups kept wholly within one region,** for fast writes, or where data must not leave a country | Not now. One Zeta cluster in each region does it today, without transactions between them |

Which node gets a scan (§5) needs no decision under our rules. It changes R-CONS-3 and R-WIRE-2, and what #270 introduced on the same day.

## 12. What was set aside

- **Leaders that follow the requests.** Nothing adapts to use by itself (E-0327), and CockroachDB is giving it up.
- **No leaders at all.** With the application in one region, it would save nothing: a write needs the near region either way.
- **Constraints for each keyspace,** as in CockroachDB and TiDB. A list of regions says the same in most cases and cannot contradict itself.
- **The home worked out from the distances** that nodes measure. Where the application runs is not in them.
- **Elections that prefer nodes at home,** by letting others wait longer. It would avoid the slow seconds after a failure, but makes the loss of the home region last longer, and changes elections. Look at it again if the measurement shows that those seconds matter.
- **2+1+1+1 and 3+1+1.** The first waits for a far region as soon as a node restarts. The second writes in 2 ms but stops if the home region is lost.
- **Copies that only serve older reads,** in further regions. They help only with more than three regions, and would be a new kind of copy to place, count and explain. Wait until somebody needs one.
- **A third copy with only the log,** to save disk space in the third region. It saves neither traffic nor time (P13 in [architecture.md](architecture.md)).
- **Timeouts worked out from measured round trips,** as ROADMAP.md suggests. The present ones hold up to the distances above.
- **One leader sends to one node of each region, which passes it on.** It saves one of three transfers between regions, and adds a way for replication to fail. Look at it again if traffic turns out to matter.
