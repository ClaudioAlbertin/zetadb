# Zones and regions: how other databases place copies and leaders

Research note for Zeta, on where to keep copies and leaders when nodes are in several zones or regions (R-HA-1, R-HA-6, R-PART-3). Date: 2026-12-30. Used by [proposals/regions.md](../proposals/regions.md).

**Method.** Facts come from the linked official pages, read on that day by searching their text for the passages in question, not in full. Those marked **[summary]** were only read through a summarising tool. **[unverified]** marks what no page confirmed, **[analysis]** our own reasoning. Nothing was run.

## 1. What each system offers

| System | Copies over regions | Who says where leaders are | If that region fails |
|---|---|---|---|
| CockroachDB | "survive zone failure" (default): voters in the home region. "Survive region failure": 5 copies, 2+2+1, at least 3 regions | A primary and an optional secondary region for each database; a home region for a table or a row | The secondary region takes over, if the database survives regions |
| Spanner, multi-region | Usually two regions with 2 copies each and a third with a witness | A default leader region for each database | Leaders go to the other full region by themselves |
| Spanner, two regions | 3 in each: 2 copies and a witness | The same | Somebody has to switch to one region |
| YugabyteDB | 5 copies, 2+2+1, advised over 3 | An ordered list of preferred zones or regions | Leaders are elected in the next one |
| TiDB | 5 copies, 2+2+1, in "three data centers in two cities" | Placement rules: a primary region, survival preferences | Depends on the rule |
| FoundationDB | At most two regions with data, and "satellites" with only the log nearby | A priority for each data center | Moves to the other region |

### 1.1 CockroachDB
- Surviving a region raises the copies from 3 to 5, as 2+2+1 over three regions, and adds to each write at least the round trip to the nearest region; reads stay as fast ([survival goals](https://docs.cockroachlabs.com/docs/stable/multiregion-survival-goals)).
- The secondary region acts as the primary one if that fails ([overview](https://docs.cockroachlabs.com/docs/stable/multiregion-overview)). It is the second entry in an ordered list of lease preferences; if none can be met, leases go anywhere ([replication zones](https://docs.cockroachlabs.com/docs/stable/configure-replication-zones)) **[summary]**. Whether leases return by themselves is not stated there.
- **"Follow the workload"**, by which leases moved to where requests came from, is off by default and deprecated since v26.3 ([release notes](https://docs.cockroachlabs.com/docs/releases/v26.3)).
- A row can have a home region of its own, and a "global" table is read fast everywhere and written slowly ([table localities](https://docs.cockroachlabs.com/docs/stable/table-localities)) **[summary]**.
- On Kubernetes: one StatefulSet in each region's cluster, with pod addresses that can be reached from the others ([guide](https://docs.cockroachlabs.com/docs/stable/orchestrate-cockroachdb-with-kubernetes-multi-cluster)).

### 1.2 Spanner
From [instance configurations](https://docs.cloud.google.com/spanner/docs/instance-configurations):
- Most multi-region configurations have two regions with two copies each, in separate zones, and a witness region. One has a third region with a full copy instead.
- If the leader region fails, leaders go to the second read-write region automatically.
- With two regions, a write needs both. After losing one, somebody switches to the other, which usually takes a minute. Google does it by itself after up to 45 minutes, as it first makes sure that the region is really gone.
- Clients send read-write transactions to the leader's region directly, which saves round trips ([leader-aware routing](https://docs.cloud.google.com/spanner/docs/leader-aware-routing)).

### 1.3 YugabyteDB
- Advises 5 copies rather than 3: if a leader fails, one in the same region takes over, instead of one in another region ([global database](https://docs.yugabyte.com/stable/develop/build-global-apps/global-database/)).
- Preferred regions have ranks, set with one command (same page). An election takes about 3 s ([region failures](https://docs.yugabyte.com/stable/explore/fault-tolerance/handling-region-failures/)).
- Asynchronous replication between two clusters exists too, and loses what had not arrived ([xCluster](https://docs.yugabyte.com/stable/deploy/multi-dc/async-replication/async-replication-transactional/)) **[summary]**.

### 1.4 TiDB
- Two data centers in one city, under 3 ms apart, and one about 20 ms away: 2+2+1, with leaders only in the first city. If both in the city fail, somebody has to recover from the one copy left, and recent writes may be lost ([deployment](https://docs.pingcap.com/tidb/stable/three-data-centers-in-two-cities-deployment)).
- `SCHEDULE = MAJORITY_IN_PRIMARY` keeps most copies in the primary region, `EVEN` is the default ([placement rules](https://docs.pingcap.com/tidb/stable/placement-rules-in-sql)). With the former, losing that region stops the data **[summary]**.

### 1.5 FoundationDB
- At most two regions hold the data. Copies of only the log can be kept in further data centers near the main one, so that a commit does not wait for the far region ([configuration](https://apple.github.io/foundationdb/configuration.html)). What it promises if the whole area fails was not checked.
- Clients usually see a few seconds of waiting when the region changes. While a data center is away, writes run at about a third of the usual rate, as the logs are kept for it (same page).

## 2. How nodes and clients learn where they are
- Kubernetes labels each node with `topology.kubernetes.io/zone` and `topology.kubernetes.io/region` ([labels](https://kubernetes.io/docs/reference/labels-annotations-taints/)).
- From version 1.35 on it copies these labels to each pod by default; 1.33 and 1.34 have it switched off ([feature gate](https://github.com/kubernetes/website/blob/main/content/en/docs/reference/command-line-tools-reference/feature-gates/PodTopologyLabelsAdmission.md)). A pod can then pass its own labels to its containers as environment variables, without permission to read nodes.

## 3. Distances
Median round trips between AWS regions, in ms, mean of both directions, over the last day ([cloudping.co](https://www.cloudping.co/), its `api/latencies`, read on 2026-12-30). How it measures was not checked; the values may include some processing.

| | Ireland | Frankfurt | Stockholm | Virginia | Ohio | Tokyo |
|---|---|---|---|---|---|---|
| Ireland | 1 | 22 | 37 | 68 | 80 | 204 |
| Frankfurt | 22 | 2 | 24 | 92 | 99 | 232 |
| Virginia | 68 | 92 | 112 | 2 | 13 | 151 |

AWS promises "single-digit millisecond" latency between the zones of a region ([whitepaper](https://docs.aws.amazon.com/whitepapers/latest/aws-fault-isolation-boundaries/availability-zones.html)) **[summary]**.

**Election timeouts.** etcd advises a heartbeat of about one round trip and an election timeout of at least ten ([tuning](https://etcd.io/docs/v3.5/tuning/)).

**Prices.** About 0.02 USD for each GB between many regions, and 0.01 in each direction between zones **[unverified]**: AWS's own page gave no figures to the tool.

## 4. For Zeta **[analysis]**

**Take**
- **2+2+1 over three regions, two of them near each other.** CockroachDB, Spanner, YugabyteDB and TiDB all arrive at it, for the same two reasons: a write waits only for the near region, and a failed node need not keep the leader out of its region.
- **An ordered list of regions for leaders,** stated by a person (CockroachDB, YugabyteDB).
- **Failover by election with three regions, and by a person with two.** Spanner, with all of Google's monitoring, takes up to 45 minutes to be sure in the second case.
- **Sending a request straight to the leader's region** (Spanner). Zeta's clients do that already.

**Do not take**
- **Leaders that follow the workload.** CockroachDB is giving it up, and it is ruled out here (E-0327).
- **A setting for each table, row and partition,** with constraints that can contradict each other (CockroachDB, TiDB). One list per cluster, and another for a group that differs, says the same in most cases.
- **A home region for each row,** for now: it needs shards that split.
- **Satellites and witnesses,** for now. They save disk space, not traffic or time: a write still waits for one of them to store it. Worth another look if the copy in the third region costs too much (P13 in [architecture.md](../proposals/architecture.md)).
