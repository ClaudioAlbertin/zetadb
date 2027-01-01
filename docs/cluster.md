# Running a Zeta cluster

This guide covers running Zeta as a single node, as a cluster of
machines you manage yourself, and on Kubernetes with the Helm chart. It
then covers day-to-day operation: health, metrics, restarts, upgrades,
growing the cluster and replacing a lost disk.

Zeta is early software. It has no backups yet (SPEC Q-19), so do not
yet keep data in it that exists nowhere else.

## What a node needs

- **One binary**, `zeta-server`, built with
  `cargo build --release -p zeta-server`, or the container image. CI
  publishes it as `ghcr.io/claudioalbertin/zetadb`: tag `main` for the
  latest build of the main branch, and `X.Y.Z` for each release,
  each for linux/amd64 and linux/arm64. To build it yourself:

  ```bash
  docker build -f deploy/Dockerfile -t zeta:dev .
  ```

- **One data directory** on a durable disk. By default every write is
  fsynced before it is acknowledged, so the disk's sync latency is the
  floor of write latency: local NVMe is best, network block storage
  works. `--ack memory` trades that guarantee for speed (below).
- **Two ports**: 7400 for clients and peers (one framed protocol for
  both), and the admin endpoint on the client port plus 1000 (8400),
  for health checks, metrics and a status page.
- **A clock that runs at the right speed**, within 1% of real time, as any
  ordinary machine's does. Strong reads rely on it, and nothing detects a
  clock that is further off. Clocks of different nodes need not agree.

Zeta is designed to need no tuning. What requests may take in memory is
limited, and so is the log a node keeps in memory
(`--follower-log-size`); beyond that, memory grows slowly with the data
stored (1-2% of it with values of 1 KiB, more with keys over 4 KiB). The setting that trades
memory for speed is the block cache (`--cache-mb`, 256 MiB by default).

## A single node

```bash
zeta-server --listen 0.0.0.0:7400 --data /var/lib/zeta
```

Or in a container, with nothing to build:

```bash
docker run -d --name zeta -p 127.0.0.1:7400:7400 -v zeta:/data \
  ghcr.io/claudioalbertin/zetadb:main
```

A single node is one replica of every group. It is durable on its own
disk but has no failover. Use it for development and tests. It has one group, which is best for a single node, and it can
[grow](#routine-operations) into a cluster later.

## A cluster you manage yourself

Run three nodes, ideally in three availability zones. Give each its id
and the full list of peers, itself included, in the same form on every
node:

```bash
# on host1, host2 and host3, with --id 1, 2 and 3 respectively
zeta-server --listen 0.0.0.0:7400 --data /var/lib/zeta \
  --id 1 --peers 1=host1:7400,2=host2:7400,3=host3:7400
```

The nodes find each other, form the cluster and elect a leader for each
group. Clients connect to any of them. A cluster of three survives the
loss of any one node, or of one zone, without losing an acknowledged
write.

The first start needs every node: none serves until all have agreed to form
the cluster with the same peers and settings. If one of them is gone for good
by then, start another with its id and an empty data directory.

To try a cluster on one machine, give each node its own port and data
directory. From a clone of the repository, this starts three in the background:

```bash
cargo build --release -p zeta-server
peers=1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403
for id in 1 2 3; do
  cargo run --release -p zeta-server -- --listen 127.0.0.1:740$id \
    --data /tmp/zeta-cluster/n$id --id $id --peers $peers &
done
```

Clients connect to `127.0.0.1:7401`. To stop the nodes:

```bash
pkill -f zeta-cluster/n
```

Options that count when the cluster is created (set them the same on every
node):

| Flag | Default | Meaning |
|---|---|---|
| `--groups N` | as many as nodes | How many groups keyspaces are spread over, each with its own leader. One for each node is best for most: every node leads one, and more would only make more transactions cross groups. With a [home](#regions), one for each node in its first region is enough. It counts when the cluster is created, so tell all nodes that found it the same, or none of them; after that, [`zeta groups N`](#routine-operations) changes it. Each new keyspace goes whole to the group holding the fewest, and [`zeta shards move`](#routine-operations) moves it to another. At most 1,022. |
| `--replication-factor N` | 3 | On how many nodes each group is kept, or on all of them if there are fewer. It counts when the cluster is created; after that, [`zeta replication N`](#routine-operations) changes it. With 3, any one node may be lost; with 5, any two. More nodes than that spread the groups between them: see [more nodes than replicas](#more-nodes-than-replicas). |
| `--changes on\|off` | on | Whether a keyspace created without saying keeps a change feed. |
| `--cdc-retention DURATION` | 24h | How long change feeds keep deletions, e.g. `90m`, `7d`; at least `1m`. A consumer away longer gets `CursorExpired` and reads the whole state again. |
| `--cdc-retention-size SIZE` | none | About how much the deletions kept may take on each node, before compression, e.g. `10GiB`; the oldest go first. A deletion takes about twice its key and 60 bytes. With both settings, whichever keeps less applies; with this one alone, there is no limit in time. The last minute is always kept, and a node can be over the size for a while: the clean-up passes the feed's entries for live records too, so the first one after a large load takes longest. `zeta_change_feed_deletion_bytes` shows what they take, and `zeta_change_feed_oldest_deletion_seconds` how far back they go. |

Other flags:

| Flag | Meaning |
|---|---|
| `--log-dir DIR` | Keep the replication log on a separate volume, so the storage engine's background writes do not slow the log's fsyncs. The log directory and the data directory belong together; move or delete them together. Both carry the same random store id, and a node refuses a pair that does not match. |
| `--admin ADDR` or `--admin off` | Where the admin endpoint listens, instead of the client port plus 1000. The chart's probes need it, so keep it on under Kubernetes. |
| `--cache-mb N` | Block cache size. |
| `--max-key-size SIZE` | The longest key a client may store, primary or index, once encoded, e.g. `512B`, `4KiB`; 1 KiB by default, at most `65535B` (the most a record can hold). Each index entry of a record repeats its primary key, and every write of a record writes all its index keys again. Give every node the same; it can change with a rolling restart. After lowering it, records with longer keys can still be read, deleted and given another time to live, but a write that names a longer key is refused. |
| `--max-value-size SIZE` | The longest value a client may write, or compare with in a condition, e.g. `512KiB`, `2MiB`; 1 MiB by default, at most 1000 MiB (the most a protobuf message can carry with an equally long value to compare). The largest request and the memory for waiting requests grow with it. Give every node the same. It can change at any time with a rolling restart; until every node has it, a write near the limit may be taken by one node and refused by another. Lowering it leaves longer values that are already stored readable. A large value is copied several times in memory on each node, and holds up everything behind it on its connections, heartbeats between nodes included: one that takes longer than about a second to send can make the cluster change leaders, and never get through. Clients may need a longer deadline than 5 seconds. |
| `--peer-service SVC --cluster-size N [--pod-name NAME]` | Instead of `--id` and `--peers`, for a StatefulSet: the node's id and its peers' addresses follow from the pod's name (by default `HOSTNAME`) and the headless service. The chart sets these. |
| `--ack disk\|memory` | What a write waits for before it is acknowledged. `disk` (the default): a majority of nodes has fsynced it, so no acknowledged write is ever lost. `memory`: a majority holds it in process memory, and each node writes and fsyncs it as soon as it can, at most about 1280 log writes behind (`zeta_log_unsynced_bytes`); from 512 behind, new writes are slowed (the stage `pacing` of `zeta_request_stage_duration_seconds`). Writes are much faster. A graceful stop (SIGTERM, as in a rolling restart) writes everything to disk first, waiting up to 5 seconds, and records that in a `CLEAN` file in the data directory; it loses nothing unless the disk fails to answer in time, when the next start is treated as unclean. Acknowledged writes can be lost when a majority fails at once and at least one of those nodes stops uncleanly (a crash, an OOM kill, `kill -9`, a power loss): with three nodes, one node crashing while another is down or cut off. After an unclean stop, a node takes no part in elections until it has caught up from the leader, and reports not ready meanwhile; if it hears from no leader for ten election timeouts it votes again, so that a cluster most of whose nodes crashed can recover, accepting the loss. Use the same value on every node: a write is only as safe as the majority that acknowledged it. Provisional: it is meant to become a per-keyspace choice. Not in the Helm chart yet. |
| `--trace-collector URL` | Send [traces](#traces) to the OpenTelemetry collector at this address, e.g. `http://collector:4318`; none by default. |
| `--log-level LEVEL` | Write [log](#logs) lines of this level and above: `error`, `warn`, `info` (the default) or `debug`. |

What a node takes on, and how long it keeps things. The defaults suit most
clusters; nodes may differ while you change them with a rolling restart:

| Flag | Default | Meaning |
|---|---|---|
| `--max-connections N` | 4096 | Client connections. A client keeps one to each node it talks to. A further one is told `Overloaded` and closed. Connections between nodes do not count. |
| `--max-requests N` | 16384 | Client requests the node works on at once; further ones fail at once with `Overloaded`. Each takes about 300 bytes of memory per CPU core, reserved at the start. |
| `--max-requests-per-connection N` | 1024 | Requests of one connection the node works on at once, with those whose answer waits to be sent; it reads no more from the connection until an answer goes out. |
| `--max-waiting-size SIZE` | 256MiB | Memory for writes waiting for their turn, or room for two of the largest requests if that is more; further writes fail with `Overloaded`. |
| `--max-feed-reads N` | 4 | Pages of change feeds read at once. Clients try again shortly. More serves more consumers, at the expense of other requests. |
| `--write-buffer-size SIZE` | 64MiB | Writes collected in memory before they are written out as sorted files. A larger one writes less to the disk in all, takes a few times its size in memory, and makes a restart take longer. |
| `--large-value-size SIZE` | 512B | At least 25B. Values at least this long are kept in files of their own, apart from the sorted files with the keys. That writes much less to the disk where records are overwritten, and costs reads and scans a second look-up. More than any value you store keeps everything together. It applies to what is written from then on; values already stored stay where they are. |
| `--follower-log-size SIZE` | 1GiB | Log a node keeps for followers that are behind, all its groups together. A follower further behind gets a copy of the whole group instead. The log is held in memory too, and may grow past this: what was written since the last checkpoint comes on top, and while such copies are sent, each of those groups may keep up to twice this for itself. With less than the write buffer, that is written out earlier. |
| `--history DURATION` | 30s | How long overwritten and deleted versions are kept, for reads `AsOf` a timestamp and for scans; at least `10s`. Longer takes more disk where records are overwritten often. |
| `--scan-idle-timeout DURATION` | 1m | How long a scan's snapshot is kept after its last page. |
| `--scan-max-age DURATION` | 1h | How long a scan may take in all. While it runs, no version newer than its snapshot is removed from the disk. |

Sizes are written `512B`, `512KiB`, `64MiB`, `2GiB`, and durations `30s`, `5m`,
`1h`, `7d`.

A node learns its zone and its region from the environment variables `ZETA_ZONE`
and `ZETA_REGION`, or under Kubernetes from its node's labels
`topology.kubernetes.io/zone` and `topology.kubernetes.io/region`. It
shows both on `/status` and as labels of `zeta_node_info` in its metrics.
Zones decide where replicas go (see
[more nodes than replicas](#more-nodes-than-replicas)). A node that cannot tell its zone
or region keeps the one it last reported in `zeta nodes`, but one that reports another
zone and no region has none from then on. To correct a wrong one, set the variable to the
right one. With both variables set, a node does not ask Kubernetes. [Regions](#regions)
decide where groups are led and where replicas go, and scans stay in one if they can.

Run the process under a supervisor that restarts it (systemd, for
example). It stops gracefully on SIGTERM: it hands leadership of its
groups to a peer first, so clients see no errors.

### More nodes than replicas

A cluster may have more nodes than each group has replicas. Of five nodes
with the default factor of 3, each then holds three fifths of the groups, so
the cluster stores and serves more than three nodes could. Clients need not
know: every node serves every request, and passes on what it does not hold.
With `R` groups and a factor of `F`, up to `R × F` nodes hold data, and `R` lead
writes: 9 and 3 for a cluster created with three nodes. The number of groups does not
grow by itself when you add nodes: [`zeta groups N`](#routine-operations) changes it.

Replicas spread by themselves, one at a time, when nodes are
[added or removed](#routine-operations): every node gets about as many, and if
nodes report zones, each group has its replicas in different ones, as
far as there are enough. A node that is only down keeps its replicas, as it
usually comes back: Zeta makes no new copies until you remove it. Only a replica
still on its way to it goes elsewhere, after a minute.

## Kubernetes

The Helm chart in `deploy/helm/zeta` runs a cluster as one StatefulSet:

```bash
helm install zeta oci://ghcr.io/claudioalbertin/charts/zeta --version 0.0.0-main
```

CI publishes the chart along with the image, and each chart installs the
image it was published with: version `0.0.0-main` the latest build of
the main branch, and `X.Y.Z` that release. Without `--version`, Helm takes
the newest release; there is none yet. Set `image.repository` and
`image.tag` to use an image of your own. From a clone of the repository,
`deploy/helm/zeta` works in place of the address, with
`--set image.tag=main`. On a local cluster with
one machine, add
`--set spread.zones=ScheduleAnyway,spread.nodes=ScheduleAnyway`, or the
pods are not all scheduled.

Clients connect to the Service `zeta.<namespace>.svc:7400` (in general
`<release>-zeta`, or the release's name if it contains "zeta"). For now
clients must run in the same namespace: nodes tell clients where
leaders are by the pods' short names (`zeta-0.zeta-peers`), which
resolve only there. Clients outside the cluster are not supported yet.

The chart sets up:

- a **StatefulSet** whose pods derive their id and peers from their own
  names, so no address list is needed;
- a headless **peer Service**, which publishes pods before they are
  ready (no node can be ready before a majority of nodes runs);
- a **client Service**;
- a **PodDisruptionBudget** of one, so drains and upgrades take down
  one node at a time and every group keeps a majority;
- **topology spread**: pods spread evenly over zones, and at most one per
  node;
- a **ServiceAccount** allowed to read nodes and nothing else, so each
  pod can read its node's zone and region labels;
- **probes** on the admin endpoint (below).

Values:

| Value | Default | Meaning |
|---|---|---|
| `replicas` | 3 | Nodes. Can grow, never shrink (the chart refuses). |
| `storage.size`, `storage.className` | 10Gi, the cluster default | Each node's volume. |
| `groups` | empty: as many as `replicas` at creation | Counts at creation; the chart refuses a change. Later, `zeta groups N` changes the number. |
| `replicationFactor` | 3 | On how many nodes each group is kept. It counts when the cluster is created, and the chart refuses another later: [`zeta replication N`](#routine-operations) changes it. |
| `changes` | true | Change feeds on by default for new keyspaces. |
| `cdcRetention` | unset (24h) | How long change feeds keep deletions (`--cdc-retention`). |
| `cdcRetentionSize` | unset (no limit) | How much they may take on each node (`--cdc-retention-size`). |
| `maxValueSize` | unset (1 MiB) | The longest value, e.g. `2MiB` (`--max-value-size`). |
| `settings` | none | Any other flag of the server by its name without the dashes, e.g. `max-connections: 10000` or `history: 5m`. |
| `spread.zones`, `spread.nodes` | DoNotSchedule | Set to `ScheduleAnyway` on a single-zone or single-node test cluster. |
| `resources` | none | Requests and limits for the pods. |

`scripts/k8s-smoke.sh` tests the chart on a local Kubernetes cluster.
It runs a workload through a rolling restart, the loss of a leader, the
loss of a volume and a scale-up, and checks that no request failed.

## Health and monitoring

The admin endpoint (port 8400) answers plain HTTP:

| Path | Answers |
|---|---|
| `/healthz` | 200 while the process runs. It never checks replication, so a slow or cut-off node is not restarted for it. Use it for liveness. |
| `/readyz` | 200 once the node has caught up since it started, knows every group's leader, and has back every replica it lost with its data (a node that replaced a lost disk is not ready until every group has a new replica for the one it lost; one that was added does not wait for the replicas it takes over), and with `--ack memory` has recovered from an unclean stop; 503 with the reason otherwise. Use it for readiness, and to wait between restarts. |
| `/metrics` | Prometheus metrics. [deploy/observability](../deploy/observability/README.md) has a Grafana dashboard for them, the traces and the logs, and a cluster to try it with. |
| `/status` (or `/`) | A readable summary: the node, its groups, their leaders and progress, and its storage. Group 0, here and in the metrics, is the meta group: it holds the definitions of the keyspaces, and comes on top of those that `zeta groups` counts. |

### Metrics

Durations are histograms in seconds, sizes are in bytes, and what only grows
ends in `_total`. Nothing on the page is an average or a quantile, so the
nodes of a cluster can be added up. Series with a `group` label exist once
for each group on each node.

**Is the cluster healthy?**

| Metric | Says |
|---|---|
| `zeta_ready` | 1 if the node is ready to serve, as `/readyz` says. |
| `zeta_group_has_leader{group}` | 1 if this node's replica of the group follows a leader, or leads it. A group without one for more than a few seconds takes no writes. |
| `zeta_group_is_leader{group}` | 1 on the node that leads the group. |
| `zeta_group_voters{group}`, `zeta_group_live_voters{group}` | On the node that leads the group: how many replicas vote, and how many of them it hears from. While one replica takes another's place, both count for a moment. Fewer live than voting means a replica is down or cut off; with only a bare majority left, the next failure stops the group. |
| `zeta_group_survives_region{group}` | On the node that leads the group, in a cluster over several [regions](#regions): 0 if losing one of them would stop the group, by where its replicas are and which are up. |
| `zeta_group_away{group}` | On the node that leads the group, if the group has a [home](#regions): 1 if that node is not in the first region of it. That is as it should be while the nodes there are down. If it lasts, none there can catch up, or none has a copy. |
| `zeta_group_term{group}` | Rises with each election. One that keeps rising means nodes lose touch with each other, or are held up for a second at a time. |
| `zeta_group_commit_index{group}`, `zeta_group_applied_index{group}`, `zeta_group_last_index{group}` | The last log entry that a majority is known to hold, that this node has applied, and that it holds. |
| `zeta_group_resolved_lag_seconds{group}` | How far the group's resolved timestamp trails the clock, and so how stale a change feed or a follower read of it can be. Normally about a second; growing values mean the group cannot advance, for example because it has no leader. Absent until the group's first commit reached the node. |
| `zeta_peer_connected{peer}` | 1 while this node is connected to that other node, by its id. A node that was [removed](#routine-operations) has none. |
| `zeta_recovering_groups` | With `--ack memory`, how many of this node's groups are still recovering from an unclean stop. The node is not ready until it is 0; one that stays above 0 means a group cannot reach its leader. |
| `zeta_moving_groups` | How many groups are still moving a replica to another node, as this node last heard. 0 but for a while after nodes come or go, or the replication factor changes; one that stays above 0 means a move that cannot finish, usually because a node is down. |
| `zeta_node_info{node,zone,region}`, `zeta_build_info{version}` | Always 1: which node this is, and what it runs. |
| `process_start_time_seconds` | When the server started. A change is a restart. |

A follower is behind by the entries between its leader's commit index and
its own applied index:

```
max by (group) (zeta_group_commit_index) - on (group) group_right zeta_group_applied_index
```

A follower that falls too far behind is sent the whole group instead:
`zeta_group_snapshots_installed_total{group}` counts how often this node was.
It rises when a node joins or returns after long; one that keeps rising means
a node that cannot keep up.

**What do clients see?**

| Metric | Says |
|---|---|
| `zeta_request_duration_seconds{op}` | A histogram of the time from reading a request to its answer, by operation, without what it asked to wait for: a timestamp to be resolved, or a change in a feed. A request forwarded from another node counts on both. |
| `zeta_request_errors_total{op,code}` | Errors by operation and code, 0 included for operations in use. `not_leader` is routine: a client asked another node than the leader, and goes there next. |

**Where does the time of a request go?**

`zeta_request_stage_duration_seconds{stage}` is a histogram of the time that
requests spent in each stage. A request counts only in the stages it went
through. The writes of a batch count one by one.

| Stage | The request waits |
|---|---|
| `pacing` | until storage or a queue keeps up, as writes are slowed before they are refused, or for its turn: a node runs 1024 transactions across groups at once. |
| `queue` | for a replica thread to take it. |
| `commit` | for a majority of nodes to have it on disk, for the transactions before it on the same records, for the other groups it concerns, and to be applied. |
| `apply` | for its entry, and those before it, to be applied, if it changes no record: creating a keyspace or a session. |
| `read` | for the read itself, from memory and disk. At most 64 wait for the disk at once, and the others for their turn (on a Linux file system without `RWF_NOWAIT`, such as a container's own, as many as there are network threads). |
| `lease` | for a majority to confirm that this node still leads. Strong reads need that only while the leader has no lease, as right after an election. |
| `order` | for the transactions before it, on the records it reads, to be decided, and for a scan on a node that does not lead, until that node has caught up. A scan, or a read through a unique index, may have to ask about all of its group. |
| `resolve` | for what it asked to wait for: a read's timestamp to be reached here, or a change feed to have something. It does not count as time the request took. If reads wait long, see `zeta_group_resolved_lag_seconds`. |
| `install` | for a keyspace that was just created, or is moving, to reach its group. A `zeta shards move` waits here too. |
| `network` | for the trip to another node and back, without what that node spent. |

To see which stage takes the time, compare the rates of their sums,
without the time that requests asked to wait:

```
sum by (stage) (rate(zeta_request_stage_duration_seconds_sum{stage!="resolve"}[5m]))
```

If it is `commit`, compare how long each node takes to sync its log
(`zeta_disk_operation_duration_seconds{dir="log",op="sync"}`): if none of a
majority is slow, the time goes to the network between them. A single slow
request is explained in the [logs](#logs).

**What does it refuse, and how close is it to that?**

A node that has too much to do refuses requests with `Overloaded` rather than
queue them without bound. Clients try again for as long as their deadline
allows.

| Metric | Says |
|---|---|
| `zeta_refused_total{reason}` | Requests refused, and steps of larger ones, by the limit reached (below). |
| `zeta_client_connections`, `zeta_client_max_connections` | Connections from clients, and `--max-connections`. |
| `zeta_requests`, `zeta_max_requests` | Requests in hand, and `--max-requests`. |
| `zeta_waiting_bytes`, `zeta_waiting_max_bytes` | Bytes of requests that wait for a replica thread or until storage keeps up, and `--max-waiting-size`. |
| `zeta_feed_reads`, `zeta_feed_max_reads` | Pages of change feeds being read, and `--max-feed-reads`. |
| `zeta_feed_waits`, `zeta_feed_max_waits` | Requests waiting for a change feed to have something new, one for each subscription to a single quiet keyspace; and how many may, half of `--max-requests-per-connection` or of `--max-requests`, whichever is less. With more, clients poll every 200 ms instead. |
| `zeta_connection_waits_total` | Times a connection was not read further because it had `--max-requests-per-connection` requests in hand or answers to be sent. Nothing is refused, but such a client waits: it needs more connections, a higher limit, or to read its answers faster. |

| Reason | Means |
|---|---|
| `connections`, `requests`, `waiting_bytes`, `feed_reads` | The limit of that name above. Raise it if the node has processor time, memory and disk to spare. |
| `queue` | The replica threads do not keep up. |
| `pacing` | Storage does not keep up, so far that the write would not have finished by its deadline. |
| `replication` | Too much is waiting for a majority of nodes to store it: the others, or the network to them, do not keep up. |
| `transactions` | The node runs 1024 transactions across groups at once. Others wait for their turn, but for no more than half of the time they have. Or a group has too many transactions that wait for one another, single writes included. |
| `unsent` | A client reads more than it takes: more than 128 MiB of answers wait to be sent to one of its connections. Have it read its answers faster, or ask for less at once. |
| `forwarding` | Too many requests wait to be sent on to the leader of their group. |

**Where is the bottleneck?**

| Metric | Says |
|---|---|
| `zeta_queued_requests` | Requests waiting for a replica thread. |
| `zeta_replica_thread_busy_seconds_total{thread}` | A replica thread runs the writes of its groups. A rate near 1 means the thread, and so a core, is the limit. |
| `zeta_storage_debt_pressure` | How far storage is behind. 0 while it keeps up, 1 at the hard limit, where writes stop until it has caught up. The nearer to 1, the more writes are slowed so that compaction keeps up (with `--ack memory`, so that the log does too); a steady load notices it from about 0.5 on. A high value under steady load means the disk is too slow for the write rate. |
| `zeta_storage_background_seconds_total{work}`, `zeta_storage_background_workers` | The time spent on flushes (with any wait for the log to be durable first) and on compactions, and the threads there are for both. Compaction runs on one thread at a time, so a rate near 1 for it means it is at its limit. |
| `zeta_storage_write_stalls_total` | Log entries that had to wait for a flush or a compaction. Pacing should keep it at 0, but cannot when far more writes arrive than storage absorbs: one that rises means that writes stop and go. |
| `zeta_disk_operation_duration_seconds{dir,op}` | A histogram of the time each `read`, `write` and `sync` took, for the files of the data and of the log. Every write waits for a `sync` of the log on a majority of nodes, unless `--ack memory`: a slow one here is the disk's doing. |
| `zeta_disk_read_bytes_total{dir}`, `zeta_disk_written_bytes_total{dir}` | What was read and written. The log's counts as `log` even where both share a directory. |
| `zeta_storage_cache_hits_total`, `zeta_storage_cache_misses_total` | Blocks and large values that reads found in the cache, and those they had to read from files. One that the disk has to deliver counts as missed twice. Many misses with slow reads call for more memory for the cache. |
| `zeta_network_received_bytes_total{link}`, `zeta_network_sent_bytes_total{link}` | Bytes exchanged with `clients` and with other `nodes`. |
| `zeta_peer_messages_dropped_total{reason}` | Messages between nodes dropped, for replication and to say who leads, which are sent again if still needed. `unreachable` is routine while a node is down. `send_queue` and `receive_queue` mean that the network, or this node, does not keep up; `clock_ahead` that another node's clock is wrong. |
| `zeta_follower_scans_total` | Pages of strong scans that this node served without leading their group. For most of them it asked the leader as of when, a request of the operation `read_point` there. |
| `zeta_forwarded_requests_total` | Requests sent to the leader of their group, each one a trip between nodes more. The clients of this repository find the leader themselves, so few of theirs are, but for the question above. |
| `process_cpu_seconds_total`, `zeta_cpus` | Processor time used, and the cores there are. A rate near their number means the processor is the limit. |

**What does it hold, and what does upkeep cost?**

| Metric | Says |
|---|---|
| `zeta_storage_memtable_bytes`, `zeta_storage_frozen_memtables` | Writes collected in memory, and full write buffers waiting to be written out. |
| `zeta_storage_level_bytes{level}`, `zeta_storage_level_runs{level}` | The size and number of sorted files in each level. |
| `zeta_disk_free_bytes{dir}`, `zeta_disk_size_bytes{dir}` | Space left on the disk that holds the data, and that holds the log, and its size. A node that runs out stops. |
| `zeta_storage_flushed_bytes_total`, `zeta_storage_compacted_bytes_total` | Bytes written out of memory for the first time, and those that compaction wrote again. The second over the first is what compaction costs for each byte stored. |
| `zeta_storage_blob_bytes`, `zeta_storage_blob_live_bytes` | The size of the files that hold large values, and how much of it is in use. |
| `zeta_storage_cache_bytes`, `zeta_storage_cache_max_bytes` | What the cache holds, and what it may hold. |
| `process_resident_memory_bytes`, `process_open_fds`, `process_max_fds` | Memory the server holds, its open files and connections, and how many it may have. The first two on Linux only. |
| `zeta_group_log_bytes{group}` | Entries of the group that this node's log keeps, for replicas that are behind and for a restart. |
| `zeta_storage_held_snapshots` | Snapshots that running scans hold, whose history the node keeps until each scan finishes or is idle for a minute (`--scan-idle-timeout`). |
| `zeta_scan_records_visited_total`, `zeta_scan_records_returned_total` | Records that scans read, and those of them that they returned. The rest were left out by a filter, or had expired. If scans visit many times what they return, an index is missing for what they filter on. |
| `zeta_change_feed_deletion_bytes`, `zeta_change_feed_deletion_max_bytes`, `zeta_change_feed_oldest_deletion_seconds` | What the deletions kept for change feeds take, what they may take (with `--cdc-retention-size`), and how old the oldest is. |
| `zeta_group_expiry_lag_seconds{group}` | How long the group's earliest expired record has waited to be deleted, 0 if none does. Requests never see such a record; until it is deleted it takes up space, and change feeds have not reported it gone. Normally about a second at most. It grows when very many records expire at once, and while the group has no leader. |
| `zeta_group_expired_records_total{group}` | Expired records this node deleted. Every replica deletes the same ones. |
| `zeta_cross_retries_total` | Transactions across groups started again: the groups could not agree on a place for them in time, one of them had too much waiting, or a client sent one again while the first copy was still under way. Rare: a steady rise means that groups lose touch with each other. |
| `zeta_log_unsynced_bytes` | With `--ack memory`, what this node has acknowledged but not yet made durable, which an unclean stop could take from it. |
| `zeta_trace_spans_exported_total` | Spans of [traces](#traces) sent to the collector. |
| `zeta_trace_spans_dropped_total{reason}` | Spans dropped: `queue_full` as 16,384 waited already, `collector` as it could not be reached or refused them, which the log explains. |

### Logs

Each node writes structured logs to stderr: one JSON object per line,
with `timestamp`, `level`, `message` and fields such as `group`, `node`
(a node's id) or `error`. What load or a lasting fault would repeat is logged
only now and then, with the number of lines left out as `skipped`, and a node that writes faster than its log is read drops lines rather than
slowing down.

The levels say what to do:

- `ERROR`: something is broken and needs you: a failed disk, a wrong setting.
- `WARN`: the node goes on, but look into it if it lasts: `cannot connect to a
  node` (for five seconds or more), `waiting for every peer before founding the
  cluster`, `refusing requests` (with the `reason`,
  as in `zeta_refused_total`, and how many it `refused` since the last such line), `the log's disk is slow`, `a replica thread was
  held up`, `this node was removed from the cluster`, or an unclean stop.
- `INFO`: what the node does, to put other events in order: when it starts,
  connects to a node or has `lost the connection to a node`, as in every
  restart, starts or stops `leading a group`, installs a copy of a
  group, changes a group's members, and stops.
- `DEBUG`: why single requests were slow (below), for a cluster without a
  [trace](#traces) collector. It is written only with `--log-level debug`.

A request that takes 100 ms or more is logged as `slow request`, at `DEBUG`. Time spent
waiting for a timestamp that the reader asked for does not count. At most one a second is logged, and
`skipped` says how many were not. The line has the operation (`op`), the
`keyspace` and `group`, the time it took (`ms`) and what it was spent on
(`stages`, the names above, with `other` for the rest), the client's address
(`from`) and the `error` it ended with, if any. For a batch or a transaction,
`stages` follows the parts that its answer waited for. A transaction that ran out
of time names a group it still waited for (`no_answer_from_group`): look
for the same `trace` in the log of that group's leader, if it was reached.

A request that was sent on to another node says which (`sent_to`), how long that
node took (`there_ms`) and on what (`there`); `stages` then has only the rest.
The two nodes' lines share a `trace` id, the id of the application's own trace
if it says what that is (below).

### Traces

With `--trace-collector http://collector:4318`, nodes send traces of requests to
an OpenTelemetry collector, or to anything that takes its protocol (OTLP over
HTTP), such as Tempo or Jaeger. Give every node the same address.

A trace shows when a request waited, for how long and for what: a span for each
stage (named as in `zeta_request_stage_duration_seconds`), for each part of a
batch or a transaction, and, if the request was sent on to another node, a
`forward` span with a `run` span for what that node did: the rest of `forward`
is the network. Up to 128 spans of a request are kept, the latest ones;
`zeta.spans_left_out` says how many were not. A transaction that ran out of time
names a group it still waited for (`zeta.no_answer_from_group`).

A request's node decides which are sent:

- those that are part of an application's own sampled trace, all of them. They
  appear within that trace: see `with_trace` in [Rust](client-rust.md#connecting) and
  `WithTrace` in [Go](client-go.md#connecting-contexts-and-deadlines);
- those that are part of an application's trace that is not sampled, never;
- of all others, up to 50 slow ones (100 ms or more) and 5 more
  each second.

The collector is never waited for: if it is slow or away, traces are dropped and
counted, and the log says so when it starts and when it ends. For a collector that wants a token, set the
standard variable `OTEL_EXPORTER_OTLP_HEADERS`, not a password in the address.
The Helm chart has no value for that variable: there, give the nodes a collector
in the cluster that adds the token. The certificate of an `https` address must be signed by a public authority.
Traces hold the names of keyspaces and the addresses of clients, but no keys
or values.

## Routine operations

**Restarting or upgrading.** Restart one node at a time, and wait until
its `/readyz` returns 200 before the next. On Kubernetes a rolling update
does this by itself. Each node hands off its leaderships before it stops.
With `--ack memory` this matters more: a node that crashed may lack
writes it acknowledged until it catches up, and stopping another node
before then can lose them.

**Growing the cluster.** On Kubernetes, raise `replicas`. Outside it,
start the new node with the next id and the full peer list including
itself, then restart the existing nodes one at a time with the new list
so they can reach it. The new node serves at once, by passing requests on, and
takes over replicas from the others, one after the other, until every node has
about as many. `zeta nodes` shows how many each has. As long as the number of groups stays,
so does the number of nodes that lead writes. To let the new nodes lead some too, change it:

```bash
zeta --server zeta-0.zeta-peers:7400 groups 5
```

The new groups begin within seconds, and are empty. New keyspaces go there first. Which others
to move, you decide, as it changes which transactions cross groups: ask
`zeta shards report`, and use `zeta shards move`.

**Shrinking the cluster.** First lower the number of groups, `zeta groups 3`. The keyspaces of
groups 4 and up then go to groups 1 to 3 while they are used, all of a group to the
same one. Once `zeta shards` shows none in the others, [remove](#removing-nodes) the
nodes. The order is not vital: groups also give up nodes that are removed first, but then
fewer nodes hold more groups for a while. The groups that were emptied stay in `/status` and
the metrics, with nothing to do, and are used again when the number is raised.

<a id="removing-nodes"></a>
**Removing nodes.** A node that is down is still a member: the cluster
waits for it, and does not copy its data elsewhere. To take nodes out for good,
up or down, name them by slot:

```bash
zeta --server zeta-0.zeta-peers:7400 nodes remove 5 4
```

Their replicas move to other nodes, one after the other, and every group keeps
as many as it had; if there are too few nodes for that, it is on fewer.
`zeta nodes` lists the nodes with their regions, zones, replicas and states: `joining`,
`member`, `leaving` or `removed`, and `down` if the cluster does not hear from
it. While a node
is `leaving` it still serves, and `zeta nodes admit SLOT` keeps it. Once it is
`removed`, stop it. A node that stays at `leaving` waits for one of three things.
Another node that is down is the only one left to take a replica over:
bring that one back, remove it too, or add a node. Or the only one left did not say its
[region](#regions), while the others did: set `ZETA_REGION` there. Or a group has lost most of
its nodes, and the ones that are down have data that no other has: bring one of
them back.

Zeta refuses a removal that would leave the cluster without a live majority of
its remaining nodes, or of those that vote in the meta group. A removed node
stays out: it reports not ready, and refuses to start on its old data.
To bring one back, run `zeta nodes admit SLOT`, then start it with an
empty data directory; it joins as a new replica. On Kubernetes, the
chart still refuses to lower `replicas`, so pods of removed nodes keep
running, unready, until that is solved (T-068). `zeta` is in the image:
`kubectl exec zeta-0 -- zeta nodes`. The image has no shell; for one,
attach a debug container: `kubectl debug -it zeta-0 --image=busybox
--target=zeta`.

**Moving a keyspace to another group.** `zeta shards` lists which group has each
keyspace, and `zeta shards move orders 2` moves one, while it is used. A transaction whose keyspaces are in one group costs about half of
one that crosses groups, so keyspaces that are often used together do
well in one; a busy one may do better in a group of its own, as each
group has one leader. Zeta moves none by itself: what a transaction costs
changes only when you decide so. In a cluster over several [regions](#regions), a move to
a group with another home also changes where the keyspace is led.

`zeta shards report` helps to decide. It says how much each group has to do, which
keyspaces are used together in transactions, and which moves would help:

```
Per second, over the last minute:

GROUP     READS    WRITES  CROSSING  PART OF WORK
    1         0      2226         0           2 %
    2         7     27679     27668          49 %
    3       111     27668     27668          49 %

Used together in transactions:
    27668  accounts, transfers: cross groups 2, 3

Moves that would help, each on its own:
  zeta shards move accounts 3
    work for all groups 100 % -> 26 %, crossing 27668 -> 0, busiest group 49 % -> 25 %
```

The figures are estimates from one request in 16 of the last ten to twenty minutes, or
since the nodes started. A node counts up to 4,096 combinations of up to 16 keyspaces in ten minutes;
if there are more, the report says how much it left out. It also names the nodes that did not answer, whose requests are missing in the figures. The work is that of writes, where a transaction that crosses counts twice in
each of its groups. Every move is judged alone, so after one, ask again: keyspaces in three
groups take two moves. A move that gathers much in one group saves work, but that group's
leader then does what is left: look at both numbers.

In a cluster over several [regions](#regions), the report also says where requests come
from, as far as applications [know their region](client-rust.md#reading-from-your-own-zone-or-region):

```
Where requests come from:

KEYSPACE  LED IN     FROM
orders    eu-west-1  us-east-1 91 %, eu-west-1 9 %
accounts  eu-west-1  eu-west-1 97 %, us-east-1 3 %

orders is used mostly in us-east-1. Group 2 has its home there:
  zeta shards move orders 2
```

That counts writes, transactions and strong reads by key, which go to the
group's leader. Scans and other reads are served nearby, so where it is led hardly matters to them.
It lists the 100 keyspaces used most.

A few things to know about moves:

- If both groups are on the same nodes, as they always are when there are no more nodes than
  the replication factor, nothing is copied and it takes milliseconds. Otherwise
  the data is copied to the other nodes first, which takes as long as
  adding a node with that data would. The keyspace is used all the while. For a time it is in a
  group with a number above those in use, which carries it.
- Requests for the keyspace wait while it changes hands, usually for some
  milliseconds. None fails because of it.
- All nodes that hold the two groups have to be up. If one is down or far behind,
  the keyspace stays where it is and in use, and goes on once the node is back.
- The command waits up to 5 seconds for the keyspace to be there. If it takes longer, as it
  may if data is copied, the command ends with `outcome unknown`, and
  the move goes on. `zeta shards` shows where each keyspace is and where it is going. To call a move
  off, stop the command and move the keyspace to the group it came from. While it is carried,
  `zeta shards` shows the group that carries it, so note the first one.
- Reads of old versions (`as_of`) may be refused with `SnapshotExpired` for times
  before the move, sooner than the history window says.

**Changing the replication factor.** `zeta replication` says on how many nodes
each group is kept, and `zeta replication 5` changes it. The groups then get
replicas, or give them up, one after the other; `zeta nodes` shows how many each
node has. A higher factor than there are nodes takes effect as nodes are added.

<a id="regions"></a>
**Regions.** If the nodes are in several regions, name those in which groups are to be led,
the one with the application first:

```bash
zeta --server zeta-0.zeta-peers:7400 home eu-west-1 eu-central-1
```

- Every group is then led in the first of them that has a node which is up and has the
  data. If all nodes there are lost, leaders go to the second region, and return by
  themselves, some seconds after a node is back and has caught up. For each group requests
  wait for a moment then, as when a node restarts.
- Every write waits for a second region, so with three regions or more you have to name two:
  the second should be the one nearest to the first.
- `zeta home` shows the list, and `zeta home --clear` spreads leaders over all nodes again.
  That is also how it is without a home: then most requests cross regions, and `zeta nodes`
  says so.
- The nodes elsewhere lead nothing meanwhile: they hold copies and take over. So the
  nodes at home need the processors, and one group for each of them is enough.
- Replicas are spread so that no region has more of a group than it can lose: one of
  three, or two of five. Regions on the list get theirs first. This takes nodes in three
  regions. With two, the first has most of the replicas, and nothing goes on without it.
- The Helm chart does not yet run one Zeta cluster over several Kubernetes clusters.
  Unless yours spans the regions, run the nodes yourself and give each the full list of
  `--peers`.
- Five replicas over three regions, with two nodes in each of the first two and one in
  the third, are better than three: when a node of the first region restarts, the other one
  there takes over, and leaders stay near the application (`zeta replication 5`).
- `zeta nodes` says which groups would stop with which region, and which nodes did not
  say their region. Those get no replicas until they do. If one that has some says none,
  replicas do not go by region at all.
- Tell applications their region, so that their
  [scans](client-rust.md#reading-from-your-own-zone-or-region) stay in it if it has a copy, transactions across regions save a trip,
  and `zeta shards report` says what is used mostly in another region than it is led in.
- `zeta_group_away` is for an alert if groups are led away from home for long.
- To lead some keyspaces elsewhere, give one group a list of its own,
  `zeta home --group 2 us-east-1 us-east-2`. Keyspaces go there that name `us-east-1` when
  they are created, and others with `zeta shards move`. One group always keeps the
  cluster's list. When the number of groups is lowered, keyspaces go to a group
  with the same list, and the command is refused if there is none.

**A lost zone.** The cluster keeps running on the other zones while
they hold a majority, and the zone's nodes catch up when it returns. If
it will not return, remove its nodes:

```bash
zeta zone evacuate eu-west-1b --surviving
```

This is the same as removing the nodes one by one: the zone's replicas are made
again on the nodes of the other zones. Add nodes there if those lack the room
(`--to NEW-ZONE` in place of `--surviving` does the same: replicas go to nodes
you start there as to any other).

**A lost region.** The same goes for a region: the cluster goes on in the others, and
the nodes catch up when it returns. If it will not return, `zeta region evacuate
us-east-1` removes its nodes. To be able to lose another region after that, add nodes in a
new one.

**A lost disk.** A node whose data is gone (a failed disk, a deleted
volume) is restarted with the same id and an empty data directory. It
rejoins as a new replica under a new identity, copies its data, and
replaces its old self. It must never be restored from an old copy of
its own data directory: a node that has forgotten its recent votes
could let two leaders be elected. On Kubernetes, deleting the pod's
volume claim and the pod does all of this.

**A lost node.** Nothing needs doing while the remaining nodes hold a
majority: they elect new leaders within one to two seconds and carry on.
Bring the node back, or replace its disk as above. If it will not return,
remove it: its groups then get a new replica on another node.

**Disk space.** Deleted and overwritten data is reclaimed by
compaction. Change feeds keep each deletion for a day, unless set
otherwise (`--cdc-retention`, `--cdc-retention-size`).

## What is not there yet

- Backups and point-in-time recovery.
- Keyspaces that split; until then one is wholly in one group, with one leader.
- Shrinking a Kubernetes cluster through the chart (T-068).
- The gRPC gateway (R-WIRE-5).
- Authentication and TLS: run Zeta on a private network only.
- Clients outside the cluster's Kubernetes namespace (T-067).
