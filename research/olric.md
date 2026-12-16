# Olric: analysis and lessons for Zeta

Sources (all read for this report):
- README: https://github.com/olric-data/olric
- Kubernetes discovery plugin: https://github.com/buraksezer/olric-cloud-plugin (see also https://github.com/buraksezer/olric-kubernetes)
- Analogous systems used for the failure-mode discussion (not Olric bugs): https://jepsen.io/analyses/hazelcast-3-8-3, https://jepsen.io/analyses/redis-raft-1b3fbf6

Caveat on evidence: olric.io was unreachable and no `docs/design.md` was found. Everything about internals below comes from the README (v0.8.0 era, about 3.5k stars, Apache-2.0). I found no Olric-specific data-loss bug reports; statements in section 5 are inferences from the documented design, not confirmed incidents. Verify against the GitHub issue tracker before quoting them.

## 1. What Olric is

A distributed, in-memory key/value store and cache in Go. It runs either embedded in the application process or as a standalone `olric-server`. It targets "transient, approximate, fast-changing data": caching, cluster state, pub/sub. It is explicitly not a durable database.

### Architecture

```
 key --hash--> partID = hash MOD partitionCount
                   |
                   v
 consistent hashing (buraksezer/consistent) --> primary owner + backups
                   |
 coordinator = oldest member: owns the partition table, pushes it
 to the cluster periodically, recomputes it on join/leave
                   |
 every node: rebalancer moves/merges partitions in the background
```

- **Partitioning.** Fixed partition count; key to partition by hash modulo; partition to member by consistent hashing. This is the standard "many small fixed partitions" design. Zeta's Multi-Raft ranges are the same idea with the opposite choice (ordered ranges rather than hash), which Zeta needs for range scans.
- **Replication.** Primary handles writes, plus configurable backups. Sync mode blocks until backups apply the write; async is fire-and-forget. Configurable read and write quorums. Conflicts resolved by last-write-wins using client-supplied timestamps. Read-repair exists but is off by default for speed.
- **Membership.** hashicorp/memberlist (SWIM-style gossip). The coordinator is simply the oldest member, so there is no consensus on the partition table.
- **Rebalancing.** During migration, previous owners keep serving reads and deletes while data moves, so a partition can transiently have multiple owners. The README calls this undesirable and says it should resolve quickly.
- **Storage engine.** In-memory only: pre-allocated byte slices used as an append-style log, indexed by a `map[uint64]uint64`. Designed to avoid Go GC pressure. New slice when one fills; fragmented tables are merged by the rebalancer. Eviction by TTL, max idle time, approximate LRU (all Redis-style sampling).
- **Modes.** Embedded (`EmbeddedClient`, lowest latency, no auth) or client-server (`ClusterClient`). Config via `config.New("local"|"lan"|"wan")` presets or YAML.

## 2. Protocol: RESP

Olric speaks the Redis protocol (`DM.PUT`, `DM.GET`, `DM.SCAN`, `INCR`, `GETPUT`, `CAS`, Pub/Sub, `AUTH`). Any Redis client and `redis-cli` work out of the box.

What it buys:
- Zero client-library work and instant tooling (CLIs, benchmarks like memtier, dashboards, language bindings).
- A familiar mental model, which lowers evaluation cost.

What it costs:
- RESP is a command protocol with Redis semantics: no transactions with typed errors, no leases/redirect semantics, no ordered-tuple key model. Olric needed its own `DM.*` namespace and still could not express strong guarantees.
- Redis clients assume Redis behaviours (single node, cluster slot redirects). Mismatches surface as surprising behaviour.
- Adoption is borrowed, not earned: the product is perceived as "a worse Redis" or "a Redis-ish cache".

## 3. Kubernetes and configuration

- Discovery is a plugin loaded as a Go `.so` (`serviceDiscovery.provider: k8s`), built on hashicorp/go-discover. It lists pods by `label_selector`, `field_selector`, `namespace` (defaults to `default`), and kubeconfig (or in-cluster). It returns pod IPs; the port is not discovered unless a pod annotation is set. The README says it is "only tested against Kubernetes".
- Plugin-as-`.so` is fragile (Go plugins need identical toolchain and dependency versions). The README does not cover RBAC.
- Config surface is large: environment presets, memberlist peers, replication mode, quorums, per-DMap eviction, timeouts, `MemberCountQuorum` (default 1, i.e. split-brain protection is off by default). A working K8s deployment needs a label selector, RBAC, a headless service and tuned YAML. It is far from zero-config.

## 4. Performance

The README publishes no benchmark numbers. Qualitative claims only: O(1) lookups, GC-friendly storage, low write latency from pre-allocated slices. Embedded mode avoids the network entirely, which is where its best latency comes from. Treat it as an unbenchmarked system; any comparison we want we would have to run ourselves (this is also a reminder that Zeta's own published, reproducible benchmarks are a differentiator).

## 5. Weaknesses and limitations

Documented:
- Not CP. Under partitions it favours availability and may return inconsistent results. The README is itself inconsistent, calling the system "AP" in one place and "PA/EC" in others.
- Locks are approximate, for non-critical use. Atomic ops (`INCR`, `CAS`, `GETPUT`) are reliable only while the cluster is stable. Concurrent `DM.PUT` and `DM.GETPUT` on the same key can break atomicity.
- If a partition owner crashes while backups are inconsistent, strong consistency can be lost.
- No persistence: whole-cluster restart or loss of owner plus backups loses data.
- Auth is a single shared password, no transport encryption (README recommends a TLS proxy). The embedded client bypasses auth.
- LWW with client-supplied timestamps: clock skew silently decides which write wins.

Inferred from the design (verify before citing):
- Coordinator = oldest member with periodic table push, and no consensus on the table, means two coordinators can exist during a partition. Combined with default `MemberCountQuorum=1`, split-brain double ownership is the default, not an edge case.
- Async replication gives RPO > 0 by definition. Sync replication with a configurable write quorum but no log or term numbers gives no way to know which replica is the freshest after a crash.
- The same failure patterns (writes lost or stale reads during rebalancing and split-brain) are documented for similar gossip/partition data grids; Jepsen's Hazelcast analysis is the canonical example.

## 6. Lessons for Zeta

Table key: TRANSFERS = applies to a durable, strongly consistent DB; ADAPT = idea is good, mechanism must change; NO = specific to a cache.

### Adopt / adapt

1. **Fixed small partitions with a routing table (ADAPT).** Many partitions per node make rebalancing incremental. Zeta's Multi-Raft ranges already follow this. Keep ranges small enough that moving one is cheap (bounded snapshot size), and make "move a range" a Raft membership change, not a bespoke migration protocol.
2. **Embedded mode as a first-class citizen (ADAPT, later).** Olric's best latency comes from removing the network hop. For Zeta, the nearest analogue is a library crate for the leaseholder-local read path and an in-process test/simulation mode (already required by R-EXEC-3). A true embedded production mode for application servers is a possible later roadmap item, but only as a client of a Raft cluster (embedded Raft member with strong reads still needs the lease). Do not promise it in Stage 2.
3. **A real wire-protocol compatibility layer for adoption (ADAPT).** RESP bought Olric free clients. For Zeta a thin, optional RESP (or Postgres wire) front-end for the simple get/put/range subset is attractive for adoption and for benchmarking against Redis/TiKV with stock tools. Keep it a gateway outside the core, because RESP cannot express secondary keys, leases or typed errors. This is a wire-protocol decision, so it needs human approval (CLAUDE.md gate). Suggested ROADMAP entry: "Stage N: RESP gateway for the primary-key subset, off by default".
4. **GC-free, preallocated, append-style storage (TRANSFERS in spirit).** Their slab/log structure with an integer index is the same instinct as Zeta's "Raft log is the WAL, no allocation on hot paths". Rust has no GC, but the lesson is that preallocation and bounded structures give predictable tail latency. Zeta already encodes this in R-EXEC-2 and R-LAT-3.
5. **Presets instead of knobs (ADAPT).** Olric's `local/lan/wan` presets are a lightweight way to avoid per-field tuning. Zeta should auto-detect (zones from node labels, timeouts from measured RTT) rather than add presets, consistent with R-K8S-4. If a knob is ever needed, a single "profile" is better than ten fields.
6. **Gossip for failure detection is cheap and proven (ADAPT, with care).** SWIM/memberlist gives liveness hints and discovery in a few lines. For Zeta, use gossip or the K8s API only for discovery and hints. Failure handling that affects correctness (leases, leader election) must stay in Raft (heartbeats and election timeouts). Using a gossip verdict to trigger promotion without a quorum is exactly Olric's weakness.

### Avoid

7. **Do not make the partition table an eventually-consistent artefact of a "coordinator = oldest node" (NO).** Zeta's routing metadata must itself be Raft-replicated (a meta range or the Stage 2 single group), with versioned epochs. Clients and nodes must reject requests carrying a stale epoch. Olric's "multiple owners during migration" cannot exist in Zeta; ownership changes only via committed Raft config changes and leases that expire before the new holder serves.
8. **No LWW and no client timestamps (NO).** Zeta's order is the Raft log index/term. Reject any design where wall-clock decides a winner. If Zeta ever needs timestamps (MVCC, leases), use bounded-uncertainty HLC with explicit max offset and refuse to serve when the bound is violated.
9. **No configurable "quorum knobs" that can be set to unsafe values (NO).** Olric lets users choose async replication, W=1, `MemberCountQuorum=1`, and the default is unsafe. Zeta: RPO=0 is not tunable. Majority commit is the only mode; the lease protocol has no "fast but unsafe" switch. This also keeps the configuration surface tiny.
10. **No Go-plugin or sidecar discovery (NO).** `.so` plugins and go-discover add a deployment-time dependency and a testing gap. Zeta: discovery built into the binary using the Kubernetes API (EndpointSlices of a headless Service, in-cluster service account), with a documented minimal RBAC (get/list/watch on endpointslices in its namespace). Ship the Helm chart and operator manifest with RBAC included, and test it in the OrbStack cluster. Fall back to a static peer list for non-K8s self-hosting (DNS name resolving to peers). Both are new dependencies/knobs: gate with human approval.
11. **No auth bypass for the embedded path and no plain-text default (NO).** Olric's embedded client skips auth and the server has no TLS. Zeta should have mTLS between nodes by default (certs from the platform, e.g. cert-manager or self-signed bootstrap) and authenticate all client paths the same way. Needed for the managed-service story.
12. **No "approximate" primitives (NO).** Olric offers approximate locks and atomic ops that only hold in stable clusters. For ledgers and payments, every operation (CAS, compare-and-put, multi-key transaction) must be linearizable or absent. Olric's `GETPUT` and `CAS` atomicity caveats are a list of things the Zeta conformance suite and linearizability checker (SPEC §10) should explicitly cover, including during leader change and rebalance.

### Which ideas transfer, summarised

```
Idea                          Cache (Olric)        Zeta
----------------------------  -------------------  ----------------------------
fixed partitions + table      eventually consist.  Raft-replicated, epoch-checked
gossip membership             authority            hint only; Raft decides
replication                   sync/async, quorum   majority commit only, RPO=0
conflict resolution           LWW client clocks    Raft log order
storage                       RAM slabs            redb, Raft log = WAL
protocol                      RESP                 native + optional RESP gateway
discovery                     .so plugin           built-in K8s API / DNS
config                        presets + YAML       zero config, no safety knobs
```

### Concrete spec / roadmap suggestions

- SPEC: add an explicit non-requirement "no last-write-wins, no timestamp-based conflict resolution, no async replication mode" next to R-RPO. Add a requirement that every routing/ownership message carries an epoch, and stale-epoch requests are rejected (testable in simulation: partition + migration + stale client).
- SPEC: require that built-in discovery needs no plugins and document the exact RBAC. Add a test in the OrbStack cluster that boots 3 pods from a bare manifest and a kill-one-zone test.
- SIM tests: reproduce Olric-style hazards as DST scenarios: owner crash mid-migration, two nodes both believing they own a range after a partition heals, clock skew on one node. Zeta must pass all of them with zero lost acknowledged writes.
- ROADMAP: optional RESP gateway (primary-key subset) for adoption and for benchmarking against Redis and TiKV with standard tools (needs human approval as a protocol change).
- BENCHMARKS: Olric publishes none, and it is a cache, so it is a poor head-to-head target; Redis is the better "RESP/in-memory" baseline. Use Olric only as a design reference, not a comparison point.

## 7. Bottom line

Olric is a pleasant, pragmatic embeddable cache whose design choices (gossip membership, oldest-node coordinator, LWW, optional replication, RAM-only) are exactly the ones a ledger-grade database must not make. The transferable value is mostly engineering style rather than mechanism: small fixed partitions, embeddable library ergonomics, drop-in protocol compatibility for adoption, and preallocated bounded memory. Its failure modes are a useful checklist for Zeta's simulation suite.
