# Proposals

Designs for Zeta that ask the owner for decisions: each one weighs
options, recommends one, and names the questions left open. They build
on the notes in [research/](../research/README.md), which record what we
learned from other systems; a proposal records what we intend to do
about it. Once decided, [SPEC.md](../SPEC.md) holds the requirements and
[EVOLUTION.md](../EVOLUTION.md) the decision; a proposal stays as the
reasoning behind them, marked when superseded.

Each proposal is dated, marks its own reasoning **[analysis]** and facts
from memory **[unverified]**, and is updated in place rather than
replaced.

| Proposal | Subject | Updated |
|---|---|---|
| [storage-engine.md](storage-engine.md) | Keep, combine or adopt: what to do with Zeta's storage engine | 2026-12-17 |
| [architecture.md](architecture.md) | Consensus, an API for transfers and checked arithmetic, latency under load, availability, verification | 2026-12-17 |
| [multi-raft.md](multi-raft.md) | Many ranges per node: shared log, shared engine, steps M1-M6, questions for the owner | 2026-12-17 |
| [hlc-mvcc-cdc.md](hlc-mvcc-cdc.md) | Stage 4 plan: HLC commit timestamps, resolved timestamps from the log, MVCC retention in the engine, a change log per range for CDC (superseded by cdc.md) | 2026-12-19 |
| [cdc.md](cdc.md) | CDC as a state feed: a changes index with one entry per record, bootstrap from the beginning, retention of delete markers only; options compared | 2026-12-19 |
| [ssd-storage-directions.md](ssd-storage-directions.md) | Storage on SSDs: a ranked list of engine techniques, Raft log write paths and structural bets (an out-of-place B-tree among them) to prototype and measure | 2026-12-21 |
| [durability-modes.md](durability-modes.md) | Opt-in durability modes: majority in memory, asynchronous replication, memory only; what each loses, what keeps the cluster correct, how to measure them first | 2026-12-21 |
| [forget-markers.md](forget-markers.md) | Forgetting the markers of decided cross-range transactions: participants by age, the anchor after every participant resolved; questions for the owner | 2026-12-22 |
| [cross-range-txns.md](cross-range-txns.md) | Cross-range transactions (M5): HLC, MVCC, parallel commit with intents, wait-die, recovery; the gated changes it needs | 2026-12-18 |
| [client-api.md](client-api.md) | One shape for the Rust and Go client APIs before the first release: put, insert and update, options and builders, scans and feeds as loops; questions for the owner | 2026-12-24 |
| [replica-placement.md](replica-placement.md) | More nodes than replicas: a replication factor, placement kept in the meta range, moving replicas, stages; questions for the owner | 2026-12-24 |
| [waiting-writes.md](waiting-writes.md) | Writes and transactions that wait until their conditions hold, instead of failing and being tried again: a list in the leader's memory, locks and read-decide-write built on it; a question for the owner | 2026-12-24 |
| [scan-filters.md](scan-filters.md) | Filters on scans: a further span that a record must also be in; what it costs, skipping within an index later. Built (E-0344) | 2026-12-24 |
| [ordered-groups.md](ordered-groups.md) | A few ordered logs instead of many ranges and locks: groups and shards, a place in the order agreed before logging, many cores per group; alternatives, evidence, steps; questions for the owner | 2026-12-27 |
| [shards-and-groups.md](shards-and-groups.md) | Shards that move between groups: data apart from logs, moves without copying, one group led by each node, moves only when an operator says so; steps; questions for the owner | 2026-12-28 |
| [idle-writes.md](idle-writes.md) | An idle cluster that writes nothing: freshness on heartbeats, log entries only for promises someone needs; limits, a simpler alternative; set aside until the owner returns to it | 2026-12-25 |
| [regions.md](regions.md) | Zones and regions: the best constellation (three regions, 2+2+1 copies, one home), homes for leaders and copies, which node gets a scan, transactions between regions, timeouts, steps; questions for the owner | 2026-12-30 |
