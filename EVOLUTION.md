# Zeta — Evolution Log

> The project's memory. [SPEC.md](SPEC.md) says what Zeta **is**. This file says
> **how we got here**: decisions and the reasons for them, discoveries,
> approaches we tried and dropped, and decisions we reversed. Read it before
> proposing a significant change, so that we don't repeat a mistake or reopen
> something already settled without new information.

## How to write entries

- Write one only for something that matters beyond its change and is recorded
  nowhere else: how a decision in the spec was reached, a benchmark or
  experiment result, an insight or dead end, or a reversal. Many changes don't
  need one.
- Entries are **append-only** and newest last. Never rewrite history. If an
  entry turns out to be wrong, add a new entry that says so and links back.
  The one exception: the owner may ask for an entry to be rewritten or
  removed.
- Each entry has a number, a date, a type, and the spec IDs it affects:
  - **Decision**: we chose X over Y.
  - **Discovery**: we learned something that wasn't obvious (a performance
    finding, a bug class, a property of a library).
  - **Dead end**: we tried X and it didn't work. Record why, so nobody tries it
    again unknowingly.
  - **Reversal**: we undid an earlier decision. Link to the original entry.
  - **Incident**: a bug that escaped tests. Record the root cause and why the
    tests missed it.
- Keep each entry short: context, what happened, why, consequences. Link to
  commits or PRs where they help.

---

## E-0001 · 2026-12-16 · Decision · Project inception

**The brief**, as the project owner stated it:
- An ultra-fast key-value database with **extremely predictable latency**. It
  must never blow up at random in production the way Postgres does when query
  plans change or autovacuum runs.
- Values are byte blobs. A value can have several keys, including composite
  ones, that support exact lookups and range queries. To explore: do we need to
  know upfront which keys are exact and which are range?
- Distributed using Raft. Easy to deploy on Kubernetes, with **RPO = 0 and
  RTO = 0 for the loss of a zone**. Minimal setup; auto-discovery is desirable.
- Probably Rust.
- **All code is written by AI.** A spec is kept up to date so that the code
  could be regenerated from it, and an evolution log (this file) records the
  history.

**Initial decisions:** a spec-first workflow, with SPEC.md, this file, and
CLAUDE.md as the rules agents follow.

## E-0002 · 2026-12-16 · Discovery · "Exact vs range" is the wrong axis; component order is the right one

Affects: R-DATA-4..7.

An ordered index serves exact lookups at nearly the cost of a hash index. A
hash index only helps point reads, at the price of extra write amplification and
a second structure. So it is not necessary to declare which keys are exact and
which are range. What *must* be known upfront is **the order of components in a
composite key**, because only a prefix followed by a range on the next
component is contiguous. This is how every ordered store works, and it suits us
because the client chooses the index explicitly.

A self-describing, order-preserving tuple encoding (as in FoundationDB's tuple
layer) means indexes need no declared types either. The only schema is
`{name, unique}` per index.

## E-0003 · 2026-12-16 · Discovery · Opaque values mean the server cannot backfill indexes

Affects: R-DATA-3, Q-1.

The database never parses values, so it cannot compute an index key for a
record that already exists. The client must supply index keys with every write,
and adding an index to a keyspace that already holds data needs a
client-driven backfill, or a key-extractor such as WASM. This is recorded as
open question Q-1.

## E-0004 · 2026-12-16 · Decision · No query planner, by design

Affects: §4.2.

The main cause of Postgres latency surprises is the planner switching plans as
statistics drift. Zeta has no planner: every request names the index and the
range it reads. Latency is then a function of the request alone, not of the
statistics. Any future feature that would make the server pick an access path
on the client's behalf contradicts goal #2 and needs explicit sign-off.

## E-0005 · 2026-12-16 · Decision · "RTO = 0" defined as bounded automatic failover

Affects: R-HA-3.

RPO = 0 for a zone loss follows directly from Raft with a majority commit and
at most one replica per zone. A literal RTO of zero is impossible: a Raft group
whose leader was in the lost zone must elect a new leader before it accepts
writes again. Lease expiry plus the election take hundreds of milliseconds to a
few seconds. The requirement is therefore stated as *automatic, with no human
involved, and bounded at ≤ 2 s (tbd)*, so that it can be tested. Groups led
from the surviving zones are unaffected.

## E-0006 · 2026-12-16 · Decision · Rust, with deterministic simulation testing as a core rule

Affects: R-IMPL-1, R-EXEC-3, R-VER-2.

Reasons for Rust: no GC pauses, which matters for goal #2; memory safety; and
a strict compiler. The strict compiler matters more than usual because **every
line is written by AI**: the type checker and borrow checker are a reviewer
that never tires. Zig, as in TigerBeetle, was considered. It has better control
over allocation, but weaker static guarantees and less model training data.
C++ with Seastar was considered too, and rejected on memory safety.

When AI writes all the code, **verification is the bottleneck, not writing
code**. We therefore commit from day one to deterministic simulation testing, in
the style of FoundationDB and TigerBeetle. All I/O, time and randomness sit
behind interfaces the simulator can replace. Adding this later is extremely
expensive, which is why it is a rule now.

## E-0007 · 2026-12-16 · Decision · Begin with a single Raft group; keep multi-Raft possible

Affects: §6.3, R-PART-1.

Multi-Raft, with the choice between global and local indexes, is the most
consequential architectural decision. It depends on expected scale (Q-10),
which is not yet known. v0 uses a single group, which also gives atomic
batches. A single ordered keyspace layout keeps the move to multi-Raft open.

## E-0008 · 2026-12-16 · Decision · Positioning: a production replacement for Postgres and DynamoDB

Affects: §1, R-PERF-1..3. Resolves Q-10.

The project owner's direction:
- Zeta should be a plausible primary database for real production applications
  doing **tens to hundreds of thousands of writes per second**.
- SQL and the dynamic nature of relational databases are rarely used by modern
  applications, yet they are what makes those databases blow up: autovacuum,
  querying without an index, the query planner.
- Applications enforce their schema in code anyway, so mapping data to columns
  adds little.
- The goal is something modern, on an efficient protocol, that is ultra fast,
  ultra predictable and ultra reliable. It should be state of the art, or a
  little beyond.

The first performance bar is to **beat Postgres**. To make that comparison
honest, Postgres must have the same durability: a synchronous standby in
another zone, so that it also has RPO 0. The comparison includes a 24-hour soak
test, because Postgres's worst behaviour (autovacuum, bloat, checkpoints) only
shows up over time.

## E-0009 · 2026-12-16 · Reversal · No single leader: partitioned from day one (reverses E-0007)

Affects: §6.2, §6.3, R-PART-1..4, R-STOR-5.

E-0007 planned to start with one Raft group. The scale target in E-0008 and
the owner's explicit wish ("no single leader whose loss we need to recover
from"; "have all nodes of the cluster be active") rule that out. Building on a
single group and retrofitting partitioning and cross-partition transactions
later is a classic, costly mistake. So the code paths for range routing and the
transaction protocol are multi-range from the start, even if early milestones
run only a few ranges.

Secondary indexes are **global**: index entries are partitioned by index key.
This keeps index scans on a single range and makes indexes strongly
consistent, unlike DynamoDB's global secondary indexes. The cost is that most
writes become cross-partition transactions, so the commit protocol has to be
fast. That is why Q-12 is the top-priority open question.

Two protocol families are being considered:
- Multi-Raft with parallel commits (as in CockroachDB): proven.
- Leaderless consensus (Accord, EPaxos): it removes leader failover entirely
  and makes cross-shard commits cheap, which matches the owner's goals best,
  but it is newer.

A design study should decide between them.

## E-0010 · 2026-12-16 · Decision · Keys can be added to existing records (resolves Q-1)

Affects: R-DATA-2, R-DATA-3, R-DATA-7, R-DATA-9.

The owner wants to be able to attach more keys to a value that already exists,
so it can be found in new ways (by ID, by tenant range, and so on). The model
therefore changed: a record has a primary key plus a **key set** that can
change. `add_keys` and `remove_keys` change it without rewriting the value.
This also settles the backfill problem from E-0003: creating an index is
metadata only, and clients populate it with `add_keys`. The server never needs
to look inside values.

## E-0011 · 2026-12-16 · Decision · Transactions are non-interactive and cross-partition

Affects: §3.3, R-TXN-1..5. Resolves Q-3.

The owner left the atomicity model open ("Redis-style atomicity or
transactions"). We chose this:
- One request carries both the conditions and the writes, like Redis
  MULTI/EXEC with WATCH, or DynamoDB's TransactWriteItems.
- A transaction may span partitions and is strictly serializable.
- Read-modify-write is done optimistically with version conditions.

The reason is latency predictability. Interactive transactions hold locks while
the client thinks, which makes lock-wait tail latency in Postgres and
CockroachDB depend on the slowest client. Non-interactive transactions also
make every key known upfront, and deterministic and leaderless protocols
(Calvin, Accord) depend on that. Optimistic interactive transactions in the
style of FoundationDB are deferred (Q-14).

## E-0012 · 2026-12-16 · Decision · Change data capture is a first-class API

Affects: §3.5, R-CDC-1..7, R-VER-7.

The owner wants it to be very easy to subscribe to changes on a subset of
tables, and to catch up after a disconnect. The design:
- Ordered per record.
- Transaction ids and commit timestamps on every event.
- **Resolved-timestamp watermarks**, so that consumers can rebuild a
  transactionally consistent state.
- Opaque cursors that make resuming gapless.
- Bounded retention, with a "snapshot, then stream" recovery path once a
  cursor has expired.

Retention is bounded on purpose. An unbounded change log would be a disk-space
failure waiting to happen. Adapters for Kafka, NATS and similar systems are
built outside the core.

## E-0013 · 2026-12-16 · Decision · Custom binary protocol with smart clients (resolves Q-4)

Affects: R-WIRE-1..4.

The owner asked for "an inherently efficient protocol". gRPC brings HTTP/2
framing, protobuf encoding and allocation-heavy libraries, all of which make
tail latency harder to control. A fixed-layout, multiplexed binary protocol
gives full control. Smart clients route each request to the right node, which
saves a hop. That matters more here than in most systems, because the network
hop is a large share of a sub-millisecond read.

## E-0014 · 2026-12-16 · Decision · Zone loss: wait by default; re-replicating is one command (resolves Q-6)

Affects: R-HA-5.

The owner's direction: by default, wait for a lost zone to come back. It must
still be easy to re-replicate into a new zone or into the surviving zones.
Declaring a zone permanently lost is a human decision, so it stays a single
explicit command and is not automatic.

## E-0015 · 2026-12-16 · Decision · No regeneration drills

Affects: governance.

We considered and rejected periodic "regeneration drills": deleting a component
and rebuilding it from the spec alone, to find gaps in the spec. The idea is
sound but too slow and expensive for the value it gives at this stage. Spec
fidelity relies instead on the spec-first rule in CLAUDE.md, on traceable
requirement IDs, and on the conformance suite (SPEC §10).

## E-0016 · 2026-12-16 · Decision · Soak test shortened to an accelerated 1 h run (amends E-0008)

Affects: R-PERF-3.

There is no infrastructure yet for a 24 h soak. Its purpose is to let debt
build up (from compaction, garbage collection and old-version cleanup) and show
whether latency degrades. That doesn't need wall-clock time. It needs churn. So
the test now runs for 1 h on a small dataset that gets overwritten at least
10×, and compares p99.9 at the start and the end. The 24 h soak remains the
eventual target.

## E-0017 · 2026-12-16 · Discovery · Leaderless consensus is a poor fit for our read-latency target

Affects: §6.3, Q-12.

Looking at the downsides of the leaderless option (Accord, EPaxos) changed the
leaning to Multi-Raft. The deciding issue is reads. With a leader lease, Raft
serves a linearizable read locally in well under a millisecond. A leaderless
protocol has no lease holder, so a linearizable read needs a quorum round
across zones. That conflicts with the read target in §4.1 for most real
workloads, which mostly read.

Secondary concerns:
- tail latency becomes bimodal under contention, as conflicting transactions
  fall to the slow path;
- a transaction can block behind another whose coordinator crashed until
  recovery runs;
- batching is harder;
- changing which nodes hold a range is harder;
- the EPaxos family has a history of subtle bugs in its recovery protocol.

What leaderless buys — no pause when a node fails — is worth less with
Multi-Raft than it sounds. Only ranges led by the failed node pause: about 1/N
of ranges for a node, or 1/3 for a zone. The pause is bounded to about a
second, against tens of seconds for a typical Postgres failover.

Correction: an earlier draft of SPEC §6.3 said Accord ships in Cassandra 5.
That was not verified. The spec now says only that Accord was designed for
Cassandra (CEP-15).

## E-0018 · 2026-12-16 · Decision · Multi-Raft with parallel commits (resolves Q-12)

Affects: §6.3, R-REPL-2, R-HA-2, R-HA-3, R-TXN-6, R-TXN-7.

The project owner chose Multi-Raft, on the reasoning in E-0017. Every range is a
Raft group. Leaders and leases are spread across all nodes. Cross-range
transactions use parallel two-phase commit, which costs one consensus round on
the fast path; that is possible because every key is known upfront (E-0011).
Leaderless consensus can still be revisited later, behind the R-REPL-1
interface.

Two questions remain open:
- Q-9: write our own Raft, or use a library that is a pure state machine with
  no I/O of its own.
- Q-18: exactly how HLC timestamps give strict serializability across ranges.

## E-0019 · 2026-12-16 · Decision · Protobuf message bodies inside our own framing, plus a gRPC gateway (amends E-0013)

Affects: R-WIRE-1, R-WIRE-5.

The owner asked whether protobuf would work, for familiarity and tooling, if it
has no meaningful downsides. The analysis:
- **Encoding speed is not the problem.** Decoding a small protobuf message
  takes on the order of hundreds of nanoseconds. That is negligible next to the
  network hop and fsync. Its schema-evolution rules are also better than
  anything we would design ourselves.
- **The real costs lie elsewhere.**
  - Typical protobuf libraries allocate per message and per field, which
    conflicts with R-EXEC-2.
  - Large `bytes` fields get copied unless care is taken.
  - Protobuf defines no framing, multiplexing or streaming.
  - gRPC as the transport would add HTTP/2 and its libraries' tail-latency
    behaviour to the data path, and that was the concern in E-0013.

The resolution:
- protobuf for message bodies, defined in published `.proto` files;
- our own thin framing for multiplexing;
- a zero-allocation decoder on the server, which still follows the protobuf
  wire format exactly;
- a gRPC gateway serving the same services, so that standard tools work.

The cost is a little encoding overhead, which is accepted. If benchmarks later
show protobuf decoding on a hot path, that path can get a specialized decoder;
the wire format does not change.

## E-0020 · 2026-12-16 · Decision · Consistent and stale reads are both first-class (resolves Q-2)

Affects: R-CONS-3..6.

The owner pointed out that Postgres serves stale reads from read replicas
anyway. That is true, and worse than it sounds: replica lag in Postgres is
unbounded and invisible to the application. Even a synchronous standby is
stale for reads unless `remote_apply` is used.

Zeta offers four read modes:
- `strong`, the default;
- `session`, which gives read-your-writes and is what most applications want
  from a replica;
- `bounded`;
- `as_of`.

The three non-strong modes are served by the nearest replica, using closed
timestamps (as in CockroachDB). With Multi-Raft, strong reads are already fast
at the server, because the leaseholder serves them locally. The weaker modes
save the cross-zone hop to the leaseholder, and they spread read load across
every replica. A non-strong read never fails for lack of freshness; it falls
back to the leaseholder instead.

## E-0021 · 2026-12-16 · Decision · Test tiers; extended tests only on request

Affects: §10.1, R-PERF-3, R-VER-2, R-VER-4, CLAUDE.md.

The owner wants fast iteration during development. There are three tiers:
- **quick**, ≤ 5 min, after every significant change;
- **full**, ≤ 60 min, at the end of a session;
- **extended**, which includes the soak test and fuzzing with fresh seeds, and
  runs only on explicit request.

Any check that is too slow for its tier moves down a tier; it is never deleted.

## E-0022 · 2026-12-16 · Decision · Use an existing Raft library: `raft-rs` (resolves Q-9)

Affects: R-IMPL-5.

The project owner's direction: use an existing library unless it has real
downsides, and expect to find any such downsides through benchmarking and
profiling rather than by speculating upfront.

`raft-rs` is the proposed choice because:
- it is a pure state machine that does no I/O of its own, so it runs unchanged
  under deterministic simulation (R-EXEC-3);
- TiKV has run it in production for years.

`openraft` was the main alternative. It brings its own async runtime
abstractions, which make deterministic simulation harder.

Risks to watch:
- allocation per message and per log entry;
- the cost of driving thousands of Raft groups on one node;
- its dependencies.

If profiling shows any of these hurting, record it as a Discovery entry before
replacing the library.

## E-0023 · 2026-12-16 · Decision · Project principles, simplicity first

Affects: SPEC §1.4, CLAUDE.md.

The owner asked for "keep things simple where possible" to be a project
principle. SPEC §1.4 now lists the principles that earlier decisions were
already following implicitly:
1. Simplicity.
2. Measure before optimizing.
3. Proven over novel. E-0017 and E-0018 applied this.
4. Predictable over peak.
5. Bounded everything.
6. Explicit over magic. E-0004 applied this.
7. Zero configuration.
8. Testable by construction. E-0006 applied this.

## E-0024 · 2026-12-16 · Decision · Serializable with no stale reads, without special clocks (resolves Q-18)

Affects: R-CONS-1, R-CONS-7, R-TXN-7, R-VER-3, §6.1.

The owner's constraints: no special clocks (no TrueTime, PTP or ClockBound
requirement), and no performance compromise.

Full strict serializability across ranges requires one of these, and each
violates a constraint:
- a trusted bound on clock error, with commit-wait (Spanner);
- a central timestamp oracle (TiDB/Percolator), which is a single leader and
  adds a round trip;
- a global sequencer (Calvin);
- or extra communication on every transaction.

CockroachDB's uncertainty intervals avoid all of those, but cause random read
restarts, which conflicts with goal #2.

**Chosen guarantee:**
- serializable everywhere;
- no stale reads;
- strictly serializable within a range.

There is no clock dependency for correctness, and no added latency:
- Writes take the highest HLC among their participants' leaseholders.
- Strong reads are served at the leaseholder's HLC, after resolving any
  in-flight intents.
- Multi-range strong reads use at most one extra round: they re-read at the
  highest HLC observed.

The single permitted anomaly is R-CONS-7: when two transactions on disjoint
ranges happen one after the other in real time, a reader concurrent with
both may see them in the opposite order. Applications that care add a
condition linking T2 to T1, which forces the order through the database.

This is still stronger than the defaults of Postgres (Read Committed) and
DynamoDB (eventually consistent reads).

Rejected for now: opt-in commit-wait on clusters with bounded clocks, to get
full strict serializability. It can be revisited.

Validation: the consistency checker (R-VER-3) checks for exactly this
guarantee, and the simulator injects large clock skew to show that
correctness does not depend on clocks.

## E-0025 · 2026-12-16 · Decision · Decisions are provisional and validated during development

Affects: SPEC §0, CLAUDE.md.

The owner's position: decisions such as protobuf with gRPC, Multi-Raft and
the consistency model are made so we can move forward. They will be
validated during development, and we reserve the right to change them. A
[DECIDED] status therefore means "build on this", not "this is permanent".
Evidence against a decision is surfaced promptly and handled with a Reversal
entry. Agents never reverse a decision silently.

## E-0026 · 2026-12-16 · Decision · Staged delivery; ARCHITECTURE.md and ROADMAP.md

Affects: governance.

The project owner asked for staged delivery. The stages are:
1. a single-node MVP;
2. replication;
3. multiple ranges and transactions;
4. read modes and CDC;
5. Kubernetes and operations;
6. performance and hardening.

Each stage goes about 60–80% of the way, with tests and benchmarks, to
confirm the direction before polishing. ROADMAP.md tracks the stages.

The owner also asked for ARCHITECTURE.md as a third document: SPEC says
*what*, ARCHITECTURE says *how*, EVOLUTION says *why*. Diagrams are ASCII.

## E-0027 · 2026-12-16 · Decision · Stage 1 storage: redb behind one module; Rust 1.100

Affects: §5 (Q-5), ARCHITECTURE §3.5.

Following Principle 2 (use a library, then measure), stage 1 stores data in
**redb**, an embedded copy-on-write B-tree written in Rust. We did not write
our own engine. redb was chosen over RocksDB and fjall for two reasons:
- its pluggable `StorageBackend` lets it run on our simulated disk, so we can
  crash-test it deterministically;
- it does no background work of its own.

All redb usage is confined to `store.rs`, so it can be replaced later. This
is a stepping stone, not the answer to Q-5.

redb 5 requires Rust 1.90 or newer, so the toolchain moved from 1.87 to
**1.100.1**, the current stable release. The owner approved the upgrade and
the dependencies: tokio, prost, bytes, redb, hdrhistogram and tokio-postgres.

## E-0028 · 2026-12-16 · Discovery · redb's default crash recovery walks the whole database

Affects: R-HA-3, R-LAT-1.

After an unclean shutdown, redb by default rebuilds its allocator state by
walking the entire database and verifying checksums. Recovery time therefore
grows with data size. That makes restarts unbounded, which hurts RTO and
predictability.

With **quick-repair** turned on, redb saves allocator state on every commit
and uses two-phase commit, so recovery is almost instant. Commits get slower:
in benchmarks, W2 and W3 throughput was about 40% lower than without it.

Decision: quick-repair is on by default, because bounded recovery beats
throughput (goal #2). The write-path redesign (E-0029) should make the
trade-off moot.

## E-0029 · 2026-12-16 · Discovery · Durable B-tree commits are the write bottleneck; durability must come from a log

Affects: Q-5, stage 2 plan, R-PERF-1.

Stage 1 baseline. Both systems ran in Linux containers with 4 CPUs and 4 GB
each, with 200k records, 1 KiB values and 64 clients
(`bench-results/stage1-20261216-015506.jsonl`).

| Workload | Zeta ops/s | Zeta p99 / p99.9 (ms) | Postgres ops/s | Postgres p99 / p99.9 (ms) |
|---|---|---|---|---|
| W1 point read | 240,877 | 0.96 / 1.98 | 162,736 | 1.14 / 35.3 |
| W2 insert with 2 keys | 6,208 | 21.0 / 51.2 | 32,869 | 4.7 / 28.7 |
| W3 update | 3,744 | 25.9 / 41.8 | 31,520 | 5.1 / 12.7 |
| W4 scan, 100 records | 13,220 | 10.9 / 13.3 | 15,442 | 45.5 / 54.8 |
| W5 mixed | 13,652 | 23.2 / 28.3 | 63,015 | 5.9 / 11.9 |

Reads, including scans, win clearly, especially in the tail. Writes lose by
5–8×.

The cause is redb's commit. Each durable commit writes the changed tree pages
in random places and fsyncs them, twice with quick-repair, which takes about
10–20 ms per commit. Postgres fsyncs only a sequential WAL append, which takes
about 1–2 ms, and writes data pages lazily.

An experiment with redb commits that skip fsync (the benchmark-only
`--unsafe-no-fsync` flag) reached:
- **W2: 75,653 ops/s**;
- **W3: 106,354 ops/s**;
- **W5: 95,721 ops/s**;
- all with p99 around 1–2 ms.

So the engine's logic is fast, and durability is the whole cost.

Consequences:
- Durability must come from an **append-only log** with group commit. The
  tree is then applied without fsync, and checkpoints are paced.
- In stage 2 the Raft log is that log. This is also evidence for Q-5 leaning
  towards a log-structured design: LSM, or tree plus WAL.
- Raising concurrency to 512 only reached 8.4k ops/s for W3, with a p50 of
  67 ms. Bigger batches do not fix the problem; they make commits more
  expensive.

## E-0030 · 2026-12-16 · Discovery · Unpaced background flushing causes latency spikes (preliminary)

Affects: R-LAT-3.

In the no-fsync experiment, p99.99 reached 200 ms–1 s while p99 stayed
around 1 ms. The likely cause is the operating system writing back dirty pages
in bursts when nothing paces it, which is the hazard R-LAT-3 exists for. This
is not yet confirmed. Stage 2's checkpointing must pace its flushes explicitly
(for example, a sync per fixed amount of data written), and the benchmark must
show that the tail stays flat.

## E-0031 · 2026-12-16 · Discovery · Benchmark in Linux containers, not on macOS

Affects: benchmarking practice.

On macOS a durable commit took 15–25 ms, because the fsync used there
(`F_FULLFSYNC`) is expensive. That says nothing about Linux servers.
Benchmarks therefore run in Linux containers (OrbStack/Docker), with Zeta and
Postgres under identical limits. They build with `scripts/build-linux.sh`.

The container's virtual disk is still not production NVMe. Treat the numbers
as **relative** (Zeta against Postgres on the same setup), never as absolute.

## E-0032 · 2026-12-16 · Discovery · Test oracles must compare hidden state; the full tier earns its keep

Affects: R-VER-1, R-VER-5.

The crash test at 20× seeds, run in the full tier, failed at seed 2055 on a
test bug. The oracle compared records but not the version counter. Suppose a
failed batch puts a record and then deletes it. If that batch lands, the
records look exactly like the "before" state, but the version counter has
moved. The oracle picked the wrong prefix, and later versions diverged.

The fix: the full-state comparison includes `last_version`. Lessons:
- compare **all** state, including the version counter, not just the user-visible data;
- the quick tier's 200 seeds missed this, and 4,000 seeds found it, which is
  why the full tier exists.

Mutation checks were used to confirm the tests can fail. Each of four
injected bugs was caught:
- stale index entries left behind;
- a skipped unique check;
- an off-by-one paging cursor;
- an unpersisted version counter.

## E-0033 · 2026-12-16 · Decision · North star: the best database for applications, and a Postgres contender

Affects: SPEC §1.1, §1.3, Q-19..Q-23.

The project owner stated the north star. Zeta should be the best database for
(web) applications, including serious ones such as ledgers and payment
platforms, and a reasonable contender to eventually replace Postgres as the
de facto default. It should be:
1. easy to deploy yourself;
2. suitable for cloud providers to offer as a managed service.

There are surprisingly few key-value databases with managed options. The
owner acknowledges that this is very ambitious.

Ledgers, payments and managed offerings raise the bar in ways the spec did not
yet cover, so they are recorded as open questions:
- **Backups and point-in-time recovery (Q-19).** Nobody runs payments
  without them.
- **Idempotent requests (Q-21).** A client that times out cannot know
  whether its write was applied. Conditional writes help, but request-level
  idempotency keys make retries safe in general. This matters most for
  payments.
- **Multi-tenancy, isolation, quotas and metering (Q-20).** These are still a
  non-goal for v1, but the design must not rule them out, because cloud
  providers need them.
- **Licence (Q-22).** It affects adoption by cloud providers, and it is the
  owner's call.
- **Online upgrades (Q-23).** Format compatibility across versions.

## E-0034 · 2026-12-16 · Decision · Stage 2 write path: the Raft log is the only write-ahead log

Affects: SPEC §4, ARCHITECTURE §3, `zeta-replica`.

E-0029 showed that durable B-tree commits cannot carry the write load. Stage 2
therefore makes the **Raft log the node's only fsynced write-ahead log**:
- The log is segmented and append-only. Each record is
  `len:u32 crc32c:u32 kind:u8 body`, with kinds ENTRIES, HARD (hard state),
  COMPACT and RESET (snapshot installed). A torn tail of the last segment is
  cut on open; a bad record anywhere else is corruption.
- The state machine is redb, committed **without** fsync. The applied index
  is written in the same transaction as the data, so after a crash the node
  replays the log from exactly the right place.
- Periodically a durable redb commit (a **checkpoint**) makes the state
  durable, and the log is compacted up to it. A leader also keeps what
  lagging followers still need, unless the log exceeds its bound.
- **Logical replication:** log entries are write batches (an internal
  protobuf `Command`), applied deterministically on every replica. The
  leader proposes everything waiting as one entry, so one fsync covers many
  client writes (group commit).
- **Snapshots** are a full dump of the state machine (bounded at 256 MiB for
  now; streaming is a ROADMAP item). The leader reports `Finish` as soon as
  the snapshot is handed to the transport; a lost one is simply re-sent.

The simulator (3 replicas, loss, duplication, partitions, crashes with torn
writes) checks agreement, results against the reference model, durability,
no stale reads and convergence. Mutations it catches: reads that skip
ReadIndex, a missing log fsync, an over-long lease. At 320 seeds it ran 2,864
crashes, 2,156 partitions, 1.08 M writes and 720 k reads with no violation.

## E-0035 · 2026-12-16 · Discovery · raft-rs needs protoc 3.x and protobuf 2

`raft-proto`'s build script rejects any protoc that does not report version
3.x, and current protoc reports 36.x. `scripts/protoc-compat` answers
`--version` with a 3.x string and passes everything else through; it is set
in `.cargo/config.toml`. The generated code works with modern protoc.

raft-rs 0.7 also pins the `protobuf` 2 crate (rust-protobuf), so the Raft
messages use that crate while everything else uses prost. Peers send raft-rs
messages as-is inside `MSG_RAFT` frames. If raft-rs ever moves on, this shim
and the second protobuf crate go away.

## E-0036 · 2026-12-16 · Discovery · raft-rs `LeaseBased` reads are unsafe; Zeta uses its own lease

Affects: SPEC R-HA-2, `zeta-replica`.

raft-rs offers `ReadOnlyOption::LeaseBased`, which serves reads on the
leader without a quorum round. The simulator showed it **serves stale
reads**: an isolated leader keeps believing it leads until its next
check-quorum, and an experiment measured up to 73 ms in which a new leader
already accepted writes while the old one still served reads. TiKV's notes
reach the same conclusion. Zeta instead:
- uses `Safe` ReadIndex rounds, and grants itself a lease only from a
  completed round: until `issue_tick + election_ticks - 2`, counted from when
  the round was **issued**, so the lease always ends before any other node
  can win an election;
- makes a restarted node drop vote and pre-vote requests for its first
  election timeout, so a restart cannot shorten an election (a node that
  forgot its timer would otherwise vote early);
- grants no lease while a leadership transfer is in progress, since a
  transfer deliberately skips the election timeout;
- renews the lease ahead of expiry, so reads normally take the local path.

Two raft-rs behaviours cost time to discover:
- raft-rs **silently drops** a ReadIndex request until the leader has
  committed an entry in its current term. The lease is only requested after
  `commit_to_current_term()`, and a round that never answers is retried after
  one election timeout.
- raft-rs draws election timeouts from `thread_rng`. For determinism Zeta
  overrides each one with `set_randomized_election_timeout` from its seeded
  generator.

The regression test `isolated_leader_never_serves_stale_reads` requires the
old leader to hold a lease when it is cut off. With a 2E lease it fails at
seed 0.

## E-0037 · 2026-12-16 · Discovery · redb is a poor fit for "log as WAL, checkpoint rarely"

Affects: the stage 3 storage question (ROADMAP), possibly SPEC R-IMPL-4.

With the stage 2 write path, a single node does 11–17 k updates/s against
Postgres's 22–32 k at the same 2 CPUs, with p99.9 of 200–700 ms against
Postgres's 30–60 ms. Profiling the replica thread under W3:
- ~98% busy; ~75% of it in the log fsync, which costs 0.85–2.7 ms here,
  against a steady 0.8 ms for a plain `dd` with O_DSYNC on the same disk;
- about 32 writes per fsync at 64 clients, since half of them are always
  waiting for the previous batch's reply (the loop is serial);
- every 64 MiB of log, a redb **checkpoint stalls the thread for ~190 ms**.
  That stall is the whole write tail.

What does not help (each measured):
- checkpointing more often: 8 MiB or 2 MiB checkpoints still take
  130–460 ms each, and throughput drops;
- turning off quick-repair;
- a background thread that fsyncs `state.redb` every 20–100 ms to spread the
  writeback: checkpoints stay as slow and log fsyncs get slower;
- more CPUs (6 instead of 2);
- preallocating log segments: on this btrfs, an fsync that grows the file
  costs the same as one that does not.

A standalone measurement explains it. After N unsynced redb commits of 32
updates (50 k records of 1 KiB), a durable commit costs about 50 ms of CPU
(on tmpfs) plus about 130 ms of disk, for any N ≥ 2,000, and the file grows
from 136 to 272 MiB. redb cannot reuse a page freed by an unsynced commit
until the next durable one, so every unsynced commit writes fresh pages, and
the durable commit must write out and fsync all of them, plus the freed-page
lists, while holding the only write transaction.

Postgres, by contrast, checkpoints in a background process that spreads its
writes, and commits never wait for it. Zeta needs the same property: the
state machine must make itself durable **without blocking apply**. Options,
for the owner to decide (a new engine or dependency is human-gated):
1. Keep redb and accept a ~200 ms write stall every 64 MiB.
2. An LSM-style state machine: the Raft log is already the WAL, so the
   engine only needs a memtable, background flushes to immutable sorted
   files, and compaction. That could be an existing crate (fjall; RocksDB as
   TiKV does) or Zeta's own engine, which the owner is open to if it is
   worth it. Our own would be small, because it needs no WAL of its own, and
   would run under the simulator.
3. Overlap the log fsync with apply (a log-writer thread; raft-rs supports
   asynchronous persistence). This is worth ~20% whatever the engine, and is
   TiKV's main lesson.

## E-0038 · 2026-12-16 · Discovery · Stage 2 against Postgres, Redis, SQLite and TiKV: numbers and lessons

Affects: ROADMAP (stage 3 priorities). Script: `scripts/bench-stage2.sh`.

Setup:
- OrbStack's Linux VM; each database node gets 2 CPUs and 2 GiB, and the
  load generator gets 4 CPUs.
- 100 k records of 1 KiB, 64 concurrent clients, 15 s per workload.
- Every system acknowledges a write only once it is durable.
- All containers share one btrfs disk, whose fsync costs ~0.8 ms.
- Write numbers vary by up to ~40% between runs (Postgres W2: 17 k and 27 k).

| ops/s (p99.9)       | W1 get        | W2 insert     | W3 update     | W4 scan 100  | W5 mixed      |
|---------------------|---------------|---------------|---------------|--------------|---------------|
| Zeta, 1 node        | 179 k (2 ms)  | 11.4 k (58)   | 10.7 k (464)  | 7.9 k (21)   | 16.7 k (17)   |
| Zeta, 3 nodes       | 172 k (2 ms)  | 7.5 k (558)   | 6.1 k (510)   | 7.5 k (25)   | 13.0 k (23)   |
| Postgres 17         | 74 k (68 ms)  | 17–27 k (39)  | 23–26 k (29)  | 8.3 k (90)   | 37–40 k (59)  |
| Redis 7, AOF always | 184 k (1 ms)  | 12.2 k (38)   | 16.6 k (26)   | 2.2 k (69)   | 11.2 k (23)   |
| SQLite, in process  | 115 k (30 ms) | 1.1 k (3 s)   | 1.1 k (5.5 s) | 80 k (56)    | 4.9 k (1.7 s) |
| TiKV 8.5, 1 store   | 40 k (25 ms)  | 4.4 k (59)    | 6.0 k (50)    | 2.6 k (78)   | 10.4 k (53)   |

Where Zeta stands:
- **Point reads** match Redis and are 2.4× Postgres, with the tightest tail.
  The lease makes a strong read a local B-tree lookup.
- **Scans** tie with Postgres. At ~100 KiB per response, W4 is mostly
  network and encoding; SQLite's 80 k shows what skipping the network buys.
- **Writes** run at about half of Postgres, and the **write tail is 10×
  worse**. The cause is redb (E-0037).

What each system's architecture teaches us:
- **Postgres:**
  - group commit on one WAL, with checkpoints and page writeback in
    background processes, so commits never wait for them;
  - its tail is flat for writes, but reads are capped by one process per
    connection.
  - Lesson: durable-state maintenance must be off the commit path.
- **Redis:**
  - one thread, everything in memory;
  - AOF with `appendfsync always` fsyncs once per event-loop turn before
    replying, which is group commit;
  - AOF rewrites run in a forked child.
  - It matches our reads and beats our writes with a flat tail, despite one
    core, because nothing but the fsync is ever on the write path. Its W4 is
    poor because scripts run on that single thread.
  - Lesson: "in-memory state + log + background compaction" gives flat
    tails, which is what an LSM state machine would give us.
- **SQLite:**
  - one writer at a time, and each commit fsyncs on its own, with no group
    commit;
  - that is a 1.1 k writes/s ceiling with multi-second queueing tails, while
    in-process reads are the fastest of all.
  - Lessons: group commit is not optional; and a later embedded or
    co-located read path could pay off for scans.
- **TiKV** (RocksDB, plus raft-engine for the log):
  - every transaction fetches a timestamp from PD (TSO), and a write is
    two-phase (prewrite, then commit), which is two Raft writes;
  - every read needs a TSO round trip first, hence 40 k reads/s and 4–6 k
    writes/s.
  - Its tails are flat, because RocksDB flushes and compacts in the
    background.
  - Lessons: avoid a central timestamp oracle and 2PC on the single-range
    path (SPEC R-TXN-6/7 already do); background engine work must never
    block apply.

The common thread: every system with a flat write tail keeps state
maintenance off the commit path. Zeta's next performance step is therefore
the state machine's storage (E-0037), not the consensus layer.

## E-0039 · 2026-12-16 · Decision · Agents commit on their own, in small traceable steps

Affects: CLAUDE.md "Commits".

The owner asked agents to commit whenever it makes sense, and to decide how,
since the project is run entirely by AI. The rules:
- **When.** Commit after every coherent, green step, and before every risky
  experiment. Earlier in stage 2, a mutation test nearly destroyed
  uncommitted code, and scratch backups were the only safety net.
- **Size.** One subsystem per commit; each commit builds and passes the
  quick tier; human-gated changes are isolated so they can be reviewed
  exactly.
- **Messages** are readable prose for a human skimming history. They say
  why a change was made, how it was verified and measured numbers: what the
  diff cannot show. They name no approvers, since the owner co-authors the
  commits. They do not list which docs or spec
  entries changed. The owner preferred this to a structured trailer format.
- **Push.** Humans push.

## E-0040 · 2026-12-16 · Decision · Dependency version bumps are not human-gated

Affects: CLAUDE.md "Human-gated changes", `.github/`.

The owner does not want to approve each dependency update. Dependabot PRs,
including major versions, auto-merge once the required CI checks pass. CI
(the quick tier, plus cargo-deny) is the gate. Adding a **new** crate
remains human-gated.

## E-0041 · 2026-12-16 · Discovery · Known security advisories in the dependency tree

Affects: `.github/deny.toml`, the CI audit (R-IMPL-4).

cargo-deny found 8 RUSTSEC advisories. They are listed as ignored, with
reasons, so that the audit starts green and any **new** advisory fails CI:
- **RUSTSEC-2024-0437, protobuf 2, via raft-rs 0.7.** Parsing a crafted
  message can recurse without bound. This is on the consensus path: peers'
  Raft frames are parsed with it, and the client port currently accepts Raft
  frames from anyone (no authentication, Q-8). Mitigation, until raft-rs
  moves off protobuf 2: authenticate peers, or move them to a separate port,
  before any deployment that untrusted clients can reach.
- **Seven advisories in rustls 0.21, rustls-webpki 0.101, h2 and related
  crates**, via tikv-client 0.4. Only `zeta-bench` uses them; they are never
  linked into Zeta.

## E-0042 · 2026-12-17 · Experiment · Zeta's own log-structured engine, behind the store interface

Affects: Q-5, ARCHITECTURE §3.5, `zeta-core/src/lsm/`, `zeta-core/src/store/`.

**Why.** E-0037 showed that redb cannot make its state durable without
blocking apply for ~190 ms, and E-0038 that every system with a flat write
tail keeps state maintenance off the commit path. The state machine of a
replicated node needs very little from an engine: snapshot reads, ordered
scans, atomic batches, and *some* way to become durable up to a known log
index without blocking writes. The Raft log already provides the write-ahead
log, so an LSM without a WAL of its own is the natural fit.

**Why our own, not a crate.** RocksDB and fjall spawn their own threads and
use the file system directly, which breaks deterministic simulation
(R-EXEC-3), and a new crate is human-gated anyway. The engine is small
(~900 lines): a `BTreeMap` memtable with versions tagged by commit sequence
number, immutable sorted runs with CRC-checked blocks and a bloom filter, a
manifest that names the live runs and the *durable tag*, and size-tiered
merging. It spawns nothing and does all I/O through the `Vfs`; the caller
drives background work (a thread in the server, random moments in the
simulator).

**Status.** An experiment, selectable with `DbOptions::engine` (and a
`--engine lsm` server flag for benchmarks; not a supported setting). redb
stays the default, because switching changes the on-disk format and
answers Q-5, both of which are the human's call. It is tested by a model
test with crashes (1,000 seeds), and by the replication simulation on every
odd seed. A mutation that drops a run on recovery fails the simulation at
once.

**Discoveries.**
- `BTreeMap::range` panics on an empty excluded range such as `(a, a)`. The
  memtable treats empty or inverted bounds as an empty range.
- With flushes much more frequent than merges, runs pile up: merging must
  take priority above a run count (12), or reads degrade without bound.

## E-0043 · 2026-12-17 · Discovery · Review of the LSM engine: what it found

Affects: E-0042, ARCHITECTURE §3.5.

A fresh-agent review of E-0042 found no data-loss or isolation bug in normal
operation, but these problems, now fixed:
- **Write amplification.** The first merge policy rewrote the bottom run
  whenever newer data reached a quarter of it: every byte was rewritten
  about log₁.₂₅(data / memtable) times, ~30× at 100 GiB. Merging is now
  size-tiered (log_ratio).
- **Apply could wait for a merge.** Backpressure ran inside `freeze`, after
  the commit, and could merge. It now runs before the commit, only flushes,
  and stalls for a merge only at 20 runs. That also restores "an error means
  nothing was applied". The proper answer to sustained overload is to shed
  writes at admission (R-LAT-2), not to stall apply: a follow-up.
- **A checkpoint froze tiny memtables on every step** once the log exceeded
  its cap, because the LSM's durable index lags. A checkpoint now freezes
  only when nothing frozen is waiting.
- **Corruption read as a torn write.** Any manifest with a bad checksum made
  recovery fall back to an older one, or to nothing, deleting every run.
  Since the old manifest's removal is now synced, a bad newest manifest is
  torn only if its predecessor still exists; otherwise it is corruption.
- **Ordering:** run directory entries are synced before the manifest that
  names them; the run footer is under the checksum; a missing run is
  corruption, not an empty file; a failed commit stops further durable work
  until reopening; partial runs are removed on failure.
- **Engine identity:** a node started with the other engine opened an empty
  store. A new LSM now writes its manifest at once, and the replica refuses
  a directory holding the other engine's files.

The model test previously crashed only between operations, when every file
was synced, so none of the crash paths above were exercised. `SimVfs`
gained `arm_failure_all`, which also fails files created later and directory
operations; the model test uses it to cut flushes, merges and snapshot
installs at any I/O step. A mutation that drops the run fsync now fails at
seed 0. Not yet covered: the simulator's `sync_dir` makes the whole
directory durable at once, so it cannot show POSIX's per-entry ordering.

## E-0044 · 2026-12-17 · Experiment · LSM vs redb, measured; sending appends before the fsync

Affects: Q-5, ROADMAP "Storage decision", E-0042, E-0037.

**Engine, in process** (600 k keys, `engine_bench` example): after the block
cache and in-place reads, a point read costs 1.10 µs on the LSM against
1.08 µs on redb; a 100-entry scan 7.8 µs against 3.8 µs; loading is 3×
faster (0.75 s against 2.3 s). Before the cache, point reads cost 5.5 µs,
because every read past the bloom filter decoded a whole 4 KiB block.

**End to end** (`bench-stage2.sh`, same containers, ops/s and p99.9 ms; two
rounds, results vary by up to ~20% between runs even on read-only W4):

| | W1 | W2 | W3 | W4 | W5 |
|---|---|---|---|---|---|
| 1 node, redb | 140–156 k | 16.1–17.4 k (78–205) | 16.3–16.4 k (165–446) | 7.1–7.9 k | 13.1–19.8 k |
| 1 node, LSM | 169 k | 14.6–22.4 k (22–24) | 15.4–20.1 k (20–91) | 5.6 k | 16.2–21.3 k (13–17) |
| 3 nodes, redb | 162 k | 7.8 k (280) | 4.6 k (1,028) | 7.2 k | 8.2 k (92) |
| 3 nodes, LSM | 167–175 k | 8.5–8.9 k (138–203) | 6.9–7.4 k (89–145) | 6.6–7.3 k | 12.4–14.4 k (46–96) |

What it shows:
- **The checkpoint stall is gone.** Write tails drop by 3–10×, and 3-node
  W3 and W5 gain 50–60% in throughput. That was the purpose (E-0037).
- **Write throughput on one node is unchanged within noise.** The log fsync,
  not the state machine, bounds it now; the next lever is overlapping that
  fsync with other work.
- **Point reads match redb; scans cost about 2× in process.** W4 end to end
  is within noise of redb on 3 nodes, 10–20% behind on 1 node.
- What remains of the write tail (p99.9 of 70–200 ms on 3 nodes) has another
  cause: all three nodes share one host disk here.

**Sending the leader's appends before its own fsync.** The server sent all
Raft messages only after the leader's fsync and apply, so followers started
their fsync one fsync late. raft-rs already marks those appends as safe to
send early. On branch `experiment/send-before-fsync` (replication logic,
human-gated), the leader sends them at once. A/B on 3 nodes with the LSM,
two runs each, alternating: W2 8.5–8.9 k → 9.2–9.7 k ops/s with p50 6.5 →
5.6 ms; W3 6.9–7.3 k → 7.2–9.5 k with p50 7.0 → 6.1 ms. The p50 drop of
about one fsync was the same in both runs, and on redb too.

**Recommendation for Q-5:** adopt the LSM as the state machine's engine
and remove redb from the replicated path. It removes the stall that
dominated the write tail, costs nothing on point reads, and keeps the whole
storage stack deterministic and testable under the simulator. Known costs:
scans are slower in process; a merge is one unbounded unit of work (merges
need splitting into bounded steps, for example by key range, before data
sizes grow); the engine is ~1,800 lines (with the store interface) that Zeta must own,
twice what E-0042 estimated.

## E-0045 · 2026-12-17 · Design · What stage 3 asks of the storage engine

Affects: Q-5, ROADMAP "Storage decision" and stage 3, R-STOR-4, R-STOR-5,
R-CONS-2, R-CDC-5.

Building the LSM (E-0042) showed where stage 3 will press on it. These
points should shape the on-disk format *before* Q-5 is decided, so that
adopting the engine does not force a format migration a stage later.

**Many ranges on one engine (R-STOR-5).** Thousands of ranges per node
share one engine and one log, with no per-range files or fsyncs.
- *Durability per range.* Today the engine's durable tag is the single
  range's applied index. With many ranges, each range keeps its applied
  index as a key in its own data, written in the same commit as its writes,
  as `Db` already does. A flush then makes every range durable up to the
  index that its own key records, and recovery reads that key per range. The
  engine's tag becomes a flush sequence number; nothing in it is
  per-range. A shared log segment can be dropped once every range's
  durable index covers its entries in that segment.
- *Snapshot installs become range-scoped.* `replace_all` replaces the whole
  engine; with many ranges it must replace one key span. In an LSM that is
  a **range tombstone** over the span plus the snapshot's data as a new run
  above it, so the format needs range tombstones.
- *Splits are metadata only.* All ranges live in one ordered key space, so
  splitting a range moves no data. Merging by key range (also needed to
  bound merge work, E-0044) then aligns maintenance with ranges.

**MVCC (R-STOR-4, R-CONS-2/3, R-CDC-5).** Snapshot reads at a timestamp,
consistent multi-page scans, follower reads at a closed timestamp, and
CDC bootstrap all need old versions to stay readable for a retention
period.
- *Versions on disk.* The memtable already keeps versions, by a node-local
  sequence number; runs keep only the newest. Runs must instead store
  (key, timestamp) pairs, newest first, and merges keep every version newer
  than the retention horizon plus the newest one older than it.
- *Replicated timestamps.* The timestamp must be the HLC timestamp assigned
  by the leaseholder and carried in the log entry, not a local sequence
  number, so that every replica stores identical versions and a follower
  can serve `as_of` reads at a closed timestamp.
- *Read path.* Bloom filters and block search work on the user key, and a
  read at T takes the first version at or below T. The in-place block
  format (E-0044) extends to this directly.

**Recommendation.** If Q-5 is decided for the LSM, its first adopted format
should already carry a per-entry timestamp (zero until stage 3), a range
tombstone entry kind, and per-range applied indexes as data rather than in
the manifest. All three are cheap now and costly after deployment (R-STOR-2
allows format migration, but every migration is a risk). None of this is
built yet; it waits for the decision.

## E-0046 · 2026-12-17 · Decision · Adopt Zeta's own LSM; remove redb

Affects: Q-5 (now decided), ARCHITECTURE §3.5, the on-disk format, the
dependency list.

The owner decided, on the evidence of E-0044, to adopt the log-structured
engine and its on-disk format, and to keep iterating on performance. redb
is removed entirely, not kept beside it: one engine is simpler to reason
about and to test, and nothing else needed redb. `Vfs` files now implement
Zeta's own five-method `File` trait instead of redb's `StorageBackend`.

`Db` is now explicitly the replicated state machine's database: it is
durable only up to its applied index, and a caller replays the log from
there. The stage-1 crash test, which checked that each synced commit
survives, became a recovery test of exactly that contract: crash at any
point (also inside flushes and merges), come back at the applied index,
replay, and get the same results as the first time.

The stage-3 format additions recommended in E-0045 follow in their own
change.

## E-0047 · 2026-12-17 · Decision · Stage-3 fields in the run format

Affects: the run file format (`lsm/run.rs`), stage 3.

Before any data exists in the adopted format, each entry gains what E-0045
found stage 3 needs, so the format does not change again for it:
- a **kind** byte: put, delete, and a reserved **range delete** (value: the
  exclusive end key), for installing a snapshot of one range without
  touching its neighbours. Until range deletes are implemented, a run
  holding one is refused as corrupt rather than misread;
- a **timestamp** (u64), for MVCC versions; 0 until then. Entries will be
  ordered by key, then timestamp descending.

Per-range applied indexes need no format change: they are ordinary keys,
as the applied index already is.

The format number stays 1: the earlier layout only ever existed behind an
experimental flag, so no data in it needs reading (R-STOR-2 applies from
here on). Cost: 9 more bytes per entry, about 1% for 1 KiB values; the
in-process benchmark's point reads moved within noise (1.1–1.4 µs).

## E-0048 · 2026-12-17 · Experiment · Asynchronous log persistence and apply on commit

Affects: the write path (ARCHITECTURE §3.3), consensus (human-gated: on
branch `experiment/async-log`, stacked on `experiment/send-before-fsync`).

**Where the time went.** Counters on the replica thread (1 node, W2, 64
clients) showed the log fsync taking 87% of it: one fsync of ~35 KB per
batch of ~32 writes, at 1.1–3.5 ms each on this host's disk, with apply at
~5 µs per operation. Without the fsync the same path did 57k ops/s instead
of 18k; on 3 nodes sharing one disk, 37k instead of 3k. The fsync times
swing just as much with memtable flushes disabled, so the swings come from
the host's disk, not from the storage engine.

**The hedge the owner asked about.** Raft already commits at a majority,
2 of 3. What it did not do was let the leader's own disk be just one of
the three votes: the leader appended, fsynced, and only then sent or
counted anything, and raft-rs hands entries to the application only once
they are durable locally. Raft permits more (thesis §10.2.1): the leader
may send before its own fsync, commit when two followers hold an entry,
and apply it at once. The upper-bound experiment (the leader skipping its
fsync entirely) doubled 3-node writes, so it was built properly:
- the log hands writes to a `LogWriter`; the server's runs on its own
  thread and coalesces whatever queued during the previous fsync;
- raft-rs's async ready API tracks durability; acknowledgements (append
  responses, votes) wait for their write;
- committed entries are applied when raft-rs's commit index covers them,
  not when raft-rs hands them out;
- the state machine never freezes past raft-rs's persisted index (which
  falls when a conflicting suffix is replaced), so recovery never finds it
  ahead of the log. An earlier hand-written version of that index survived
  a mutation the simulator could not see; raft-rs's own is used instead.

**Verification.** The simulator completes log writes at random later
moments (two thirds of seeds), half-writes or loses queued ones in
crashes, and slows disks, usually the leader's, with crashes during the
slowdown. Mutations caught: releasing acknowledgements before the write
is durable; removing the freeze limit (a node restarts with its state
machine ahead of its log); applying one entry past the commit index.

**Results** (ops/s, two rounds each, same containers; p50 in ms):

| | main | send before fsync | async log |
|---|---|---|---|
| 3 nodes W2 | 6.1k / 5.4k (9.8 / 8.8) | 8.3k / 8.0k (7.4) | 9.5k / 12.7k (4.3 / 4.1) |
| 3 nodes W3 | 6.1k / 6.5k (9.4 / 9.3) | 7.2k / 5.0k (7.8 / 9.1) | 12.5k / 11.1k (4.3 / 4.7) |
| 3 nodes W5 | 8.8k / 10.4k (4.6 / 4.3) | 8.3k / 12.2k (5.5 / 4.4) | 29.6k / 31.0k (0.9) |
| 1 node W2 | 11.7k / 14.2k (5.2 / 2.7) | — | 20.7k / 26.3k (2.1 / 2.2) |
| 1 node W3 | 10.4k / 13.1k (5.8 / 3.1) | — | 25.1k / 24.5k (2.3 / 2.4) |
| 1 node W5 | 20.3k / 16.7k (2.7 / 3.4) | — | 37.2k / 37.0k (1.2 / 1.1) |

Single-node writes now match Postgres in the same containers (W2 26.4k,
W3 24.4k at the last full run). Mixed W5 gains most: a lease read waits
until the leader has applied the commit index, and the leader no longer
waits for its own disk to apply. p99.9 is equal or better; the maximum
still shows occasional spikes of 0.2–0.8 s, as main does (0.1–0.4 s): log
fsyncs stuck behind the storage engine's write bursts (E-0049).

**Review.** A fresh-agent review found no ordering bug, and these gaps,
all fixed on the branch: recovery did not sync the unsynced tail a crash
of the process alone leaves in the operating system's cache (a bug on
main too, fixed there; the simulator now crashes the process alone half
the time and found it at once); held acknowledgements could queue one
per heartbeat while a disk was stuck; raft-rs's persisted index can be
fooled in groups of five or more, so our own per-write count now bounds
it too; the log-writer thread kept writing after its node was killed, and
kept the input queue from ever disconnecting.

**Not done.** Buffers handed to the writer are allocated per batch
(R-EXEC-2: recycle them). Rotation, compaction and snapshot installs still
wait for the writer on the replica thread (rare: once per 64 MiB).

## E-0049 · 2026-12-17 · Discovery · Background write bursts stall the log's fsync

Affects: `lsm/run.rs`.

Logging every event over 50 ms on a node under W2 showed no write stall
and no slow pass of the replica thread. It showed memtable flushes of
~0.2 s and merges of 0.5–2.3 s on the storage thread, and the one slow log
fsync (251 ms) during one of them. A run was written in 4 KiB writes and
synced once at the end, so the operating system held up to hundreds of
megabytes of dirty pages and wrote them out in one burst, and the log's
fsync on the same disk waited behind it (RocksDB's `bytes_per_sync`
addresses the same problem).

Runs are now written in 1 MiB chunks and synced every 8 MiB. Measured with
the asynchronous log (E-0048), two rounds each, p99.9 in ms:

| | before | after |
|---|---|---|
| 1 node W2 | 24.8 / 17.3 | 14.1 / 15.9 |
| 1 node W5 | 30.0 / 77.5 | 21.0 / 16.2 |
| 3 nodes W2 | 73.5 / 85.9 | 43.4 / 29.5 |
| 3 nodes W3 | 68.4 / 119.4 | 23.0 / 19.3 |

Throughput did not change. Maxima of 0.3–0.7 s remain, on both; the next
suspects are merges that rewrite everything in one step (bounding merge
steps is on the roadmap) and the 2-CPU containers the merges share.

## E-0050 · 2026-12-17 · Option · Durability by replication, without a per-write fsync

Affects: R-STOR-3, R-HA-1, the failure model (SPEC §6.1). For the owner
to decide; nothing is built.

**The question.** Kafka acknowledges a write (acks=all) once every in-sync
replica has it in memory, and leaves flushing to the operating system. Raft
implementations normally fsync before counting a replica. Should Zeta?

**What it would buy.** The fsync is the write path's main cost on the
benchmark host (E-0048): without it the same code did 57k ops/s on one
node instead of 18k, and 37k on three nodes instead of 3k (three nodes
sharing one disk exaggerate this). With the asynchronous log, the
leader's own fsync is already off the path; this option would take the
followers' off too, leaving one network round trip.

**What it would cost.** R-HA-1 promises no acknowledged write is lost when
a zone is lost. Without fsync that still holds for any failure that
leaves a majority's memory or page cache intact (one zone lost, process
crashes, any number of them). It fails when a majority loses power before
the operating system writes the data out, typically within 5–30 s: a
whole-region power event, or a correlated kernel crash. Raft also assumes
a node that restarts remembers its votes and log; one that forgets can
vote twice in a term, which breaks safety, not only durability. A design
without fsync must therefore still fsync votes and term changes, and a
node that lost its unsynced tail must rejoin as a learner until it has
caught up (as Kafka's KIP-966 and some Raft variants do).

**Options.**
1. Keep the per-write fsync (today). Matches Postgres's and TiKV's
   default guarantee.
2. Acknowledge on a majority's memory; fsync in the background within a
   bounded delay (say 10 ms); fsync votes synchronously; a restarted node
   with a lost tail rejoins as a learner. RPO = 0 for anything short of a
   majority losing power within that delay.
3. Make it a per-keyspace or per-write choice. A ledger keeps option 1;
   a session store takes option 2. This adds a setting, which zero-config
   (R-K8S-4) argues against.

**Recommendation.** Keep option 1 as the default: being a system of record
for ledgers and payments rules out silently weakening durability, and the
asynchronous log already recovers most of the gap (single-node writes
level with Postgres). Revisit option 2 when the benchmarks run on real
machines with power-loss-protected NVMe, where an fsync costs tens of
microseconds and the gap may not be worth the risk at all.

## E-0051 · 2026-12-17 · Decision · Acknowledged writes are always on stable storage

Affects: R-STOR-3, R-HA-1. Settles E-0050.

The owner rejected durability by replication without a per-write fsync:
Zeta does not tolerate losing an acknowledged write, including to a
power loss across a majority of replicas. R-STOR-3 now says so, and no
mode or setting will trade it away for speed. The fsync's cost is to be
cut by overlapping it (E-0044, E-0048), batching it across Raft groups
(R-STOR-5), and running on drives with power-loss protection, where it is
cheap, never by skipping it.

The asynchronous log (E-0048) and the early send (E-0044) were approved
and merged at the same time; both keep the guarantee, since a write is
still acknowledged only once a majority has it on disk.

## E-0052 · 2026-12-17 · Discovery · Our LSM against fjall and RocksDB

Affects: R-LAT-3, SPEC §5 (storage engine), W4. Harness: `bench/engines`.

**What was measured.** The three engines in one process on macOS (APFS),
two rounds each: 1 M keys of 24 bytes, 1 KiB incompressible values,
loaded in random order in batches of 100, then all overwritten in another
random order; then random point reads on 1 and 4 threads and 100-entry
scans. All get a 64 MiB memtable, a 256 MiB cache, no compression and no
synced write-ahead log, since Zeta's Raft log is its WAL (RocksDB's WAL
is off; fjall's journal cannot be turned off and is written unsynced).
Each engine runs its background work as it chooses; ours on one thread,
as in the server.

| ops/s (p99.9, max) | Zeta | fjall 3.1 | RocksDB 11.8 |
|---|---|---|---|
| load | 242–296 k (0.2 ms, **0.8–1.0 s**) | 306–311 k (25–27 ms, 40 ms) | **766–772 k** (0.13 ms, 0.2 ms) |
| overwrite | 156–172 k (0.3–0.5 ms, **3.0–3.4 s**) | 224–226 k (37–42 ms, 60–98 ms) | **741–742 k** (0.13–0.16 ms, 0.2 ms) |
| get, 1 thread | 172–194 k (5.5–6.0 µs p50) | 215–222 k (4.2–4.4 µs) | 212–213 k (4.4–4.5 µs) |
| get, 4 threads | 552–605 k | 684–745 k | 762–779 k |
| scan 100 | 3.5–3.9 k | 7.7–7.9 k | **12.8–13.0 k** |
| on disk after | 2,044 MiB | 2,237–2,252 MiB | 2,347–2,556 MiB |

**Why we trail.**
- *Write stalls, not slow writes.* Our median batch is the fastest of the
  three (41–45 µs against RocksDB's 76–83 µs); the throughput is lost in
  a few stalls of up to 3.4 s. One background thread flushes and merges
  in turn, so a flush waits behind a whole merge, the frozen memtables
  fill up, and the writer blocks in `make_room`. RocksDB flushes on a
  thread of its own and slows writers gradually long before it stops
  them. This is also the likely cause of the server's remaining
  0.3–0.7 s maxima (E-0049).
- *Too many runs on the read path.* After the workload we hold 9 runs
  and 2 M entries for 1 M live keys. A point read probes up to 9 blooms,
  and a scan merges 9 runs plus the memtable: 3.4–3.7× slower than
  RocksDB. The server's W4 (6–7 k scans/s) is close to this ceiling.

**What it means.** Switching engines is not the answer. Neither engine
can run under the deterministic simulator: fjall calls `std::fs` and
spawns threads directly, and RocksDB's pluggable environment is C++ that
the Rust binding does not expose, with background threads it schedules
itself. Losing the simulator would cost more than the gap, which has
known remedies and is not today's bottleneck: the server's writes are
bound by the fsync (at most ~38 k/s against the engine's 150 k+).

RocksDB's numbers become the target for our engine:
1. flush independently of merges, and merge in bounded steps (the paced
   compaction of SPEC §5 option (a)), so a writer never waits for a merge;
2. keep fewer runs on the read path (leveled or hybrid merging, dropping
   overwritten versions sooner);
3. profile the scan path, which is behind even with the same run count.

The harness lives outside the workspace, so neither engine becomes a
dependency of Zeta.

## E-0053 · 2026-12-17 · Decision · CI stays small: functional tests only, on Linux

Affects: `.github/`, `scripts/test-scaled.sh`, `scripts/test-full.sh`.

The project is on the free GitHub Actions plan, so CI is kept deliberately
small and easy for a human to read. What runs where:
- **Every pull request and every push to main:** the quick tier, and the
  dependency audit (cargo-deny).
- **Weekly and on demand:** the randomized and crash tests at 20x seeds
  (`scripts/test-scaled.sh`).
- **Never in CI:** benchmarks, and the extended tier. Benchmark numbers from
  shared runners are not comparable anyway, and the Docker benchmarks stay a
  local step of `scripts/test-full.sh`.

Linux runners only: they are the cheapest (macOS runners cost 10x the minutes
on private repositories), they have Docker, and Linux containers are what
Zeta deploys on (R-K8S-*). The code is portable; developers run it on macOS.

The commands for the scaled tests used to be written out twice, in
`test-full.sh` and in the nightly workflow, and the copies drifted (the LSM
test was missing from CI). They now live in one script. Dependabot opens its
version updates monthly, and only main saves the build cache, so that pull
requests do not evict it.

Not decided: whether the release profile (thin LTO, one codegen unit) is worth
its build time in CI. Measure the first runs before changing anything.

## E-0054 · 2026-12-17 · Discovery · Closing the gap to RocksDB: stalls, then reads

Affects: R-LAT-3, SPEC §5. Follows E-0052. Harness: `scripts/bench-engines.sh`
(Linux, one container per engine, 2 CPUs and 2 GiB like a server node).

**Measure on Linux.** On macOS, Rust's `sync_data` is `F_FULLFSYNC`, which
flushes the drive's cache; it dominated a CPU profile of our engine. The
engines are compared on Linux from now on, like the servers.

**Where the write stalls came from.** A log of every stall showed two
causes. The writer flushed memtables itself once a fifth was waiting
(160–220 ms each), because the one background thread was inside a long
merge; then, with 19 runs, it merged itself for 3.9 s. Three changes:
1. Two background workers, as RocksDB's two background jobs. The engine
   already gave flushes and merges separate locks.
2. A merge claims its input runs; a new one only takes runs newer than any
   claimed run. Size-tiered selection always starts at the newest run, so
   while a long merge rewrites old runs, newly flushed ones can still be
   merged. A deterministic test holds several merges open across writes,
   flushes and crashes; mutations that let merges share runs or misjudge
   the bottom run both fail it.
3. Flushes come before merges in every worker, and a flush streams the
   frozen memtable into the run instead of copying it out first, with
   blocks built in place in the output buffer.

**Why scans were slow.** Counters showed a 100-entry scan missing the cache
on 29 blocks and spending 225 of its 333 µs in 4 KiB reads. Cursors now
read ahead, doubling up to 256 KiB, as RocksDB's iterators do; merges read
the same way and no longer fill the block cache with their input.

**Results** (1 M keys, 1 KiB values; reads after all background work is
done):

| ops/s | before | after | RocksDB | fjall |
|---|---|---|---|---|
| load | 374 k | 445–474 k | 426–498 k | 207–224 k |
| overwrite | 135 k | 225–275 k | 406–432 k | 156–159 k |
| worst stall | 3.9 s | 0.5–1.2 s | 37 ms | 101–142 ms |
| get, 1 thread | 94 k | 150 k | 170 k | 126 k |
| scan 100 | 1.8 k | 5.3 k | 8.1 k | 8.6 k |

**What is left, in order of size.**
- *CRC32C in software* (about 1.3 GB/s). Skipping read-side checks lifted
  point reads by a third; in a flush it is about 50 of ~120 ms. RocksDB
  uses the CPU's CRC instruction. Using it needs a crate or an `unsafe`
  block, both for the owner to approve.
- *Runs at rest.* Size-tiered merging can settle anywhere from 2 to 9
  runs; scans ran at 5.3 k/s with 2 and 1.5 k/s with 9. RocksDB's levels
  keep a scan to a few sources. A leveled or hybrid policy is next.
- *Flush speed.* Writers still stall when flushing cannot keep up with
  about 500 MB/s of writes: a flush runs at 400–560 MB/s, half of it CRC.
  The server's write path is far below that rate today.

## E-0055 · 2026-12-17 · Decision · CRC-32C in hardware, through the `crc32c` crate

Affects: R-STOR-1. Follows E-0054. A new dependency, approved by the owner.

Our CRC-32C was slicing-by-8 in safe Rust, about 1.3 GB/s. Every block a
reader fetches from a run, every block a flush or merge writes, and every
log record goes through it: skipping the read-side check lifted point reads
by a third, and it was about half of a flush (E-0054). The CPU's CRC
instructions (ARMv8 CRC, x86 SSE 4.2) are several times faster, but using
them directly needs `unsafe`. The `crc32c` crate wraps them with runtime
detection and a software fallback; nothing on disk changes, since the
checksum is the same. The old implementation stays in the tests as an
oracle, compared at every alignment.

**Results** (Linux, 1 M keys of 1 KiB, as in E-0054): point reads
136–212 k ops/s on one thread (was 94–150 k; RocksDB 170 k) and 245–306 k
on four (was 156–200 k; RocksDB 245 k); overwrites 256–321 k (was
225–275 k). Scans reached 10.7–11.6 k (RocksDB 8.1 k) while the data fit
in the page cache, but only 2.2 k once settled: our runs then held
1.89 M entries for 1 M keys, 1.9 GB against RocksDB's fully compacted
1.15 GB, which no longer fit in the container's 2 GiB. Space
amplification, not checksums, is now what limits scans at rest.

## E-0056 · 2026-12-17 · Discovery · FoundationDB as a benchmark target

Affects: `crates/zeta-bench`, `scripts/bench-stage2.sh`, `scripts/build-linux.sh`,
BENCHMARKS.md. A new dependency (`foundationdb` 0.12, benchmark only), at the
owner's request to add FoundationDB as a reference: strict serializability,
ordered keys, used as a system of record.

**Results** (W1–W5, 200 k records, 64 clients, one `fdbserver`, `single`
redundancy, `ssd` engine, 20 s): 42.1 k reads/s (p99.9 22 ms), 8.5 k inserts
(40 ms), 4.0 k updates (216 ms), 585 scans (317 ms), 6.1 k mixed (93 ms); zero
errors. A first 20 s run of the same configuration, while another benchmark
shared the machine, got 22 k on W1: this target is sensitive to a noisy host
like the others. The final run was checked to have the machine to itself.

**How it is set up, and why.**
- *Durability.* A FoundationDB commit is acknowledged only after the
  transaction log has been fsynced. There is no setting for it, so nothing
  needs weakening or strengthening to match the others.
- *One process.* `fdbserver` holds every role (coordinator, log, proxies,
  resolver, storage). Redundancy is `single`: one process cannot hold a second
  replica, and the others run one node too. `--memory 2GiB --cache-memory
  1GiB` replace the image's start script defaults (8 GiB, 2 GiB), which do
  not fit a 2 GiB container; 1 GiB matches Zeta's `--cache-mb 1024`. The
  script keeps the image's `--knob_disable_posix_kernel_aio=1`.
- *One core.* Every `fdbserver` process is single-threaded, so one process
  never uses much more than one of the 2 CPUs (`docker stats` showed
  0.5–0.9 CPUs busy in short runs). A production deployment on 2 cores would run two
  processes. We did not, since the task was a single process; it is the first
  thing to try if FoundationDB's numbers must be pushed.
- *Cluster file.* The script writes `docker:docker@<container ip>:4500` and
  copies it out for the load generator, which is simpler than depending on
  hostname resolution in the cluster file.

**Things that bite.**
- *Client library.* The crate links `libfdb_c` at build time and runs bindgen,
  which needs libclang, so a plain `cargo build` on a development machine
  fails. It is behind the `fdb` feature of `zeta-bench`; only
  `build-linux.sh` enables it, and the quick tier never builds it. The
  library is copied from the `foundationdb/foundationdb` image of the version
  under test (`/usr/lib/libfdb_c.so`, arm64 natively) and the benchmark
  container loads it with `LD_LIBRARY_PATH`. The crate's `fdb-7_4` feature
  fixes the API version and must match the server's major.minor.
- *Threading.* The client runs all I/O on one network thread per process, and
  every `Database` handle shares it. We open 8 handles, as for TiKV, but
  they do not add threads. We did not check whether this thread limits the
  load generator at 42 k reads/s.
- *Limits.* A transaction cannot run for more than 5 s (`transaction_too_old`
  once its read version is that old), may write at most 10 MB, and keys and
  values are capped at 10 kB and 100 kB. The 1 KiB records are far inside
  all of them; W4 reads 100 records at one read version, well within 5 s. An
  unreachable cluster is retried forever by default, so the benchmark sets a
  10 s transaction timeout.
- *Retries.* `Database::run` retries conflicts (error 1020) itself, so
  conflicts would show up as latency, never as errors. The benchmark has no
  contended keys beyond a random 64-in-200 k pick, and none was seen.
- *Unique index.* FoundationDB has no unique constraint. W2 reads the
  external-id key and the record key first (read conflict ranges), then
  writes both and the tenant entry in the same transaction, so two clients
  inserting the same id conflict.

**What the numbers say.** Reads are 42 k/s from one storage process, level
with TiKV and short of Zeta's lease-served 170 k. Inserts reach 8.5 k, twice TiKV's
4.2 k but under Redis (12.1 k) and Postgres (26.5 k). Updates are not: 4.0 k with a p95 of 52 ms and p99.9
of 216 ms, though an update is the same transaction plus one read. They run
right after the insert workload, so a backlog on the storage server's
durable writes is a candidate; we have not looked. W4 is 585/s because a scan
is one range read plus 100 point reads of 1 KiB, about 59 k reads/s; the
point reads of one scan share a read version and a round trip, and that
the rate stays near W1's suggests the storage process is the limit.

## E-0057 · 2026-12-17 · Decision (on a branch) · Leveled compaction

Affects: SPEC §5, R-STOR-2, R-LAT-3, the manifest format (format 2).
Follows E-0054 and E-0055. Built on branch `experiment/leveled` at the
owner's request; the format change awaits approval before it merges.

**Why.** Size-tiered merging left old versions in older runs: settled, the
engine held 1.89 M entries for 1 M keys, 1.9 GB on disk against RocksDB's
1.15 GB, which no longer fit a node's page cache, and scans fell to 2.2 k/s.
It also rewrote most of the data in single merges, the source of the
remaining write stalls (E-0055).

**What.** Leveled compaction as in RocksDB: level 0 holds flushed runs,
which overlap; levels below hold runs with disjoint key ranges, level 1
four memtables and each further level `size_ratio` (now 10) times more.
Level 0 is merged with what it overlaps in level 1 once it has four runs;
a level over its target pushes one run, round-robin by key, into what it
overlaps below, or moves it down as it is if it overlaps nothing. Output
is cut into runs of about a memtable. Compactions keep claiming their
inputs and also reserve the key range they write in their output level,
so several may run at once. Background work runs one at a time so that a
worker is always free to flush, as RocksDB keeps a slot for flushes.

The manifest records each run's level (format 2). Format 1 still opens,
with every run in level 0 (R-STOR-2), and a test rewrites a manifest to
format 1 to check it.

**Tests.** The model tests reach six levels and up to 86 compactions
started while another was open. Mutations that always drop tombstones,
start a level cursor one run late, or move a run down a level although it
overlaps the next are all caught. A check that also looked at compactions
in progress before dropping tombstones was removed: the claims already
make it impossible to fail, and no mutation of it could be caught.

**Results** (Linux, 1 M keys of 1 KiB, as in E-0054; reads settled):

| ops/s | size-tiered | leveled | RocksDB |
|---|---|---|---|
| on disk | 1.94 GB | 1.07–1.13 GB | 1.15 GB |
| get, 1 thread | 212 k | 174–239 k | 170 k |
| get, 4 threads | 245 k | 370–398 k | 245 k |
| scan 100 | 2.2 k | 10.8 k | 8.1 k |
| load | 436–458 k | 424–618 k | 426–498 k |
| overwrite | 256–321 k | 302–347 k | 406–432 k |
| worst write stall | 0.66–0.98 s | 0.5–0.9 s | 37 ms |

Reads and space now match or beat RocksDB. Writes do not, and the stalls
remain: level 0's compaction takes all of level 0 and everything it
overlaps in level 1, 1–2 GB and 2.8 s once level 1 has grown past its
target, and flushes fall behind while it saturates the node. Next, in
order: slow writers gradually instead of stopping them (RocksDB's delayed
writes), compact within level 0 when it piles up, and split level 0's
compaction by key range so that it is bounded like the others.

## E-0058 · 2026-12-17 · Discovery · Background flushes starved a waiting writer

Affects: R-LAT-3, `Lsm::make_room`. On branch `experiment/leveled`.

**Symptom.** With leveled compaction, writers still stalled for 0.5–0.9 s
when frozen memtables passed the limit, although flushes were finishing
every 120–180 ms. A timeline of flushes and stalls showed that frozen
memtables fell from five to one during each stall, and the stall ended
only when none were left.

**Cause.** The writer in `make_room` waits on the flush lock. A storage
worker releases that lock after a flush and takes it again at once for
the next one, before the woken writer runs, since the standard mutex is
not fair. The writer got the lock only once the worker had flushed
everything, and then, without checking again, flushed once more itself.
Giving the container four CPUs instead of two changed nothing, which ruled
out CPU contention.

**Fix.** A writer waiting in `make_room` is counted, and background work
starts no flush while one waits. Having the lock, the writer flushes only
if the limit is still exceeded. A threaded test checks that the writer
returns while memtables are still frozen; without the fix it fails every
time, with the writer seeing none left.

**Results** (as in E-0057, two runs): overwrite 302–347 k → 339–395 k
ops/s (RocksDB 406–432 k), load 424–618 k → 476–558 k, worst write stall
0.5–0.9 s → 187–213 ms (RocksDB 37 ms). What stalls remain are waits for
one flush in progress: flushing keeps up with writes only just, so frozen
memtables reach the limit.

## E-0059 · 2026-12-17 · Decision (on a branch) · Two flushes at a time, installed in order

Affects: R-LAT-3, `Lsm::flush_one`, the server's storage threads. On
branch `experiment/leveled`.

**Why.** After E-0058, writers still waited 50–90 ms at almost every
memtable, and up to 200 ms. A trace showed why: flushes ran one at a
time and took about 130 ms per 64 MiB memtable under load, while an
unthrottled writer fills one in about 100 ms. About half of a flush is
waiting for its data to reach the disk (fsync), and the manifest commit
takes only 5–18 ms. The disk was not the limit: measured through
/proc/self/io, the engine writes 2.4–2.8 times what the user writes, and
RocksDB 3.0 times, with similar totals during the overwrite.

The RocksDB research (research/rocksdb.md) suggested a graduated write
delay instead. That smooths stalls without raising throughput, and the
engine cannot sleep, so the caller would have to (R-EXEC-3); it stays an
option if stalls come back.

**What.** Up to two flushes run at once, each claiming the oldest frozen
memtable not yet claimed. A flush writes its run and then waits until no
older memtable is frozen before it installs, because reads look at
frozen memtables before level 0 and the durable tag must only grow. If
an older flush failed, the newer one removes its run and leaves the
memtable for a later flush. The writer in `make_room` waits on a
condition variable for the oldest flush in progress to install, and
flushes itself only when none is in progress, which is always the case
in the simulator. The server runs three storage threads, so two can
flush while the third compacts.

A threaded test flushes on three threads while a writer checks reads
against a model and that the durable tag only grows, then reopens the
engine. Letting flushes install out of order fails it every time.

**Results** (as in E-0057, three runs each, RocksDB in the same runs):

| | before (E-0058) | after | RocksDB |
|---|---|---|---|
| load | 476–558 k | 427–530 k | 517–549 k |
| overwrite | 339–395 k | 378–412 k | 438–475 k |
| worst write latency | 187–213 ms | 44–80 ms | 40–44 ms |
| writes waiting in backpressure > 20 ms | many | none | – |
| get, 4 threads | 300–410 k | 405–434 k | 373–383 k |
| scan 100 | 7.2–12.8 k | 11.4–12.9 k | 9.7–10.1 k |

No write now waits in backpressure longer than 20 ms. The remaining
worst case matches RocksDB's and is likely the container's CPU quota
(2 CPUs, more runnable threads than that) rather than the engine; p99
write latency rose from about 0.2 to 0.4–0.5 ms for the same reason.
Overwrite throughput is still 10–15% behind RocksDB.

## E-0060 · 2026-12-16 · Decision · Principles for performance, footprint and regions; deferred indexes as an idea

Affects: SPEC §1.2 (goal 5), §1.3, §1.4 (principles 1, 9-11), R-DATA-10,
R-HA-6, Q-24, Q-25.

**What the owner set out.** Four principles: simplicity and elegance are
the route to the best performance and reliability, not a trade against
them; a light footprint that is easy to deploy; performance without
compromise; and a design built for several zones and several regions,
with good recovery numbers across regions even if they are somewhat weaker
than within one, at least on par with Aurora's global databases.

**What changed.**
- Principle 1 now states why simplicity is chosen, and three principles
  were added at the end, so that existing references by number still hold.
  Principle 9 (performance without compromise) does not conflict with
  principle 2 (measure first): measurement decides where effort goes, and
  principle 9 says a known, avoidable slowdown is a defect rather than
  something to fix later.
- Replication across regions is no longer a non-goal. Goal 5 and R-HA-6 set
  targets for two shapes: replicas spread over regions (RPO 0, an
  inter-region round trip per write) and asynchronous standby regions (at
  most about 1 s of writes lost and about 1 min to take over). Goal 5 was
  added last so the existing priority order is unchanged; its rank is the
  owner's to move.
- The figures follow Aurora Global Database, which is documented as
  replicating with typically under a second of lag and recovering in
  another region in about a minute **[unverified, from memory]**; check
  them in a research note before they become targets.
- How standby regions replicate, and when that ships, is open (Q-24).

**Deferred indexes (Q-25).** The owner would like indexes that are filled
in after the write is acknowledged, for queries that tolerate a short lag,
such as pollers looking for work, so that writers do not pay for them.
Today every write is atomic with all of its index entries (R-API-2,
R-DATA-10), which makes each indexed write a cross-range transaction when
the entries live elsewhere. Recorded as an open question under R-DATA-10
and on the roadmap; R-DATA-10 itself is unchanged, since a deferred index
would be an explicit choice per index.

## E-0061 · 2026-12-16 · Decision · The research proposals are approved

Affects: SPEC §5, Q-21, R-STOR-2, R-REPL-2; the proposals in
proposals/storage-engine.md and proposals/architecture.md.

The owner approved both proposals written from the research survey, and
is open to further ideas from it. In their terms:
- **Storage engine:** Zeta keeps its own engine. A1-A8 go ahead in order:
  arena memtable, narrow compactions, priorities in background work,
  throttling above the engine (with its spec text), I/O classes, block
  cache and index layout, paced compaction, benchmarks larger than memory.
  The Raft log as the value log (B) is deferred until those measurements;
  a value-addressable log record format is approved for when the log
  format is next changed. C1 (append-only manifest) and C2 (misplaced-write
  protection) are approved as one format change; C3 and C4 come later.
- **Architecture:** idempotent writes (P6, closing Q-21) and checked
  arithmetic (P7) are approved as directions, each to be drafted as spec
  text first. Storage-fault-aware recovery and learners for replacement
  nodes (P3, P4) are approved as consensus work. A pinned git dependency on
  raft-rs's main branch (P1) is approved. Store liveness and log-only
  replicas (P12, P13) wait for stage 3.

Each piece still lands as its own change, with tests, and the gated ones
(formats, consensus, dependencies) in their own commits.

## E-0062 · 2026-12-16 · Dead end · Narrow level-0 compactions

Affects: ARCHITECTURE §3.5 (unchanged); storage proposal A2.

**Tried.** Every level-0 compaction rewrote 280-380 MB on the server
benchmark, essentially the whole data set, because each level-0 run
spans all keys and so overlaps all of level 1. Following Pebble, flushes
were cut at level 1's run boundaries, and a level-0 compaction took one
slice: from the oldest run, the level-0 runs overlapping it and the
level-1 runs below, widened until nothing else overlapped. Level 0 was
due by depth (runs covering one key), with a run-count backstop so that
keys written in order could not pile up. The model-based tests passed,
and caught each of three deliberate mistakes (compacting all of level 0,
not widening the slice, not splitting flushes).

**Measured** (`bench-engines.sh`, 1 M keys of 1 KiB, old and new back to
back):

| | before | narrow |
|---|---|---|
| load | 474 k | 426 k |
| overwrite | 349 k | 356 k |
| scan 100 | 12.6 k | 11.7 k |
| written to disk, in all | 2.4x | 3.1x |
| on disk after settling | 1027 MiB | 1167 MiB |
| worst write | 56 / 65 ms | 33 / 79 ms |

**Why it was dropped.** It wrote 29% more, used more space and loaded
10% slower, for no gain in worst-case latency. Slices reach the depth
trigger at different times and the backstop compacts shallow ones, so a
level-1 run is rewritten for less new data **[analysis]**. Narrow steps
only matter if large compactions cause the stalls, and E-0063 shows the
benchmark's remaining stalls do not come from them. Revisit with paced
compaction (A7), which bounds work per step by design, or if a
larger-than-memory benchmark (A8) shows long level-0 compactions hurting.

## E-0063 · 2026-12-16 · Discovery · The benchmark's worst latencies are the host disk's

Affects: BENCHMARKS, `scripts/bench-stage2.sh`; follows E-0049.

Worst-case latencies of 0.3-0.9 s remained on the server benchmark after
leveled compaction, and a Postgres primary with two synchronous standbys
on the same host showed the same (0.6-0.9 s). Throwaway instrumentation
timed every slow request, log fsync, flush, compaction and backpressure
wait against the wall clock:
- Every slow request lined up with one slow fsync of the Raft log.
- On three nodes, the log fsyncs of all three nodes, in three separate
  containers, stalled for 610-660 ms and ended within the same few
  milliseconds, once with no node flushing or compacting at the time.
- On one node, one such stall (879 ms) came during a 312 MB level-0
  compaction, and another (322 ms) during no background work at all.
- CPU throttling was negligible: at most 16 throttled periods per node,
  0.14 s in all.

So the remaining maxima on this benchmark come from the host's storage
(the virtual machine's disk, flushed to macOS), which every container
shares; they are not Zeta's, and they hit Postgres alike. On separate
machines a stall on one node's disk would not even delay a commit,
since any two of three copies make it durable. The benchmark cannot
measure Zeta's own worst case below this floor; that needs separate
machines with their own disks.

## E-0064 · 2026-12-16 · Discovery · Two threaded tests measured the scheduler

Affects: `background_flushes_do_not_starve_a_waiting_writer` (E-0058),
`concurrent_readers_see_whole_commits`.

Both tests run real threads, and both failed now and then without any
fault in the engine:
- The starvation test read the number of frozen memtables after the
  writer returned, while the worker went on flushing. A writer thread the
  scheduler held back for a few milliseconds saw 0 in one round of five
  (once in about 150 runs, under load). The starvation it guards against
  shows in every round, so it now requires at least three rounds of five
  to pass. With the writer made to wait until no flush is in progress
  (the starving behaviour), it fails in each of three tries, seeing
  [2, 4, 0, 0, 1], [0, 4, 3, 0, 0] and [0, 0, 0, 0, 0]; it passed 40
  runs of 40 as it is.
- The concurrent-readers test bounded level 0 at 20 runs, the writers'
  stall point. After the last writer passes the stall, the worker may
  still flush the memtables already frozen, at most `max_frozen` of them,
  so the bound is now 20 plus that, as the model-based test already
  allowed. The faster writer of E-0065 made the race show.

## E-0065 · 2026-12-16 · Decision · Keys and values in shared chunks

Affects: `lsm/memtable.rs`, `Lsm::write`; storage proposal A1; R-EXEC-2.

**Measured first.** With I/O taken out, a write cost about 3.0 µs of CPU:
15% memtable insert, 23% flush, 62% compaction. Sampling the write phase
put 11% in allocating and freeing, over half of it in freeing flushed
memtables: every key held three heap buffers (key, value, version list),
and a 64 MB memtable is tens of thousands of them.

**Change.** A writer copies keys and values into 1 MiB chunks held under
the write lock (`BytesMut`), and the memtable keeps them as `Bytes`
slices of those chunks, with one version inline per key and a list only
for keys written more than once. A write allocates nothing per key or
value; freeing a memtable drops a few chunks. An aborted write leaves
unused space in its chunk. No format changes. `bytes` was already
approved and used by four of the workspace's crates; `zeta-core` now uses
it too.

**Results** (`bench-engines.sh`, 1 M keys of 1 KiB, Linux, 2 CPUs; old
and new back to back, then the new again):

| | before | after | after, again |
|---|---|---|---|
| load | 445 k | 637 k | 595 k |
| overwrite | 337 k | 576 k | 510 k |
| worst write | 55 / 50 ms | 28 / 26 ms | 26 / 58 ms |
| get, 4 threads | 413 k | 303 k | 398 k |
| scan 100 | 13.7 k | 9.3 k | 12.9 k |

Writes are 50-70% faster. Freeing a flushed memtable falls to whichever
thread drops the last reference to it, often the writer, and freeing tens
of thousands of buffers took milliseconds on the write path. The first
run's reads were lower because two runs were still in level 0 after
settling; the second run ended with none, and reads matched. Measured on
macOS with I/O taken out, the gain is only 2-3% of CPU: the cost was
latency on the writer's thread rather than total CPU.

## E-0066 · 2026-12-16 · Discovery · Shared chunks must count what they hold, not what is live

Affects: `lsm/memtable.rs` (E-0065); R-EXEC-2.

The review of E-0065 found that the memtable counted only the entries it
kept, while a slice keeps its whole chunk alive. A client batch that
writes one key many times copies every value into the chunk, but only the
last counts: one 8 MiB request added a few hundred counted bytes, so a
repeated batch could pin gigabytes on every replica before the memtable
froze. Aborted commits left uncounted copies the same way. And a value
too large for the rest of a chunk abandoned it, so a stream of values
near 1 MiB held about twice what was counted.

Now the writer's chunk counts every byte copied, plus any tail it
abandons, and the next commit adds that to its memtable. Keys and values
of 128 KiB or more get an allocation of their own, so the most a chunk
can waste is an eighth of it. `OVERHEAD`, the estimate for a map entry,
rose from 48 to 128 bytes to match the new layout (a 32-byte key handle,
a 48-byte inline version, and spare room in B-tree nodes). A test writes
one key 1000 times in a commit and aborts another; with the old
accounting it saw 1129 bytes where 1 MB had been copied.

## E-0067 · 2026-12-16 · Discovery · The starvation test counts at the moment the writer goes ahead

Affects: `Lsm::make_room`, `background_flushes_do_not_starve_a_waiting_writer`
(E-0058, E-0064).

With flushes faster after E-0065, the starvation test failed again
([2, 2, 0, 4, 4]): it still counted frozen memtables after `make_room`
returned, by which time the worker had flushed more. `make_room` now
returns the count it let the writer through at, and the test reads that.

Counting exactly made the test weaker in one way. With a single worker,
a writer that waits until no flush is in progress (the starving
behaviour) often finds such a moment between two flushes, and the test
caught it once in three tries. It now runs two workers, as the server
does, so a flush is nearly always in progress: the starving writer then
sees no frozen memtables left in 4 tries of 5, and the test passed 40
runs of 40 as it is. Rounds that see fewer only through scheduling stay
tolerated, three rounds of five must pass.

## E-0068 · 2026-12-17 · Decision · Durability is to become configurable

Affects: R-STOR-3, E-0051, Q-26, ROADMAP.

The owner wants Zeta to be able to run in a mode where a write is
acknowledged once it is in memory, with the disk write done in the
background, and wants benchmarks to cover that mode. This reverses part
of E-0051, which ruled out any such mode; R-STOR-3 still says so and
changes only once the mode is designed and its loss window stated, as a
human-gated change. The default stays: acknowledged only once on disk on
a majority. Recorded as Q-26 and on the roadmap, with the questions to
settle first: a majority in memory or the leader alone, how far the disk
may lag, and how the mode is chosen without adding configuration. In the
relaxed mode, the other databases are benchmarked in their relaxed modes
too (Postgres `synchronous_commit = off`, Redis `appendfsync everysec`).

## E-0070 · 2026-12-17 · Reversal · Durability may be relaxed by choice

Affects: R-STOR-3, R-HA-1, Q-26. Reverses part of E-0051.

E-0051 ruled out any mode that acknowledges a write held only in memory.
The owner has reversed that: R-STOR-3 now allows a relaxed durability
mode, chosen explicitly and never the default, in which a write is
acknowledged once in memory and reaches the disk in the background
within a stated bound. The default is unchanged: acknowledged only once
on stable storage on a majority, so RPO 0 when a zone is lost.

The mode is [PROPOSED] with its design open (Q-26). It must state its
loss window exactly and report how far the disk lags. Still to decide: a
majority in memory (a single node failing then loses nothing) or the
leader alone; the bound on the lag; and how the mode is chosen, given
the aim of almost no configuration (R-K8S-4). The reasons for E-0051's
default stand: ledgers and payments need every acknowledged write.

## E-0069 · 2026-12-17 · Dead end · Reordering compaction work does not end the stalls at 5 M keys

Affects: `Lsm::make_room`, `background_work`, the compaction planner;
storage proposals A2, A3; TODO T-001, T-002.

**Problem.** At 5 M keys of 1 KiB (about 2.5 times a node's 2 GiB),
level 0 grew to 60-87 runs and writers stalled for 4-22 s. A long
compaction from level 1 or 2 held the only compaction slot, or the
level-1 runs a compaction from level 0 needed. Writers at the 20-run
stall found nothing they could compact and went on. Point reads fell to
about 21 k/s through all those runs.

**What was tried** (engine benchmark, Zeta alone, one run each unless
noted; before: 1 M overwrite 510-576 k/s with 26-58 ms worst, scans
12.9-13.7 k/s; 5 M load 359-373 k/s with 4.2-4.4 s worst, overwrite
146-147 k/s with 11.2-11.7 s worst, point reads 21-23 k/s):

| Variant | 1 M overwrite (worst) | 1 M scan | 5 M load (worst) | 5 M overwrite (worst) | 5 M get |
|---|---|---|---|---|---|
| Writers wait at 20 runs + level-0 merges + a slot for level 0 | 222 k (2.1 s) | 11.6 k | 221 k (5.0 s) | 109 k (10.7 s) | 55 k |
| Writers wait at 20 runs only | 233 k (1.9 s) | 7.2 k | | | |
| Wait + level-0 merges | 364 k (0.7 s) | 10.9 k | | | |
| Wait + slot | 218 k (2.4 s) | 9.2 k | | | |
| Level-0 merges + slot, no wait | 515 k (50 ms) | 9.5 k | 462 k (149 ms) | 130 k (22.6 s) | 35 k |
| ... and merges beside a compaction from level 0 | 493 k (80 ms) | 3.3 k | 306 k (2.2 s) | 113 k (8.9 s) | 20 k |

- Making writers wait at the 20-run stall bounds level 0 and lifts point
  reads, but halves write throughput.
- Merging level 0 into itself while level 1 is busy (RocksDB's intra-L0)
  helps loading, but leaves large runs in level 0 that slow scans, and
  costs write amplification (5.0x at 5 M keys).
- Letting level-0 work run beside a long compaction leaves fewer CPU and
  disk for flushes on 2 CPUs.

**Conclusion.** At 5 M keys compaction does less work per second than
the writes demand, so any reordering moves the stall rather than ending
it. Writers have to slow down smoothly to what compaction sustains
before reordering can help: throttling (A4, TODO T-002) comes first.
The code was reverted; the patch is not kept. The engine benchmark now
reports runs per level at each stall. Also seen: run-to-run spread is
large at 5 M keys (one run of the same build overwrote 443 k/s), so
single runs settle nothing finer than these differences.

## E-0071 · 2026-12-17 · Decision · Pace writes to what storage absorbs

**Context.** At 5 M keys of 1 KiB in 2 GiB, compaction does less work per
second than the writes demand (E-0069), level 0 grows to the 20-run stall
and writers stop for seconds. Reordering compaction moved the stall
instead of ending it.

**Decision** (R-LAT-4, provisional). The engine reports its debt: frozen
memtables and level-0 runs. A `Pacer` (`lsm/pace.rs`) turns the debt and
the time into a wait per write, in the style of RocksDB's delayed writes.
Below the soft limit (8 level-0 runs, or the frozen-memtable limit)
writes are not paced. Past it, the admitted rate starts at 80% of the
rate writes arrived at, then every 100 ms falls by 20% while debt grows
and rises by 25% while it shrinks, never below 1 MiB/s. Only the leader
paces. It waits before it queues a write, on the request's own task,
never on the replica thread. A write may wait at most half the time left
before its deadline, keeping the rest for its commit; otherwise it is
answered `Overloaded` at once, unexecuted. The engine's hard limits stay
as a backstop. The pacer takes the time as an argument and is
deterministic.

The independent review caught three flaws in the first version, fixed
before commit, each now with a test that fails without its fix:
- a refused write still reserved its share of the rate, so under
  sustained overload the reservations ran ahead of the deadline and
  every write was refused until the debt cleared: on/off, not smooth;
- with no measured rate (a restart with level-0 runs on disk, or after
  an idle gap) pacing started at the 1 MiB/s floor; it now starts from
  the writes it sees;
- a write admitted just before its deadline had no time to commit and
  got an unknown outcome instead of `Overloaded`.
The measurements below predate those fixes, which change only paths the
engine benchmark does not reach (it has no deadlines and writes without
pause).

**Evidence** (engine benchmark, Zeta alone, 2 CPUs and 2 GiB):

| | 1 M overwrite | worst | 5 M overwrite | worst | 5 M get |
|---|---|---|---|---|---|
| No pacing, run 1 | 190 k | 3.2 s | 146-147 k (earlier) | 11.2-11.7 s | 21-23 k |
| No pacing, run 2 | 528 k | 35 ms | | | |
| Soft limit 8, frozen or level 0 | 204 k | 40 ms | 83 k | 178 ms | 50 k |
| Soft limit 8, level 0 only (2 runs) | 197-237 k | 26-34 ms | 82 k | 102 ms | 37 k |
| Soft limit 12 | 201 k | 25 ms | 95 k | 1.8 s | 28 k |
| Soft limit 16 | 238 k | 27 ms | 81 k | 11.1 s | 33 k |

- Without pacing, the same build at 1 M keys either keeps up (528 k/s)
  or falls behind and stalls for seconds (190 k/s): a coin toss, which
  the earlier "510-576 k" baseline hid.
- Pacing at 8 runs gives the slow outcome's throughput without its stall
  at both sizes, and keeps level 0 small enough to double point reads at
  5 M. Later soft limits bring the stalls back.
- Pacing costs write amplification (overwrite 3.1x against 1.6-2.6x):
  when level 0 may pile up, one large merge into level 1 replaces many
  small ones. That saving is what the cap gives up.

**Status.** Committed as a floor on predictability, not as the answer,
and to be walked back if a better approach appears. Throughput has to
come back from cheaper compaction (TODO T-013) and from lowering what the
level-0 cap costs. Leaders do not see followers' debt (TODO).

## E-0072 · 2026-12-17 · Fix · The starvation test drives threads instead of timing them

**Context.** The test that a writer waiting for memory is not starved by
background flushes (E-0058) timed real threads, so it needed a count from
`make_room` and a tolerance of failed rounds (E-0064, E-0067). It still
failed under the load of the whole quick tier, twice in a row on
2026-12-17, and never on its own.

**Decision.** The test now holds the background workers' syncs at a gate
in a test-only file system and lets them through one at a time until the
frozen memtables are back within the limit, then no more; the writer's own
syncs pass freely. The writer must return while the workers are held. The
outcome no longer depends on scheduling, and `make_room` returns nothing
again.

**Evidence.** Ten runs pass. A writer that waits until nothing is frozen
fails the test every time, after its 30-second wait.

## E-0073 · 2026-12-17 · Decision · Transactions within one range

**Context.** Stage 3 starts. Every range is one Raft group today, so the
single-partition transactions of R-TXN-1..4 need no cross-range protocol.

**Decision.** A transaction is a list of conditions (on any record, by
primary key or unique key) and a list of operations, sent as one request
and stored as one log entry, a new `Command::txn` (a log-format and
wire-protocol addition, approved by the owner for this session; old
entries are unchanged). It commits in one consensus round (R-TXN-3). The
result of an abort lists every failed condition with the record's current
version, or else the first failed operation (R-TXN-4); nothing of it is
applied, but its log index is recorded. The size limit counts conditions
plus operations, 256, as SPEC §2.3 now says.

**Verification.** The model-based test compares random transactions in the
engine and the model; dropping the abort's discard fails it at once. The
simulator sends transfers among its other requests and checks them for
linearizability. An end-to-end test runs a transfer over a real socket.

## E-0074 · 2026-12-17 · Decision · A black-box linearizability checker

**Context.** R-VER-3 asks for histories checked in the style of Porcupine
or Elle, under the simulator and on real clusters. The simulator checked
reads against the agreed log, which only a simulation can see.

**Decision.** `zeta_core::linearize` is a Wing–Gong search with Lowe's
memoization (the algorithm of Porcupine), generic over a sequential
model. It sees only what clients saw: call and return times, results, and
which outcomes they never learned. The simulator checks every run with
the reference model as the specification; the state is the whole
database, because versions come from one counter (R-DATA-11) and unique
indexes couple records, so histories cannot be split per key.

**What it took.** The first version did not finish on simulator histories:
a seed has about 6,000 operations, and 2,000 of them have unknown
outcomes, since faults make clients time out constantly. Three changes
made every seed decide in about 0.1 s:
- Known outcomes are tried before unknown ones, which wait in a list of
  their own.
- In the simulator, an unknown outcome is settled as a retry with an
  idempotency key would settle it (TODO T-011): the simulator notes the
  index and term of each proposal, so by Raft's log matching it knows
  whether the request is in the agreed log; if it is, the operation gets
  the result it had, with its return time still unknown, and otherwise it
  is dropped. Matching requests to the log by content was tried first:
  identical deletes made the choice of copy matter, and keeping the
  earliest or the latest copy either stalled the search or produced a
  false violation.
- An operation that leaves the state unchanged (a read, a write whose
  condition failed) is placed as soon as it can be, and the choice is
  never revisited. That is safe: it can move to that point in any valid
  order, since it changes nothing and all it must follow is placed. Before
  this, each such operation doubled the cost of every backtrack across it.

**Evidence.** 160 seeds of 20 s, with 90,607 transactions among the
operations: all linearizable, none undecided; the default 16 seeds add
under a second to the test. With an abort that keeps its writes, the
checker alone (white-box checks disabled) fails seed 0.

**Open.** On a real cluster, unknown outcomes stay unknown until clients
retry with idempotency keys; until then a long faulty run may not decide.
Recording histories from the benchmark driver is the next step.

## E-0075 · 2026-12-17 · Decision · Idempotent writes through sessions

**Context.** A client that loses its connection after sending a write
cannot know whether the write ran; R-API-5 made it report the outcome as
unknown. For ledgers and payments that is not good enough: the client
must be able to retry, and the write must take effect once. This was
Q-21, and P6 of the architecture proposals, which the owner approved.

**Decision.** R-API-6: client sessions with remembered replies, the
scheme of the Raft dissertation (§6.3), bounded:
- A session is a random 128-bit id, registered once through the log.
  Every write or transaction in it carries `(session, seq)`.
- The reply is remembered in slot `seq mod 1024`, written in the same
  commit as the write's effects. A retry gets the remembered reply,
  whatever it contains. Comparing the retry with the original would need
  the original kept, for no benefit: a client that reuses a number for
  another request is broken either way. The one exception is a retry of
  another kind (a write numbered like a transaction), which is refused as
  invalid, since its remembered reply cannot be given as an answer.
- Slots, not a log of replies: memory per session is fixed, and a client
  keeps at most 1,024 numbers it may still retry, which a busy pipelined
  client does not reach.
- At most 16,384 sessions; registering one more evicts the least
  recently used, by a clock in the replicated state, so every replica
  evicts the same one. A request in an unknown session is refused with
  `SESSION_EXPIRED` and not executed, rather than run without protection:
  running it could apply a retry twice.

Rejected: a client-chosen idempotency key per request, kept for a time
window. It needs time in the state machine, and an unbounded number of
keys in a window, and a retry after the window runs again silently.

**Format and protocol.** The session header and reply slots are two new
entry kinds in the system keyspace, with the clock in the metadata; they
travel in snapshots with everything else. `Request.origin`,
`RegisterSession` and `SESSION_EXPIRED` are new on the wire; the log's
write ops and transaction commands carry the origin, and registration is
a new command. Old entries without an origin apply as before.

**Evidence.**
- The model implements the same rules, and the model-based test drives
  both through retries, stale retries, repeated numbers in one batch,
  transactions, eviction, reopen and a move by snapshot. Three mutations
  (no reply remembered, sessions not reloaded on open, the newest session
  evicted) each fail it.
  A fourth (an evicted session's replies kept) fails the eviction test,
  which re-registers the session after a move by snapshot and retries.
- The simulator's clients now each have a session and retry a write with
  an unknown outcome until 2 s have passed: 166,267 retries in the
  default 16 seeds, 301 requests with two attempts in the agreed log, all
  linearizable, none undecided, and every replica with the same sessions.
  With a remembered write executed again instead of answered, the
  black-box checker alone fails seed 0.
- End-to-end: the same origin twice over a raw connection, with different
  values, gets the first answer and keeps the first value; 1,280 writes
  with `NotExists` all succeed while the leader of three nodes crashes
  (without retries in the session they fail as unknown); 3,072 writes in
  flight on one client pass through its window; and a client whose
  session was evicted registers again by itself.

**Found in review.** The fresh-agent review found the client retrying
`create_keyspace` after an unknown outcome and then reporting
`DEADLINE_EXCEEDED`, which promises it never ran; abandoned requests
holding window slots forever; and `OVERLOADED` after an earlier unknown
attempt reported as if nothing ran, in the client and in the simulator.
All fixed: only reads, registrations and writes in a session are retried
after a send, a slot is released on drop, and `OVERLOADED` is retried once
an earlier attempt may have run.

**Open.**
- Remembered replies are state no user can delete: in the worst case
  16,384 sessions of 1,024 large transaction replies each, gigabytes.
  Sessions are evicted only when others register. Today any state over
  256 MiB cannot be sent as a snapshot (T-020); streaming snapshots fix
  both, and the limits may need to come down (T-025).
- What remembering costs per write is not yet measured (T-025).
- The simulator's NotLeader check now uses the noted (index, term) of
  each attempt, since retries keep their value tags; the tags no longer
  serve as an independent oracle.
- Real clusters' histories can now settle unknown outcomes, so the
  checker can run on them (T-024).

## E-0076 · 2026-12-17 · Decision · Atomic add with checked arithmetic

**Context.** A ledger transfer on Zeta took two round trips: read both
balances with their versions, then commit a transaction conditioned on
them, retrying when another transfer touched either account in between.
On a hot account those retries grow without bound. TigerBeetle avoids
this by computing balances in the state machine, in log order. This was
P7 of the architecture proposals, which the owner approved as a direction.

**Decision.** R-API-7: an `add` operation reads a record's value as a
signed 64-bit integer, eight bytes little-endian, adds a signed amount
within optional bounds, never wrapping, and writes the sum back as the
value. A sum that would leave its bounds fails the operation with
`OUT_OF_RANGE`, carrying the value before it. A transfer is a
transaction of two adds on two records with `min: 0` on the debit: one
round trip, no read, no version condition, and so no conflicts however
hot the account.

Values stay opaque (§1.3): the operation, not a schema, says how to read
the bytes, as FoundationDB's atomic operations and Redis's `INCR` do.

- A missing record counts as zero, so the first add creates it.
- A value that is not exactly eight bytes is refused as an invalid
  argument rather than padded or truncated, so a mistaken add on a
  record holding other data changes nothing.
- Little-endian follows FoundationDB and the byte order of every machine
  Zeta targets. Values are never sorted, so big-endian's ordering would
  buy nothing.
- One add changes one number; several change together in a transaction.
- `i64`: amounts in minor units fit, and checked 64-bit arithmetic is one
  instruction. Wider amounts (TigerBeetle uses 128 bits) can come later
  as a new operation.

**Format and protocol.** The record format is unchanged. New on the wire
and in the log: `AddRequest` with its amount and bounds, the sum on write
results, `OUT_OF_RANGE` with the value found. Remembered replies
(R-API-6) encode the new outcome and error.

**Evidence.**
- The reference model has its own version (the bytes decoded by hand,
  128-bit arithmetic, then a range check), and the model-based tests
  generate adds on missing records, on numbers, on other values, with
  impossible bounds and with amounts near the 64-bit limits. Dropping the
  lower bound fails them.
- The simulator sends deposits, withdrawals and two-add transfers, and
  its reads observe the sums: all seeds linearizable. With the lower
  bound ignored, the black-box checker alone fails seed 0.
- W7, 64 clients, 20 s, 200,000 accounts drawn uniformly, against the
  read-then-conditional-commit transfer of the same morning:

  | | transfers/s | p50 | p99 | p99.9 | max |
  |---|---|---|---|---|---|
  | Zeta, 1 node, before | 19.9 k | 2.91 ms | 9.49 ms | 36.8 ms | 331 ms |
  | Zeta, 1 node, adds | 24.4 k | 2.37 ms | 7.83 ms | 36.6 ms | 200 ms |
  | Zeta, 3 nodes, before | 13.3 k | 4.36 ms | 10.8 ms | 74 ms | 893 ms |
  | Zeta, 3 nodes, adds | 14.5 k | 3.76 ms | 14.2 ms | 60 ms | 172 ms |

  Run back to back with them, Postgres did 20.7 k (p99 38 ms) on one
  node and 12.3 k (p99 22 ms, max 538 ms) with quorum commit over three.
  Uniform accounts rarely conflict, so this measures the saved round
  trip, not the saved retries; a hot-account (Zipf) run is still to do.

**Open.** A Zipf-skewed W7. Rolling upgrades: an old replica reads an
`add` entry as an unknown operation; that is Q-23's problem for every
format change.

## E-0077 · 2026-12-17 · Decision · Snapshots fetched in chunks

**Context.** A Raft snapshot was the whole database in one message: the
leader dumped every key into memory on the replica thread each time a
follower needed one, and the follower parsed it into a map before
installing it. That capped a node's state at 256 MiB, the frame limit,
and stalled ticks and writes on both sides while a large snapshot was
built, sent or installed (T-020, and the stage-2 review).

**Decision.** The Raft snapshot message carries only a marker; the
follower holds it back from Raft and fetches the state itself:
- The leader pins a read view at its applied index, which costs nothing
  but keeping the runs it reads. One state is pinned at a time and reused
  for every follower while it is at or past the start of the log, so
  several followers catching up at once share it. It is released after
  100 ticks with no fetch.
- The follower asks for the entries after the last key it has, and gets
  about 1 MiB of them per answer. One request is in flight, so the
  receiver sets the pace: flow control with no window to tune. A lost
  request or answer is asked for again; a sender that no longer holds
  the state says `gone`, and the fetch starts over when the leader sends
  the snapshot message again.
- The leader serves at most 8 chunks per tick (R-LAT-3); later requests
  wait for the next tick, one per peer.
- The follower checks each chunk (well formed, keys strictly increasing
  across chunks) and writes it straight into new runs. When the last
  arrives, the held message goes to Raft, and the ready that hands it
  back installs the runs in one manifest commit. Memory is bounded on
  both sides whatever the state's size, and no step on either replica
  thread costs more than a chunk.
- While a follower fetches, the leader keeps its log from the pinned
  index, up to twice the usual limit. Otherwise, under steady writes, a
  transfer that outlasts the log would end with the follower needing a
  newer snapshot, and the next one again.

Why a pull, not the leader pushing chunks: the follower knows what it
has, so retries and restarts need no state on the leader beyond the
pinned view, and a slow follower cannot fill the leader's peer queue.
Why runs written as chunks arrive rather than a staging file: the install
becomes a commit, the data is written once, and cleanup after an
abandoned fetch or a crash is what the engine already does for runs no
manifest names. An earlier version of this change staged chunks in a file
and rewrote them at the end, which the review showed was one unbudgeted
step as long as the whole state (R-LAT-1).

Why entries and not files: shipping the pinned view's runs would avoid
decoding and re-encoding every record, but needs installing foreign runs
and, for a single range, range tombstones. Entries reuse the existing
scan and run writer; T-026 records the alternative.

**Format and protocol.** New peer frame `MSG_SNAPSHOT` carrying
`ipb::SnapshotMessage` (a fetch or a chunk). Peer frames are limited to
32 MiB instead of 257 MiB, and the server refuses to start with batch or
chunk sizes whose frames could exceed that. No new files on disk. Nodes
of the previous version cannot exchange snapshots with this one (Q-23).
The server's `Config` gains `tuning`, the replica's internal sizes, so
tests can shrink them; it is not on the command line and is not meant
as configuration (R-K8S-4), like the `db` options beside it.

**Evidence.**
- Core tests: a pinned state, cut into chunks of random sizes while the
  sender keeps writing, installs exactly the state at the pin over a
  database that held other data (replacing the sender's own snapshot
  marker), and survives a reopen. Out-of-order, truncated and incomplete
  chunks are refused and leave nothing behind; a fetch abandoned part way
  removes its runs, and one cut short by a crash leaves none after
  reopening and is not installed.
- Simulator, chunks of 4 KiB: 16 seeds linearizable, 49 snapshots
  installed from 1,228 chunks under loss, duplication, crashes and
  partitions, and the run now fails if none is; 64 seeds pass. With a
  chunk server that skips one entry per chunk, a seed fails at once.
  Chunks of 256 bytes are correct but too slow for some followers to
  catch up within a run: one chunk in flight trades throughput for
  simplicity, which at 1 MiB per round trip is far from a limit.
- End to end over TCP: a follower stopped while 2,800 records were
  written past a 64 KiB log catches up from a snapshot in 8 KiB chunks,
  and then holds the only copy of later writes, which all read back.
  Dropping `MSG_SNAPSHOT` frames makes the test fail.
- A fresh-agent review found no safety bug. It found the staging-file
  install, the unpaced serving and the transfer-outlasts-the-log loop,
  all fixed as above.

**Open.**
- A large-state measurement: how long a 10 GiB snapshot takes, and what
  serving it costs the leader's latency (R-VER-4 has no gate for it).
- Twice the log only widens the window for the loop above: a transfer
  slower than writing 2 GiB of log still restarts.
- The peer queue counts messages, not bytes. Chunks carry no checksum of
  their own beyond TCP's; the runs written from them are checksummed on
  disk. While a follower receives a snapshot, it holds both the old state
  and the new one.
- Shipping runs (T-026).

## E-0078 · 2026-12-17 · Decision · One log shared by every Raft group

**Context.** The spec asks for many ranges per node, each its own Raft
group, sharing one write-ahead log so that one fsync covers every group
(R-STOR-5, R-REPL-2). The log held exactly one group.
`proposals/multi-raft.md` plans the way there in six steps; this
is the first, M1.

**Decision.** The log becomes a store shared by groups. Every record
carries a group id after its kind byte (the kinds are the old ones plus
10). Each group has its own hard state, compaction point and entries in
memory, and reads and appends through a `RaftLog` handle, which is what
raft-rs sees as its storage. A flush writes every group's pending
records in one job, so a single fsync makes all of them durable: group
commit across groups, as TiKV's raftstore does (research/tikv.md §1.1).
Every new segment restates every group's hard state, compaction point
and last index (a new STATE record). So a closed segment is needed only
for entries above some group's compaction point, and it is deleted once
it holds none, in any order. A snapshot reset of one group drops that
group from older segments, after the reset record is durable.

Why a group id in each record, not a segment per group: a segment per
group would mean a file and an fsync per group, which R-STOR-5 rules out.
Why entries stay in memory per group, as before: it keeps reads by
raft-rs free of I/O. The memory bound per group is still the compaction
policy; with thousands of groups, M6 will need a cap per node.

**Format.** Records without a group id, written before this change, are
read as group 1, so existing logs open unchanged. The log writes only
the new kinds, plus STATE: compaction point, its term and the last index.
Replay drops the group's entries outside them.

Why STATE: a fresh-agent review found that a restated compaction point
was not enough. A follower's truncated tail, or one group's entries
replaced by a snapshot reset, came back on recovery whenever the segment
holding the truncation or the reset had been deleted while an older one
with the stale entries survived. The truncation case was already
possible in the single-group log: compacting a follower up to its last
index deleted the newer segment first. The reset case was new with
groups, as another group can keep the older segment alive. Restating the
last index makes deleting segments in any order safe. The log still has no format version of its own (R-STOR-2,
ROADMAP).

**Evidence.**
- New tests: two groups appending, rotating and compacting in the same
  segments each recover their own entries and hard state. Compacting one
  group keeps the segments the other still needs. A snapshot reset of one
  leaves the other alone.
- A hand-written segment in the old format reads as group 1.
- 300 seeds of random crashes (torn writes, failed syncs) with two
  groups interleaved: both recover the same moment of the history, at
  or after the last completed sync.
- A deletion rule that looks at only one group per segment fails two of
  these tests at once.
- The crash test now also compacts up to the last index and applies
  snapshot resets below existing entries. With replay ignoring the
  restated last index, it fails, and so do two regression tests built
  from the review's cases.
- A restatement larger than a segment no longer rotates forever.
- The simulator and all other tests run unchanged on group 1.
- W7 on three nodes, back to back: 14.2 k transfers/s before, then
  13.5 k and 14.9 k with the shared log. That is within this machine's
  run-to-run spread; the lock a group takes on every storage call does
  not show.

**Open.**
- Only one group runs yet: M2 puts several on a node.
- Disk retention with many groups (T-028): a group with little traffic
  compacts rarely and keeps old segments alive for every group.
- After a restart, a segment holding a reset or truncated tail is kept
  until that group's compaction passes the stale entries. This wastes
  disk; nothing is lost.
- Compaction, resets and rotation wait for an fsync while holding the
  store's lock: fine on one replica thread, a stall once groups run on
  several.

## E-0079 · 2026-12-17 · Decision · The leader paces writes by its quorum's storage debt

**Context.** Write pacing (R-LAT-4, E-0071) looked only at the leader's
own storage. A follower whose storage fell behind went unseen until it
hit its own hard limits, which stall its replica thread (T-022). If
enough followers fall behind that no quorum keeps up, commits slow down
with no pacing at all, so tail latency grows instead of writes being
paced or refused early.

**Decision.** Each follower sends the leader its storage debt (frozen
memtables, their limit, level-0 runs) once per heartbeat interval, in a
new kind of peer message. The snapshot messages of E-0077 became one
`PeerMessage` with a status kind beside fetch and chunk, in the same
frame type, with compatible field numbers. The leader keeps the latest
report per follower. A commit needs the leader and the healthiest
followers that complete a quorum with it, so the quorum's debt is the
worst among those: with three nodes, the better of the two followers.
The leader paces by whichever of its own debt and the quorum's presses
harder. Reports older than an election timeout are ignored, and a
leader that steps down forgets them. With too few fresh reports the
leader paces by its own debt alone, as before.

Why heartbeat-interval messages of our own rather than a field in
raft-rs's heartbeat responses: raft-rs's messages have no room for
application data, and a separate message keeps the change out of the
Raft library. Three small integers per follower per heartbeat cost
nothing measurable.

Why not the slowest follower: pacing by the slowest follower would let
one bad node slow every write, which is the opposite of what a quorum
is for. That follower stays protected by its own hard limits and, if it
falls far enough behind, catches up from a snapshot.

**Evidence.** A simulator test: in a healthy cluster the leader learns
its quorum's debt, followers never claim one, and a cut-off leader
drops it. With reports discarded on arrival, the test fails. The
simulator and the end-to-end tests run unchanged. Not measured yet: a
benchmark with one deliberately slow follower disk; the shared disk on
the benchmark machine does not allow one.

## E-0080 · 2026-12-17 · Discovery · A short real-cluster history check catches little

**Context.** The linearizability checker had only seen simulator
histories. T-024 asked for histories from real clusters: real sockets,
threads, files and the real client with its sessions.

**What was done.** An end-to-end test runs eight clients, each with its
own session, reading and overwriting three keys on a three-node cluster
while the leader is killed and restarted three times. It checks the
history key by key. A write that failed counts as unknown; a read that
failed is left out. About 2,000 operations in 2.5 seconds, all
linearizable.

**Discovery.** Two seeded bugs pass it in every run tried: retried
writes executed again instead of answered from the session, and
followers serving reads from their own state. Failovers leave very few
writes whose first attempt committed and whose reply was lost. Clients
also send reads to the leader, so the follower bug never runs. The
simulator catches both, because it controls the timing and runs
thousands of failovers.

**So.** The test stays, as a check that the real network, client and
server paths add no violation the simulator cannot see. It is not
evidence that the replication logic is right. Stronger real-world
checks need long runs with injected faults (T-024).

## E-0081 · 2026-12-17 · Decision · A range's state in a shared engine

**Context.** Step M2 of `proposals/multi-raft.md` runs several
Raft groups on one node over one shared engine (R-STOR-5, [DECIDED]).
Each range needs its own catalog, versions, sessions and applied index,
and a snapshot of one range must replace that range's keys and nothing
else. This change does that in the core alone. The replica and server
still run one range.

**Decision, provisional (owner questions 1 to 3 and 5 of the proposal).**
- Each range owns a block of 65,536 keyspace ids. Its first id holds the
  range's system data (catalog, metadata, sessions, remembered replies),
  laid out as range 0's always was. Its keyspaces take the ids after it.
  So all of a range's keys form one span, and the keyspace id alone says
  which range a key belongs to. Range 0 is exactly the old layout:
  existing data needs no migration.
- So each keyspace lives wholly in one range (option (b) of question 3),
  as do its versions and sessions (questions 1 and 2). Splitting inside a
  keyspace needs M3's catalog and M5's cross-range writes.
- A new limit follows: at most 65,535 keyspaces per range (SPEC §2.3).
- `Db::open_range` opens one range of a shared engine. It never freezes
  the memtable, since that is a decision for the engine's owner across
  all ranges (the freeze rule of the proposal, §2). It skips the check
  that the engine's durable tag matches its applied index, which only
  holds with one range.
- **No range tombstones** (question 5). A snapshot installs into one
  span as a single new level-0 run, in one manifest commit. The run
  holds the new state plus a deletion for each of the range's old keys
  that the new state lacks. The deletions come from merging the incoming
  chunks with the range's keys as they were when the transfer began. The
  run must be newer than everything in the span, so the install is
  refused while any memtable holds a key in the span; the caller flushes
  first, and the range applies nothing until the install is done.
  Writing deletions costs a scan of the range's old keys: the same order
  of work as writing its new ones. Range tombstones remain an option for
  bulk deletes (ROADMAP).

**Evidence.** New tests with three ranges on one engine, created in
different orders, so the same keyspace names get different ids:
- interleaved random writes and flushes keep each range equal to its
  own model, and each recovers its own state and applied index;
- a range never freezes the shared engine;
- a range-1 snapshot, fetched in random chunks while its sender writes
  on, is refused while the receiver's memtable holds range-1 keys, and
  after a flush replaces the stale range 1 exactly. Neighbours on both
  sides stay unchanged, before and after a reopen.

Three seeded bugs each fail the last test: no deletions for old keys, no
memtable check (an invariant assertion stops the install), and snapshot
chunks not bounded to the range.

**Review.** A fresh-agent review found two bugs, now fixed:
- The deletions are worked out from the range's state when the stage
  begins. A range that wrote during the transfer, then flushed, kept
  those writes under the new state. Now the install compares the range's
  applied index, last version, session clock and catalog changes with
  their values at the start, and refuses if any moved. A replica must
  not apply entries of a range whose snapshot is arriving.
- A refused install consumed the stage, so the whole snapshot had to be
  fetched again. Now, while a memtable still holds keys of the range, the
  install hands the stage back, and the caller flushes and retries.

New tests cover both; skipping the comparison fails one. Range ids past
the layout's limit are refused with `LimitExceeded`, not a panic.

**What this layout costs later.** The spec's ranges are contiguous spans
of one keyspace, split anywhere (R-PART-1, R-PART-2). Here a keyspace id
names its range, so the same keyspace name has different ids in
different ranges, and splitting inside a keyspace would mean rewriting
keys. Range ids are capped at 65,536 for the life of a cluster (SPEC
§2.3), too few once automatic splits run. Both are acceptable only for
M2's fixed ranges; M3 (one catalog in a meta range) must move range
identity out of keyspace ids, for example to range-local keys carrying a
range id as CockroachDB does. Range 0, today's only range, keeps the old
layout throughout.

**Open (T-029).**
- The replica and server run range 0 alone: M2's second half, a store
  of several replicas with the freeze rule, is not built.
- No crash test yet for a range install. It commits through the same
  manifest path as a whole-state install, which is crash-tested.
- Receiving a range snapshot holds one bloom hash per key in memory,
  since the run is never cut; streamed snapshots were bounded in memory
  (E-0077).
- Each received entry starts a fresh scan of the old state for the
  deletions before it: one seek per entry per source.
- One chunk can carry an unbounded run of deletions, and the last chunk
  deletes everything after it.
- The install holds the engine's write lock while it waits for flushes
  and compactions in progress, stalling every range's writes.

## E-0082 · 2026-12-17 · Decision · Several Raft groups on a node

**Context.** Step M2's second half: run several ranges, each its own
Raft group, on one node over the shared log (E-0078) and the shared
engine (E-0081).

**Decision.** A `Store` in `zeta-replica` opens the engine and the log
once and one `Replica` per range: range `r` is log group `r + 1`, so
range 0 is group 1, the only group before. The replica itself changes
little:
- **The freeze rule** (proposal §2) lives in the store. It freezes the
  shared memtable only when every range's applied entries are durable in
  the log, and records each range's applied index with the freeze. A
  range compacts its log only up to what a completed freeze made durable
  for it. The store freezes when the memtable is full, when a range's log
  or applied bytes call for a checkpoint, or when a range waits to
  install a snapshot. If the memtable is empty, everything is durable
  already.
- **Snapshots.** A range stops applying while its snapshot arrives,
  because the install deletes its old keys as they were when the
  transfer began (E-0081). Once fetched, the snapshot waits for the
  store to flush the range's keys out of the memtables, and only then
  goes to Raft, which hands it back to be installed in the same pass.
  Entries committed during the pause are applied afterwards from the
  log, unless the snapshot covers them.

**Evidence.** A new simulation: 3 nodes, each a store of 3 ranges with
the same keyspace name, under message loss, duplication and delay,
partitions, and crashes that lose or tear queued log writes. Logs are
small, so lagging ranges catch up from snapshots of their own span.
Every key's history, ending with a final read, is checked for
linearizability, and every range's replicas must converge. 160 seeds:
248,000 operations, 328 crashes and 109 range snapshot installs.

It found two bugs while being written:
- The store first recorded the replica's applied count with a freeze.
  An empty entry, such as a new leader's, advances that count but writes
  nothing to the range's state. So the log was compacted one entry past
  what the state recorded, and a restart failed the replica's check
  that its state lies within its log. The store now records the index
  the state itself holds.
- A range whose snapshot fetch was abandoned resumed applying with the
  next ready's committed entries, which start after the ones skipped
  while paused. It now leaves those to `apply_committed`, which applies
  from the log in order.

Two seeded bugs each fail the simulation: a freeze that ignores whether
the log is durable, and compaction up to the applied index instead of
the durable one. The single-range simulator passes 64 seeds unchanged.

**Review.** A fresh-agent review found three problems, now fixed:
- A leader resends a snapshot message about once a heartbeat until it
  hears back. A range already waiting to install that snapshot treated a
  resend as new and fetched the whole state again. If the first copy
  installed meanwhile, the range stayed paused through the second
  transfer, whose install was then refused. Resends are now duplicates.
- The freeze rule waits until no range has applied entries ahead of its
  own log write. Leaders do that while their fsync runs, so with many
  ranges one nearly always has, and the shared memtable grew without
  bound (15 times its size in the review's runs). Now, past twice its
  size, the store waits for the log writer to finish and then freezes:
  one fsync bounds it. A full memtable also freezes while an earlier one
  waits for its flush, as with one range. The simulation now asserts the
  bound.
- Every range compacted its log after every freeze that reached it,
  each compaction an fsync of the shared log: per-range fsyncs, which
  R-STOR-5 rules out. A shared range now compacts only once its log
  passes half its limit. Batching compactions into one sync is T-030.

To keep snapshots frequent with rarer compaction, the simulation's logs
are smaller and crashed nodes stay down longer: 160 seeds give 224,000
operations, 300 crashes and 71 range snapshot installs.

**Open.**
- The server still runs one range. Running several needs range ids on
  the peer wire, routing of client requests to the range that holds the
  keyspace, and the catalog rule of E-0081. Leaders of different ranges
  sit on different nodes, and the client follows one leader, so it also
  needs forwarding between nodes, or routing in the client (M3).
- The simulation never crashes a node inside a pass (between a range
  install and its log reset, or inside a flush), never loses all nodes
  at once, and gives every range the same load.
- The new simulation has no client sessions, transactions or reads by
  lease checks of its own; the single-range simulator covers those.
- T-028 (log retention with quiet ranges), T-029 (range snapshot
  memory and work bounds) and T-030 (one sync for many compactions) now
  matter.

## E-0083 · 2026-12-17 · Dead end · Sharing read buffers between merged blocks

**Context.** T-013: compaction takes 63% of a write's CPU, and the
E-0065 profile put 11% of it in memmove. One copy is easy to remove: a
merge reads many blocks in one read, then copies each block out of the
read buffer before checking it.

**Experiment.** Blocks became `Bytes`. A merge's blocks, which are not
cached, shared the read buffer instead of copying it. Cached blocks kept
their own copy, so the cache's byte count stayed true.

**Result** (engine benchmark, 1 M keys, 2 CPUs and 2 GiB, three runs
each):

| | load | overwrite | scan 100 |
|---|---|---|---|
| Copy (as committed) | 440–453 k | 196–227 k | 11.3–11.8 k |
| Shared buffer | 391–454 k | 218–235 k | 10.9–11.3 k |

No difference beyond the machine's run-to-run spread, so the change was
dropped. The copy is not what limits compaction. The other T-013
candidates (fewer copies inside the merge itself, larger reads) remain.

## E-0084 · 2026-12-17 · Decision · A cluster of fixed ranges, routed by keyspace

**Context.** M2 of `proposals/multi-raft.md`: the storage and
replica halves (E-0081, E-0082) let several Raft groups share a node,
but the server still ran one. The proposal's questions 1 to 3 (sessions,
versions, the catalog) needed answers to run more; the owner approved
the proposal, and this takes its proposed answers.

**Decision** (R-PART-5).
- A cluster's range count is fixed when it is created: a server setting,
  `--ranges`, default 1, kept in the data directory so that a node
  refuses to start with another. It is a new configuration knob
  (R-K8S-4), justified only until splits (M4) replace it: without
  splits, nothing else can create ranges.
- A keyspace lives wholly in range FNV-1a-64(name) mod the count
  (question 3, option b). Each range keeps the catalog of its own
  keyspaces, so no schema change crosses ranges, and records and their
  index entries stay together, so no write spans ranges because of an
  index. The cost: one keyspace never spreads over ranges.
- A transaction across ranges is refused as an invalid argument until
  R-TXN-6.
- Sessions are per range (question 1): a client registers one in each
  range it writes to. Versions count per range (question 2).
- The client asks any node for the topology (range count and the
  leaders it knows) on connecting, and keeps a leader hint and a session
  per range, and a connection per node. A node that does not lead a
  range answers `NOT_LEADER` with that range's leader. Nodes do not
  forward requests (R-WIRE-2 waits for M3).
- Between nodes, the frame header's request id, unused until now, names
  the range. A one-range node's frames, files and behaviour are as
  before: it runs its replica standalone, not through the shared-engine
  freeze rule.

**Discovery.** The real-cluster history test of E-0080 chose the key
from the same bits as the operation, so every write went to key 0 and
every read to keys 1 and 2: no read was ever compared with a write.
That is why the seeded bugs passed it. Fixed, and the test now requires
every key to be read back. With four ranges and failovers that rotate
through the ranges' leaders, the seeded follower-read bug fails it in
two runs of three; with one range it still passes, since the client
only talks to the leader.

**Verified.** A three-node cluster of four ranges, keyspaces in three of
them, three failovers of different ranges' leaders: linearizable
histories of about 1,500 operations. Leaders often sit on two or three
nodes, but elections can also put every range on one; the test does
not assert a spread, since nothing yet balances leaders. A transaction
across ranges is refused by the client and, sent raw, by the server; a
node refuses data written with another range count.

**Review.** A fresh-agent review found no way to execute a write twice,
and the one-range mode unchanged. It found, now fixed:
- One registration lock served every range, so a range electing a
  leader held up the first write to every other range, past its
  deadline. Now one per range, waited for within the deadline.
- The replica thread held the quorum-debt lock while every range
  applied, and writers' pacing takes that lock on runtime threads. It
  also kept a debt per range, so writes to different ranges fed the one
  pacer different debts, and near the threshold pacing switched on and
  off with each. Now the node reports one debt, the worst over the
  ranges it leads, set once per pass.
- The range count check took any file as old data, so a fresh volume's
  `lost+found`, or a first start that crashed while writing the count,
  made a node with several ranges refuse to start forever. Now only log
  segments and engine files count.
- A redirect without a leader dropped the node's connection and every
  range's hint to that node; now only that range's hint goes.
- The client trusted the topology's range count (now at most 65,536),
  and waited for a connection without a limit (now 1 s).
- Sessions are bounded per range (§2.3), so remembered replies grow
  with the range count.
- A peer with another range count dropped the whole connection
  silently; it is now logged. Nodes do not yet check each other's count
  on connecting (T-031).
- The wire's peer frame change, the `RANGES` file and the `ranges`
  setting landed with the server code rather than in their own commit.


**Open.**
- M2's benchmark (`bench-stage2.sh zeta3r`, one run, BENCHMARKS.md):
  with six ranges instead of one, point reads rise from 162 k to 212 k
  per second and index scans double, but writes stay at about 9 k. The
  nodes share one host disk, so spreading leaders does not spread fsync
  work. Whether writes scale needs separate disks.
- Leaders land where elections put them; nothing balances them
  (R-PART-3, M6).
- The ledger workload's two keyspaces may lie in different ranges, so
  W7 needs keyspaces placed together, or cross-range transactions.
- Untested: a graceful hand-off with several ranges, one range's session
  expiring while another's works, and a node that leads some ranges
  while following others under failover (T-031).

## E-0085 · 2026-12-17 · Discovery · A quiet range kept the whole shared log

**Context.** T-028 predicted that one quiet group could keep every
segment of the shared log on disk (E-0078). With the server running
several ranges (E-0084), that became real: a range compacts its log
only once its own entries pass half its limit, so a range with no
traffic never compacts, and a segment is deleted only once no group
needs anything in it.

**Discovery.** Telling such a range to compact was not enough. Its
entries are mostly empty ones, which each new leader appends. Applying
one moves the replica's applied index but not the index the range's
state records, and the log is never compacted past the latter (the
state must not be behind the log's start after a restart). So a quiet
range could not compact past its own leaders' empty entries. The
simulation showed it: the same segment counts with and without the
first fix.

**Decision.** Once the shared log's closed segments pass the log limit,
a range with an entry in the oldest one counts as pinning the log
(`LogStore::pins_oldest`). Such a range:
- records its applied index in its state with an empty write, if empty
  entries left that behind (not while paused for a snapshot);
- asks the store for a freeze, if anything it applied is not yet
  durable;
- compacts to its durable index, however small its log, and without
  keeping entries for lagging followers, which then catch up from a
  snapshot.

**Evidence.** The range simulation has a quiet fourth range and 1 KiB
segments, and asserts that no node holds more than 12 segments. Over 16
seeds without the fix, nodes reached 28 segments (median 17); with it,
4 at most, over 160 seeds as well. Snapshot installs rose from 71 to
646 over 160 seeds: with segments this small, ranges pin the log
constantly. With the default 64 MiB segments and a 1 GiB limit, they
pin it rarely.

## E-0086 · 2026-12-17 · Decision · Compaction rides the next group commit

**Context.** Each range compacting its part of the shared log synced
the log and waited for it, on the replica thread (T-030). With many
ranges, every flush of the shared engine could set off one fsync per
range; with E-0085, ranges that pin the log compact more often still.
R-STOR-5 rules out per-range fsyncs.

**Decision.** `compact` hands its record to the log writer without
waiting, so it shares the writer's next fsync with every other append
and compaction. Segments it leaves unneeded are deleted only once that
record is durable (checked on each flush): deleting them earlier would
let a crash find a group's entries missing while the log on disk still
says it holds them. A snapshot install's reset still syncs, as before.

**Evidence.** Deleting segments without waiting for the record fails the
range simulation (seed 36: after a crash, a group's log has a gap). The
change passes 160 seeds: 235,000 operations, 277 crashes and 641
snapshot installs.

## E-0087 · 2026-12-17 · Decision · Nodes forward requests to range leaders

**Context.** R-WIRE-2 says any node accepts any request and forwards it,
so a client that does not follow leaders still works. Until now a node
that did not lead a request's range answered `NotLeader`, which only the
Rust client handles. With several ranges (E-0084) a simple client, one
connection to one node, would fail for most keyspaces.

**Decision.**
- A request for a range another node leads is forwarded to that node
  over one multiplexed connection per peer, opened on first use. It
  keeps what is left of its deadline and its origin (session and
  sequence number), so a retry after a lost answer is still recognised.
- A frame flag, `NO_FORWARD` (a wire change, header flag bit 0), asks
  for the redirect instead. The Rust client sets it: it learns leaders
  from redirects and saves the hop. A forwarding node sets it too, so a
  request is forwarded at most once, and a stale leader answers with a
  redirect that goes back to the client.
- A request that fails before it is sent is answered `NotLeader` naming
  the leader, so the client may go there itself. After it is sent, a
  lost connection or a missed deadline makes the outcome unknown,
  answered `Unavailable`, as for any request (R-API-5).
- Forwarded requests need no queue limit of their own: the in-flight
  limit of the connection they arrived on bounds them.

**Evidence.** An end-to-end test on three nodes with four ranges sends
keyspace creation, writes and strong reads through every node with no
flag, and each succeeds and reads back what every other node wrote. The
same read with the flag, sent to a node that does not lead, gets
`NotLeader` naming the leader.

**Review.** A fresh review found that the leader was given the deadline
left before the connect and before the request waited for room in the
queue, so it could execute a request after the client gave up, and that
a half-open connection to a peer was never dropped. The deadline is now
taken just before sending, a full queue refuses the request as
`Overloaded` instead of waiting, and a request that times out while its
connection received no answer at all closes that connection. Unit tests
against fake peers cover both. The routing text of R-PART-5 and the
normative `zeta.proto` now describe forwarding and the flag.

**Open.** Forwarding uses the client port and is not authenticated
(Q-8). Failed connects are not remembered, so each request to an
unreachable leader tries its own connect, bounded by its deadline.
Untested: a session write retried through forwarding, and a forward to
a node that lost leadership. A forwarded request crosses the network twice; smart clients
avoid that. Scans that span pages are forwarded page by page, each a
request of its own.

## E-0088 · 2026-12-17 · Decision · Peers check each other's range count

**Context.** Every node maps a keyspace to a range with its own range
count (E-0084). A node started with the wrong `--ranges` was caught only
when it received a message for a range it did not have. One with fewer
ranges than its peers still took part in the ranges they shared: it
voted, could lead, and placed keyspaces in other ranges than its peers,
so the same keyspace could be written in two ranges and reads could miss
writes.

**Decision.** A node opens each connection to a peer with a hello frame
(`MSG_HELLO`, a wire change) carrying its range count. The receiver
closes the connection if the count differs, or if Raft or replication
frames arrive before a hello, and logs why. A node with the wrong count
is therefore cut off from Raft entirely: it never learns a leader,
cannot vote, and its clients get `NotLeader` with no hint, while the
other nodes run without it if they are a quorum. Every node already
refuses a data directory with another count (E-0084), so the count
cannot drift once a cluster runs.

**Evidence.** An end-to-end test starts two nodes with four ranges and
one with two. The two elect leaders for all four ranges and take writes,
and the third learns no leader in 1.5 seconds of heartbeats. Accepting
any count fails the test: the third node learns range 0's leader.

**Open.** The hello carries no cluster identity, so nodes of two
clusters with the same range count would still talk (Q-8, peer
authentication).

## E-0089 · 2026-12-17 · Decision · Leaders spread over nodes by preference

**Context.** R-PART-3 asks that write coordination be spread evenly
over nodes. With ranges (E-0084), elections placed every leader, and
one node often led them all; in a test run one node led all four ranges.
Then extra ranges add no write capacity, and losing that node stalls
every range.

**Decision.** Each range has a preferred leader: range r prefers voter
r mod n among the voters in id order. Every node computes the same
answer from the configuration, so leadership never moves back and
forth. A leader hands a range to its preferred node (Raft's leadership
transfer, which already revokes the lease) only if:
- it has led the range for three election timeouts. A node that just
  stopped has by then lost Raft's "recently active" mark, so leadership
  is not handed back to it;
- the preferred node is recently active and has the whole log, so it
  takes over at once and writes pause only for the transfer (Raft
  refuses proposals meanwhile, which clients retry as `NotLeader`).

The rule lives in the replica crate (`Replica::balance`,
`Store::balance`), so the simulator drives it under faults. A node that
is stopping hands off to its most caught-up follower instead. A node
that crashes loses its ranges to elections and gets them back once it
has caught up after a restart.

Zones, load and replica placement are not considered. Those wait for
stage 5's rebalancing, which needs membership changes.

**Evidence.** The range simulation now calls `balance` on every pass:
160 seeds made 871 leadership transfers amid crashes, partitions and
snapshot installs, every history stayed linearizable, and once faults
stop every range is led by its preferred node. Without balancing, that
last check fails on the first seed. The end-to-end suite passed 14 runs
in a row with balancing on. Two of its tests had assumed that leaders
stay put: the forwarding test now retries any `NotLeader`, as a simple
client must, and checks redirects only once leadership has settled.

**Open.** Under a constant stream of writes a follower may rarely hold
the whole log at the moment of the check, which delays the move; the
check runs on every pass, so it succeeds at the first quiet moment. A
transfer to a node that has just restarted works: such a node refuses
to vote for others for an election timeout (T-032), but stands for
election itself, and the old leader votes for it.

## E-0090 · 2026-12-17 · Discovery · A scan bound lost random sessions

**What happened.** The full tier failed once: after a sequence of crashes
and restarts, 200 acknowledged writes were missing from the surviving
nodes. It reproduced in about 1 run in 300, under load.

**Cause.** A node loads its session table from storage when it opens and
when it installs a snapshot. The scan ran from the session prefix up to
the prefix followed by 0xFF, exclusive. A session key is the prefix
followed by the 16-byte session id, and clients draw ids at random, so
one in 256 starts with 0xFF and sorts after that bound. A node that
reloaded its state forgot such a session. The leader, which had kept the
session in memory, executed the client's writes; followers that had
restarted or installed a snapshot refused the same log entries as
`SessionExpired`. Replicas diverged without any error, and once the
leader was gone the acknowledged writes were gone too. The catalog scan
used the same bound and was safe only because keyspace names are UTF-8,
which never contains 0xFF.

**Fix.** `layout::prefix_range` bounds every key with a prefix by the
prefix's successor, whatever bytes follow it; both scans use it. A
regression test registers sessions whose ids start with 0x00, 0x01,
0xFE and 0xFF, and checks each still works after a reopen and after a
snapshot moves the state. It failed before the fix (3 of 5 sessions
known) and passes after.

**Lessons.**
- The existing session tests used ids 0 to 16,383, whose first byte is
  always 0x00. Test data drawn from the real distribution (here, random
  ids) would have caught this at once.
- Applying a committed entry must depend only on the replicated state.
  Here it depended on an in-memory cache rebuilt from storage, and the
  two disagreed. An invariant check (the in-memory session table equals
  the stored one, checked in tests after every reload) would make any
  such divergence loud.
- It surfaced only through a real-cluster test under load. The simulator
  restarts replicas too, but its clients use few sessions, so it rarely
  drew an id starting with 0xFF. Whole-node simulation with many clients
  would have found it in a few seeds.

## E-0091 · 2026-12-17 · Discovery · Where a commit's time goes at 64 clients

**Question.** Why does Postgres win W2 (insert with two secondary keys)
and only tie W7 (ledger transfer) in the standard benchmark, although
Zeta's transfer is one blind round trip and Postgres's locks two rows?

**Findings** (one node, 2 CPUs; temporary counters in the server, since
removed):
- **The benchmark measured latency, not capacity.** Its 64 clients each
  wait for their reply, so throughput is 64 divided by commit latency.
  Zeta used 50-75% of its 2 CPUs; Postgres used all of them. At 256
  clients Zeta reached 37 k/s on both W2 and W7 while Postgres fell to
  19.3 k (W2) and 15.8 k (W7), with p99 73-80 ms against Zeta's 14-18 ms.
- **A W7 transfer at 64 clients takes about 2.8 ms:**
  - about 1.2 ms waiting for the log fsync (fsyncs take about 0.72 ms,
    the log writer is busy about 95% of the time, and each fsync carries
    about 23 transfers: close to group commit's 1.5-cycle minimum);
  - 8 us from durable to applied;
  - about 0.8 ms in the server outside Raft and the log;
  - about 0.8 ms between client and server.
- **Every transaction is its own log entry.** Plain writes share one
  entry per replica pass; transactions do not. At 256 clients the replica
  thread was 60-70% busy, mostly in Raft's per-entry work, which is the
  likely ceiling near 40 k/s.
- **W2's fsyncs are slow because Zeta's own background writes share the
  disk.** W2's log fsyncs took 1.4-3.2 ms against W7's 0.7 ms. A probe on
  the same volume (btrfs on the host's one disk) showed 50 MB/s of other
  writes slowing a small fsync from 0.7 to 2.4 ms, whether those writes
  were synced as they went or not, so this is disk contention, not
  ext4-style fsync entanglement. Both systems wrote about 4.5-4.8 KB per
  insert overall, but Postgres writes only its WAL during a 20 s run and
  defers table pages to a checkpoint minutes later, while Zeta flushes
  and compacts every 64 MiB of log, every few seconds under W2.

**What follows** (T-034, T-035, T-036, T-005): batch transactions into
shared entries; cut the hand-offs around a commit; benchmark at several
concurrencies and for long enough to include Postgres's checkpoints; give
log fsyncs priority over background I/O, and run the log on its own
volume in production. Changing the storage structure (B-epsilon trees,
SplinterDB) would not help these workloads: the data fits in memory, and
the cost is fsync latency and hand-offs, not lookups or write
amplification.

## E-0092 · 2026-12-18 · Decision · Transactions share log entries with writes

**Change.** Each transaction used to be its own Raft entry, proposed at
once, while plain writes waited for the end of the replica thread's pass
and shared one entry. Now a pass proposes everything it drained for a
range, writes and transactions in arrival order, as one entry. The
replicated `WriteOp` gained a `txn` variant; `Command.txn`, the old
one-transaction entry, is no longer written but is still applied, so
existing logs stay readable. The database applies an entry in one storage
commit (`Db::apply_batch_from_at`); each transaction opens a savepoint in
the write view, and an abort rolls back to it, undoing only its own
writes and its versions. Approved by the owner as T-034.

**Why.** E-0091 found one entry per transfer under load, and guessed
Raft's per-entry work capped the replica near 40 k/s. Batching also
removes a special case: a transaction no longer flushes the writes queued
before it.

**Result.** No throughput change on the benchmark host: W7 on one node
ran 24.2 k/s at 64 clients and 35.7 k/s at 256, against 24.6 k and
37.0 k before (one run each; p99 at 256 went from 14 to 18 ms, within
run-to-run spread so far). So per-entry work was not the ceiling; E-0093
looks for it. The change stays for its simplicity and for up to six times
fewer entries under load.

**Consequences.**
- A storage error or corruption met by any request in an entry fails the
  whole entry's commit, as it already did for plain writes; before, it
  failed only that transaction's entry. Either way the replica stops.
- `max_batch` (1024) now counts transactions too, of up to 256 parts
  each, so one apply can hold the writer lock longer than before. Watch
  the p99 of mixed batches.
- Older binaries cannot read the new entries, so a cluster cannot run
  mixed versions across this change. Online upgrades are still open
  (Q-23).
- The simulator now proposes its transactions in the shared batch; in
  the default run about 1,100 entries mixed transactions with other ops,
  175 of them holding two or three transactions.

## E-0093 · 2026-12-18 · Discovery · Where a commit's time goes

**Context.** E-0091 put 1.6 ms of a 2.8 ms W7 transfer (64 clients, one
node) in hand-offs between threads and tasks, and T-035 set out to cut
them. Temporary timers on every hop, an in-process apply benchmark and a
profile give a different picture.

**Finding.** A transfer's 2.5 ms at 64 clients, as means per request:

```
 client and network, both ways               ~0.35 ms
 server hand-offs                             0.27 ms
   connection reader -> request task          0.03
   request task -> replica thread queue       0.06
   replica thread -> request task (wake-up)   0.16
   request task -> socket write               0.02
 log: wait for the sync already in flight     0.40 ms
 log: its own sync (about 3 KB)               0.75 ms
 log thread -> replica thread (wake-up)       0.05 ms
 durable -> applied                           0.48 ms
 applied -> reply leaves the replica thread   0.20 ms
```

- The hand-offs proper cost about 0.27 ms, most of it waking a request
  task from the replica thread: thread wake-ups in the benchmark's VM.
  There is no CPU throttling (`nr_throttled` 0); the server uses about
  one of its two CPUs, and tokio starts two workers, as it should.
- The rest of E-0091's 1.6 ms was applying. The replica thread applies
  all the entries a pass finds committed, one after another, at about
  13 us per transfer (5 us in-process on the host; the profile is mostly
  engine point reads, which are the two balances and the transfer's
  not-exists check at about 55%, and memtable inserts at about 20%), and
  only then sent any reply. A request waited for every entry of its pass.

**Change.** Each entry's results now go to their requests as soon as that
entry is applied. W7 at 64 clients went from 24.8 k/s to 26.5 k/s (seven
alternating runs each; p50 2.45 to 2.26 ms); at 256 clients it stays at
about 36 k/s, where the log sync is the limit.

**Dead ends.**
- Two overlapping log syncs, through a second sync thread. Two syncs on
  one file overlap on this disk in a plain loop (2,400/s against 1,600/s),
  but not with the server's writes: W7 ran 24.2 k/s against 25.6 k/s at
  64 clients, and level at 256. Done safely, it would also need a file
  handle per sync thread, since Linux reports a writeback error to only
  one `fdatasync` per open file description.
- Keeping commit-index-only hard-state changes out of the log, which
  writes them on their own: no difference (24.7 k/s against 23.3 k/s,
  within noise).
- Preallocated log segments: fdatasync p50 0.54 ms against 0.57-0.62 ms
  in a probe. Too small to matter.

**What is left.** The commit path is now the log (1.2 ms, T-005 and the
disk) and applying (0.48 ms: faster point reads, T-038, or applying off
the replica thread, which is replication logic and needs approval). The
hand-offs, at 0.27 ms, come after those.

## E-0094 · 2026-12-18 · Decision · The log may have a volume of its own

**Context.** W2's log fsyncs take 1.4-3.2 ms against W7's 0.7 ms, because
flushes and compactions write to the same disk (E-0091). T-005 asked for
priority for log syncs over background I/O.

**Finding.** On the benchmark host, priority set from user space does not
help. A probe ran a log loop (3 KB append and fdatasync) next to 50 MB/s
of other writes, buffered, synced in 256 KB or 64 KB chunks, or held back
while a log sync was in flight. The log's p50 stayed within noise of the
ungated runs, and holding back starved the other writes to 10-35 MB/s,
below what W2 needs. The contention is in the device's queue and its
cache flushes, which a process cannot reorder, and the host's own load
moved the probe's baseline from 0.6 to 3 ms between runs.

**Decision.** A new, optional setting, `--log-dir` (`Config::log_dir`),
puts the Raft log's segments in a directory of their own; by default they
stay in the data directory. On a separate volume (in Kubernetes, a second
volume claim) the state machine's background writes no longer touch the
log's disk. This is the one setting R-K8S-4 allows only with a reason:
the log's fsync latency is the commit latency, and nothing inside the
process can isolate it from the engine's writes on a shared disk. The
owner asked for it with T-005. Nothing else changes: the files are the
same. Two directories can be mismatched in ways one cannot: a node
refuses to start with log segments left in its data directory (the
setting added to an existing node), or with state in one directory and
no log in the other (a lost, empty or wrong volume), since it would
forget its votes or acknowledged writes. Nothing yet binds a log to the
data of the same node (a log from another node would pass): that needs
a marker in both, an on-disk format change, so it waits (T-005). The
simulators run half their seeds with the log on a disk of its own, which
a crash takes together with the state's or alone, and check that each
kind of file stays on its disk.

**Not measured.** The benchmark host has one disk, so the gain cannot be
shown here; on a real second volume it should bring W2's fsyncs back to
W7's. To check on hardware with two volumes (T-005).


## E-0095 · 2026-12-18 · Discovery · The replica thread is the ceiling with requests in flight

**Context.** With 16 requests in flight per client (64 clients, one
node, 2 CPUs), W7 levelled off at about 44k transfers/s and W2 at about
68k inserts/s, with both CPUs far from busy. The question was whether
the server could use more CPUs without more connections.

**Measured.** Per-thread CPU time during the run: the replica thread at
87-91% of a core, on 2 CPUs and on 4 alike; the tokio workers together
at 31-35%; the log writer and the storage threads under 10%. A
`perf` profile of the replica thread (cpu-clock, DWARF call graphs; the
VM has no cycle counter) splits it: applying entries 71% (engine point
reads 23%, memtable inserts 8%, decoding our own entries 9%, reply
encoding 5%), encoding proposals 23%, and allocation and freeing about
a quarter of everything, spread across both. One thread does all of a
node's proposing and applying, so more CPUs cannot help it.

**Change.** Each write or transaction is encoded for the log on the
tokio task that received it (`Prepared`). The replica thread joins the
encodings into the entry by writing the two length-delimited field
headers itself, so the entry is byte for byte what prost would have
written: the log format does not change. The leader keeps the ops it
proposed with the pending proposal and applies them as they are; only
followers, and a leader replaying its log, decode. Debug builds decode
the leader's entry anyway and assert it equals the ops applied, which
the simulator checks on every write (a mutation that dropped the origin
from the encoding failed the first seed).

**Result.** W7 at 64 clients x16: 44.2k to 55.7k ops/s, p50 23 to 19
ms (two alternating runs each). W2 x16 unchanged at about 69k, where
the engine's insert path, not encoding, dominates.

## E-0096 · 2026-12-18 · Experiment · Replica threads per group of ranges

**Question.** Can a node use more cores without more connections by
driving its ranges from several replica threads (T-040)?

**Built** on the branch `exp/range-threads`, not merged. Range `r` is
driven by thread `r % N`, each with its own input queue. Each range sits
behind a lock; a freeze locks every range, so that none applies while the
memtable freezes and the applied indexes it records hold. Only one thread
maintains (freezes), every 5 ms. One discovery made the rest possible:
`Lsm::write` held the engine's write lock for the whole write, reads and
checks included, so threads applying different ranges would have queued
on it. The experiment builds each write outside the lock and takes it
only to commit, which is safe because ranges write disjoint keys and a
range's own writes are serialized by its `Db`.

**Measured.** One node, W2 over 12 keyspaces in 6 ranges, 64 clients
with 16 requests in flight, two runs per cell:

| node CPUs | 1 range (main) | 6 ranges, 1 thread | 2 threads | 4 threads |
|---|---|---|---|---|
| 2 | 64.6 k | 58.2 k | 59.5 k | - |
| 4 | 65.0 k | 59.8 k | 69.7 k | 72.7 k |

On 2 CPUs the node is already CPU-bound (about 1.85 cores busy: storage
background work 0.7, the replica thread 0.6, the network 0.45, the log
0.1), so more threads cannot help. On 4 CPUs one replica thread is only
55% busy yet caps the node at about 60k: it serves the ranges one after
another in each pass. Four threads raise that by 22%, to 12% above one
range, and then use 0.2 core each; the node uses 2.5 of its 4 cores, the
storage threads 0.83 of them. Six ranges cost about 10% against one
range on a single thread.

**Conclusion.** The approach works, but it pays only with more cores per
node than the benchmark gives (2), and only for loads spread over ranges
(W7's transfers cannot be). Before it, the cheaper wins are the apply
cost (T-038), which bounds one range, and the storage engine's
background work (T-013), the largest user of CPU once replica threads
are free. A version for merging would need the simulator to run ranges
concurrently, the narrowed engine lock made a stated invariant, and
per-thread pacing debt.

## E-0097 · 2026-12-18 · Discovery · Apply's lookups cost memory latency, and W7 is bound by the log again

**Context.** T-038: cut what applying costs the replica thread, which
bounded W7 with requests in flight (E-0095). The profile put the largest
share in run lookups: a binary search inside a 4 KiB block, 11% of the
thread, then memtable B-tree lookups.

**Tried.** An in-memory hash table per cached block, keyed by the hash
each point read already computes for the bloom filter, so a lookup goes
straight to its entry. Nothing on disk changed. In the profile, run
lookups fell from 17% to 7.6% of the thread. Over three alternating runs
per build, though, the replica thread's CPU did not move (69-74% at
about 60k transfers/s, as before). The search was where the first cache
misses on a cold block landed; without it, the same misses land on the
key and value read next. The cost is memory latency, not instructions,
and an index that moves it does not remove it. Discarded. The same
reasoning applies to a hash index beside the memtable's B-tree: it would
save comparisons but not the misses on the record itself.

**Measured instead.** Where a W7 write spends its 16 ms at 16 in flight
(temporary timestamps, removed): 2.4 ms in the replica thread's input
queue, 6-9 ms from proposal until its log write is durable, and about
3.5 ms from durable to applied. Log syncs average 2.7 ms and carry about
33 KB (230 writes); the log is syncing 70% of the time. Proposal to
durable takes about 2.6 sync periods where 1.5 would be expected, which
points to a long tail in the host's fsync latency. The node uses about
1.6 of its 2 CPUs, and the replica thread 70-81%. Neither pacing (off:
no change) nor the load generator (67% of its 4 CPUs) is the limit.

**Conclusion.** On this host W7's ceiling with requests in flight is set
by the log's sync latency and its variance, and by the replica thread
spending a sync's worth of applies before it proposes again (the 3.5 ms
from durable to applied, and the input-queue wait). Cheaper lookups
alone will not raise it. What would: fewer memory accesses per write
(fewer runs per lookup, records that stay hot in the memtable), applying
off the proposing thread (T-039), and the log on its own volume (T-005).

## E-0098 · 2026-12-18 · Decision · A node must scale with its cores

**Context.** The architecture scales out with nodes (R-PERF-2), but a
node today runs one replica thread that proposes and applies for every
range, so it uses about 1.6 cores however many it has. The owner set
the goal that a node take good advantage of 4, 8 and up to 64 cores,
with as little shared between its threads as possible.

**Decision.** A new requirement, R-PERF-4, proposed: a node's throughput
on a load spread over its ranges grows roughly linearly from 2 to 64
cores, more cores never make it worse, and the request path has no lock,
queue or structure every write passes through unless a benchmark shows
it free at the core counts measured. The slope and reference workloads
are to be set. The approach stays open: replica threads per group of
ranges (tried in E-0096) is the default candidate, alongside
thread-per-core with nothing shared (R-EXEC-1), a pipeline across
threads, parallel execution within a range, and splitting ranges by key
(T-040).

## E-0099 · 2026-12-18 · Discovery · Postgres's checkpoints cost it little here

**Question.** A 20 s run ended before Postgres's first checkpoint, so it
never paid for writing its table pages, while Zeta flushes and compacts
every few seconds (E-0091, T-036). Was the comparison flattering
Postgres?

**What we did.** The stage-2 benchmark now runs Postgres with Zeta's
recovery bound: a checkpoint about every 64 MiB of WAL (`max_wal_size`
128 MB, completion target 0.9), 15-20 per run by its own counters.
`PG_DEFAULTS=1` restores its defaults.

**Finding.** Postgres's numbers did not change beyond noise (W2 at 1 in
flight: 25.8 k/s with checkpoints against 24.2 k/s without). Its tables
fit in shared buffers, so a checkpoint writes each dirty page once, spread
over the interval; the write volume that slows Zeta's log fsyncs comes
from flushing and then compacting every record, which Postgres does not
do. So the gap at 1 in flight is Zeta's own write amplification and
commit path, not a benchmark artefact; T-037 and T-005 are the levers.
Larger-than-memory tables would change this for Postgres too (T-004).

## E-0100 · 2026-12-18 · Discovery · Inline key heads in the memtable

**Context.** Key comparisons in the memtable's `BTreeMap<Bytes, _>` were
about 15% of the replica thread (E-0095): each was a call to `memcmp`
through a pointer to the key's bytes, a likely cache miss per tree level.

**Change.** Each key in the tree carries its first 16 bytes inline as a
big-endian `u128`, zero-padded. Two keys compare by that integer first
and by their full bytes only when it is equal. This is the bytes' own
order: heads that differ differ at a byte both keys have, or where one
key has ended and the other has a non-zero byte after an equal prefix; a
key ending where the other has a zero byte gives equal heads and falls
back to the full comparison. Lookups and ranges borrow the probe key as
a trait object, so they copy nothing. Zeta's keys start with a keyspace
prefix and then the tuple-encoded primary key, so 16 bytes reach well
into the distinguishing part.

**Measured.** Five interleaved rounds per build, one node, 64 clients
with 16 requests in flight each, 15 s: W7 from 58.7 k/s to 64.7 k/s
(median; the new build won all five pairs), p99 unchanged at 40.5 ms; W2
from 71.6 k/s to 73.7 k/s (won four of five), p99 within run-to-run
noise (36.9 against 40.3 ms, ranges 34-46 ms for both). A test checks
the order against plain byte order on keys built to probe the edge
cases, and catches a little-endian head.

**Not done.** An adaptive radix tree or a skiplist (T-041); the B-tree
with inline heads was the smallest change that removed the pointer
chases on the common path.

## E-0101 · 2026-12-18 · Discovery · Where W2's disk writes go

**Question.** T-037's first step: how many bytes do the log, flushes and
compaction each write per W2 insert, and does compaction dominate as the
data grows past memory?

**Method.** Counters in the engine (branch `exp/write-bytes`, not for
merging) for the key and value bytes applied to the memtable ("user
bytes"), bytes flushed and bytes written and read by compaction; each
thread's `wchar` and `write_bytes` from `/proc` for the log and storage
threads. One node, 2 CPUs, 2 GB, 64 clients, 200 k records loaded.

```
                          W2, 1 in flight   W2, 16 in flight  W2, 16 in flight
                          20 s              20 s              120 s
 user bytes applied       0.95 GB           2.46 GB           9.25 GB
 data on disk at the end  1.0 GB            2.8 GB            9.3 GB
 log, content             0.94x             0.95x             0.94x
 log, on disk             2.69x             1.27x             1.19x
 flushes                  0.99x             1.01x             1.01x
 compaction, written      2.02x             2.32x             4.00x
 all disk writes          5.7x              4.7x              6.2x
 throughput               21.9 k/s          72.4 k/s          58.6 k/s
 p99.9                    18 ms             260 ms            355 ms
```

(Multiples of the user bytes. An insert applies about 4.4 keys, the
record, two index entries and the session's remembered reply, about
1.23 KB in all.)

**Findings.**
- **Compaction dominates and grows with the data**: 2x the user bytes at
  1 GB, 4x at 9 GB, 64% of all disk writes in the long run, with
  throughput down 19% and the tail up from the 20 s run. Leveled
  compaction rewrites every 1 KiB value at each level it passes, while
  keys are a fifth of the bytes. This is the case T-037 named for blob
  files written at flush: values would be written twice (log, blob) and
  compaction would move only keys and pointers. Expected, before GC:
  about 1.2 + 1.0 + 0.2 x 4 = 3x instead of 6x **[analysis]**; W2 inserts
  overwrite nothing, so it creates no garbage to collect.
- **Small log syncs rewrite pages.** At 1 in flight the log wrote 2.7
  times its content to disk: each fdatasync of a few KB writes whole 4
  KiB pages, the last one again at the next sync, plus file-system
  metadata. Preallocating segments and writing whole pages (or O_DIRECT,
  R-EXEC-3) would cut that (T-042).

## E-0102 · 2026-12-18 · Decision · Large values go to blob files

**Context.** Compaction wrote 2-4x the user bytes of W2 and grew with the
data, 64% of all disk writes in a two-minute run (E-0101): leveled
compaction rewrites each 1 KiB value at every level, while keys are a
fifth of the bytes. T-037 asked for value separation, and the
research (research/wisckey-and-value-separation.md,
research/titan-terarkdb.md) pointed at RocksDB's BlobDB design rather
than WiscKey's single value log or the Raft log as the value log.

**Decision** [PROPOSED]. Values of 512 bytes or more are written once to
a blob file when their memtable is flushed, one file per flush, in key
order; the run holds a 24-byte pointer (file, offset, length, CRC32C).
Compaction copies pointers. Each run records the bytes it points to in
each blob file; the manifest (format 3) lists those references and the
blob files, and a file nothing points to is removed once the manifest
that drops it is durable. Garbage is collected by compaction: a
compaction whose inputs point into a file at least half garbage copies
those values into its own blob file, up to one output file's worth; when
nothing is due, a run pointing into such a file is rewritten in place,
which reaches runs that only ever move down by trivial moves. The
threshold is a constant (R-K8S-4). The on-disk format change was
approved by the human; it was merged during the night under the human's
blanket approval for that night, and is open to revisiting.

**Rejected.** The Raft log as the value log: it would tie log retention,
snapshots and the log shared by ranges to garbage collection
(E-0101's analysis). Separating at compaction instead of flush: the
flush write is the cheap one; values would still be copied at the first
compaction. A setting for the threshold (R-K8S-4).

**Discoveries on the way.**
- Garbage behind runs that move down by trivial moves is never collected
  by ordinary compactions; a test with small levels found it (the
  garbage-driven rewrite fixes it).
- Caching each blob value on its own made reads much slower: W4 (an
  index scan of 100 records) -38%, W5 -25%, because every cold value was
  its own disk read. Caching 32 KiB regions of blob files, with a
  scanning cursor keeping its last region, took most of it back.
- A region's length must come from the file when the region is read: a
  flush cuts its run before finishing the blob file, so a length taken
  then was short, and a short region cached through it crashed later
  readers (a regression test reproduces it).
- The block cache hashed its two-integer keys with SipHash; a multiply
  and rotate is enough for keys the engine chooses (T-003).

**Measured.** One node, 2 CPUs, 64 clients, against main with the same
cache hash, 5 interleaved runs each unless stated:

```
                         main      blob files   change    storage writes per op
 W2, 16 in flight, 30 s  67.8 k    73.6 k       +8.5%     -41%
 W2, 16 in flight, 90 s  54.3 k    69.8 k       +29%      -44%    (3 runs)
 W3, 1 in flight         16.4 k    16.4 k       even      -35%    (3 runs)
 W1, 1 in flight         141 k     138 k        -2%
 W4, 1 in flight         7.2 k     6.5 k        -10%
 W5, 1 in flight         39.2 k    36.8 k       -6%
```

In the 90 s runs p99 fell from 54-110 ms to 43-47 ms and p99.9 from
136-616 ms to 126-279 ms: main slows as its data grows and compaction
copies more values, which is the case separation is for.

Disk space under W3's overwrites is about 30% higher, the garbage not
yet collected. Garbage collection itself costs W3 nothing measurable.

**Trade-off.** Writes and I/O gain, and the gain grows with the data,
as compaction's share does; reads near the threshold pay a second
lookup and a second memory location per value. T-043 lists ways to cut
the read cost and what is still to measure.

## E-0103 · 2026-12-18 · Decision · Replica threads, one per core, for groups of ranges

**Context.** A node ran one replica thread, whatever its cores, so it
used about 1.6 of them (E-0095, E-0096). R-PERF-4 asks for a node that
scales with its cores; E-0096's experiment showed replica threads per
group of ranges pay once a node has more than 2 CPUs.

**Decision.** A node runs one replica thread per core
(`available_parallelism`, which follows a container's CPU quota), no
more than it has ranges; range `r` is driven by thread `r mod n`. This
is the experiment of E-0096 made a stated design:
- `Lsm::write_disjoint` builds a write outside the engine's write lock
  and takes the lock only to commit; ranges sharing the engine use it,
  as their keys are disjoint and each range is applied by one thread. It
  asserts, in release builds too, that no freeze ran meanwhile.
- Thread 0 alone maintains the store, every 5 ms or when the memtable
  is full, with every range locked, so the applied indexes a freeze
  records are exact. With one thread it maintains on every pass, as
  before.
- Each thread publishes its ranges' quorum debt in a slot of its own;
  the pacer takes the worst.
- The count is derived, not a setting (R-K8S-4); tests may fix it, and a
  new end-to-end test checks linearizability with two threads driving
  two ranges each.
It changes how replication is driven, so it is gated; it was merged
under the human's blanket approval for the night and is open to
revisiting.

**Measured.** One node, W2 and W1 over 16 keyspaces in 8 ranges, 64
clients with 16 requests in flight, 3 runs (W2) and 2 runs (W1) per
cell, interleaved:

```
 node CPUs    W2 main   W2 threads   W1 main   W1 threads
 2            68.8 k    71.1 k       163 k     152 k
 4            72.6 k    86.2 k       208 k     189 k
 6            76.2 k    91.0 k       247 k     222 k
```

At 6 CPUs, W1 with 1, 2, 3 and 6 threads: 258, 250, 241 and 226 k; W2:
75, 78, 86 and 90 k. Writes gain with threads; reads lose, because each
strong read asks its range's thread for a permit, and threads that each
serve fewer requests wake more often for fewer of them. Even main uses
only about 3 of 6 cores on W1: the permit is the funnel. E-0104 takes
lease reads off the replica threads, which removes the loss and lets
reads use every core.

## E-0104 · 2026-12-18 · Decision · Strong reads under a lease run on the request's task

**Context.** Every strong read asked its range's replica thread for a
permit and waited for the answer: two thread hops per read, and one
thread per range group handing out every permit. On 6 CPUs W1 used about
3 cores, and more replica threads made reads slower (E-0103).

**Decision** [PROPOSED]. Each replica has a **read gate**, which only its
own thread writes. After each ready pass the thread publishes, for a range
it leads under a lease, when the lease ends on a real-time clock and the
commit index of the lease's term with its applied index; otherwise it
closes the gate. A read on a request task takes a ticket if the lease is
open and the applied index has reached that commit index, runs on a
snapshot, and keeps the result only if the gate still holds the same
ticket afterwards; otherwise it falls back to a permit from the replica
thread, as before. Why this is linearizable:
- A write is acknowledged only after the leader applied it, so every
  write acknowledged before the read began is in any state at least as
  new as the published applied index, once that index has reached the
  commit index of the lease's term, which covers every earlier term.
- The lease ends, in real time, one tick before it does in the
  replica's ticks: the current tick began one period before the next
  tick the driver awaits, and ticks keep that phase however late the
  driver catches up, so the end is fixed in real time.
- A leadership transfer lets its target win at once, so the replica
  closes the gate before anything of the transfer leaves (a test checks
  it, and fails without the close). Closing bumps an epoch, so a reader
  holding a ticket from before a close sees it lost even if the gate
  reopened since.
- The snapshot is taken between two checks of the lease, so the lease
  held when it was taken.
Read leases are consensus logic, which is gated; this was merged under
the human's blanket approval for the night and is open to revisiting.

**Measured.** One node, W1, 64 clients with 16 requests in flight, 2-3
interleaved runs per cell:

```
                        permit from the thread   read gate
 6 CPUs, 8 ranges       218 k                    353 k   (+62%)
 6 CPUs, 1 range        251 k                    354 k   (+41%)
 2 CPUs, 1 range        156 k                    231 k   (+48%)
```

p50 fell from 4-6 ms to about 2.6 ms. On 2 CPUs p99 rose from 12 to 17
ms, the node now serving 48% more requests to the same clients. On 6
CPUs both range counts stop at about 354 k, likely the client's 4 CPUs.

## E-0105 · 2026-12-18 · Discovery · W2's worst latencies are file-system stalls

**Context.** W2 at 16 requests in flight had a p99.9 of 130-450 ms on
one node, where p99 was 40 ms. The suspect was the replica thread
blocking in the engine's `make_room`, waiting for a flush or for L0 to
drain (T-015).

**Measured** (branch `exp/tail`, not for merging): over a 40 s run, the
time of every log fsync, every storage sync (runs, blob files,
manifest), every replica-thread pass and every `make_room` call, in
5-second windows.
- `make_room` never waited: zero calls of 5 ms or more.
- Replica passes stayed under 30 ms (one of 129 ms).
- Log fsyncs took 5-10 ms, except one or two per window of 100-370 ms,
  which match the run's p99.9 (214-229 ms) and maximum (320-388 ms).
- In the same windows the slowest storage sync and the slowest log
  fsync were all but equal: 184 and 185 ms, 300 and 298 ms, 179 and 176
  ms, 155 and 153 ms. Every sync on the file system stalls at once.

**Conclusion.** The tail on this host is the file system (btrfs, under
the benchmark VM) stalling all syncs together, most likely in a
transaction commit, not Zeta's threads queueing on each other. The
replica thread is not where it waits, so moving `make_room` off it
(T-015) would not change this tail. A log on its own file system
(`--log-dir`, E-0094) is the remedy where one is available; here every
volume shares one btrfs. The comparison with Postgres runs on the same
file system, so its numbers carry the same stalls. Worth repeating on
ext4 or XFS on NVMe before acting on the tail (T-046).

## E-0106 · 2026-12-18 · Decision · The server allocates with jemalloc

**Context.** With one range on 6 CPUs, W7 at 32 requests in flight ran at
83k operations a second while the node used 1.7 of its cores: the replica
thread was busy 66% of the time, the network threads 77% between six, the
log's fsyncs 35-45%. Yet replica passes took 87% of the wall clock, often
20-39 ms each. The thread was blocked a third of the time.

**Finding.** Recording the replica thread's context switches showed 72%
of them were waits on glibc's malloc arena lock (`__lll_lock_wait_private`),
15% idle waits for input. Requests are allocated on tokio's threads and
freed on the replica thread (dropping a proposal's operations, joining a
batch); glibc returns a chunk to the arena that allocated it, under that
arena's lock, so the replica thread queues behind the network threads'
own allocations. Replies encoded on the replica thread contend the same
way in reverse. A branch-free binary search in blocks, tried first for
the CPU profile's hottest function, changed nothing (82.8k against 82.1k):
the thread was not short of CPU, it was waiting.

**Measured** (one node, 5 interleaved rounds each; glibc / mimalloc /
jemalloc):

| | glibc | mimalloc | jemalloc |
|---|---|---|---|
| W7, 6 CPUs, 32 in flight | 83.2k | 111.9k | 112.1k |
| W7 p50 | 23.5 ms | 17.4 ms | 17.4 ms |
| W2, 6 CPUs, 16 in flight | 89.3k | 99.5k | 100.1k |
| W1, 6 CPUs, 16 in flight | 355.8k | 365.6k | 370.5k |
| Peak RSS, W1 | 389 MB | 398 MB | 429 MB |
| Peak RSS, W2 | 360 MB | 386 MB | 352 MB |

On 2-CPU nodes (the comparison with Postgres), W7 at 16 in flight went
from 68.0k to 87.5k (mimalloc 89.3k), p50 from 14.7 to 10.7 ms. Peak RSS
rose from about 590 to 870 MB and p99.9 from about 60 to 300 ms with
either allocator. Both follow from the extra load, not the allocator:
the block cache (1 GiB, not yet full in a short run) keeps more of what
a faster run writes, and with sync timers on, a jemalloc run's p99.9
(178 ms) and maximum (319 ms) matched a 300 ms log fsync and a 171 ms
engine sync, the file-system stalls of E-0105, while replica passes
stayed under 33 ms. The log's fsync chain is then 84% busy: on 2 CPUs
it is the next ceiling. With one request in flight per client, where
each commit waits for its own fsync, W7 went from 29.1k to 32.0k and W2
was even (15.3k against 14.6k over ten rounds each, both spread over
12.5-21.2k by the disk).

**Decision.** The server binary sets jemalloc (`tikv-jemallocator`, the
crate TiKV maintains and ships with) as its global allocator. Only the
binary: the libraries, tests and simulator keep the system allocator,
and nothing in the core crates changes. jemalloc and mimalloc were even
on writes; jemalloc read slightly faster, and has years of use under a
Raft database with this allocation pattern. A new dependency is
human-gated: approved under the night's blanket approval, to be
revisited (mimalloc is the alternative, at equal speed and lower peak
memory on reads).

**Not done.** R-EXEC-2 (no allocation on hot paths) is the real remedy;
moving requests between threads without freeing them on the other side
would remove the contention under any allocator.

## E-0107 · 2026-12-18 · Discovery · The linearizability checker pruned by part of a state

**Context.** A review of the simulated gate reads (E-0104) found that the
simulator opened the gate, read and confirmed at one instant, so the
check after the read never saw time pass. Confirming most gate reads
1-29 ms later, as a scheduler might, made seed 29 fail linearizability
at 4 times scale: a read of a key returned a state that no order of the
acknowledged writes seemed to explain.

**Finding.** Tracing every node's copy showed nothing wrong with the
data: a delete, acknowledged in between, removed the key on all three
nodes, and a later write recreated it. An order that explains the read
existed. The checker missed it because it memoizes the states it has
ruled out by a key built from only part of each record's content, so it
took a viable state for a ruled-out one that differed in the rest. The
bug can only report false violations, never accept a bad history: a
memoized state is one already shown to fail.

**Change.** A state's key covers all of each record's content, and the
simulator confirms most gate reads on a later step, with refusals sent to
the replica thread as the server does. Over 16 seeds about 9,000 reads
are served through the gate and some 60 are refused after the read; seed
29 and the rest pass at 4 times scale.

## E-0108 · 2026-12-18 · Decision · Kubernetes, first slice: an admin endpoint and members from the StatefulSet

**Context.** Stage 5 begins at the owner's request: Zeta should deploy to
Kubernetes as one StatefulSet with no configuration beyond its storage
(R-K8S-1..5). Membership changes do not exist yet: the voters of every
range are the `--peers` a node is started with.

**Decision.**
- **Members.** A StatefulSet already names its pods `<set>-0` to
  `<set>-<size - 1>` and gives each a stable DNS name under a headless
  Service, so every member derives the same voters from the set's name
  and size alone (R-K8S-6). There is no discovery protocol to race: a
  member that sees only part of DNS still knows the whole voter set and
  needs a majority of it, so no second cluster can form. A pod beyond
  the size is refused, and the chart refuses to change the size or the
  range count of a running cluster, because changing a node's voters
  without a joint configuration could elect two leaders in one term.
  Pods start in parallel and the headless Service publishes them before
  they are ready, since no member can be ready before a majority runs.
- **Readiness** (R-K8S-5): every range's leader is known, and the node
  has caught up once since it started. It then stays ready under load,
  because an unready node only moves its traffic onto the others.
  Liveness answers whenever the process serves HTTP. "Caught up" was
  first "applied what this node knows to be committed", which the
  review showed to be wrong: a raft-rs follower only learns commit
  indexes up to what it holds, so a restarted node far behind looked
  caught up, and a rolling update would restart the next node while the
  quorum depended on the lagging one. A follower's strong reads are
  refused rather than forwarded, so no ReadIndex barrier was at hand.
  Readiness now compares the applied index with the commit index the
  leader's appends carry, or a snapshot's index, which is committed too,
  and waits until the node has heard from its leader for the longest
  election timeout, within which a leader that finds it behind sends an
  append or a snapshot. The test of a node that joins behind failed one
  run in five until snapshots counted: a leader that has compacted its
  log sends a snapshot, and heartbeats alone carried no commit index
  beyond what the node held.
- **The admin endpoint** (R-WIRE-3) answers probes, Prometheus scrapes
  (R-OBS-1) and a plain-text status page (R-OBS-3) on its own port. It
  is a small hand-written HTTP/1.1 server that answers one `GET` per
  connection, bounded in connections, size and time. That is all probes
  and Prometheus need. When the gRPC gateway (R-WIRE-5) brings hyper in,
  the endpoint should move onto it, still on its own port, so probes and
  metrics answer even when the client port is saturated.
- **Metrics.** A latency histogram per operation and errors by operation
  and code, recorded with relaxed atomic adds into per-thread shards
  (no allocation, R-EXEC-2), plus each range's term, commit, applied and
  last index, the admission queue and the storage debt.

**Configuration knobs** (R-K8S-4): `--admin` (default: the client port
plus 1000, or `off`), which tests and single-host clusters need to move
it; and `--peer-service`, `--cluster-size` and `--pod-name`, which only
the chart sets. An operator's only required setting stays the storage
class and size. The owner chose this stage and approved its gated
changes; like every decision here, open to revisiting.

**Found in review:** the size guard lives in the chart, which `helm
template` (as Argo CD renders) skips, and a reinstall over kept volumes
bypasses. A node took its voters from its arguments on every start, so a
changed size would have changed voters without a joint configuration.
E-0110 fixes the cause: the configuration is now data in the log.

**Not done.** Zone detection (R-K8S-3): the chart spreads pods over
zones, but nodes do not yet learn their zone, which nothing reads until
placement and `zone evacuate` exist. Structured logs (R-OBS-2), metrics
for queue depths per replica thread, the background-work budget and
CDC. Changing the cluster's size needs membership changes.

## E-0109 · 2026-12-18 · Process · New crates no longer need approval

**Context.** Every new crate needed the owner's approval. The owner
judged that rule too costly: it pushes agents to write code a
well-maintained crate already provides.

**Decision.** A new crate needs no approval. Agents stay conscious of how
many crates Zeta pulls in: prefer one already in the tree, do not add a
crate for a few lines, and say in the commit message why a new one came
in. Core crates still take only what runs under the simulator
(R-EXEC-3).

## E-0110 · 2026-12-18 · Decision · The Raft configuration is data in the log

**Context.** Every node handed raft-rs its voters from its arguments
(`--peers`, or the StatefulSet's size) on every start, and the log
recorded none. Restarting nodes with another set would change who votes
without a joint configuration: during a rolling restart from 3 to 5
voters, {1, 2} and {3, 4, 5} would each be a majority of the
configuration its members hold, and two leaders could be elected in one
term. Raft's design is the opposite: the configuration is set once, when
the cluster is created, and then changes only through the log.

**Decision** (approved by the owner; on-disk format and replication,
open to revisiting):
- A new log record, CONF, holds a group's configuration as raft-rs's
  `ConfState`. It is written when the group is created, restated at the
  start of every segment like the hard state, and the latest one holds
  on replay (R-REPL-3).
- A node gives its voters to a group only when its log has no
  configuration yet; afterwards the log's holds and the arguments only
  say how to reach peers. A node whose arguments disagree says so, and
  one that has no address for a recorded voter says so.
- A snapshot's configuration replaces the group's when it is installed,
  as raft-rs's own restore does, so the record stays right once
  configuration changes exist.
- A log from before CONF records adopts, once, the voters it is next
  opened with (R-STOR-2). An older build cannot read a log with CONF
  records: downgrades are not supported across this change.

**What it does not do yet.** Nothing proposes a configuration change:
that is T-051. A new node with empty data still bootstraps from its
arguments: one beyond a cluster's original size records a configuration
of its own, but with an empty log it never wins a vote, so it only sits
unready. Joining as a learner (T-051) replaces that.

## E-0111 · 2026-12-18 · Discovery · A rescheduled pod was unreachable for minutes

**Context.** The first run of the chart on a Kubernetes cluster (OrbStack,
one node) deleted the leader's pod under load. The client saw no errors
and the ledger balanced, but the pod, recreated under the same name with
a new address within seconds, never became ready: it knew the new term
and no leader.

**Finding.** The new leader was stuck in `SYN_SENT` to the old pod's
address. When its connection broke, it reconnected at once, DNS still
returned the old address, and a connect to an address nobody holds any
more waits for the kernel's retries, about two minutes, before a new
attempt resolves the name again. The forwarder had a 1 s connect timeout;
Raft's peer connections had none. A related gap: a peer that vanishes
without closing its connection (power loss, a partition) keeps taking
writes until the socket buffer fills, which with heartbeats alone takes
many minutes.

**Change.** Every connection to a peer gives up dialing after 1 s, so
each retry resolves the name again and finds a moved pod once DNS has
its new address. On Linux, data a peer leaves unacknowledged for 5 s
drops the connection (`TCP_USER_TIMEOUT`), so a vanished peer is redialed
within seconds. `socket2`, already in the tree through tokio, sets it.

## E-0112 · 2026-12-18 · Discovery · A rolling restart stalled every write for 6 s

**Context.** On OrbStack, a rolling restart of three pods under W7 lost
no write and kept the ledger balanced, but stalled every client for
5.9-7.4 s, always while the last pod (the leader) stopped. R-HA-4 allows
no more than one in-flight retry.

**Finding.** Client logs showed every node answering "not leader, leader
unknown" for those seconds: the leader had handed off, and the election
that followed could not finish. Each node sends to a peer on a
connection of its own and never reads from it. When a pod restarted,
the old process closed its end, which a follower's connection to it
never noticed: it had nothing to send to a fellow follower until that
fellow campaigned. Then its vote went down the old connection, toward
an address nobody holds any more, and was lost until E-0111's 5 s
timeout dropped the connection.

**Change.** The sending side also reads, which returns only when the
peer closed the connection or it broke, and redials at once. The stall
fell from 5.9 s to 141-249 ms in two runs, the same as a node that was
not the leader restarting. Raft itself is unchanged.

## E-0113 · 2026-12-18 · Decision · Membership changes, and replicas that lost their data

**Context.** A cluster's voters were fixed when it was created (E-0108,
E-0110), so it could neither grow nor replace a node. Worse, a pod that
came back with an empty volume rejoined as the same voter: having
forgotten whom it voted for, it could elect a second leader in a term,
and having forgotten its log, its acknowledgements could let a committed
write be lost once the one other copy's node failed. The owner approved
the replication change (T-051).

**Decision.**
- Members change one at a time through raft-rs's configuration changes:
  add a learner, make a learner a voter, remove a member. Each moves at
  most one voter, so no joint configuration is needed; replacing a lost
  node with a new one is add, promote, remove. Joint consensus would only
  help when the replaced node is still alive (moving a replica), which
  nothing does yet.
- A replica whose data was lost comes back with a new identity, never its
  old one, joins as a learner and is promoted once it holds the leader's
  log; the old identity is then removed. This is etcd's answer (a new
  member id) rather than a rule that an empty replica must not vote:
  Raft counts acknowledgements as well as votes, and an empty replica
  would have to refuse both until it was demoted, which the leader can
  only do through the log it would have to refuse.
- A group created with voters starts after an empty snapshot at index 1,
  term 1, as TiKV starts its regions after index 5: a joining replica,
  with no configuration of its own, must catch up from a snapshot, which
  carries the configuration. From the first entries alone it would never
  learn the voters the group was created with, which are in no entry.
- The recorded configuration names the change it results from (a new
  CONF_AT record), and a snapshot whose configuration is newer than its
  index says so, so that replay after a restart, which starts at the
  state machine's applied index, skips changes already reflected. A
  leader sends that index only when it differs, so older followers,
  which accept only the plain snapshot marker, still take most snapshots
  during a rolling upgrade.

**Discovery.** raft-rs enters a joint configuration for a change whose
transition is anything but `Auto`, even a single change, and an
`Explicit` one is never left automatically. Every later change is then
replaced by an empty entry, without an error. The simulator found it.

**Verification.** The replica simulator now loses a node's disks (on odd
seeds): the node comes back empty under a new identity, and the harness
reconciles the group as the server will. 15 wipes and 45 changes in 16
seeds, all linearizable; 128 seeds pass at 8 times scale. With the
wiped node rejoining under its old identity instead, the simulator fails
at once.

## E-0114 · 2026-12-18 · Decision · How a node finds out whether to found the cluster or join it

**Context.** E-0113 gave each range one-at-a-time membership changes and
said a replica that lost its data must come back under a new identity.
The server still had to decide, at start-up, which identity to take, and
someone had to drive the changes. A node with an empty volume cannot tell
from its own data whether it is starting a new cluster or replacing a
member of one that lost a disk, and the two need opposite answers.

**Decision.**
- A replica id is the node's slot (its place among the peers, by which
  they reach it) in the low 16 bits and an incarnation above them: 0 for
  founders, a random 32-bit value for a node that joins. Connections and
  addresses stay keyed by slot, so nothing about addressing changed. The
  id is recorded in a `NODE` file in the data directory; data from before
  it, with log segments but no file, keeps id = slot.
- A node with empty data asks every peer, on a short connection of its
  own, whether it belongs to a cluster that has formed. "Formed" means
  range 0 moved past term 1, the term it was created in: with pre-vote,
  that takes a quorum of founders running Raft, and from then on some
  replica may have voted, so an empty node must not found again under
  its old id. A node takes it from its data at start (a restarted node
  must never answer "founding" before its replica threads have published
  their state) and latches it. Any "formed" answer makes the asker join. It founds only
  when **every** peer answers "empty" or "founding": with a majority rule,
  two nodes that both lost their data while the third was down would
  found a fresh cluster over the old one and lose its writes. Waiting for
  every peer costs nothing at creation, since the chart starts pods in
  parallel, and keeps R-K8S-2's "no second cluster" without an operator.
- The joining node announces itself (id and address) once a second until
  it is the only voter of its slot everywhere. Leaders do the rest, one
  change per range per tick, from a pure function of the configuration,
  the announcements and the learner's progress. A voter is never removed
  before its successor votes. The joiner is not ready until then, because
  the replica it replaces still counts towards each quorum and a rolling
  update that moved on would stall a range.
- The announcement carries the joiner's address so that a cluster can
  grow without the existing nodes restarting first. In Kubernetes,
  raising the size changes every pod's arguments, the StatefulSet rolls
  the pods one by one, and it waits for each to be ready; the new pod
  could not become ready before the others knew its address, so the
  rollout and the join would wait on each other.

**Review (same day).** A fresh review found four safety and liveness
bugs, all fixed before commit: "formed" looked only at range 0, though a
vote in another range comes first (now any range's term); removal
trusted announcements, so a leader holding a stale one could remove the
live successor (now removal depends only on the leader hearing from the
members); a size changed before the cluster formed left the extra node
founding a cluster with different voters (probe replies now carry the
founding slots); and a learned address was lost when a peer restarted
with its old arguments (joined nodes now keep announcing, every ten
seconds). The planner moved into `zeta-replica` so the simulator runs it,
with leaders planning from different, lagging views of the
announcements: 138 lost disks and 418 changes in 128 seeds, all
linearizable. Peers on an older build drop probes, so during an upgrade
a node with empty data waits until every peer runs the new build.

**Rejected.** Learning the cluster state from DNS alone, or an operator:
neither tells an empty volume whether data existed. A random incarnation
on every empty start, without asking: it would make the very first start
of a cluster look like three joiners with nobody to join.

**Limits.** If every node that knew the cluster had formed loses its
data at once, the survivors refound it empty; that is more than a
quorum lost, which R-HA-1 does not cover. Shrinking stays unsupported.

**Verification.** End-to-end: a node whose data directory is deleted
rejoins as a new replica, is ready only after the old one is removed,
keeps its identity across a restart, and the cluster then survives
losing another node; a fourth node joins a three-node cluster that never
heard of it, and the cluster then survives losing one of the first three.
Unit tests cover the change planner and the start-up decision. The e2e
test cannot isolate the readiness gate from the settle time: with the gate
removed it still passes, because replacing the replica takes less time
than two election timeouts.

## E-0115 · 2026-12-18 · Reversal · Benchmarks leave the full tier

**Context.** The full tier ran the functional tests and then the
benchmark comparison against Postgres, Redis, SQLite and TiKV, so every
session's closing check spent most of its time on benchmarks, whatever
the session changed. The owner asked to separate functional from
non-functional checks and to choose which benchmarks are worth running.

**Decision.** quick and full are functional only. A new perf tier holds
the benchmarks, comparisons and failover-under-load runs; it runs only
for a change that may affect performance, and then only the benchmarks
that change may affect. Each benchmark stays a script of its own, and
`scripts/test-perf.sh` lists them and runs the standard comparison.
SPEC §10.1 changed with the owner's approval. The quick tier never ran
the short benchmarks §10.1 listed for it; the table now says what it runs.

## E-0116 · 2026-12-18 · Decision · A zero-filled runway ahead of the log

**Context.** At 64 requests in flight Zeta's log fsyncs took 2.6-3.1 ms
against Postgres's 1.0 ms with the same batching (about 33 requests per
fsync), which kept its light-load commit latency behind (T-053). Each of
our fsyncs landed past the file's end, so it also committed a new file
size. On ext4 a synced 16 KiB append took 1.8-5.7 ms against 0.7-1.4 ms
into zero-filled space; on btrfs 1.7-2.7 ms against 0.7-0.96 ms.
`fallocate` helped on btrfs but not on ext4, which marks the space
unwritten and still commits metadata on the first write. Postgres
zero-fills its WAL segments for the same reason.

**Decision.** A job that comes within half of `RUNWAY` (1 MiB) of the
zeroed end writes a further `RUNWAY` of zeros after its records, in the
same write and fsync. Replay treats an all-zero tail as the end of a
segment: no record starts with zeros, as its length is never 0. The
zeros cost one extra sequential write per MiB of log.

**Format.** Closed segments now end in zeros, which builds before this
one reject as corruption, so a node cannot go back to an older build.
The owner approved this on-disk change.

**Found on the way.** The log's crash test failed with the runway, at
seed 257, because the extra write moved an injected I/O failure. The
cause was older: replay lost a log cut-back below the compaction point
it infers when a group's first segments have been deleted (fixed with
its own regression test, d9e6e41).

**Not yet measured** end to end: benchmarking is paused to spare the
development machine's SSD. The speed-up rests on the fsync measurements
above.

## E-0117 · 2026-12-18 · Decision · Cross-range transactions by locks first; timestamps in Stage 4

**Context.** The plan for Stage 3 put an HLC and MVCC first, then parallel
commit with commit timestamps (R-TXN-6, R-TXN-7). The owner asked whether
clocks are needed at all, given consensus.

**Finding.** Within a range the Raft log orders everything. Across ranges
there is no shared order: each range has its own log and leader, and the
log file a node shares between groups only batches their fsyncs. But
cross-range transactions need no shared order either: they know all
their keys upfront (R-TXN-1), so each participant locks every key read or
written, and holding the locks until the outcome (strict two-phase
locking) gives serializability and real-time order with no timestamp.
Multi-key strong reads validate instead: read, then re-read the
versions. A timestamp comparable across ranges is first needed by
consistent multi-page scans, stale and follower reads, and CDC ordering
(R-CONS-2, R-CONS-3, R-CONS-4, R-CDC-3), all in Stage 4.

**Decision.** M5 builds cross-range transactions on locks (R-TXN-6's
[PROPOSED] sub-items) and multi-range reads by validation (R-TXN-9). The
HLC and MVCC move to Stage 4 with the features that need them. R-TXN-7's
design stands for then. Until then the R-CONS-7 anomaly cannot occur.
The owner approved this change to a [DECIDED] item, and the replication
changes it brings (prepare, resolve and refusal records).

**Also asked.** Compare the result with one Raft group for the whole
keyspace and none of this machinery (T-058), so we do not keep a design
slower than the simple one.

## E-0118 · 2026-12-18 · Design · A range's side of cross-range transactions

**What a prepare locks.** The range runs its part on a savepoint, with the
write view recording every key read, then rolls it back. The locks cover
every user storage key the part read or wrote: records, unique and
non-unique index entries. Locking what was actually touched, rather than
deriving keys from the operations, needs no knowledge of what each
operation reads, and stays right as operations change.

**What a commit applies.** The intent keeps the part's writes as storage
keys and values, taken from the savepoint, and the outcomes it produced.
Since every key the part touched stays locked, a commit applies exactly
what the prepare computed. The prepare reserves the versions it used, so
outcomes carry final versions as soon as the part is prepared.

**Single-range writes and reads.** While a range holds locks, each write
or transaction runs with its reads recorded and is undone with `Locked` if
it touched a locked key; a read checks the locks on what it reads, and a
scan any lock in its keyspace. With no locks held, nothing is recorded or
checked, so the common path is unchanged. `Locked` never reaches a client:
the node waits for the lock, or recovers the transaction.

**Markers.** Each range remembers every transaction it resolved or refused,
so a prepare that arrives late (a duplicate, or one that lost a race with a
recovery) cannot lock anything again. Markers carry the proposer's clock,
for forgetting them later, which is not built yet. Neither are deduplicated
retries of a whole cross-range transaction (R-API-6): an attempt is
identified by a fresh id, not by the client's session.

**Verified** by a model-based test interleaving prepares, resolves and
recoveries with single-range writes and reads on two ranges, where a commit
takes effect in the model when it is decided, not when it is applied. It
fails if reads or writes ignore locks, if a prepare ignores other locks, or
if a prepare locks only what it writes.

## E-0119 · 2026-12-18 · Discovery · An attempt aborts only once a part refuses for good

A cross-range attempt aborted as soon as one part did not prepare: a part
whose reply was lost, or that gave way to an older transaction, counted as
refused. But a lost reply may hide a prepare that landed, and a part that
gave way may still be prepared by a late copy of its prepare. A recovery
that then found every part prepared committed the transaction, which its
coordinator had already reported aborted and retried; and the abort
resolve met the commit marker and broke the "decided once" invariant.

The decision is now sound under parallel commit's rule (committed exactly
when every part prepared): an attempt aborts only once some part refused
for good. A part refused on its conditions records that refusal in the same
entry, so a later copy of its prepare finds the marker. A part whose reply
is unknown, or that gave way, is asked to recover the attempt: it answers
prepared, or records an abort marker and answers refused. Nothing can
prepare a part that holds a marker, so a recovery can no longer commit.

A review of the server step found it; the coord test found it only past
its default seed count (seed 51). It now runs 100 seeds by default and
10,000 in the full tier, where it also catches a coordinator that treats
giving way as a refusal. A direct test covers the refusal marker, which
needs a condition that fails and then holds, a case the random test
rarely builds.

## E-0120 · 2026-12-18 · Design · Servers coordinate cross-range transactions

**Where a transaction goes.** A transaction whose keyspaces lie in several
ranges is routed to its anchor's range, and the node that receives it
coordinates it, rather than any fixed coordinator node. Clients and
servers share the routing function, so a smart client sends it straight
to the anchor's leader.

**Waiting for locks.** A request that meets a lock did nothing, so the
server re-runs it from its request bytes, until its deadline. Re-decoding
is cheaper than keeping a copy of every request for a case that is rare.
The pause doubles from 1 ms to 8 ms, as a write finds the lock only when
applied, so each try costs a log entry. Waiting 200 ms on one transaction
means its coordinator may be gone, so the waiter recovers it, at most 64
recoveries per node at once. A recovery of a live transaction aborts it
if some part has not prepared yet; 200 ms is far above how long a live
one holds its locks, a few round trips.

**Deadlines.** Once its prepares are out, a transaction that is undecided
at its deadline answers an unknown outcome, never `DEADLINE_EXCEEDED`
(R-API-5, R-API-6). The attempt is then finished in the background, by
recovering its unanswered parts, so its locks are released without
waiting for someone to meet them. Background work (resolves, recoveries,
such attempts) is capped per node; past the cap it is dropped, and the
locks it would have released are recovered when met.

**Ages.** A transaction's age is the coordinator's wall clock in
milliseconds. Clock skew between nodes only shifts which of two
conflicting transactions counts as older; an attempt that dies keeps its
age, so it eventually becomes the oldest.

**Reaching a range.** A step goes to the range's leader as the node knows
it. With no leader known, or a node that names none, it tries the other
nodes in turn: a recovery must reach every participant even right after
elections, when a node may not yet know a quiet range's leader.

**A stopped node's connections.** The first three-node test failed about
one run in three: a range stayed unreachable after its leader was killed
and restarted. A test node killed in-process kept its open connections,
and their tasks kept answering for the dead instance with `NotLeader` and
no leader, so peers forwarding over pooled connections never reached the
new one. A node's connections now belong to its accept task, so a stop or
kill closes them as a process exit would. The same cause plausibly
explains an occasional "address already in use" in another restart test.

## E-0121 · 2026-12-18 · Discovery · Cross-range transfers over Raft, and giving way to a dead holder

The ranges simulation now also runs transfers between accounts in
different ranges, each a cross-range transaction over the real replicas,
with coordinators that die with their node, resolves that arrive late or
never, and recoveries by whoever waits too long. Each transfer records
itself in its anchor's range; once every lock is recovered, every
replica's balances must equal the funds plus exactly the recorded
transfers, with none negative, every transfer reported committed recorded
and none reported aborted. It catches an attempt that takes an unknown
reply as a refusal (E-0119), a recovery that aborts a transaction prepared
everywhere, and a commit that applies only some parts.

It also found a liveness gap. Wait-die lets only an older transaction
wait; a younger one gives way and retries with its age. A transaction
whose coordinator died holds its locks until someone recovers it, and
only waiters did, so younger cross-range transactions gave way to it
forever when no single-range request touched those keys. Commits fell
to a twentieth of transfers in the simulation. Giving way to the same
transaction, across attempts, now counts as waiting on it, so it is
recovered after the same delay.

## E-0122 · 2026-12-18 · Decision · CDC consumers keep their own cursors

R-CDC-7 asked whether CDC cursors are stored by the client or kept by the
server as durable named subscriptions with consumer groups. The owner
chose the client. Every event and watermark already carries an opaque
cursor (R-CDC-4), so a consumer that records the last cursor it processed
can resume from it; the server then holds no per-consumer state to
replicate, expire or rebalance, in line with keeping the core small and
configuration-free. Named subscriptions and consumer groups, should a
need appear, belong in a layer above `subscribe`, like the adapters to
Kafka, NATS or webhooks.

## E-0123 · 2026-12-18 · Design · Commit timestamps, MVCC and CDC: the plan

Stage 4 starts with the timestamps R-TXN-7 decided, then MVCC, then CDC
(`proposals/hlc-mvcc-cdc.md`). The choices that are not in the
decided text:

- **Commit timestamps are fixed at apply**, as `max(leader's stamp,
  previous + 1)`, rather than trusted from the leader: identical on every
  replica and increasing within a range whatever the clocks do.
- **Record versions stay counters.** Clients condition on them, and a
  cross-range part reports its versions at prepare, before its commit
  timestamp is known.
- **Resolved timestamps come from the log.** Since every later entry
  commits higher, a replica's last commit timestamp, held below any
  unresolved cross-range part, is a closed timestamp no protocol has to
  publish. Idle ranges pay one empty entry per second while idle.
- **History and the change feed are kept apart.** The engine keeps 30
  seconds of versions for snapshots; CDC keeps its own log for 24 hours.
  Keeping a day of versions in the engine would slow every read and
  compaction.


## E-0124 · 2026-12-18 · Design · Versions in the storage engine

Phase 2 of the Stage 4 plan (E-0123): the engine keeps versions with
their commit timestamps and reads at a timestamp. What was not obvious:

- **A key's timestamps must never go down from one source to the next.**
  Point reads stop at the newest source holding a version at or below the
  timestamp, and merges order versions by timestamp, so a source that
  holds a key at a lower timestamp than an older source does corrupts
  both. Ordinary commits keep this because a range's commit timestamps
  rise and its keys are its own. A snapshot install puts its keys above
  everything in level 0, so it cannot write them at timestamp 0: it
  writes them at the receiving replica's last commit timestamp, which is
  at least that of every version it replaces and below every entry after
  the snapshot. Reads below the snapshot are already refused by the
  history floor (R-STOR-4).
- **A key's versions can span blocks.** The first block that may hold a
  key is the one before the first block that starts with it; both point
  reads and forward scans start there. The random model test missed a
  scan starting one block too late; a direct test with one key's
  versions over six blocks catches it.
- **Runs of a level are cut only between keys**, so that all of a key's
  versions stay in the one run a point read consults.
- **The horizon follows commit timestamps, not the node's clock.** `Db`
  raises it to 30 s behind each commit it applies. That is deterministic
  under simulation and never ahead of the clock, since applied
  timestamps are observed into it. The engine refuses reads below it, and
  persists it in the manifest, so that after a restart no read can reach
  below what a compaction dropped.
- **Hot keys keep a version per commit for 30 s.** That is the cost of
  history; reads at the latest timestamp still stop at a key's first
  version. Measure it once benchmarking resumes.

## E-0125 · 2026-12-18 · Discovery · Snapshots must carry real timestamps

Cross-range commit timestamps (R-TXN-10) went in: an intent keeps its
prepare's timestamp, the coordinator or a recovery commits at the
highest of them, and the resolve writes the part at it in an entry
committing at or above it. The ranges simulation then found two bugs.

- **An install stamped at one timestamp lost committed writes.** E-0124
  wrote every snapshot key at the receiving replica's last commit
  timestamp. A replica that applied a prepare at 100 and other entries up
  to 150, then installed a snapshot taken before the resolve, held the
  part's key at 150; the resolve then wrote it at 101. Reads stayed right
  while the newer write sat higher in the engine, but compaction orders a
  key's versions by timestamp and kept the stale one: a transfer half
  disappeared (seed 3). No single stamp works, since the resolve may come
  in below anything the replica committed. Snapshots now carry each key's
  real commit timestamp: a replica's history is a prefix of the sender's,
  so the timestamp is at least that of any version the replica holds and
  below every later write, resolves included. A key the install deletes
  takes the timestamp of the version it hides. This reverses the install
  rule of E-0124. Reads below an install still need the history floor of
  R-STOR-4, which E-0124 wrongly described as in place: it comes with
  reads at a timestamp, in phase 3.
- **Recording empty entries moved the commit timestamp.** A range whose
  last entries are a new leader's empty ones records them as applied, at
  a moment each replica picks for itself. That record went through the
  ordinary commit path and advanced the commit timestamp, so replicas
  disagreed (seed 0). A batch with no operations now keeps the timestamp.
  This was latent since commit timestamps went in.

## E-0126 · 2026-12-18 · Discovery · A prepare refused on a stale read

A part's prepare ran its conditions before looking for locks, so a
condition reading a key that another transaction held, decided but not
yet resolved, saw the state before that transaction and refused the
part for good. The client heard a failed condition that would have held
an instant later; single-range writes give way to such locks instead. A
refusing prepare now gives way too when any key it read is locked. The
cross-range model test found it only at seed 82, past the 40 seeds the
quick tier runs, which is why the scaled run in the full tier exists.

## E-0127 · 2026-12-18 · Decision · Reads at a timestamp, from the log alone

A range now reads as of any timestamp between two bounds, both worked
out from its stored state, with no new protocol.

- **Resolved timestamp.** The last commit timestamp, or one below the
  lowest prepare timestamp among the range's stored intents, since a
  resolve commits at or above its prepare. It is computed by scanning
  the intents when asked, rather than kept up to date on every apply:
  intents are few, the scan is a seek when there are none, and nothing
  has to be rebuilt after a restart or an install.
- **History floor.** The engine's horizon, or the commit timestamp of
  the last installed snapshot if later: an install brings each key's
  newest version only, so earlier reads would miss overwritten values.
  An engine is shared by many ranges, so an install cannot raise the
  shared horizon; each range records its own floor in a meta key.
- **The view and both bounds come from one engine view**, so an install
  or an apply between the checks and the read cannot slip in.
- The catalog read is the current one, so a keyspace or index created
  after the timestamp reads as empty there. Reads at a timestamp never
  wait for locks, since anything not yet resolved commits above it.

Too fresh a timestamp fails with `NotResolved`, carrying the resolved
timestamp; like `Locked`, it never reaches a client: the node is to wait
or send the read elsewhere (R-CONS-5). `SnapshotExpired` (R-CONS-2) is
the client-facing error below the floor. Both get wire codes, which is
pre-approved before the first release.

## E-0128 · 2026-12-18 · Decision · Scan pages share their first page's state

R-CONS-2 asks every page of a scan to read one snapshot. A cursor now
starts with the commit timestamp of the first page's state, and later
pages read at it. The first page still reads the latest state and waits
for locks, so it stays a strong read; it needs no timestamp of its own,
since its state is exactly the state at that commit timestamp.

A later page can meet an unresolved part prepared before the first page,
in another keyspace of the range: its resolve may commit at or below the
cursor's timestamp. The read then reports that part's transaction as a
`Locked` holder rather than a bare `NotResolved`, so the server's lock
wait, which recovers a transaction whose coordinator is gone, covers it
too; a wait with nothing to recover could otherwise last until the
deadline. Cursors stay opaque to clients, and a new cursor format needs
no approval before the first release.

Reading pages at a timestamp exposed two bugs in E-0127:

- **The floor followed the busiest range.** Ranges share an engine and
  its history horizon, which each range raises to 30 s behind its own
  commits. A range idle for longer then refused reads at its own latest
  state, and every cursor of it expired at once. Compaction drops a
  version only for a newer version of the same key at or below its
  horizon, so a range that has not committed since timestamp `c` lost
  no history from `c` on: its floor is the lower of the horizon and its
  last commit timestamp (then the install floor, if later).
- **Writes with no log index never stored their commit timestamp**, only
  advancing it in memory, so a cursor took a stale one and a reopen lost
  it. Every commit now stores it.

## E-0129 · 2026-12-19 · Discovery · Every commit advances the commit timestamp

A write with no log index (a database used without replication, and
most tests) committed at one above the last commit timestamp but left
that timestamp where it was, so consecutive such writes shared one
timestamp. E-0128 made them store it, which exposed the gap: two
versions of a key at the same timestamp are told apart only by which
source holds them. Every commit now advances the commit timestamp,
with or without a log index. The test that expected such writes to
leave it alone changes with this entry.

## E-0130 · 2026-12-19 · Decision · Idle ranges propose entries that only move time

A replica learns that nothing more will commit at or below a timestamp
only from the entries it applies, so an idle range's resolved
timestamp stopped at its last write. Follower reads at a recent
timestamp and CDC watermarks need it to keep up with the clock. The
owner approved the approach of R-TXN-10: the leader of a range whose
last commit is more than a second behind its clock, with nothing in
flight, proposes an `Advance` entry, stamped like any other and
committing nothing but its timestamp, at most once a second.

The alternative, CockroachDB's per-node side transport, closes the
timestamps of all of a node's idle ranges in one message per peer, so
its cost grows with node pairs rather than ranges. It is a second path
beside Raft with its own correctness argument, and with clusters of one
range by default (R-PART-5) the per-range entries cost nothing
measurable. Revisit once splits make thousands of idle ranges per node
real, with a measurement.

The ranges simulation now runs each node's clock on simulated time, a
few milliseconds apart, so the entries fire there and replicas are
checked to agree on every commit timestamp; it fails if the leader
never proposes them.

## E-0131 · 2026-12-19 · Decision · CDC is a state feed, read from a changes index

The owner defined CDC's purpose as letting a consumer hold the same
state as the database: the current state, then incremental changes,
without necessarily every intermediate version. Pushing events into
Kafka or NATS from the core was raised as a way to simplify, and
rejected: delivering every event needs durable, replicated tracking of
what was sent and a buffer for broker outages, which is the change
log again plus a dependency that can stall writes. Such adapters stay
outside the core (R-CDC-7).

That definition removes the reason for the change log the Stage 4 plan
proposed (proposals/hlc-mvcc-cdc.md §6). With the server keeping no
subscriptions, a log must keep every change for the whole retention
window, so its size follows the write rate: about 170 GB per replica
for 24 h at 10,000 writes/s of 200 bytes, and 86 million events a day
for one counter updated 1,000 times a second. The owner had been asked
whether every keyspace should pay that or only those that opt in.

Five ways to serve current state then changes were compared
(proposals/cdc.md): a changes index, a scan skipping old
blocks, a compacted log, hash-tree sync and a learner replica. The
owner chose the **changes index**: one entry per record, keyed by its
latest commit timestamp and moved by each write in the same commit, as
a secondary index is; deletes leave markers. A subscription reads the
entries after its cursor up to the range's resolved timestamp, reads
those records at it, and emits it as a watermark, at which the
consumer's state equals the database's. Bootstrap is a subscription
from the beginning. It costs a write about one more secondary index and
stores one entry per record, so every keyspace has one with no setting;
only delete markers need retention.

Given up: intermediate versions, transaction ids in events, and
previous values (Q-17, proposed closed as no). R-CDC-1..6 are rewritten
under their own ids, still [PROPOSED]; R-CDC-7 is unchanged.

## E-0132 · 2026-12-19 · Decision · A change feed can be switched off, per keyspace or for the cluster

The owner approved the CDC design of E-0131 and asked that the change
feed can be turned off, at least for the whole cluster and preferably
per keyspace. A feed costs every write about one more secondary index;
a keyspace that no consumer will ever read, or one whose writes are
latency-critical, should not have to pay it.

`create_keyspace` takes an optional `changes` flag, stored in the
keyspace's definition (catalog format 2; format 1 reads as off). When a
request leaves it unset, the node that receives it fills in the
cluster's default, `--changes on|off` (Helm value `changes`), before
proposing, so the log entry states the choice and every replica applies
the same one whatever its own default. The default is on, so a cluster
with no configuration has feeds everywhere. The flag is fixed at
creation and is part of the definition that `create_keyspace`'s
idempotency compares. Changing it later would need a backfill of the
index to turn on and a cleanup to turn off; nobody has asked for that.

This is a new configuration knob (R-K8S-4), justified by the owner's
request; it is optional and the default needs no action. Nodes given
different defaults only differ in which default a request gets, which
depends on the node that receives it.

## E-0133 · 2026-12-19 · Discovery · The change feed index finds old entries from the engine's version timestamps

Building step 1 of CDC (E-0131): each write of a record in a keyspace
with a feed removes the record's entry at its previous commit timestamp
and adds one at the commit's. The previous timestamp is the commit
timestamp of the record's current version, which the engine already
keeps per version and keeps for the newest version through compaction
and snapshots (E-0125). Point reads now report it (`get_ts_with`), and a
write reads it in the same lookup that fetches the record, so a live
record's entry costs no extra read: one removal and one insertion of a
small key. A key with no live version is looked up in its delete marker
instead. Within one commit, a record this commit already wrote is at the
commit's own timestamp, or at the one `write_ts` gave it.

A cross-range part is indexed at its resolve, not its prepare: the
prepare does not know the transaction's timestamp, and its intent keeps
only user keys anyway. The entries are written with the part's records
under `write_ts`, at the transaction's timestamp. Written at the
resolve entry's own, later timestamp instead, a read at a resolved
timestamp between the two would see the records without their entries,
and a feed round would miss them for good.

`Db::check_changes` checks that each live record has exactly one entry,
live, at its version's timestamp, each delete marker exactly one, and a
keyspace without a feed none; and that every entry and marker is
committed at the timestamp it names, so that a read at any timestamp
sees an entry together with its record. The shared state comparison of the core
tests and both replica simulations call it. Mutations caught: no
removal of the old entry, a marker left after a rewrite, an unindexed
add, a resolve not indexed or indexed at the wrong
timestamp, the keyspace flag ignored. Mapping a write's own earlier
write to timestamp 0 instead of the commit's survives, and is
equivalent: the entry it would remove is the one it overwrites.

The review found a bug older than the index: rolling back a savepoint
restored the values written since, but not the timestamps `write_ts`
had given the keys before it. A batch that resolves a cross-range part
and then rolls back a later write of the same record (a transaction
whose condition fails, or a write that meets a lock) committed the part
at the batch's timestamp instead of the transaction's, against R-TXN-10;
with the index, the record's entry was then left behind for good. The
undo log now keeps each key's previous timestamp too. Regression test:
`a_rollback_keeps_a_write_at_its_own_timestamp`, which fails without the
fix.

## E-0134 · 2026-12-19 · Decision · Three rules against stale roadmap and architecture docs

An audit found ROADMAP.md and ARCHITECTURE.md behind the code: the stage
table still showed stages 3 and 4 as not started, built Stage 4 items
were unmarked, and ARCHITECTURE.md opened with a stage-2 summary and kept
a sentence a later paragraph contradicted. Feature commits had updated
SPEC.md and EVOLUTION.md, which CLAUDE.md required in the same change,
but the roadmap only in later docs-only sweeps; summary lines far from
the code being changed were never revisited; and the fresh reviewer saw
only the spec and the diff, so it could not notice.

The owner adopted three rules in CLAUDE.md: a commit updates the
roadmap items and architecture text it affects, replacing false
sentences rather than adding beside them; the fresh reviewer also gets
the roadmap and architecture sections the diff concerns and is asked
what the diff makes false; and each session ends with a cheap read-only
audit of both documents against its commits. A mechanical lint (such as
checking the layout table against `layout.rs`) was considered and left
out: it catches only a narrow class of drift.

## E-0135 · 2026-12-19 · Reversal · Diagrams in Mermaid instead of ASCII

E-0026 set diagrams in plain ASCII, so they would read the same
everywhere and diff cleanly. The owner reversed this: diagrams are now
Mermaid, which renders as a diagram on GitHub and in most editors while
staying text that can be diffed and edited. Existing diagrams in the
documents were converted; old EVOLUTION entries keep theirs as written,
since the log is append-only. A layout Mermaid cannot draw faithfully,
such as exact byte positions, stays as plain text.

## E-0136 · 2026-12-19 · Decision · Reading a change feed in the core

Step 2 of CDC (E-0131): `Db::changes` returns one page of one keyspace's
feed. A round reads, as of the range's resolved timestamp `W`, the
entries committed after the cursor's timestamp and at or before `W`, in
timestamp order, with each live record as it is at `W`, and its last
page carries the watermark `W`. The cursor keeps the round's `W` and the
last entry read, so a round's pages see one state, as scan pages do.

Choices made here, none of them visible beyond the core yet:
- One keyspace per call. A subscription to several keyspaces, like one
  spanning several ranges, is several streams merged by the lowest
  watermark; that merge belongs in the client (R-CDC-7).
- `limit` counts the entries visited, not the changes returned, so a
  page that a key filter or skipped markers mostly empty still makes
  bounded progress.
- A read from the beginning skips delete markers: a consumer starting
  empty has nothing to delete. From a timestamp or a cursor they are
  deletes.
- `Now` answers at once with the resolved timestamp as watermark and a
  cursor from it.
- A round under way past the history window fails with
  `SnapshotExpired` (T-062); the consumer starts over.

Checked by a randomized consumer test: consumers starting from the
beginning, from now and from past timestamps, some filtered to a key
prefix, read pages of random sizes between writes and transactions, and
at every watermark equal the model as of it; each change is the record's
state at its own timestamp, which changed it. Seven mutations of the
reader are caught.

The fresh review of the reader found one bug: a start timestamp above
the range's resolved timestamp (from the future, or a cursor from a
replica ahead of this one) was answered with that timestamp as a
watermark, claiming a state not yet resolved; `Timestamp(u64::MAX)`
stuck a consumer for good. It now fails with `NotResolved`, tested. It
also listed limits now documented rather than changed: a round fails
past the history window (T-062), so restarting an unfinished bootstrap
means discarding what was applied, as a bootstrap round leaves out
deletions; a cursor does not record the key bounds; and pages, not
events, carry cursors so far (R-CDC-4), for the wire step to add.

## E-0137 · 2026-12-19 · Discovery · A record created and deleted in one commit is no change

At eight times the usual seeds, the feed consumer test caught a delete
event at a commit where the record had not changed: one commit wrote a
key that did not exist and then deleted it. The index moved the record's
entry, and any older delete marker, to that commit, so the feed reported
a deletion there (R-CDC-2 says an event is the state a commit gave the
record). Consumers still matched the database at every watermark, so it
was a wrong timestamp and a needless event rather than lost data. A
cross-range part had the same flaw, as a removal of an absent key.

Now a delete of a record this commit created puts its feed keys back as
the commit found them, by forgetting this commit's writes of them
(`WriteView::revert`) rather than writing the old values again, which
would restamp them; and a resolved part's removal of a record not there
changes nothing. Both have regression tests that fail without the fix.

## E-0138 · 2026-12-19 · Decision · A change feed round outlives the history window

E-0136 left a round's pages reading at one timestamp, so a round had to
finish within the 30 s history window or fail, and a consumer with a
large backlog could fail for ever, each retry starting a larger round
(found by the fresh review). R-CDC-4 allows no such failure.

A round whose timestamp has fallen out of the history now goes on from
its last entry at the oldest timestamp still kept, and ends exact there:
the oldest, so it takes on as little new work as it can (the review
noted that the newest would let a consumer slower than the writes never
reach a watermark). Feed entries are in commit order, so a record not yet sent has its
entry at the new timestamp after the last one sent, and a record changed
since is sent again in its newer state; nothing is missed, and the extra
sends are within at-least-once delivery. A bootstrap round leaves out
delete markers only up to its first timestamp, which the cursor carries:
a record it already sent and that was deleted since gets its delete. So a
consumer never needs to discard state and start over, and a slow
consumer no longer depends on the history window (T-062); a continuation
can still fail, retryably, if the floor races ahead of it. Rejected:
capping a round's size, which bounds the time but not a slow consumer's.
The cursor gained a field and its format byte went to 2; cursors are not
yet on the wire or stored, so nothing held one.

## E-0139 · 2026-12-19 · Decision · Read modes on the wire

R-CONS-3..6 on the wire, with follower reads:
- **No separate closed timestamp.** A replica's resolved timestamp is
  already a promise that nothing will commit at or below it, applied
  from the log on followers as on the leader, and idle ranges keep it
  moving (E-0130). It is what a follower serves from.
- **Where a read runs.** A read in a mode other than strong runs on the
  node that gets it, before any forwarding. `session` and `bounded` read
  at the replica's resolved timestamp if that is fresh enough; `as_of`
  and a scan's later pages read at their own timestamp. A replica that
  cannot (too far behind, a short history after a snapshot install, or
  a cross-range lock above the resolved timestamp) sends the read to the
  leader through the existing redirect or forward (R-WIRE-2), so the
  client needs no new error. The leader serves `session` and `bounded`
  as strong reads, always fresh enough, and makes `as_of` wait as before
  (R-CONS-5). A follower never waits, and never starts a recovery of a
  cross-range transaction it meets.
- **Timestamps in responses.** Every response carries one (R-CONS-4). A
  strong read reports its snapshot's commit timestamp, which costs one
  more point read of a metadata key. A write reports the range's commit
  timestamp after it applied, read without the writer's lock: at or
  above the write's, which is all a session needs, and the replica code
  is untouched. A cross-range transaction reports its own timestamp.
- **The session** is the client handle and its clones: the highest
  timestamp any of its responses reported. Reads in a mode go to each
  node in turn, spreading the load; zones would let it pick the nearest
  (T-066).

Rejected: a new error code for "not fresh enough", which would do what
`NOT_LEADER` already does; and waiting on a follower before redirecting,
which costs a slow read its deadline when the follower is cut off.
The strong read path gained the metadata read; benchmarks are paused, so
its cost is unmeasured.

## E-0140 · 2026-12-19 · Decision · Change feeds on the wire

- **Pages, polled by the client.** A `changes` request reads one page,
  as in the core; the client's `subscribe` turns pages into a stream,
  polling with a pause that grows to 200 ms while nothing comes. A push
  stream would need server state per subscriber and a new kind of
  frame, against R-CDC-7's stateless server. Polling costs a delay of up
  to the pause, small next to an idle range's one-second watermark
  (E-0130).
- **Any replica serves it,** as a read in a mode does (E-0139): a page
  reads what that replica has resolved, and one behind a cursor goes to
  the leader by redirect or forward. A node reads at most four pages at
  once and refuses more as overloaded, which the client waits out; a
  fixed count, not a measure of the work, for now.
- **Watermarks across ranges.** The proposal (proposals/cdc.md) merged
  ranges by their lowest watermark. That is not exact: a range ahead
  holds a later state, and its feed cannot give back the older one, as
  it keeps each record's latest state only. A request may now name where
  its round ends (`upto`), and the client ends every keyspace's round at
  one timestamp, the highest of their last watermarks or the lowest
  resolved timestamp they reported, whichever is higher, delivering a
  watermark only when all stand at it. The end-to-end test, with
  transfers between keyspaces in three ranges, checks that the balances
  add up at every watermark; it fails when rounds end independently.
- **A cursor on every change** (R-CDC-4): the position just after that
  entry in its round. The subscription's cursor holds each keyspace's
  position; `now` is fixed to a timestamp before the first event, so no
  cursor ever means "now" again. It does not record the key bounds, as
  the core's does not: a resume takes the same bounds.
- **From the review:** a page's place in the budget was held while it
  was forwarded to the leader, so four slow pages could shut a node's
  feeds; it now covers the read only. And the client paused after pages
  that moved through entries without delivering any (a narrow filter),
  crawling through large keyspaces; only a round ending where the last
  did counts as idle now.

## E-0141 · 2026-12-19 · Decision · Purging old delete markers

- **When:** the first batch of writes or `Advance` a range applies in
  each second of commit time purges in the same commit (a schema change
  or session registration first in its second skips that second).
  Finding nothing to visit, it writes nothing, so idle ranges pay one
  seek per keyspace a second. Replicas apply the same entries at the same commit
  timestamps, so their purges match, and a snapshot carries the purge
  state with the rest. No background task, no extra Raft entries.
- **How much:** at most 1024 feed entries visited per range per purge
  (R-LAT-3). Each keyspace keeps where its purge stopped, so live
  records' entries, which never go away, are passed once, not on every
  purge. A range deleting more than about 1024 records a second keeps
  markers longer than a day.
- **What expires:** each keyspace records `E`, such that every marker
  above `E` is kept. A round needs the markers above its start, or above
  a bootstrap's first watermark, so it expires if that is below `E`.
  `E` is read in the round's own view: a round reading at a timestamp
  before the purge still sees the markers, so only rounds whose view
  has left the history window expire. `E` is the purge's frontier, not
  the oldest marker: a cursor below it expires even if no deletion in
  between was purged, which R-CDC-5's wording ("older than the oldest
  marker kept") reads more loosely.
- **The retention** is a fixed day. R-CDC-5 names a setting,
  `cdc_retention`, and a disk budget; both wait (T-064), the setting
  because a new knob needs the owner's approval.

## E-0142 · 2026-12-19 · Decision · The CDC conformance test

R-VER-7 runs in the range simulator rather than a new one: it already
has crashes, partitions, lost log writes, snapshots and cross-range
transfers. Its clients now also delete keys, so feeds carry markers. A
consumer reads six feeds (the register and account keyspaces of three
ranges) one page a step from a random node, ending every round at one
timestamp as the client's subscription does, and now and then goes back
to a saved place, as a consumer that crashed would. At each common
watermark every feed must equal an as-of read of its range on a replica
that can serve one, and once all accounts exist their funds must add up.
It reads replicas directly, not through the server, whose redirects the
end-to-end tests cover. A mutant that drops deletions fails at once, and
one that ignores the round's end never reaches a common watermark.

## E-0143 · 2026-12-19 · Discovery · The linearizability checker fixed blind writes too early

The checker placed for good any operation that left the state unchanged,
to cut backtracking past reads. A write can leave one state unchanged
and change another: deleting an absent key. Once the range simulator's
clients deleted keys, seed 318 failed. A delete that happened to fit
first was fixed there, though a valid order needed it later, after a
write with an unknown outcome had taken effect. Only operations that
change no state at all may be fixed early. Models now say which those
are (`Model::read_only`; reads, by default nothing). The database was
right; the regression test is the reduced history.

## E-0144 · 2026-12-19 · Decision · The meta range: one directory for every keyspace

Step M3 of `proposals/multi-raft.md`, built at the owner's request, with
the owner's answers to its questions (R-PART-6):

- **The catalog lives in the meta range** (question 3, option a). Range 0
  holds every keyspace's definition and assigns its id. A range applies
  writes against definitions it installed through its own log, so its
  replicas agree on them and on their order. Proposing a schema change
  to every range on its own does not work: two concurrent changes could
  be ordered differently in different ranges.
- **The meta range assigns placement**, to the range with the fewest
  keyspaces, instead of a hash of the name. Placement is then free to
  change later (splits, moves) without clients computing it, and
  keyspaces spread evenly however they are named. Clients learn a
  keyspace's range with a topology request and cache it; until ranges
  split or move, an entry never goes stale.
- **One meta range that never splits.** The directory holds one small
  entry per keyspace, so it fits one range for any plausible count.
  CockroachDB's two-level meta1/meta2 addressing exists for range
  descriptors in the millions ([cockroachdb.md](research/cockroachdb.md)
  [unverified]); revisit if Zeta ever needs that.

How it is built, and why:

- **The meta range is range 0 and holds data too.** A single-range
  cluster, the default, then needs no install step at all: a change to a
  keyspace of the meta range is written to its catalog in the same
  commit as the directory.
- **Installs are reconciled, not pushed.** Each range records the
  directory version its catalog matches. A range's leader compares it
  with its own node's replica of the meta range, which every node holds,
  and proposes what is missing. A crash between the directory commit and
  an install loses nothing: the next leader sees the range behind.
- **An install names how many installs came before it**, and applies
  only on a match. Versions alone were not enough: after a leader
  change, an install computed from an older directory could apply after
  a newer one and take an index away. A range applying installs in
  sequence cannot regress.
- **A schema change waits for its range to install it** before it is
  answered, and a request that finds a keyspace in the directory but not
  yet in its range's catalog waits too, instead of failing. The owner
  had allowed that failure to be a retryable error; waiting in the
  server is simpler for clients and costs nothing in the normal case.
- **Pre-release format and wire changes:** a log command to install
  definitions and a range count on keyspace creation; a topology request
  that names keyspaces and returns their ranges; and the hash placement
  (`keyspace_range`) removed.


## E-0145 · 2026-12-19 · Decision · Read timestamps from beyond every clock are refused

A `session` read carrying a timestamp no response ever reported, say a
forged or corrupted one, was served by the leader as a strong read, at a
timestamp below the one asked; an `as_of` read that far ahead waited out
its deadline. Neither can be what the client meant. A node now refuses a
`session` or `as_of` timestamp more than twice `MAX_CLOCK_JUMP_MS` ahead
of its own clock as invalid: every timestamp a node gives out is at most
one clock bound ahead of the physical clocks, and the second bound
allows for this node's own clock lagging. A genuine timestamp ahead of
the serving node by less than that still goes to the leader or waits.

A deposed leader's `as_of` wait, also listed in T-066, turned out to be
bounded already: `check_quorum` makes a leader cut off from its quorum
step down within an election timeout, after which the request is
redirected. A leadership check while waiting would shorten that from
about two seconds to under one; it was built and taken out again, as
complexity no measurement asked for.

## E-0146 · 2026-12-19 · Discovery · A leader kept proposals a later leader had truncated

A replica tracks its own proposals by log index until they apply. When
it lost leadership before they committed, the next leader's log
replaced them; they were failed only once some entry reached their
index again. A range left idle never wrote one: the old proposals
stayed pending after the node became leader once more, and a pending
proposal stops an idle leader from proposing the entries that move its
commit timestamp (E-0130). The range's resolved timestamp froze, and
with it change feeds and follower reads of that range. The range
simulator found it once its clients also made session reads, which
changed the schedule (seed 89). Each tick, a replica now fails the
proposals of an earlier term whose index its log no longer reaches or
holds another term's entry at; those can never commit, so their clients
may retry. A compacted index is left to the snapshot's install, which
already reports an unknown outcome for what it covers.

## E-0147 · 2026-12-20 · Decision · Structured logs and the remaining node metrics

**Logs (R-OBS-2).** The server wrote free text to stderr with
`eprintln!`, which blocks when stderr is a full pipe. It now logs
through `tracing`: one JSON object per line, with the message and named
fields (`range`, `node`, `error`, ...), so a log pipeline can filter
without parsing prose. `tracing-appender` writes from a background
thread with a bounded queue of 10,000 lines and drops lines when it is
full, so logging never blocks a replica or network thread. Lines that
can repeat in a loop (a failing accept, a peer whose clock is ahead) are
limited to one a second. The level is fixed at info; a setting for it
would be a configuration knob (R-K8S-4) that nobody has asked for.
Three crates were added, the standard ones for this; writing a JSON
encoder and a lossy writer ourselves would have been more code than
they cost.

**Metrics (R-OBS-1).** Added: each replica thread's queue depth,
sampled as the number of inputs it found waiting when it last drained
its queue (the queue is a standard channel with no length, and
counting on both sides would miss the log writer's wake-ups); the
storage workers' busy time against their number, which is the
background budget; writes delayed by pacing and their total delay; and
each range's resolved-timestamp lag. Load shedding was already counted,
as `OVERLOADED` in the error counter. The server keeps no change-feed
subscriptions, so per-subscription lag cannot be reported by it; the
resolved-timestamp lag bounds every feed's lag, computed when
`/metrics` is read, at no cost to requests.

## E-0148 · 2026-12-20 · Decision · A store id pairs the data and log directories

With the log on its own volume (`--log-dir`), a node already refused a
log left in its data directory and state without a log, or a log
without state. It could not tell another node's log from its own: both
directories would hold valid stores. The replica id in `NODE` does not
help, since every single-node cluster is replica 1. Both directories now
carry a `STORE` file holding one random 64-bit id, written when they are
first used together, and a node refuses a pair whose ids differ. When
only one side is marked, the other is new (the earlier checks refused
every other case) and receives the same id. A pre-release change to
what the directories hold: data written before it gets its marks on the
next start, which cannot catch a pairing that was already wrong.

## E-0149 · 2026-12-20 · Decision · How a node learns its zone

R-K8S-3 asks for the zone label of the pod's Kubernetes node, with an
environment override. The downward API exposes a pod's own labels but
not its node's, so the node reads its Node object from the API server
once at startup: the chart passes the node's name (`spec.nodeName`) as
`NODE_NAME` and gives the pods a service account bound to a ClusterRole
that allows `get` on nodes and nothing else. `ZETA_ZONE` overrides it
and serves other platforms. The request needs HTTPS against the
cluster's own CA, so the server binary gained `ureq` with rustls; an
init container with `curl` would have needed a second image and a
shell script that parses JSON. A zone that cannot be found is logged
and the node runs without one: no behaviour depends on it yet, and a
missing permission should not stop a database from starting.

## E-0150 · 2026-12-20 · Decision · Removing nodes, and evacuating a zone

A node that is down looks the same to the cluster as one that is gone for
good, so a cluster could grow but never shrink, and a lost zone's replicas
stayed members forever (T-051, R-HA-5). Removal is now explicit, and the
owner chose its rules:

- **Recorded by slot in the meta range.** A table of nodes, keyed by slot,
  holds whether each was removed and the zone it reported. One replicated
  record that every node holds (every node holds every range), so each
  range's leader reads it locally; zones are in it so that an evacuation
  finds a zone's nodes while they are down.
- **Removed stays out until admitted.** Leaders never add or promote a
  replica of a removed slot, so neither a restarted pod nor a new replica
  of the slot rejoins by itself. Admission lets the slot back in, but only
  with empty data, as a new replica: a removed node marks its data as soon
  as it learns of the removal and refuses to start on it. The mark is a
  file beside the data, because the removal may not be durable in the
  node's state yet and, once removed, nothing replicates to it again.
  Re-adding the old replica with its old data would also have been
  possible for some nodes (a joined replica keeps announcing) and not for
  others (a founding replica never does); one rule for all is simpler.
- **Refused only when it would cost the quorum.** The owner asked why not
  allow any removal that keeps a live majority, rather than a floor of
  three nodes: a removal is refused only if the nodes left would not hold
  a live majority, or would be none, so a cluster can shrink to one node.
  Leaders apply the same rule to each voter they take out, so a removal
  accepted while all were up waits, rather than costs a range its quorum,
  if nodes fail meanwhile. "Live" is heard from within two election
  timeouts: raft-rs clears its own flag every election timeout, which
  alone makes every follower look dead for a moment.
- **The leader never removes itself.** A leader on a removed node hands
  its leadership to a live voter that is not removed, then the new leader
  removes it. Removing the leader's own replica in raft-rs works but
  leaves the range without a leader until an election.
- **Evacuating a zone is removing its nodes.** While every node holds
  every range, `--surviving` and `--to` do the same: the survivors hold
  every range already, and nodes started in a new zone join as any node
  does. They differ once replicas are placed (T-056).
- **Commands through the client protocol.** A `nodes` request lists,
  removes, admits and evacuates, forwarded to the meta range's leader
  like a schema change, so it works from any client and, once it exists,
  over the gRPC gateway (R-WIRE-5). The owner wants the whole API reachable
  through gRPC or HTTP, and a CLI on top: the admin endpoint stays
  read-only, and the `zeta` command wraps the request.

The simulator removes a slot in some membership seeds and checks that no
replica of it ever returns, including the wiped node's new replica, which
keeps announcing itself.

## E-0151 · 2026-12-21 · Decision · A node removed while down learns it from the meta leader

A node down when its removal committed (E-0150) never applied it:
nothing replicates to a removed replica. It started on its old data,
was never added back, and stayed unready without saying why or
refusing to start. Every node now probes its peers on start and every
ten seconds, and a reply says `removed` when the asker's slot is
removed. Only the meta range's leader sets it: any peer with a stale
table (another removed node, say) could otherwise tell a node that was
admitted and restarted with empty data that it is removed, and its
fresh data would be marked and refused. The leader's table shows an
admission once the request has returned, since the reply waits for the
leader to apply it.

## E-0152 · 2026-12-21 · Decision · Scans hold their snapshots on the node serving them

History was kept for a fixed 30 s, so a scan that ran longer, such as a
large export or a slow consumer, failed with `SnapshotExpired` partway
(T-062). The owner chose holds over a longer fixed window: history then
costs only what running scans need. Each page of a scan holds its
snapshot in the serving node's storage engine for 60 s more, and at most
an hour after the snapshot's timestamp; the horizon never passes a held
snapshot. The client sends every page after the first to one node,
picked by a hash of the snapshot's timestamp, so one node's holds cover
the whole scan.

The earlier proposal leased snapshots at the range's leader and carried
the horizon in the Raft log, so every replica kept the same history.
Holding on the serving node needs neither: history only decides which
old versions a node's compactions drop, which already differs between
replicas, and the cost is that a scan whose node is lost partway falls
back to the 30 s window. No log change, so no replication logic.

A hold is refused within 5 s of the horizon: the horizon moves while a
hold is taken, by far less than that, so a hold that is granted is never
already passed. Holds live in memory, bounded at 4096 per node; a
restart drops them. Expiry is checked lazily, by commit timestamp, on
the write path only when the earliest hold has ended.

## E-0153 · 2026-12-21 · Decision · Change feed retention is a setting, carried in each entry, with a disk budget

The owner asked for `cdc_retention` as a setting (R-CDC-5): one day
suits most consumers, but a consumer that is often away longer, or a
cluster with little disk and many deletions, needs another. This is a
new knob against R-K8S-4, justified because no single value fits both
and a wrong one either breaks consumers or fills the disk; unset, it
stays a day.

Purging is part of applying an entry, so replicas must agree on it. A
per-node value applied locally would let replicas keep different
markers, and a feed served by one of them would differ from another.
So each entry carries its leader's retention, and every replica purges
by that. Nodes may then be set differently, as during a rolling change,
without replicas disagreeing. The range simulator gives each node a
different, short retention and checks that replicas at the same index
hold the same markers; purging by the local value instead fails it.

The disk budget is the same mechanism: while less than 10% of a node's
data volume is free, its leaders propose at most an hour, so every
replica of the ranges it leads purges sooner. A full disk on a follower
alone does not shorten anything; leadership spreads across nodes, so in
practice every node's ranges are affected. Ten percent and an hour are
constants, not settings, until something shows they are wrong.

## E-0154 · 2026-12-21 · Decision · Ranges read at followers are advanced every 200 ms

An idle range's leader moved its commit timestamp with an `Advance`
entry about once a second (E-0130), so its resolved timestamp trailed
the clock by up to a second and a little. A follower could then serve
no `bounded` read under about a second, and no `session` read of it
after a write elsewhere (T-066). The owner chose to keep one session
timestamp across ranges and to advance idle ranges more often instead.

Advancing every range every 200 ms would cost five log entries a second
per idle range, on every replica, whether anyone reads it or not, and
nothing has measured that cost yet. So the faster pace follows demand:
when a leader serves a `session` or `bounded` read as a strong one
because the range is not resolved far enough, the read is one a
follower would have served, and for the next 10 s the leader advances
the range once its lag passes 200 ms. Reads that followers already
forward to the leader trigger it, as do reads sent to the leader
directly. The signal is local to the leader, so no message or log
change carries it.

In the range simulator, followers of an idle range then serve 96% of
`bounded` reads of 500 ms, against 44% before. `session` reads made
just after a write to another range barely gain (3% to 7%): the
follower learns of the next advance up to 200 ms later, and waiting
that long would cost more than the hop to the leader. Only a timestamp
per range, which the owner ruled out, or a leader that advances on each
such read would fix them.

## E-0155 · 2026-12-21 · Decision · A client named its zone reads from the nodes there

R-CONS-3 sends `bounded` reads to the nearest fresh replica, but the
client spread every follower-mode read over all nodes in turn (T-066).
Nodes know their zones (E-0149), and the meta range's leader lists them
with each node's address and liveness, so a client that knows its own
zone can pick the nodes there. `Client::prefer_zone(zone)` lists the
nodes once and sends follower-mode reads to the live ones in that zone;
with none, reads go to any node as before. A replica there that is not
fresh enough forwards the read to the leader, so correctness never
depends on the choice.

The client does not find its own zone: in Kubernetes that takes the
node's labels and API access, which an application should not need for
a database client, so the application passes it (from `ZETA_ZONE` or
the downward API). Nor does it refresh the list by itself: a node that
leaves fails over like any unreachable node, and calling `prefer_zone`
again picks up changes. Measured latency between zones would justify
more.

Building it showed that a node listing answered by a node other than
the meta range's leader reported every node as down; such a node now
forwards the listing.

## E-0156 · 2026-12-21 · Discovery · The lease margin holds for clocks up to 5% apart

Every node in the single-range simulator ticked in phase on one clock,
so the margin that protects leases and read gates against drift
(`LEASE_MARGIN_TICKS`, R-HA-2a) was never exercised (T-048). Each node
now has its own clock, ahead by a random fraction of a tick and running
up to 1% fast or slow; its ticks, its read gate and the lease it
publishes all follow that clock.

Every test passes with clocks up to 5% apart, over four times the usual
seeds. At 30% the isolated-leader test serves a stale read through the
old leader's gate, so the checks do see a broken bound. Real clocks
differ by well under 0.1%. SPEC R-HA-2 assumes "bounded clock drift"
without a number; 1% would be a safe statement of it.

The range simulator's clocks were 7 ms apart per node; they are now up
to 250 ms apart, chosen per seed and kept across restarts, half the
jump a node accepts from another's timestamp. Cross-range transactions,
session and bounded reads and change feeds pass with them.

## E-0157 · 2026-12-21 · Decision · Bulk operations reuse the single-operation paths

The owner asked for bulk operations and chose, among the options in
ROADMAP's note: batches of gets and of independent writes, bulk load as
large batches through the normal Raft log, and deletes by key range or
prefix in bounded steps (R-API-8).

Each one reuses what single operations already do, so replication,
secondary indexes, change feeds, admission, pacing and sessions apply
unchanged. `write_many` runs every item as a request of its own on the
server, at once, and the replica's batching proposes them together; each
item carries its own session origin, so a resent batch applies each
write at most once. A client batch takes only the sequence numbers that
are free, at least one, so two concurrent batches can never deadlock on
the session window. If leadership moves mid-batch, the whole batch is
redirected rather than answering some items with `NotLeader`; the new
leader answers the items already applied from their sessions.

A range-delete step could not be one transaction: transactions hold at
most 256 parts. It is a `write_many` of up to 1000 deletes that the
leader picks by scanning the bounds, so a step is not atomic either,
which the spec says. A step returns where the next one starts, so the
steps never rescan the tombstones they left.

`get_many` reads every key in one view, so the records come from one
snapshot in any mode. A response stops at 4 MiB of values, as scan
pages do, and the client asks for the rest at the first response's
timestamp, so a large batch is still one snapshot.

Bulk load does not bypass the log, as TiKV's SST ingestion does: that
would need its own path for replicas, indexes and change feeds, and
nothing has measured the log as the bottleneck.

## E-0158 · 2026-12-21 · Discovery · Fixes from the review of stage 4 and bulk operations

A fresh agent reviewed this session's code against the spec. What it
found, and what changed:

- **Scan pages went to two nodes.** E-0152 sent a scan's later pages to
  a node picked from the snapshot's timestamp, but the first page to any
  node, so the node holding the snapshot was usually not the one asked
  next. Every page now goes to one node picked from the scan's own
  fields (keyspace, index, bounds, direction), the first included. A
  three-node test sees one held snapshot in the cluster after a paged
  scan; routing the first page apart gives two or three.
- **A range delete skipped keys.** A step resumed after its last key,
  and under a scan's prefix bounds "after (1)" also skips (1, x). It
  now resumes at the last key, which it has deleted. A test whose first
  step ends exactly on such a key deleted 1001 of 1006 records before.
- **A range delete on a lagging leader.** A new leader that had not
  applied every acknowledged write could miss records; the step now
  picks its keys as a strong read does.
- **Batched writes did not wait.** Each item went straight to the
  request handler, so an item that met a cross-range transaction's lock,
  or a keyspace not yet installed, returned that error where a single
  write waits. Items now run through the same waiting loop. Items the
  server is too busy for come back `Overloaded`; the client sends those
  again with the same origins, after a growing pause, so a bulk load
  slows down under backpressure instead of stopping.
- **The spec promised atomic delete steps,** which E-0157 already said
  they are not: R-API-8 now says neither a step nor the whole is atomic.
- The one-minute minimum on the change feed retention is now checked
  when a server starts, not only when the flag is parsed.

## E-0159 · 2026-12-21 · Decision · MariaDB joins the benchmark comparison, with two engines

MariaDB is compared with InnoDB, its default B-tree engine, and with
MyRocks, RocksDB under the same SQL server. The pair separates the cost
of the storage engine from the cost of the server around it, and MyRocks
is an LSM tree like Zeta's, so where it gains on writes and loses on
reads against InnoDB is a calibration point for Zeta's own engine.
Aria and ColumnStore are left out: neither is a transactional OLTP
engine. Both single-node setups flush their log on every commit; a W7
transfer is one stored-procedure call, one round trip as Postgres's
single statement is.

A three-node Galera cluster runs on request. It is the usual way to run
MariaDB with copies, but its acknowledgement promises less than Zeta's or
Postgres's quorum commit: every node has the commit when the client hears
back, but only the node that took it has it on disk. Its numbers are
reported with that caveat (research/mariadb.md).

The official MariaDB image does not include MyRocks; the benchmark
installs MariaDB's own plugin package on top of it.

## E-0160 · 2026-12-21 · Decision · Benchmarks measure latency at a rate, and find rated capacity

Every benchmark so far used a closed loop: each client sends its next
request once its last is answered. Its throughput is the peak at that
concurrency, but its latencies are not the latencies an application
would see. When the server stalls, the clients stop sending, so the
requests that would have queued behind the stall are never sent and
never measured (coordinated omission, which the load generator's header
already admitted). R-LAT-1 also asks for latency at 80% of "rated
capacity", which nothing defined or measured.

The load generator now offers load two more ways. `--rate N` sends N
requests per second on schedule, whatever the answers, and measures each
from when it fell due; at most `concurrency × inflight` are out at once,
and a request waiting for a free slot counts that wait. A thread of its
own paces the requests, sleeping and then spinning the last 100 µs:
tokio's timer wakes about a millisecond late, which would have been
charged to the target and alone exceeds the 0.5 ms read target. A run
ends at most a quarter of its duration after its window and waits as
long again for answers; requests a target fell too far behind to send or
answer by then count as failures (`unsent`), so an overloaded step fails
on time instead of stretching. Throughput is what the target served over
the time the measured requests took, not the rate offered. Failures keep
their latency, so a fast refusal (R-LAT-2) shows. `--slo-p99 MS`
finds the rated capacity: starting from the closed loop's peak, it
doubles a passing rate until one fails, then halves the gap until the
highest pass is within 10% of the lowest failure (at most 10 steps), and
finally measures the latency at 80% of it. A rate passes when its p99 is
within MS ms and at most 0.1% of its requests fail. R-PERF-5 [PROPOSED]
defines rated capacity this way. The closed loop stays, so new numbers
can be compared with old ones.

At the same time the load generator was split up: it had grown to one
file of about 1,400 lines in which every database was a branch of five
`if` chains. Each database is now a module behind one trait, which also
says whether it can run W7, and the workloads, the two loops, the search
and the reports are modules of their own. The benchmark scripts became
`scripts/bench/run.sh` with one file per database under
`scripts/bench/targets/`; everything they create carries a Docker label,
so cleanup removes exactly that. Each database's connection string is now
`--url`, in place of a flag per database. `zeta-bench report FILE` turns
results files into tables, and run.sh prints one at the end.

A review before the first run caught that MariaDB's connection pool
resets each connection it is handed back by default, which clears its
prepared statements: every request would have prepared its statement
again, about three round trips where Postgres takes one. The pool now
keeps its connections as they are, all opened before the run.

R-PERF-5 does not say how R-PERF-1, which is decided, should use rated
capacity: whether "beat Postgres on throughput and p99" means comparing
rated capacities and the latencies at one common rate. That is the
owner's call. Latency is measured at the client, so it includes the
network hop R-LAT-1's targets exclude.

Open questions: the p99 targets per operation (R-PERF-5 says tbd; 10 ms
is a default loose enough for writes that fsync to a shared container
disk), and whether arrivals should be Poisson rather than evenly spaced.
Even spacing is simpler and is what wrk2 does; Poisson bursts would load
queues harder.

## E-0161 · 2026-12-21 · Decision · W8, placing an order, the way each system's applications do it

W7 flatters Postgres. Its transfer is one statement that locks two rows
for microseconds, which is rarely how an application can write its
logic. An application usually begins a transaction, reads, decides in its
own code and writes, holding its row locks across several round trips,
or runs at SERIALIZABLE and retries what Postgres refuses to serialize.
That is where interactive databases lose their tail latency (R-TXN-2's
reason), and no workload measured it.

W8 places an order, a simplified TPC-C New-Order: read the prices of 1–5
items, check their stock and the customer's credit, take the stock,
charge the customer and write the order and its lines, all or nothing.
Items are drawn from a Zipf distribution (θ 0.99 over 10,000), so a few
sell much more, as in a sale. Afterwards the benchmark checks that the
stock taken equals the quantities on the order lines, the credit spent
the order totals, and each total what its lines cost.

Each system places the order the way an application on it is normally
written, which is the point of the workload:

- Postgres: an interactive transaction at READ COMMITTED that locks the
  customer and the items' stock (`SELECT ... FOR UPDATE`, in item order),
  checks in the application and writes: 7 round trips plus one per line.
  Also measured: SERIALIZABLE without locks, retried; advisory locks in
  place of row locks; and a PL/pgSQL function, one round trip, as the
  best case, which few applications use.
- MariaDB: the same interactive transaction, and a stored procedure.
  MariaDB has no `FOR UPDATE OF`, so it reads the prices in a statement
  of their own, one more round trip; locked with the stock, the price
  rows of hot items would serialise every order for them.
- Redis: a Lua script, its own way to run logic atomically.
- SQLite: a transaction begun IMMEDIATE, in process.
- TiKV: a pessimistic transaction with locking reads, TiDB's default.
- FoundationDB: an optimistic transaction in its retry loop.
- Zeta: read the prices with `get_many`, then one transaction of checked
  adds (`add(-qty, min 0)` per line's stock, `add(-total, min 0)` on the
  credit) and the order's puts: two round trips, nothing locked or
  retried. Stock and price are separate records in every system, so
  taking stock never conflicts with reading a price.

W8 is the workload that should show whether Zeta's transactions, which
cannot read and decide in between (R-TXN-1), are enough, or whether
logic they cannot express needs something more: server-side scripts,
which §1.3 rules out, or R-TXN-5's optimistic interactive transactions.
That question waits for W8's numbers. W7 stays, so results remain
comparable with earlier ones. Whether W8 counts for R-PERF-1 is the
owner's call; it is [PROPOSED] until then.


## E-0162 · 2026-12-21 · Decision · Zeta must beat Postgres on rated capacity and at a common rate

R-PERF-1 said Zeta must beat Postgres on throughput and on p99 and p99.9,
without saying under what load. Measured with a closed loop, those were
the peak throughput at one concurrency and whatever latency came with it,
which understates the tail (E-0160). The owner decided that R-PERF-1 is
now judged by two comparisons, both of which Zeta must win for every
standard workload: a higher rated capacity (R-PERF-5), and a lower p99 and
p99.9 when both run at the same rate. That rate is 80% of the lower of
the two rated capacities, so both can serve it and the comparison is of
latency, not of which one is saturated; it matches the load R-LAT-1 names.

The benchmark measures each part today (`MODE=slo:MS` for the capacities,
`MODE=rate:N` for the common rate), but does not yet run the second from
the first by itself (T-072).

## E-0163 · 2026-12-21 · Experiment · Which storage ideas to try, and the log's write path

The owner asked for storage techniques on SSDs that could make Zeta
better than any competitor, including other on-disk structures, and
asked whether a B-tree would serve better than the LSM, since Postgres
beats Zeta on some workloads. The research is in new and extended notes
under `research/`. The ranked list of what to prototype is
`proposals/ssd-storage-directions.md`. Nothing there is decided.

The main findings:
- **The measured gaps come from the engine's build, not from the choice of
  an LSM.** Zeta's gaps to Postgres and RocksDB come from how its engine
  is built and from the log's file system:
  - compaction stalls, with one compaction at a time and output files cut
    by size only;
  - the scan path;
  - no compression;
  - a first-in-first-out cache;
  - a point read of a blob value reading its whole 32 KiB region;
  - fsyncs through btrfs.
- **The out-of-place B-tree is the one structural rival with strong
  evidence.** LeanStore wrote B-tree pages out of place, grouped by
  expected death time and compressed, and brought total write
  amplification down from 4.7 to 0.6 (PVLDB 2026). It should be measured
  against an LSM that has the cheap fixes, not against today's. Reversing
  Q-5 (E-0046) would need that contest first.
- **Direct writes into pre-zeroed segments cut the log's device writes
  2.5-10×.** A prototype wrote 1.9-2.8 KB to the device per 1.2 KB record,
  against 5.3-6.8 KB for buffered writes on ext4 and 12-28 KB on btrfs
  (BENCHMARKS.md, "Raft log write path"). ScyllaDB's commit log does the
  same. On this VM a flush costs about 1 ms whatever the method, so the
  latency effect, and that of overlapping durable writes, needs a drive
  with power-loss protection.
- **The method matters as much as the numbers.** Another session was
  running builds and tests on the same host during the first matrix. A
  check of the VM alone did not see that, because those builds ran
  natively on macOS. The runner now also checks the host's processes and
  disk.

A Codex branch had tried a log-structured engine (`codex/storage-engine-experiments`).
It was not promising: with its persistent index, overwrite throughput was
about half of Zeta's, and p99.9 was 94-267 ms against 13-17 ms. Its gain
in bytes written came from keeping values in the journal, which E-0102
had rejected. The owner does not trust that branch, so its figures are
treated as unverified. Only the 32 KiB region read is confirmed, in the
code.

## E-0164 · 2026-12-21 · Discovery · Point reads of blob values read only the value

**Context.** In-process benchmarks against RocksDB (BENCHMARKS.md,
"Storage engine against RocksDB and Bf-Tree") put Zeta's point reads of
1 KiB values at 131 k/s on one thread, against 274 k/s for RocksDB and
311 k/s for RocksDB with blob files. Small values, which sit inline in
the runs, were level with RocksDB. Every point read of a blob value read
and cached the whole 32 KiB region around it, so a uniform read load read
32 times the bytes it served and filled the cache with neighbours nobody
asked for.

**Change.** A point read uses a region only if the cache already holds
it, and otherwise reads and caches the value alone. Scans still read
whole regions, since values of neighbouring keys usually sit next to each
other in one blob file.

**Result.** Point reads of 1 KiB values rose from 131 k to 362 k/s on
one thread and from 386 k to 857 k/s on four, with p99.9 falling from
94 to 13 µs. The other operations did not change.

**Tried and dropped.** Scans reading a region only when the next entry's
value lies in the same one made no measurable difference on the RAM
disk.

## E-0165 · 2026-12-21 · Decision · Values reaching the bottom are rewritten in key order

*Reversed by E-0172: the rewrite and compaction parts are removed.*

**Context.** With values in blob files (E-0102), a scan of 1 KiB values
ran at 9 k scans of 100 per second against 13 k for RocksDB, which keeps
them inline. A profile put 86% of a scan in fetching values. Each flush
writes its memtable's values to a file of its own, and compaction only
copies pointers, so after random writes neighbouring keys' values lie
in as many files as there were flushes: about 16 for 1 GiB of data, and
one read for each. Keeping 1 KiB values inline (an experiment, threshold
raised) gave 16 k scans, but overwrites fell from 1.0 M/s to 460 k/s and
write amplification rose from 1.3× to 3.5×.

**Decision.** A compaction into the bottom of its key range rewrites,
in key order and into its own blob file, the values that come from the
level above (those in files no input from the output level points into).
Values already at the bottom stay where they are, so each value is
rewritten once: at most one extra write per value, where inline values
are rewritten at every level. The rewrite reads each source file in
256 KiB chunks. Such a compaction is split into key-range parts, one
per 64 MiB of values up to 4, which idle background workers take from a
queue; the compacting worker runs any part nobody took, so it never waits
for a part that no one runs (the simulator has no other worker).

**Result.** 1 M keys of 1 KiB, in process on a RAM disk, medians of 3
runs, against the build before: scans 9 k → 12 k/s (RocksDB 13 k; single
runs reached 16-20 k, depending on how much was left in level 0), write
amplification 1.3× → 2.3× (RocksDB 3.7×), load and overwrite about 2-3%
slower and still a third faster than RocksDB, point reads unchanged.
Without parts, the extra rewriting slowed overwrites to 619 k/s, as the
single compaction fell behind and pacing held writers back.

**Tried and dropped.** Splitting every compaction into parts: with
128 B values it made overwrites 6% faster but cut smaller runs, and
reads were slower. Parts apply only to compactions that rewrite values.

**Still open.** The numbers vary run to run with how many level-0 runs
remain when the benchmark settles; a canonical settled shape would make
the comparison steadier.

**Review follow-up (same day).** A fresh review of the change found that a
corrupt pointer could panic in the sorting read and leave the
compaction waiting forever for its part; the read now returns a
corruption error, and a part that panics records an error. The budget
for relocating garbage was given to each part whole, four times the
bound; parts now share it. Values in files that runs at or below the
output level point into are no longer rewritten, so values already
sorted at the bottom stay put. New tests cover parts taken by several
workers at once.

## E-0166 · 2026-12-21 · Discovery · Freeing replaced versions in the background

**Context.** Zeta's worst write in the in-process benchmark was 8-15 ms
with 128 B values, against 0.3 ms for RocksDB. Timing each step of a
write showed the time inside the commit, once per memtable. The writer
holds a read view of the state, and when a flush has installed meanwhile,
dropping that view dropped the last reference to the flushed memtable,
so the writer freed its 440 thousand entries: about 6 ms. Removed runs
and blob files cost the same way: the last close of a deleted file frees
its data, up to 4 ms.

**Change.** Every version that is replaced goes on a list, and background
work frees those that nothing else holds any more. At most 64 wait;
beyond that, the thread that replaces a version frees what it can.

**Result.** The worst write with 128 B values fell from 15.4 ms to 5.5 ms
over three runs, and in most runs to 0.1-2 ms. One spike of about 4 ms
per run remains with 1 KiB values, inside the buffering of a batch's
inserts (copying into a fresh 1 MiB chunk); it was not traced further.

## E-0167 · 2026-12-21 · Discovery · Value-only point reads slowed a server whose data fits in its cache

**Context.** The full-system benchmark (W1-W5, W7 against Postgres, 3
interleaved rounds; BENCHMARKS.md, "Against Postgres after the engine
work") showed this session's build 4-11% slower than the build it
started from on W2-W7, though the engine had gained in process. W4
fell from 8.3 k to 7.4 k requests per second, behind Postgres's 8.0 k.

**Cause.** E-0164 made a point read of a blob value read the value
alone. In process, with 1 GiB of values and a 256 MiB cache, that
avoided reading 32 times the bytes. In the server benchmark all 200 MB
of values fit in the 1 GiB cache: reading whole regions had cached
everything after one read per 32 values, while reading values alone
needed one read per value, so the cache stayed cold for longer.

**Change.** A point read reads whole regions until the cache first has
to evict, and values alone after that. Measured over 3 interleaved
rounds of W2-W5 (single node): the starting build, this change, and
this change without the bottom-level rewrite of E-0165 are within noise
of each other (W2 34.5 k / 34.7 k / 33.5 k, W4 8.2 k / 8.1 k / 8.2 k).
So the rewrite costs the server nothing visible, and the in-process gain
of E-0164 stays (point reads of 1 KiB values 319 k/s on one thread).

**Lesson.** An engine change has to be measured in the server as well:
the in-process harness keeps far more data than cache, the server
benchmark far less.

## E-0168 · 2026-12-21 · Discovery · Block cache shards were the index scan's bottleneck

**Context.** Zeta and Postgres were level on W4, the index range scan of
100 records (8.2 k against 8.0 k requests per second), the one workload
without a clear lead. A profile of a native server under W4 (`sample`)
found 7,381 of 7,390 samples of threads blocked on a lock in the block
cache's 16 shard mutexes: each request makes about 300 cache lookups
(the run blocks and the value for each record), some 7 M a second.

**Change.** Up to 128 shards, at least 4 MiB each, so a small cache
(tests) keeps shards big enough for a 32 KiB blob region; the shard is
picked from a multiplied hash. Reader-writer locks per shard did as well
for throughput (a hit changes nothing in a first-in, first-out cache)
but were not kept: more shards is the simpler change.

**Result.** W4 on a native single-node server (10 cores, RAM disk, 64
clients), 3 interleaved runs each: 26.1-26.5 k → 28.6-29.0 k requests
per second (+9%), p50 2.4 → 2.1 ms, but p99 5.3 → 7.0-7.5 ms: with the
locks gone, requests queue elsewhere. Not yet measured in the 2-CPU
containers of the comparison with Postgres.

## E-0169 · 2026-12-21 · Decision · Memtables filter point reads by key hash

**Context.** A point read looks in the active memtable and each frozen
one before the runs, taking each one's read lock and searching its
tree. In a workload that reads settled data, nearly all such probes
miss. The index scan of W4 makes about 100 point reads per request, so
up to five memtable probes each.

**Change.** Each memtable has a filter over the hashes of the keys
written to it: one 64-bit word per key chosen by the hash, two bits set
in that word, a bit per 16 bytes of the memtable's budget (4 Mi bits,
512 KiB, for 64 MiB). Writers set bits before the commit's sequence
number is published with release ordering, so a reader that sees a
commit sees its bits. The key's hash is the one the runs' filters use,
computed once per lookup.

**Result.** Native single node, 3 interleaved runs of 10 s: W4 28.4-29.0
k → 30.3-31.3 k requests per second (+7%); W1 (point reads by primary
key) unchanged at 222-225 k, as the load generator on the same machine
limits it.

## E-0170 · 2026-12-21 · Dead end · A cache-line-blocked bloom filter gained nothing measurable

**Context.** In a profile of the index scan (W4), the run point lookup
was the largest CPU cost, and its bloom filter probes 7 bits spread over
the whole filter, each a possible cache miss and a division.

**Trial.** A filter of 512-bit lines, aligned to cache lines, where the
hash picks a line by multiplication and all 7 bits fall in that line
(the run format would have gone to 3). False positives at 10 bits a key
stay under 2%.

**Result.** Native W4, 3 interleaved runs: 30.8-31.1 k against 31.0-31.2
k requests per second; in process, 4 M keys of 128 bytes, point reads
from 4 threads 790-875 k against 846-869 k. Within noise, so the format
was left as it is. The probes were not the cost: most of the time
attributed to the lookup is the block search's key comparisons and the
binary search of the block index, whose first keys are separate heap
allocations.

## E-0171 · 2026-12-21 · Decision · Search a run's block index by key heads

**Context.** After E-0170 showed that the bloom filter's probes were not
the cost of a run lookup, the binary search of the block index stood
out: each step compared against a block's first key, a heap allocation
of its own, so a lookup in a run of thousands of blocks took a dozen
cache misses before it read a block.

**Change.** When a run is opened or written, the engine computes the
prefix all its blocks' first keys share and, for each block, the 16
bytes after it as a big-endian number padded with zeros, in one array.
A search compares those numbers and falls back to whole keys only when
two are equal; a key outside the shared prefix is searched as before.
Heads that differ order the keys as their bytes do, as in the memtable
(E-0100's inline key heads). Nothing on disk changes. A randomized test checks
the search against a search of whole keys.

**Result.** In process, 4 M keys of 128 bytes, 3 interleaved runs each:
point reads 302-311 k → 359-366 k a second on one thread (+18%) and
881-897 k → 1,003-1,019 k on four (+14%, against RocksDB's 848 k on this
data); scans of 100 keys 39-43 k → 44.5-45.5 k.

The same change follows the review of E-0167-E-0169: a cache too small
to hold a block now counts as full, so point reads stop reading regions
they cannot keep, and the write view of `replace_all` makes its
memtable with the smallest filter.


## E-0172 · 2026-12-21 · Reversal · Level 0 batches by cost; scans read spans instead of values rewritten in key order

Reverses E-0165.

**Context.** After E-0164-E-0171, Zeta still trailed RocksDB on write
amplification at both value sizes measured: 4.4× against 3.1× with 128 B
values, and 2.2× against 1.5× (RocksDB with blob files) with 1 KiB ones.
At 1 KiB the cause was E-0165's own rewrite of values into key order,
which also cost a worst write of 4-6 ms and 21% more disk. At 128 B,
RocksDB's compaction statistics (`rocksdb.stats`, now printed under
`ENGINE_TRACE`) and a trace of Zeta's compactions gave the cause. Both
engines flushed about the same bytes (1.2-1.3 GB), but Zeta's
compactions wrote 3.8 GB against RocksDB's 2.3 GB. Zeta's level-0 runs
were 36 MB from a 64 MiB memtable, since the memtable counts 144 bytes
of overhead per entry, against RocksDB's 55 MB. So Zeta compacted level 0
after 145 MB, and each time rewrote a level 1 larger than the batch.
At this size both engines have the same two-level shape, so RocksDB's
bottom-up level sizing (T-076's guess) was not the difference.

**Decisions.**
- **Level 0 compacts by cost.** It is merged into level 1 once it has
  at least 4 runs that hold, counting the blob bytes they point to, twice
  what level 1's runs hold, or once it has 12 runs. Each byte of level 0
  costs `1 + level 1 / level 0` bytes written, so small values now wait
  for a batch larger than level 1. Runs of pointers to large values are
  small beside their data and still go at 4. Pacing starts at 24 runs
  (twice the cap) and writers stall at 36, RocksDB's stop trigger.
- **No value is rewritten for order.** The rewrite and the compaction
  parts it needed are removed. Each flush already writes its blob file
  in key order, so a scan finds the values one file holds for its keys
  next to each other. Once the cache is full, a scan reads 8 KiB from a
  value onwards, uncached, and its cursor keeps the last span or region
  it read from each of up to 32 files. A profile of scans without the
  rewrite had shown them spending most of their time copying whole
  32 KiB regions; spans of 4 and 16 KiB scanned slower than 8.
- **Values are not cached once the cache is full.** A point read then
  reads the value alone, as before, but no longer inserts it. Caching
  1 KiB values evicted the run blocks that every read needs.
- A point read that misses the cache parses its block where it was
  read, without a copy.

**Tried on the way.** A level-0 trigger by bytes alone (512 MiB) gave
3.0× at 128 B, but then runs of pointers never reached the trigger and
eight of them stayed at rest, which cost point reads of 1 KiB values a
third. A cap of 8 runs left 128 B at 3.4×. With the old pacing threshold
of 8 runs, larger batches slowed overwrites by a third, since writers
were paced while level 0 filled.

**Result.** In process on a RAM disk, 3 interleaved rounds, medians,
against the build before (E-0171) and RocksDB's three shapes
(`bench-results/engines-20261221b.jsonl`). Throughput is per second,
followed by p99 latency:

| | E-0171 | E-0172 | RocksDB | RocksDB blob files | RocksDB universal |
|---|---|---|---|---|---|
| 1 KiB load | 962 k | **1,020 k** | 722 k | 747 k | 720 k |
| 1 KiB overwrite | 927 k | **994 k** | 667 k | 713 k | 661 k |
| 1 KiB get, 1 thread | 340 k (9.9 µs) | **426 k** (9.1) | 296 k (5.0) | 330 k (5.1) | 300 k (5.6) |
| 1 KiB get, 4 threads | 950 k (10.4) | **1,229 k** (7.0) | 873 k (8.8) | 961 k (7.5) | 879 k (8.5) |
| 1 KiB scan of 100 | 12 k (172 µs) | **20 k** (55) | 13 k (136) | 8 k (123) | 15 k (76) |
| 1 KiB write amplification | 2.2× | **1.3×** | 3.8× | 1.5× | 3.5× |
| 1 KiB on disk | 1,258 MiB | 1,040 MiB | 1,179 MiB | 1,730 MiB | **1,015 MiB** |
| 1 KiB worst write | 4.1 ms | **0.1 ms** | 0.2 ms | 0.2 ms | 0.3 ms |
| 128 B load | 1,607 k | **1,647 k** | 942 k | 934 k | 957 k |
| 128 B overwrite | 1,449 k | **1,622 k** | 891 k | 881 k | 841 k |
| 128 B get, 1 thread | **358 k** | 356 k | 292 k | 288 k | 278 k |
| 128 B get, 4 threads | 1,000 k | **1,005 k** | 869 k | 872 k | 873 k |
| 128 B scan of 100 | **45 k** | 42 k | 28 k | 27 k | 20 k |
| 128 B write amplification | 4.4× | **3.0×** | 3.1× | 3.1× | **3.0×** |
| 128 B on disk | **807 MiB** | 858 MiB | 821 MiB | 821 MiB | 1,154 MiB |
| 128 B worst write | 1.1 ms | 0.8 ms | **0.3 ms** | **0.3 ms** | **0.3 ms** |

The E-0172 column is the build after the review below (label `e161r`;
`e161` is the build before it). Zeta now leads every throughput figure.
What it still trails is tail latency: the p99 of a single thread's
first pass of point reads over 1 KiB values (9.1 µs against 5.0; on a
second pass, once the blocks are cached, 4.7 µs against 5.6), and the
worst write with 128 B values (0.5-1.3 ms against 0.3).

**Review follow-up (same change).** A fresh review found no wrong data
served, and these, fixed here:
- Once the cache was full, no blob value was cached again, so a hot set
  of values would be read from the disk on every read. A value is now
  cached on its second miss, remembered by a doorkeeper (a bitmap of
  recent misses, as in TinyLFU, cleared after as many misses as the
  values' share holds), and values may take at most an eighth of each
  cache shard. Uniform reads admit few values; it cost them about 5% on
  the RAM disk, where a missed value costs a microsecond. On an SSD,
  where it costs tens, keeping a hot set cached matters more, which the
  RAM disk cannot show (T-080).
- Values crossing a region boundary were no longer cached even with
  room to spare; they are again.
- A scanning cursor kept values read alone in its list of recent reads,
  pinning up to 1 MiB each; it keeps only spans and regions now, at
  most 1 MiB per cursor.
- Reverse scans read spans forward and gained nothing; spans now follow
  the scan's direction.
- Regions are 8 KiB instead of 32: the first pass of point reads, which
  reads regions until the cache fills, had its p99.9 fall from 24 to
  10-16 µs, with scans unchanged.

New tests: corruption is detected on every read path past a full
cache, scans in both directions included; and the level-0 rule waits
for 12 small runs over a large level 1 but compacts 4 over an empty
one.

**Tests.** The test of blob reads per scan now checks that a scan of 200
keys from 20 flush files reads at most 50 times (one read per value
would be 200). The test of compaction parts became a test of several
workers compacting blob values under a writer. The deletion test
spreads its deletes over 12 memtables, since runs of tombstones are
small beside the data and wait for the cap. The crash test's bound on
level 0 follows the new stall limit. The pacer's tests keep the same
pressures, scaled to the new threshold.

## E-0173 · 2026-12-21 · Decision · Search blocks by key heads; let scans trigger level-0 compaction

**Context.** With data that fits in the block cache (1 M keys of
128 bytes), Bf-Tree, a B-tree, served point reads faster than Zeta
(944 k against 763 k a second on one thread) and RocksDB served scans of
100 keys faster (37 k against 29 k). A profile of Zeta's point reads
showed `memcmp` in each block's binary search as the largest cost. Its
scans merged the 5 small level-0 runs that E-0172's larger batches
leave waiting at rest, over data the overwrites had doubled.

**Change.** A block, when parsed, keeps the length of the prefix its
keys share and, for each key, the 4 bytes after it as a big-endian
number padded with zeros; a search compares those and reads whole keys
only on a tie, as the block index has since E-0171. Nothing on disk
changes. Eight-byte heads were faster with the data in the cache but
cost 2-4% past it, since cached blocks hold 5% fewer entries; four
bytes kept most of the gain and lost little of that.

Each run counts the scans that opened a cursor on it while level 0 held
two runs or more (one run costs a scan nothing a merge would save).
Once those counts, at 4 KiB each (about the block a scan reads to
seek), reach the bytes of level 0 and level 1, level 0 is merged, as
LevelDB compacts a file after a budget of seeks. Each merge is paid for
by scans before it runs, so the work is bounded by the reads. With few
scans the usual triggers act first; with many, level 0 can merge at 2
runs, which is the trade intended: scans that keep paying for small
runs are worth one rewrite of the level 1 they overlap.

This makes compaction depend on reads as well as writes, which SPEC §5
option (a), decided in E-0046, does not foresee: it would pace
compaction per batch of writes (still to do). A fresh review raised it.
It needs the owner's decision (TODO T-081); it stays on this branch
as a trial.

**Result.** In process on a RAM disk, runs not disturbed by other load
on the machine (3 of 5 rounds were):

| | E-0172 | E-0173 | RocksDB | Bf-Tree |
|---|---|---|---|---|
| 1 M × 128 B get, 1 thread | 743-771 k | 883-918 k | 473-479 k | 944-1,006 k |
| 1 M × 128 B get, 4 threads | 2.43-2.60 M | 3.05-3.07 M | 1.42-1.65 M | 2.95 M |
| 1 M × 128 B scan of 100 | 28-29 k | 41-42 k | 37-38 k | 60 k |
| 1 M × 1 KiB get, 1 thread | 417-428 k | 453-476 k | | |
| 4 M × 128 B get, 1 thread | 336-356 k | 345-348 k | | |
| 4 M × 128 B get, 4 threads | 969-1,002 k | 968-989 k | | |

Bf-Tree still leads on one thread's point reads and on scans with the
data in memory, and writes 6.4 times its data to Zeta's 1.6.

New tests: a randomized check that a block's head search finds what a
search of whole keys finds; and that scans compact level 0 after more
than one scan, that without scans it stays, and that scans over a single
run bank nothing for later (the test fails if they do). The review also
found the cache under-counting a parsed block's struct and its spare
capacity; it now counts both, instead of copying the offsets to trim
them.

The same work measured a hash-log store (`hashlog` in the engine
benchmark: every key in memory, values in an append-only log). Its
point reads beat Zeta's when the data exceeds the cache (557 k against
354 k a second, 4 M × 128 B), since it reads only the value, but it
writes slower (overwrites 318-514 k, with pauses up to 347 ms from its
collector), scans slower (13-18 k), and must hold every key in memory,
so it is a reference point, not a direction.

## E-0174 · 2026-12-21 · Dead end · Prefix-compressed run blocks, for hashed keys

**Context.** The denser block format of the proposal (A14, from the
B-tree paper and RocksDB's blocks) has two halves: search heads, done in
E-0171 and E-0173, and storing less on disk. Every entry stored its
whole key and a fixed 17-byte header.

**Trial.** Each entry stored how many bytes its key shares with the
previous key in its block, the rest of the key, and its lengths as
varints (run format 3). A block read from disk was expanded into the
usual in-memory layout, so searches, cursors and the cache were
unchanged. The code is on the branch `trial/prefix-blocks`.

**Result.** In process on a RAM disk, interleaved with E-0173 (2 runs
each, a busy machine): disk 326 → 307 MiB with 1 M keys of 128 bytes
and 858 → 779 MiB with 4 M, but 1,040 → 1,029 MiB with 1 KiB values,
whose values are in blob files; write amplification 1.6 → 1.5x and
3.0 → 2.9x; loads 2% slower; point reads on one thread with the data in
the cache 7% slower (898-923 k → 841-847 k), as each block read is
expanded; other reads unchanged.

**Why not kept.** The benchmark's keys are hashed, as the server's
primary keys are, so neighbours share about 6 bytes and the saving is
small, while reads pay. Keys with long shared prefixes (secondary
indexes, keys within a table) would gain more; RocksDB also keeps
blocks compressed in its cache, which holds more data per byte but
decodes on every read. Revisit when such keys are measured (T-082).

## E-0175 · 2026-12-21 · Decision · One read path for large values

**Context.** Since E-0164 a large value could be read three ways: from
an 8 KiB region of its blob file held in the block cache, a mode that
lasted only until the cache first had to evict; from an uncached span
(scans); or alone (point reads), cached on its second miss. The region
mode served short benchmarks well, as their data fitted in the cache
until it filled, and then switched off for good, so a long-running node
never used it. It cost a flag on the cache, a region key space and a
second code path to test.

**Decision.** Regions are gone. A value the cache holds is served from
it; otherwise a point read reads the value alone and caches it on its
second miss, and a scan reads a span of 8 KiB from the value on, in its
direction, uncached. A block too large for its cache shard is not
cached, where before it marked the whole cache full.

**Measured** on Linux (a container with 1 GiB of memory, so data beyond
the caches costs device reads; 3 rounds, medians), 1 M keys of 1 KiB:
load 794 → 838 k/s, overwrite 713 → 749 k/s, point reads 178 → 185 k/s
on one thread and 626 → 604 k/s on four, skewed reads on four threads
882 → 855 k/s, scans 5.4 k/s both, the same device bytes per read. Every
difference is within the runs' spread; with 4 M keys of 128 B, which
have no blob values, results were the same.

## E-0176 · 2026-12-21 · Decision · Align run blocks to pages; benchmark on Linux with jemalloc

**Context.** E-0164-E-0174 were measured on a RAM disk, where the page
cache held every byte and a miss cost about a microsecond (T-083). On a
device, with the page cache bypassed (macOS) or capped (a Linux
container with 1 GiB of memory), Zeta read 4-16 times as many device
bytes as RocksDB per point read and per scan. Three causes showed up.

**Unaligned blocks.** Blocks were cut at the first entry that took them
past 4 KiB and laid end to end, so most straddled two pages, and a
block read cost two page reads (on macOS, whose pages are 16 KiB, often
a 16 KiB read). Blocks now stay within 4 KiB (an entry that would
overflow starts the next block, a larger one gets a block of its own)
and each starts on a 4 KiB boundary of its file, zeros filling the gap,
as RocksDB's `block_align` does. Runs written before stay readable:
the index check accepts a gap of 0-4095 bytes between blocks. The run
format number stays 2, so a binary from before this change refuses an
aligned run as a corrupt index; Zeta is unreleased, so nothing depends
on that. Padding costs little, because values of 512 bytes or more go
to blob files and run entries stay under about 600 bytes unless keys
are long (with 128 B values, 1% of disk); entries of 2-4 KiB, possible
only with long keys, would waste up to half of each block.

**The benchmark's allocator.** engine-compare ran Zeta on glibc's
malloc, while the server uses jemalloc (E-0106). glibc's per-thread
arenas kept the block cache's freed blocks: Zeta's memory grew from
300 to 746 MiB over the read passes with a 256 MiB cache, against 446
MiB on jemalloc (and 341 MiB with one glibc arena, which halved
4-thread reads). Under a memory limit those bytes come out of the page
cache, so every Linux comparison overstated Zeta's device reads.
engine-compare now allocates with jemalloc, and the Linux script
preloads jemalloc for RocksDB's C++ allocations, as RocksDB is commonly
deployed.

**Measured** on Linux (a container with 1 GiB of memory and 4 CPUs,
jemalloc, 3 interleaved rounds against the build before):

| | before | aligned |
|---|---|---|
| 4 M × 128 B: device bytes per point read | 6.3-6.6 KiB | 4.0-4.2 KiB |
| point reads, 4 threads | 473-530 k/s | 553-606 k/s |
| skewed reads (90% to 10% of keys), 4 threads | 477-542 k/s | 581-657 k/s |
| overwrites | 1.48-1.56 M/s | 1.52-1.71 M/s |
| 1 M × 1 KiB: device bytes per scan of 100 | 241-256 KiB | 125-172 KiB |
| skewed reads, 4 threads | 1.02-1.03 M/s | 1.12-1.27 M/s |
| overwrites | 686-742 k/s | 693-732 k/s |

With 128 B values the aligned build's rounds ended with level 0 holding
runs and the build before's with it empty, which made absent-key reads
(0.9-1.0 M/s against 2.7-2.8 M/s) and scans (9-10 k/s against 16-18 k/s)
look worse. Against a round of the build before that ended with level 0
holding runs as well, the aligned build was better on every read: point
reads 155-172 against 137 k/s (8.4 KiB a read from the device), scans
9-10 against 8.3 k/s, absent keys 0.9-1.0 against 0.8 M/s (T-085). On a
RAM disk alignment changed nothing (writes 1.59-1.78 M/s against 1.60
M/s, point reads 381-386 k/s against 371-385 k/s) and disk grew 1%.

**Tried and dropped: a lower level-0 cap.** More level-0 runs mean more
filter checks and more cursors per scan, so the cap of 12 (E-0172) was
tried at 8 and 4. At 8, with or without alignment, overwrites of 128 B
values fell from 1.56-1.76 M/s to 0.90-1.22 M/s, as each level-0 merge
rewrites level 1, and reads were no better; at 4, overwrites fell to
0.68 M/s with 4.4x write amplification. The cap stays at 12.

**Re-validated on the device (T-083).** E-0172's reversal of the
key-order value rewrite holds: on Linux with 1 KiB values the rewrite
loaded 20-35% slower, wrote 2.3x against 1.3x, and its scans read 595
KiB from the device against 253 KiB. E-0174's rejection of
prefix-compressed blocks holds for hashed keys: 9% less disk, and the
same or slower point reads (4-thread reads 15% slower with 128 B).

## E-0177 · 2026-12-21 · Decision · Run and blob files are read without the kernel's readahead

**Context.** After E-0176, Zeta still read several times RocksDB's
device bytes per scan on Linux. Counting the bytes the engine asked for
against those the device delivered (1 GiB container, 4 M keys of
128 B) showed the kernel reading ahead: a scan asked for 72 KiB and the
device read 149 KiB; with 1 KiB values, 164 against 269 KiB. A cursor
reads a block, then the next ones, which the kernel takes for a
sequential read of the file and reads ahead of, by up to 128 KiB, in
every run and blob file a scan touches. Zeta's cursors already read
ahead by as much as they will visit, so the kernel's readahead was
waste, and under a memory limit it pushed useful pages out of the cache.
RocksDB turns it off for its table files (`advise_random_on_open`).

**Decision.** The `Vfs` file trait has a hint, `advise_random`, which
does nothing by default and in the simulator. The server's `Vfs` passes
`POSIX_FADV_RANDOM` on Linux and `fcntl(F_RDAHEAD, 0)` on macOS (through
`nix`, which wraps it safely; `rustix` does not). The engine gives the
hint for every run and blob file it creates or opens. The Raft log is
read sequentially and keeps the kernel's readahead.

**Measured** on Linux (a container with 1 GiB and 4 CPUs, jemalloc, 3
interleaved rounds, medians, against the same build without the hint):

| | without | with |
|---|---|---|
| 4 M × 128 B: point reads, 4 threads | 568 k/s | 718 k/s |
| device bytes per point read | 4.2 KiB | 2.0 KiB |
| scans of 100 | 9 k/s (148 KiB) | 12 k/s (44 KiB) |
| point reads sampled during the overwrite | 467 k/s | 535 k/s |
| 1 M × 1 KiB: point reads, 4 threads | 581 k/s | 751 k/s |
| skewed reads, 4 threads | 868 k/s | 1,200 k/s |
| scans of 100 | 5 k/s (268 KiB) | 8 k/s (80 KiB) |
| overwrites | 959 k/s | 990 k/s |

Read tails fell with the bytes: point reads' p99 on one thread with
128 B values went from 41 to 16 µs. Writes did not change.

## E-0178 · 2026-12-21 · Decision · The Pebble harness is removed

Pebble was added to the engine comparison (E-0176) to learn from it.
On Linux it trailed RocksDB and Zeta almost everywhere, often by
several times (BENCHMARKS.md; research/pebble.md, section 9), so as a
reference point it adds nothing RocksDB does not, and keeping a Go
harness in step with the Rust one costs effort on every benchmark
change. Its harness and build script are removed; its recorded results
and the research note stay. What Zeta takes from Pebble's design
(research/pebble.md, section 10) is unaffected: those ideas never
depended on its measured speed.

## E-0179 · 2026-12-21 · Reversal · Reads no longer trigger compaction

Reverses the second half of E-0173, which let scans set off a level-0
merge once they had paid its cost, as LevelDB does for seeks. Measured
on Linux past the page cache (2 rounds, with 4 M keys of 128 B), the
trigger made scans after the writes 22% faster (12.2 k against 9.9 k a
second) but rewrote 0.7x the data while only reads ran, taking write
amplification from 2.3x to 3.0x, above RocksDB's 2.9x. Scans during
writes, point reads and writes gained nothing. With 1 KiB values it
bought 6% for 0.1x. The benchmark had not counted those writes, so the
gain looked free.

It also made reads a second source of compaction debt, which SPEC §5
(option (a), E-0046) does not provide for, and a merge started on an
idle engine can still be running when writes resume, so no guard at
its start bounds what it costs writers. RocksDB removed LevelDB's seek
compaction in 2014 for similar reasons: it suited spinning disks,
complicated hot code paths and no one used it
(https://github.com/facebook/rocksdb/blob/v9.0.1/HISTORY.md, "We
removed seek compaction as a concept from RocksDB"). Pebble keeps a
sampled read trigger (research/pebble.md).

Only writes trigger compaction again. The scan gap to RocksDB with
small values is level 0's run count, which this did not change for
scans during writes. If reads should trigger work again, the designs
to try are a merge that is abandoned as soon as write debt appears, or
one that merges level-0 runs only with each other, leaving level 1 to
write-paced compaction. Block heads, the first half of E-0173, stay.

## E-0180 · 2026-12-21 · Reversal · No stored procedures in the SQL targets

E-0161 measured W8 on Postgres and MariaDB a second way, as one call to
a stored procedure, and E-0159 ran MariaDB's W7 transfer as one. The
owner ruled both out: applications keep this logic in their own code,
not in the database, so a procedure measures a case almost nobody runs
and flatters the SQL systems by saving the round trips their users
actually pay. Both now use interactive transactions only: MariaDB's
transfer takes four round trips (begin, one UPDATE that moves the amount
between both accounts in key order, the INSERT, commit), and W8 keeps
Postgres's lock, serializable and advisory styles and MariaDB's lock
style. Postgres's W7 transfer is still a single statement, not a
procedure; whether it should become an interactive transaction too is
open (T-072).

## E-0181 · 2026-12-21 · Reversal · Postgres's W7 transfer is an interactive transaction

E-0076 ran a Postgres transfer as one statement, a CTE that updates
both balances and inserts the transfer row: one round trip. It is the
fastest form Postgres has, but few applications could write it, so it
flattered Postgres just as the stored procedures of E-0180 did. At the
owner's request the transfer is now what MariaDB's is: begin, one UPDATE
that moves the amount between both accounts (locked in index order, so
opposite transfers cannot deadlock, and refused by the CHECK on an
overdraft), the INSERT of the transfer, commit; four round trips, with
the connection held for the whole transaction. The W7 numbers in
BENCHMARKS.md predate this and are to be measured again.

## E-0182 · 2026-12-21 · Reversal · Redis is measured on one node only

The benchmark ran Redis a second way, a primary and two replicas with
every write followed by `WAITAOF 1 1`, so that an acknowledged write was
fsynced on two of three nodes like Raft's majority. The owner dropped
it. Redis's replication is asynchronous and its failover is not
consensus: a promoted replica can lose writes `WAITAOF` acknowledged, so
the setup never matched Zeta's guarantee, and it measured mostly the
extra round trip. It also ran with 64 connections against the single
node's 8, which made the two disagree on write throughput for reasons
unrelated to replication. Redis stays in the comparison as one node with
`appendfsync always`; the `--redis-waitaof` option is gone with it.

## E-0183 · 2026-12-21 · Decision · Three opt-in durability modes, to be measured first

Affects: R-STOR-3, R-HA-1, Q-26, Q-24.

The owner wants Zeta to offer the trade other systems offer: Postgres
run with asynchronous standbys, quorum systems that count a write as
durable once it is replicated in memory. The proposal
(proposals/durability-modes.md) describes three modes beside the
default: `replicated` (a majority holds the write in its page cache,
fsynced within a bound), `async` (the leader acknowledges under its
lease and replicates behind) and `memory` (never fsynced, a replicated
cache), all opt-in per keyspace, with Raft's term and vote fsynced in
every mode because forgetting a vote can elect two leaders.

Two findings shaped it. Acknowledging from the page cache rather than
process memory costs microseconds and survives the failure most likely
to hit every replica at once, a crash on the same log entry, since
replicas apply deterministically with assertions on. And `async` keeps
the cluster correct only if reads see committed state alone, versions
are never reused after a lost write, cross-range transactions still wait
for a majority, and the leader acknowledges only under its lease; a
leader without a lease would take writes beside its successor during a
partition.

The plan is to measure before building: tmpfs directories stand in for
`replicated` and `memory`, one voter with two learners for `async`. The
design questions stay open until the owner answers them.

## E-0184 · 2026-12-21 · Decision · The memory-only mode is deferred

Affects: E-0183, Q-26.

The owner set the memory-only mode of E-0183 aside: it may come later,
and then as an entirely ephemeral cluster that writes nothing to disk,
not even the Raft log, rather than a keyspace mode that writes and never
fsyncs. Its restarted nodes would rejoin as new members, since they
cannot remember their votes. Work goes to `replicated`
and `async`.

## E-0185 · 2026-12-21 · Decision · `replicated` durability, node-wide for now

Affects: E-0183, R-STOR-3, Q-26.

The `replicated` mode of E-0183 now exists, behind a provisional
node-wide setting (`--durability replicated`), so it can be measured
before the owner decides how a keyspace chooses it. Durable stays the
default, and the item stays [PROPOSED].

**What it does.** A second log thread does the fsyncs. The writer
reports each batch once it is in the page cache, and the replica counts
an entry as held from then on, so followers acknowledge and the leader
commits without waiting for a disk. The writer stays at most 1024 jobs
ahead of the fsyncs, and `zeta_log_unsynced_jobs` reports how far.
Three things still wait for the fsync: a ready that changes the term
or vote, a snapshot install, and the engine's freezes, which the
freeze rule keeps behind the synced log. A machine that restarts finds
out from Linux's boot id. The data directory's `BOOT` file keeps the
id, and it is rewritten only once every range has recovered, so a
process that stops during recovery starts as rebooted again.

**Raft assumes a node never forgets what it acknowledged.** A machine
that loses power does, and three changes cover it:
- The leader resends. raft-rs takes a rejection below what it believes a
  follower holds for a stale message and drops it, so the leader would
  never resend the lost entries. It now resets that follower's progress
  and probes from where the follower's log ends.
- The follower speaks up. A heartbeat's commit index comes with no
  entries to check against. After a power loss, the follower's log may
  end before it, which raft-rs treats as fatal. Or the lost writes may
  uncover another term's entries at those indexes, which the follower
  would then commit. So a follower takes a heartbeat's commit index
  only as far as an append of this term confirmed its log. Beyond that,
  it answers with a rejection naming that index, which starts the
  resend even when the leader has nothing new to send.
- A rebooted node waits before it votes. Until its leader's appends
  have confirmed its log through that leader's commit index, it neither
  votes nor campaigns. With its vote, the third node, which may never
  have had a committed entry, could be elected and overwrite it. The
  simulator found this: a write committed by the leader and one
  follower, and the leader cut off after that follower rebooted.

The fresh-agent review found the uncovered entries, and that recovery
first ended once the log was merely long enough, which those entries
also satisfy.

**The limit.** A rebooted node that has had no leader for ten election
timeouts votes again, since every machine may have restarted and the
cluster must come back. So a power loss together with the leader cut off
for that long can lose the writes the rebooted node forgot. That is two
failures at once, which `replicated` does not promise to survive.

**How it is checked.** One simulation seed in four runs `replicated`.
There, a machine loses power only while every other node is up and has
synced, which is the single failure the mode promises to survive, and
every acknowledged write must still survive. A scenario test commits a
write on the leader and one follower, cuts that follower's power, and
either keeps the leader or cuts it off. Removing the resend, the
heartbeat rule or the recovery rule makes that test fail. No test yet
builds the uncovered-entries case itself (TODO T-088).

## E-0186 · 2026-12-21 · Discovery · A leader can apply its own removal

Affects: R-REPL-4, E-0185.

A voter can be elected with its own removal already in its log but not
yet applied. That happens when the leader that proposed the removal is
lost right after committing it, before the removed voter learns the
commit index. Once the new leader applies the change, raft-rs 0.7 keeps
it as leader, and its own code marks that branch as untested. The next
commit then panics, because the leader is missing from its own progress
table. `must_hand_off` only stops a leader from proposing its own
removal; it does nothing about this case. A leader that applies its own
removal now steps down, and the remaining voters elect a leader among
themselves.

A `replicated` simulation seed found it (61, now a regression seed). The
same sequence can happen in a durable cluster when the leader crashes;
the `replicated` seeds just reached it first.

## E-0187 · 2026-12-21 · Decision · The durability setting is `ack`: `disk`, `memory`, `leader`

Affects: E-0183, E-0185, R-STOR-3, Q-26.

The owner pointed out that `replicated` is a poor name, since every
mode replicates. The modes differ in what a write waits for before it
is acknowledged, so the setting is now `ack`, and its values name that
wait. `disk` (was `durable`) waits until a majority has fsynced the
write. `memory` (was `replicated`) waits until it is in a majority's
memory. `leader` (was `async`, not built) waits for the leader alone.
The flag is `--ack disk|memory`, and the code's enum is `Ack`. The
deferred cluster that never writes to disk is called `ephemeral`, which
keeps `memory` free. Earlier entries keep the old names.

## E-0188 · 2026-12-21 · Decision · With `--ack memory`, a log behind its fsyncs paces writes

Affects: E-0185, R-LAT-4, R-STOR-3.

With `--ack disk`, a write waits for its fsync, so a disk that falls
behind slows writes by itself. With `--ack memory`, nothing slowed them
until the log was 1024 writes ahead of its fsyncs. At that point the log
writer stopped, its queue filled, and the replica thread blocked. That
stops reads, heartbeats and every other range on the thread, and it
could cost an election. The owner asked whether log fsyncs should pace
admissions in this mode too.

They now do, through the pacer that already exists. The log's lag is one
more part of a node's storage debt, next to frozen memtables and
level-0 runs. Pressure reaches 1.0 at half the bound, so pacing starts
well before the writer would stop. Followers report their lag with the
rest of their debt (a new `PeerStatus` field), and the leader paces by
its quorum's worst debt as before. With `--ack disk` the lag is always
zero, so nothing changes there.
The fresh review caught a sawtooth. The lag rises between fsyncs and
drops at each one, so pressure could cross 1.0 on every fsync, and each
dip reset the pacer to 80% of the arriving rate. The writer therefore
reports the highest lag of the last 100-200 ms, about the pacer's
adjustment period.

## E-0189 · 2026-12-21 · Reversal · `--ack memory` acknowledges from process memory; the recovery fallback stays, with a weaker promise

Affects: E-0185, E-0188, R-STOR-3, R-HA-1, Q-26. Human-approved.

**Process memory instead of the page cache.** E-0185 acknowledged a log
write once it was in the page cache, so a crash of every process at once
lost nothing. The owner asked how far `memory` could be pushed. With 64
clients (latency-bound), acknowledging from process memory, as soon as
the job is queued for the log writer, made no clear difference. With 256
clients and fsyncs at most 5 ms apart, over three interleaved passes, its
medians were higher on every write workload: W7 42.2k vs 21.8k ops/s,
W5 47.8k vs 30.9k, W8 20.6k vs 13.4k. Two of the three page-cache runs
collapsed, one of them on the read-only W1 too, so part of the gap may be
noise; no process-memory run collapsed. The owner chose process memory,
keeping the page cache as something to add later. The log writer is one
thread again, as with `--ack disk`: a job counts as written when it is
queued, and the thread writes and fsyncs batches as fast as it can. The
queue's 1024 jobs bound how far the disk lags, and pacing starts at half
(E-0188).

**Graceful stops lose nothing.** SIGTERM now waits for the log to be
durable, within five seconds, and leaves a `CLEAN` file in the data
directory. A start removes the file, durably, before acknowledging
anything; a start without one is forgetful. This replaces E-0185's
comparison of Linux's boot id: a process crash now forgets as well. A
node alone in its group, which elects itself at once, ends recovery when
it becomes leader, so its next graceful stop records itself again.

**The recovery fallback is unsafe, and stays.** With every crash now
forgetful, the simulator found (seed 13 at first, kept as seed 157) that
E-0185's fallback loses committed writes. A forgetful node gives up
recovering after ten election timeouts without a leader. When the node
that held its forgotten entries was merely down (stopped cleanly), the
forgetful node was elected with the vote of the third node, which never
had them, and overwrote a committed entry. The same hole existed with the
page cache, only reached less often. A safe rule was tried: give up only
when so many voters say they are forgetful that the rest could never
elect a leader alone. It stalled ranges for good in the simulator: when a
node lost its disk while another recovered (seed 53), and when the
forgotten entries included a member change, so the forgetful node counted
the wrong voters (seed 121). Fixing those needs learning the members
from peers and an escape for a node that never returns. The owner chose
the fallback, with the promise stated honestly: `--ack memory` can lose
acknowledged writes when a majority fails at once, at least one node
stopping uncleanly, counting a node that is down or cut off while
another recovers. With three nodes, that is one crash while another node
is down.

The simulator now injects only failures within that promise: in
`Ack::Memory` seeds no node crashes, is cut off or loses its disk while
another recovers, and a node forgets on a crash only while every other
voter is up, recovered and reachable. Disabling that gate loses a
committed entry within 32× the seeds (seed 157).

A fresh review added two points. A node recovering from an unclean stop
now reports not ready, so a rolling restart does not stop a second node
and cause the very majority failure the promise excludes. A node that
stalls also counts as down for the promise: the simulator no longer
stalls one while another recovers.

## E-0190 · 2026-12-21 · Decision · The benchmark varies only the number of connections

Affects: E-0160, R-PERF-5.

The load generator had three settings for concurrency: clients
(`--concurrency`), requests each client kept out (`--inflight`), and, for
targets whose client library multiplexes, the connections the clients
shared (`--connections`, default 8). They meant different things per
target. Postgres opened a connection per client and pipelined a client's
requests on it. MariaDB opened clients × in-flight connections. Zeta,
Redis, TiKV and FoundationDB spread every client over the same 8
connections, so 64 × 1 and 8 × 8 looked alike on the wire. A comparison
across targets therefore compared different loads, and a large cap for
the rate modes would have opened that many Postgres backends.

The owner decided that the difference between runs is only the number
of connections. `--connections N` (`CONNECTIONS` in the scripts, default
64) opens N connections to any target, each with at most one request out
at a time, as an application's pool does. In the rate modes it is also
the most requests out at once. Pipelining is no longer measured. Results
record `connections` instead of `concurrency` and `inflight`.

The default changes what Zeta, Redis, TiKV and FoundationDB were measured
with (64 connections rather than 8 shared), so their closed-loop numbers
need a rerun before they are compared with older ones.

## E-0191 · 2026-12-21 · Decision · Three standard value sizes: 128 B, 1 KiB and 16 KiB

Affects: SPEC §4.1, E-0190.

The benchmarks had used 1 KiB values only. The owner chose powers of two,
128 B, 1 KiB and 16 KiB, over a decade series (100 B, 1 KB, 100 KB). The
exact small size matters little, since keys, versions and framing add
tens of bytes to every request; 128 B fits the series and 1 KiB stays the
standard point. 100 KB was left for a separate large-value run: it is at
FoundationDB's value limit [unverified], and at a fixed dataset of 200 MiB
it would leave about 2,000 records, so a 100-record scan would move about
10 MB and measure bandwidth rather than the workload.

The dataset, not the record count, is held constant: `RECORDS` defaults
to as many records as make about 200 MiB (1,600,000 at 128 B, 200,000 at
1 KiB, 12,500 at 16 KiB). 200,000 records of 16 KiB would be 3.2 GB,
larger than a node's 2 GiB container and its cache, and reads would turn
into disk reads, a different regime from the one the other sizes
measure. A dataset that outgrows the cache is a worthwhile run of its
own.

Only W1-W5 vary the value size. The load generator sizes the values of
inserts and updates; W7 and W8 rows have their own shape, so at sizes
other than 1 KiB the scripts run W1-W5 unless `WORKLOADS` names others.
Results record `value_size`, and the report shows it per row.

## E-0192 · 2026-12-21 · Reversal · Every frame is a protobuf message; the hand-written header goes (amends E-0019)

Affects: R-WIRE-1, R-WIRE-2.

E-0019 put protobuf bodies inside our own 16-byte header (length, request
id, message type, flags). The owner asked whether the header could be
protobuf too, and decided, after a microbenchmark, that it should. A
connection is now, in each direction, one endless protobuf message
`Stream { repeated Frame frame = 1; }`: each frame is the byte 0x0A, a
varint length and a `Frame`, whose `oneof` holds a request or a response.
Nothing on the wire is encoded by hand, so any protobuf tool can read a
captured connection.

Every field moved onto the message it applies to:
- The request id is `Request.id`, echoed in `Response.id`. It is
  `fixed64`: ids are arbitrary, and a varint would grow with them.
- The only flag, NO_FORWARD, applied only to requests, so it became
  `Request.no_forward`, a named bool, rather than a flags word.
- Between nodes, `ReplicaMessage` replaces the MSG_RAFT and MSG_PEER
  types, the range in the request id and the 8-byte HLC prefix on peer
  bodies: `uint32 range` (small, so a varint), `fixed64 hlc` (always near
  2^56) and a `oneof` of the raft-rs message, carried as `bytes` because
  raft-rs encodes it with rust-protobuf, or a `PeerMessage`.
- HLC timestamps in `zeta.v1` (`Response.ts`, the read modes, the change
  feed's timestamps and the cross-range commit timestamps) became
  `fixed64`: near 2^56 a varint takes 8 or 9 bytes, so fixed is never
  larger and is cheaper to code. Plain millisecond values and wait-die
  ages stay varints. `Command.ts` in the log stays a varint, since the
  replica writes that field by hand (`join_batch`) and it is on-disk
  format, not wire.

The public `zeta.v1.Frame` holds only `request` and `response`, and
reserves fields 3 to 6. Nodes decode every frame as
`zeta.internal.v1.NodeFrame`, which repeats fields 1 and 2 and uses 3 to 6
for the replica message, the hello, the probe and the probe reply. One
`Frame` in a file importing both packages would have made the public
schema depend on internal messages, and clients in other languages would
have needed them; a superset keeps the public file self-contained while a
node still reads clients' and peers' frames as one message on one port.

Limits are unchanged: a reader takes the varint length first and refuses
a frame over 8 MiB (32 MiB on a peer connection after its hello) before
reading the body. A frame that does not decode now closes the connection;
before, an undecodable body with a valid header got an error answer, but
without a header there is no id to answer.

Evidence (microbenchmark on the owner's Mac, prost, 15 interleaved rounds
of 100,000 iterations each; variance 1-3% except for large-buffer
copies): against the old header, frames are within ±3 bytes for client
messages and up to 7 bytes smaller for Raft messages; encoding or
decoding costs 10-30 ns more per client message and 25-40 ns more per Raft
message. A hand-written custom format was 2-5x faster to encode and about
2x faster to decode, saving roughly 50-100 ns a message; most of what
decoding still costs is allocation, not parsing. FlatBuffers and Cap'n
Proto were not benchmarked. Protobuf was kept for the gRPC gateway
(R-WIRE-5), tooling and generated clients; tens of nanoseconds are
negligible next to a network hop. If decoding ever shows in a profile,
R-WIRE-1 already allows a borrowing protobuf decoder that reads the same
bytes.

## E-0192 · 2026-12-22 · Decision · Multi-node benchmarks on DigitalOcean droplets, created per session

Affects: R-PERF-1, R-PERF-5, E-0190.

Local benchmarks run every node on one machine: the replicas' fsyncs share
one SSD, the network has almost no latency, and SSD wear limits how long
and how often they run. The owner wants multi-node runs on separate
servers that cost nothing between sessions, on an average node rather
than a large one, since the comparisons are relative.

Hetzner Cloud was cheapest (CPX32, 4 shared vCPUs and 8 GB, €0.0489/h),
but bills per started hour, its cheapest line was out of stock, and
sessions are meant to last about an hour, so a session that ran a minute
over would pay double. DigitalOcean bills per second with a 60-second
minimum (since January 2026); its Basic droplet with 4 shared vCPUs, 8 GB
and a local SSD is $0.0714/h, about half of AWS's c7g.xlarge with network
storage. Fly.io also bills per second, but its shared CPUs throttle under
sustained load and its machines are not plain servers, so the scripts
would need rewriting around them. Prices are from the providers' pages
on 2026-12-21 and 2026-12-22.

`scripts/bench/do.sh` creates three database droplets and a larger load
generator, runs the existing benchmark across them and deletes them,
also when interrupted. The droplets form a Docker swarm so that
containers reach each other by name over its overlay network, and a
wrapper sends each Docker command to the server holding the container it
names, so the target scripts stayed as they are. The API token stays in
doctl's own configuration and the SSH key in ~/.ssh, outside the
repository. DigitalOcean has no Arm droplets, so the binaries are built
for x86 (`PLATFORM=linux/amd64 scripts/build-linux.sh`).

Later the same day the owner set the load generator to the database
servers' size (4 vCPUs) rather than a larger one, and asked that idle
servers not be paid for: a session creates three database servers only
if a target needs them, runs the three-node targets first, and deletes
servers 2 and 3 before the one-node targets.

The first version left the droplets in the region's default VPC, shared
with any other droplet in the account, and with Docker's swarm ports and
its unencrypted overlay network open to the internet. Each region now
gets a VPC of its own, and a cloud firewall on the zeta-bench tag admits
SSH from anywhere (key only) and any traffic between the servers, and
nothing else. Both are created on first use and kept, since they cost
nothing without droplets; the token needs vpc and firewall scopes for
them.

The dedicated VPC was dropped again the same day: the account runs no
other droplets for it to separate the servers from, so the region's
default VPC serves. The firewall stays, since without it the swarm ports
and the overlay network are open to the internet.

## E-0193 · 2026-12-22 · Decision · Distroless container images

Affects: R-K8S-1.

Zeta's binaries need only glibc, libm, libgcc_s and the dynamic loader
from the system; every Rust library, jemalloc included, is linked in.
The images ended on `debian:bookworm-slim`, carrying a shell, a package
manager and tools nothing uses, and the security advisories against
them. They now end on `gcr.io/distroless/cc-debian12:nonroot`, which has
glibc, libgcc, CA certificates and time zones from Debian 12 (the build
stage's glibc) and the same non-root user, 65532. The server image went
from 130 MB to 105 MB, most of it the binaries. `kubectl exec ... zeta`
still works, since `zeta` is a binary of its own; a shell needs
`kubectl debug`.

A static build against musl on `scratch` was set aside: it changes the
build, musl's DNS resolver differs from glibc's in ways Kubernetes name
lookups would need checking for, and it would need a benchmark to show
nothing got slower.

## E-0194 · 2026-12-22 · Decision · Requests in flight per connection, back as an option

Affects: E-0190, R-PERF-5.

E-0190 left one request out per connection, so the connections were the
only concurrency. The first remote session (T-090) showed the cost: with
5 ms fsyncs and a jittery network, 64 connections with one request each
kept the servers under 40% CPU, so no run reached a capacity. The owner
asked for runs with 64 connections and no practical limit on requests in
flight. `--inflight K` (`INFLIGHT`, default 1) is now the requests each
connection keeps out; connections × K is the most out at once. Each
target uses a connection the way its own client library does: Zeta,
Redis, TiKV and FoundationDB multiplex the requests; Postgres pipelines
single statements, while an interactive transaction (W7, W8) has its
connection to itself, waiting for what is on it and holding back what
comes after; MariaDB and SQLite run one at a time. A large K therefore
favours the targets whose protocol multiplexes, which is the point of
measuring it, and runs with K above 1 say so in their results
(`inflight`).

Unlike before E-0190, K means the same thing on every target, and
the load generator keeps one latency tally per connection rather than
per request out, so a large K costs no memory.

zeta3r now runs W7 and W8 too, since cross-range transactions exist,
and zeta1r runs the same comparison on one node.

## E-0195 · 2026-12-22 · Reversal · MyRocks leaves the benchmarks

Reverses part of E-0159.

The owner removed MyRocks from the benchmark targets; MariaDB is
compared with InnoDB only, and Galera stays on request. MyRocks had been
set up but never measured: its image build was untested (T-072) and it
did not run remotely (T-090). The load generator loses
`--maria-engine`, and the MariaDB target creates its tables in the
default engine. What research/myrocks.md says about RocksDB under a SQL
server still informs Zeta's storage engine.

## E-0196 · 2026-12-22 · Discovery · Lease reads queued without bound under overload

Affects: R-LAT-2.

The first remote run with 1024 requests in flight on each of 64
connections (E-0194) sent 65,536 point reads at one leader. Zeta served
74k reads/s with no errors and a median latency near a second: by
Little's law every one of those requests was waiting, and none was
refused. Strong reads under a lease run on the request's own task and
never reach the replica thread's input queue, where admission control
lived, so the only bound was 1024 per connection, and connections are
not limited. R-LAT-2 asks for a fast `Overloaded` instead.

A node now counts the client requests it is working on, whatever path
serves them, and refuses the next one past `input_queue` (16384) with
`Overloaded` at once, without a hint, as a full queue does. The bound
reuses the input queue's capacity rather than adding a setting. Requests
forwarded between nodes and cross-range steps count too, so a node never
waits for a slot on another: it is refused instead, which cannot
deadlock.

16384 requests at tonight's rate is still about 0.2 s of work in hand, so
the bound stops unbounded queueing without making the tail short. A
bound derived from throughput and the deadline would shed earlier; that
waits for a measurement.

## E-0197 · 2026-12-22 · Discovery · Abandoned cross-range transactions blocked their keys

Affects: R-TXN-6, R-LAT-3.

In the remote run of W7 over 12 ranges (E-0194), the search opened with
65,536 transfers in flight; 52,000 failed, and coordinators that gave up
left parts prepared, holding their locks. From then on every transfer
took about 280 ms, at 300 a second and at 2 a second alike, and the
benchmark's final scan of the accounts ran out of time. Nothing looked
for abandoned transactions: one was recovered only when a request met
its lock and had waited 200 ms (`RECOVER_AFTER`) on it, so each transfer
that touched one paid that wait, and a scan paid it for every lock in
turn.

A transaction that began more than 10 s ago (`STALE_AFTER`, above the
default 5 s deadline and the 5 s its coordinator keeps resolving after
one) is now taken for abandoned. A request that meets one of its locks
recovers it at once, and each node sweeps the intents of the ranges it
leads once a second, a bounded slice per range, recovering those. A
recovery of a transaction still running aborts it only if it has not
prepared everywhere, so a wrong guess costs that transaction a retry,
never correctness. `zeta_range_cross_locks` now shows the locks each
replica holds.

The deeper cause, coordinators failing to resolve under overload, is
partly the refusal of their steps; T-060 notes that a refused recovery
step is taken as "may have run".

A review found that attempts keep the transaction's age and client
deadlines are unbounded, so a transaction retried past 10 s would have
been taken for abandoned and aborted as each attempt prepared. A
coordinator now stops 8 s after the transaction began (2 s of margin for
clocks that differ), whatever the deadline, and the client hears
`DeadlineExceeded`. Recoveries are no longer started twice for one
transaction, and the sweep resumes at the first it could not start
rather than skipping past it.

## E-0198 · 2026-12-22 · Discovery · The capacity search measured its own overload

Affects: R-PERF-5.

The search for rated capacity starts at the closed loop's throughput,
which is overload by construction, and halves its way down. In the
remote run of W2 over 12 ranges (3 nodes, 65,536 requests in flight), the
steps after the first failure went: 24,630 ops/s with p99 677 ms, then
12,315 ops/s with a 19 ms median but p99 2.8 s, then 6,158 and 3,079
failing too, and the search settled at 2,886. A 12 ms median under a
multi-second p99 is a backlog being paid, not the rate: the first
overload had left about 640 MB of writes behind, and their flushes and
compaction ran into every later step. The same workload in the closed
loop sustained 49,000 ops/s.

The search now leaves the target idle after the closed loop and after
each failed step, for as long as that step lasted (warmup plus
duration), so that each step starts from a target that has caught up.
A plain pause was chosen over probing until latency recovers: it is
simple, bounded, and a debt that outlasts a full step's length is
itself worth seeing as a lower capacity.

## E-0199 · 2026-12-22 · Discovery · A cross-range step refused as overloaded did not run

Affects: R-TXN-6, R-LAT-2.

A coordinator took any error from a step as an unknown outcome,
`Overloaded` included. But a request refused as overloaded never ran
(R-LAT-2): the node, its admission queue, the forwarder's queue or
raft-rs turned it away before it reached the log. Taken as unknown, a
refused prepare made the coordinator recover the range and abort the
attempt, and a refused recovery step made the recovery give up, leaving
the locks it came to clear (E-0197). Under load, the load itself
multiplied: in a test with 64 transactions on a node with a queue of 4,
the refusals started 15 to 22 recoveries, each with its own aborted
attempt and retry.

A step refused as overloaded is now tried again, after a pause doubling
from 1 ms to 50 ms (or the server's hint), while its deadline allows;
only then does it count as unknown. The same burst now starts no
recovery. `zeta_cross_recoveries_total` counts the recoveries a node
starts, to show this in production.

## E-0200 · 2026-12-22 · Discovery · A recovery that timed out still lacks what it forgot

Affects: R-STOR-3, R-VER-2.

The extended tier's fuzzing found a replication simulation seed
(390946348000081, `--ack memory`) in which a node applied a different
entry at an index already applied elsewhere. The simulator had failed a
majority, which `--ack memory` does not promise to survive (E-0189): a
leader that stopped uncleanly forgot its last entries, and its recovery
ended by timeout without relearning them, so the only other holder of
those entries was then crashed. The simulator's gates treat a node as
safe once `recovering()` is false, and a timeout makes it false while
the node still lacks committed entries; seed 157 had found the same gap
with the holder already down at the give-up. The fix belongs in the
simulation's invariants and is left to the owner (T-091), with a
possible consensus question in two-voter groups.

## E-0201 · 2026-12-22 · Discovery · Another term's entry in one's own log does not mean a proposal lost

Affects: R-API-5, R-HA-1.

The extended tier's fuzzing found a replication simulation seed
(726684429000278) in which a write answered `NotLeader`, a promise that
it did not run, was later committed. The replica failed a pending
proposal as lost once its own log held another term's entry at the
proposal's index (`drop_lost`, E-0146). In Raft that describes only
this node's log: the proposer had the old entry on disk, crashed before
the overwrite reached disk, and was elected again by a node further
behind, committing the old entry. Only a committed entry of another term
at that index proves a proposal lost. The fix is a replication change
and is left to the owner (T-092): answer an unknown outcome instead.

## E-0202 · 2026-12-22 · Discovery · The simulator delivered a removal only while faults ran

Affects: R-VER-2.

Two fuzzed seeds (390946348000669, 849743830000141) failed the final
membership check of the replication simulation: a removal decided a few
milliseconds before the faults stopped never reached the leader, because
nodes learned of a decided removal only inside the fault injection loop,
which stops when the run heals. The cluster itself was fine; the sim
never asked it to finish. At the heal every node now learns of every
decided removal, and both seeds are regressions.

## E-0203 · 2026-12-22 · Discovery · Fuzzing `--ack memory` found recoveries that never end

Affects: R-STOR-3, R-VER-2.

The first extended-tier run after `--ack memory` (E-0189) failed in the
replication simulation in 9 of its first 31 rounds, most on memory
seeds. Diagnosed in worktrees, the failures fall into five causes: the
fault gates trusting `recovering()` after a timeout (T-091, now with a
second seed), two ways a forgetful node's recovery never ends (a
snapshot install that never counts as confirmation, and a stale leader
id that stops the timeout), both of which deadlock a two-voter group
(T-093), a test that expects survival of a majority failure (T-094), a
removed-node check that looked at a deposed leader (T-095), and a sim
that delivered removals only while faults ran (E-0202, fixed). The
recovery fixes change consensus code and wait for the owner. One lesson:
`--ack memory`'s recovery adds states that fixed seeds had not reached,
so a new replication mode should get a fuzzing run before it is
considered done.

## E-0204 · 2026-12-22 · Discovery · A read checked for locks after its view, not with it

Affects: R-CONS-1, R-CONS-6, R-TXN-6.

A new end-to-end test found a `session` read, right after a cross-range
transaction was acknowledged, returning the value from before it, about
once in 20 runs under CPU load. Reads skip the lock table when the range
holds no locks, and they read that count when checking a key, after
taking their view. A resolve could commit between the two: the view still
held the lock and the old value, the count already said none, and the
read returned the old value without waiting. Since the coordinator
acknowledges once every part has prepared, a strong read on the leader
can meet exactly this. The count is now read around taking the view, with
a counter of changes so that one made meanwhile is noticed; the writer
publishes more locks before the commit that lays them and fewer only
after the commit that releases them, and a snapshot install counts as
possibly locked while it runs. A unit test takes a view between prepare
and resolve and fails with the old check.

## E-0205 · 2026-12-22 · Discovery · A scan read the last values of each blob file one at a time

The extended tier failed `scans_read_each_blob_file_once` at one seed
with 53 blob reads per scan against a bound of 50 (2,000 nearby seeds
peak at 47). The scans that cost most started near the end of the
keyspace and read about one value per blob read. A scan reads an 8 KiB
span from a value on (E-0172), and when the span ran past the end of the
file the read failed and it fell back to the value alone. Every flush
file holds values for keys across the whole keyspace, so a scan over the
last keys read each file's last 8 KiB a value at a time. Only the
fallback changes: a span that fails is clamped to the file's length, at
the cost of one extra read and one length lookup at a file's end, rather
than reading the length on every span. The test now also scans the last
200 keys; without the fix that costs 181 blob reads, with it at most 60
across 2,000 seeds.

## E-0206 · 2026-12-22 · Decision · How ScyllaDB is compared

ScyllaDB joins the comparison targets (research/scylladb.md), as one node
and as three with replication factor 3, reads and writes at QUORUM. Its
commit log is synced before each acknowledgement (`commitlog_sync:
batch`); with its default, a sync every 10 s, an acknowledged write is
not durable anywhere, and the numbers would not be comparable.

It is the one target with no transactions across partitions, so how each
workload maps onto it decides what is measured:

- W2 and W3 run first with lightweight transactions (Paxos on one
  partition), the only way ScyllaDB refuses a duplicate insert or bumps a
  version it read, which every other target does. They run again with
  plain writes, where the last write wins, since that is how ScyllaDB is
  mostly used; the results carry the suffix `-plain`.
- W7 and W8 run as sagas in the client, the way applications build them
  on such stores: each step is one LWT on one partition that sets a
  number from the value it read and records a marker for the step, so an
  unknown outcome is settled by reading the marker at SERIAL and no step
  applies twice. A short order gives back what it took. The database
  never holds a transfer all or nothing: other clients can see half of
  one, and a client that dies leaves half of one for a sweeper the
  benchmark does not have, since it never kills its client. The checks
  after each run still require the money and the shop to add up.

Considered and not taken: leaving W7 and W8 out, which would hide the
cost of the pattern an application needs on ScyllaDB; its experimental
Raft tables (2026.2), which still have no transactions across partitions.
Nodes run with `--developer-mode`, since iotune is not run first; its I/O
scheduler then has no per-disk limits.

## E-0207 · 2026-12-22 · Discovery · Overload and unknown outcomes, where the paths had split

A review of the whole code found four faults with one cause: a request
that can take several paths through the code was protected on one of them
and not on the others.

- **Transactions across ranges were never paced** (R-LAT-4), and a step
  run on its own node counted as 256 bytes whatever it carried. Every
  write now goes through one function, `submit_write`, which reserves its
  bytes, paces it and queues it. Of a transaction's steps only the
  prepare is paced: it carries the data, and holds no lock in its range
  until it runs. A resolve releases locks, so holding it back would make
  other transactions wait without sparing storage anything. The cost is
  that a paced prepare can keep the locks of its siblings in other
  ranges for longer; the alternative, pacing at the coordinator, would go
  by the storage of a node that may lead none of the ranges.
- **A batched write could be reported as never run when it may have
  been.** `write_many` handed back `SessionExpired` as it came. It now
  treats each write as one sent alone. The server no longer answers
  `NotLeader` for a whole batch of which a part ran: each write has its
  own answer.
- **Client connections had no limit.** A node now serves at most 4096.
  The limit is a constant, not a setting. It applies once a connection's
  first frame shows it to be a client's, because peers share the port and
  must never be locked out.
- **A subscription waited for ever on busy servers**, and now gives up
  after the client's timeout.

Also fixed, without a test: the meta range's leader answered that a
keyspace does not exist when it had failed to make sure of it. It takes a
stale read of an unknown keyspace just as the leader loses its quorum,
and two attempts at a test did not hit it.

## E-0208 · 2026-12-22 · Discovery · What the fixes of E-0207 broke, found by review

A fresh reviewer read the changes of E-0207 against the spec and found
that two of the fixes had opened new faults, and one was half done:

- **The connection limit refused other nodes.** Peer connections open
  with a hello, but the connections that forward requests opened with the
  request, just as a client's do. A leader whose clients had used up the
  limit would have refused forwarded requests and the steps of
  transactions across ranges. A forwarding connection now says hello
  first. This changes what nodes send each other, not the wire format.
- **A batch could stay with a node that had lost its leadership.** With
  `NotLeader` given for each write, the client no longer saw the answer
  that makes it try another node. A batch of which every write is
  redirected to the same place did not run at all, so the node now says
  so once for the whole batch, as before E-0207; a partly run batch still
  gets an answer for each write.
- **A failed resend threw away a batch's answers**, so writes that had
  been applied were reported as `Overloaded` or `DeadlineExceeded`. Each
  write now keeps the answer it has.
- **Clients that vanished kept their place under the limit** until the
  node restarted. Accepted connections now use TCP keepalive.

The lesson: a limit or an error that treats two kinds of caller
differently needs a test for each kind. E-0207 tested only the refusals.

## E-0209 · 2026-12-22 · Decision · A record's expiry is a deletion made by the log

Records can be given a time to live (R-API-9). The choices, all
[PROPOSED]:

- **Expiry deletes; reads do not hide.** The alternative was for every
  read to skip records past their expiry, and to remove them later. It is
  exact to the millisecond, but then each read needs a time to compare
  with: strong reads, snapshots, followers, scans, unique index lookups,
  conditions, change feeds and cross-range prepares would each have to
  pick one, and any two that picked differently would disagree on whether
  a record exists. Instead each log entry starts by deleting what is due
  at its own commit timestamp. The rest of the system sees an ordinary
  deletion and did not change. The price is that a record outlives its
  expiry a little: by at most a tick (100 ms) and a commit in a quiet
  range, by less in a busy one, and by longer when very many records fall
  due at once. etcd's leases and DynamoDB's TTL make the same trade.
- **The entry's timestamp decides**, not a replica's clock, so replicas
  and replays agree. In a cross-range transaction the expiry counts from
  the prepare: the commit timestamp is not known when the writes are
  computed, and is later only by the rest of the protocol. A client using
  a record as a lock must count from before it sent the write anyway.
- **An index of expiries**, ordered by time, in each range's system
  keyspace. Finding what is due costs one short scan, and only when
  something is due: the range keeps a lower bound on its earliest expiry
  in memory. The scan starts at that bound and not at the index's start,
  because the start fills with the tombstones of expired entries.
- **The budget grows with the entry.** A fixed number of deletions per
  entry would fall behind for ever if each entry created more records than
  that, so an entry may delete one record per operation beyond the fixed
  number.
- **Per record only.** A default per keyspace can be added later without
  changing this. The client can apply one today.
- **`add` sets an expiry only when it creates the record.** That makes a
  counter over a fixed window, the common case for limiting rates, one
  request. Extending the window with each `add` would never let a busy
  counter expire.

**Format.** A record with an expiry is stored in record format 2, which
has eight bytes more; one without stays in format 1 and costs nothing.
The range's system keyspace gains index 13. On the wire, `PutRequest` and
`AddRequest` gain `ttl_ms`, and `Record` gains `expires_at_ms`.

## E-0210 · 2026-12-22 · Discovery · A locked record must not hold up expiry

The review of E-0209 found that a record due to expire, but held locked by
a cross-range transaction, was counted like any other. A transaction may
lock 256 records, and one left by a vanished coordinator holds them for
ten seconds or more. That many due records filled the budget of every
entry, so nothing else in the range expired. Each entry read them all
again, and an idle leader proposed an entry at every tick for records that
could not go.

A locked record is now passed over for good, and the bound on the next
expiry moves past it. Releasing the lock lowers the bound again. The
budget counts only records deleted. It has to: a replica that restarted
begins at the index's first entry and meets locked records that the others
have passed, and with a shared budget the two would delete different
records. For the same reason a limit on the number passed over is not
possible, but each is looked at once, and there are only as many as there
are locks.

The 4 MiB limit also counted only values. It now counts whole records:
1000 records with 64 keys of 1 KiB each would otherwise have been one
entry's work.

## E-0211 · 2026-12-22 · Correction · What passing over a locked record costs

E-0210 says each locked record is looked at once. In fact a release
lowers the bound to the released record's expiry, and the next entry comes
across every record still locked after it again. What is passed over is
therefore bounded only by the number of locks, for each release. Each now
costs one lookup of its lock: the lock is checked before the record is
read, so its size no longer matters.

Only the record's own lock is checked. A transaction that locks a unique
key which belongs to a record has read that record, and so holds it locked
too, and nothing can give a locked unique key to another record. The
randomized tests check this.

## E-0212 · 2026-12-22 · Decision · A prepared part says how long what it found lasts

A cross-range transaction evaluates each part when that part prepares, and
takes effect at the highest prepare timestamp (R-TXN-10). A record that
expires in between was there for a condition, and is gone at the commit.
Until now that could not happen: a locked record was not deleted, so it
lived until the transaction was over. Once a record is gone at its expiry
whether deleted or not (E-0213), a snapshot read between the two times
would find it gone, and the transaction after it found it there: a cycle,
so not serializable.

So each prepared part reports the earliest expiry among the live records
it found, and the transaction aborts, to be retried, if its commit
timestamp reaches it. The retry finds the record gone. The coordinator and
any recovery compute this from the same prepared parts, so they decide
alike, and a participant that has already resolved still settles it.

A blind `put` over such a record counts as having found it, although its
result would be the same without. That costs a rare extra attempt, and
saves telling the two apart.

**Format.** The intent of a prepared part gains this time after its
timestamp, and `CrossPrepared` gains `until_ms` on the wire.

## E-0213 · 2026-12-22 · Reversal · Expired records are hidden, and deleted later

E-0209 made an expiry a deletion and nothing else, so an expired record
stayed readable until the log deleted it: about 100 ms in a quiet range,
longer when many expired at once. The owner asked for the opposite
balance: reads and conditions exact, the deletion in no hurry. Expiry is
now a rule about timestamps (R-API-9): at a timestamp that has reached a
record's expiry, the record does not exist. What E-0209 built stays as the
background deletion.

E-0209 rejected this because every read would have to pick a time, and two
that picked differently would disagree. The answer is that no read picks
one. Each already has a timestamp at which it takes effect, and that
decides.

- **Strong reads** take effect at the range's last commit. The leader's
  clock would be more direct, but nothing records it: after a failover to
  a node whose clock is behind, a record that a read had reported gone
  would be back. So a strong read that meets a record which the clock says
  has expired and the log does not yet know about has an entry committed,
  and reads again. That is one consensus round, paid only by the first
  reads of a record that expired since the range's last commit.
- **Later pages** of a strong scan, and the rest of a large `get_many`,
  read at the first page's timestamp. The first version of this checked
  only the records the first page returned, so a later page could return
  one that had expired before the scan began. A review found it. A first
  page now also looks up the first expiry in the range after its
  timestamp.
- **Change feeds** still report the deletion when it happens. Reporting it
  at the expiry would need an event with no log entry behind it. The
  record's expiry is in the feed, so a consumer that needs the exact view
  leaves expired records out itself.
- **The deletion can be slow.** A quiet range no longer proposes an entry
  for each record that expires, but deletes with the entry it writes about
  once a second anyway. It proposes more only while a backlog remains. An
  entry deletes 16 records beyond its own operations rather than 64, as
  nobody waits for them.

**Cost.** None that could be measured, on a RAM disk against the commit
before. In process, medians of 5 interleaved runs over 40,000 records of
1 KiB: a read by key 1022 ns (992 before), 726 ns with an expiry (750); a
scan of 100 records 45 µs (52), 40 µs with expiries (39). Runs differ by
more than that. Through a server, medians over the runs: reads by key at
20,000/s have a p50 of 0.056 ms (0.056) and a p99 of 0.142 ms (0.137), 12
runs; scans of 100 records at 2,000/s 0.313 ms (0.317) and 0.483 ms
(0.459), 8 runs, whose p99s range from 0.46 to 0.53 ms, and before from
0.44 to 28 ms.

A randomized test finds little here unless expired records pile up, which
random writes alone almost never cause. The tests now write bursts of
records that expire at once, to keep entries busy while others wait.

## E-0214 · 2026-12-23 · Decision · `set_ttl` changes an expiry alone

R-API-10. Until now only a `put` could change when a record expires. It
sends the value again, and a client that does not mean to undo another's
write has to read first, make the put conditional and retry. For a counter
that competes with every `add`.

- **One operation** gives, extends, shortens and removes a time to live,
  rather than one each. "Only ever extend" can be added if someone needs
  it.
- **The name** says what is set: a time to live, counted from now. An
  expiry is a point in time, which is what reads return. `touch` and
  `expire`, as Redis calls them, say less or suggest something else.
- **The version stays.** Otherwise keeping a session alive would fail the
  conditional writes of whoever is changing it. The price is that a version
  no longer names one exact state of a record: a change feed reports a new
  expiry under a version it has reported before, and a `version == v`
  condition does not notice one.
- **The same expiry again writes nothing.** The first version rewrote the
  record and reported it to change feeds as changed. The randomized feed
  test, which requires every event to change something, found it. Two that
  cancel out within one entry still report the unchanged record. A review
  found that. Undoing the first one's writes, in cross-range transactions
  too, is not worth it for an event that feeds may repeat anyway
  (R-CDC-4), so the spec allows it, and the test accepts an event without
  a change for exactly those entries.
- **The whole record is rewritten,** as the expiry is stored in it. A
  separate place for expiries would make every read look in two. Not worth
  it until large records with frequent renewals prove to matter.

**Wire and log format.** A new request (29), transaction operation (6) and
log operation (9). Nothing existing changes.

## E-0215 · 2026-12-23 · Decision · A condition on a record's value

R-API-1 gains `value == v`. A client that knows what the value should be,
such as a status or the owner of a lock, had to read the record to learn
its version, though the server reads the record anyway to check the
condition.

- **The whole value, byte for byte.** Values stay opaque. Prefixes,
  comparisons and fields within a value would each make the server know
  more about what is in them.
- **As long as a value.** A smaller limit was considered, since the
  expected value goes through the log with the write. The owner preferred
  no second limit: it costs no more than writing a value of that size.
- **A failure reports the version, not the value,** as the other
  conditions do. A value can be large, and most callers know what they
  expected.
- **It does not see that a value changed and changed back.** `version == v`
  does.

**Wire and log format.** A condition has a new kind (4). Nothing existing
changes.

A range condition, that a scan would still find the same records, is the
gap that remains (T-102).

## E-0216 · 2026-12-23 · Discovery · Large bulk writes never went through

A node closes a connection that sends a request over the frame limit
(R-WIRE-1), as it cannot answer what it has not read. The client did not
know the limit. A `write_many` or bulk load of up to 1000 writes is over it
from about 8 KiB a value, so it failed: each attempt lost the connection,
with every other request on it, and was tried again until the deadline,
which reported that the writes might have been applied. A review of
`value == v`, which can double a request's size, found it.

- **Bulk writes are split by size,** at about 4 MiB a request. That is
  what one log entry takes, so larger requests would save nothing.
- **What cannot be split is refused by the client,** before it is sent, as
  over a limit named `request size`. Any client has to do this itself.

## E-0217 · 2026-12-23 · Discovery · Pages could be too large to send

A client refuses a response over the frame limit of 8 MiB by closing the
connection, and asks again, for the same page. Two kinds of page could get
that large, found by asking what a higher value limit would break:

- **Change feed pages** had no limit in bytes, only 256 entries. Records of
  32 KiB and up could stop a subscription for good.
- **Scans and `get_many`** counted only values towards their 4 MiB. A
  record may have 64 index keys of 1 KiB, so a page of small values could
  hold 64 MiB of keys.

All three now end at 4 MiB of records, keys included (`Record::size`, which
estimates on the high side). A page then holds under 4 MiB plus one record.

## E-0218 · 2026-12-23 · Decision · Limits can be settings; the value size is the first

Zero configuration had been read as "no settings". The owner made it
precise: nothing should need configuring, and what operators may
reasonably want to change should be a setting, with a good default and a
plain name. Principle 7 and R-K8S-4 now say so. This does not make every
limit a flag; T-103 has the ones considered.

**`--max-value-size`, 1 MiB by default.** What an application stores is not
ours to know. Splitting values over a limit is work for every client, and a
lower limit protects a cluster's latency from one careless writer.

- **Checked on the request, not as the log is applied,** where the limit
  was until now. Nodes with different settings, as in a rolling restart,
  would apply the same entry differently and diverge. The state machine
  keeps a fixed limit of 4 MiB.
- **At most 4 MiB.** A write may expect a value as long as the one it
  writes (E-0215), and a page may end with a value of any length. Requests
  and responses may now be 10 MiB instead of 8 to fit both. More would hold
  up everything behind it on a connection, and nobody has asked for it.
- **A refused retry has an unknown outcome.** The check comes before the
  session's remembered replies are looked up, so a write applied just
  before a restart that lowers the limit could be reported as refused. A
  review found it. The client now reports what it knows: an earlier
  attempt may have been applied.
- **A transaction with too long a value is a request error,** like one with
  too many parts, instead of an aborted transaction naming the operation.
  The check comes before the transaction runs.
- **For the node, not a keyspace.** Simpler, and nothing yet needs both.

**Wire format.** The frame limit alone; messages are unchanged.

## E-0219 · 2026-12-24 · Reversal · The value size has no limit but the physical one

E-0218 capped `--max-value-size` at 4 MiB, because larger values cost
others latency. The owner reversed that: whoever raises a limit accepts what
it costs, and a maximum should only be where something cannot work.

- **The maximum is 1000 MiB.** Protobuf limits a message to 2 GiB. Its
  encoding does not, but its implementations do, clients in other languages
  among them. A write may hold a value and another as long to compare
  (E-0215). Our own lengths, in 32 bits, would allow twice as much.
- **What depended on 1 or 4 MiB follows the setting:** the largest request,
  and the budgets for waiting requests and uncommitted entries, which must
  hold at least two. With the default nothing changes.
- **Nodes accept anything from each other.** A frame limit between nodes
  that followed the setting would cut off a node restarted with a lower one
  from the log of the others.
- **Clients ask a node for its request limit,** with the topology, once per
  connection and only before sending more than the 10 MiB every node takes.
  The first version kept one limit for the cluster. A review found that
  while nodes differ, the client would then send what a leader refuses, over
  and over. A node's limit changes only with a restart, which ends the
  connection, so one kept with it is never stale.
- **The state machine no longer checks values.** Its fixed limit was only a
  second check, at a size no test could reach.

**A log record over 256 MiB was lost.** Recovery took a longer one for a torn
write and cut the log there, though appending never checked. Raft may hold
256 MiB of uncommitted entries, and all that were handed over at once went
into one record. It would have taken a great backlog to get there; nothing
suggests it ever happened. Entries now go into records of about a segment,
64 MiB, or of one entry, and writing one that could not be read back is an
assertion.

**Wire format.** The topology gains `max_request_bytes` (4). The log format
is unchanged.

## E-0220 · 2026-12-23 · Decision · Client libraries live together, in `clients/`

The Rust client moved from `crates/zeta-client` to `clients/rust`, to make
room for clients in other languages beside it. The owner chose this over a
repository for each. `clients/` holds what applications import, and
`crates/` the programs and the libraries behind them.

One repository, because a change to the protocol then reaches the server
and every client in one commit, and each client is tested against the
server it was built with. The crate keeps its name and stays in the
workspace. Entries before this one name the old path.

## E-0221 · 2026-12-23 · Decision · A Go client, kept in step with the Rust one

The owner asked for a Go client, and for it to be maintained like the Rust
one. Affects R-WIRE-4, R-WIRE-6 (new), R-API-8, Q-15.

**A port, not a binding.** `clients/go` speaks the protocol itself. Wrapping
the Rust client would need cgo and a build of it per platform, and would hide
goroutines and contexts from it. The price is a second implementation of
routing, sessions and feeds, about 2,900 lines with its API and comments, which
can drift.

**What holds the two together.** A rule in CLAUDE.md, and tests, since a rule
alone is forgotten. The generated messages are compared with the schema. A
test reads the Rust source and fails when a public method has no counterpart,
and another when the protocol has a field or an error that Go does not know.
A change in behaviour with no change of form still depends on the review.

**Choices in Go.**
- The client's timeout bounds every call, even when the context allows more.
  One attempt waits for its node until the deadline, so with a context of an
  hour a node that vanished would hold a call for an hour.
- A context that ends early says nothing about the connection, so the client
  keeps it. But then calls that are all short would never notice a dead one.
  So a connection that has answered nothing for a second while requests wait
  is replaced.
- An aborted transaction is an error. In Rust the compiler makes the caller
  look at the outcome; in Go a discarded one would pass for a commit.
- The API is as small as the Rust one allows. Kinds of error are plain values
  for `errors.Is`, with one type for the details. A subscription's cursor, a
  scan's and a timestamp each have a type, so that one cannot pass for
  another. A single page of a feed is left out: it took four types, and
  `Subscribe` covers its uses.
- The generated messages stay internal. They are awkward to build by hand
  and would tie the API to the wire, which is what `convert.go` is for.
- `Put.Keys` is a pointer to a set. A nil slice and an empty one look alike
  in Go, and here they would mean "leave the index keys" and "remove them".

**What `main` gained meanwhile.** Both sides found that a large `write_many`
filled more than a frame (E-0216). The fix on `main` is kept for Rust, and Go
splits and refuses alike.

**`SetTTL` with none.** `set_ttl` (R-API-10) reached `main` while this was
under way. In Go no time to live is written as zero, as in a `Put`. The call
that takes one as an argument refuses zero, as `PutWithTTL` does: a time that
was computed and ran out must not make a record permanent.

## E-0222 · 2026-12-23 · Correction · The clients say what became of a write

A review of both client APIs by an agent that had seen neither found that
their errors could mislead. Affects R-API-5, R-API-6, R-PART-5.

- **`Unavailable` meant two opposite things**: no node could be reached, so
  the write did not run; or it was sent and no answer came. Only the message
  told them apart, so nobody could safely repeat an `add`. An unknown outcome
  now has an error of its own, and after any other error the write was not
  applied. The protocol is unchanged: a server that answers a write
  `UNAVAILABLE` does not know its outcome, and the clients take it so.
- **Transactions across ranges were sent again** after a lost answer like any
  write in a session, though the server ignores the session for them (T-059).
  One could apply twice, or fail on its own first attempt and be reported as
  aborted. The clients know each keyspace's range, so they now send such a
  transaction once. The price is an unknown outcome in many failovers, until
  T-059 is done.
- **Creating a keyspace or an index was not tried again**, although it is
  idempotent. The Go client's failover test failed about once in 160 runs
  because of it, before any failover: a connection dropped while the cluster
  was still forming.
- **Looking up a keyspace gave up** after asking each node once, so its first
  use could fail in an outage that later calls sit out. In Rust each attempt
  also had the whole timeout to itself.

The specification and the guides also said that a transaction across ranges
that runs out of its 8 seconds ends with `DeadlineExceeded`. The coordinator
always answered an unknown outcome.

A second reviewer, given only the specification and the change, found gaps
in the first version of it. A batch split over several requests reported
writes it never sent as unknown. Calls could outlast their deadline while
connecting, while queueing on a stalled connection, or while obeying a
server's hint to wait. "Not applied after any other error" holds for single
writes and transactions only: a load or a range delete makes many writes, and
any error can follow some of them.

## E-0223 · 2026-12-24 · Correction · Only a leader refuses a request for its size

Three gaps in limits that nodes may differ in (E-0218, E-0219), found by
reviews once the change was in:
- **Any node's limit was final.** While nodes differ in the setting and no
  leader is known, a client may ask a follower with the lower limit, and it
  reported a request as too large that the leader takes. The topology now
  also says which ranges the node leads (`leads`), and a client goes on to
  the leader as it does when redirected. The leaders' addresses alone did not
  do: they are empty both when no leader is known and on a single node.
- **The Rust client could wait past its deadline.** Concurrent large requests
  shared one question to the node, and with it the deadline of whoever asked
  first. Each now asks for itself until the limit is known. Both clients also
  sent the request when asking had used up the time.
- **A follower refused values over its own limit** before it said that it
  does not lead. It now names the leader, as for any other write.

E-0219 says that nodes accept anything from each other. Exactly: Raft's
messages up to protobuf's 2 GiB, and requests passed on up to what the
highest setting allows.

## E-0224 · 2026-12-24 · Decision · Applications meet only the formats' limits

The owner's call: a limit nobody needs is one more thing to run into, or one
more setting. So keys and names may have 65,535 bytes, records as many index
keys, and keyspaces as many indexes, because the formats store these in two
bytes (before: 1 KiB, 128 bytes, 64 and 32). A transaction may have as many
parts as fit in a request (256), a time to live may be any (100 years), and
the clients split `get_many` and `write_many` of any size (1000). The value
size stays the one limit to set: people know their values, not their
requests, so the size of a request follows from it.

What the small limits had hidden:
- **Quadratic work.** Applying a write compared each index key with each other
  one. With 65,535 of them that is billions of comparisons on the replica's
  thread. Key sets are sorted, so it searches them now.
- **Records too large to store.** 65,535 keys of 65,535 bytes are 4 GiB, more
  than a stored value's length can say and a message can hold. `add_keys` can
  get there in small steps. Index keys and names together may have 900 MiB,
  which with the longest value still fits.
- **An index id that overflowed** while numbering the last possible index.
- **Pages with nothing in them.** A filtered feed page counted only what it
  returned, and `get_many` nothing for a missing record. Every entry visited
  now counts at least 64 bytes, so a page's work is bounded without a count.
- **Catalog installs** were bounded by 256 definitions, not by bytes.

## E-0225 · 2026-12-24 · Decision · The server has no default deadline

Both clients send a deadline with every request, so the server's default of
5 seconds applied to nothing but hand-made requests. As a setting it would
have looked as if it did something. How long to wait is the client's to say;
a request that does not is refused (`InvalidArgument`), which finds a client
that forgot at once.

## E-0226 · 2026-12-24 · Correction · A count had bounded what a write causes

The review of E-0224 found what else the removed limits had held in check:
- **A small transaction with a large effect.** `set_ttl`, `add_keys` and
  `remove_keys` rewrite the whole record, so 100,000 of them on one 1 MiB
  record, a request of 2 MB, needed 100 GB of memory on every replica, and
  again at each replay of the log. A transaction now counts the bytes it
  writes besides the values it carries, and those it reads, and is aborted
  past 512 MiB and 2 GiB. The old count allowed 256 rewrites of 1 MiB; this
  allows all of those. It is the same on every replica, as it follows from
  the entry and the state alone, never from a setting.
- **A cross-range part over 4 GiB**, whose length would have been cut off
  when stored: at most 1500 MiB now.
- **Index names** were searched one by one; keyspaces find them by binary
  search now.
- **Index entries repeat the primary key**, and small key components take
  four times as much in a message, so 900 MiB of index keys neither fit in
  one nor said what they cost: 256 MiB now, primary keys counted in.
- **Pages of a filtered feed** and **batches of a bulk load** did not count
  the keys, which was fine only while keys were short.

## E-0227 · 2026-12-24 · Decision · A node's capacity and times are settings

Approved by the owner: values chosen without a physical reason can be set,
with the defaults they had. The tested default stays the recommendation;
setup still needs none of them (R-K8S-4). The ones that only a node itself
goes by came first, because nodes may then differ during a rolling restart.

- **The write buffer moves two things.** A range also checkpoints after
  64 MiB of applied writes, which would have written a larger memtable out
  early, so both follow the setting. A smaller limit on the log still
  writes it out early, as the log cannot be dropped before.
- **The history is at least 10 s**: a scan's snapshot can be held only while
  it is 5 s or more from the end of the history.
- **Helm** passes any flag on by its name (`settings`) rather than have a
  value for each, which would be one more list to keep in step.
- **Left out:** the election timeout, the clock difference and the number of
  sessions per range. Nodes that differ in the first two can elect a second
  leader while a lease lasts or refuse each other's timestamps, and replicas
  that differ in the third would drop different sessions. They need to be the
  cluster's, not a node's (T-103).

## E-0228 · 2026-12-24 · Decision · Change feeds keep deletions by time, size or both

Replaces the rule that kept them for at most an hour while less than 10% of
the volume was free (E-0153). Nobody could tell from it how long a consumer
may be away, and what filled the disk was usually something else, so
consumers lost their place without that helping. Now an operator says how
long, how much, or both. Without a size, a flood of deletions can fill the
disk, as any other writes can.

- **By size means finding a time.** The markers lie by key and, in the feed,
  among the entries of live records, so their size cannot be read off. Each
  commit counts them by the minute into the range's own state; from that a
  node finds the time from which on they fit, over all its ranges, and its
  leaders propose that as the retention. Nothing else had to change: the
  log entry already carried a retention, so replicas purge alike.
- **The purge could not keep up.** It visited at most 1024 entries a second
  per range, so with more deletions than that, markers piled up for ever,
  whatever the retention. It now goes on in every batch of writes until
  none are left, and an idle range's leader proposes entries for it. (A test expected the second commit in a second to purge nothing.)
- **A batch of nothing must purge nothing.** Replicas commit one when their
  own log calls for it, each at its own time. The first version went on with
  the purge there too, so replicas would have kept different markers (found
  in review; the simulator deletes too little to fall behind).
- **Format:** the counts are a new index in each range's system keyspace.
  Markers written before it existed are not counted.
- **Rejected: a limit per range or keyspace**, as Kafka has per partition.
  The disk is the node's, and a quiet keyspace would lose nothing while a
  busy one ran out of room that was there.

## E-0230 · 2026-12-24 · Decision · The client APIs are redesigned before the first release

The owner approved [proposals/client-api.md](proposals/client-api.md) after
going through it call by call. Affects R-API-11 (new), R-WIRE-6.

- **`put` replaces a record whole.** It used to keep index keys while it
  replaced everything else, so a record could stay findable under an address
  its value no longer held. `insert` and `update` are the other two things
  one can mean. All three are the server's put, so the protocol stays.
- **Go takes functional options, Rust builders.** Each kind of call has its
  own kind of option, so one that does not apply does not compile.
- **Names the owner chose:** `Increment` for `Add`, which beside `Insert`
  sounds like adding a record; `Require` for a condition on another record in
  a transaction; indexes named after what their keys are (`email`), since an
  index is an additional key under a name. One `Get` takes either kind of
  key. A scan names the key its prefix applies to.
- **Go first, then Rust.** An exception to the rule that a change reaches both
  clients in one commit, for the form of the API alone. What a call does
  changes in both at once.

## E-0231 · 2026-12-24 · Decision · The Rust client is an API over a raw layer

The Rust half of E-0230. Applications now depend on `zeta-client` alone; its
types and errors are its own, without the parts of the protocol that never
reach a caller (`NotLeader`, `SessionExpired`, `Locked`, `NotResolved`).
Affects R-WIRE-6.

- **Two layers.** The client in the protocol's own terms stays as
  `zeta_client::raw`, hidden from the documentation and not part of the API.
  The server's end-to-end tests check what requests mean, field by field, and
  would check less through an API that cannot express a malformed one.
- **One generic write.** `db.put(..)` and `Op::put(..)` are the same type, on
  a client or on its own, so a write has the same options alone, in a
  transaction and in a batch. Which options it has depends on its kind, a type
  parameter.
- **An aborted transaction is an error**, in both languages. As a value, it was
  a success that a caller had to look into.
- **`subscribe` starts from a `SubscribeFrom`.** The proposal's `From` would
  shadow the trait of that name.
- **Feeds wait out what passes by itself**, in both: no node in reach, busy
  servers, a snapshot that has expired. Every consumer had to write that loop,
  and got it wrong by giving up. An error from a feed now needs the consumer.
- **No expiry is `None` in Rust** and `NoTTL`, the longest duration, in Go.
  Zero stays refused in both, so that a time to live that was computed and has
  run out is not taken for "for ever".
- **A write whose keyspace cannot be looked up fails alone** in `write_many`,
  like any other of its writes, now in Rust as in Go.
- A timeout of more than 49 days, `Duration::MAX` included, is taken as 49
  days, the most the protocol can say. It used to overflow and panic.

## E-0232 · 2026-12-24 · Decision · A subscription's cursor records its key bounds

Resuming a subscription with a wider range of keys than it began with was
accepted, and never delivered the records that the first one had left out:
the copy was wrong, with nothing to say so. Clients now write the bounds into
the cursor and refuse it with others. Affects R-CDC-4.

- It is the clients' format (now version 2, the same bytes in both), so the
  protocol stays. The bounds are protobuf's encoding of `Bound`, since the Go
  client has no other one of keys.
- **Alternative: take the bounds from the cursor.** Then a resume need not
  name them, but one that named others would have to be refused all the same.

## E-0233 · 2026-12-24 · Decision · Reads that need not be strong follow the live nodes

A client sent them to its seeds alone, so with one seed address (a Kubernetes
Service, usually) one node served them all. `prefer_zone` listed a zone's
nodes once and went on asking those that had failed since. Affects R-CONS-3;
supersedes the client's side of E-0155.

- **The client lists the nodes itself**, every 10 s while it sends such reads,
  in the background: no read waits for it, and a client that needs no list
  asks for none. Until the first list, and if none can be had, the seeds
  serve.
- **The zone is a handle**, `with_zone` and `WithZone`, like the read mode it
  goes with. The proposal had it as an option of `Connect`, which in Go takes
  any number of seeds and so no options.
- **A scan stays on its node** when others come and go: it goes to the one
  that hashes highest together with what it asks for, not to a position in the
  list, which every change would have shifted.

## E-0234 · 2026-12-21 · Decision · Zeta is MIT licensed

Affects: Q-22.

The owner chose the MIT licence, which answers Q-22 on the permissive
side: anyone may use, change and offer Zeta, cloud providers included,
as long as the copyright notice travels with it. The text is in
`LICENSE`, and every crate declares it through the workspace.

## E-0235 · 2026-12-24 · Discovery · A pause a caller can cut short is a point in time

Affects: R-CDC-1, R-WIRE-6.

A review of both clients found that a subscription read with a short timeout
could stall for good. Its pause between polls, up to 200 ms, started over
with each call, so a caller giving up after 100 ms never reached the next
poll. What is kept across calls is now the time of the next poll.

- **Found in one client each.** The Rust client kept using a connection that
  brings no answers if its callers dropped their calls before the deadline;
  it now gives up on it after a second of silence, as the Go client did. Go's
  `Load` cancelled its batches in flight at the first failure, leaving their
  outcomes unknown and uncounted; they now finish, as in Rust. Go's
  `TimestampAt` wrapped around before 1970, and a write took the zero value
  of a condition for none. Rust sent a transaction with a time to live under
  a millisecond, and so reported an abort where Go reported an invalid
  argument.
- **A caller that gives up early is a case of its own.** No test had one:
  each waited patiently for what it had called. A new call that waits needs
  a test in which its caller drops the future or ends the context.

## E-0236 · 2026-12-24 · Decision · Bulk calls take their arguments as the others do

Affects: R-API-8, R-WIRE-6. Amends E-0231.

The bulk calls had shapes of their own. The owner chose to align them:

- **`write_many` is called like a transaction**: a call for each operation in
  Rust, `ops` for a list, and one argument each in Go. What tells the two
  apart is what they promise, not how they are called. It takes any number
  (E-0224), so nothing is left that could fail it as a whole, and it returns
  the results alone: an error beside them, always empty, would be the one
  that callers check.
- **`load` is `write_all`**, since it is `write_many` for any number of
  writes, and not only for a first import.
- **`delete_range` takes a key prefix or a key range**, the same as `scan`,
  so what a scan shows is what a delete with the same argument removes.
  `delete_prefix` is gone. An empty prefix, or none, is still refused; a range
  without ends deletes everything, as it cannot be written by accident.

Rejected:

- **One call for reads and writes in bulk.** They differ in snapshot, in who
  serves them, in how they fail and in what they return, and the client would
  have to send them apart.
- **`Get` and `Put` that take many values.** A put of many looks atomic and
  is not, and a get of one would return a list.
- **`delete_many`, a list of keys.** `write_many` does it, with conditions.

## E-0237 · 2026-12-24 · Decision · A batch is independent operations, reads included

Affects: R-API-8, R-WIRE-6. Supersedes E-0236 on `write_many` and `write_all`,
and on the one call for reads and writes that it rejected.

The owner asked what still set a batch of writes apart from one that also
reads. Little: every write already had its own result and no order. So the
clients have `batch`, whose operations are independent, and that is all it
promises. `write_many` stays as a request of the protocol.

- **`get_many` stays**, as it does promise more: one snapshot.
- **`write_all` is gone** from both clients, on the owner's decision. It wrote
  a stream of any length in batches with a deadline each. A batch takes any
  number of writes, but they share one deadline and are all in memory, so a
  load of very many records is a loop of batches in the application.
- **A batch goes to all its ranges at once.** The writes went to one range
  after another, so a batch over several nodes took longer than the same
  calls made side by side. They are not limited to some ranges at a time:
  the writes share a deadline, so ranges that do not answer would use it up
  for those that wait. Keyspaces are looked up at the same time, for the same
  reason.
- **A bad key fails alone.** `get_many` fails as a whole, so the client then
  reads the keys of that request one by one.
- **The protocol and the server are as they were.** The server runs each
  write of a batch as a request of its own. Taking them as one unit might
  save work for each, and the clients' API would not change; a benchmark has
  to show it first.

## E-0238 · 2026-12-24 · Decision · The key size is a setting, 1 KiB by default

Affects: R-DATA-8. Corrects E-0224, which left keys to the format's limit.

The owner asked for it, as for the value size: `--max-key-size`, for each
primary and index key, up to the 65,535 bytes that a record can hold. Unlike
a value, a key is written many times: in each index entry of its record, in
the change feed, and in block indexes that stay in memory.

- **Checked like the value size** (E-0218): on requests, by the node that
  runs them, so replicas never disagree on what the log holds.
- **Only for keys that a write names and may store**, the primary key of a
  record that gets another index key included. A read, a delete or a new time to
  live only names what is there. Checking those too would leave no way to
  remove long keys once the limit is lowered.
- **No setting for a record's index keys together.** At 1 KiB each, the count
  of 65,535 bounds them too, and the 256 MiB they may take stays as what a
  message can carry.
- **Sizes can be given in bytes** (`65535B`), as the most is not a whole
  number of KiB.

## E-0239 · 2026-12-24 · Decision · Metrics answer an operator's questions

Affects: R-OBS-1. Changes E-0108 and E-0147.

The owner asked which metrics are missing, which should not exist, and
whether the labels are right. Each metric now has to answer a question that
an operator has: is the cluster healthy, what do clients see, where is the
bottleneck, what is refused, what does upkeep cost. The guide lists them by
question.

Gone or changed:

- **`zeta_node_id`, `zeta_node_zone`, `zeta_range_leader`** had an id as
  their value, or one series per kind of label, which can be neither added up
  nor compared. There is one `zeta_node_info`, and for each range whether
  this node leads it and whether it knows a leader: "no node leads the range"
  is then a sum.
- **`zeta_range_lease_ticks`** was in ticks, which mean nothing outside the
  code. The status page says whether the lease is held.
- **`zeta_replica_queue_depth`** was the length of a queue at the moment it
  was last emptied, and 0 whenever nothing arrived for a tick, so a scrape
  saw almost anything. How busy each replica thread is says whether the
  thread is the limit.
- **`zeta_log_unsynced_jobs`** counted batches of no fixed size: it is in
  bytes now.
- **`zeta_uptime_seconds`** is `process_start_time_seconds`, the name that
  dashboards know.
- **`zeta_admitted_*`** said what the code does, not what waits:
  `zeta_queued_requests` and `zeta_waiting_bytes`.

All histograms have the same buckets, from 10 µs: a read from memory takes
less than the 100 µs that the first one held before.

**A series for each range is affordable now**, as their number is fixed and
is 1 by default. It will not be once ranges split and a node has thousands
(T-110).

A test reads the page of a running server and fails for a metric without
help, with a name or label outside the conventions, or missing from the
guide.

## E-0240 · 2026-12-24 · Decision · Metrics for the disk, the cache and the process

Affects: R-OBS-1. Continues E-0239.

"Is it the disk or the processor?" had no answer on the page.

- **The disk is timed at the file system interface** (`vfs.rs`), for every
  read, write and sync, not at each place that uses it. The log and the data
  each have their own `DirVfs`, even in one directory, so that the time of
  the log's fsync, which every write waits for, is not mixed with that of
  compaction's. A timer around an access costs about 50 ns, against
  microseconds for the access itself **[unmeasured]**.
- **The engine counts, and its caller times.** The engine is in the core and
  has no clock (R-EXEC-3): it says whether it flushed or compacted, and the
  thread that asked times it.
- **Compaction's lookups do not count for the cache.** It reads every block
  once, so counting it would make a good cache look bad whenever data is
  written. The counts are kept under the lock that a lookup takes anyway.
- **Only the leader reports a range's voters**, as only it knows whom it
  hears from. "Fewer live voters than voters" then holds once for each range.
- **Left out:** how many flushes and compactions ran, and the bytes that
  compaction read. No one would act on them.

Memory and open files come from `/proc`, so they are missing on macOS.

## E-0241 · 2026-12-24 · Decision · A refusal says which limit it met

Affects: R-OBS-1, R-LAT-2. Continues E-0240.

A client learns only that a node is overloaded, and until now so did the
operator: eight different limits gave one error.

- **Every refusal goes through one function** (`Gauges::refuse`), which takes
  the reason and makes the error, so that a new limit cannot forget to count.
- **Each limit an operator can set is next to its use**, on the page itself:
  an alert on "90% of the limit" needs no copy of the settings.
- **A connection at its own limit is counted too.** It refuses nothing, it
  only stops reading, so a client with too few connections looked like a slow
  server.
- **Dropped messages between nodes are counted by reason, not by node.** The
  messages carry no sender, and whether a node can be reached is a metric of
  its own (`zeta_peer_connected`), with one series for each node.
- **Bytes are counted for clients and for nodes, not by operation**: the
  size of requests by operation says little that a client does not know, and
  would need every answer measured before it is written.

## E-0242 · 2026-12-24 · Decision · Requests are timed by stage, and slow ones explained

Affects: R-OBS-4, R-OBS-5, R-WIRE-1. Changes the wire protocol (allowed until
the first release).

The metrics said that a request was slow, never why.

- **Stages are named for what a request waits for**, not for functions, so
  that the name says where to look. The stage is the only label: with the
  operation too there would be ten times as many series, for a question that
  the slow request's log line answers better.
- **"Commit" is one stage**, though it covers this node's fsync and those of
  the others. Telling them apart needs times from the replication code. The
  disk metrics of each node give the same answer.
- **The timeline is a task-local value.** Passed as an argument, it went
  through some twenty functions. Background work has none, and records nothing.
- **Parts that run side by side** (a batch's writes, a transaction's steps)
  each have a timeline. Added up they would exceed the time the request
  took, so the log line follows those that the answer waited for: the slowest
  of the ones that overlap, then what came after it.
- **A step still out at the deadline is only named by its range.** What it
  waits for is known to its own task, which may be stuck; that range's leader
  logs the rest under the same trace id.
- **Nodes tell each other durations, not times of day**, as their clocks
  differ. The network's share is the trip less what the other node reports.
  Clients are not told: it costs bytes in each answer, and they have a use for
  it only when it is slow, when the log has it.
- **A log line instead of spans.** Exported spans need a collector, its
  address (a setting) and a sampling rule, and cost something on each request.
  The line costs nothing until a request is slow, and needs only the logs.
  The trace id is the one an application's own tracing has, so an exporter
  can be added without another change to the protocol (T-111).
- **Slow is 100 ms, fixed.** Well above what a write takes across zones. As
  only one line a second is written, the bound needs no tuning.
- **Removed:** `zeta_paced_writes_total` and `zeta_paced_seconds_total`. The
  stage `pacing` has both, and how they are spread.

## E-0243 · 2026-12-24 · Decision · What the logs say, and how often

Affects: R-OBS-2, R-OBS-3.

A node was silent about what mattered most: it did not log that it lost
another node, that it led a range or stopped to, that it refused requests, or
that its disk hung.

- **Events, not counts.** What happens often is a metric. A line marks a
  change, or a limit reached, so that the two can be read side by side.
- **An outage is two lines**, one when a connection that stood for a second
  is lost and one when another has. A node that is dialed every second for an
  hour, or that turns the connection away each time, adds none.
- **Refusals are logged every 10 s for each reason**, with how many there
  were. The first is logged at once.
- **No line for a range without a leader.** Every node would log it for every
  range at each election. `zeta_range_has_leader` shows it, and how long.
- **The bounds are fixed**: 500 ms for a sync of the log, and half an election
  timeout for a pass of a replica thread, since after a whole one the
  followers elect another leader.
- **The level stays INFO**, without a setting: below it there is nothing
  yet that an operator would want to turn on.

## E-0244 · 2026-12-24 · Decision · Traces are exported to a collector

Affects: R-OBS-5, R-OBS-6, R-WIRE-6. Continues E-0242, closes T-111.

The owner asked for traces in a collector, and approved the one setting this
needs, its address (`--trace-collector`). The stages of E-0242 were sums; a trace
needs to say when each happened, so a request now also keeps spans, if there is a
collector.

- **The node that the client asked exports the whole trace.** Another node
  that ran the request sends its spans back with the answer
  (`Request.want_spans`, `Timing.spans`). So one node decides, and once it knows
  how long the request took: with each node deciding for itself, a slow request
  would lack the half that explains it. Nor do clocks need to agree: the
  other node's time is placed in the middle of the trip.
- **What is exported is fixed**, without a setting for a rate: what the
  application samples, and of the rest up to 50 slow requests and 5 others a
  second. An application that wants more samples more.
- **OpenTelemetry's own crates** encode, queue, batch and send. A first version
  wrote OTLP's JSON itself, to spare the dependencies; the owner objected, and
  the crates turned out to add six packages, since they take the HTTP client that
  the server already has (`ureq`). Finished spans go straight to their batch
  processor: their tracer decides about sampling at the start of a span, and ours
  is made at the end.
- **The cost.** Without a collector, one check per wait. With one, a request
  allocates for its spans even if it is not exported, as only its end tells. That
  is on the hot path, against R-EXEC-2, so R-OBS-6 says so, and was not measured
  (T-112).
- **Limits.** 128 spans for a request, of which the oldest go first, as what
  took longest ends last. 16,384 spans queued or on their way: a trace that finds
  no room is dropped whole. The batch processor has the same limit but does not
  say what it drops, so the server counts what is out. A keyspace's name is cut
  at 256 characters: a client may send any, and the queue is limited in spans, not
  in bytes.
- **`with_trace_id` became `with_trace`**: a span needs a parent and the
  application's sampling decision, not the id alone. `Request.trace` went from 16
  to 25 bytes.

## E-0245 · 2026-12-24 · Decision · A library writes the metrics page, but does not count

Affects: R-OBS-1.

The server wrote Prometheus's text format itself, about 90 lines. The owner
asked why it did not use a library, and whether one could be used at no cost to
requests. `prometheus-client` can: its `Collector` takes values counted elsewhere
and writes the same format as before.

- **Counting stays ours.** With `prometheus-client`, a histogram takes a lock for
  each request, and a counter is one number that all threads write to. The
  `prometheus` crate has shared numbers too, and a lock to find the one for a
  label. Zeta's are split among threads, and no request waits for another.
- **Times are floating-point numbers now**, as everywhere in Prometheus. A sum of
  nanoseconds is exact up to 104 days, and beyond that to 16 digits.
- **The same buckets are written differently**: `le="1e-05"` instead of
  `le="0.00001"`. Prometheus takes both for one number, a tool that compares
  the text does not.
- It adds three small packages.

## E-0246 · 2026-12-24 · Decision · A Grafana dashboard, written by a script

Affects: R-OBS-1, R-OBS-2, R-OBS-6.

The owner asked for a dashboard with all the insights into Zeta. It is in
`deploy/observability`, with the programs behind it and a small cluster, so that
it can be seen without setting anything up.

- **A script writes it.** Grafana's own format takes thousands of lines, which
  nobody can review. The script has a few hundred, and one place for how
  charts look.
- **One form for nearly everything**: lines over time, of one size, titled with
  the terms operators know. The exception is the time of an average request,
  stacked by what it waited for. A first
  version chose a form for each panel (a heatmap, bars, stacked areas) and
  described each in its title; the owner found it inconsistent and hard to
  read.
- **Colored numbers on top** answer "is it well?": green, orange or red, before
  their recent course. None turns a missing answer into a 0, which would be green
  with every node down.
- **Throughput counts clients' requests.** One that is sent on counts on both
  nodes, and so does each step of a transaction: the sum was up to five times
  what clients sent.
- **Percentiles share a chart**, and a picker chooses the one that charts split
  further show, instead of a chart for each.
- **A node is compared with itself, never with another.** Prometheus asks each
  at a different moment: a chart of how far followers trail their leader showed
  1,300 entries for a healthy cluster, which was the seconds between two
  answers.
- **What it showed at once**: a range without a commit reported a lag since
  1970. It now reports none. And an error of a new kind did not show: its
  series started at the first one, and Prometheus sees no increase in that. An
  operation in use now reports 0 for every error, at most 22 series each.

## E-0247 · 2026-12-24 · Decision · A lost connection is a warning only if it lasts

Affects: R-OBS-2, E-0243.

Every line was held against the rule for its level. Most kept it; what changed:

- **`lost the connection to a node` is INFO.** It came at once, so each planned
  restart of a node raised a warning on every other. `cannot connect to a node`
  is the warning, five seconds into the outage. Before, it was left out if the
  loss had been logged. A node that takes connections and closes them gets it
  too, and a link that keeps breaking is logged at most every 10 s.
- **`waiting for every peer before founding the cluster` is WARN.** With a wrong
  address among the peers a new node waits forever, and said so as if all were
  well. It says so again only when another number of them has answered.
- **A storage thread that cannot be started is logged then**, not when the node
  stops.
- **A collector that keeps failing and working again** logs that at most every
  10 s, and storage work that keeps failing its error likewise.
- **`slow request` stays INFO.** It explains one request, and one alone needs
  nobody. Whether many are slow is for the metrics to say.

## E-0248 · 2026-12-24 · Decision · Slow requests are logged at DEBUG, and the level is a setting

Affects: R-OBS-2, R-OBS-5, R-K8S-4. Reverses two points of E-0243 and E-0247:
that the level has no setting, and that `slow request` is INFO.

The owner asked why slow requests are logged at all when they can be traced.
With a collector the line says less than the trace does, and of fewer requests:
one a second, not fifty.

- **It is DEBUG now**, for a cluster without a collector, where nothing else
  explains a single slow request.
- **`--log-level` turns it on**: `error`, `warn`, `info` (the default) or
  `debug`. Without a setting a DEBUG line could never be read.
- **DEBUG is Zeta's only.** The libraries stay at INFO: some log each packet.

## E-0249 · 2026-12-24 · Discovery · A request outlives the call that waits for it, in a subscription

Affects: R-CDC-1, R-WIRE-6. Completes E-0235.

E-0235 kept the pause between polls across calls that end early, but not the
request. A caller that gave up sooner than the server answered dropped the
request with its call, and the next call began another: it lost nothing and
never got anything. Both clients had this. A subscription now reads its page
in a task of its own, which the next call takes the answer of.

- **At most one page at a time**, and nothing in the subscription changes
  before that page is taken, so a call can end at any point.
- **It ends with the subscription**, or after the client's timeout. In Rust,
  dropping the subscription aborts the task. In Go, which has nothing to
  close, a cleanup cancels it once the subscription is garbage collected.
- **Not a future kept in the subscription** (Rust). It needs no task, but
  moves only while someone waits on it, so its retries and its deadline would
  depend on how often the caller calls, and Go has no such thing.
- **Go's page no longer ends with the loop's context**, nor has its deadline:
  a loop that ends reports its context's error, never that no node could be
  reached.
- **A silent node is left later.** A connection counts as silent once a call
  on it ends early after a second (E-0235), and a page no longer ends early.
  So a caller that gives up early now waits for the client's timeout before a
  page is asked of another node, as a patient one always has.
- **Why only CI saw it.** The test for E-0235 gives up after 20 ms. The Rust
  tests' fake server did not set `TCP_NODELAY`, and on Linux its answers then
  took longer than that: the test failed there each time, and passed each
  time with the option set. The real server sets it, and so does the fake one
  now. The tests for this entry have a server that takes 100 ms, so they do
  not depend on the platform.

## E-0250 · 2026-12-24 · Decision · The meta range holds no keyspaces, and there are 12 others

Affects: R-PART-5, R-PART-6. Changes E-0144, by the owner's decision.

Placing replicas on some nodes only (proposals/replica-placement.md) puts a
copy of the meta range on every node, so keyspaces in it would be copied to
every node too. The first draft kept them out unless there was no other range.
The owner asked why it is not always kept apart.

- **It always is now.** `--ranges` counts the ranges for keyspaces, and the
  meta range comes on top. What sharing saved a one-range cluster was a second
  Raft group and one step on a schema change. One rule replaces two, and a
  replication factor works with any number of ranges.
- **12 ranges by default, not 1.** One range would leave all but its replicas'
  nodes idle. 12 divides evenly among 2, 3, 4, 6 and 12 nodes. Idle, they cost
  a node about 3% of a core and 76 MB (T-114).
- **The store's one-range mode is gone.** It ran range 0 as a standalone
  replica with its own freeze rule. No server has a single range any more.
- Pre-release, so older data is not converted: its `RANGES` counted range 0
  too. Start with empty directories. Data without a `RANGES` file, from before
  ranges, used to open as one range, and is refused now.
- `--follower-log-size` is per range, so its worst case grew with the default
  (T-125).

## E-0251 · 2026-12-24 · Decision · The log says which replica of a range a node holds

Affects: R-REPL-4, R-REPL-4c, R-STOR-3. Changes the log's format.

Once ranges move, a node deletes replicas and may get the same range back. A
replica that voted, forgot it and voted again could elect a second leader, so
its id must never be used twice, even if a crash takes the node's copy of the
placement back in time.

- **One log record does it.** REPLICA holds a group's replica id and whether it
  was deleted. Replay drops everything of the group before a record that names
  another replica, so deleting one, or starting the next, is a single atomic
  record. Every segment restates it, first of the group's records: another
  group may keep older segments alive after the one that held it is gone.
- **The records go afterwards, at 16,384 keys a tick**, as deletions in a new
  run, installed like an empty snapshot. A node that stops halfway starts over.
- **The range's commit timestamp stays.** Records that never changed come back
  with the timestamps they had. What an install writes of its own must not lie
  below the deletions, or they would hide it: a restart would then not know
  which snapshot the state came from.
- **Without a replica a `Db` answers nothing** (`Db::set_held`), from before the
  log forgets it until another is taken up. Other threads read it at any time,
  and what is left of its records would look like a range that lacks some.
- **A range with no applied index has resolved nothing** (`Db::resolved_ts` is
  0), so a new replica sends reads elsewhere until its snapshot is in.
- Reading the install code for this turned up T-126, which waits for the owner.

## E-0252 · 2026-12-24 · Fix · A snapshot's members are durable before its state

Affects: R-REPL-4, R-HA-1. Human-approved.

Installing a snapshot made the state durable first and the log after it, the
members with it. A crash in between was meant to be harmless: the next start
finds the state ahead of the log and resets the log to the snapshot. But only
the log says who the members are, and a joining replica's names nobody. The
group still counted the replica as its learner, and once promoted it, the
replica applied its own addition to an empty configuration and took itself for
the only voter. Cut off from the others it would have elected itself. If the
change that added it followed the snapshot, the node aborted at every start
instead ("removed all voters").

The members now go to the log, and to disk, before the state, with the index
of the last change they hold. A crash after that leaves a replica whose members
are ahead of its log. That is safe: they are committed, and replay skips just
the changes they hold.

**The index has to go down again.** The log kept the higher of two indexes when
it recorded members. A replica that crashed as above could next get a snapshot
from a new leader that had not applied the last change yet: older members,
labelled with the newer index, and the change itself was then skipped for good.
Such a label was possible before, but only if the sender's members were ahead
of its state. The index is now always that of the members it is stored with.

The tests cut an install short after each number of I/O operations per file,
and check that some cut fell between the members and the state. The simulator
never found it: its nodes crash between steps, never within an install.

## E-0253 · 2026-12-24 · Fix · A recovering node gives up on a leader it no longer hears; the simulator watches what a node lacks

Affects: E-0189, E-0200, R-STOR-3, R-HA-3. Human-approved. Only
`--ack memory`.

**A group could stay without a leader for good.** A node back from an unclean
stop neither votes nor campaigns until a leader has confirmed its log, or it
has had no leader for ten election timeouts. It counted those only while it
knew of no leader. Raft forgets a leader when the election timer ends, and
recovery holds that timer back. So a node that heard one message from a leader
that then died for good waited for it forever, and with two of three voters
left, nobody was elected. It now counts from the last append or heartbeat.

A stall of the node itself counts as one tick, since what the leader sent
meanwhile is still waiting to be read.

**The cost.** A recovering node cut off from a leader that lives gives up as
well, and may then vote with a log that lacks what it forgot. With three
voters, writes are lost only if a second node fails before the first is
reached again, which `--ack memory` never survived (E-0189). With two left
after a removal, one failure might be enough, as before (T-117).

**The simulator took giving up for having recovered.** It lets no second node
fail while one may lack entries it acknowledged, but asked `recovering()`,
which the timeout ends. So it later failed the only node that still held them,
and reported the loss as a bug. It now asks `Replica::lacking()`, which ends
only with an election, or once a leader has confirmed the log that has
committed an entry of its own term: a new leader may not know yet how much
is committed. A removed slot no longer counts, once the nodes left know that it
is out; it would block every other fault for the rest of a run. With two voters
left, a node that lacks something is not cut off (T-117).

Eight seeds of the extended tier failed for one of the two reasons, or most
likely did (T-091, T-093). None is a regression test: the simulator has changed
since, and all pass today without the fix too. Direct tests take their place.

## E-0254 · 2026-12-24 · Decision · A single call takes its own timeout in Rust

Affects: R-API-3, R-WIRE-6.

Go gives each call its timeout with a context. Rust had only `with_timeout`,
which makes a handle. The owner asked for a way per call.

- **An option on the call**, `db.get(..).timeout(..)`, as other options are. For
  that, `get` and `get_many` are builders now, as writes were.
- **It limits the whole call**, as a context does. A handle's timeout is given
  anew to each request of `get_many` and `delete_range` and to each request of
  a batch that reads, so that they can take as long as they need.
- **Not on scans, subscriptions and admin calls.** The first two are loops of
  many calls, and the last are rare: they use the handle's.
- **Go stays as it is.** One difference remains: a context cannot outlast what
  `WithTimeout` set, while the option in Rust replaces what `with_timeout` set.

## E-0255 · 2026-12-24 · Discovery · A wait is timed from before the request is handed over

Affects: R-OBS-4.

A test of the metrics failed now and then on CI: fewer writes had gone
through the queue than had been written. The task that sends a request to a
replica thread took the time only after sending it. On a busy machine the
thread took the request before the task ran again, the wait came out as zero,
and a stage that took no time does not count. So the metric left out some of
the shortest waits, and the longer ones weighed more than they should.

The time is now taken before the request is queued, together with the
channel for its answer, so that the two cannot be put in the wrong order. The
wait for a lease had the same fault, and lost only the time in between.

With two worker threads at low priority, ten at a time, the test failed in 5
of 228 runs before, each time in this stage, and in none of 255 after.

## E-0256 · 2026-12-24 · Decision · Leaders announce themselves to every node

Affects: R-WIRE-2, R-PART-6, T-056. A change of the protocol between nodes.

A node learned from its replica who leads a range, so a node without one could
not pass a request on. Each leader now tells every node which ranges it leads:
on each change, when a link comes up, and once a second. The message also says
which directory version a range has installed, so the meta range's leader can
answer a schema change without a replica of the keyspace's range.

**One source, not two.** The first version used Raft's word where a node had a
replica and the announcements elsewhere. It needed rules for when the two
differ, for how long an announcement counts, and for a replica that had just
lost its leader. Now announcements alone say where a request goes, on every
node. What Raft says is used only to know whether this node leads. The price:
during an election nodes go on naming the old leader until the new one
announces itself, which it does at once.

An announcement counts for three seconds, so that a leader that is gone, and
that nobody replaces, is not named for good.

**Looking a keyspace up, not passing on twice.** A node whose directory lacks
a keyspace passed the request to the meta range's leader. That one named the
right node, but passed nothing on. A client that does not follow leaders asked
the same node again, in vain, for as long as it stayed behind. The first fix
sent the request on to the node named. The review found it unsafe: `NotLeader`
does not always mean that nothing ran. A leader that loses its range halfway
through a `delete_range` answers so, and so may one whose write commits after
all (T-092). Now the node asks where the keyspace is, and passes the request
on once.

Tested with a node that was removed while it was down and started again on its
old data: no leader sends to its replicas, and its directory misses a keyspace.
It still serves writes and reads for both, of any freshness.

## E-0257 · 2026-12-24 · Decision · A node back from a crash asks its leader whether it caught up

Affects: E-0185, E-0189, E-0253, R-STOR-3, R-HA-3. Human-approved. Only
`--ack memory`.

**It could stay out of votes for good.** Such a node guessed how much it had to
hold from the commit indexes in the messages it got, and whether it held that
from the entries in later ones. After a snapshot no entries follow if nothing is
written, so it never knew. A group of two voters then stopped for good (T-093).
A new leader may also not know yet how much is committed, which took another
rule.

**It asks instead.** Raft has the question already: a ReadIndex round. The
leader answers with its commit index, once an entry of its own term is committed
and a quorum confirmed that it still leads. The node votes again once its own
commit index is that high, however it got there. What it derived from messages
before is gone.

**Considered.** Leaving the mode out: its speed is worth having. A fixed wait
before voting: simpler, but a node could vote before it has caught up. Falling
back to a state all nodes share, in place of the ten-timeout rule: once they
vote, an election already picks a log at least as new as a majority's; the wait
only gives a node that may hold newer entries time to come back.

**The question also takes back old acknowledgements.** The review found that
the answer alone is not enough with more than three voters. A node acknowledges
an entry that is not committed yet, and forgets it. The leader still counts it,
answers with an index below that entry, and commits the entry on the word of
the node and one other. The node votes again, and a majority without the entry
can elect a leader. The question therefore names the index the node's log is
committed to, and the leader counts nothing above it that the node acknowledged
before. A test with five voters fails without this.

**What it does not cover.** An acknowledgement sent before the crash could reach
the leader after the question, over the connection the crash closed, and count
again until the node refuses the next append. The old rule let the leader send
the entry again first, so its gap was narrower (T-118). No simulation has hit
it.

The two seeds that stalled fail without the change and are now part of the test.
A node that counts any answer as having caught up is caught only by the unit
test: the simulator would have to fail the leader within one round trip.

## E-0258 · 2026-12-24 · Decision · Clients learn which nodes hold each range

Affects: R-WIRE-2, R-CONS-3, T-056. A change of the wire protocol.

Clients spread reads that need not be strong, and change feeds, over all live
nodes, as every node held every range. Once a node holds only some, most such
reads would take a second trip. The topology answer now names the nodes that
hold each range, and both clients pick among those, in their own zone first.
They ask again with their list of nodes, every 10 s while they send such reads.

**The leaders say it**, with what they announce already (E-0256): their range's
voters. Learners are left out: they are about to become voters or are catching
up, and would pass most reads on. So is a node with a voter and a learner: it
lost its data and is copying it. The table of placements to come says where
replicas should be, not where they are.

**Holding the range before being near.** A node nearby without the data has to
pass the read on, perhaps to another zone, so it is a detour and not a shortcut.

## E-0259 · 2026-12-24 · Decision · More nodes than replicas, from the start

Affects: R-HA-1, R-PART-5, R-PART-6, R-REPL-4a, R-REPL-4b, R-K8S-4, R-K8S-5,
T-056. Changes the protocol between nodes and the `NODE` file. The owner decided
on `proposals/replica-placement.md`; this is its second stage.

A cluster is founded with each range on `--replication-factor` nodes, 3 by
default. The setting is needed: how many losses to survive, and at what cost,
only the operator can say. It replaces the rule that every node holds
everything, so a cluster of four or more nodes that used to keep a copy on
each now keeps three.

**Founders must agree on more.** Who votes in a range now follows from the
slots, the factor and the range count, so probes compare all three. A founder
also writes them down with its identity. It could otherwise be stopped before it
created its ranges, be started with another factor, and create them with other
voters than its peers did; two groups without a common member could then each
elect a leader.

**And wait for each other.** A node with empty data joins a cluster that has
formed, as it could be one that voted and forgot it. When every node held
every range, a formed cluster had a majority of all founders, so a founder that
came late could safely join. With ranges on some of the nodes, two founders of
five can form one range and leave another, placed on two late ones, without a
majority for good. So a founder creates its ranges only once all have recorded
that they are founders. A node whose peers changed before that goes by what the
others recorded; it used to join.

**Leaders** were spread by voter `r mod 3` in id order. Together with
consecutive placement this gave some of six nodes four ranges to lead and
others none, so the choice now goes by the cluster's nodes.

**Removing nodes** used to need a majority of the meta range only, which had
the same members as every range. Now each range they hold needs a leader and a
live majority, before and after: with nodes 2 and 3 of a range on 2, 3 and 4 down
and removed, nobody could change its members again.

**No table yet.** The planner that adds replicas only learned how many a range
should have: it adds a joining node where its slot has a replica to replace,
or where a range is on too few nodes. That covers founding, small clusters that
grow to the factor, and lost disks. The table of placements comes with moves,
which need it.

**The meta range** is on every node, but five vote at most, and an odd number:
the fourth of four voters makes no further loss bearable, and makes each
majority larger. The node list calls every node with a replica of it a member,
as it did when all of them voted.

**Readiness** asks only about the ranges a node is to hold, and only until it
was ready once: a node with none to hold would otherwise turn unready when
another node's removal gives it one.

## E-0260 · 2026-12-24 · Fix · A range comes back from a snapshot no older than it left

Affects: R-REPL-4c, E-0125, E-0251. Changes what an emptied range keeps on disk.

A node that deletes its replica of a range writes a deletion over each record, at
the record's own commit timestamp. Installing a snapshot over that is right as
long as the snapshot is at least as new as what was deleted: each record then has
a timestamp at or above anything older in the engine. E-0125 could rely on that,
as a replica that lags is always behind its leader's snapshot. A replica that was
deleted is not. Its successor may be sent a snapshot that the leader keeps for
some seconds for whoever asks, made before the deleted replica's last entries.

The versions those entries wrote, deletions among them, then hid records of the
snapshot, until the new replica had applied the same entries again. Entries that
depend on a hidden record did something else than on the other nodes: here a
cross-range transaction found no trace of its first part, and left its locks for
good.

The emptied range now keeps the index it was at, and its next replica asks for a
snapshot from there on. raft-rs has the means: a follower answers its leader with
the index it needs. A snapshot already on its way is dropped.

**Alternatives.** Dropping the range's files at once would need no such rule, but
the newest files hold every range's records and would have to be rewritten while
nothing may flush. Making leaders send only fresh snapshots is no guarantee: the
deleted replica may have got its last entries from another leader.

The simulator found it once replicas moved (seed 7), where it now also compares
the locks of all replicas that applied the same entries, at every step.

## E-0261 · 2026-12-24 · Fix · A learner that holds nothing is not caught up

Affects: R-REPL-4.

A learner is made a voter once it is within 64 entries of the leader's last
index. In a range with a shorter log, one that holds nothing passed: raft-rs
takes a member for active from the moment it is added, before it ever answered.
The range then counted on a voter that might not exist. With its node gone and
one of the other three voters down, it lacked a majority.

It now has to hold some of the log. Found by the simulation of moving replicas,
where a node lost its disk just then (seed 2018).

## E-0262 · 2026-12-24 · Decision · The meta range says where every replica belongs

Affects: R-PART-7, R-REPL-3, R-REPL-4, T-056. Changes the log's format and the
commands of the meta range. The owner decided on
`proposals/replica-placement.md`; this is the table of its third stage.

So far a range's members followed from what nodes announced: whoever joined on a
slot replaced what was there before. That cannot say that a range is to move. The
meta range now holds one table, changed by a command that names the version it
was planned against and does nothing if another came first.

- **Ids come from the log.** A new replica's id is its node's slot and the index
  of the command that placed it. So ids of a slot only ever rise, which deleting
  a replica needs (E-0251), and an id says how new a copy of the table must be to
  know the replica.
- **The id of the node** stands beside it. A node that lost its data comes back
  under another id, which is how the table's owner learns that the replicas it
  placed there are gone.
- **`leaving`** names replicas that are still members until their range reports
  otherwise. Without it a node would delete a replica that the range may still
  count on.

**The configuration records the version it follows**, in the change's context, in
the log and in snapshots. A leader whose copy of the table is old would otherwise
undo what its predecessor did. Where the members are right already, a change that
changes nothing records the version: raft-rs takes one that names node 0 for that.

## E-0263 · 2026-12-24 · Decision · How replicas move

Affects: R-PART-7, R-REPL-4, R-HA-5, T-056, T-007.

Three small functions decide everything, and each looks only at the state before
it: what the table says next (`plan_placement`), what a range's leader changes
next (`plan_move`), what a node does with its replica (`plan_replica`). There is
no plan spanning several steps that a new leader would have to take over. The
server and the simulator run the same ones.

**A range reports the version it carried out** once its members are the ones named
and a majority of them committed the change that says so. Only then does the
table drop the replicas that were leaving, and only then do their nodes delete
them. A voter that still believed in the old members could otherwise elect a
leader with the vote of a replica that is gone.

**One change of the table at a time per range.** A range is left alone until it
reports, unless it cannot get there: the simulator found three ways.
- A new replica on a node that is lost never catches up. It goes elsewhere.
- Any replica of the entry whose node lost its data meanwhile has to be replaced
  within the same move, or the leader never has the majority it needs to go on.
- A node still holding a replica that is leaving cannot take up another of the
  same range. The table refuses that, and the planner picks another node, or
  makes do with one replica fewer until the move is done.

**One replica at a time.** A node takes up one replica and gives up one at a time,
so that moves for balance do not slow it down much. One that lost its data gets
all of its replicas back at once, as before: until then its ranges lack a replica.

**Balance goes by the number of replicas**, not by their size or load: nobody has
measured that it matters, and with many ranges it evens out.

The simulation moves replicas on six nodes while nodes are drained, crash, are cut
off and lose their disks, and checks what the others do: linearizable registers,
atomic transactions, change feeds, equal replicas. It also found E-0260 and
E-0261.

## E-0264 · 2026-12-24 · Decision · The server moves replicas; a removed node leaves once it is empty

Affects: R-PART-7, R-REPL-4a, R-REPL-4b, R-K8S-5, R-HA-1, R-HA-5, T-056, T-051.
Replaces the removal rules of E-0150 and E-0259. Changes the announcements
between nodes and the list of nodes that clients get.

**Removal.** A removed node's replicas used to be taken out at once, so a check
had to make sure that each range could spare them, by what the leaders last
announced. Now a removal only says that the node is to leave. Its replicas move
like any others, and it is out once it has none. The check of the ranges is gone:
no removal can cost a range a replica that it needs. What is left of it is a node
that stays `leaving` because a range has lost its majority, and that is the truth:
the node's data may be needed. It also means that a removal can be taken back
while the node is not out yet, and that a node may restart meanwhile.

**Joining.** A node that joins holds the meta range and nothing else until the
table gives it something. It is ready once it is in the meta range, as it serves
any request by then. One that lost its data is ready once it has all replicas
back that the table says it has, as before: a rolling restart must not go on while
a dead replica counts towards a range's majority.

**The first table** is what the founders created, and comes before any node joins.
So a cluster as large as the factor behaves as it did: nothing moves.

**What waits, and for how long.** A new leader of the meta range first listens for
two election timeouts, or it would take nodes for down that it has not heard from
yet, and place replicas on the few it has. A node with a replica that was only just
placed there counts as lost after 60 s: a restart takes less, and as the replica
never held the range, being wrong costs one more copy. Neither is a setting.

## E-0265 · 2026-12-24 · Discovery · A failed move cost a range a replica that was fine

Affects: R-PART-7, R-REPL-3, R-REPL-4, R-HA-5. Corrects parts of E-0263. Changes the
stored table of placements.

A review of E-0263 found three cases in which moving left a range worse off than
staying would have. None loses data; each leaves it one failure closer to stopping.

- **A move to a node that then died gave up the replica it was to replace.** A
  node that still held a leaving replica could get no other, so with no other node
  left the range made do with one fewer, and deleted a complete copy. Now such a
  move is undone: the leaving replica is named again, under its old id. That is
  safe, unlike a new replica in its place, since its node still has its log and
  its votes, whether or not the range's members have already dropped it.
- **A new replica on a dead node was waited for if the entry changed again.** "New"
  meant placed by the latest change, and the next change to the entry made it old.
- **A replica could count as new again** after the meta range changed its leader,
  since what each range had carried out was only in the leader's memory.

The last two have one cause. The table now records the version that each range
last carried out, also when nothing was leaving, and a replica is new if it was
placed since. What the leaders announce only triggers that record.

A learner that is down, or a node without an address, no longer holds up the
range's other missing replicas either.

**A replica on a removed node stays until the move under way is done**, as it
still works. Replacing it at once let two such replicas take each other's place
for ever, which a random test of the planner found. The same test found two
ranges in the middle of moves that each waited for the node busy with the other's
replica, so such a range no longer waits for a node that takes up only one.

When fewer replicas are wanted, one on a node that is down goes first.

The simulation left these cases out: no disk was lost during a move, no node
stayed away for long, and none had a zone. It has all three now.

## E-0266 · 2026-12-24 · Decision · The replication factor changes by a command

Affects: R-HA-1, R-PART-7, T-056. Changes the messages for managing nodes.

The factor is a part of the table of placements, so changing it is one more change
of the table: the planner adds a replica to each range that has too few, or takes
one from each that has too many. `--replication-factor` only says what a cluster is
created with. The founders must still agree on it. Afterwards a node starts with any,
because after `zeta replication 5` the old setting would be wrong on every node, and
refusing it would mean restarting them all with another.

The command is safe to repeat, and applies whatever version the table has, unlike
a change that places replicas: two such commands, or one and the planner, need no
retries.

The meta range follows the factor only upwards: it lets more nodes vote for a
factor above five. A lower one does not take votes away, as nothing is gained by it.

## E-0267 · 2026-12-24 · Decision · A replica takes another's place in one step

Affects: R-REPL-4, R-PART-7, R-HA-1, T-056. Changes the rule of E-0113 that no
change needs a joint configuration.

Adding a voter and then removing one left a range with four voters in between. Two
of them can be in one zone, and if that fails at this moment, two of four are no
majority: the range stopped until the zone was back. A swap now goes through Raft's
joint consensus, in which the old three and the new three each need a majority.

- **The leader ends the joint configuration itself**, on its next tick, whoever
  leads by then. raft-rs can do it automatically, but not if the leader steps down
  before it has applied the first half (a TODO in its source). Nothing else changes
  the members until then: raft-rs would turn it into an empty entry.
- **The leader never swaps itself out.** It hands over first. Only a range with a
  single replica cannot do that, so there the new one votes beside it for a moment.
- **A replica counts as moved only after the joint configuration ended**, and a
  majority of the new voters committed that.
- The meta range does the same for a node that lost its data: the new replica takes
  the place of the dead one.

A test loses both nodes, or the leader, at each moment of a swap. The simulation
swaps replicas throughout.

## E-0268 · 2026-12-24 · Discovery · A node taken back late could hold data it would not start on

Affects: R-REPL-4b, R-K8S-5, R-PART-7. Corrects parts of E-0264.

A review of E-0264 found that a removed node marked its data as soon as no range had
a replica on it, while the operator could still take the removal back until the node
had also left the meta range. A node admitted in between got replicas again, on data
that it would refuse to start on. Two such nodes, and a restart, and ranges would
have lost their majority to a file.

**A node is out when the meta range is rid of it**, and marks its data only then. It
cannot see that itself, so the meta range's leader tells it, as it already did for
nodes that were down. It falls silent before it marks anything. If it was admitted and
added again at that moment, the others take it for dead, and place nothing on it.
So whichever comes first, either the node is back with all it has, or it is
out and says so. Only the mark keeps a node from starting, no longer its own table,
which may be older than its admission: a node stopped before it was told starts, asks,
and is told.

A founder that left the meta range is always out, admitted or not. It does not
announce itself, so nobody would add it again.

**Readiness** changed in two ways. A node waits only for the ranges that lost a
replica with its data. Replicas that it takes over from other nodes do not count,
since those stay until it has them: with large ranges, a rollout that adds nodes
would otherwise have waited for all of the copying. And it does wait for a range
whose lost replica was already placed elsewhere, but still counts there, which
E-0264 had missed.

Also from that review: a replica could be placed on a node whose removal had just
been decided, and a removal could wait for ever for a node with two dead replicas in
the meta range.

## E-0269 · 2026-12-24 · Fix · A replica could stand for election by outdated members

Affects: R-REPL-3, R-REPL-4, R-STOR-3. Implements the log's recovery.

raft-rs takes up a change of a group's members when it is committed, not when it
is in the log. That is safe because a leader proposes a change only after it
applied the one before, and because whoever receives the second also receives a commit
index that covers the first; raft-rs then does not campaign before it has
applied that. But the log writes the commit index after the entries. A power loss
that tears the write between the two leaves a follower with both changes and the old
commit index. After a restart it stood for election by the members from before both.
Cut off together with a voter that the changes had removed, it won, next to the
leader that the new members had, and both took writes.

This is as old as membership changes, but it used to need two changes that happened to
arrive in one append. The halves of a swap (E-0267) follow each other within
a tick, so one follower that lags is enough. A review of the swap found it.

**On opening its log, a replica takes every membership change that another one follows
as committed**, which follows from the rule for leaders above. Writing the commit
index before the entries would not do: a tear would then leave a commit index
that covers older entries, which the lost ones were to replace.

**A paused replica** broke the same rule in another way. While it fetches a snapshot
it applies nothing, but raft-rs takes every entry handed out as applied. So such a
replica could stand for election by members it knew to be outdated, and as leader
start another change on top. The simulator found one that ended a swap a second
time, which no replica could apply (seed 65035). Now a replica that knows of
a committed change it has not applied neither stands for election nor starts a change
(`Replica::members_outdated`).

Holding such a replica back must not cost its vote. raft-rs ignores requests for a
vote from whoever heard from a leader lately, and measures that with the same timer
as its own candidacy, so a first version that only reset the timer kept the range
without a leader for as long as the snapshot took. Now the replica forgets a leader
that it no longer hears. And it drops a snapshot that its log has passed, which a
new leader with a longer log may bring about, rather than wait for it.

## E-0270 · 2026-12-24 · Decision · No bulk load

Affects: R-API-8. Follows E-0157.

The owner dropped bulk load. It was never built as something of its own: the
spec used the name for many `write_many` batches, which remain, and the
roadmap kept open an import of sorted runs that bypasses the log. Neither is
mentioned there any more.

## E-0271 · 2026-12-24 · Decision · `write_many` is called `batch` everywhere

Affects: R-API-8, the wire protocol. Follows E-0237.

The clients' API already had only `batch`, while the protocol's request, the
Rust client's `raw` layer, the server and the metric label `op` still said
`write_many`. The owner wants one name, so all of them say `batch` now. The
protocol's `BatchRequest` carries only a batch's writes; its reads travel as
`get_many` and `get_by`, as before. Field numbers are unchanged.

## E-0272 · 2026-12-24 · Decision · The quick tier compiles with a profile of its own

Affects: SPEC §10.1.

The quick tier had come to take several minutes, nearly all of it compiling.
Every test program was built as a release is, with thin LTO and one codegen
unit, and each program repeats that work for all it links. After a change to
`zeta-core`, building the tests took 93 s, and all Rust tests ran in about
80 s.

- **A profile `quick`**, without LTO, with 16 codegen units and incremental:
  the same build takes about 20 s, and from nothing 2.5 minutes instead of 4.
  The simulators, the model-based tests and the LSM tests run as fast, within
  6%. Debug assertions stay off, as in a release.
- **The full tier still tests a release**, by `PROFILE=release`. What only
  LTO brings out is found there, at the end of a session.
- **Seeds in parallel.** `an_idle_range_deletes_what_has_expired` alone took
  28 s, one seed after another. It and its neighbour now run their seeds on
  all cores. The seeds and the checks are the same.
- **Splitting the tier does not help.** `cargo test --workspace --exclude x`
  resolves features differently from the whole workspace, so it compiles most
  crates again.

## E-0273 · 2026-12-24 · Fix · The check for returned nodes looks only at leaders that have applied the removal

Affects: R-REPL-4b, R-VER-2. Human-approved (T-095). Only the simulator.

`check_removed` asserts that no leader counts a removed node as a member
again. It looked at the leader of the newest term among those leading. Two such
leaders still go by the old members, and nothing is wrong: one that was
deposed and never heard of the removal, and a new one that holds its entry but
may not take it for committed until an entry of its own term is. Seven seeds
of the extended tier and of a later search failed for this.

The check now notes how far the first leader without the node had applied. The
removal is at or below that index, so a leader that has applied as much has
applied the removal, and if it lists the node again, somebody added it. Seed
30000055 is a regression test. Leaders made to add the node again are still
caught, in six of eight seeds tried.

This entry was E-0255 until the merge with the public main branch, which had
one of its own; T-115 and T-116 became T-125 and T-126 for the same reason.
Commit messages before the merge use the old numbers.

## E-0274 · 2026-12-24 · Decision · The next steps are GitHub issues, and the board starts agents

Affects: TODO.md, how work starts.

The owner wants to plan work on a board and to start an agent from it.

- **Issues, not TODO.md,** for what is next. "Later" and "Issues" stay in the
  file until this has proved itself.
- **The status says whose turn it is.** Todo and In review are the owner's, In
  progress is an agent's. Moving an issue to In progress starts an agent; one
  with a question moves it back to Todo. Statuses cannot be added, so there is no
  "Needs you", only a label.
- **How.** A repository's own board, since a change of an issue's status starts
  a workflow, which a move on a project's board does not on a personal account.
  `.github/workflows/board.yml` adds the label `agent`, for which a cloud task
  listens. So no access token is stored. Status changes cannot start a cloud task
  themselves, nor be limited to the owner's.
- **Only the owner's account counts,** as the repository is public.
- **At most two agents at once.**

## E-0275 · 2026-12-24 · Fix · Test servers die with their test process

Affects: the Go client's tests.

Eighteen `zeta-server` processes were found still running a day after the test
runs that started them. Go runs no cleanup when a test binary passes its time
limit, panics or is killed.

The tests now start servers through `clients/go/internal/testserver`, which
also tells a watcher shell their process ids. The shell holds a pipe to the
test process and kills those servers when it closes, which the system does
however the process ends. It needs nothing from the server, so no flag was
added for tests alone.

## E-0276 · 2026-12-24 · Discovery · Agents in the cloud cannot set an issue's status

Affects: `.github/workflows/board.yml`, E-0274.

Claude's cloud sessions reach GitHub through a proxy that refuses its GraphQL
API, whatever the token, and `gh issue` and `gh pr` with it. Only REST calls
(`gh api repos/...`) work. The board's statuses are set through GraphQL.

So an agent only adds a label, and the workflow sets the status and notifies the
owner: `needs-you` for a question, `needs-review` for a pull request that is
ready. The workflow used to wait for a pull request to be opened, which would
have missed a second round of work on one that is open already.

## E-0277 · 2026-12-24 · Decision · A guard per test server, not a shared watcher

Affects: the Go client's tests. Replaces the mechanism of E-0275.

The owner found the watcher too elaborate. Each server is now started through
a shell that leaves a helper behind and becomes the server; the helper kills
it once a pipe from the test process closes. That needs no list of process ids
and no check for reused ones. macOS has no equivalent of Linux's parent-death
signal, so a shell is still involved.

## E-0278 · 2026-12-24 · Decision · No limit on how many agents the board starts

Affects: `.github/workflows/board.yml`, E-0274.

The board started at most two agents at once. The owner had this removed: agents
run in the cloud, not on the owner's machine, and each works on a branch of its
own. What bounds them now is the usage limit of the owner's plan, which they
share with all other sessions, and Claude's own limits on starts per hour and on
tasks at the same time. Past those, a start is dropped and the issue stays in
"In progress" with no agent.

## E-0279 · 2026-12-24 · Discovery · An idle node spent its time waiting for its own locks

Affects: replica threads, the log writer, the storage threads.

The owner asked for less CPU use when idle, so that a cluster can start with
many ranges (T-114). The guess was heartbeats. The profile said otherwise: with
256 ranges a node had only about 1,800 wake-ups a second, but each made a replica
thread ask every one of its replicas for the state of the log, under the one
lock that all of the node's ranges share. After each fsync the log writer woke
all ten threads at once, which then queued for that lock.

- **A thread is woken only for a log write it waits for.** It names the job, then
  asks whether that is durable; the writer publishes the job, then looks at who
  waits. One of the two sees the other, so no wake-up is lost. Two things had
  come to rely on every thread waking all the time, and would have waited for
  the next tick, up to 100 ms: maintenance, so thread 0, which does it, is
  still woken after every fsync; and installing a schema change in the ranges
  of other threads, so thread 0 wakes them once it has applied one.
- **A replica reads its log's bounds without the lock.** The guard through which
  a group is changed publishes them, so no change can miss it.
- **Maintenance first looks whether there is anything to do,** one range at a
  time, before it stops them all.
- **Storage threads sleep until woken,** rather than look every 5 ms. That was up to
  a third of an idle node's CPU time with the default 12 ranges.

CPU time of an idle node, three on one Mac with 10 replica threads, data on a RAM
disk, every range on every node, the two builds side by side:

| Ranges | Before | After |
|---|---|---|
| 12 | 2.6% of a core | 1.9% |
| 64 | 8% | 4% |
| 256 | 32% | 9% |

What is left is mostly messages between nodes, which is replication's to change.
Tried and dropped: having healthy followers report their storage debt (E-0079)
less often. It saved little, and a report or two lost would have made a leader
forget a healthy follower and slow writes down for the sake of another.

## E-0280 · 2026-12-24 · Decision · GitHub issues replace TODO.md

Affects: CLAUDE.md, TODO.md (deleted), E-0274.

Open work was in two places: next steps as issues, the rest in TODO.md. All of
it is issues now, and agents open one for whatever they put off or notice, in
Backlog, where new issues land by themselves. Parallel agents also no longer
edit the same file.

Each entry was checked against the code first. T-018 was done, as were parts of
others. Documents, code and older entries keep the old numbers:

T-003 is #57, T-004 is #58, T-005 is #59, T-006 is #60, T-007 is #61, T-008 is
#62, T-009 is #65, T-012 is #68, T-013 is #69, T-014 is #99, T-015 is #101,
T-019 is #70, T-021 is #33, T-023 is #100, T-024 is #66, T-025 is #67, T-026 is
#78, T-027 is #77, T-028 is #76, T-029 is #75, T-030 is #74, T-031 is #73, T-032
is #72, T-033 is #71, T-035 is #21, T-038 is #23, T-039 is #24, T-040 is #25,
T-041 is #22, T-042 is #32, T-043 is #31, T-044 is #30, T-045 is #29, T-046 is
#28, T-047 is #26, T-048 is #27, T-050 is #47, T-053 is #49, T-054 is #46, T-056
is #53, T-058 is #52, T-059 is #50, T-060 is #51, T-061 is #20, T-062 is #64,
T-063 is #98, T-064 is #16, T-065 is #18, T-066 is #17, T-067 is #19, T-068 is
#54, T-069 is #55, T-071 is #15, T-072 is #12, T-073 is #35, T-074 is #44, T-075
is #45, T-076 is #36, T-078 is #42, T-079 is #43, T-080 is #41, T-082 is #40,
T-084 is #37, T-085 is #39, T-086 is #38, T-087 is #11, T-088 is #10, T-089 is
#56 (on the gateway), T-090 is #9, T-092 is #97, T-094 is #96, T-096 is #90,
T-097 is #95, T-098 is #92, T-099 is #94, T-100 is #86, T-102 is #79, T-103 is
#80, T-105 is #85, T-106 is #81, T-107 is #14, T-108 is #13, T-109 is #84, T-110
is #83, T-112 is #82, T-113 is #93, T-114 is #87, T-115 is #48, T-116 is #63,
T-117 is #89, T-118 is #91, T-119 is #102, T-120 is #34, T-121 is #103, T-122 is
#104, T-123 is #105, T-124 is #106, T-125 is #88.

## E-0281 · 2026-12-24 · Decision · CI runs the full tier for pull requests

Affects: `.github/workflows/scaled-tests.yml`, CLAUDE.md, SPEC §10.1.

The board's agents ran the full tier in their cloud sessions before opening a
pull request, which delayed it. CI runs the scaled tests on pull requests
now, beside the quick tier, so an agent opens one once the quick tier passes.
Only on those that change `zeta-core`, `zeta-replica` or what they are built
from: the scaled tests cover nothing else, so more seeds would tell nothing.
The spec's rule stands: the full tier passes before a merge. Work committed to `main` directly has no pull
request, so its session still runs the full tier itself. CI's quick tier uses
the `quick` build profile, where `scripts/test-full.sh` uses `release`; the
scaled tests use `release` in both.

## E-0282 · 2026-12-24 · Discovery · Bulk operations are tested under faults

Affects: R-API-8, R-API-6, R-CONS-2, R-VER-2. Follows E-0157, E-0158. Only tests.

Nothing had tested batches and range deletes with faults, nor a batch sent again
after its answer was lost, nor a scan whose pages a load balancer spreads over
the nodes (#15). Now the range simulator, the end-to-end tests and the Go
client's do. None of them failed for a bug in bulk operations. Writing them showed
one that they do not reproduce: a range delete's step that the client gave up on
may still run after a later attempt was answered (#120).

- **Runs of their own in the simulator.** Bulk clients add log entries, which
  shifts every later random draw, so in the existing runs the regression seeds
  would no longer reproduce their bugs.
- **Exact answers, not a history to search.** Each bulk client has a keyspace to
  itself and knows what every answer must be, so a write that ran twice or a
  record that a step missed shows at once. The bugs of E-0158 were put back to
  try it: resuming after a prefix fails in the first seeds, a step that reads
  without a permit in about one seed in forty, which the full tier reaches.
- **Moves take longer with bulk writes.** The state of a range is then many of the
  simulator's small chunks, and a leader keeps its log while a follower fetches
  a snapshot (E-0077). The first version took both for errors: forty log segments
  after four quiet seconds, and a replica without data. These runs wait until
  nothing has moved for two seconds.
- **Behind a load balancer** a strong scan is as good as elsewhere while the leader
  stays, since it serves every page. One in another mode loses only the hold: past the history
  window, a node that has not served it before answers `SnapshotExpired`.

## E-0283 · 2026-12-24 · Decision · How the linearizability checker sees reads that may be stale

Affects: R-VER-2, R-VER-3, R-CONS-3..6, `zeta-replica/tests/sim.rs`.

A read in the `session`, `bounded` or `as_of` mode may return an old state, so
its own call and return times would make a correct history look wrong. The
checker needs no change, only other times: the read is called when the oldest
state it may return was current.

- **`session`:** when the last called of the client's operations that have
  returned was called. Not when it returned: a write by another client can
  commit after this one's and be acknowledged before it.
- **`bounded`:** the bound before the read, and the most that two nodes' clocks
  can differ by. The bound is measured by the serving node's clock, against
  timestamps from the leader's, so skew does shift it by that much.
- **`as_of`:** the call and the return of the operation whose response reported
  the timestamp. The state at it is one the range had in between.

These times are looser than what the modes promise, so the simulator also
compares each read with the model's state at its snapshot's log index, and that
index with what the client was told before.

The reads run in seeds of their own. They need timestamps that follow the clock,
and those bring entries that move only time (E-0130), which would have changed
what every seed in the other test's regression list does.

## E-0284 · 2026-12-24 · Fix · A test of expired records reads as of their expiry

Affects: `scans_and_range_deletes_pass_over_expired_records`.

The test wrote 5000 records, let them expire and expected a strong scan to meet
a page of nothing but expired ones. On a busy machine it failed now and then:
the leader deletes a thousand per entry, and may be done before the scan. That
expectation was the test's own; R-API-9 does not say how long expired records
stay stored, so the spec is unchanged.

A scan as of the moment the records expire does not depend on timing. One
transaction writes them, so they expire together, and with nothing else to
write the range has no entry until a second after it (R-TXN-10). With a shorter
time to live, no entry can have deleted any by then, and the history kept for
reads at a timestamp shows them even once they are deleted.

A range delete reads the latest state, so that it meets such a page cannot be
guaranteed here. The test runs it right after the records expire, which makes
it likely, and checks only what it deleted.

## E-0285 · 2026-12-25 · Decision · `add` is `increment` in the protocol too

E-0230 renamed `Add` to `Increment` in the client APIs, as beside `Insert` it
sounds like adding a record, and left the protocol alone. The owner asked for
the protocol to follow: `IncrementRequest`, the `increment` fields of
`Request`, `TxnOp` and the log's operation, `WriteResult.incremented`, and the
server's `op="increment"` metric label. Affects R-API-7.

- **Field numbers are unchanged**, so the bytes on the wire and in the log are
  the same. Only generated names and the metric label differ.
- **The engine keeps `WriteOp::Add`** and `WriteOutcome::Added`: they are not
  part of the protocol.

## E-0286 · 2026-12-25 · Decision · One Checks workflow, and merging requires it

Affects: `.github/`, `scripts/`. Changes E-0053 and E-0281.

The ruleset for `main` had a rule for required checks that named none, so
Dependabot's pull requests merged seconds after they opened, before CI ran
(#131). And the names in a pull request said little.

- **One workflow, Checks,** holds what a pull request must pass: Code quality,
  Tests, Crash recovery, Transaction simulation, Cluster simulation and
  Security & licenses. `main` requires each, and the repository allows
  auto-merge, so Dependabot's merge waits for them.
- **No summary check.** Requiring each job needs no extra one; the price is
  that renaming or adding a job means changing the ruleset.
- **Jobs are skipped, not workflows.** A skipped job passes; a workflow left
  out by a path filter leaves its required check pending for ever.
- **Run side by side,** lints no longer delay the tests, nor one group of
  scaled tests another. The repository is public, so runners cost nothing:
  E-0053 kept CI small for the free plan's minutes.
- **Skipped as before or more:** scaled tests unless the engine, replication or
  protocol changes; code checks on documents alone; the audit unless
  dependencies change. All of them run weekly.

## E-0287 · 2026-12-24 · Discovery · What the check across ranges found

Affects: R-CONS-1, R-CONS-7, R-TXN-7, R-VER-3, R-HA-2b.

The range simulator now checks R-CONS-1 across ranges. Records carry
versions, and every value names the transaction that wrote it, so what clients saw gives
the order directly, as in Elle, and no search is needed. Real time counts
between accesses that share a range, which permits exactly the anomaly of
R-CONS-7. With clocks up to 250 ms apart, 60 of 512 runs had that anomaly
and none had a violation.

**Clocks must travel with messages.** The simulator's messages carried no
clock, though the server's do (R-TXN-7). Without it the new check failed on
seeds 7 and 9: a write after an acknowledged cross-range transaction, to
another record of one of its ranges, committed below it, and a snapshot had
the write without the transaction. The load on cells now stamps messages.
The other tests do not, so that their seeds replay unchanged.

**The code still allows that order (#117).** A participant learns the
commit timestamp when it resolves its part, after the acknowledgement. What
hides it is that nodes pull each other's clocks forward all the time. A lost
or late message leaves a gap. Strong reads cannot see it, as they meet the
locks, and a condition on a record of the first transaction orders the two.
Ways out: widen R-CONS-7, or have the coordinator tell the ranges whose
clocks are behind the commit timestamp before it acknowledges.

**A strong `get_many` over several requests can be stale (#116).** Found by
reading the code, and reproduced on one `Db`: transaction T prepared x at
105, and commits at 200 in another range. A first request that does not ask
for x reads at 110. The second waits for T's lock, then reads x as of 110:
the value before T, though T was acknowledged before the read began. Neither
simulator runs such reads.

**Planted bugs.** Snapshots at a different timestamp in each range, and
strong reads served by any replica, both fail within two seeds. Strong reads by
whoever thinks it leads, without a lease, passed 16 seeds: an old leader is
too rare here, and `sim.rs` tests that case.

**The drift bound.** SPEC now states the 1% that E-0156 suggested and the
simulator tests. Nothing detects a clock beyond it, so the fallback that
R-HA-2 asks for then does not exist (#118).

## E-0288 · 2026-12-25 · Experiment · A Raft of our own would not make Zeta faster

Affects: R-IMPL-5, which stands. Details: `research/building-our-own-consensus.md` §9.

The owner asked how much performance a custom Raft could bring, as raft-rs is
hardly maintained. R-IMPL-5 allows one if a profile shows the library causing
real problems. None had been made of the library itself.

**Measured** on a RAM disk, where syncs cost almost nothing and the library's
share is the highest it can be. In three nodes under W2 and W3, raft-rs and the
protobuf encoding of its messages take 0.5-7% of the replica threads' work, and
under 5% where such a thread is near its limit. That is the most a core that costs
nothing could give back. Applying takes 52-85%. A commit costs the library 2-4 us
over all three replicas, shared by all the writes in its entry, against
0.75-2.7 ms for a log sync.

**Dead ends.**
- raft-rs's master branch costs the same as 0.7.0.
- Halving the messages per commit (`skip_bcast_commit`) gained nothing at 64
  requests in flight and lost 7-14% at 512.

**What stays true** is that raft-rs is a risk to correctness: fixes do not land,
and one of its open bugs reaches Zeta. A range's only voter sends entries in a term
that it could forget in a crash, so a learner beside it can come to hold different
data (#132). That argues for a vendored copy with fixes (#61), not for a new
implementation.

## E-0289 · 2026-12-25 · Decision · Zeta builds raft-rs from its own copy

Affects: R-IMPL-5 (the choice of library stands), `third_party/raft-rs`.

The owner chose this after E-0288. A fix that raft-rs does not merge, or merges
and does not release, can now reach Zeta. The last release, 0.7.0, is of 2023.

**The base is master** at `b7a2521`, not 0.7.0: it holds three years of fixes,
costs the same (E-0288), and new fixes are written against it. Zeta needed no
change to build on it. The first commit holds the files as they were upstream, so
the history of the directory is the list of our changes.

**Its tests came along** and are part of the workspace, so the quick tier runs
them, a few seconds in all. Benchmarks and examples did not.

**Kept: the rust-protobuf codec, and `protobuf-build` 0.14** where master asks for
0.16. From 0.15 on, that crate compiles protoc from C++ source
(`protobuf-src`), used or not, which adds minutes to a clean build. We have a
protoc already (E-0035). The `prost-codec` feature does not build this way, and
nothing uses it. Moving to it would drop rust-protobuf 2 and its advisory (E-0041).

**Only what Zeta can reach is fixed.** Of the bugs known to be open upstream:

| raft-rs issue | In Zeta |
|---|---|
| 613: a lone voter sends entries of a term it could forget | reachable |
| 611: a leader applies its own removal | handled in `Replica` (E-0186) |
| 615: a late snapshot removes acknowledged entries | `Replica` drops such snapshots; no test yet |
| 616: a snapshot asked for at an uncommitted index | asks only from an index it applied |
| 610: an election between persisting and applying a snapshot | both happen in one step |
| 609: a removed node is told to campaign | only a server started alone does so |
| 595: a ReadIndex message without entries | no node sends one |

**The cost:** advisories name crates by where they come from, so `cargo deny` may
no longer report one against `raft` itself. Watch upstream's issues instead (#61).

**`fxhash` became `rustc-hash`:** the audit reports unmaintained crates only where
our workspace depends on them directly, which it does now (RUSTSEC-2025-0057). It is
version 1, which has the same hash function. raft-rs lists members in the order of its
hash maps, and with version 2 its own tests fail on another order. Zeta does not
depend on it.

## E-0290 · 2026-12-25 · Fix · A range's only voter sends nothing of a term it could forget

Affects: R-REPL-5 (new), `third_party/raft-rs/src/raw_node.rs`. raft-rs issue 613, #132.

A leader's messages leave before its own log write, which is safe because its
term and vote are durable: it wrote them before it asked for votes. A range's
only voter asks nobody. It wins in the step that starts the election, so its
entries could reach a learner first. After a crash it led the same term again and
put other entries at the same indexes. The learner kept the old ones, and
Raft compares only index and term, so nothing noticed. It takes a replication
factor of 1, and a replica being added or moved.

**The fix is in our copy of raft-rs**, not in `Replica`: only the library knows
which ready first carries a new term or vote. Until that one is
persisted, a leader's messages wait for the log like a follower's. Leaders that
others elected never wait, so ranges of two voters or more send as before.

**The simulator could not see it:** every simulated range had three voters or
more. A simulation of one voter and a learner does now. It found nothing until
only the voter's disk was slow: with both slow, the learner's answers came too late
for the voter to have anything to send in time. Without the fix, 6 of 40 seeds fail.

## E-0291 · 2026-12-25 · Decision · raft-rs's messages are encoded with prost

Affects: `third_party/raft-rs`, the Raft log's records, R-IMPL-4. Ends E-0035 and
the first advisory of E-0041.

The owner chose this. raft-rs used rust-protobuf 2, which is no longer maintained
and can recurse without bound on a crafted message, on the path that parses what
peers send. `prost` stops at 100 levels, and Zeta's own protocol uses it already.
rust-protobuf, `protobuf-build` and `scripts/protoc-compat` are gone, and so is
the other codec: one is enough for a copy that only Zeta uses.

**Not raft-rs's own prost feature as it is:**
- It makes `bytes` fields `Vec<u8>`, so each clone of an entry, into the log,
  a message and the apply, would copy its data. They stay `Bytes`.
- Its accessors panic on an enum value they do not know, so one bad frame from a
  peer would stop the node. They read the default, as rust-protobuf's did: for a
  message's type, one that Raft refuses.
- Its build compiles protoc from C++ source (E-0289). Ours calls `prost-build`.

**The log's records are the same byte for byte.** That took `packed = false` on the
lists of a configuration's members, which prost would pack. Messages between nodes hold
the same bytes in another order, which either side reads. A test compares both with
what rust-protobuf wrote.

**Speed**, in memory, one append: encoding takes 107 -> 82 ns and decoding
140 -> 101 ns with an entry of 128 bytes, 798 -> 711 and 1572 -> 1280 ns with 16
of 1 KiB, and the same as before with 256 KiB. Too little to see in a benchmark of Zeta
(E-0288).

## E-0292 · 2026-12-25 · Decision · One pacer, without a lock that writes wait for

Affects: R-LAT-4, R-EXEC-1. Follows E-0071.

Every write of every connection took the pacer's mutex, even with nothing to
pace. A write now reads the rate and takes its turn with atomic operations.
What changes the rate stays behind a lock, which a write only tries: it is
needed about once in 100 ms, and whoever finds it taken goes by the rate as it
is. Given the same writes one after the other, the pacer decides exactly as
before: checked once against the old code, over 15 million random decisions.

**Not a pacer for each range or thread.** They would follow the one debt of the
one engine, so each would need a share of the rate, and a burst in one range
would be refused while others left theirs unused. When each core has its own
engine (#25), each gets its own debt and pacer. Until then the writes still
share what the pacer counts, as they do for admission, and brief locks for
reading the debt: the quorum's, and the engine's version.

**What the simulation found.** Pacing holds the debt with 240 MB/s of writes on
a disk of 1 GB/s, but not with twice as many: then writes still stand still for
a good part of the time (#150). R-LAT-4 now says so. The policy is unchanged
here, since a better one has to be measured. A model of the disk must let one
thread flush while another compacts, and install a merge only when it is
written. A first one did neither, and showed stalls that a node would not have.

## E-0293 · 2026-12-26 · Discovery · The rest of an idle replica thread's wait for the log's lock

Affects: the log's handles, replica threads.

A second look at an idle node with 256 ranges (E-0279), after a review of the code
by another model. Half of what its replica threads were seen doing was still
waiting for the lock of the log that all ranges share, to ask for things that only
the asking range changes.

- **A handle now knows more without the lock:** the term of the last entry, which
  raft-rs asks for on every pass and message; the replica held; which
  change its members reflect, and whether a swap is under way; and the writer.
- **A flush with nothing to do takes no lock.** A replica flushes after every
  message, a heartbeat's answer included. It still locks while a compaction's
  record is on its way to the disk or the segment is full.
- **Smaller:** a leader asks whether it may start a read round only when it wants
  to; a pass looks through the queued writes only if there are any, and its loop
  over the ranges reads the clock once rather than per range while no request
  waits.

CPU time of an idle node, three on one Mac with 10 replica threads, data on a RAM
disk, both builds running side by side:

| Ranges | Before | After |
|---|---|---|
| 12 | 2.8% of a core | 2.9%, no difference |
| 64 | 3.8% | 3.3% |
| 256 | 15.5% | 12.3% |

The figures move by up to a factor of two with what else the Mac does, so only
builds measured side by side compare.

Tried and dropped:

- **Sending the report of a follower's storage debt inside its answer to a
  heartbeat.** It costs slightly more: only a third of the answers were ready in
  the same pass. The others waited for the log write under way, any range's, so
  the report went by itself.
- **Letting an answer that wrote nothing wait only for its own range's writes,**
  with and without the above. No measurable difference (8.5% to 8.7%), so not
  worth a change to when a replica may answer.

## E-0294 · 2026-12-26 · Decision · A node reports its storage debt once, not once per range

Affects: write pacing (R-LAT-4), the protocol between nodes, the replica.

Since E-0079 every follower replica told its leader how far its node's storage was
behind, every heartbeat interval. All ranges of a node share one engine and one
log, so with 256 ranges a node sent the same few numbers some 860 times a
second, and each report woke a replica thread of the leader. Looking for ways to
merge them with the answers to heartbeats (E-0293), the owner found that far too
many.

- **A node now sends one report every heartbeat interval (200 ms) to each node
  that leads a range it holds:** at most 10 a second from each node of a cluster of
  three, whatever the number of ranges.
- **It goes into a table beside the replicas,** as announcements of leaders do,
  and wakes nobody. The leader's replica threads look at it on each tick instead
  of on every pass.
- **What pacing does with it is the same:** the debt of the healthiest followers
  that complete a quorum, none if too few reported within an election timeout.
- **A follower counts only if it answered the leader within an election timeout.**
  A report names a node, not a replica. A node that lost its data reports for its
  new replica while the old, dead one is still a voter (E-0114), and the leader would
  have taken the old one for the healthiest follower and not have noticed that the
  only one left was behind. The review found this.
- **A removed node reports nothing,** as it acknowledges nothing.

`PeerStatus` is gone from the protocol. The replica no longer keeps reports, so
the simulator checks which debt a leader picks, and a test with three servers
that the reports arrive and expire.

**It saves messages, not measurable CPU time.** An idle node with 256 ranges used
8.3% of a core with this and 8.5% without, averaged over six rounds with the builds
side by side and started in changing order. Single rounds differed by up to two
points in either direction. A first single round had shown a full point of gain,
and the next one a loss: at this level one round proves nothing.

## E-0295 · 2026-12-26 · Decision · The flush waits for the log, not every range

Affects: R-LAT-1, R-PERF-4. Changes the freeze rule of E-0082 (#30).

The state of a range must not be durable ahead of its log. The store kept to this
by freezing the shared memtable only at a moment when nothing applied was ahead
of the log. With many ranges there is hardly such a moment, so past twice its
size it waited for the log's fsync with every range locked (E-0082), and before
that it locked every range again and again to look for one. Since E-0103 this
stopped all replica threads.

Now the store freezes at once and notes the last log write handed over. The
flush writes its runs, then waits for that log write before the manifest names
them. The wait is on a storage thread, and by then probably over. A replica thread
can still meet it where it waits for a flush: to make room past `max_frozen`, or
to install a snapshot.

The old rule also kept checkpoints apart, by chance. Without it, a range that had
its flush but had not yet acted on it would have been frozen for again and again,
so a range now asks only while a freeze would help it.

- **Rejected: waiting before locking the ranges.** By the time they are locked,
  the threads have applied more that is not yet durable, so a wait under the lock
  remains.
- **Not measured.** The share of the old pause in p99 is unknown, and so is the
  gain. What remains is the time to lock every range, each of which may be in
  the middle of a pass, with an fsync of its own in rare cases.

## E-0297 · 2026-12-26 · Decision · Large values may fill the cache's free room

Affects: R-LAT-1. Changes the limit on cached values of E-0172 and E-0175.

Values could take at most an eighth of the block cache, and only from their
second miss on, also while the rest of the cache was empty. A node whose data
fitted in its cache therefore read most values from their files, forever.

Now a value is cached at once while its shard has room. When the shard is full,
values beyond their eighth go first, before any run block, so with data far
beyond the cache nothing changes. A single value larger than that eighth
(512 KiB with the default cache) is still never cached.

Measured on a Mac with a RAM disk, one node, records of 1 KiB, the builds in turn:

| Load | Before | After |
|---|---|---|
| W4 (100 records through an index), 100 k records, 256 MiB cache | 18.3-19.2 k/s, 366-380 µs of CPU | 27.3-27.7 k/s, 201-207 µs |
| W4, 200 k records, 32 MiB cache | 12.0-12.6 k/s | the same |
| W1 (point reads), 100 k records, 256 MiB cache | | 5-10% less CPU |

E-0175 found no difference between ways to read large values because its data was
beyond the caches. A cache has to be measured with data that fits it, too.

**Tried in the same session and dropped,** as each gained about 2%:

- **Gathering the log records of several ranges into one write.** With 12 ranges it
  made a sixth of the log's writes (134 k to 21 k), for 2% more overwrites per
  second on three nodes, and p99.9 was no better.
- **Letting messages to another node wait one turn of the scheduler,** so that they
  share a write to the socket, as answers to clients now do. It gave 2% under a
  heavy load and cost 2% of the median under a light one: the replica
  threads, which send them, do not run on that scheduler.
- **Letting large answers wait for others too.** Index scans, whose answers have
  110 KB, lost 17% of their throughput. So only a connection with less than
  16 KiB to send waits. The first measurements missed this, as they looked at
  small answers only.
- **The same for requests in the Rust client.** Point reads fell from 280-299 k/s to
  251 k/s, though their p99 fell from 1.3 to 0.9 ms.

## E-0298 · 2026-12-26 · Decision · A node coordinates 512 transactions across ranges at once

Affects: R-TXN-6, R-LAT-2 (#162).

With thousands of transactions across ranges in flight, throughput collapsed and
requests failed. The counters showed why: about 50,000 transfers had taken
700,000 attempts and 1.4 million recoveries. The more transactions hold locks at
once, the more meet an older one, give way and start again, each time with new
log entries in every range. That makes all of them slower, so locks are held longer.

Now a transaction waits for one of 512 turns before it locks anything, for at most
half of the time it has left. On a Mac
with a RAM disk, 100 k records, closed loop:

| Load | No limit | 256 | 512 | 1024 |
|---|---|---|---|---|
| W7, one node, 6 ranges, 8192 in flight | 5.6-6.8 k/s, 6-7 k errors | 33.5 k/s | 35.6 k/s | 35.0 k/s |
| W8, the same | 0.3 k/s, 8 k errors | 6.5 k/s | 6.0 k/s | 5.0 k/s |
| W7, three nodes, 12 ranges, 3072 in flight | 25.4 k/s, p99 402 ms | 21.2 k/s, 222 ms | 24.5 k/s, 198 ms |  |
| W8, the same | 0.9 k/s, 2 k errors | 2.5 k/s | 2.3 k/s |  |

No run with one of these limits had an error; with 2048, W8 failed
again. W7 with 64 in flight is as fast as before.

- **512, not 256.** W8, where orders compete for a few items, prefers fewer. But a
  limit must not hold back transactions that do not compete: with 512 a node can
  still finish 50 k/s if each takes 10 ms, more than it has the CPU for.
- **Dead end: waiting longer before recovering a transaction.** A request
  recovers, and so may abort, a transaction whose lock it met for 200 ms, which under
  this load may well be alive. With 2 s it got worse (2.3-2.6 k/s): these recoveries
  are few. Nearly all come from attempts that give way.
- **Found by the review.** Transactions that waited for a range without a leader
  kept all turns, and stopped those between healthy ranges for as long. So one
  whose step gets no proper answer now gives its turn back. One sent to a
  node that falls silent without closing the connection still keeps it until
  its deadline (#189). And with the whole deadline to wait, those that got a turn in a long
  overload would have had no time left to use it.
- **Not measured:** an open load above capacity (#189). All runs were closed loops.

## E-0299 · 2026-12-26 · Decision · A transaction that gave way waits in line for the lock

Affects: R-TXN-6.

A transaction across ranges that met an older one's lock undid its attempt,
paused for 1 to 50 ms and tried everything again, whether or not the lock was
gone. Under load, an order took about five tries. Now it waits at the leader of
the range where it gave way, holding nothing. First in line are those that may
hold locks elsewhere, then the oldest. On a Mac with a RAM disk, medians of 2 or 3 runs:

| Load | Pauses | In line |
|---|---|---|
| One node, 6 ranges: W7z (hot accounts), 128 in flight | 8.1 k/s, p99 432 ms | 11.6 k/s, 73 ms |
| W8, 64 in flight | 4.2 k/s, p99 313 ms | 5.3 k/s, 51 ms |
| W8, 8192 in flight | 7.2 k/s, 2.4 ms of CPU each | 9.1 k/s, 1.0 ms |
| W7, 128 in flight | 32.7 k/s, p99 8.8 ms | 31.7 k/s, 8.4 ms |
| Three nodes, 12 ranges: W7z, 128 in flight | 3.6 k/s, p99 760 ms | 4.4 k/s, 190 ms |
| W8, 64 in flight | 2.0 k/s, p99 506 ms | 2.2 k/s, 130 ms |
| W7, 128 in flight | 21.6 k/s, p99 17 ms | 20.8 k/s, 20 ms |

- **Transactions that rarely meet pay 3 to 4%** (W7), about 3% of it CPU. Looking for
  locks only while somebody waits did not win that back, and cost W7z 12%.
- **Passing the lock on early is what makes it faster.** With the line alone, p99
  fell as much, but throughput fell too, by about 10% with hot keys: a lock
  changed hands only once its release was applied. Now who is next goes on when the release is
  queued for the log, and its prepare lands right behind it.
- **Newcomers must join the line** during that handover, if anyone waits. Without this,
  they found the key free and met the lock in the log, for nearly twice the CPU under
  overload. Once the release is applied, one can still slip in. It costs a try.
- **Whoever may hold locks elsewhere goes first, the youngest before older ones.** With
  the oldest first, younger ones that hold locks waited for older ones, which wait-die
  forbids, and circles lasted until the 100 ms in line were over.
- **The next attempt waits until the last one's locks are gone.** Else it met
  those, gave way to itself, and went on like that.
- **Dead end: pausing after the wait in line rather than before.** It needs no
  pause if the line made it wait, but whoever is next then sleeps while the others wait:
  W7z fell from 11.6 k/s to 7.2 k/s.
- **Dead end: asking the range where it gave way first, alone, and the others once
  that has prepared.** It needs no line, as an attempt that holds nothing elsewhere may
  wait for anyone. But it holds the contended lock for two log writes rather than
  one: W7z fell to 4.5-5.7 k/s and W8 to 2.2-3.0 k/s. Locking the ranges in a fixed
  order, which would do away with giving way, has the same cost.
- **The line decides nothing.** Each prepare still checks the locks as it is applied,
  so a line that is wrong costs a try, never correctness.
- **The limit of 512 (E-0298) stays.** Without it, W8 still fails.

## E-0300 · 2026-12-26 · Decision · Reads and single-range writes wait in the same line

Affects: R-TXN-6.

After E-0299, single-range writes and reads that met a lock still looked again after
1 to 8 ms. On a key that transactions across ranges always want, the lock changes
hands within one write to the log, so they had to be lucky to find a gap. Now
everything waits in one line. A record that some clients transfer from, with
readers and writers that pause for 5 ms between requests, on one node on a Mac with a RAM
disk, p99 of runs of 3 s:

| | Pauses for all | Line for transactions only | One line |
|---|---|---|---|
| 8 transfers, 4 readers, 4 writers: read | 694 ms | 303 ms | 6 ms |
| the same: write | 163 ms | 87 ms | 8 ms |
| 64 transfers, 4 readers, 4 writers: read | 363 ms | 270 ms | 28 ms |
| the same: write | 218 ms | 98 ms | 30 ms |
| 1 transfer, 1 reader: read | not measured | 188 to 256 ms | 0.8 ms |

- **A read holds up the line until the release is applied,** as it does not go through
  the log. In these runs, up to 16% fewer transfers got through, but 2 to 13 times
  as many reads. Loads without such reads (W7, W7z, W8, on one and three nodes) stayed level.
- **A lone read keeps its turn.** At first, a line ended when nobody else waited. The next
  transaction of a busy client then went ahead of the read again and again (p99 5 ms).
- **A node that no longer leads does not hear of releases.** Its waiting requests look
  every 100 ms whether it still does, and else go to who leads.
- **Not solved: a scan waits for every lock in its keyspace** (as before), one line
  after the other, so on a busy keyspace it may still wait for long.

## E-0301 · 2026-12-26 · Decision · A read waits only for the locks from before it

Affects: R-TXN-6, R-TXN-7. Replaces what E-0300 says about reads.

A read has to wait for a lock because its transaction may already be acknowledged,
with its release still on the way. That goes only for transactions that had prepared when
the read began. Any later one overlaps with the read, which may be ordered before
it, as R-TXN-7 always had it. So a read that meets a lock now goes on as of that moment,
waits only for the locks from before it, and leaves the line. Same loads
as in E-0300, p99:

| | Reads in the line | Reads as of a moment |
|---|---|---|
| 8 transfers, 4 readers, 4 writers: read | 4 to 5 ms | 1 ms |
| the same on three nodes: read | 15 ms | 1.2 ms |
| 64 transfers, 4 readers, 4 writers: read | 28 ms | 0.9 ms |
| 8 transfers from any of 1000 records, 4 clients that scan: scan | 99 to 111 ms | 11 to 12 ms |
| 64 transfers, the same: scan | 0.8 to 1.3 s | 43 to 44 ms |

- **What held locks at the moment matters as a whole, not only the lock that was met.** While a
  read of several keys waits for one transaction, another of those from before may
  commit and let go, at a timestamp above the moment. It may have been acknowledged before the
  read began, so the read must have it. This is why the moment names them
  all. Without that, the simulation finds a contradiction in its first seed; and in its
  second or third, if the read passes over newer locks but reads the latest state.
- **The timestamp must be that of the state read.** With the range's latest one, a session
  or the next page of a scan could skip the transaction that was passed over.
- **A read moves its moment at most once,** when a record expired while it waited
  (R-API-9). Else records that keep expiring would keep it waiting. So a read that began
  before an expiry may return the record after another found it gone.
- **Transfers got back what the reads in line took:** with 8 of them, 11 to 18% more on one node
  and 27% on three. Where clients scan all the time, they get fewer
  (37 to 32 k/s with 64), as over 14 times as many scans compete for the CPU. Loads
  without locked reads (W1, W5, W7, W7z, W8) stayed level.

## E-0302 · 2026-12-26 · Decision · A node coordinates 1024 transactions across ranges at once

Affects: R-TXN-6, R-LAT-2. Replaces the number in E-0298.

The limit of 512 (E-0298) dates from when a transaction that gave way tried again and
again. Since they wait in line (E-0299), more of them at once do less harm. On a Mac,
closed loop with 8192 in flight, one or two runs of 2 s each, three for W7 on the SSD
(the slowest with 1024 ran partly beside another benchmark):

| Load | 256 | 512 | 1024 | 2048 | No limit |
|---|---|---|---|---|---|
| W7, SSD, one node | 21.4 k/s | 24.2-25.2 k/s | 25.9-29.4 k/s | 26.8-31.1 k/s |  |
| W7z, SSD, one node |  | 3.4 k/s | 4.4 k/s | 6.0 k/s |  |
| W8, SSD, one node | 1.6 k/s | 2.1-2.2 k/s | 2.7-2.8 k/s | 3.7 k/s |  |
| W7, RAM disk, one node | 36.0 k/s | 29.0-34.5 k/s | 32.8-34.5 k/s | 32.0-34.9 k/s | 28.2 k/s |
| W8, RAM disk, one node | 9.4 k/s, p99 1.7 s | 8.7-9.3 k/s, 1.9-2.1 s | 8.3-8.8 k/s, 2.4-2.6 s | 8.2-8.7 k/s, 3.4-3.5 s | 6.6 k/s, 6.2 s |
| W7, RAM disk, three nodes | 25.4 k/s | 24.1-25.7 k/s | 24.7-25.1 k/s | 22.7 k/s | 15.2 k/s |
| W8, RAM disk, three nodes | 6.1 k/s, p99 4.3 s | 6.1 k/s, 4.7-4.8 s | 6.3-6.4 k/s, 5.4-5.5 s | 6.2 k/s, 6.8 s | 4.0 k/s, 2.2 k errors |

- **A limit is still needed,** but it matters less where it is. Without one, W8 on one node
  no longer fails, but on three nodes it does, and the slowest requests take many times as long.
- **How slow a commit is decides which is best.** Where it is fast, even 64 is enough for one node.
  On the SSD each turn lasts longer, and 64 allow only 11.2 k/s of W7. A real cluster is more like the
  SSD, as a commit also crosses the network.
- **1024, not 2048.** On the SSD, loads that compete gain from still more, but with a fast
  commit the slowest requests take longer, for more CPU and no more throughput.
- **On the SSD, W7z and W8 refuse a part of the requests with any of these limits,** as this load is several
  times what they can do. With 1024 there are fewer than with 512.
- **Not measured:** real networks, and nodes with more cores (#25).

## E-0303 · 2026-12-26 · Reversal · Answers no longer wait to share a socket write

Affects: R-PERF-1. Reverses a part of #197 that had no entry.

The task that writes a connection's answers let other tasks run once before it wrote, so that
answers nearly ready went out in the same call. It did so only with less than 16 KiB to
send, as waiting made index scans 17% slower.

What it gains depends on the cores. Point reads, 64 requests out over 8 connections:

| Server | With the wait | Without |
|---|---|---|
| macOS, all cores | 228 k/s | 210 k/s |
| Container, 2 CPUs (median of 5 in turn) | 160 k/s | 164 k/s |

With 2 CPUs it was slower in 4 of 5 rounds, though it halved the kernel's time per read:
requests waited longer for less work. A gain only on servers with many cores does not
justify a rule with a size limit that had to be found by trial. Answers that are ready
together still share a write.

Whoever tries this again should measure it with 2 CPUs too, not only with all of the host's.

## E-0304 · 2026-12-26 · Decision · Request steps the simulator should run move to `zeta-replica`

Affects: R-EXEC-3, R-VER-2, R-LAT-2, R-LAT-4 (#151).

The simulator could not run what the server does with a write between its client
and its replica thread: admission, the wait in the pacer, the queue and the
deadline. That code asked tokio and the system for the time. It is now
`zeta-replica/src/intake.rs`: plain async functions over a trait, `Shell`, that
stands for the node around them (clock, timers, leadership, debt, queue). The
server's `Ctx` implements it, and so does a simulation, which polls the futures
itself. The check of strong reads against the clock (#94) and a step of
`delete_range` (#125) are to move the same way, with what they need added to the
trait.

- **Rejected: tokio's paused clock,** with the code left in the server. It would
  replace the timers with few changes, but the simulators would have to depend
  on the server and build a whole `Ctx`, with its sockets, files and threads. The
  order in which tasks run would be tokio's to choose, not the seed's.
- **Rejected: a state machine without futures,** as the replica is. It is as easy
  to simulate, but the server would need another layer to drive it, and a
  sequence with two waits reads better as an async function.

What a replica thread does with the queue, but for the check of the deadline,
is still the simulation's own version of `driver.rs`.

## E-0305 · 2026-12-26 · Experiment · A radix tree and a skiplist for the memtable: neither adopted

Affects: `lsm/memtable.rs`; R-PERF-4, R-EXEC-2 (#22, #176).

The memtable stays a B-tree behind one lock, with the start of each key inline
(E-0100). Two replacements were built and measured on a shared cloud machine with
4 cores, five interleaved runs each, medians, so only the comparisons count. The
code is on the branches `claude/issue-22` and `claude/issue-176`.

| The memtable alone | Adaptive radix tree | Skiplist |
|---|---|---|
| Insert | +26% to +63% | -49% |
| Point read | +15% to +57% | -57% |
| Scan of 100 keys | -28% to -41% | -36%, backwards -68% |
| Flush | -7% to -30% | not measured |
| Keys committed by 2 threads at once | not measured | +116% |

**Through a server neither was clearly faster** in W1, W2, W3, W4 or W7. With the
skiplist W1 over six ranges was 7% slower.

- **Radix tree:** every key is a leaf of its own, where a B-tree keeps about ten
  side by side. Scans and flushes pay for that. Linking the leaves might help.
- **Skiplist** (`crossbeam-skiplist`): commits fill it without the lock. It costs an
  allocation per key and more cache misses per lookup.

With the B-tree, two threads commit less than half of what one does alone, so the
lock does limit the memtable, but a server on two cores did not get there. The
skiplist is worth another look if a node with many cores does (#25).

## E-0306 · 2026-12-26 · Reversal · Databases are compared at a fixed number of requests out, not at a rate

Affects: R-PERF-1, R-PERF-5, R-LAT-1. Replaces the search for a rated capacity of
E-0160, the Postgres goal of E-0162 and the default load of E-0190. Amends
E-0191.

R-PERF-5 compared databases at a rate, for a truthful tail latency. That did not work
in practice:

- **No rate suits them all.** Their throughputs on one workload differ by up to 60
  times. A rate that the slowest can serve leaves the others idle.
- **Searching for each one's own rate is slow and fragile.** It takes up to 12 runs
  per workload, and one stall can fail a step and move the result (E-0198).

The owner decided to go back to the closed loop. There are four setups (R-PERF-5) so
that the matrix stays small. The goal for Postgres follows them: more throughput
in every setup, and a lower p99 at 32 × 1, where latency is not mostly waiting in
line. The owner approved the change to R-PERF-1.

- **32 × 64, not 32 × 32.** With 4 CPUs, Zeta still did more with 4,096 requests out
  than with 1,024 (117 k/s against 98 k/s). With too few, a faster Zeta would wait
  for the clients.
- **Connections, not clients.** A client object opens one connection in some
  libraries and one per node in others. The load generator now counts the
  connections it has during a run.
- **Rejected:** 32 × 4 and 32 × 128, which add runs but no other question; values of
  mixed sizes, which hide which size is slow; and a fixed rate beside the closed
  loop for Postgres only.
- **What is lost:** the closed loop's tail latencies are too low when a server stalls
  (E-0160). A fixed rate remains for Zeta alone, where that matters most.

W6 is dropped, as W7 across ranges answers the same question. A database's other ways of
doing a workload (Postgres's W8 with SERIALIZABLE or advisory locks) now run only on
request. For Postgres the owner keeps row locks
(`SELECT ... FOR UPDATE`) as the default, being the most used way. SERIALIZABLE is common
too, but slow on W8's popular items. Advisory locks are rarer; in the run of
2026-12-21 they matched row locks on one node (1.9 k orders/s against 2.0 k), did more
on three (0.9 k against 0.7 k), and had a much lower p99 on both.

Every database now runs W7 and W8, since moving money and placing an order are what
applications need of any of them. TiKV and FoundationDB have transactions for it,
and Redis a script.

ScyllaDB's way is simpler than in E-0206, which it replaces but for the durability
settings. The former one had never run, and was hard to follow:

- **Every record is its own partition,** found by tenant through ScyllaDB's own index.
  With 100 records to a partition, unrelated conditional updates waited for each other.
- **An insert claims the external id, then writes the record.** An update is one
  `UPDATE ... IF EXISTS`.
- **A transfer or order is saved as started, then changed step by step, then marked
  done.** Each step is one conditional write with a receipt. If something runs out, the
  client undoes the steps before. The intent used to be saved last, so that nothing
  could have finished it after a crash.
- **A step whose outcome is unknown is settled by its receipt.** The first test on three
  nodes showed that this is no rare case: ScyllaDB answers "write timeout due to
  uncertainty" whenever clients compete for a partition, even with 32 requests out.
- **It also refuses reads once its queue is full,** where the others let them wait, so
  the client tries a refused index scan again. The wait counts.
- **Rejected:** leaving W7 and W8 out for ScyllaDB; all accounts in one partition, which
  would be all or nothing but one at a time; and plain writes, which let a duplicate
  overwrite a record.

Benchmarks always run in Docker, on every machine, so that results stay
comparable. Until now nothing said so, and some earlier runs were native.

What stays weaker on ScyllaDB than elsewhere: others can see a transfer half done, the index may lag,
and an update raises no version number.

SQLite leaves the benchmarks. It runs inside the application, without a network or a
server, so it answers another question than the other databases do. TigerBeetle
leaves too: it is too specialized, and ran only its own benchmark, whose results do
not compare with W1 to W8.

## E-0307 · 2026-12-27 · Experiment · What crossing ranges costs, and how a range could use many cores

Affects: R-TXN-6, R-PART-6, R-PERF-4 (#52); steps 0 and 1 of
[proposals/ordered-groups.md](proposals/ordered-groups.md).

**Crossing.** On three nodes, a transfer that touches two ranges halves throughput, and between
popular accounts it is about nine times slower. The number of ranges makes little difference
(BENCHMARKS.md, "Transfers within one range and across ranges"). So where data is placed matters more than
how many ranges there are, and R-PART-6 places it badly for this: two keyspaces created one after
the other always land apart.

**Many cores.** Batches of 128 W7 transfers were applied straight to the engine: no network, no log,
files in memory, and flushes not timed. Medians of five interleaved runs in a container, in transfers per
second. All ways ended with the same data and refused the same transfers. The code is on the local branch
`experiment/replay-transfers`.

| Groups on one node, one thread each | 1 | 2 | 4 | 7 |
|---|---|---|---|---|
| One memtable for all, as today | 157 k | 176 k | 218 k | 230 k |
| One engine, with a memtable for each group | 149 k | 290 k | 566 k | 794 k |
| An engine for each group | 155 k | 302 k | 600 k | 917 k |

In the second row groups commit at once and only take turns to make their commits visible.

| One group | Random accounts | Some popular | One account in all |
|---|---|---|---|
| As today | 147 k | 191 k | 233 k |
| Transactions without a common record on 4 threads | 211 k | 287 k | 229 k |
| Load, decide, write: 1 thread | 157 k | 234 k | 267 k |
| The same on 4 threads | 202 k | 317 k | 366 k |
| The same, with the memtable in 4 parts by key | 401 k | 535 k | 595 k |

"Load, decide, write" loads each record of a batch once, decides all transactions in order in memory, and
writes each changed record once. Only finding, deciding and the hand-overs are on one thread.

- **The shared memtable is the limit,** more than running the transactions. More ranges with
  one thread each gain little until it is divided. A whole engine for each adds little to that. E-0305 saw the same with two threads.
- **Deciding is almost free:** 0.03 µs of about 6 µs per transfer. The bare arithmetic does more than 200 M/s.
  So a popular record need not be slower than others.
- **Six threads gain little over four** in one group.
- **Followers that copy results** apply 233 k/s instead of 145 k/s with random accounts, and 415 k/s
  instead of 227 k/s with one account in all, on one thread. That is worth less than
  dividing the memtable, which helps leaders too. Both together were not measured.
- **The record of a client's last requests** (R-API-6) costs about a quarter: 113 k/s instead of 147 k/s.
- **Loading early,** with about 1.5 reads of 0.1 ms per transfer and 32 threads loading: 61 k/s instead of
  6 k/s with one thread applying, and 79 k/s instead of 20 k/s where four load, decide and write. Measured on macOS, as a container's timer cannot wait that briefly: there 80 µs became 2 ms.

**Not shown:** a server gaining any of this. With 128 requests in flight, W7 does under 30 k/s on three nodes, far
below what one thread applies, so waiting limits it and not the cores. Handing work to threads was measured at
its best, as they spun while they waited. The cost of flushing more memtables was not measured. One account in all
transfers varied most with a divided memtable, from 312 k to 652 k with four threads.

## E-0308 · 2026-12-27 · Experiment · An order between groups instead of locks holds in a simulation

Affects: R-TXN-6, R-TXN-10, R-CONS-1; step 3 of
[proposals/ordered-groups.md](proposals/ordered-groups.md). The server is unchanged.

`zeta-replica/src/order.rs` has the rules of the proposal as a state machine, and `order_sim.rs` runs three
groups of it against the reference model, with unique keys, conditions, expiry, snapshots, forgetting and
overload. 10,000 seeds ended with the same results and records as running the transactions one by one in
the order of their places. Reads and follower snapshots matched too, and nothing got stuck.

- **A leader may not give out a time beyond what its log reserves.** The proposal asked this only of reads.
  Otherwise a new leader can give out a time that the one before it had already sent to another group, and two transactions get
  the same place. The simulation found it.
- **"I have no such transaction" proves nothing to a deposed leader.** A group forgets a transaction once every
  group has logged the outcome. A deposed leader that missed this still asks, took the reply for "it did not happen",
  and answered later transactions wrongly. Now such a reply counts only once the leader's own log has it. Only
  runs that remember for less time than a deposed leader goes on showed this.
- **A follower may be told to forget a transaction that it has yet to run,** as it knows less than the leader
  that proposed it. It forgets once it has run it.
- **Two leaders of a group may give different answers,** one "never", as it heard first that another group refused, and one
  what its own part would have done. That is harmless, as the outcome is the same, but nothing may rely on
  the same answer twice.
- **Reserved time must run ahead of a slow log.** A leader may give out times behind its clock. Otherwise,
  once a commit takes longer than it reserves ahead, every reservation is too old when it arrives and nothing goes on. A
  review found this, and the simulation now has logs that slow.
- **A record found through a unique key needs its own wait,** as the proposal says. A follower
  can run such a transaction only once the log closes that time or has the outcome.
- **Planted mistakes:** of 30, 29 were noticed within 6,000 seeds, most within 240. The rarest needed 4,600: a read beyond the time
  that the log reserves. So the 300 seeds of a normal run do not see every mistake, and a change to
  these rules needs a longer run (`ZETA_TEST_SCALE`). The one not noticed lets a part count after a refusal, which
  cannot reach the log when a new leader has read all of it.

**Not covered:** real Raft and the engine, sessions, change feeds, moving spans, and speed. No run has a clock so far
ahead that others refuse its times. Transactions without a common group are not checked against real time.

## E-0309 · 2026-12-27 · Experiment · The order between groups holds on real Raft and the real engine

Affects: R-TXN-6, R-TXN-10, R-API-6, R-API-9, R-CDC-3, R-DATA-11; step 3 of
[proposals/ordered-groups.md](proposals/ordered-groups.md). The server is unchanged: nothing in it begins
to order a group.

The rules of E-0308 now run in `Replica`, their entries in the Raft log and their records in `Db`. `order_raft_sim.rs` runs
three groups on three nodes with crashes, power loss, slow logs, nodes cut off, leaders handing over,
snapshots, sessions that send again, strong reads and change feeds. 20,000 seeds ended as if the transactions
had run one by one in the order of their places.

- **A transaction's place serves as commit timestamp and as version.** Groups never share one, because
  a place's lowest bits name its group. That answers the question of versions in the proposal.
- **What can be read at a follower is what has settled:** the commit timestamp stands still before the first
  undecided transaction. Change feeds and reads in the past needed nothing new. One stuck transaction holds
  all of them up, as locks do today.
- **A snapshot has to carry what has not settled,** deletions too. A replica cannot work it out again, as the
  log before it is gone.
- **What ran and that it ran must become durable together.** Answers of other groups arrive between log entries, and an
  unrelated entry could make one durable without the other. The transaction then ran twice after a crash. A review found it.
- **A deposed leader must not say that a session has expired:** it may not have heard of the session. It now says so
  only once its log has the refusal. A remembered reply is final, so any leader may give it.
- **A new leader may run a request that the others have finished and forgotten.** It tells nobody then, so it must not
  take the request for one still on its way: retries would never be answered. One seed in 8,000 showed it.
- **Changing indexes needs a place in the order too.** Replicas run a transaction at different points of
  the log, so an index that appears in between makes them differ. Until it has a place, an ordered group refuses such changes.
- **Expired records have to be gone before a group begins,** as each is deleted at the moment
  it expired, which would lie in the settled past.
- **A part waiting for a free time was forgotten in two places.** It could be logged too late, or block its group
  for good after it was refused. Both were in E-0308 already and showed in about one of 115 and one of 6,000 seeds here.
- **Planted mistakes:** of 32 different ones, 23 were noticed, most within 300 seeds; one needed 989. Direct tests of the engine
  cover three of the rest. The others change nothing that can be seen or need a rare sequence.

**Left for the server:** ranges there share an engine, where installing a snapshot would not remove what a deposed leader
ran, so `Replica` refuses to order such a range. A snapshot sends all unsettled versions of a record at once,
which nothing bounds. Neither moving spans nor speed is covered, and each transaction now writes some
rows of its own to the engine.

## E-0312 · 2026-12-27 · Experiment · Ordered groups do what ranges with locks do

Affects: R-TXN-6, R-TXN-8, R-REPL-3, R-PART-6, R-CONS-3, R-LAT-4; step 5 of
[proposals/ordered-groups.md](proposals/ordered-groups.md). Only on the branch of the experiment, and only with
`ZETA_ORDER`.

The trial of E-0310 left out what the benchmark did not need. Ordered groups now also take keyspaces and
indexes that are created later, install snapshots in an engine that ranges share, delete ranges of keys, serve scans and
reads in the past at once, and hold writes back when storage falls behind. All end-to-end tests of the server
and those of the Go client pass with every range ordered, except two tests of locks themselves.

- **A new index needs no place in the order,** other than E-0309 says. A schema only grows, so a transaction either
  names something that is missing when it is logged, and fails for good, or no later change matters to it.
- **A snapshot may be behind the replica that installs it.** A deposed leader can have run transactions that
  the sender has not. So what an install writes has to hide versions with later timestamps, and the engine now lets the
  newer source win whatever the timestamps say. The transactions then run again.
- **A snapshot must say what was gone.** A change that had not settled, to a record deleted before, came without
  the deletion, and a replica that was behind showed the old record. It took 193 seeds to see it.
- **Every group checks its own conditions,** also once another has said no. Otherwise the client is not told of all
  that failed (R-TXN-8). A test of the Go client found it, and no simulation looked. The same goes for a part that names
  something missing: that is noted as it is logged, but its conditions are still looked at in its turn.
- **Closing the order with everything that is logged** costs a few bytes, and makes followers and change feeds as fresh as with
  locks. On a timer alone they were up to 100 ms behind.
- **Time is reserved only while a group is used,** so an idle one logs one entry a second, as with locks. Reserving
  further ahead instead would put a new leader's timestamps further ahead of the clock, past what other nodes accept.
  The price: the clock of an idle group stops up to 0.8 s behind. That is harmless, unless a record is about to expire or
  is written with a time to live. It would be gone early, or be read after its end (R-API-9). Then the group first
  reserves up to now, one more round of the log. A review found this; no simulation compares places with the clock on the wall.
- **A write that nobody will answer must end at once:** if no leader is known, the leader changed, or the node stops.
  A leader that steps down says what it had not logged, so that can be sent again.

**Known gaps:** the time from commit to apply is not a stage of its own (R-OBS-4). Behaviour under
failures and at equal load has not been measured since.

## E-0313 · 2026-12-27 · Experiment · Working an ordered transaction out only once gains almost nothing

Affects: R-TXN-6, R-REPL-3; step 5 of [proposals/ordered-groups.md](proposals/ordered-groups.md). Only on the
branch of the experiment, and only with `ZETA_ORDER`.

A part of a transaction across ranges was run when it was checked and again once it was decided. What it would write is
now kept in between and stored as it is, in one commit with others that are ready. Earlier profiles had shown about a third
of a group's thread in the two runs, so this looked like the next thing to do.

W8 on one node, natively on a laptop with its data in memory, six ranges, every range ordered, five rounds of 3 s in turn, medians:

| At once | | Transactions/s | p99 | Server CPU per transaction |
|---|---|---|---|---|
| 64 | before | 22,315 | 6.2 ms | 209 µs |
| 64 | after | 22,377 | 5.7 ms | 205 µs |
| 2,048 | before | 26,224 | 118.7 ms | 197 µs |
| 2,048 | after | 26,087 | 110.1 ms | 198 µs |

All differences are within the spread of the rounds.

- **The engine's share of the groups' threads fell only from 22% to 18%** with 64 at once, and from 21% to 19% with 2,048.
  Checking still has to evaluate, and storing still has to write; what went away is evaluating again.
- **The groups' threads were not what limits it.** With 64 at once they waited for work 42% of the time. With 2,048 it was
  25%, and roughly another eighth went to locks that threads share, mostly for handing answers to clients and other groups. The
  next step should start there and with the messages of each transaction, not with the engine.
- **It stays,** as it costs little and does no harm, and larger transactions should gain more from it. That is not measured.
- **A snapshot has to hide more than the newest version** of what it does not have (E-0312 has the first half). A replica that
  is ahead runs its transactions again as of their own timestamps, where older versions were still visible. The larger commits
  changed when memtables are written out, and one seed in about 1,000 then showed it; the mistake was there before.

**Not measured:** several nodes, the SSD, and one range, where no transaction is run twice.

## E-0314 · 2026-12-27 · Experiment · One batch for all that an ordered group has ready, on several cores

Affects: R-PERF-4 (work within a range on several cores, which it leaves open), R-TXN-6; step 4 of
[proposals/ordered-groups.md](proposals/ordered-groups.md). Only on the branch of the experiment, and only with `ZETA_ORDER`.

**Why.** One group on every node instead of many ranges means that fewer transactions cross groups, but each group has more
to do. Three nodes with 2 CPUs and 2 GiB each, in Docker on the SSD, before this change, every range ordered, five rounds of 4 s in turn, medians
in transactions per second:

| Load | At once | 1 group | 3 groups | 6 groups |
|---|---|---|---|---|
| W7 | 64 | 19,376 | 14,165 | 14,979 |
| W7 | 2,048 | 56,652 | 42,503 | 39,896 |
| W7z | 64 | 17,304 | 14,173 | 14,240 |
| W7z | 2,048 | 52,402 | 38,757 | 33,796 |
| W8 | 64 | 12,417 | 8,729 | 8,088 |
| W8 | 2,048 | 23,272 | 16,030 | 13,597 |

Three groups are better than six where there is much to do, but lose a quarter to a third against one, though they use the
processors of all three nodes. What crossing costs weighs more than how many groups there are.

**What.** A group used to run its own transactions, its checks of parts and what was decided one kind after another. All
of it now runs as one batch and is stored in one commit, on up to four cores (ARCHITECTURE §3.5).

One node with one range, natively on a laptop with its data in memory, every range ordered, three rounds of 2 s in turn, medians:

| Load | At once | Before | After | p99 before | p99 after |
|---|---|---|---|---|---|
| W7 | 64 | 57,100 | 58,772 | 1.9 ms | 1.8 ms |
| W7 | 2,048 | 77,190 | 83,620 | 44.2 ms | 40.4 ms |
| W8 | 2,048 | 33,046 | 37,986 | 101.6 ms | 85.0 ms |

Ranges with locks pay for the four trees with 1% to 3% of their plain writes (W3), which is within the spread, and scan 8% faster (W4).

- **Half of the group's thread is free now,** but the server as a whole gains much less. About four and a half cores went to the network and to answering
  requests, against about one to the two busiest replica threads together. A further gain has to come from there, or from doing less per transaction.
- **A pool from a library was not better than a small one of our own.** With rayon, the replica thread spent 40%
  of its time waiting for helpers that had yet to wake up, though they had little to do. In ours it does itself what nobody has
  begun, which left 29%. It also spares us a dependency. The difference in throughput is within the spread.
- **Filling the trees one by one is safe only where nobody reads yet.** A review found the exception: expired records are deleted as of the
  moment they expired, where reads may be under way, and a read could find an index entry without its record. The
  simulator could not find it, as it does not read in the middle of a commit. A test now does.

**Not measured:** three nodes after the change, where 2 CPUs each leave no core to help; other numbers of trees, another least amount of work for a second core than 16 transactions, and larger
servers. **A known gap:** operations that rewrite a record without carrying its value do not count towards the size of a batch.

## E-0315 · 2026-12-27 · Experiment · What transactions across ordered groups spend, and what they do not wait for

Affects: R-TXN-6, R-LAT-3; step 4b of [proposals/ordered-groups.md](proposals/ordered-groups.md). Only on the branch of the experiment, and only
with `ZETA_ORDER`, but for the freeze check, which concerns every range.

All numbers are from one node, natively on a laptop with its data in memory, with every range ordered, from one to three runs of 2 or 3 s each: enough to see
large effects, not differences of a few percent.

- **They hardly wait for each other.** An idea was to answer before the outcome of the transactions ahead is known, if the answer is the
  same either way. It would have been much work. But with three groups, W7 does 67,100/s over 1,000 accounts and 68,000/s
  over 200,000, where hardly any two meet. So it was not built.
- **Too many at once made most of the work useless.** With 512 at once W8 did 31,400/s, with 8,192 only 11,300/s with a p99 of
  2.5 s: past 4,096 waiting, a group refuses its part, which is logged too, and the coordinator tried again at once. Now they
  wait in the line that transactions with locks have (E-0298), 1,024 at once for each node. With 8,192 at once that gives 27,500/s and a p99
  of 325 ms.
- **Bookkeeping stays in memory.** What a group knows of a transaction was stored about three times, once with all it writes. The log
  can give it again until the memtable freezes, so it is stored only then. With the smaller answers between groups and one wake-up for each request
  instead of one for each group, a transaction takes 8% less processor time in both W7 and W8. W7 gained 5% of throughput, W8 nothing.
- **Blocked threads do not show in a profile of processor time.** Every waiting request set a timer every 20 ms, and the runtime keeps
  all timers behind one lock: its threads spent more than a quarter of their time waiting for it. One task now looks after everybody.
  The thread that maintains the store waited as much for ranges at work, only to ask whether they need a freeze. Neither
  fix raised throughput, as other threads had time to spare.

**What is left.** A group's thread spends about twice as much on a transaction across two groups as on one within a group, spread over
many small things of which none takes more than a tenth. The two busy threads are at work for about 65% of the time and wait for each other for the rest.

## E-0316 · 2026-12-27 · Experiment · Order against locks at equal load, and when something fails

Affects: R-TXN-6, R-HA-3, R-LAT-1; step 5 of [proposals/ordered-groups.md](proposals/ordered-groups.md).

One build of commit 09241fe, with locks and with every range ordered, on three nodes of 2 CPUs and 2 GiB each in containers on one laptop. 1,000 accounts,
values of 1 KiB, runs of 3 to 12 s, one or two of each. The data was on an SSD, and 32 connections had up to 64 requests each under way, or 256 in the
last two rows. The rates are about 80% of what locks can do.

| Load | Locks: p50, p99 | Order: p50, p99 |
|---|---|---|
| Point reads, 3 ranges, 100,000/s | 0.18–0.19, 1.4–1.8 ms | 0.20, 2.0 ms |
| W7, 3 ranges, 10,000/s | 4.3, 41 ms | 3.3, 282 ms (one run, not explained) |
| W7z, 3 ranges, 1,350/s | 3.5, 44 ms | 2.6, 6 ms |
| W8, 3 ranges, 850/s | 3.2, 43 ms | 2.9, 8 ms |
| W7, 1 range, 40,000/s | 4.7–5.1, 66–82 ms | 7.1–7.4, 56–93 ms |
| W7z, 1 range, 40,000/s | 4.5–5.0, 20–60 ms | 5.8–5.9, 19–24 ms |
| W8, 1 range, 18,000/s | 5.4, 104 ms | 6.9, 57 ms |
| W7, 3 ranges, 6,000/s, a node is killed and comes back | p99 3.4–6.3 s | p99 1.2–1.6 s |
| The same, a node stands still for 0.4 s | 4.0, 26 ms | 4.0, 11 ms |

- **Order wins where ranges are crossed,** and most when a node fails: with locks, what the dead node held has to be recovered first.
- **Within one range its median is 1 to 2.5 ms higher** at this load. The plan allows no measurable loss there, so this is still to be
  worked on. The owner decided to take the locks out on the experiment's branch all the same, as one mechanism is simpler than two.
- **The tool must load each workload's own data.** Reusing data loaded for another workload (`--no-load`) made every transfer fail for lack of
  an account, quickly and without an error in the results. Only the check of the ledger at the end told. Such runs are not in the table.

## E-0317 · 2026-12-27 · Reversal · Ranges order transactions, and the locks go

Affects: R-TXN-2, R-TXN-6, R-TXN-7, R-TXN-9, R-TXN-10, R-DATA-11, R-API-9, R-LAT-4, R-CONS-3; reverses the locks of E-0117 and what was built on them
(E-0118, E-0204, E-0210, E-0212, E-0298 to E-0301). Only on the branch of the experiment, as the owner decided: the main branch keeps its locks until
this is approved there.

The server no longer has a second way to run transactions. Every range but the meta range orders them, from its first log entry on. What the locks needed
around them goes too: lines, recovery of what a coordinator left behind, strong reads that commit an entry to see what has expired, and batches of
writes put together by the server, with `--max-batch`.

- **The meta range stays out of the order.** It holds no client's data, and it has to work before any range has begun.
- **A leader's clock could run ahead of real time.** A leader reserves up to 500 ms in its log, and the next one began at the end of that, also after a
  planned handover. What a replica had resolved then looked up to half a second fresher than it was, so a `bounded` read at a follower could
  get data older than it asked for. An end-to-end test that existed for locks found it, in 9 of 12 runs. Now a leader that hands over logs how far it really got,
  and none reserves for longer than an election takes, after which real time has caught up. The simulator had not found it, as it did not compare freshness
  with real time across a handover.
- **History has to wait for each range.** Flushes and merges dropped old versions by one horizon for the whole engine. A range that waits
  for an undecided transaction has already run later ones on other records, and once the horizon was past those, what was there before them
  could be dropped. A read at the range's resolved timestamp then missed a record, and a transaction with an earlier place could find
  a unique key free on one replica and taken on another. It takes a range that stands still for longer than the history, or a replica that catches up after as long. No test had that:
  the question of a review whether a test for locks still had a counterpart led to it. Each range now holds what it needs.
- **What went with the locks.** The engine's lock records, intents and markers, the steps between nodes and the errors `Conflict` and `Locked`, which no client can get any
  more. So did their tests, and the checker that looked for one order in what clients of the locks had seen. The simulation of ordered groups checks more: it runs the
  agreed order on the reference model, and everything anybody was told or read must be what the model says. But it has three nodes that keep their replicas and their
  disks, where the simulation with locks also had more nodes, moves and lost disks. And it needs the logs, so it cannot check a real cluster from what clients saw.
- **Correction to E-0316.** The p99 of 282 ms of W7 on three ranges did not come back: three more runs had 11, 13 and 19 ms, against 41 ms with
  locks.

## E-0318 · 2026-12-28 · Decision · A log is a group, data that moves is a shard

Affects: R-PART-1, R-PART-2, R-REPL-2 and the words of most others; replaces the word "range" as entries before this one use it.

"Range" stood for two things: a replicated log with its leader, and the data in it. They are to come apart, so that data can move between logs
(`proposals/shards-and-groups.md`), and each needs a word. The owner chose **group** for the log and **shard** for the data. A shard is one keyspace
with its indexes, for now. "Range" keeps only its ordinary meaning, as in a range of keys, which the old use was easy to confuse with. "Lane" was considered for the log.

What is called a range in the entries above is a group here: `--ranges` is `--groups`, and the metrics `zeta_range_*` are `zeta_group_*`.

## E-0319 · 2026-12-28 · Decision · A shard has a number of its own, and all that is its lies under it

Affects: R-PART-1, R-PART-5, R-PART-6, R-CDC-1, R-CDC-5, R-API-9; replaces the blocks of keyspace ids of E-0081. Step 2 of
`proposals/shards-and-groups.md`, but for the sessions, which still belong to the group. On the branch of the experiment only.

A keyspace's id contained its group, and so did every stored key. Its change feed, delete markers and expiries lay among those of the group's
other keyspaces. Nothing could have changed its group without being written again. Now the meta group numbers shards one after the other, the definition
names the group, and what a shard has lies in one stretch.

- **The definition is what says who owns a shard,** in the directory and with the data. A list of the group's shards stands first in what is the group's own,
  so that whoever receives a snapshot knows what else belongs to it.
- **One index of expiries for each shard instead of one for the group.** To delete the earliest of all first, a group would have to look into each shard
  whenever something expires. So each shard has a bound in memory, and only those that may have the next one are looked into. The first version took one
  shard after the other. A review saw that the group's resolved timestamp then stops before the first record of a shard that has not had its turn, and that every shard
  behind cost a look on each entry. Replicas may know different bounds, but what they delete goes only by what is stored. A transaction that was tried before a
  look and carried out after it has to lower the bound once more.
- **Indexes lose 16 of their 65,535 ids,** which stand for what else a shard has. A second number in each key would have cost every key two bytes.

## E-0320 · 2026-12-28 · Decision · Sessions belong to the shard, and transactions across groups are deduplicated

Affects: R-API-6, R-PART-5, R-API-8; closes T-059. The rest of step 2 of `proposals/shards-and-groups.md`. On the branch of the experiment only.

A retry has to find the first answer wherever the data is by then. So sessions and their replies moved from the group to the shard. A client has one for
each keyspace it writes to, and a transaction uses that of the first keyspace it names.

A transaction across groups had no such protection: a client that lost the answer could only report an unknown outcome. Its reply can now be kept, as the group
with the session hears everybody's answer. It cannot be written with the effects, as those are in several logs, so it is an entry of its own, which takes the place of the
outcome that was logged anyway. Between the effects and that entry, the group knows from its waiting transactions that the request is on its way.

- **The group that keeps the reply waits for all answers,** also when one is no already, since the reply names every condition that did not hold. The others
  still go on with the first no. So if another group has no leader, a transaction that has failed holds up what is behind it on the same records, and the first
  group's resolved timestamp, until that group has one again. One that succeeds always did. Letting go of the records first and of the reply later would avoid it.
- **A keyspace that a group does not have yet is no reply either.** The request comes again until the group has it, and would find the old answer for ever.
- **A second copy is refused in the log instead of waiting,** if it is one across groups. Its other parts hold places in other groups, and everything behind them would wait too.
- **Coming to nothing is no reply.** If groups had different places, nothing happened and nothing was wrong with the transaction. Were that remembered, a
  retry could never succeed.
- **Rejected: to remember ids of transactions for some time,** without sessions. It needs a limit in time that a client can rely on, where a session has a limit in numbers.
- **Rejected: to let the coordinating node write the reply** as one more transaction. That node may stop between the two, and then nobody has it.
- **What it costs.** One node with a RAM disk, 32 connections with 32 requests each (1,024 at once), values of 128 bytes, medians of five runs of 2 s:

  | Load | Before: k/s, p50, p99 | After: k/s, p50, p99 |
  |---|---|---|
  | W1, 1 group | 276.7, 3.2, 13.1 ms | 279.9, 3.2, 13.0 ms |
  | W8, 1 group | 42.5, 24.3, 39.5 ms | 42.7, 24.1, 40.0 ms |
  | W7, 3 groups | 75.5, 13.2, 22.7 ms | 63.7, 14.6, 33.2 ms |
  | W8, 3 groups | 31.2, 34.8, 48.0 ms | 29.0, 36.9, 54.0 ms |

  Two thirds of W7's transfers cross there, and each now also writes a session's header and a reply, and sends a reply through the log. A profile shows
  no single place where the time goes.
- **The simulation** sends requests across groups in sessions again and again, and checks in the agreed logs that each ran once at most, and that every copy was told the same.

## E-0321 · 2026-12-28 · Decision · A shard is handed over, with an entry in each group's log

Affects: R-PART-1, R-PART-5, R-PART-6, R-PART-8 (new), R-WIRE-2; step 3 of `proposals/shards-and-groups.md`. On the branch of the experiment only.

A shard moves between two groups on the same nodes, by command. The proposal had the move as one transaction of both groups. What was built is a
hand-over: the first group finishes what it has, logs that it gives the shard, and the second logs that it takes it.

- **Why not as a transaction.** As one, a move would need its own kind of part, conflict and answer in the core of the order. The hand-over needs only one thing of it: to
  say when nothing names the shard any more. The weak points that a review had found in the first idea of a hand-over, lost messages, new leaders and calling
  off, are gone because the give alone decides, and because each message names the term of the shard.
- **The meta group asks and is told, but decides nothing about the data.** If it is away, a shard that was given is still taken over, and the directory hears later.
- **Waiting costs more than work.** The first version took 100 to 490 ms for a move: each party looked only every 200 ms whether it had something to do, and
  the giving group waited until all replicas had all of its log before it began to refuse requests. Now each acts on what it is told at once, and followers need only be near
  first. A move takes about 6 ms on three nodes in one process (RAM disk, 64 writers on the shard, one write at a time each); their median stays at 1.3 ms, and the longest wait
  was 8 to 17 ms.
- **What simulation found,** each only with rebuilt nodes or snapshots in play: a leader that took a shard over while its own node lacked the data; a
  snapshot from before a move that deleted a shard given since; and a follower that still had a transaction waiting that the log had long called off. All three
  follow from one fact: two groups on a node can be at different points, and either may skip ahead.
- **A keyspace that is nowhere is not one that moved.** Both were first answered alike, and a transaction that named an unknown keyspace was
  tried until its deadline. A group now keeps the names of what it gave away.
- **What a review found,** which no simulation had: a replica that asked for a snapshot said nothing else to its leader. If its last confirmation was
  lost and a third node was down, the group could commit nothing, and so could not make the snapshot it was asked for. The simulation now keeps one node down for
  5 s at the end of some runs, but has not hit this case, with or without the fix, so the fix rests on reading the code. Two more were in what surrounds the replicas: a read that took the catalog after the data, and an index that was
  reported as created by the group that had just given the shard away.
- **What is left behind** (#216). If a node no longer has a replica of the group that owns a shard, but had the data from an earlier owner, nothing deletes that data there.

## E-0322 · 2026-12-28 · Decision · As many groups as nodes, and a report instead of automatic moves

Affects: R-PART-5, R-PART-8, R-OBS-7 (new), R-REPL-4a; step 4 of `proposals/shards-and-groups.md`. On the branch of the experiment only.

A new cluster has one group for each node that founds it, where it had twelve. More groups only spread leaders, and since data moves between groups
without a copy, there is no need to keep some in reserve. They do cost: more transactions cross. Measured natively on one laptop with a RAM disk, 32 connections with 32
requests each (1,024 at once), values of 128 bytes, 20,000 records, medians.

Three nodes, five runs of 3 s:

| Load | 3 groups: k/s, p50, p99 | 6 groups | 12 groups |
|---|---|---|---|
| W1, 12 keyspaces | 187.6, 5.7, 11.4 ms | 180.0, 5.8, 9.2 ms | 172.5, 5.8, 12.6 ms |
| W2, 12 keyspaces | 85.2, 11.3, 27.4 ms | 79.1, 11.6, 44.3 ms | 75.3, 9.6, 64.0 ms |
| W7 | 46.2, 17.2, 53.9 ms | 46.3, 17.7, 52.5 ms | 45.2, 18.2, 52.1 ms |
| W8 | 17.6, 52.3, 279 ms | 17.9, 49.1, 344 ms | 17.2, 50.6, 328 ms |

One node, three runs:

| Load | 1 group: k/s, p50, p99 | 3 groups | 12 groups |
|---|---|---|---|
| W1, 12 keyspaces | 284.9, 3.1, 12.4 ms | 286.2, 3.2, 12.3 ms | 285.9, 3.1, 12.6 ms |
| W2, 12 keyspaces | 111.8, 9.3, 14.9 ms | 137.4, 7.1, 16.6 ms | 130.9, 6.2, 29.5 ms |
| W7 | 103.6, 10.1, 16.0 ms | 64.1, 14.5, 32.8 ms | 63.5, 14.6, 33.4 ms |
| W8 | 43.2, 24.0, 39.5 ms | 28.9, 37.0, 53.1 ms | 31.7, 33.2, 51.6 ms |

- **One group is not best for everything on one node:** single writes over many keyspaces (W2) reach 19 % less than with three, as each group is worked on by one thread.
  Transactions gain far more, so one is the default.
- **The number is not a constant of three,** because a node on its own would then pay for groups it has no use for, and of five nodes two would lead nothing. So nodes have to learn it: one that joins
  has a longer list of peers than the founders had, and would count wrong. It takes the number from the cluster.
- **A cluster that began as one node keeps one group,** and so one leader for all writes, until groups can begin and end while it runs (step 5). The guide says so.

Which keyspaces belong together only shows in use. Zeta reports it, with what each move would change, and moves nothing itself: a system that rearranges
itself changes its performance when nobody expects it. Following the report, on three nodes with three groups, same conditions, five runs of 3 s:

| Load | As placed: k/s, p50, p99 | After the moves it names | One group from the start |
|---|---|---|---|
| W7 (one move) | 46.7, 18.1, 49.1 ms | 72.6, 13.9, 21.9 ms | 78.6, 12.7, 21.0 ms |
| W8 (two moves) | 19.9, 50.7, 97.6 ms | 32.9, 30.7, 48.9 ms | 35.7, 28.0, 45.4 ms |

What remains, 8 %, was not looked into; the runs after the moves also had more data, as they came second.

- **A move is judged by the work it saves,** not by the transactions that stop crossing. W8 uses four keyspaces in three groups: no single move stops the crossing, so a report by
  that measure named none. Fewer groups in a transaction is already less work.
- **A crossing transaction is taken to cost twice as much in each of its groups.** That is a rough figure from W7 and W8, good enough to rank moves.
- **Counting costs nothing that shows:** W1 on one node 270.5 k/s without and 268.4 k/s with it, W2 134.3 and 133.2, within the spread of the runs.
- **A review found** that writes of a batch counted twice, and requests that had to be tried again several times. Now a request counts where it was served, once it was.

## E-0323 · 2026-12-28 · Decision · Groups begin while the cluster runs, and never end

Affects: R-PART-5, R-PART-7, R-PART-8, R-REPL-4a; step 5 of `proposals/shards-and-groups.md`. Extends E-0321 and E-0322. On the branch of the experiment only.

A cluster can begin with one node and one group, get more of both, and shrink again, while it is used. An operator says how many groups there are to be (`zeta groups N`), and shards
can move to groups on other nodes.

- **By command, not by itself.** The proposal had groups and shards follow the number of nodes automatically. But where shards are decides which transactions cross groups, so adding
  a node would have made some transactions slower that nobody touched. New groups therefore begin empty, and the report says what to move.
- **Groups never end.** To end one safely, all others must be sure never to ask it anything again, and its number could then stand for two different logs. A group without shards costs little,
  and is needed anyway to carry shards to other nodes.
- **Far moves reuse what was there:** a hand-over on the same nodes, replicas that move, another hand-over. Nothing new copies data. The directory holds only where a shard is to end up; the
  next step follows from the two tables, so a new leader needs no memory of a plan.
- **All first replicas found a group together.** Had one founded it and added the others, the group would be lost with that node in the meantime. Simulation found the same with fewer
  nodes up than the factor asks for: a group founded by two was lost with one of them. So a group begins only once all its nodes are up.
- **Nodes no longer compare how many groups they have,** as the number may change at any time. They open what the table of placements names. The `GROUPS` file and the check in the hello are gone.
- **What only the server's test found,** as the simulation has no such code: groups opened late in start-up belonged to no thread, so they had no leader after a restart; and
  parts of transactions were not sent to nodes that had joined after the sender started.
- **What a review found:** a thread could miss a group that another opened while the threads started, a rare form of the first of these; a group could begin with too few replicas while a node was being
  replaced; and one shard waiting for a node that is down held up all other far moves.

The simulation of ordered groups, with groups that begin and are emptied, shards that move between nodes, and lost disks, passed about 6,400 seeds after the fixes from the review, with some 2,900 disks lost, half of
them during a move.

It costs nothing that shows. Before (a868a72) and after, natively on one laptop with a RAM disk, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, 20,000 records, medians of
five runs of 3 s, one group for each node:

| Load | Nodes | Before: k/s, p50, p99 | After |
|---|---|---|---|
| W1 | 1 | 282.8, 3.1, 12.6 ms | 285.2, 3.1, 12.9 ms |
| W2 | 1 | 111.3, 9.3, 15.4 ms | 110.2, 9.4, 15.1 ms |
| W1 | 3 | 280.2, 3.2, 13.0 ms | 281.0, 3.2, 13.1 ms |
| W7 | 3 | 48.3, 16.7, 53.5 ms | 46.2, 17.8, 55.6 ms |
| W8 | 3 | 18.2, 51.3, 248 ms | 18.1, 51.0, 243 ms |

The spread between runs is up to 8 % for W7 and W8. An idle node on its own takes more memory, 77 MB instead of 29 MB on ten cores, as it has eight replica threads
and not two, for groups that may begin. Whether a cluster does more with more nodes was not measured: that takes several machines.

## E-0324 · 2026-12-28 · Experiment · All of the work on ordering and shards, against the version before it

Affects: R-PERF-1, R-PART-5. On the branch of the experiment only.

Each step was only measured against the one before, so this compares the end with the beginning: 8688a80, with locks and its default of 12 ranges, and 1b4a93d, with one group for each node.
Its data was thus spread over 12 ranges before and is in one to three groups now, which makes most of what W7, W7z and W8 gain. E-0325 compares the two with all data in one.
Natively on one laptop with a RAM disk, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, 20,000 records, medians of five runs of 2 s in turn, no errors. Each cell is k/s, p50, p99.

| Load | 1 node, before | 1 node, now | 3 nodes, before | 3 nodes, now |
|---|---|---|---|---|
| W1 | 284.9, 3.2, 12.1 ms | 285.9, 3.2, 12.9 ms | 269.2, 3.3, 13.0 ms | 276.4, 3.2, 13.3 ms |
| W2 | 120.9, 8.5, 13.3 ms | 107.5, 9.7, 14.8 ms | 101.3, 9.7, 16.1 ms | 85.2, 11.6, 22.9 ms |
| W3 | 120.0, 8.7, 13.0 ms | 131.6, 7.8, 12.7 ms | 102.4, 9.8, 16.9 ms | 97.2, 10.0, 19.8 ms |
| W4 | 37.9, 21.6, 97 ms | 38.1, 23.5, 82 ms | 36.3, 21.3, 108 ms | 37.0, 24.0, 85 ms |
| W5 | 166.2, 4.4, 25.7 ms | 158.8, 6.0, 18.1 ms | 151.5, 4.9, 26.1 ms | 133.5, 6.9, 18.5 ms |
| W7 | 30.7, 25.5, 115 ms | 101.2, 10.3, 16 ms | 23.4, 32.4, 159 ms | 44.9, 17.9, 95 ms |
| W7z | 11.7, 0.6, 521 ms | 92.1, 11.4, 18 ms | 4.2, 1.5, 1,564 ms | 38.0, 20.7, 188 ms |
| W8 | 5.2, 1.0, 821 ms | 42.7, 24.4, 40 ms | 2.0, 4.2, 2,212 ms | 18.2, 50.9, 232 ms |

- **Transactions gain 2 to 9 times,** most where records are popular. With all data in one group, three nodes do 76.7 k/s in W7, 76.0 in W7z and 36.5 in W8, about twice what they do across three groups.
- **Inserts lose 11 to 16 %,** and the mix, W5, 4 to 12 %. The steps hid it, as none was compared with the beginning. The number of groups is not the cause: W2 on three nodes does 83.5 k/s with
  one group and 84.9 with twelve, against 105.0 before with one range. Which change brought it is not known (issue #219).

**On the SSD, with a limit on CPUs,** single operations lose more. In Docker, 2 CPUs and 2 GiB for each node and 4 CPUs for the load, everything else as above, medians of three runs of 3 s, no errors. Each cell is k/s, p50, p99.

| Load | 1 node, before | 1 node, now | 3 nodes, before | 3 nodes, now, 3 groups | 3 nodes, now, 1 group |
|---|---|---|---|---|---|
| W1 | 268.6, 2.3, 16 ms | 218.1, 2.6, 19 ms | 258.6, 2.3, 17 ms | 245.1, 2.4, 17 ms | |
| W2 | 108.7, 8.8, 22 ms | 82.8, 11.0, 42 ms | 86.5, 10.9, 28 ms | 73.8, 12.8, 33 ms | |
| W3 | 111.9, 8.6, 23 ms | 93.4, 9.8, 33 ms | 89.5, 10.9, 25 ms | 82.0, 11.9, 27 ms | |
| W4 | 19.7, 52.2, 97 ms | 18.5, 54.1, 100 ms | 19.6, 52.1, 97 ms | 18.2, 55.0, 102 ms | |
| W5 | 96.3, 5.5, 41 ms | 88.6, 10.4, 29 ms | 95.8, 5.3, 41 ms | 87.6, 10.1, 32 ms | |
| W7 | 20.5, 34.3, 177 ms | 70.0, 14.2, 38 ms | 19.0, 39.4, 196 ms | 37.1, 23.0, 61 ms | 61.2, 16.0, 33 ms |
| W7z | 4.9, 1.2, 1,230 ms | 74.5, 13.0, 41 ms | 2.3, 3.6, 3,058 ms | 37.1, 22.8, 61 ms | 65.6, 14.9, 33 ms |
| W8 | 2.6, 1.9, 1,656 ms | 33.9, 28.2, 65 ms | 1.4, 7.6, 3,447 ms | 18.9, 53.7, 91 ms | 31.2, 30.8, 66 ms |

**What more nodes and groups give data that is independent,** with 12 keyspaces, in the same way but for the CPUs:

| Load | 1 CPU: 1 node, 1 group | 3 nodes, 1 group | 3 nodes, 3 groups | 6 nodes, 6 groups | 2 CPUs: 3 nodes, 1 group | 3 nodes, 3 groups |
|---|---|---|---|---|---|---|
| W1 | 133.3, 3.3, 35 ms | 137.1, 2.9, 36 ms | 331.8, 2.5, 12 ms | 292.3, 3.0, 11 ms | 239.8, 2.4, 18 ms | 278.1, 3.2, 11 ms |
| W2 | 45.1, 13.3, 73 ms | 40.5, 15.8, 73 ms | 63.7, 12.6, 56 ms | 87.1, 11.1, 25 ms | 72.8, 13.1, 30 ms | 84.5, 11.3, 26 ms |
| W3 | 50.0, 12.1, 71 ms | 45.1, 14.5, 72 ms | 67.7, 12.1, 53 ms | 90.1, 10.7, 24 ms | 78.1, 12.4, 27 ms | 89.1, 10.8, 26 ms |

- **Capacity grows with nodes** where data is independent: six nodes write 1.8 to 1.9 times what one does, though each write is then stored three times. With one group, more nodes only keep the data safe.
- **On three nodes, a group for each node** gives independent data 14 to 16 % more with 2 CPUs, and half as much again for writes with 1. Data that is used together loses about 40 %.
- **The laptop is the limit in some of these.** Three nodes with 2 CPUs or six with 1 leave none of its ten cores idle beside the load, so the gains of more groups at 2 CPUs and of six nodes in W1 are likely understated.

## E-0325 · 2026-12-28 · Experiment · A part that need not wait is entered nowhere, which wins back most of what ordering cost

Affects: R-TXN-3, R-TXN-6, R-CONS-1, R-PERF-1. On the branch of the experiment only.

**With all data in one range or group,** ordering had made everything slower than locks were, not only inserts (E-0324). In Docker on the SSD, 2 CPUs and 2 GiB for each node and 4 CPUs for the load, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, 20,000 records, medians of three runs of 3 s, no errors. Each cell is k/s, p50, p99; the change is in k/s against 8688a80, with one range. The middle column was measured some hours before the other two, against runs of 8688a80 that differ from these by at most 3 %.

| Load | Nodes | Locks, 8688a80 | Ordering, 1b4a93d | Ordering, now |
|---|---|---|---|---|
| W1 | 1 | 265.5, 2.3, 16 ms | 246.9, 2.4, 17 ms (−6 %) | 249.7, 2.4, 17 ms (−6 %) |
| W2 | 1 | 109.5, 8.8, 27 ms | 82.4, 10.8, 44 ms (−25 %) | 97.7, 9.3, 35 ms (−11 %) |
| W3 | 1 | 110.4, 8.7, 19 ms | 95.9, 9.7, 34 ms (−14 %) | 109.5, 8.5, 30 ms (−1 %) |
| W4 | 1 | 20.1, 51.2, 97 ms | 18.2, 54.6, 102 ms (−9 %) | 20.0, 51.5, 97 ms (0 %) |
| W5 | 1 | 96.5, 5.5, 40 ms | 87.9, 10.8, 28 ms (−6 %) | 91.8, 10.4, 26 ms (−5 %) |
| W7 | 1 | 75.3, 13.1, 36 ms | 69.0, 14.5, 38 ms (−9 %) | 77.5, 12.8, 37 ms (+3 %) |
| W7z | 1 | 85.1, 11.4, 31 ms | 74.6, 13.3, 37 ms (−13 %) | 83.3, 11.7, 34 ms (−2 %) |
| W8 | 1 | 40.0, 24.3, 55 ms | 34.0, 28.2, 63 ms (−14 %) | 38.0, 25.1, 60 ms (−5 %) |
| W7 | 3 | 63.7, 15.5, 29 ms | 60.3, 16.0, 38 ms (−5 %) | 67.9, 14.5, 30 ms (+7 %) |
| W7z | 3 | 72.3, 13.5, 27 ms | 64.6, 15.0, 37 ms (−11 %) | 71.8, 13.5, 29 ms (−1 %) |
| W8 | 3 | 34.4, 28.0, 56 ms | 31.1, 31.2, 62 ms (−10 %) | 34.5, 27.9, 57 ms (0 %) |

- **The cause** was bookkeeping. Every part went into about ten ordered tables, of what waits and of who is before whom, and out again, though hardly any part of a single group ever waits. Shards, sessions, moves and groups that begin at runtime cost nothing that can be measured.
- **The change** is one rule: a part is entered only if it has to wait. The check whether it has to is the one there was. Besides that, a record is known by a number, a hash that is the same in every run, instead of by its name. Requests are moved instead of copied, a request waits at one mailbox instead of a channel of its own, and a scan asks the group's thread only while a transaction is open.
- **Rejected: a way of their own for transactions of a single group.** It was built first and gained the same. But it had to repeat the rules of order beside the ones there are, and every later change would have had to keep the two in step.
- **Two records whose numbers are the same** make one wait for the other needlessly. None is overlooked.
- **What is left** is in inserts, where the holder of a unique key is looked up once for the order and once more for the insert, and in reads, about half of whose loss came before ordering. W2 and W3 also have a higher p99 than with locks.

**Across groups,** which is what ordering is for, it gains a lot. The same way, on three nodes, with the data of both versions spread over 3 ranges or groups, and over 12:

| Load | Locks, 3 ranges | Ordering, 3 groups | Locks, 12 ranges | Ordering, 12 groups |
|---|---|---|---|---|
| W7 | 19.0, 38.2, 199 ms | 38.2, 21.9, 64 ms | 19.1, 39.5, 195 ms | 38.2, 22.6, 64 ms |
| W7z | 2.3, 3.4, 2,994 ms | 37.2, 23.7, 60 ms | 2.5, 2.9, 2,740 ms | 37.4, 24.0, 62 ms |
| W8 | 1.5, 6.0, 3,324 ms | 19.8, 51.2, 87 ms | 1.2, 8.1, 3,564 ms | 19.9, 50.2, 89 ms |

So ordering is worth nothing within one group, where it now costs little, and 2 to 16 times across groups. It is what makes more than one group usable for data that is used together, though one group is still faster for it where one node is enough.

## E-0326 · 2026-12-28 · Dead end · Two ways to look up a unique key more cheaply, which insert no faster

Affects: R-PERF-1. On the branch of the experiment only.

**Context.** Inserts with a unique key are 11 % slower than with locks (E-0325). In a profile of them, 4.4 % of all CPU went to asking the bloom filter of each run for keys that none of them has, and each such key is looked up twice: once to know what the insert has to wait for, once by the insert.

**Trials,** each on top of the one before:

1. A filter that keeps all bits of a key in one cache line, as in E-0170. That entry measured keys that exist, where the filter matters little.
2. The insert is told that the first lookup found nobody, and does not look again.

In Docker on the SSD, one node, 2 CPUs and 2 GiB, 4 CPUs for the load, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, 20,000 records, medians of five runs of 3 s in turn, no errors. Each cell is k/s, p50, p99:

| Load | Without either | 1 | 1 and 2 |
|---|---|---|---|
| W1 | 230.5, 2.6, 18 ms | 236.3, 2.5, 19 ms | |
| W2 | 97.9, 9.2, 34 ms | 97.8, 9.2, 36 ms | 98.8, 9.1, 33 ms |
| W8 | 37.5, 25.1, 61 ms | 37.9, 25.0, 62 ms | 38.3, 24.9, 59 ms |

**Result.** Neither is above the noise, so neither was kept. With 20,000 records to begin with, the runs are small. A larger set was not measured.

**The higher p99 of writes** since ordering (E-0325) is mostly the limit on CPUs. The kernel stops a container that has used up its share, and the replica thread now takes about 20 to 30 % more CPU for each write, so that happens more often: 51 times against 31 in a run of W2. With two cores of its own instead of a share, single runs of 5 s gave a p99 of 20 ms against 18 in W2, and 20 against 17 in W3. What is left to win in writes is therefore CPU on that thread.

## E-0327 · 2026-12-28 · Reversal · Shards are split, merged and moved on command, not automatically

Affects: R-PART-2; confirms E-0321 to E-0323.

**Before.** Shards were to split and merge by themselves, by size and by load, as in most distributed databases.

**Now.** Zeta reports what would help, and an operator decides. A system that rearranges its data by itself changes its performance when nobody expects it, as a database does whose query plans change, and predictable performance is a goal (SPEC §1.4). Spreading replicas and leaders over the nodes stays automatic, as it follows from how many nodes there are and not from how they are used.

**Left open.** Automatic sharding may be looked at later, so nothing may rule it out. The report already works out what each move would change, and a move is a series of steps in the logs that does not depend on who asked for it, so an automatic mode would only add the decision.

With this, the owner approved the order of transactions in place of locks (R-TXN-6, R-TXN-7) and groups with movable shards (R-PART-1, R-PART-5, R-PART-8, R-REPL-2) for the main version. Entries from E-0307 on that say "on the branch of the experiment only" were written before that.

## E-0328 · 2026-12-28 · Discovery · Half of what a small request cost was moving its own task about

Affects: R-PERF-1, R-EXEC-2.

**Context.** Another trial design, with a separate server for transactions, inserted 70 % faster than this one on one node. Profiles of both under W2 showed why: it spends 10.6 µs of CPU on each insert where this server spent 21.4, and with 2 CPUs that decides. Most of the difference was in the network tasks, 11.5 µs against 3.5, and it was there with locks too. How transactions are ordered had little to do with it.

**Causes and fixes:**

- **The task of a request took 23 KB,** as it has room for the largest kind of request and was held three times over. The runtime moves a task several times, so every small read or write copied all of that. It is now 7 KB and in a box, and rare kinds of request have a box of their own.
- **Answers left almost one by one.** A log entry answers many requests at once, but the task that writes to the connection ran after the first of them. It now lets the others go first.
- **The clock was read again** for the deadline, the trace and the first attempt. They share one reading.
- **Keyspaces were looked up with the slow hash** of the standard library, several times for each write. They use the fast one that the replica already did.

In Docker on the SSD, 2 CPUs and 2 GiB for each node and 4 CPUs for the load, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, 20,000 records, medians of three runs of 3 s in turn, no errors. Each cell is k/s, p50, p99:

| Load | Nodes | Groups | Before | After |
|---|---|---|---|---|
| W1 | 1 | 1 | 246.2, 2.4, 17 ms | 364.3, 2.3, 10 ms (+48 %) |
| W2 | 1 | 1 | 97.5, 9.3, 34 ms | 116.7, 8.3, 20 ms (+20 %) |
| W3 | 1 | 1 | 109.5, 8.5, 32 ms | 133.4, 7.4, 14 ms (+22 %) |
| W5 | 1 | 1 | 90.9, 10.5, 27 ms | 116.2, 8.0, 26 ms (+28 %) |
| W7 | 1 | 1 | 76.9, 13.0, 38 ms | 85.7, 11.7, 25 ms (+11 %) |
| W8 | 1 | 1 | 37.8, 25.3, 62 ms | 43.0, 23.1, 51 ms (+14 %) |
| W2 | 3 | 1 | 82.0, 11.6, 28 ms | 87.3, 10.1, 34 ms (+6 %) |
| W7 | 3 | 1 | 64.5, 15.0, 40 ms | 71.4, 13.3, 29 ms (+11 %) |
| W7 | 3 | 3 | 37.2, 21.1, 68 ms | 39.4, 21.4, 61 ms (+6 %) |

**Dead end.** The log is written in about 7,000 small pieces a second, and the other design writes 2,800 larger ones. To hold entries back while the disk is busy made that 1,500, but did not make inserts faster (101 to 108 k/s against 115, single runs of 4 s), so it was not kept.

**What is left.** An insert now costs about 7 µs in the network tasks and 7 on the replica thread, of which about 4 are the storage engine's work. The other design has no task for each request: the connection hands a write straight to the one thread that takes them all, which puts the answer straight into the connection's queue. It also has no traces, stage times, write pacing or lease check for reads, so part of its lead is work that this server has to do.

## E-0329 · 2026-12-28 · Experiment · A write needs no task of its own, and looks up and encodes nothing twice

Affects: R-PERF-1, R-STOR-1, R-API-5, R-CONS-1. Continues E-0328, and reverses the result of E-0326 and, for the filter, of E-0170.

**Context.** A write still cost about a quarter more CPU than in the other trial design. Nothing about that is due to how transactions are ordered, so the write path was read and profiled step by step.

**What changed:**

- **No task for a write or transaction of one group that the node leads.** The connection hands it to the replica thread, and the answer goes from there into the connection's queue. A task takes over as soon as there is more to do than that: a write that is held back, a shard that moved, a leader that changed, or no answer after 500 ms. By itself this halved the CPU of the network tasks and hardly raised throughput. It keeps its place because the next point builds on it.
- **Committed entries run together.** A leader that finds several entries committed runs them as one batch, with one round of answers.
- **Nothing twice.** An insert that was told that nobody has its unique keys does not look again, and a request is encoded once.
- **The filter of a sorted file keeps all bits of a key in one cache line,** and hashes keys with XXH3 where it went byte by byte. This is format 3 of these files, and older ones are refused.
- **One hash map for the whole server,** with a fast hash that is the same in every run. The standard library's slow one had turned up in profiles several times. The hash stored in files is the exception, as it has to stay the same for good: XXH3 is a published algorithm with a fixed output, and foldhash promises none.

In Docker on the SSD, 2 CPUs and 2 GiB for each node and 4 CPUs for the load, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, 20,000 records, medians of three runs of 3 s in turn, no errors. Each cell is k/s, p50, p99:

| Load | Nodes | Groups | Before (E-0328) | After |
|---|---|---|---|---|
| W1 | 1 | 1 | 355.8, 2.4, 10 ms | 366.3, 2.3, 9 ms (+3 %, within the noise) |
| W2 | 1 | 1 | 113.3, 8.5, 20 ms | 142.8, 6.8, 15 ms (+26 %) |
| W3 | 1 | 1 | 129.3, 7.6, 17 ms | 162.1, 6.0, 12 ms (+25 %) |
| W5 | 1 | 1 | 102.5, 8.8, 26 ms | 117.3, 7.8, 26 ms (+15 %) |
| W7 | 1 | 1 | 81.8, 12.4, 26 ms | 111.1, 8.7, 21 ms (+36 %) |
| W8 | 1 | 1 | 41.5, 23.9, 49 ms | 49.1, 20.3, 46 ms (+18 %) |
| W2 | 3 | 1 | 89.7, 10.7, 24 ms | 103.5, 9.1, 21 ms (+15 %) |
| W7 | 3 | 1 | 69.4, 13.5, 34 ms | 84.4, 11.0, 25 ms (+22 %) |
| W7 | 3 | 3 | 37.2, 20.7, 88 ms | 38.0, 20.0, 95 ms (+2 %, within the noise) |

**Next to the other design,** each on one node with one group, in turns and otherwise the same way:

| Load | This one | The other design | |
|---|---|---|---|
| W2 | 143.4, 6.7, 15 ms | 162.2, 5.9, 14 ms | -12 % |
| W3 | 160.4, 6.1, 12 ms | 183.7, 5.3, 12 ms | -13 % |
| W5 | 121.6, 7.6, 25 ms | 141.0, 5.4, 35 ms | -14 % |
| W7 | 114.3, 8.6, 19 ms | 79.9, 12.6, 23 ms | +43 % |

Inserts, updates and mixed work with single writes are still 12 to 14 % behind, transactions far ahead. Part of the rest is work that the other design leaves out: traces, stage times, write pacing, and moving shards. What remains is spread thinly over ordering, the engine, the network and memory allocation: about 1 µs for each write in the first and half of one in each other.

**Old conclusions that no longer hold.** E-0170 and E-0326 tried the filter in one cache line, and E-0326 the skipped second lookup, and found nothing. Both are small against what a write cost then. Now the filter saves about 5 % of the CPU of an insert (14.1 to 13.4 µs, three runs each), though its throughput alone is still hard to tell from the noise. A dead end that was measured on a slower path is worth another look once the path is faster.

**Dead ends.** Asking the filters for all keys of a batch before they are needed, so that memory is waited for once, saved nothing on top of the new filter (13.5 µs against 13.4). XXH3 in place of the byte-by-byte hash did not show either (13.2 against 13.5 on average, with single runs from 12.6 to 14.2). It stays because it is the simpler choice: a maintained crate in place of code of our own.

**Two mistakes found on the way,** both older than this change:

- A write without a session waited until its deadline if its leader lost the lead and got it back. Nobody can say what came of it, so it is now answered at once as unknown.
- When the log took longer than the clock was reserved for, a write could get a time from before it arrived. A record that had expired meanwhile was then still there for it.

**What is left.** Work across groups gains nothing from this: W7 on three groups is less than half as fast as on one (E-0320).

## E-0330 · 2026-12-28 · Decision · Use a block in memory as it lies in the file

**Context.** A block of a run held each entry with its whole key and a header of 17 bytes. When it was read, what the search needs was built from that in memory. In an insert of a small record about 180 of the 445 bytes written to runs were such headers and repeated keys. E-0174 had tried to store keys in short form and dropped it, because blocks were then expanded when read.

**Change.** Format 4 of runs, and older ones are refused. A block has the search heads, the places of the entries, the lengths of their keys and their timestamps in arrays of their own, then the prefix that all keys share, once, then the rest of each key with its value. Timestamps are differences from the lowest one, in as few bytes as those need. A search works on the arrays as they are, so nothing is built when a block is read, and it takes no more memory than in the file.

**Results.** In Docker on the SSD, one node with one group, 2 CPUs and 2 GiB, 4 CPUs for the load, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, runs of 20 s in turn, medians of three with 1,000,000 records and means of two with 20,000, no errors. Each cell is k/s, p50, p99:

| Load | Records | Before (E-0329) | After |
|---|---|---|---|
| W2 | 1,000,000 | 106.9, 8.6, 28 ms | 110.8, 8.2, 33 ms (+4 %) |
| W3 | 1,000,000 | 96.6, 8.8, 41 ms | 117.3, 8.0, 30 ms (+21 %) |
| W5 | 20,000 | 108.1, 8.6, 27 ms | 109.9, 8.4, 27 ms (+2 %, within the noise) |
| W7 | 20,000 | 95.1, 9.7, 37 ms | 93.8, 9.6, 41 ms (-1 %, within the noise) |

Point reads were feared to become slower, as a key is no longer in one piece. In runs of 3 s they did not: W1 at 384 against 352 k/s with 20,000 records and 333 against 328 with 1,000,000, both within the noise.

**Runs of 3 s mislead.** Level 0 is merged every 6 to 15 s under this load. While that goes on, the server uses all of its 2 CPUs and Docker stops it for up to 280 ms in half a second. Whether a run of 3 s contains a merge depends on how much was written before it, which any change to what is written shifts. A change that wrote less looked worse in every such run, at 25 ms p99 against 15, and three explanations for that in the code were wrong. The p99 of writes in E-0328 and E-0329 comes from runs of 3 s and says little for the same reason. A comparison of writes needs runs that cover several merges.

## E-0331 · 2026-12-28 · Decision · Keep the replies to retries in memory until the memtable is flushed

**Context.** The reply to each write was stored with its effects (E-0075): one more key per write, although the next write in the same slot of the session makes it useless. The log has the request anyway, so what is needed after a crash can be made again from it, as long as the log goes back that far. It is trimmed once a memtable is flushed, so that is when replies have to be stored.

**Decision.** The latest replies, and when each session was last used, are in memory. When a memtable freezes, each group sets its own aside, and the flush adds them to that memtable before writing it. Before state goes elsewhere (a snapshot, a shard given away) all are stored at once. Protocol, clients, the 1,024 replies per session and what a retry gets stay as they were.

**Rejected.**

- **Storing all of them at the freeze,** which every group waits for: a pause that grows with the number of groups.
- **Storing them in steps before the freeze:** the same throughput and p99, with pacing code that the flush makes unnecessary.
- **Keeping no replies on disk:** a replica that starts again, or one that gets a snapshot, would run an old retry twice.

**Results.** In Docker on the SSD, one node with one group, 2 CPUs and 2 GiB, 4 CPUs for the load, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, runs in turn, no errors. Both builds have the block layout of E-0330. Each cell is k/s, p50, p99:

| Load | Records | Runs | Replies stored with each write | Replies in memory |
|---|---|---|---|---|
| W2 | 1,000,000 | median of 3 × 20 s | 110.8, 8.2, 33 ms | 113.3, 8.0, 31 ms |
| W3 | 1,000,000 | median of 3 × 20 s | 117.3, 8.0, 30 ms | 107.1, 8.6, 31 ms |
| W3 | 1,000,000 | median of 4 × 60 s | 95.9, 8.3, 50 ms | 97.0, 8.6, 49 ms |
| W5 | 20,000 | mean of 2 × 20 s | 109.9, 8.4, 27 ms | 112.4, 8.2, 26 ms |
| W7 | 20,000 | mean of 2 × 20 s | 93.8, 9.6, 41 ms | 95.2, 9.3, 41 ms |

**Two errors that a review found,** neither of which a test had shown. Two flushes that overlap could take a newer reply out of memory while an older one of the same slot was still there, so that a retry of the newer request would have run again. And a session registered again got back its older time of use when it was stored, so that replicas could have forgotten different sessions. Each has a test now. The random test of replies runs its flushes one after another and cannot see the first.

**Memory.** Up to 32 MiB of replies per group are in memory, besides those set aside for a flush. With more than 64 sessions the slots are not used again before the memtable is full, so each reply is stored as before, only later.

All of the results above are within the noise. The 9 % that W3 lost in runs of 20 s was gone in runs of 60 s. What did change is the work in the background: in one run of 19 s with updates, merges handled 536 MB instead of 1,049. An insert took about 11 % less CPU in an earlier comparison, against the build before both changes. Throughput does not follow, so something other than merges and CPU per insert limits it in this setup. What that is, is not known (issue #67).

## E-0332 · 2026-12-28 · Insight · Writes need at least 20 s per run

`scripts/test-perf.sh quick` and `full` measured each workload for 10 s. Level 0 of the storage engine is merged every 6 to 15 s under a load of writes, and while that goes on a node limited to 2 CPUs uses both, and Docker stops it for up to 280 ms in half a second. In a short run it is chance whether that happens, and a change that alters what is written shifts it.

It misled us with runs of 3 s: a change that wrote less looked worse in each of them, and three explanations for that in the code were wrong. In Docker on the SSD, one node with 2 CPUs, 1,024 requests at once (32 connections with 32 each), values of 128 bytes, 1,000,000 records, runs in turn, medians:

| Load, length and number of runs | Before | With the change |
|---|---|---|
| Inserts (W2), 5 × 3 s | 129.3 k/s, p99 15 ms | 129.9 k/s, p99 26 ms |
| Inserts (W2), 3 × 20 s | 106.9 k/s, p99 28 ms | 113.3 k/s, p99 31 ms |
| Updates (W3), 5 × 3 s | 138.9 k/s, p99 14 ms | 135.9 k/s, p99 25 ms |
| Updates (W3), 3 × 20 s | 96.6 k/s, p99 41 ms | 107.1 k/s, p99 31 ms |

20 s are enough to see an effect of that size, but not a small one: another change that seemed to cost updates 9 % in three runs of 20 s made no difference in four of 60 s. So the two tiers now take 20 s, and a difference below 10 % has to be confirmed with 60.
