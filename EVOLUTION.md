# Zeta — Evolution Log

> The project's memory. [SPEC.md](SPEC.md) says what Zeta **is**. This file says
> **how we got here**: decisions and the reasons for them, discoveries,
> approaches we tried and dropped, and decisions we reversed. Read it before
> proposing a significant change, so that we don't repeat a mistake or reopen
> something already settled without new information.

## How to write entries

- Entries are **append-only** and newest last. Never rewrite history. If an
  entry turns out to be wrong, add a new entry that says so and links back.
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
- compare **all** state, including counters, not just the user-visible data;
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
