# Zeta — rules for AI agents

Zeta is a distributed key-value database whose code is written entirely by AI.
Humans own the **intent** (the spec) and approve the changes listed in
"Human-gated changes" below. Agents write all of the code.

## Source of truth

1. **[SPEC.md](SPEC.md)** says what Zeta is. It wins over code and tests.
2. **The conformance suite** (SPEC §10: the model, simulation and
   linearizability tests) is the executable form of the spec.
3. **The code** is one implementation of the two above. It is disposable.
4. **[EVOLUTION.md](EVOLUTION.md)** says why things are as they are. Read the
   relevant entries before changing direction.
5. **[ARCHITECTURE.md](ARCHITECTURE.md)** says how the code is built today.
   Update it in the same change as any structural code change.
6. **[ROADMAP.md](ROADMAP.md)** lists the stages and their status.
   **[GitHub issues](https://github.com/ClaudioAlbertin/zetadb/issues)** hold
   the concrete next steps, deferred work and problems noticed in passing.
   Open one instead of dropping anything you defer or notice (see "Issues").
7. **[research/](research/README.md)** records what we learned from other
   systems and from components we might adopt. It informs decisions and
   never overrides the spec.
8. **[proposals/](proposals/README.md)** holds designs that ask the owner
   for decisions, built on the research notes. Once decided, the spec and
   EVOLUTION.md record the outcome; a proposal stays as the reasoning,
   marked when superseded.

Diagrams in these documents are **Mermaid**, in ```mermaid code blocks
(E-0135): text that renders as a diagram on GitHub and in most editors,
and that humans and agents can still diff and edit. Flowcharts for boxes
and arrows, sequence diagrams for message exchanges, state diagrams for
state machines. A layout Mermaid cannot draw faithfully, such as exact
byte positions, stays as plain text in a code block. No images.

If the code disagrees with the spec, either fix the code or propose a spec
change. Never leave the two disagreeing.

## Principles

Read SPEC §1.4 before any design work. The one most often forgotten: **keep it
simple.** Choose the straightforward design, and existing libraries, until a
benchmark or profile proves otherwise. Do not build for needs nobody has
measured.

## How to work

1. **Spec first.** A change to behaviour, a format, a guarantee or an
   architectural decision updates SPEC.md **in the same change** as the code.
   A behaviour change with no spec change is a bug.
2. **Record what would otherwise be lost.** Many changes don't need an
   EVOLUTION.md entry. Append one only for something that matters beyond the
   change and is recorded nowhere else:
   - how a decision in the spec was reached, and what was rejected;
   - a benchmark or experiment result that informs a later choice;
   - an insight or dead end that someone would otherwise repeat;
   - a reversal.

   A bug fix, rename, refactor, test or CI change usually needs none: its
   commit message says why.
   **Keep it short:** 60 to 150 words, with only the numbers that decided
   something (see "How to write entries" there). The same goes for every
   document: replace what is outdated instead of adding beside it, and commit
   no output of tools, logs or raw measurements.
   **Keep the roadmap, architecture and user docs current in the same
   commit.** A commit that builds a ROADMAP.md item marks it (done, or
   what is left) and updates the stage table if the stage's status
   changed. A commit that changes what exists updates ARCHITECTURE.md,
   including its "Current state" summary, and replaces any sentence it
   makes false instead of adding a new one beside it. A commit that
   changes what users see (a flag, a metric, a guarantee, the client
   API) updates [docs/cluster.md](docs/cluster.md),
   [docs/client-rust.md](docs/client-rust.md) and
   [docs/client-go.md](docs/client-go.md) the same way.
3. **Respect the status markers.** Code may implement anything marked
   **[DECIDED]** or **[PROPOSED]**. For anything **[OPEN]**, do not quietly pick
   an answer: either keep the design neutral (an abstraction, a feature flag) or
   ask the human. An agent never moves an item to [DECIDED] on its own.
4. **Challenge decisions with evidence.** A [DECIDED] item is provisional
   (SPEC §0). If benchmarks, profiling or simulation show that a decision is
   wrong, stop and raise it with the human, citing the evidence. Never work
   around a decision or reverse it quietly. An agreed reversal gets a Reversal
   entry in EVOLUTION.md.
5. **Requirement IDs are traceable.** Tests cite the requirements they check,
   e.g. `// spec: R-API-2`. New requirements get new IDs; existing IDs are never
   renumbered.
6. **Never weaken a test to make it pass.** A test whose expectation is wrong
   changes only together with a spec change and an EVOLUTION entry.
7. **Keep research.** When you study another system or a third-party
   component (a database, a storage engine, a library we might adopt),
   save what you learned in `research/<name>.md` and list it in
   [research/README.md](research/README.md). Date the note, link a source
   for each fact, mark facts from memory **[unverified]** and your own
   reasoning **[analysis]**, and end with what Zeta should and should not
   take. When you learn more, update the note and its date rather than
   starting another. Before designing a subsystem, read the notes on
   systems that solve the same problem. A design that asks for decisions
   goes in `proposals/<name>.md` instead, listed in
   [proposals/README.md](proposals/README.md), with the same dating and
   markings.

## Issues

Open an issue for whatever you put off, leave out or notice and do not fix
now, without asking.

- **Search first,** closed issues too, and comment on the one that is there.
- **One issue per item.** What one person would do as one piece of work is one
  issue, so extend a closely related one rather than opening another. The
  title says what should be done. One line per paragraph, never hard-wrapped.
  The repository is public: no private data.
- **Write for someone new to it.** The first paragraph says in plain words what
  is wrong or missing and whom it affects. Then, as far as each has something
  to say: **Today**, **Evidence**, **What to do**, **Done when**, and
  **Related**, with the requirements (R-…), entries (E-…) and issues. Say what
  is measured, what was only read in the code and what is a guess.
- **Labels:** one `area: …`, a second only if it needs both. `bug` if Zeta
  does something wrong, `flaky test` if a test fails now and then, `later` if
  it waits on purpose. `needs-approval` if the owner has to decide or approve
  something, `benchmark` if it needs measuring. Never `agent`, `needs-you` or
  `needs-review`, which steer the board (E-0274, E-0276).
- **Leave it in Backlog,** where new issues land. The owner decides what is
  next.
- **Work that finishes an issue** says `Closes #<number>` in the commit
  message or the pull request. If something remains, open an issue for that.
- In Claude's cloud sessions only REST works: `gh api`, not `gh issue`.

A number like T-108 in code or documents is from the former TODO.md. E-0280
lists the issue for each.

## Client libraries

Zeta has a client for each language in `clients/`: Rust (`clients/rust`,
guide [docs/client-rust.md](docs/client-rust.md)) and Go (`clients/go`, guide
[docs/client-go.md](docs/client-go.md)). They are equals: each offers every
operation, with the same guarantees (R-WIRE-6).

- **A change reaches all of them in one commit.** That goes for a new or
  changed request, field, error, limit or guarantee, and for how a client
  routes, retries, numbers writes, splits batches or follows a feed. So
  does a bug fix: look for the same bug in the others.
- **The API follows the language.** Names, errors and defaults are what a
  user of that language expects. What a call does, and what its outcome
  means, is the same everywhere. A guide lists where its client differs.
- **After a change to `zeta.proto`**, run `scripts/gen-go-proto.sh`.
- **Tests.** `scripts/test-go.sh`, part of the quick tier, runs the Go
  client against a real server. It fails when the generated code is out of
  date, and `clients/go/parity_test.go` when the Rust client has a method,
  or the protocol a field or an error, that Go lacks. It cannot see a
  change in behaviour: that is for the author and the reviewer. A test of
  one client's behaviour gets a counterpart in the other.

## Human-gated changes

Stop and get explicit human approval before any of these:
- a spec item moving to **[DECIDED]**, or an existing [DECIDED] item changing;
- the **on-disk format** or the **wire protocol**, but only once Zeta has
  been released (see below);
- **consensus and replication** logic, including Raft, membership, leases and
  failover;
- a new `unsafe` block;
- a new **configuration knob**, since zero-config is a goal (R-K8S-4);
- relaxing a latency gate or a simulation invariant.

**Until the first release**, changes to the on-disk format or the wire
protocol, and any other backwards-incompatible change, are approved in
advance: Zeta has never been released or deployed, so no data or client
depends on the old forms. Still keep each one in
its own commit. The other gates above still apply. Remove this paragraph at
the first release.

## Engineering rules (from SPEC §4, §9 and §10)

- **Determinism.** All I/O, time, randomness and networking go through the
  injected interfaces (R-EXEC-3). Never call `std::time`, `std::fs`,
  `std::net`, `rand::thread_rng` or spawn threads directly from core crates.
  Code that cannot run under the simulator is a defect.
- **Dependencies.** Use a well-maintained crate rather than writing much
  code of our own; a new crate needs no approval. Be conscious of how many
  we pull in: prefer one that is already in the tree, avoid a crate for a
  few lines, and say in the commit message why a new one was added. Core
  crates still take only what runs under the simulator (R-EXEC-3).
- **Bounded everything.** Every queue, buffer, batch, retry loop and
  background task has an explicit limit. No unbounded `Vec` growth on request
  paths. Background work has a budget (R-LAT-3).
- **No allocation on hot paths** after startup (R-EXEC-2).
- **Assertions.** Assert invariants generously, and keep them on in release
  builds (R-IMPL-3). Handle expected errors as `Result`. Do not use
  `unwrap`/`expect` outside tests, except for an invariant, with a comment
  naming that invariant.
- **`unsafe`** requires a `// SAFETY:` comment, a test, and an entry in
  `UNSAFE.md`.
- **Fixed bugs** ship with a regression test: a DST seed or a model-based case
  (R-VER-6).

## Test tiers (SPEC §10.1)

- **quick** (≤ 5 min, functional): run after every significant change.
- **full** (≤ 60 min, functional): run at the end of a development session,
  and before merging a session's work. For work that goes into a pull request,
  **CI runs it there: do not run it yourself.** Open the pull request once the
  quick tier passes. CI leaves out the scaled tests if the change cannot affect
  them.
- **perf** (non-functional: benchmarks, comparisons, failover under load):
  run for a change that may affect performance, and only then. See
  "Benchmarks".
- **extended** (hours, including the soak test): **never run it unless the
  human explicitly asks.**

Keep the quick tier fast. If a test pushes it over budget, move that check
to full rather than slowing down iteration.

## Benchmarks

Every agent measures in the same way, so that results can be compared (SPEC
R-PERF-5). CI runs no benchmarks: run these yourself. They are not the quick and
full *test* tiers.

| When | Command |
|---|---|
| While working on a change that may affect performance | `scripts/test-perf.sh quick AREA`: a few workloads, Zeta alone, minutes |
| Before merging such a change | `scripts/test-perf.sh full`: every setup and workload, also transactions across groups, Zeta alone, about an hour |
| Only when the human asks | `scripts/test-perf.sh comparison`: with the other databases, about 3 hours |

- **What may affect performance:** the path of a read, write or transaction;
  the storage engine; replication; the network and protocol; threads, queues
  and caches; and dependencies on those paths. If in doubt, run `test-perf.sh quick`.
- **Compare with the build before the change:** before you start, run
  `scripts/build-linux.sh` and copy `target/linux/stripped` elsewhere. With
  `BASE=<that copy>`, `test-perf.sh` runs both builds, taking turns. Give both numbers in the commit message.
- **Always in Docker,** on every machine: servers and load generator, with the
  limits the scripts set. Never compare a native run with one in Docker. A
  profiler, a microbenchmark or `scripts/bench-engines.sh` (the storage engine
  alone) may run natively, to find a cause, but its numbers decide nothing.
- **On the SSD.** A RAM disk only serves to try something out while optimizing;
  confirm it on the SSD.
- **Long enough.** Never less than 20 s per run for writes, the default: the
  storage engine merges only every 6 to 15 s, and a run without a merge looks
  better than it is. Each workload runs twice. If the two disagree, or for a
  difference below 10 %, measure again with `ROUNDS=3 DURATION=60`.
- **Say how it was measured,** wherever a number is written down: commit
  message, document, issue, pull request or report. That is the build, Docker or
  native, SSD or RAM disk, nodes with their CPUs and memory, requests at once,
  value size and records, seconds per run, and runs. `scripts/bench/run.sh`
  prints it as "conditions" and keeps it beside the results. For numbers
  measured in different ways, say so, and never put them in one table or
  compute a difference between them. A number whose conditions nobody knows
  is left out.
- **Raw rows stay out of git,** which ignores `bench-results/`. Give the numbers
  that matter in the commit message. BENCHMARKS.md holds only the comparison
  with other systems, each table replaced by the next, and only the raw rows of
  its tables are committed.
- **A closed loop** in the four setups: 32 connections with 1 or 64 requests in
  flight. `RATE` is for Zeta's steadiness and overload, not for comparisons.
- **One at a time.** Check that no other benchmark or heavy build runs on the
  machine. Rented servers (`scripts/bench/do.sh`) only when the human asks.

## Definition of done

- `scripts/test-quick.sh` passes: formatting, clippy with `-D warnings`, and
  all tests, those of the Go client included.
- A change to one client library, or to what clients rely on, is in all of
  them ("Client libraries").
- At the end of a session, the **full** tier passes: in CI for a pull
  request, otherwise with `scripts/test-full.sh`. A change that may affect performance also runs
  `scripts/test-perf.sh full` ("Benchmarks").
- To reproduce a randomized test failure, use `ZETA_SEED=<n>`. To scale up
  the seed count, use `ZETA_TEST_SCALE=<k>`.
- SPEC.md and EVOLUTION.md are updated if they need to be, and so are
  ROADMAP.md and ARCHITECTURE.md (rule 2 of "How to work").
- At the end of a session, alongside the full tier, a cheap fresh agent
  audits ROADMAP.md, ARCHITECTURE.md, docs/cluster.md, docs/client-rust.md and
  docs/client-go.md against the code and the session's commits, read-only,
  and lists statements that are now false or missing, and behaviour that
  one client library has and another lacks. Fix what it finds
  before the session ends.
- The change is small enough to review. Split anything that touches more than
  one subsystem.

## Reviewing

Review every non-trivial change with a fresh agent, one that did not write the
code. Give it **only the spec and the diff**, and ask: "Does this conform to the
spec? What spec requirement does it violate or leave untested?" This catches
the case where the author agent's context has drifted from the spec.

Also give it the sections of ROADMAP.md, ARCHITECTURE.md,
docs/cluster.md, docs/client-rust.md and docs/client-go.md that the diff
concerns, and ask: "Which statements in these does the diff make false, and
which new facts are missing?" If the diff touches a client library or the
protocol, also ask: "Does every client in `clients/` still behave the same?"

## Commits

Agents commit on their own, without asking. Only humans push, unless they ask
an agent to.

**When to commit:** whenever a coherent, reviewable step is done **and the
quick tier passes**. In practice:
- a requirement implemented together with its tests;
- a bug fixed together with its regression test (R-VER-6);
- a refactor with no change in behaviour;
- a decision or discovery recorded in the docs on its own.

Also commit **before anything risky**: mutation testing, performance
experiments, large refactors. Then `git` can undo the experiment and no
scratch backups are needed. Never commit a red tree or temporary
instrumentation (profiling counters, debug output, experiment knobs);
discard it with `git checkout`, or keep it on a throwaway branch.

**How big:** one subsystem per commit, and small enough to review in one
sitting. A stage milestone is a series of commits, not one huge one. Each
commit must build and pass the quick tier on its own. Human-gated changes go
in **their own commit**, so the human can review exactly that.

**The message** is for a human skimming history: plain, readable prose, with
no boilerplate. It says what the diff cannot:

```
replica: serve strong reads from a lease instead of a quorum round

raft-rs's own lease mode serves stale reads when the leader is partitioned
(the simulator caught it), so the leader now grants itself a lease only
from a completed ReadIndex round, and the lease always ends before another
node could be elected. Reads normally skip the network round trip entirely.

Verified with the isolated-leader regression test, which fails with a lease
that is too long, and 320 simulation seeds.

Co-Authored-By: <the agent's model> <noreply@anthropic.com>
```

- **Subject:** `<area>: <what changed>`, imperative, ≤ 72 characters.
  `<area>` is the crate without its `zeta-` prefix (`core`, `replica`,
  `server`, `client`, `proto`, `bench`), or `client-go`, `spec`, `docs`,
  `scripts`, `build`.
- **Body:**
  - why the change was made, and what it does in terms of behaviour;
  - how it was verified;
  - for a performance change, the numbers before and after;
  - any known gaps.
  It does not name approvers: the human co-authors the commits.
- **Leave out** what the diff already shows: which files, docs, spec
  entries or tests were touched.
