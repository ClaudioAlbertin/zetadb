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

Diagrams in these documents are **plain ASCII**, inside code blocks. No
Mermaid, D2 or images: ASCII renders everywhere, and humans and agents can
diff and edit it.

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
2. **Record the why.** Each non-obvious decision, discovery, dead end or
   reversal gets an entry appended to EVOLUTION.md. If you spent more than a few
   minutes discovering something the next agent would otherwise rediscover,
   write it down.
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

## Human-gated changes

Stop and get explicit human approval before any of these:
- a spec item moving to **[DECIDED]**, or an existing [DECIDED] item changing;
- the **on-disk format** or the **wire protocol**;
- **consensus and replication** logic, including Raft, membership, leases and
  failover;
- a **new dependency** (crate), or a significant version bump;
- a new `unsafe` block;
- a new **configuration knob**, since zero-config is a goal (R-K8S-4);
- relaxing a latency gate or a simulation invariant.

## Engineering rules (from SPEC §4, §9 and §10)

- **Determinism.** All I/O, time, randomness and networking go through the
  injected interfaces (R-EXEC-3). Never call `std::time`, `std::fs`,
  `std::net`, `rand::thread_rng` or spawn threads directly from core crates.
  Code that cannot run under the simulator is a defect.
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

- **quick** (≤ 5 min): run after every significant change.
- **full** (≤ 60 min): run at the end of a development session, and before
  merging a session's work.
- **extended** (hours, including the soak test): **never run it unless the
  human explicitly asks.**

Keep the quick tier fast. If a test or benchmark pushes it over budget, move
that check to full rather than slowing down iteration.

## Definition of done

- `scripts/test-quick.sh` passes: formatting, clippy with `-D warnings`, and
  all tests.
- At the end of a session, the **full** tier passes:
  `scripts/test-full.sh`, which needs Docker for the Postgres benchmark.
- To reproduce a randomized test failure, use `ZETA_SEED=<n>`. To scale up
  the seed count, use `ZETA_TEST_SCALE=<k>`.
- SPEC.md and EVOLUTION.md are updated if they need to be.
- The change is small enough to review. Split anything that touches more than
  one subsystem.

## Reviewing

Review every non-trivial change with a fresh agent, one that did not write the
code. Give it **only the spec and the diff**, and ask: "Does this conform to the
spec? What spec requirement does it violate or leave untested?" This catches
the case where the author agent's context has drifted from the spec.
