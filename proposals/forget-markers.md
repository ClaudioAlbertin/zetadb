# Forgetting the markers of decided cross-range transactions

2026-12-22. Asks the owner to choose how ranges forget the DONE markers
of cross-range transactions (R-TXN-6, T-060). Builds on
[cross-range-txns.md](cross-range-txns.md) and the code as of E-0199.
Everything here is **[analysis]** unless it cites code.

## The problem

Every range a cross-range transaction touched keeps a marker for it in
`DONE_INDEX` once it is decided: committed at a timestamp, or aborted,
with the part's outcomes (`crates/zeta-core/src/cross.rs`, `resolve`,
`recover`, `prepare`). `CrossOp::Forget` removes markers, but nothing
proposes it, so markers grow by one per transaction per range, forever.
That breaks "bounded everything" (CLAUDE.md, R-DATA-8 in spirit): a
range that ran a billion transfers holds a billion markers, about 60
bytes each before compression, and every snapshot ships them.

## What the markers protect

A marker answers a step that arrives after the decision:

1. **A late or repeated Prepare** (a coordinator retrying after a lost
   reply, or a message delayed in the network). With the marker it gets
   the decided outcome. Without it the range would prepare the part
   again: lock its keys until a recovery comes, and if that recovery
   found every part prepared, commit it a second time.
2. **A Recover at the anchor.** Recovery asks the anchor first; with no
   marker and no intent, the anchor records a refusal and answers
   "aborted" (`recover`). If the transaction had in fact committed and a
   participant still holds its intent (its Resolve never arrived), that
   participant then aborts its part while the others committed: a broken
   transaction.
3. **A late Resolve.** With no intent and no marker, a Resolve just
   writes a marker. Harmless, but it brings a forgotten marker back.

Case 2 is the dangerous one, and it depends on the anchor, not on time:
the anchor's marker may be forgotten only once every participant has
resolved. Cases 1 and 3 depend only on time: once no copy of a step can
still arrive, the marker answers nobody.

## Options

**A. Never forget (today).** Correct, unbounded. Fine for tests, not for
a ledger running for years.

**B. Forget every marker after a fixed age.** Simple, and markers already
hold the transaction's age (`encode_marker`'s `at`). Unsafe for case 2:
a participant cut off for longer than the age keeps an intent whose
anchor no longer remembers committing. Any fixed age only moves the
partition length that breaks atomicity.

**C. Participants by age, the anchor after every participant resolved
(recommended).**
- *Refuse old prepares.* A Prepare whose age is older than the horizon
  `H` (say 1 hour), judged against the clock of the log entry that
  applies it (`hlc::millis` of its commit timestamp, so every replica
  decides the same), is refused and locks nothing. A refusal only ever
  aborts, which is always safe before a commit. A coordinator already
  stops after 8 s (E-0197), so no live transaction is near `H`.
- *Participants forget by age.* A participant's marker older than `H`
  answers nobody: no prepare that old is accepted, and a late Resolve
  with no intent writes nothing once its transaction is older than `H`.
  Each range's leader proposes `Forget` for such markers in the
  background, on a budget, as the stale sweep does (E-0197).
- *The anchor forgets after acknowledgements.* The anchor's marker also
  records the participants. Whoever resolves the transaction (the
  coordinator, or a recovery through `send_in_background`) sends
  `Forget` to the anchor once every participant acknowledged its
  Resolve. If it dies first, the anchor's own sweep finds markers older
  than `H`, sends their Resolves again (idempotent), and forgets each
  once all participants acknowledged. A participant that stays
  unreachable keeps that marker, which is right: it may still hold the
  intent.

Cost: one more message per transaction (the anchor's Forget, which can be
batched), the participant list in the anchor's marker, and two
background sweeps sharing the existing one's budget. No new format
beyond the marker gaining the list.

**D. No markers at participants; ask the anchor.** A participant that
meets a late Prepare asks the anchor instead of its own marker. It
shrinks storage further but adds a round trip to a path that must stay
local, and the anchor's marker still needs C's acknowledgements. Not
recommended.

## Questions for the owner

1. Option C? It touches recovery, the anchor's marker format and a new
   background protocol: cross-range transaction logic, not Raft, but
   close enough to R-TXN-6's guarantees that it should be decided, not
   picked by an agent.
2. The horizon `H`. One hour is far beyond the 8 s coordinator limit and
   any realistic message delay, and keeps at most an hour of participant
   markers. A shorter one saves space; a longer one protects against a
   clock far behind (a wall clock behind by more than `H` would make a
   coordinator's prepares refused, which aborts them: safe, but every
   cross-range transaction from that node would fail).
3. Should a refused old prepare be visible (a metric), as a sign of a
   badly skewed clock?
