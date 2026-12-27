//! The coordinator of a cross-range transaction (R-TXN-6), without I/O:
//! the caller sends the steps it asks for and feeds back the replies, so
//! the server and the simulator drive the same logic.
//!
//! One [`Attempt`] prepares every part at once. Once all have prepared the
//! transaction is committed, and the caller answers the client before it
//! sends the resolves. A part that fails a condition or an operation
//! aborts it. A part that meets another transaction's lock waits for it if
//! this transaction is older, and otherwise gives way: the attempt aborts
//! and the caller retries the transaction as a new attempt with the same
//! age (wait-die), so it ends up the oldest and cannot be starved.
//!
//! A transaction whose parts all prepared still aborts, to be retried, if
//! a record one of them found expires by the commit timestamp (R-API-9):
//! see [`in_time`].
//!
//! A [`Recovery`] finds the outcome of a transaction whose coordinator may
//! be gone: it asks the anchor, then every other participant, and a
//! participant that has not prepared refuses to from then on.

use std::collections::BTreeMap;

use crate::error::{Error, Result};
use crate::tuple::Tuple;
use crate::types::{CrossOp, CrossOutcome, Txn, TxnOutcome, TxnPart, WriteOp, WriteOutcome};

/// One range's share of a transaction, and where its conditions and
/// operations sit in the whole.
#[derive(Clone, Debug, PartialEq)]
pub struct Part {
    pub range: u32,
    pub txn: Txn,
    conds: Vec<usize>,
    ops: Vec<usize>,
}

/// The keyspace a write operation names.
pub fn op_keyspace(op: &WriteOp) -> &str {
    op_record(op).0
}

/// The keyspace and the primary key a write operation names.
pub(crate) fn op_record(op: &WriteOp) -> (&str, &Tuple) {
    match op {
        WriteOp::Put { keyspace, pk, .. }
        | WriteOp::Delete { keyspace, pk, .. }
        | WriteOp::AddKeys { keyspace, pk, .. }
        | WriteOp::RemoveKeys { keyspace, pk, .. }
        | WriteOp::Add { keyspace, pk, .. }
        | WriteOp::SetTtl { keyspace, pk, .. } => (keyspace, pk),
    }
}

/// Split `txn` by range, `range_of` naming each keyspace's. The anchor's
/// part comes first: the range of the first condition, or else of the
/// first operation. One part means the transaction is not cross-range.
pub fn split(txn: &Txn, range_of: impl Fn(&str) -> u32) -> Vec<Part> {
    let mut parts: Vec<Part> = Vec::new();
    let mut part = |range: u32| -> usize {
        match parts.iter().position(|p| p.range == range) {
            Some(i) => i,
            None => {
                parts.push(Part {
                    range,
                    txn: Txn::default(),
                    conds: Vec::new(),
                    ops: Vec::new(),
                });
                parts.len() - 1
            }
        }
    };
    let mut slots = Vec::new();
    for (i, c) in txn.conditions.iter().enumerate() {
        slots.push((part(range_of(&c.keyspace)), Some(i), None));
    }
    for (i, o) in txn.ops.iter().enumerate() {
        slots.push((part(range_of(op_keyspace(o))), None, Some(i)));
    }
    for (p, c, o) in slots {
        let part = &mut parts[p];
        if let Some(i) = c {
            part.txn.conditions.push(txn.conditions[i].clone());
            part.conds.push(i);
        }
        if let Some(i) = o {
            part.txn.ops.push(txn.ops[i].clone());
            part.ops.push(i);
        }
    }
    parts
}

/// What one part came to: its outcomes, or why it did not work out.
type Said = std::result::Result<Vec<WriteOutcome>, Vec<(TxnPart, Error)>>;

/// The outcome of a transaction in ordered groups, from those of its parts,
/// as [`Attempt`] would give it.
pub fn merge(parts: &[Part], said: Vec<Said>) -> TxnOutcome {
    let (mut done, mut conds, mut ops) = (Vec::new(), Vec::new(), Vec::new());
    for (p, s) in parts.iter().zip(said) {
        match s {
            Ok(o) => done.extend(p.ops.iter().copied().zip(o)),
            Err(f) => {
                for (part, e) in f {
                    match part {
                        TxnPart::Condition(i) => conds.push((p.conds[i], e)),
                        TxnPart::Op(i) => ops.push((p.ops[i], e)),
                    }
                }
            }
        }
    }
    conds.sort_by_key(|(i, _)| *i);
    ops.sort_by_key(|(i, _)| *i);
    ops.truncate(1);
    if !conds.is_empty() {
        let all = conds.into_iter().map(|(i, e)| (TxnPart::Condition(i), e));
        return TxnOutcome::Aborted(all.collect());
    }
    if !ops.is_empty() {
        let all = ops.into_iter().map(|(i, e)| (TxnPart::Op(i), e));
        return TxnOutcome::Aborted(all.collect());
    }
    done.sort_by_key(|(i, _)| *i);
    TxnOutcome::Committed(done.into_iter().map(|(_, o)| o).collect())
}

/// What the caller does next for an [`Attempt`].
#[derive(Clone, Debug, PartialEq)]
pub enum Next {
    /// Wait for more replies.
    Wait,
    /// Send this range's prepare again after a pause: it waits for an
    /// older transaction's lock. Holding `holder` too long means it may
    /// be stuck: the caller can run a [`Recovery`] for it.
    Retry { range: u32, holder: (u32, u128) },
    /// Ask `range` to recover the attempt ([`Attempt::recover_for`]): its
    /// prepare's outcome is unknown, or it gave way to an older
    /// transaction. The attempt may abort only once some part refused it
    /// for good, or a recovery could still find every part prepared.
    /// `holder` is the older transaction it gave way to, if any: one whose
    /// coordinator died stops every younger one until it is recovered, so
    /// giving way to it too long should recover it, as waiting does.
    Recover {
        range: u32,
        holder: Option<(u32, u128)>,
    },
    /// Decided. Answer the client with `reply`, then send the resolves
    /// ([`Attempt::resolves`]). `retry` means the attempt gave way or could
    /// not reach a range: it did nothing, and the caller tries again as a
    /// new attempt while the deadline allows.
    Done {
        reply: Result<TxnOutcome>,
        retry: bool,
    },
}

#[derive(Clone, Debug, PartialEq)]
enum State {
    Asked,
    /// Prepared, with the part's outcomes, the prepare's commit timestamp
    /// (or the transaction's, if already committed), and the first expiry
    /// among the records it found.
    Prepared(Vec<WriteOutcome>, u64, u64),
    Failed(Vec<(TxnPart, Error)>),
    /// The range refused the part with an error no retry changes (a
    /// missing keyspace, say): the transaction fails with it.
    Refused(Error),
    /// Not prepared, and never will be: refused for good.
    Out,
    /// Not known to be prepared or refused: being recovered.
    Unsure,
}

/// Whether a transaction whose parts have all prepared commits: at `ts`,
/// the highest of their timestamps, every record that they found must
/// still be there, the first of which expires at `until_ms` (R-API-9). The
/// coordinator and any recovery know both from the parts, so they decide
/// alike.
fn in_time(ts: u64, until_ms: u64) -> bool {
    !crate::db::expired(Some(until_ms), ts)
}

/// Whether a prepare's error means the range ran it and refused it, so
/// that it prepared nothing and no retry would change the answer. Any
/// other error leaves the outcome unknown.
fn refuses(e: &Error) -> bool {
    matches!(
        e,
        Error::KeyspaceNotFound(_)
            | Error::IndexNotFound(_)
            | Error::InvalidArgument(_)
            | Error::LimitExceeded(_)
    )
}

/// One attempt at a cross-range transaction.
#[derive(Debug)]
pub struct Attempt {
    id: u128,
    age: u64,
    parts: Vec<Part>,
    state: Vec<State>,
    decided: Option<bool>,
}

impl Attempt {
    /// `parts` from [`split`], at least two. `id` names this attempt and is
    /// never reused; `age` is the transaction's, kept across attempts.
    pub fn new(parts: Vec<Part>, id: u128, age: u64) -> Attempt {
        assert!(
            parts.len() >= 2,
            "a cross-range transaction has two parts or more"
        );
        let state = vec![State::Asked; parts.len()];
        Attempt {
            id,
            age,
            parts,
            state,
            decided: None,
        }
    }

    pub fn anchor(&self) -> u32 {
        self.parts[0].range
    }

    /// The prepare for every part, by range.
    pub fn prepares(&self) -> Vec<(u32, CrossOp)> {
        (0..self.parts.len()).map(|i| self.prepare(i)).collect()
    }

    fn prepare(&self, i: usize) -> (u32, CrossOp) {
        let participants = if i == 0 {
            self.parts.iter().map(|p| p.range).collect()
        } else {
            Vec::new()
        };
        let op = CrossOp::Prepare {
            id: self.id,
            anchor: self.anchor(),
            age: self.age,
            part: self.parts[i].txn.clone(),
            participants,
        };
        (self.parts[i].range, op)
    }

    /// The recover to send `range`, after [`Next::Recover`]: it reports
    /// the part prepared, or refuses it for good.
    pub fn recover_for(&self, range: u32, at: u64) -> (u32, CrossOp) {
        (range, CrossOp::Recover { id: self.id, at })
    }

    /// Feed back `range`'s reply to [`Attempt::recover_for`]. An `Err`
    /// leaves the part unknown: the caller asks again.
    pub fn on_recover(&mut self, range: u32, reply: Result<CrossOutcome>) -> Next {
        let i = self.index(range);
        if self.decided.is_some() {
            return Next::Wait;
        }
        self.state[i] = match reply {
            Ok(CrossOutcome::Prepared {
                outcomes,
                ts,
                until_ms,
                ..
            }) => State::Prepared(outcomes, ts, until_ms),
            // Committed by a recovery: it found every part prepared. Its
            // timestamp is the highest of theirs.
            Ok(CrossOutcome::Decided {
                committed: true,
                outcomes,
                ts,
            }) => State::Prepared(outcomes, ts, u64::MAX),
            Ok(CrossOutcome::Decided {
                committed: false, ..
            }) => State::Out,
            _ => {
                return Next::Recover {
                    range,
                    holder: None,
                };
            }
        };
        self.next()
    }

    /// A recover for every part whose step got no answer yet, for a
    /// caller that dropped its steps in flight and finishes the attempt
    /// later: a recover settles a part whether or not its prepare landed.
    pub fn unsure(&mut self, at: u64) -> Vec<(u32, CrossOp)> {
        let mut out = Vec::new();
        for i in 0..self.parts.len() {
            if matches!(self.state[i], State::Asked | State::Unsure) {
                self.state[i] = State::Unsure;
                out.push(self.recover_for(self.parts[i].range, at));
            }
        }
        out
    }

    /// The prepare to send `range` again, after [`Next::Retry`].
    pub fn prepare_for(&self, range: u32) -> (u32, CrossOp) {
        self.prepare(self.index(range))
    }

    fn index(&self, range: u32) -> usize {
        self.parts
            .iter()
            .position(|p| p.range == range)
            .expect("a reply comes from a participant")
    }

    /// Feed back `range`'s reply to its prepare. An `Err` means its outcome
    /// is unknown (not the leader, unreachable, timed out).
    pub fn on_prepare(&mut self, range: u32, reply: Result<CrossOutcome>) -> Next {
        let i = self.index(range);
        if self.decided.is_some() {
            return Next::Wait;
        }
        self.state[i] = match reply {
            Ok(CrossOutcome::Prepared {
                outcomes,
                ts,
                until_ms,
                ..
            }) => State::Prepared(outcomes, ts, until_ms),
            Ok(CrossOutcome::Aborted(f)) => State::Failed(f),
            Ok(CrossOutcome::Locked { anchor, id, age }) => {
                if (self.age, self.id) < (age, id) {
                    return Next::Retry {
                        range,
                        holder: (anchor, id),
                    };
                }
                // Gives way. A copy of this prepare may still land later.
                self.state[i] = State::Unsure;
                return Next::Recover {
                    range,
                    holder: Some((anchor, id)),
                };
            }
            Ok(CrossOutcome::Decided {
                committed: false, ..
            }) => State::Out,
            // The range ran the prepare and refused it, preparing nothing.
            Err(e) if refuses(&e) => State::Refused(e),
            // Anything else, an error included: it may have prepared.
            _ => {
                self.state[i] = State::Unsure;
                return Next::Recover {
                    range,
                    holder: None,
                };
            }
        };
        self.next()
    }

    fn next(&mut self) -> Next {
        if self.state.iter().all(|s| matches!(s, State::Prepared(..))) {
            let (ts, until_ms) = self.prepared_at();
            if !in_time(ts, until_ms) {
                self.decided = Some(false);
                return Next::Done {
                    reply: Err(Error::Conflict),
                    retry: true,
                };
            }
            self.decided = Some(true);
            let mut out: BTreeMap<usize, WriteOutcome> = BTreeMap::new();
            for (p, s) in self.parts.iter().zip(&self.state) {
                let State::Prepared(o, ..) = s else {
                    unreachable!()
                };
                assert_eq!(o.len(), p.ops.len(), "one outcome per operation");
                out.extend(p.ops.iter().copied().zip(o.iter().cloned()));
            }
            return Next::Done {
                reply: Ok(TxnOutcome::Committed(out.into_values().collect())),
                retry: false,
            };
        }
        if self
            .state
            .iter()
            .any(|s| matches!(s, State::Asked | State::Unsure))
        {
            return Next::Wait;
        }
        // Every part answered and one did not prepare: abort. An error
        // wins, as in one range, where it ends the transaction before any
        // outcome; then failed conditions over failed operations.
        self.decided = Some(false);
        if let Some(e) = self.state.iter().find_map(|s| match s {
            State::Refused(e) => Some(e.clone()),
            _ => None,
        }) {
            return Next::Done {
                reply: Err(e),
                retry: false,
            };
        }
        let mut conds = Vec::new();
        let mut ops = Vec::new();
        for (p, s) in self.parts.iter().zip(&self.state) {
            if let State::Failed(f) = s {
                for (part, e) in f {
                    match part {
                        TxnPart::Condition(i) => {
                            conds.push((TxnPart::Condition(p.conds[*i]), e.clone()))
                        }
                        TxnPart::Op(i) => ops.push((TxnPart::Op(p.ops[*i]), e.clone())),
                    }
                }
            }
        }
        let index = |p: &TxnPart| match p {
            TxnPart::Condition(i) | TxnPart::Op(i) => *i,
        };
        conds.sort_by_key(|(p, _)| index(p));
        ops.sort_by_key(|(p, _)| index(p));
        ops.truncate(1);
        let failed = if conds.is_empty() { ops } else { conds };
        if failed.is_empty() {
            Next::Done {
                reply: Err(Error::Conflict),
                retry: true,
            }
        } else {
            Next::Done {
                reply: Ok(TxnOutcome::Aborted(failed)),
                retry: false,
            }
        }
    }

    /// Once [`Next::Done`]: the resolve for every part. An abort goes to
    /// every part, since one whose reply was lost may have prepared; a
    /// resolve where nothing was prepared only keeps a late prepare out.
    /// A commit is at the highest of the parts' prepare timestamps, so
    /// every part is written at one timestamp, above each (R-TXN-10).
    pub fn resolves(&self, at: u64) -> Vec<(u32, CrossOp)> {
        let commit = self.decided.expect("resolves follow the decision");
        let ts = self.commit_ts().unwrap_or(0);
        self.parts
            .iter()
            .map(|p| {
                let op = CrossOp::Resolve {
                    id: self.id,
                    commit,
                    at,
                    ts,
                };
                (p.range, op)
            })
            .collect()
    }
}

impl Attempt {
    /// The timestamp every part commits at, once decided to commit: the
    /// highest of the parts' prepare timestamps (R-TXN-10).
    pub fn commit_ts(&self) -> Option<u64> {
        (self.decided == Some(true)).then(|| self.prepared_at().0)
    }

    /// Once every part has prepared: the highest of their timestamps, and
    /// the first expiry among the records they found.
    fn prepared_at(&self) -> (u64, u64) {
        self.state
            .iter()
            .fold((0, u64::MAX), |(at, until), s| match s {
                State::Prepared(_, ts, u) => (at.max(*ts), until.min(*u)),
                _ => unreachable!("asked once every part has prepared"),
            })
    }
}

/// Recovery of a transaction that holds a lock: find its outcome and
/// resolve it everywhere.
#[derive(Debug)]
pub struct Recovery {
    id: u128,
    anchor: u32,
    /// Where the lock was met: resolved whatever the anchor knows.
    met: u32,
    /// The other participants once the anchor named them, with whether
    /// each has answered.
    others: Vec<(u32, bool)>,
    commit: Option<bool>,
    /// The commit timestamp: the highest prepare timestamp seen, or the
    /// one a participant already committed at.
    ts: u64,
    /// Whether `ts` is a participant's committed one.
    committed_ts: bool,
    /// The first expiry among the records the parts found.
    until_ms: u64,
}

/// What the caller does next for a [`Recovery`].
#[derive(Clone, Debug, PartialEq)]
pub enum RecoveryNext {
    /// Send these steps (recovers, or the final resolves) and feed back
    /// the recovers' replies.
    Send(Vec<(u32, CrossOp)>),
    /// Wait for more replies.
    Wait,
    /// The resolves have been handed out: done.
    Done,
}

impl Recovery {
    /// Recover transaction `id`, anchored at `anchor`, whose lock was met
    /// at range `met`.
    pub fn new(anchor: u32, id: u128, met: u32) -> Recovery {
        Recovery {
            id,
            anchor,
            met,
            others: Vec::new(),
            commit: None,
            ts: 0,
            committed_ts: false,
            until_ms: u64::MAX,
        }
    }

    /// Note a participant's timestamp: a prepare's, or the committed one.
    /// `false` if it contradicts what was seen: a transaction commits at
    /// one timestamp, the highest of every prepare's.
    #[must_use]
    fn note_ts(&mut self, ts: u64, committed: bool) -> bool {
        if self.committed_ts {
            return if committed {
                ts == self.ts
            } else {
                ts <= self.ts
            };
        }
        if committed && ts < self.ts {
            return false;
        }
        self.ts = if committed { ts } else { self.ts.max(ts) };
        self.committed_ts = committed;
        true
    }

    /// The first step: ask the anchor.
    pub fn start(&self, at: u64) -> RecoveryNext {
        RecoveryNext::Send(vec![(self.anchor, CrossOp::Recover { id: self.id, at })])
    }

    /// Feed back `range`'s reply to a recover. An `Err` leaves the outcome
    /// unknown: the recovery stops, and can be run again.
    pub fn on_recover(&mut self, range: u32, reply: Result<CrossOutcome>, at: u64) -> RecoveryNext {
        let reply = match reply {
            Ok(r) => r,
            Err(_) => return RecoveryNext::Done,
        };
        if range == self.anchor && self.others.is_empty() && self.commit.is_none() {
            match reply {
                CrossOutcome::Prepared {
                    participants,
                    ts,
                    until_ms,
                    ..
                } => {
                    if !self.note_ts(ts, false) {
                        return RecoveryNext::Done;
                    }
                    self.until_ms = until_ms;
                    self.others = participants
                        .into_iter()
                        .filter(|r| *r != self.anchor)
                        .map(|r| (r, false))
                        .collect();
                    assert!(!self.others.is_empty(), "the anchor lists the participants");
                    let id = self.id;
                    return RecoveryNext::Send(
                        self.others
                            .iter()
                            .map(|(r, _)| (*r, CrossOp::Recover { id, at }))
                            .collect(),
                    );
                }
                CrossOutcome::Decided { committed, ts, .. } => {
                    // Decided, and the anchor no longer lists the others:
                    // resolve where the lock was met. Every other lock is
                    // resolved the same way when someone meets it.
                    if committed && !self.note_ts(ts, true) {
                        return RecoveryNext::Done;
                    }
                    self.commit = Some(committed);
                    return RecoveryNext::Send(self.resolve(at, &[self.met]));
                }
                // Not an answer to a recover: give up, as on an error.
                _ => return RecoveryNext::Done,
            }
        }
        let Some(slot) = self.others.iter_mut().find(|(r, _)| *r == range) else {
            return RecoveryNext::Wait;
        };
        slot.1 = true;
        match reply {
            CrossOutcome::Prepared { ts, until_ms, .. } => {
                if !self.note_ts(ts, false) {
                    return RecoveryNext::Done;
                }
                self.until_ms = self.until_ms.min(until_ms);
            }
            CrossOutcome::Decided { committed, ts, .. } => {
                // One participant decided: that is the outcome.
                if committed && !self.note_ts(ts, true) {
                    return RecoveryNext::Done;
                }
                if self.commit.is_none() {
                    self.commit = Some(committed);
                }
            }
            // Not an answer to a recover: give up, as on an error.
            _ => return RecoveryNext::Done,
        }
        if self.others.iter().all(|(_, answered)| *answered) {
            // One already resolved, or every participant prepared.
            let in_time = in_time(self.ts, self.until_ms);
            self.commit.get_or_insert(in_time);
            let others: Vec<u32> = self.others.iter().map(|(r, _)| *r).collect();
            return RecoveryNext::Send(self.resolve(at, &others));
        }
        RecoveryNext::Wait
    }

    fn resolve(&self, at: u64, others: &[u32]) -> Vec<(u32, CrossOp)> {
        let commit = self.commit.expect("decided");
        let mut ranges = vec![self.anchor];
        for r in others {
            if !ranges.contains(r) {
                ranges.push(*r);
            }
        }
        ranges
            .into_iter()
            .map(|r| {
                let op = CrossOp::Resolve {
                    id: self.id,
                    commit,
                    at,
                    ts: if commit { self.ts } else { 0 },
                };
                (r, op)
            })
            .collect()
    }
}
