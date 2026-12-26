//! Cross-range transactions end to end, without Raft (R-TXN-6): coordinators
//! and recoveries drive three ranges through a network that reorders,
//! duplicates and loses messages, coordinators crash, and single-range
//! writes and reads run alongside. Every range must end as the reference
//! model says, with a transaction taking effect when it is decided.

mod common;

use common::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use zeta_core::coord::{self, Attempt, Next, Recovery, RecoveryNext};
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

const RANGES: u32 = 3;

/// Keyspace `a` in range 0, `b` in 1, and the missing one in 2.
fn range_of(keyspace: &str) -> u32 {
    match keyspace {
        "a" => 0,
        "b" => 1,
        _ => 2,
    }
}

struct Range {
    db: Db,
    model: Model,
    at: u64,
}

/// Who a message's reply goes to.
#[derive(Clone, Copy, Debug)]
enum To {
    Attempt(usize),
    /// An attempt's recover of one of its own parts.
    AttemptRecover(usize),
    Recovery(usize),
    Nobody,
}

struct Msg {
    range: u32,
    op: CrossOp,
    to: To,
}

struct Txn2 {
    parts: Vec<coord::Part>,
    age: u64,
    tries: u32,
}

/// An attempt's transaction, the version base each range reserved when it
/// prepared, and the decision.
type Known = (usize, BTreeMap<u32, u64>, Option<bool>);

struct World {
    rng: SimRng,
    ranges: Vec<Range>,
    net: Vec<Msg>,
    replies: Vec<(To, u32, Result<CrossOutcome>)>,
    attempts: Vec<Option<(Attempt, usize)>>,
    recoveries: Vec<Option<Recovery>>,
    txns: Vec<Txn2>,
    /// Per attempt id: its transaction, the version base each range
    /// reserved, and the decision.
    ids: BTreeMap<u128, Known>,
    next_id: u128,
    clock: u64,
    stats: BTreeMap<&'static str, u64>,
}

impl World {
    fn stat(&mut self, k: &'static str) {
        *self.stats.entry(k).or_default() += 1;
    }

    /// Apply `op` at `range`, keeping the model in step.
    fn apply(&mut self, range: u32, op: &CrossOp) -> Result<CrossOutcome> {
        let r = &mut self.ranges[range as usize];
        r.at += 1;
        let base = r.model.last_version();
        let locks = r.db.lock_count();
        let out =
            r.db.apply_batch_from_at(&[BatchOp::Cross(op.clone())], &[], Some(r.at))
                .unwrap();
        let Some(BatchResult::Cross(out)) = out.into_iter().next() else {
            panic!("a cross-range op's result")
        };
        if let (CrossOp::Prepare { id, part, .. }, Ok(CrossOutcome::Prepared { outcomes, .. })) =
            (op, &out)
        {
            let entry = self.ids.get_mut(id).expect("known attempt");
            if let std::collections::btree_map::Entry::Vacant(slot) = entry.1.entry(range) {
                // Newly prepared: it locked what it touched (perhaps
                // nothing) and reserved its versions.
                assert!(r.db.lock_count() >= locks);
                let mut m = r.model.clone();
                let want = m.apply_txn(part);
                assert!(
                    same_txn(&Ok(TxnOutcome::Committed(outcomes.clone())), &want),
                    "prepare at {range} saw what the model does: {want:?}"
                );
                r.model.reserve_versions(m.last_version() - base);
                slot.insert(base);
            }
        }
        out
    }

    /// Record decision `commit` for attempt `id`: the moment it takes
    /// effect in the model.
    fn decide(&mut self, id: u128, commit: bool) {
        let (t, bases, decided) = self.ids.get_mut(&id).expect("known attempt");
        if let Some(d) = decided {
            assert_eq!(*d, commit, "attempt {id} decided both ways");
            return;
        }
        *decided = Some(commit);
        if commit {
            let t = *t;
            let bases = bases.clone();
            for p in &self.txns[t].parts {
                let base = bases[&p.range];
                let r = &mut self.ranges[p.range as usize];
                let got = r.model.apply_txn_after(base, 0, &p.txn);
                assert!(matches!(got, Ok(TxnOutcome::Committed(_))));
            }
            self.stat("committed");
        } else {
            self.stat("aborted");
        }
    }

    fn start_attempt(&mut self, t: usize) {
        let id = self.next_id;
        self.next_id += 1;
        let txn = &mut self.txns[t];
        txn.tries += 1;
        let a = Attempt::new(txn.parts.clone(), id, txn.age);
        self.ids.insert(id, (t, BTreeMap::new(), None));
        let k = self.attempts.len();
        for (range, op) in a.prepares() {
            self.net.push(Msg {
                range,
                op,
                to: To::Attempt(k),
            });
        }
        self.attempts.push(Some((a, t)));
    }

    fn start_recovery(&mut self, anchor: u32, id: u128, met: u32) {
        let r = Recovery::new(anchor, id, met);
        let k = self.recoveries.len();
        if let RecoveryNext::Send(msgs) = r.start(self.clock) {
            for (range, op) in msgs {
                self.net.push(Msg {
                    range,
                    op,
                    to: To::Recovery(k),
                });
            }
        }
        self.recoveries.push(Some(r));
        self.stat("recoveries");
    }

    /// Deliver one message: lost, duplicated, or applied and answered.
    fn deliver(&mut self) {
        let i = self.rng.below(self.net.len());
        let m = self.net.swap_remove(i);
        if self.rng.chance(1, 30) {
            // Lost on the way there.
            self.replies
                .push((m.to, m.range, Err(Error::Unavailable("lost".into()))));
            return;
        }
        let out = self.apply(m.range, &m.op);
        if self.rng.chance(1, 30) {
            // Duplicated: applied again later.
            self.net.push(Msg {
                range: m.range,
                op: m.op.clone(),
                to: To::Nobody,
            });
        }
        let out = if self.rng.chance(1, 30) {
            Err(Error::Unavailable("reply lost".into()))
        } else {
            out
        };
        self.replies.push((m.to, m.range, out));
    }

    fn handle_reply(&mut self) {
        let i = self.rng.below(self.replies.len());
        let (to, range, out) = self.replies.swap_remove(i);
        match to {
            To::Nobody => {}
            To::Attempt(k) | To::AttemptRecover(k) => {
                let Some((a, t)) = self.attempts[k].as_mut() else {
                    return; // crashed
                };
                let t = *t;
                let next = if matches!(to, To::AttemptRecover(_)) {
                    a.on_recover(range, out)
                } else {
                    a.on_prepare(range, out)
                };
                match next {
                    Next::Recover { range, .. } => {
                        let (range, op) = a.recover_for(range, self.clock);
                        *self.stats.entry("unsure").or_default() += 1;
                        self.net.push(Msg {
                            range,
                            op,
                            to: To::AttemptRecover(k),
                        });
                    }
                    Next::Wait => {}
                    Next::Retry { range, .. } => {
                        let (range, op) = a.prepare_for(range);
                        *self.stats.entry("waits").or_default() += 1;
                        self.net.push(Msg {
                            range,
                            op,
                            to: To::Attempt(k),
                        });
                    }
                    Next::Done { reply, retry } => {
                        let resolves = a.resolves(self.clock);
                        let id = match &resolves[0].1 {
                            CrossOp::Resolve { id, .. } => *id,
                            _ => unreachable!(),
                        };
                        let commit = matches!(reply, Ok(TxnOutcome::Committed(_)));
                        self.decide(id, commit);
                        for (range, op) in resolves {
                            self.net.push(Msg {
                                range,
                                op,
                                to: To::Nobody,
                            });
                        }
                        self.attempts[k] = None;
                        if retry && self.txns[t].tries < 10 {
                            self.stat("retries");
                            self.start_attempt(t);
                        }
                    }
                }
            }
            To::Recovery(k) => {
                let Some(r) = self.recoveries[k].as_mut() else {
                    return;
                };
                match r.on_recover(range, out, self.clock) {
                    RecoveryNext::Wait => {}
                    RecoveryNext::Done => self.recoveries[k] = None,
                    RecoveryNext::Send(msgs) => {
                        let resolve = msgs.iter().find_map(|(_, op)| match op {
                            CrossOp::Resolve { id, commit, .. } => Some((*id, *commit)),
                            _ => None,
                        });
                        let to = if let Some((id, commit)) = resolve {
                            self.decide(id, commit);
                            self.recoveries[k] = None;
                            To::Nobody
                        } else {
                            To::Recovery(k)
                        };
                        for (range, op) in msgs {
                            self.net.push(Msg { range, op, to });
                        }
                    }
                }
            }
        }
    }

    /// A single-range write, transaction or read; a lock met may start a
    /// recovery of its holder.
    fn single(&mut self) {
        let t = txn(&mut self.rng);
        let range = match t.ops.first() {
            Some(op) => range_of(coord::op_keyspace(op)),
            None => self.rng.below(RANGES as usize) as u32,
        };
        let r = &mut self.ranges[range as usize];
        r.at += 1;
        let locked = match self.rng.below(3) {
            0 => {
                // Only the parts in this range.
                let parts = coord::split(&t, range_of);
                let Some(p) = parts.into_iter().find(|p| p.range == range) else {
                    return;
                };
                match r.db.write_txn_at(&p.txn, Some(r.at)).unwrap() {
                    Err(Error::Locked(l)) => Some((l.holder.anchor, l.holder.id)),
                    got => {
                        assert!(same_txn(&got, &r.model.apply_txn(&p.txn)));
                        None
                    }
                }
            }
            1 => {
                let op = write_op(&mut self.rng);
                let range = range_of(coord::op_keyspace(&op));
                let r = &mut self.ranges[range as usize];
                r.at += 1;
                let got =
                    r.db.write_batch_at(std::slice::from_ref(&op), Some(r.at))
                        .unwrap();
                match &got[0] {
                    Err(Error::Locked(l)) => Some((l.holder.anchor, l.holder.id)),
                    got => {
                        assert!(same(got, &r.model.apply(&op)));
                        None
                    }
                }
            }
            _ => {
                let (ks, pk) = (keyspace(&mut self.rng), pk(&mut self.rng));
                let r = &self.ranges[range_of(&ks) as usize];
                match r.db.get(&ks, &pk) {
                    Err(Error::Locked(l)) => Some((l.holder.anchor, l.holder.id)),
                    got => {
                        assert!(same(&got, &r.model.get(&ks, &pk)), "read {ks} {pk:?}");
                        None
                    }
                }
            }
        };
        if let Some((anchor, id)) = locked {
            self.stat("locked");
            if self.rng.chance(1, 3) {
                self.start_recovery(anchor, id, range);
            }
        }
    }
}

// spec: R-TXN-6, R-TXN-2, R-TXN-8
#[test]
fn coordinated_transactions_survive_a_faulty_network() {
    let mut total: BTreeMap<&'static str, u64> = BTreeMap::new();
    // Seed 51 found an attempt aborted while a recovery committed it.
    for seed in seeds(100) {
        let mut w = World {
            rng: SimRng::new(seed),
            ranges: (0..RANGES)
                .map(|_| {
                    let db =
                        Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
                    let mut model = Model::new();
                    setup(&db, &mut model);
                    Range { db, model, at: 0 }
                })
                .collect(),
            net: Vec::new(),
            replies: Vec::new(),
            attempts: Vec::new(),
            recoveries: Vec::new(),
            txns: Vec::new(),
            ids: BTreeMap::new(),
            next_id: 1,
            clock: 0,
            stats: BTreeMap::new(),
        };
        for step in 0..1500 {
            w.clock = step;
            match w.rng.below(20) {
                0..=1 => {
                    let t = if w.rng.chance(1, 2) {
                        txn(&mut w.rng)
                    } else {
                        two_puts(&mut w.rng)
                    };
                    let parts = coord::split(&t, range_of);
                    if parts.len() >= 2 {
                        w.txns.push(Txn2 {
                            parts,
                            age: step,
                            tries: 0,
                        });
                        let t = w.txns.len() - 1;
                        w.start_attempt(t);
                    }
                }
                2..=8 if !w.net.is_empty() => w.deliver(),
                9..=14 if !w.replies.is_empty() => w.handle_reply(),
                15 => {
                    // A coordinator crashes.
                    let live: Vec<usize> = (0..w.attempts.len())
                        .filter(|k| w.attempts[*k].is_some())
                        .collect();
                    if !live.is_empty() && w.rng.chance(1, 4) {
                        let k = live[w.rng.below(live.len())];
                        w.attempts[k] = None;
                        w.stat("crashes");
                    }
                }
                _ => w.single(),
            }
        }
        // Quiesce: no new work, coordinators finish, then every attempt
        // still holding locks is recovered.
        for _ in 0..100_000 {
            if !w.net.is_empty() {
                w.deliver();
            } else if !w.replies.is_empty() {
                w.handle_reply();
            } else {
                break;
            }
        }
        let held: BTreeSet<(u128, u32)> = w
            .ids
            .iter()
            .filter(|(_, (_, bases, _))| !bases.is_empty())
            .map(|(id, (t, _, _))| (*id, w.txns[*t].parts[0].range))
            .collect();
        for (id, anchor) in held {
            for met in 0..RANGES {
                w.start_recovery(anchor, id, met);
                loop {
                    if !w.net.is_empty() {
                        let m = w.net.swap_remove(0);
                        let out = w.apply(m.range, &m.op);
                        w.replies.push((m.to, m.range, out));
                    } else if !w.replies.is_empty() {
                        let (to, range, out) = w.replies.swap_remove(0);
                        w.replies.push((to, range, out));
                        w.handle_reply();
                    } else {
                        break;
                    }
                }
            }
        }
        for (i, r) in w.ranges.iter().enumerate() {
            assert_eq!(
                r.db.lock_count(),
                0,
                "seed {seed}: range {i} holds no locks"
            );
            assert_same_state(&r.db, &r.model, &format!("seed {seed}, range {i}"));
        }
        for (k, v) in w.stats {
            *total.entry(k).or_default() += v;
        }
    }
    eprintln!("{total:?}");
    // A count over every seed: one seed (`ZETA_SEED`) commits about 20.
    if std::env::var("ZETA_SEED").is_err() {
        assert!(
            total.get("committed").copied().unwrap_or(0) > 100,
            "{total:?}"
        );
    }
}

/// Two unconditional puts in keyspaces that are likely in two ranges.
fn two_puts(rng: &mut SimRng) -> Txn {
    let ops = (0..2)
        .map(|_| WriteOp::Put {
            keyspace: keyspace(rng),
            pk: pk(rng),
            value: value(rng),
            keys: None,
            cond: None,
            ttl_ms: None,
        })
        .collect();
    Txn {
        conditions: Vec::new(),
        ops,
    }
}

/// A part refused with an error no retry changes (here, a keyspace that
/// does not exist) fails the transaction with that error at once, rather
/// than being recovered and retried until the deadline as `Conflict`. An
/// error that leaves the outcome unknown is still recovered.
// spec: R-TXN-6, R-API-5
#[test]
fn a_refused_part_fails_the_transaction_with_its_error() {
    let txn = Txn {
        conditions: Vec::new(),
        ops: ["a", "nowhere"]
            .iter()
            .map(|ks| WriteOp::Put {
                keyspace: ks.to_string(),
                pk: tuple![1u64],
                value: b"v".to_vec(),
                keys: None,
                cond: None,
                ttl_ms: None,
            })
            .collect(),
    };
    let prepared = || {
        Ok(CrossOutcome::Prepared {
            outcomes: vec![WriteOutcome::Written { version: 1 }],
            participants: Vec::new(),
            ts: 1,
            until_ms: u64::MAX,
        })
    };

    let mut a = Attempt::new(coord::split(&txn, range_of), 1, 1);
    assert!(matches!(a.on_prepare(0, prepared()), Next::Wait));
    let missing = Error::KeyspaceNotFound("nowhere".into());
    match a.on_prepare(2, Err(missing.clone())) {
        Next::Done { reply, retry } => {
            assert_eq!(reply, Err(missing));
            assert!(!retry);
        }
        other => panic!("expected the error, got {other:?}"),
    }
    // The abort still goes to both parts, to keep a late prepare out.
    assert_eq!(a.resolves(2).len(), 2);

    let mut a = Attempt::new(coord::split(&txn, range_of), 2, 1);
    a.on_prepare(0, prepared());
    assert!(matches!(
        a.on_prepare(2, Err(Error::Unavailable("lost".into()))),
        Next::Recover { range: 2, .. }
    ));
}

/// A transaction whose parts all prepared commits only if every record
/// they found is still there at its commit timestamp, the highest of
/// theirs. The coordinator and a recovery decide it alike.
// spec: R-API-9, R-TXN-6, R-TXN-10
#[test]
fn a_part_that_found_an_expired_record_aborts_the_transaction() {
    let ts = |ms| hlc::from_millis(ms) + 3;
    let put = |keyspace: &str| WriteOp::Put {
        keyspace: keyspace.into(),
        pk: tuple![1u64],
        value: vec![],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let txn = Txn {
        conditions: Vec::new(),
        ops: vec![put("a"), put("nowhere")],
    };
    // The first part prepares at 100 ms, the second at 200.
    for (first, second, commits) in [
        (u64::MAX, u64::MAX, true),
        (201, u64::MAX, true),
        (200, u64::MAX, false),
        (150, 300, false),
        (u64::MAX, 201, true),
    ] {
        let prepared = |ms, until_ms| CrossOutcome::Prepared {
            outcomes: vec![WriteOutcome::Written { version: 1 }],
            participants: vec![0, 2],
            ts: ts(ms),
            until_ms,
        };
        let ctx = format!("{first} {second}");
        let mut a = Attempt::new(coord::split(&txn, range_of), 1, 1);
        a.on_prepare(0, Ok(prepared(100, first)));
        match a.on_prepare(2, Ok(prepared(200, second))) {
            Next::Done { reply, retry } => {
                assert_eq!(reply.is_ok(), commits, "{ctx}: {reply:?}");
                assert_eq!(retry, !commits, "{ctx}: retried, it finds the record gone");
            }
            other => panic!("{ctx}: decided once both prepared, got {other:?}"),
        }
        assert_eq!(a.commit_ts(), commits.then_some(ts(200)), "{ctx}");

        let mut r = Recovery::new(0, 1, 0);
        assert!(matches!(r.start(0), RecoveryNext::Send(_)));
        assert!(matches!(
            r.on_recover(0, Ok(prepared(100, first)), 0),
            RecoveryNext::Send(_)
        ));
        let RecoveryNext::Send(msgs) = r.on_recover(2, Ok(prepared(200, second)), 0) else {
            panic!("{ctx}: the recovery decides");
        };
        assert!(!msgs.is_empty());
        for (_, m) in msgs {
            let CrossOp::Resolve { commit, .. } = m else {
                panic!("{ctx}: a resolve, got {m:?}");
            };
            assert_eq!(commit, commits, "{ctx}");
        }
    }
}
