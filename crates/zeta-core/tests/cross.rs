//! Cross-range transactions at the ranges (R-TXN-6): prepare, resolve and
//! recover interleaved at random with single-range writes and reads, on two
//! ranges, against the reference model.

mod common;

use common::*;
use std::sync::Arc;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

struct Range {
    db: Db,
    model: Model,
    at: u64,
}

impl Range {
    fn new() -> Range {
        let vfs = SimVfs::new();
        let db = Db::open(Arc::new(vfs), "state", DbOptions::default()).unwrap();
        let mut model = Model::new();
        setup(&db, &mut model);
        Range { db, model, at: 0 }
    }

    fn cross(&mut self, op: CrossOp) -> Result<CrossOutcome> {
        self.at += 1;
        let r = self
            .db
            .apply_batch_from_at(&[BatchOp::Cross(op)], &[], Some(self.at))
            .unwrap();
        match r.into_iter().next() {
            Some(BatchResult::Cross(r)) => r,
            other => panic!("a cross-range op gave {other:?}"),
        }
    }
}

/// A part that usually commits: unconditional puts, now and then any
/// transaction.
fn part(rng: &mut SimRng) -> Txn {
    if rng.chance(1, 4) {
        return txn(rng);
    }
    let ops = (0..rng.range(1, 4))
        .map(|_| WriteOp::Put {
            keyspace: keyspace(rng),
            pk: pk(rng),
            value: value(rng),
            keys: None,
            cond: None,
        })
        .collect();
    Txn {
        conditions: Vec::new(),
        ops,
    }
}

/// One cross-range transaction in flight.
struct Flight {
    id: u128,
    parts: [Txn; 2],
    /// Per range: the reserved version base once prepared.
    prepared: [Option<u64>; 2],
    /// Decided, and which ranges still to resolve.
    decided: Option<bool>,
    resolved: [bool; 2],
}

fn prepare(r: &mut Range, f: &mut Flight, i: usize) -> Option<bool> {
    let base = r.model.last_version();
    let op = CrossOp::Prepare {
        id: f.id,
        anchor: 0,
        age: f.id as u64,
        part: f.parts[i].clone(),
        participants: if i == 0 { vec![0, 1] } else { Vec::new() },
    };
    match r.cross(op) {
        Ok(CrossOutcome::Prepared { outcomes, .. }) => {
            let mut m = r.model.clone();
            let want = m.apply_txn(&f.parts[i]);
            assert!(
                same_txn(&Ok(TxnOutcome::Committed(outcomes)), &want),
                "prepare saw what the model does: {want:?}"
            );
            r.model.reserve_versions(m.last_version() - base);
            f.prepared[i] = Some(base);
            None
        }
        Ok(CrossOutcome::Aborted(failed)) => {
            let want = r.model.clone().apply_txn(&f.parts[i]);
            assert!(same_txn(&Ok(TxnOutcome::Aborted(failed)), &want));
            Some(false)
        }
        Ok(CrossOutcome::Locked { id, .. }) => {
            assert_ne!(id, f.id, "a transaction never waits for itself");
            Some(false)
        }
        Ok(CrossOutcome::Decided { committed, .. }) => {
            assert!(!committed, "only a recovery decides before every prepare");
            Some(false)
        }
        Ok(CrossOutcome::Done) => panic!("prepare is never just done"),
        Err(e) => {
            // An invalid part fails as the model says.
            assert!(same_txn(&Err(e), &r.model.clone().apply_txn(&f.parts[i])));
            Some(false)
        }
    }
}

/// Decide: the moment the client hears the outcome. A commit takes effect
/// now, at both ranges, though they apply it only when resolved: until
/// then, the locks keep anyone from seeing the state before it.
fn decide(ranges: &mut [Range; 2], f: &mut Flight, commit: bool) {
    assert!(f.decided.is_none());
    f.decided = Some(commit);
    if commit {
        for (i, r) in ranges.iter_mut().enumerate() {
            let base = f.prepared[i].expect("committed parts prepared");
            let want = r.model.apply_txn_after(base, &f.parts[i]);
            assert!(matches!(want, Ok(TxnOutcome::Committed(_))));
        }
    }
}

fn resolve(r: &mut Range, f: &mut Flight, i: usize) {
    let commit = f.decided.expect("decided before resolving");
    let op = CrossOp::Resolve {
        id: f.id,
        commit,
        at: 0,
    };
    assert_eq!(r.cross(op), Ok(CrossOutcome::Done));
    f.resolved[i] = true;
}

/// A recovery: ask the anchor, then the other participant, and decide.
fn recover(ranges: &mut [Range; 2], f: &mut Flight) {
    let mut prepared = true;
    for r in ranges.iter_mut() {
        match r.cross(CrossOp::Recover { id: f.id, at: 0 }).unwrap() {
            CrossOutcome::Prepared { .. } => {}
            CrossOutcome::Decided { committed, .. } => {
                prepared = false;
                if let Some(d) = f.decided {
                    assert_eq!(d, committed, "a range knows the decision");
                } else {
                    assert!(!committed);
                }
            }
            other => panic!("recover gave {other:?}"),
        }
    }
    if f.decided.is_none() {
        decide(ranges, f, prepared);
    }
}

// spec: R-TXN-6, R-TXN-2
#[test]
fn cross_range_transactions_match_the_model() {
    for seed in seeds(40) {
        let mut rng = SimRng::new(seed);
        let mut ranges = [Range::new(), Range::new()];
        let mut flights: Vec<Flight> = Vec::new();
        let mut next_id = 1u128;
        for _ in 0..400 {
            match rng.below(10) {
                0..=2 if flights.len() < 4 => {
                    flights.push(Flight {
                        id: next_id,
                        parts: [part(&mut rng), part(&mut rng)],
                        prepared: [None, None],
                        decided: None,
                        resolved: [false, false],
                    });
                    next_id += 1;
                }
                3..=5 if !flights.is_empty() => {
                    let k = rng.below(flights.len());
                    let f = &mut flights[k];
                    if f.decided.is_none() {
                        let i = if f.prepared[0].is_none() { 0 } else { 1 };
                        if let Some(d) = prepare(&mut ranges[i], f, i) {
                            decide(&mut ranges, f, d);
                        } else if f.prepared.iter().all(Option::is_some) {
                            decide(&mut ranges, f, true);
                        }
                    } else {
                        let i = if f.resolved[0] { 1 } else { 0 };
                        resolve(&mut ranges[i], f, i);
                        if f.resolved.iter().all(|r| *r) {
                            flights.remove(k);
                        }
                    }
                }
                6 if !flights.is_empty() => {
                    let k = rng.below(flights.len());
                    recover(&mut ranges, &mut flights[k]);
                }
                _ => {
                    let r = &mut ranges[rng.below(2)];
                    r.at += 1;
                    if rng.chance(1, 3) {
                        let t = txn(&mut rng);
                        match r.db.write_txn_at(&t, Some(r.at)).unwrap() {
                            Err(Error::Locked { .. }) => {}
                            got => assert!(same_txn(&got, &r.model.apply_txn(&t))),
                        }
                    } else if rng.chance(1, 2) {
                        let op = write_op(&mut rng);
                        let got =
                            r.db.write_batch_at(std::slice::from_ref(&op), Some(r.at))
                                .unwrap();
                        match &got[0] {
                            Err(Error::Locked { .. }) => {}
                            got => assert!(same(got, &r.model.apply(&op))),
                        }
                    } else {
                        let (ks, pk) = (keyspace(&mut rng), pk(&mut rng));
                        match r.db.get(&ks, &pk) {
                            Err(Error::Locked { .. }) => {}
                            got => assert!(same(&got, &r.model.get(&ks, &pk))),
                        }
                    }
                }
            }
        }
        // Finish what is in flight: undecided ones by recovery.
        for mut f in flights {
            if f.decided.is_none() {
                recover(&mut ranges, &mut f);
            }
            for i in 0..2 {
                if !f.resolved[i] {
                    resolve(&mut ranges[i], &mut f, i);
                }
            }
        }
        for (i, r) in ranges.iter().enumerate() {
            assert_eq!(
                r.db.lock_count(),
                0,
                "seed {seed}: range {i} holds no locks"
            );
            assert_same_state(&r.db, &r.model, &format!("seed {seed}, range {i}"));
        }
    }
}

/// A part refused for a failed condition stays refused: a late copy of its
/// prepare, arriving once the condition holds, must not lock anything, as
/// the coordinator has already aborted the transaction on that refusal.
// spec: R-TXN-6
#[test]
fn a_refused_part_stays_refused() {
    let mut r = Range::new();
    let pk = zeta_core::tuple![7u64];
    let put = |pk: &Tuple| WriteOp::Put {
        keyspace: "b".into(),
        pk: pk.clone(),
        value: vec![1],
        keys: None,
        cond: None,
    };
    let part = Txn {
        conditions: vec![TxnCondition {
            keyspace: "b".into(),
            target: Target::Pk(pk.clone()),
            cond: Condition::Exists,
        }],
        ops: vec![put(&pk)],
    };
    let prepare = CrossOp::Prepare {
        id: 9,
        anchor: 1,
        age: 1,
        part,
        participants: Vec::new(),
    };
    assert!(matches!(
        r.cross(prepare.clone()),
        Ok(CrossOutcome::Aborted(_))
    ));
    let created = r.db.write_txn(&Txn {
        conditions: Vec::new(),
        ops: vec![put(&pk)],
    });
    assert!(matches!(created, Ok(TxnOutcome::Committed(_))));
    assert!(matches!(
        r.cross(prepare),
        Ok(CrossOutcome::Decided {
            committed: false,
            ..
        })
    ));
    assert_eq!(r.db.lock_count(), 0, "the late prepare locked nothing");
}
