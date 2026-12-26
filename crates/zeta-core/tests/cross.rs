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
    /// How fast this range's leader's clock runs, in timestamps per log
    /// entry: ranges' commit timestamps drift apart (R-TXN-10).
    pace: u64,
}

/// A pace of ten milliseconds per log entry.
const TEN_MS: u64 = 10 << hlc::LOGICAL_BITS;

impl Range {
    fn new(pace: u64) -> Range {
        let vfs = SimVfs::new();
        let db = Db::open(Arc::new(vfs), "state", DbOptions::default()).unwrap();
        let mut model = Model::new();
        setup(&db, &mut model);
        Range {
            db,
            model,
            at: 0,
            pace,
        }
    }

    /// Apply `op` as the next log entry. The model expires what is due,
    /// but for the records locked when the entry starts (R-API-9).
    fn entry(&mut self, op: BatchOp) -> BatchResult {
        self.at += 1;
        let stamp = self.at * self.pace;
        let mut ts = stamp.max(self.db.commit_ts() + 1);
        if let BatchOp::Cross(CrossOp::Resolve {
            commit: true,
            ts: t,
            ..
        }) = &op
        {
            ts = ts.max(*t);
        }
        let db = &self.db;
        let locked = |ks: &str, pk: &Tuple| matches!(db.get(ks, pk), Err(Error::Locked { .. }));
        self.model.begin_entry_except(ts, locked);
        db.stamp_next(stamp);
        let r = db.apply_batch_from_at(&[op], &[], Some(self.at)).unwrap();
        assert_eq!(db.commit_ts(), ts);
        // What a resolve released has expired too, if its time has come.
        self.model.begin_entry_except(ts, locked);
        r.into_iter().next().expect("one op's result")
    }

    fn cross(&mut self, op: CrossOp) -> Result<CrossOutcome> {
        match self.entry(BatchOp::Cross(op)) {
            BatchResult::Cross(r) => r,
            other => panic!("a cross-range op gave {other:?}"),
        }
    }
}

/// A part that usually commits: unconditional puts, now and then any
/// transaction.
fn part(rng: &mut SimRng, exp: &mut Expiring) -> Txn {
    if rng.chance(1, 4) {
        return exp.txn(txn(rng));
    }
    let ops = (0..rng.range(1, 4))
        .map(|_| WriteOp::Put {
            keyspace: keyspace(rng),
            pk: pk(rng),
            value: value(rng),
            keys: None,
            cond: None,
            ttl_ms: None,
        })
        .collect();
    exp.txn(Txn {
        conditions: Vec::new(),
        ops,
    })
}

/// One cross-range transaction in flight.
struct Flight {
    id: u128,
    parts: [Txn; 2],
    /// Per range: the reserved version base once prepared, and the
    /// prepare's commit timestamp.
    prepared: [Option<u64>; 2],
    ts: [u64; 2],
    /// The first expiry among the records its parts found (R-API-9).
    until_ms: u64,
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
        Ok(CrossOutcome::Prepared {
            outcomes,
            ts,
            until_ms,
            ..
        }) => {
            f.ts[i] = ts;
            f.until_ms = f.until_ms.min(until_ms);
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

/// Whether everything a prepared transaction found is still there at its
/// commit timestamp (R-API-9).
fn in_time(f: &Flight) -> bool {
    hlc::millis(f.ts[0].max(f.ts[1])) < f.until_ms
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
            let want = r.model.apply_txn_after(base, f.ts[i], &f.parts[i]);
            assert!(matches!(want, Ok(TxnOutcome::Committed(_))));
        }
    }
}

fn resolve(r: &mut Range, f: &mut Flight, i: usize) {
    let commit = f.decided.expect("decided before resolving");
    // Every part at the highest prepare timestamp (R-TXN-10).
    let ts = if commit { f.ts[0].max(f.ts[1]) } else { 0 };
    let op = CrossOp::Resolve {
        id: f.id,
        commit,
        at: 0,
        ts,
    };
    assert_eq!(r.cross(op), Ok(CrossOutcome::Done));
    assert!(
        r.db.commit_ts() >= ts,
        "the range commits at or above the part"
    );
    f.resolved[i] = true;
    // The range remembers the outcome and its timestamp.
    let again = r.cross(CrossOp::Recover { id: f.id, at: 0 }).unwrap();
    let CrossOutcome::Decided {
        committed, ts: t, ..
    } = again
    else {
        panic!("a resolved transaction recovers as decided: {again:?}");
    };
    assert_eq!((committed, t), (commit, ts));
}

/// A recovery: ask the anchor, then the other participant, and decide.
fn recover(ranges: &mut [Range; 2], f: &mut Flight) {
    let mut prepared = true;
    for (i, r) in ranges.iter_mut().enumerate() {
        match r.cross(CrossOp::Recover { id: f.id, at: 0 }).unwrap() {
            CrossOutcome::Prepared { ts, until_ms, .. } => {
                assert_eq!(ts, f.ts[i], "an intent keeps its prepare timestamp");
                assert!(until_ms >= f.until_ms, "and what it found");
            }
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
        let commit = prepared && in_time(f);
        decide(ranges, f, commit);
    }
}

// spec: R-TXN-6, R-TXN-2, R-API-9
#[test]
fn cross_range_transactions_match_the_model() {
    let mut late = 0;
    for seed in seeds(40) {
        let mut rng = SimRng::new(seed);
        let mut exp = Expiring::new(seed);
        // The second range's clock runs ahead of the first's.
        let mut ranges = [
            Range::new(TEN_MS),
            Range::new((1 + rng.range(1, 4)) * TEN_MS),
        ];
        let mut flights: Vec<Flight> = Vec::new();
        let mut next_id = 1u128;
        for _ in 0..400 {
            match rng.below(10) {
                0..=2 if flights.len() < 4 => {
                    flights.push(Flight {
                        id: next_id,
                        parts: [part(&mut rng, &mut exp), part(&mut rng, &mut exp)],
                        prepared: [None, None],
                        ts: [0, 0],
                        until_ms: u64::MAX,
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
                            let commit = in_time(f);
                            late += u32::from(!commit);
                            decide(&mut ranges, f, commit);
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
                    if rng.chance(1, 3) {
                        let mut t = exp.txn(txn(&mut rng));
                        if rng.chance(1, 5) {
                            t.conditions.clear();
                            t.ops = burst().collect();
                        }
                        match r.entry(BatchOp::Txn(t.clone())) {
                            BatchResult::Txn(Err(Error::Locked { .. })) => {}
                            BatchResult::Txn(got) => {
                                assert!(same_txn(&got, &r.model.apply_txn(&t)))
                            }
                            other => panic!("a transaction gave {other:?}"),
                        }
                    } else if rng.chance(1, 2) {
                        let op = exp.op(write_op(&mut rng));
                        match r.entry(BatchOp::Write(op.clone())) {
                            BatchResult::Write(Err(Error::Locked { .. })) => {}
                            BatchResult::Write(got) => {
                                assert!(same(&got, &r.model.apply(&op)))
                            }
                            other => panic!("a write gave {other:?}"),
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
    assert!(
        late > 0,
        "some transactions found what expired by their commit"
    );
}

/// A part refused for a failed condition stays refused: a late copy of its
/// prepare, arriving once the condition holds, must not lock anything, as
/// the coordinator has already aborted the transaction on that refusal.
// spec: R-TXN-6
#[test]
fn a_refused_part_stays_refused() {
    let mut r = Range::new(1);
    let pk = zeta_core::tuple![7u64];
    let put = |pk: &Tuple| WriteOp::Put {
        keyspace: "b".into(),
        pk: pk.clone(),
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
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

/// A replica that installs a snapshot taken between a transaction's
/// prepare and its resolve, then applies the resolve: the part, written at
/// the transaction's timestamp, stays in place through flushes and
/// compactions, though the replica had committed above that timestamp
/// before the snapshot. Each snapshot key keeps its own commit timestamp.
// spec: R-TXN-10, R-STOR-4 (regression: a snapshot written at one stamp
// hid the part once compacted)
#[test]
fn a_part_resolved_after_a_snapshot_survives_compaction() {
    let open = || {
        let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
        setup(&db, &mut Model::new());
        db
    };
    let (leader, follower) = (open(), open());
    let put = |pk: u64, v: u8| WriteOp::Put {
        keyspace: "b".into(),
        pk: zeta_core::tuple![pk],
        value: vec![v],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let apply = |db: &Db, index: u64, stamp: u64, op: BatchOp| {
        db.stamp_next(stamp);
        db.apply_batch_from_at(&[op], &[], Some(index)).unwrap()
    };
    let base = leader.applied_index();
    assert_eq!(base, follower.applied_index());
    let prepare = BatchOp::Cross(CrossOp::Prepare {
        id: 5,
        anchor: 1,
        age: 1,
        part: Txn {
            conditions: Vec::new(),
            ops: vec![put(1, 9)],
        },
        participants: Vec::new(),
    });
    // The key the part writes holds a value from before it.
    for db in [&leader, &follower] {
        apply(db, base + 1, 50, BatchOp::Write(put(1, 7)));
        apply(db, base + 2, 100, prepare.clone());
        apply(db, base + 3, 150, BatchOp::Write(put(2, 1)));
    }
    apply(&leader, base + 4, 160, BatchOp::Write(put(3, 1)));
    let (index, data) = leader.export_snapshot().unwrap();
    assert_eq!(index, base + 4);
    follower.import_snapshot(&data, index, 1).unwrap();
    // The other part prepared at 101: the transaction commits at 101,
    // below the follower's last commit before the snapshot.
    let resolve = BatchOp::Cross(CrossOp::Resolve {
        id: 5,
        commit: true,
        at: 0,
        ts: 101,
    });
    apply(&follower, base + 5, 170, resolve);
    // Enough flushes for level 0 to be merged into the snapshot's runs.
    for i in 0..8 {
        apply(
            &follower,
            base + 6 + i,
            200 + i,
            BatchOp::Write(put(10 + i, 1)),
        );
        follower.checkpoint().unwrap();
        while follower.background_work().unwrap() {}
    }
    let got = follower.get("b", &zeta_core::tuple![1u64]).unwrap();
    assert_eq!(got.map(|r| r.value), Some(vec![9]), "the part is in place");
}

/// A part whose condition reads a key another transaction holds gives way
/// to it instead of refusing for good: the holder may already be decided,
/// and its resolve change what the condition sees.
// spec: R-TXN-6 (regression: seed 82 at 30x refused on a stale read)
#[test]
fn a_part_reading_a_locked_key_gives_way() {
    let mut r = Range::new(1);
    let pk = zeta_core::tuple![7u64];
    let put = |pk: &Tuple| WriteOp::Put {
        keyspace: "b".into(),
        pk: pk.clone(),
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    // An older transaction creates the record: prepared, not resolved.
    let creates = CrossOp::Prepare {
        id: 1,
        anchor: 2,
        age: 1,
        part: Txn {
            conditions: Vec::new(),
            ops: vec![put(&pk)],
        },
        participants: Vec::new(),
    };
    assert!(matches!(
        r.cross(creates.clone()),
        Ok(CrossOutcome::Prepared { .. })
    ));
    // A younger one needs the record to exist.
    let needs = CrossOp::Prepare {
        id: 2,
        anchor: 2,
        age: 2,
        part: Txn {
            conditions: vec![TxnCondition {
                keyspace: "b".into(),
                target: Target::Pk(pk.clone()),
                cond: Condition::Exists,
            }],
            ops: vec![put(&zeta_core::tuple![8u64])],
        },
        participants: Vec::new(),
    };
    // Known without the log, for the record a condition names and for one
    // written, but not to the holder itself.
    let blocked = |db: &Db, op: &CrossOp| {
        let met = db.blocked(op, |l| Some(l.holder)).unwrap();
        met.map(|(l, _)| l.holder.id)
    };
    assert_eq!(blocked(&r.db, &needs), Some(1));
    let mut again = creates.clone();
    assert_eq!(blocked(&r.db, &again), None);
    if let CrossOp::Prepare { id, .. } = &mut again {
        *id = 3;
    }
    assert_eq!(blocked(&r.db, &again), Some(1));
    assert!(
        matches!(
            r.cross(needs.clone()),
            Ok(CrossOutcome::Locked { id: 1, .. })
        ),
        "the younger part waits for the holder"
    );
    let ts = match r.cross(CrossOp::Recover { id: 1, at: 0 }) {
        Ok(CrossOutcome::Prepared { ts, .. }) => ts,
        other => panic!("the holder is prepared: {other:?}"),
    };
    let resolve = CrossOp::Resolve {
        id: 1,
        commit: true,
        at: 0,
        ts,
    };
    assert_eq!(r.cross(resolve), Ok(CrossOutcome::Done));
    assert_eq!(blocked(&r.db, &needs), None);
    assert!(
        matches!(r.cross(needs), Ok(CrossOutcome::Prepared { .. })),
        "once the holder commits, the condition holds"
    );
}

/// An unresolved part holds a range's resolved timestamp just below its
/// prepare's: its resolve may still commit there. Reads above wait.
// spec: R-TXN-10, R-CONS-4
#[test]
fn an_unresolved_part_holds_back_the_resolved_timestamp() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    setup(&db, &mut Model::new());
    let put = |pk: u64| WriteOp::Put {
        keyspace: "b".into(),
        pk: zeta_core::tuple![pk],
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let apply = |index: u64, stamp: u64, op: BatchOp| {
        db.stamp_next(stamp);
        db.apply_batch_from_at(&[op], &[], Some(index)).unwrap()
    };
    let base = db.applied_index();
    apply(base + 1, 100, BatchOp::Write(put(1)));
    assert_eq!(db.resolved_ts().unwrap(), 100);
    let prepare = BatchOp::Cross(CrossOp::Prepare {
        id: 5,
        anchor: 1,
        age: 1,
        part: Txn {
            conditions: Vec::new(),
            ops: vec![put(2)],
        },
        participants: Vec::new(),
    });
    apply(base + 2, 200, prepare);
    apply(base + 3, 300, BatchOp::Write(put(3)));
    assert_eq!(db.resolved_ts().unwrap(), 199, "below the prepare");
    // Below the last commit, the read waits for the transaction holding
    // the part, as for a lock; above it, for the range to catch up.
    assert!(matches!(db.at(250), Err(Error::Locked(l)) if l.holder.id == 5));
    assert!(matches!(
        db.at(301),
        Err(Error::NotResolved { resolved: 199 })
    ));
    assert!(
        db.at(199)
            .unwrap()
            .get("b", &zeta_core::tuple![1u64])
            .unwrap()
            .is_some()
    );
    let resolve = BatchOp::Cross(CrossOp::Resolve {
        id: 5,
        commit: true,
        at: 0,
        ts: 250,
    });
    apply(base + 4, 400, resolve);
    assert_eq!(db.resolved_ts().unwrap(), 400, "nothing pending");
    let view = db.at(260).unwrap();
    assert!(view.get("b", &zeta_core::tuple![2u64]).unwrap().is_some());
    assert!(view.get("b", &zeta_core::tuple![3u64]).unwrap().is_none());
    let view = db.at(249).unwrap();
    assert!(view.get("b", &zeta_core::tuple![2u64]).unwrap().is_none());
}

/// A read that met a lock goes on as of the moment it did. It waits for the
/// transactions that held its keys then, and has what they committed, but
/// passes over the locks and the writes of later ones.
// spec: R-TXN-6, R-CONS-1
#[test]
fn a_read_waits_only_for_locks_from_before_its_moment() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    setup(&db, &mut Model::new());
    let put = |pk: u64, value: u8| WriteOp::Put {
        keyspace: "b".into(),
        pk: tuple![pk],
        value: vec![value],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let mut index = db.applied_index();
    let mut apply = |stamp: u64, op: BatchOp| {
        db.stamp_next(stamp);
        index += 1;
        let r = db.apply_batch_from_at(&[op], &[], Some(index)).unwrap();
        assert_eq!(db.commit_ts(), stamp);
        r
    };
    let prepare = |id: u128, op: WriteOp| {
        BatchOp::Cross(CrossOp::Prepare {
            id,
            anchor: 1,
            age: 1,
            part: Txn {
                conditions: Vec::new(),
                ops: vec![op],
            },
            participants: Vec::new(),
        })
    };
    let resolve = |id: u128, commit: bool, ts: u64| {
        BatchOp::Cross(CrossOp::Resolve {
            id,
            commit,
            at: 0,
            ts,
        })
    };
    let value = |at: &At, pk: u64| -> Result<Option<u8>> {
        Ok(at.get("b", &tuple![pk])?.map(|r| r.value[0]))
    };
    let holder = |r: Result<Option<u8>>| match r {
        Err(Error::Locked(l)) => l.holder.id,
        r => panic!("{r:?}"),
    };
    let scan = ScanRequest {
        keyspace: "b".into(),
        index: None,
        start: std::ops::Bound::Unbounded,
        end: std::ops::Bound::Unbounded,
        reverse: false,
        limit: 10,
        cursor: None,
    };
    let all = |at: &At| -> Result<Vec<u8>> {
        let page = at.scan(&scan)?;
        assert_eq!(page.ts, at.ts());
        Ok(page.items.iter().map(|i| i.record.value[0]).collect())
    };
    for pk in 1..=4 {
        apply(100 + pk, BatchOp::Write(put(pk, 0)));
    }
    apply(200, prepare(1, put(1, 1)));
    apply(210, prepare(2, put(2, 2)));
    apply(220, prepare(3, put(3, 3)));
    let m = db.moment().unwrap();
    let at = db.since(&m).unwrap();
    assert_eq!(at.ts(), 220);
    assert_eq!(holder(value(&at, 1)), 1);
    assert_eq!(value(&at, 4), Ok(Some(0)), "no lock on it");

    // The first one commits, and another takes its lock at once.
    apply(300, resolve(1, true, 230));
    apply(310, prepare(4, put(1, 4)));
    // Something else is written after the moment.
    apply(320, BatchOp::Write(put(4, 9)));
    let at = db.since(&m).unwrap();
    assert_eq!(at.ts(), 230);
    assert_eq!(value(&at, 1), Ok(Some(1)));
    assert_eq!(value(&at, 4), Ok(Some(0)));
    assert_eq!(holder(value(&at, 2)), 2);
    assert!(matches!(db.get("b", &tuple![1u64]), Err(Error::Locked(_))));
    // A scan waits for all from before, one after the other.
    assert!(matches!(at.scan(&scan), Err(Error::Locked(l)) if l.holder.id == 2));

    // One it never met commits later than the lock of a newer one was taken.
    // It may have been acknowledged before the read began, so the read has
    // to have it, and to wait for the newer one after all.
    apply(330, resolve(2, false, 0));
    apply(340, resolve(3, true, 315));
    let at = db.since(&m).unwrap();
    assert_eq!(at.ts(), 315);
    assert_eq!(value(&at, 2), Ok(Some(0)), "it was aborted");
    assert_eq!(value(&at, 3), Ok(Some(3)));
    assert_eq!(holder(value(&at, 1)), 4);
    apply(350, resolve(4, true, 325));
    apply(360, prepare(5, put(1, 5)));
    let at = db.since(&m).unwrap();
    assert_eq!(all(&at), Ok(vec![1, 0, 3, 0]), "all as of 315");

    // Nobody remembers how the third one ended: the latest state has it.
    apply(370, BatchOp::Cross(CrossOp::Forget { ids: vec![3] }));
    let at = db.since(&m).unwrap();
    assert_eq!(at.ts(), 370);
    assert_eq!(holder(value(&at, 1)), 5);
    assert_eq!(value(&at, 4), Ok(Some(9)));
}

/// The search for abandoned transactions finds every part prepared by one
/// that began before the cutoff, and only those, however small the slice
/// it visits per call: each call resumes where the last stopped.
// spec: R-TXN-6, R-LAT-3
#[test]
fn stale_transactions_are_found_a_slice_at_a_time() {
    let mut r = Range::new(1);
    let mut want = Vec::new();
    for i in 0..7u64 {
        // Every other one began long ago (age 10); the rest at 1000.
        let age = if i % 2 == 0 { 10 } else { 1000 };
        let id = 100 + u128::from(i);
        let op = CrossOp::Prepare {
            id,
            anchor: 9,
            age,
            part: Txn {
                conditions: vec![],
                ops: vec![WriteOp::Put {
                    keyspace: "a".into(),
                    pk: tuple![i],
                    value: vec![1],
                    keys: None,
                    cond: None,
                    ttl_ms: None,
                }],
            },
            participants: vec![],
        };
        assert!(matches!(r.cross(op), Ok(CrossOutcome::Prepared { .. })));
        if age < 500 {
            want.push((9, id));
        }
    }
    let (mut found, mut after, mut calls) = (Vec::new(), None, 0);
    loop {
        let (stale, next) = r.db.stale_transactions(500, after, 2).unwrap();
        found.extend(stale);
        calls += 1;
        match next {
            Some(n) => after = Some(n),
            None => break,
        }
    }
    found.sort();
    assert_eq!(found, want);
    assert_eq!(calls, 4, "7 intents, 2 a call");
}
