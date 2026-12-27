//! What an ordered group asks of the engine (`Db::begin_order`), an
//! experiment (proposals/ordered-groups.md): the cases that the simulation
//! in zeta-replica does not reach.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use zeta_core::limits::{MAX_BATCH_OPS, SESSION_WINDOW};
use zeta_core::lsm::Lsm;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

const KS: &str = "k";

fn at(ms: u64) -> u64 {
    hlc::from_millis(ms) + 1
}

fn open() -> Db {
    let db = Db::open(Arc::new(SimVfs::new()), "db", DbOptions::default()).unwrap();
    db.create_keyspace(KS, &[IndexDef::new("u", true)]).unwrap();
    db
}

fn put(pk: u64, ttl_ms: Option<u64>) -> Txn {
    Txn {
        conditions: Vec::new(),
        ops: vec![WriteOp::Put {
            keyspace: KS.into(),
            pk: tuple![pk],
            value: vec![7],
            keys: None,
            cond: None,
            ttl_ms,
        }],
    }
}

fn run(db: &Db, ts: u64, pk: u64, ttl_ms: Option<u64>) {
    let pks = [tuple![pk]];
    let records = pks.iter().map(|pk| (KS, pk));
    db.run_at(ts, &put(pk, ttl_ms), records).unwrap();
}

// spec: R-API-9, R-LAT-3 (an experiment)
#[test]
fn the_commit_timestamp_waits_for_expired_records() {
    let db = open();
    db.begin_order(None).unwrap();
    let all = MAX_BATCH_OPS as u64 + 10;
    for pk in 0..all {
        run(&db, at(100 + pk), pk, Some(all + 1_000));
    }
    let end = at(3 * all + 5_000);
    db.settle(&[], end, None).unwrap();
    // Not all at once, and nobody is told that the rest has settled.
    let first = db.commit_ts();
    assert!(first < end, "{first}");
    db.check_expiries().unwrap();
    db.settle(&[], end, None).unwrap();
    assert_eq!(db.commit_ts(), end);
    db.check_expiries().unwrap();
    db.check_changes().unwrap();
}

// spec: R-API-6 (an experiment)
#[test]
fn a_late_reply_does_not_replace_a_later_one() {
    let db = open();
    db.register_session_at(9, None).unwrap();
    db.begin_order(None).unwrap();
    let origin = |seq| Origin { session: 9, seq };
    let outcome = |version| TxnOutcome::Committed(vec![WriteOutcome::Written { version }]);
    let (old, new) = (origin(1), origin(1 + SESSION_WINDOW));
    db.remember(new, &outcome(2)).unwrap();
    db.remember(old, &outcome(1)).unwrap();
    let kept = db.replied(new).unwrap();
    assert_eq!(kept, Some(Ok(outcome(2))));
    // What the older one was is not known any more, but it does not run.
    assert!(matches!(db.replied(old).unwrap(), Some(Err(_))));
}

// spec: R-REPL-1, R-STOR-3 (an experiment)
#[test]
fn a_snapshot_has_what_is_not_settled() {
    let db = open();
    db.begin_order(None).unwrap();
    run(&db, at(100), 1, None);
    db.settle(&[], at(150), Some(5)).unwrap();
    run(&db, at(200), 1, None);
    run(&db, at(300), 2, None);
    let (index, data) = db.export_snapshot().unwrap();
    assert_eq!(index, 5);
    let to = open();
    to.import_snapshot(&data, index, 1).unwrap();
    assert!(to.ordered());
    assert_eq!(to.commit_ts(), at(150));
    let version = |db: &Db, ts, pk: u64| {
        let r = db.as_of(ts).unwrap().get(KS, &tuple![pk]).unwrap();
        r.map(|r| r.version)
    };
    for db in [&db, &to] {
        assert_eq!(version(db, at(150), 1), Some(at(100)));
        assert_eq!(version(db, at(250), 1), Some(at(200)));
        assert_eq!(version(db, at(250), 2), None);
        assert_eq!(version(db, at(350), 2), Some(at(300)));
    }
}

/// A replica that is behind gets a change that has not settled to a record
/// which was gone before: it must not go on showing what it had.
// spec: R-REPL-3, R-CONS-3 (an experiment)
#[test]
fn a_snapshot_says_what_was_gone_before_a_change_that_is_not_settled() {
    let open = || {
        let vfs = Arc::new(SimVfs::new());
        let store = Arc::new(Lsm::open(vfs, "db", DbOptions::default()).unwrap());
        let db = Db::open_range(store.clone(), 1).unwrap();
        db.create_keyspace(KS, &[]).unwrap();
        db.begin_order(None).unwrap();
        run(&db, at(100), 1, None);
        db.settle(&[], at(150), Some(5)).unwrap();
        (store, db)
    };
    let ((_, db), (store, to)) = (open(), open());
    let gone = Txn {
        conditions: Vec::new(),
        ops: vec![WriteOp::Delete {
            keyspace: KS.into(),
            pk: tuple![1u64],
            cond: None,
        }],
    };
    let pk = tuple![1u64];
    db.run_at(at(200), &gone, [(KS, &pk)].into_iter()).unwrap();
    db.settle(&[], at(250), Some(6)).unwrap();
    // Nobody reads as of the deletion any more, so its trace may go.
    run(&db, at(300), 1, None);
    let index = db.pin_snapshot(0).unwrap();
    let c = db.snapshot_chunk(index, None, usize::MAX).unwrap().unwrap();
    store.freeze(store.durable_tag() + 1);
    while store.background_work().unwrap() {}
    let mut stage = to.begin_snapshot_stage(index, 1);
    to.append_snapshot_chunk(&mut stage, &c.data, true).unwrap();
    assert!(to.install_snapshot_stage(stage).unwrap().is_none());
    for db in [&db, &to] {
        let get = |ts| db.as_of(ts).unwrap().get(KS, &pk).unwrap();
        assert_eq!(get(at(250)), None);
        assert_eq!(get(at(300)).map(|r| r.version), Some(at(300)));
    }
}

// spec: R-API-9 (an experiment)
#[test]
fn ordering_begins_once_expired_records_are_gone() {
    let db = open();
    db.stamp_next(at(100));
    let o = db.write_txn_at(&put(1, Some(50)), Some(1)).unwrap();
    assert!(matches!(o, Ok(TxnOutcome::Committed(_))));
    // Registering a session deletes nothing, whatever has expired.
    db.stamp_next(at(200));
    db.register_session_at(9, Some(2)).unwrap();
    assert!(!db.begin_order(Some(3)).unwrap());
    assert!(!db.ordered());
    assert_eq!(db.applied_index(), 3);
    db.advance_at(Some(4)).unwrap();
    assert!(db.begin_order(Some(5)).unwrap());
    db.settle(&[], at(300), Some(6)).unwrap();
    // Writes that were on their way are refused, not lost sight of.
    assert!(db.write_txn_at(&put(2, None), Some(7)).unwrap().is_err());
    assert_eq!((db.applied_index(), db.commit_ts()), (7, at(300)));
}

// spec: R-REPL-3 (an experiment)
#[test]
fn a_snapshot_may_be_behind_what_it_replaces() {
    let (db, vfs) = (open(), SimVfs::new());
    db.begin_order(None).unwrap();
    run(&db, at(100), 1, None);
    db.settle(&[], at(150), Some(5)).unwrap();
    let (index, data) = db.export_snapshot().unwrap();
    let open = || Db::open(Arc::new(vfs.clone()), "db", DbOptions::default()).unwrap();
    let to = open();
    to.begin_order(None).unwrap();
    to.settle(&[], at(900), Some(4)).unwrap();
    to.import_snapshot(&data, index, 1).unwrap();
    assert_eq!(to.commit_ts(), at(150));
    // Merged with what the snapshot left, as time still lies behind.
    for i in 0..20 {
        to.settle(&[], at(160 + i), Some(6 + i)).unwrap();
        to.checkpoint().unwrap();
        while to.background_work().unwrap() {}
    }
    drop(to);
    let to = open();
    assert_eq!((to.applied_index(), to.commit_ts()), (25, at(179)));
}

/// A replica that ran transactions before the sender of its snapshot did runs
/// them again, each as if none of them had happened yet.
// spec: R-CONS-2, R-CDC-1 (an experiment)
#[test]
fn a_snapshot_hides_every_version_it_does_not_have() {
    let stores: Vec<_> = (0..2)
        .map(|_| {
            let vfs = Arc::new(SimVfs::new());
            Arc::new(Lsm::open(vfs, "state", DbOptions::default()).unwrap())
        })
        .collect();
    let dbs: Vec<_> = stores
        .iter()
        .map(|s| {
            let db = Db::open_range(s.clone(), 1).unwrap();
            db.create_keyspace(KS, &[IndexDef::new("u", true)]).unwrap();
            db.begin_order(None).unwrap();
            run(&db, at(100), 0, None);
            db.settle(&[], at(150), Some(5)).unwrap();
            db
        })
        .collect();
    let delete = |pk: u64| {
        let mut t = put(pk, None);
        t.ops = vec![WriteOp::Delete {
            keyspace: KS.into(),
            pk: tuple![pk],
            cond: None,
        }];
        t
    };
    // The first is there in the end, the second is gone again.
    let new = |pk| {
        let mut t = put(pk, None);
        t.conditions = vec![TxnCondition {
            keyspace: KS.into(),
            target: Target::Pk(tuple![pk]),
            cond: Condition::NotExists,
        }];
        t
    };
    let all = [
        (at(200), new(1)),
        (at(210), new(2)),
        (at(220), put(1, None)),
        (at(230), delete(2)),
        (at(240), delete(0)),
    ];
    let run_them = |db: &Db| {
        for (ts, t) in &all {
            let (outcome, _) = db.try_at(*ts, t).unwrap();
            assert!(matches!(outcome, TxnOutcome::Committed(_)), "{outcome:?}");
            let pks = [tuple![0u64], tuple![1u64], tuple![2u64]];
            db.run_at(*ts, t, pks.iter().map(|pk| (KS, pk))).unwrap();
        }
    };
    let (from, to) = (&dbs[0], &dbs[1]);
    run_them(to);
    let flush = || {
        stores[1].freeze(stores[1].durable_tag() + 1);
        while stores[1].frozen() > 0 {
            stores[1].background_work().unwrap();
        }
    };
    flush();
    let index = from.pin_snapshot(0).unwrap();
    let mut stage = to.begin_snapshot_stage(index, 2);
    // In many chunks.
    while !stage.is_done() {
        let after = stage.after().map(<[u8]>::to_vec);
        let c = from.snapshot_chunk(index, after.as_deref(), 64);
        let c = c.unwrap().expect("pinned");
        to.append_snapshot_chunk(&mut stage, &c.data, c.done)
            .unwrap();
    }
    assert!(to.install_snapshot_stage(stage).unwrap().is_none());
    to.check_changes().unwrap();
    run_them(to);
    to.check_changes().unwrap();
    // Also once merged with what it replaced.
    flush();
    while stores[1].background_work().unwrap() {}
    to.settle(&[], at(300), Some(6)).unwrap();
    to.check_changes().unwrap();
}

// spec: R-API-6 (an experiment)
#[test]
fn the_session_used_least_recently_is_forgotten() {
    let db = open();
    let max = zeta_core::limits::MAX_SESSIONS as u128;
    for id in 0..max {
        db.register_session_at(id, None).unwrap();
    }
    // The second is used after the first was used again.
    db.touch_sessions(&[0, 1, 0, max + 7]).unwrap();
    db.touch_sessions(&(3..max).collect::<Vec<_>>()).unwrap();
    let gone = |id| {
        let o = Origin {
            session: id,
            seq: 1,
        };
        let put = put(1, None);
        let all = db.write_batch_from_at(&put.ops, &[Some(o)], None).unwrap();
        matches!(all[0], Err(Error::SessionExpired))
    };
    for (i, id) in [2, 1, 0].into_iter().enumerate() {
        db.register_session_at(max + i as u128, None).unwrap();
        assert_eq!(db.sessions(), max as usize);
        assert!(gone(id), "{id}");
    }
    assert!(!gone(3));
}

/// Transactions that run in one go may come in any order of their places. What
/// the change feed's markers take is counted whichever comes last.
// spec: R-CDC-5 (an experiment)
#[test]
fn a_run_counts_markers_whatever_comes_last() {
    let db = open();
    db.begin_order(None).unwrap();
    let put = |k: u64| WriteOp::Put {
        keyspace: KS.into(),
        pk: tuple![k],
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let delete = |k: u64| WriteOp::Delete {
        keyspace: KS.into(),
        pk: tuple![k],
        cond: None,
    };
    let run = |all: Vec<(u64, WriteOp)>| {
        let txn = |op| Txn {
            conditions: Vec::new(),
            ops: vec![op],
        };
        let all: Vec<_> = all.into_iter().map(|(ts, op)| (at(ts), txn(op))).collect();
        let refs: Vec<_> = all.iter().map(|(ts, txn)| (*ts, txn, None)).collect();
        db.run_all(&refs, &[]).unwrap().unwrap();
    };
    run(vec![(100, put(1))]);
    run(vec![(110, delete(1))]);
    run(vec![(120, put(1)), (105, put(2))]);
    db.settle(&[], at(130), Some(1)).unwrap();
    db.check_changes().unwrap();
}

/// Running transactions in one go leaves exactly what running them one by one
/// leaves: change feed, markers, replies and expiries included. So does storing
/// what some of them came to when tried.
// spec: R-CDC-2, R-API-6, R-API-9 (an experiment)
#[test]
fn running_together_is_running_one_by_one() {
    let (mut together, mut aborted, mut deleted, mut kept) = (0, 0, 0, 0);
    for seed in 0..300 {
        let mut rng = SimRng::new(seed);
        let (a, b) = (open(), open());
        for db in [&a, &b] {
            db.register_session_at(9, None).unwrap();
            db.begin_order(None).unwrap();
        }
        let mut now = 100;
        let mut from = ChangesFrom::Beginning;
        for round in 1..=12 {
            // Each has two records of its own, and does up to four things.
            let all: Vec<(u64, Txn, Option<Origin>)> = (0..rng.range(1, 6))
                .map(|i| {
                    now += rng.range(1, 20);
                    let ops = (0..rng.range(1, 5)).map(|_| {
                        let (keyspace, pk) = (KS.into(), tuple![2 * i + rng.range(0, 2)]);
                        if rng.chance(2, 5) {
                            return WriteOp::Delete {
                                keyspace,
                                pk,
                                cond: None,
                            };
                        }
                        WriteOp::Put {
                            keyspace,
                            pk,
                            value: rng.bytes(1),
                            keys: rng.chance(1, 3).then(|| {
                                let keys = 0..rng.range(0, 2);
                                let key = |_| tuple![2 * i + rng.range(0, 2)];
                                keys.map(key).map(|k| IndexKey::new("u", k)).collect()
                            }),
                            cond: rng.chance(1, 5).then_some(Condition::NotExists),
                            ttl_ms: rng.chance(1, 10).then(|| rng.range(100, 900)),
                        }
                    });
                    let txn = Txn {
                        conditions: Vec::new(),
                        ops: ops.collect(),
                    };
                    let seq = rng.range(0, 3 * SESSION_WINDOW);
                    let origin = rng.chance(3, 10).then_some(Origin { session: 9, seq });
                    (at(now), txn, origin)
                })
                .collect();
            let refs: Vec<_> = all.iter().map(|(ts, txn, o)| (*ts, txn, *o)).collect();
            let one_by_one = |db: &Db, refs: &[(u64, &Txn, Option<Origin>)]| {
                let run = refs.iter().map(|(ts, txn, origin)| {
                    let (outcome, _) = db.try_at(*ts, txn).unwrap();
                    if let TxnOutcome::Committed(_) = outcome {
                        let mut records = Vec::new();
                        for op in &txn.ops {
                            let (pk, keys) = match op {
                                WriteOp::Put { pk, keys, .. } => (pk, keys.as_deref()),
                                WriteOp::Delete { pk, .. } => (pk, None),
                                op => unreachable!("{op:?}"),
                            };
                            records.push(pk.clone());
                            for k in keys.unwrap_or_default() {
                                records.extend(db.holder_at(*ts, KS, "u", &k.key).unwrap());
                            }
                        }
                        let records = records.iter().map(|pk| (KS, pk));
                        db.run_at(*ts, txn, records).unwrap();
                    }
                    if let Some(o) = origin {
                        db.remember(*o, &outcome).unwrap();
                    }
                    outcome
                });
                run.collect::<Vec<TxnOutcome>>()
            };
            let want = one_by_one(&b, &refs);
            // Some are tried first, and only stored with the others.
            let (mut got, mut tried) = (BTreeMap::new(), Vec::new());
            for (ts, txn, origin) in &refs {
                if origin.is_none()
                    && rng.chance(1, 2)
                    && let (outcome, Some(t)) = a.try_at(*ts, txn).unwrap()
                {
                    assert!(matches!(outcome, TxnOutcome::Committed(_)));
                    got.insert(*ts, outcome);
                    tried.push(t);
                }
            }
            kept += tried.len();
            let open = refs.iter().filter(|(ts, ..)| !got.contains_key(ts));
            let open: Vec<_> = open.copied().collect();
            let ran = match a.run_all(&open, &tried).unwrap() {
                Some(ran) => {
                    together += refs.len();
                    ran
                }
                None => {
                    // Nothing was done, so what was tried still holds.
                    assert_eq!(a.run_all(&[], &tried).unwrap(), Some(Vec::new()));
                    one_by_one(&a, &open)
                }
            };
            got.extend(open.iter().map(|(ts, ..)| *ts).zip(ran));
            let got: Vec<TxnOutcome> = got.into_values().collect();
            assert_eq!(got, want, "seed {seed}");
            aborted += got
                .iter()
                .filter(|o| matches!(o, TxnOutcome::Aborted(_)))
                .count();
            for db in [&a, &b] {
                db.settle(&[], at(now), Some(round)).unwrap();
                db.check_changes().unwrap();
                db.check_expiries().unwrap();
            }
            let ctx = format!("seed {seed}, round {round}");
            let stored = [&a, &b].map(|db| {
                let req = ScanRequest::prefix(KS, None, Tuple::default(), 1_000);
                let records = db.scan(&req).unwrap().items;
                let changes = db
                    .changes(&ChangesRequest {
                        keyspace: KS.into(),
                        start: Bound::Unbounded,
                        end: Bound::Unbounded,
                        from: from.clone(),
                        limit: 1_000,
                        upto: None,
                    })
                    .unwrap();
                let replies = refs.iter().filter_map(|(.., o)| *o);
                let replies = replies.map(|o| format!("{:?}", db.replied(o)));
                let replies: Vec<_> = replies.collect();
                let size = db.export_snapshot().unwrap().1.len();
                (records, changes, replies, size)
            });
            assert!(stored[0] == stored[1], "{ctx}: not the same is stored");
            deleted += stored[0]
                .1
                .changes
                .iter()
                .filter(|c| c.record.is_none())
                .count();
            from = ChangesFrom::Cursor(stored[0].1.cursor.clone());
        }
    }
    let enough = together > 1_000 && aborted > 100 && deleted > 100 && kept > 500;
    assert!(enough, "{together}, {aborted}, {deleted}, {kept}");
}
