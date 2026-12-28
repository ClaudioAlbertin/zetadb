//! Randomized model-based tests (SPEC R-VER-1): random operation sequences
//! against the engine and the reference model must give identical results.

mod common;

use common::*;
use std::sync::Arc;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;

use zeta_core::vfs::SimVfs;
use zeta_core::*;

// spec: R-VER-1, R-API-1, R-API-2, R-API-7, R-API-9, R-DATA-2..10, R-DATA-6, R-TXN-1, R-TXN-4, R-TXN-8
#[test]
fn engine_matches_model() {
    for seed in seeds(200) {
        run(seed, 400);
    }
}

fn run(seed: u64, steps: usize) {
    let mut rng = SimRng::new(seed);
    let mut exp = Expiring::new(seed);
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    let mut model = Model::new();
    setup(&db, &mut model);
    let mut step = 0;
    while step < steps {
        step += 1;
        let ctx = format!("seed {seed} step {step}");
        match rng.below(23) {
            0 => {
                // Indexes can be added at any time and start empty.
                let def = IndexDef::new("late", rng.chance(1, 4));
                let ks = keyspace(&mut rng);
                let a = db.create_index(&ks, &def);
                let b = model.create_index(&ks, &def);
                assert!(same(&a, &b), "{ctx}: create_index {a:?} vs {b:?}");
            }
            1..=9 => {
                let ops = (0..rng.range(1, 6)).map(|_| write_op(&mut rng)).collect();
                let ops = exp.ops(ops);
                db.stamp_next(exp.stamp());
                let got = db.write_batch(&ops).unwrap();
                model.begin_entry(db.commit_ts());
                for (op, g) in ops.iter().zip(&got) {
                    let want = model.apply(op);
                    assert!(
                        same(g, &want),
                        "{ctx}: {op:?}\n engine: {g:?}\n model:  {want:?}"
                    );
                }
            }
            10..=12 => {
                let (ks, pk) = (keyspace(&mut rng), pk(&mut rng));
                let (a, b) = (db.get(&ks, &pk), model.get(&ks, &pk));
                assert!(
                    same(&a, &b),
                    "{ctx}: get {ks} {pk}\n engine: {a:?}\n model:  {b:?}"
                );
            }
            13..=14 => {
                let ks = keyspace(&mut rng);
                let idx = rng.choose(&["uniq", "by_t", "nope"]).to_string();
                let key = small_tuple(&mut rng, 0, 2);
                let (a, b) = (db.get_by(&ks, &idx, &key), model.get_by(&ks, &idx, &key));
                assert!(
                    same(&a, &b),
                    "{ctx}: get_by {idx} {key}\n engine: {a:?}\n model:  {b:?}"
                );
            }
            20..=22 => {
                let t = exp.txn(txn(&mut rng));
                db.stamp_next(exp.stamp());
                let a = db.write_txn(&t);
                // A malformed one is an entry too.
                model.begin_entry(db.commit_ts());
                let b = model.apply_txn(&t);
                assert!(
                    same_txn(&a, &b),
                    "{ctx}: txn {t:?}\n engine: {a:?}\n model:  {b:?}"
                );
            }
            _ => {
                let req = scan_request(&mut rng);
                let want = model.scan_all(&req);
                // A single page is a prefix of the full result.
                let page = db.scan(&req).map(|p| p.items);
                let want_page = want
                    .clone()
                    .map(|w| w.into_iter().take(req.limit as usize).collect::<Vec<_>>());
                assert!(
                    same(&page, &want_page),
                    "{ctx}: scan page {req:?}\n engine: {page:?}\n model:  {want_page:?}"
                );
                // Paging through gives exactly the full result.
                let all = scan_paged(&db, &req);
                assert!(
                    same(&all, &want),
                    "{ctx}: paged scan {req:?}\n engine: {all:?}\n model:  {want:?}"
                );
            }
        }
    }
    assert_same_state(&db, &model, &format!("seed {seed} end"));
}

#[test]
fn reopen_preserves_everything() {
    let vfs = SimVfs::new();
    let mut model = Model::new();
    let mut rng = SimRng::new(99);
    {
        let db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
        setup(&db, &mut model);
        for _ in 0..200 {
            let op = write_op(&mut rng);
            let (a, b) = (db.write(op.clone()), model.apply(&op));
            assert!(same(&a, &b));
        }
        // Durable only once flushed: a replicated node replays the log for
        // the rest.
        db.checkpoint().unwrap();
        while db.background_work().unwrap() {}
    }
    let db = Db::open(Arc::new(vfs), "state", DbOptions::default()).unwrap();
    assert_same_state(&db, &model, "after reopen");
    // Versions continue from where they were.
    let op = WriteOp::Put {
        keyspace: "b".into(),
        pk: tuple![1u64],
        value: vec![],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    assert!(same(&db.write(op.clone()), &model.apply(&op)));
}

/// Writes and transactions sent in client sessions, with retries, stale
/// retries past the reply window and unknown sessions, interleaved with
/// reopening the database and moving it by snapshot: the engine answers
/// exactly as the model does.
// spec: R-API-6, R-VER-1
#[test]
fn sessions_match_model() {
    for seed in seeds(60) {
        run_sessions(seed, 400);
    }
}

/// A request sent in a session, kept so it can be retried unchanged.
#[derive(Clone)]
enum Sent {
    Write(WriteOp),
    Txn(Txn),
}

fn run_sessions(seed: u64, steps: usize) {
    use std::collections::BTreeMap;
    use zeta_core::limits::SESSION_WINDOW;
    let mut rng = SimRng::new(seed);
    let mut exp = Expiring::new(seed);
    let mut vfs = SimVfs::new();
    let mut db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
    let mut model = Model::new();
    setup(&db, &mut model);
    // Sessions 1..=4 of each of two shards get registered at some point; 9
    // never does.
    let shards = ["a", "b"].map(|ks| db.catalog().get(ks).unwrap().id);
    let mut next_seq: BTreeMap<(u32, u128), u64> = BTreeMap::new();
    let mut sent: BTreeMap<Origin, Sent> = BTreeMap::new();
    for step in 0..steps {
        let ctx = format!("seed {seed} step {step}");
        let session = if rng.chance(1, 20) {
            9
        } else {
            rng.range(1, 5) as u128
        };
        let shard = shards[rng.below(2)];
        // A new request, a retry of one already sent, or one so old its
        // reply slot has moved on.
        let next = *next_seq.get(&(shard, session)).unwrap_or(&0);
        let seq = match rng.below(10) {
            0..=5 => {
                // Jump ahead now and then, so slots wrap around.
                let s = next
                    + if rng.chance(1, 10) {
                        rng.range(1, 2000)
                    } else {
                        0
                    };
                next_seq.insert((shard, session), s + 1);
                s
            }
            6..=8 if next > 0 => next - 1 - rng.range(0, next.min(5)),
            _ => next.saturating_sub(1024 + rng.range(0, 3)),
        };
        let o = Origin {
            shard,
            session,
            seq,
        };
        let origin = Some(o);
        match rng.below(12) {
            0 => {
                let id = if session == 9 { 1 } else { session };
                db.register_session_at(shard, id, None).unwrap();
                model.register_session(shard, id);
            }
            1..=6 => {
                // A batch as the server builds one from many clients: the
                // same request twice (an original and its retry), other
                // sessions, writes in no session, and a request in the
                // same reply slot as another.
                let mut origins = Vec::new();
                for _ in 0..rng.range(1, 5) {
                    origins.push(match rng.below(5) {
                        0 | 1 => origin,
                        2 => None,
                        3 => Some(Origin {
                            shard: shards[rng.below(2)],
                            session: rng.range(1, 5) as u128,
                            seq: rng.range(0, 3000),
                        }),
                        _ => Some(Origin {
                            shard,
                            session,
                            seq: seq + SESSION_WINDOW,
                        }),
                    });
                }
                // Transactions share the batch with writes, as in one
                // replicated entry (R-TXN-1): an aborted one must undo only
                // its own writes.
                let ops: Vec<BatchOp> = origins
                    .iter()
                    .map(|o| match o.and_then(|o| sent.get(&o)) {
                        Some(Sent::Write(op)) => BatchOp::Write(op.clone()),
                        Some(Sent::Txn(t)) => BatchOp::Txn(t.clone()),
                        None if rng.chance(1, 3) => BatchOp::Txn(exp.txn(txn(&mut rng))),
                        None => BatchOp::Write(exp.op(write_op(&mut rng))),
                    })
                    .collect();
                db.stamp_next(exp.stamp());
                let got = db.apply_batch_from_at(&ops, &origins, None).unwrap();
                model.begin_entry(db.commit_ts());
                for ((op, g), &origin) in ops.iter().zip(&got).zip(&origins) {
                    match (op, g) {
                        (BatchOp::Write(op), BatchResult::Write(g)) => {
                            if let Some(o) = origin {
                                sent.entry(o).or_insert(Sent::Write(op.clone()));
                            }
                            let want = model.apply_from(origin, op);
                            assert!(
                                same(g, &want),
                                "{ctx}: {origin:?} {op:?}\n engine: {g:?}\n model:  {want:?}"
                            );
                        }
                        (BatchOp::Txn(t), BatchResult::Txn(g)) => {
                            if let Some(o) = origin {
                                sent.entry(o).or_insert(Sent::Txn(t.clone()));
                            }
                            let want = model.apply_txn_from(origin, t);
                            assert!(
                                same_txn(g, &want),
                                "{ctx}: {origin:?} txn {t:?}\n engine: {g:?}\n model:  {want:?}"
                            );
                        }
                        _ => panic!("{ctx}: a result of the wrong kind: {g:?}"),
                    }
                }
            }
            7..=9 => {
                let t = match sent.get(&o) {
                    Some(Sent::Txn(t)) => t.clone(),
                    _ => exp.txn(txn(&mut rng)),
                };
                sent.entry(o).or_insert(Sent::Txn(t.clone()));
                db.stamp_next(exp.stamp());
                let a = db.write_txn_from_at(&t, origin, None).unwrap();
                model.begin_entry(db.commit_ts());
                let b = model.apply_txn_from(origin, &t);
                assert!(
                    same_txn(&a, &b),
                    "{ctx}: {origin:?} txn {t:?}\n engine: {a:?}\n model:  {b:?}"
                );
            }
            10 => {
                // Reopen: the sessions and their replies come back.
                db.checkpoint().unwrap();
                while db.background_work().unwrap() {}
                drop(db);
                db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
            }
            _ => {
                // Move to another replica by snapshot.
                let (at, data) = db.export_snapshot().unwrap();
                vfs = SimVfs::new();
                db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
                db.import_snapshot(&data, at, 1).unwrap();
            }
        }
        assert_eq!(db.sessions(), model.session_count(), "{ctx}: sessions");
    }
    assert_same_state(&db, &model, &format!("seed {seed} end"));
}

/// Registering one session more than the limit evicts the one used least
/// recently, with its replies; its requests are then refused unexecuted.
/// The table survives a reopen.
// spec: R-API-6, R-DATA-8
#[test]
fn sessions_are_bounded_and_evicted_least_recently_used() {
    let vfs = SimVfs::new();
    let mut db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
    let mut model = Model::new();
    setup(&db, &mut model);
    let max = zeta_core::limits::MAX_SESSIONS as u128;
    let shard = db.catalog().get("b").unwrap().id;
    let origin = |session, seq| Origin {
        shard,
        session,
        seq,
    };
    // One of another shard, which has as many of its own.
    let other = db.catalog().get("a").unwrap().id;
    db.register_session_at(other, 1, None).unwrap();
    model.register_session(other, 1);
    for id in 0..max {
        db.register_session_at(shard, id, None).unwrap();
        model.register_session(shard, id);
    }
    let put = |pk: u64| WriteOp::Put {
        keyspace: "b".into(),
        pk: tuple![pk],
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    // Session 1 writes, then every other session is used after it, so
    // session 1 becomes the least recently used, with replies to forget.
    let o1 = Some(origin(1, 5));
    let first = db.write_batch_from_at(&[put(7)], &[o1], None).unwrap();
    assert!(same(&first[0], &model.apply_from(o1, &put(7))));
    for id in (0..max).filter(|&id| id != 1) {
        db.register_session_at(shard, id, None).unwrap();
        model.register_session(shard, id);
    }
    let o = Some(origin(0, 0));
    let a = db.write_batch_from_at(&[put(1)], &[o], None).unwrap();
    assert!(same(&a[0], &model.apply_from(o, &put(1))));
    db.register_session_at(shard, max, None).unwrap();
    model.register_session(shard, max);
    assert_eq!(db.sessions(), max as usize + 1);
    for (session, expired) in [(1, true), (0, false), (2, false), (max, false)] {
        let o = Some(origin(session, 0));
        let got = db.write_batch_from_at(&[put(2)], &[o], None).unwrap();
        let want = model.apply_from(o, &put(2));
        assert!(
            same(&got[0], &want),
            "session {session}: {got:?} vs {want:?}"
        );
        assert_eq!(matches!(got[0], Err(Error::SessionExpired)), expired);
    }
    let o = Some(Origin {
        shard: other,
        session: 1,
        seq: 0,
    });
    let got = db.write_batch_from_at(&[put(3)], &[o], None).unwrap();
    assert!(same(&got[0], &model.apply_from(o, &put(3))));
    assert!(got[0].is_ok(), "the other shard's was not evicted: {got:?}");
    // Session 0's first reply is still remembered after a reopen.
    db.checkpoint().unwrap();
    while db.background_work().unwrap() {}
    drop(db);
    db = Db::open(Arc::new(vfs), "state", DbOptions::default()).unwrap();
    assert_eq!(db.sessions(), max as usize + 1);
    let o = Some(origin(0, 0));
    let got = db.write_batch_from_at(&[put(99)], &[o], None).unwrap();
    assert_eq!(got, a, "the retry gets the first reply");
    assert!(same(&got[0], &model.apply_from(o, &put(99))));

    // Moved by snapshot, then session 1 comes back: its old reply is gone,
    // so its old request runs again as new, and changes the record.
    let (at, data) = db.export_snapshot().unwrap();
    db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    db.import_snapshot(&data, at, 1).unwrap();
    assert_eq!(db.sessions(), max as usize + 1);
    db.register_session_at(shard, 1, None).unwrap();
    model.register_session(shard, 1);
    let again = db.write_batch_from_at(&[put(7)], &[o1], None).unwrap();
    assert!(same(&again[0], &model.apply_from(o1, &put(7))));
    assert_ne!(again, first, "a new version, not the forgotten reply");
    assert_same_state(&db, &model, "end");
}

/// Session ids are random 128-bit numbers, so their first byte may be
/// anything, 0xFF included. Every session is known again after a reopen
/// and after a snapshot moves the state, whatever its id: a node that
/// forgot one refused its writes, which the leader had executed, and so
/// lost acknowledged writes (a regression test).
// spec: R-API-6, R-HA-1
#[test]
fn sessions_with_any_id_survive_a_reopen_and_a_snapshot() {
    let vfs = SimVfs::new();
    let mut db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
    let mut model = Model::new();
    setup(&db, &mut model);
    let shard = db.catalog().get("b").unwrap().id;
    let ids = [
        0u128,
        1 << 120,
        u128::MAX,
        (0xFF << 120) | 7,
        (0xFE << 120) | u64::MAX as u128,
    ];
    for id in ids {
        db.register_session_at(shard, id, None).unwrap();
    }
    let known = |db: &Db, what: &str| {
        assert_eq!(db.sessions(), ids.len(), "{what}: sessions lost");
        for (i, id) in ids.iter().enumerate() {
            let o = Some(Origin {
                shard,
                session: *id,
                seq: i as u64,
            });
            let r = db
                .write_batch_from_at(
                    &[WriteOp::Put {
                        keyspace: "b".into(),
                        pk: tuple![i as u64],
                        value: vec![1],
                        keys: None,
                        cond: None,
                        ttl_ms: None,
                    }],
                    &[o],
                    None,
                )
                .unwrap();
            assert!(r[0].is_ok(), "{what}: session {id:#x}: {:?}", r[0]);
        }
    };
    db.checkpoint().unwrap();
    while db.background_work().unwrap() {}
    drop(db);
    db = Db::open(Arc::new(vfs), "state", DbOptions::default()).unwrap();
    known(&db, "after a reopen");
    let (at, data) = db.export_snapshot().unwrap();
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    db.import_snapshot(&data, at, 1).unwrap();
    known(&db, "after a snapshot");
}
