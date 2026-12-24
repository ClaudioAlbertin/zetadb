//! Change feeds (R-CDC-1..6): which keyspaces keep one, and what a
//! consumer reading one holds.

mod common;

use common::*;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;
use zeta_core::hlc;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

fn open(vfs: &Arc<SimVfs>) -> Db {
    Db::open(vfs.clone(), "state", DbOptions::default()).unwrap()
}

/// A keyspace keeps a change feed unless created without one; the choice
/// survives a restart and is part of the definition that must match.
// spec: R-DATA-1, R-CDC-5
#[test]
fn a_keyspace_chooses_its_change_feed_when_created() {
    let vfs = Arc::new(SimVfs::new());
    let db = open(&vfs);
    db.create_keyspace("on", &[]).unwrap();
    db.create_keyspace_at("off", &[], false, None).unwrap();
    assert!(db.catalog().get("on").unwrap().changes, "on by default");
    assert!(!db.catalog().get("off").unwrap().changes);
    // Creating again is idempotent only with the same choice.
    db.create_keyspace_at("off", &[], false, None).unwrap();
    assert!(matches!(
        db.create_keyspace("off", &[]),
        Err(Error::AlreadyExists(_))
    ));
    // Adding an index keeps the choice.
    db.create_index("off", &IndexDef::new("by_x", false))
        .unwrap();
    assert!(!db.catalog().get("off").unwrap().changes);
    db.checkpoint().unwrap();
    db.background_work().unwrap();
    drop(db);
    let db = open(&vfs);
    assert!(db.catalog().get("on").unwrap().changes);
    assert!(!db.catalog().get("off").unwrap().changes);
}

/// What a consumer of keyspace "a"'s feed holds, and where it reads.
struct Consumer {
    state: BTreeMap<Tuple, Record>,
    from: ChangesFrom,
    start: Bound<Tuple>,
    end: Bound<Tuple>,
    /// Each record's last change timestamp, to check commit order.
    last: BTreeMap<Tuple, u64>,
    /// Timestamp below which the feed delivers nothing more.
    floor: u64,
}

/// Whether `r` is gone at timestamp `ts` (R-API-9).
fn expired_at(r: &Record, ts: u64) -> bool {
    r.expires_at_ms.is_some_and(|t| t <= hlc::millis(ts))
}

/// What a consumer that holds `state` at watermark `w` takes the database
/// to hold: not the expired records whose deletion is still to come
/// (R-CDC-3).
fn view_at(state: &BTreeMap<Tuple, Record>, w: u64) -> BTreeMap<Tuple, Record> {
    let mut s = state.clone();
    s.retain(|_, r| !expired_at(r, w));
    s
}

/// The records of keyspace "a" within the bounds, in the model.
fn records(model: &Model, start: &Bound<Tuple>, end: &Bound<Tuple>) -> BTreeMap<Tuple, Record> {
    let req = ScanRequest {
        keyspace: "a".into(),
        index: None,
        start: start.clone(),
        end: end.clone(),
        reverse: false,
        limit: 1,
        cursor: None,
    };
    model
        .scan_all(&req)
        .unwrap()
        .into_iter()
        .map(|i| (i.record.pk.clone(), i.record))
        .collect()
}

/// The model as of timestamp `ts`: the last state committed at or below it.
fn state_at(history: &[(u64, Model)], ts: u64) -> &Model {
    let i = history.partition_point(|(t, _)| *t <= ts);
    assert!(i > 0, "no state at {ts}");
    &history[i - 1].1
}

/// The records of keyspace "a" whose time to live `ops` set twice.
fn twice(ops: &[WriteOp]) -> impl Iterator<Item = Tuple> {
    let mut seen = BTreeSet::new();
    ops.iter().filter_map(move |op| match op {
        WriteOp::SetTtl { keyspace, pk, .. } if keyspace == "a" => {
            (!seen.insert(pk.clone())).then(|| pk.clone())
        }
        _ => None,
    })
}

/// Random writes and transactions, with consumers that start from the
/// beginning, from now and from a past timestamp, some narrowed to a key
/// prefix, reading pages of random sizes between writes. At every
/// watermark a consumer's state equals the database's at that timestamp;
/// each record's changes arrive in commit order, after the consumer's
/// start and at or below the watermark. Once the writes stop, every
/// consumer catches up to a watermark.
// spec: R-CDC-1, R-CDC-2, R-CDC-3, R-CDC-4, R-API-9
#[test]
fn a_consumer_holds_the_database_state_at_each_watermark() {
    // Each with a consumer that restarted too late to reach a watermark
    // before the writes ended.
    for seed in seeds_with(20, &[43_869_195_000_174, 920_723_295_000_013]) {
        let mut rng = SimRng::new(seed);
        let mut exp = Expiring::new(seed);
        let ctx = format!("seed {seed}");
        let vfs = Arc::new(SimVfs::new());
        let opts = DbOptions {
            memtable_bytes: 16 << 10,
            ..DbOptions::default()
        };
        let db = Db::open(vfs, "state", opts).unwrap();
        let mut model = Model::new();
        setup(&db, &mut model);
        let mut history = vec![(db.commit_ts(), model.clone())];
        let mut consumers: Vec<Consumer> = Vec::new();
        let mut ms = 1_000_000u64;
        let mut at = db.applied_index();
        // Entries that set one record's time to live twice, which may leave
        // it as it was (R-API-10).
        let mut set_twice: BTreeSet<(u64, Tuple)> = BTreeSet::new();
        let mut expiries_possible = false;
        let mut expiries = 0;
        for step in 0..300 {
            // Start a consumer now and then.
            if consumers.len() < 4 && rng.chance(1, 30) {
                let (start, end) = if rng.chance(1, 3) {
                    let p = small_tuple(&mut rng, 1, 1);
                    (Bound::Included(p.clone()), Bound::Included(p))
                } else {
                    (Bound::Unbounded, Bound::Unbounded)
                };
                let (from, state, floor) = match rng.below(3) {
                    0 => (ChangesFrom::Beginning, BTreeMap::new(), 0),
                    1 => {
                        let t = db.commit_ts();
                        let page = db
                            .changes(&ChangesRequest {
                                keyspace: "a".into(),
                                start: start.clone(),
                                end: end.clone(),
                                from: ChangesFrom::Now,
                                limit: 10,
                                upto: None,
                            })
                            .unwrap();
                        assert!(page.changes.is_empty(), "{ctx}");
                        assert_eq!(page.watermark, Some(t), "{ctx}: now is resolved");
                        let s = records(state_at(&history, t), &start, &end);
                        (ChangesFrom::Cursor(page.cursor), s, t)
                    }
                    _ => {
                        let i = rng.below(history.len());
                        let t = history[i].0;
                        let s = records(&history[i].1, &start, &end);
                        (ChangesFrom::Timestamp(t), s, t)
                    }
                };
                consumers.push(Consumer {
                    state,
                    from,
                    start,
                    end,
                    last: BTreeMap::new(),
                    floor,
                });
            }
            ms += rng.range(0, 300);
            // Now and then, a pause past the history window, which a
            // round under way outlives (R-CDC-4).
            if rng.chance(1, 40) {
                ms += 31_000;
            }
            // Rarely, a pause past the retention of deletions: a consumer
            // that needs a purged one starts again (R-CDC-5).
            if rng.chance(1, 100) {
                ms += 25 * 60 * 60 * 1000;
                expiries_possible = true;
            }
            at += 1;
            db.stamp_next(hlc::from_millis(ms));
            if rng.chance(1, 4) {
                let t = exp.txn(txn(&mut rng));
                let a = db.write_txn_at(&t, Some(at)).unwrap();
                set_twice.extend(twice(&t.ops).map(|pk| (db.commit_ts(), pk)));
                model.begin_entry(db.commit_ts());
                assert!(same_txn(&a, &model.apply_txn(&t)), "{ctx}");
            } else {
                let ops = (0..rng.range(1, 4)).map(|_| write_op(&mut rng)).collect();
                let ops = exp.ops(ops);
                let got = db.write_batch_at(&ops, Some(at)).unwrap();
                set_twice.extend(twice(&ops).map(|pk| (db.commit_ts(), pk)));
                model.begin_entry(db.commit_ts());
                for (g, op) in got.iter().zip(&ops) {
                    assert!(same(g, &model.apply(op)), "{ctx}");
                }
            }
            history.push((db.commit_ts(), model.clone()));
            if rng.chance(1, 10) {
                db.checkpoint().unwrap();
                while db.background_work().unwrap() {}
            }
            for c in &mut consumers {
                for _ in 0..rng.range(0, 4) {
                    // Now and then a round ending below the resolved
                    // timestamp, as one of several ranges would.
                    let upto = rng
                        .chance(1, 3)
                        .then(|| rng.range(c.floor, db.resolved_ts().unwrap() + 1));
                    let page = match db.changes(&ChangesRequest {
                        keyspace: "a".into(),
                        start: c.start.clone(),
                        end: c.end.clone(),
                        from: c.from.clone(),
                        limit: rng.range(1, 6) as u32,
                        upto,
                    }) {
                        Err(Error::CursorExpired) => {
                            assert!(expiries_possible, "{ctx}: expired within the retention");
                            expiries += 1;
                            c.state.clear();
                            c.last.clear();
                            c.from = ChangesFrom::Beginning;
                            c.floor = 0;
                            break;
                        }
                        r => r.unwrap(),
                    };
                    // Now and then the consumer stops after one change,
                    // and resumes from its cursor (R-CDC-4).
                    let stop = (!page.changes.is_empty() && rng.chance(1, 5))
                        .then(|| rng.below(page.changes.len()));
                    let applied = &page.changes[..stop.map_or(page.changes.len(), |j| j + 1)];
                    for ch in applied {
                        assert!(
                            in_bounds(&ch.pk, &c.start, &c.end),
                            "{ctx}: change outside the filter"
                        );
                        assert!(
                            ch.ts > c.floor,
                            "{ctx}: step {step}: change at {} not after {}",
                            ch.ts,
                            c.floor
                        );
                        // The change is the record's state as committed at
                        // its timestamp, which changed it (R-CDC-2).
                        let then = state_at(&history, ch.ts).get("a", &ch.pk).unwrap();
                        assert_eq!(then, ch.record, "{ctx}: state at {}", ch.ts);
                        let before = state_at(&history, ch.ts - 1).get("a", &ch.pk).unwrap();
                        // The deletion of an expired record comes some time
                        // after its expiry (R-API-9).
                        let expired = || {
                            let mut past = history.iter().rev().filter(|(t, _)| *t < ch.ts);
                            let last = past.find_map(|(_, m)| m.get("a", &ch.pk).unwrap());
                            last.is_some_and(|r| expired_at(&r, ch.ts - 1))
                        };
                        assert!(
                            before != then
                                || (then.is_none() && expired())
                                || set_twice.contains(&(ch.ts, ch.pk.clone())),
                            "{ctx}: no change at {}",
                            ch.ts
                        );
                        if let Some(l) = c.last.insert(ch.pk.clone(), ch.ts) {
                            assert!(ch.ts > l, "{ctx}: {:?} out of commit order", ch.pk);
                        }
                        match &ch.record {
                            Some(r) => {
                                assert_eq!(r.pk, ch.pk, "{ctx}");
                                c.state.insert(ch.pk.clone(), r.clone());
                            }
                            None => {
                                c.state.remove(&ch.pk);
                            }
                        }
                    }
                    if let Some(j) = stop {
                        c.from = ChangesFrom::Cursor(page.changes[j].cursor.clone());
                        continue;
                    }
                    c.from = ChangesFrom::Cursor(page.cursor);
                    if let Some(w) = page.watermark {
                        for ch in &page.changes {
                            assert!(ch.ts <= w, "{ctx}: change above the watermark");
                        }
                        let want = view_at(&records(state_at(&history, w), &c.start, &c.end), w);
                        assert!(
                            view_at(&c.state, w) == want,
                            "{ctx}: step {step}: at watermark {w}, consumer {:?}, database {:?}",
                            c.state.keys().collect::<Vec<_>>(),
                            want.keys().collect::<Vec<_>>()
                        );
                        c.floor = w;
                        break;
                    }
                }
            }
        }
        eprintln!("{ctx}: {expiries} cursors expired");
        // With the writes over, every consumer catches up: it reaches a
        // watermark within a bounded number of pages, holding the
        // database's state there. One that started or restarted late may
        // not have reached one during the run.
        for c in &mut consumers {
            let mut pages = 0;
            loop {
                pages += 1;
                assert!(pages <= 10_000, "{ctx}: a consumer never caught up");
                let page = match db.changes(&ChangesRequest {
                    keyspace: "a".into(),
                    start: c.start.clone(),
                    end: c.end.clone(),
                    from: c.from.clone(),
                    limit: 100,
                    upto: None,
                }) {
                    Err(Error::CursorExpired) => {
                        assert!(expiries_possible, "{ctx}: expired within the retention");
                        c.state.clear();
                        c.last.clear();
                        c.from = ChangesFrom::Beginning;
                        c.floor = 0;
                        continue;
                    }
                    r => r.unwrap(),
                };
                for ch in &page.changes {
                    assert!(
                        ch.ts > c.floor,
                        "{ctx}: change at {} not after {}",
                        ch.ts,
                        c.floor
                    );
                    if let Some(l) = c.last.insert(ch.pk.clone(), ch.ts) {
                        assert!(ch.ts > l, "{ctx}: {:?} out of commit order", ch.pk);
                    }
                    match &ch.record {
                        Some(r) => c.state.insert(ch.pk.clone(), r.clone()),
                        None => c.state.remove(&ch.pk),
                    };
                }
                c.from = ChangesFrom::Cursor(page.cursor);
                if let Some(w) = page.watermark {
                    let want = view_at(&records(state_at(&history, w), &c.start, &c.end), w);
                    assert!(
                        view_at(&c.state, w) == want,
                        "{ctx}: caught up at watermark {w}"
                    );
                    break;
                }
            }
        }
    }
}

/// A keyspace without a feed refuses to be read, and a cursor works only
/// for the keyspace it came from.
// spec: R-CDC-4, R-CDC-5
#[test]
fn a_feed_read_checks_its_keyspace_and_cursor() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    let mut model = Model::new();
    setup(&db, &mut model);
    db.create_keyspace("c", &[]).unwrap();
    let req = |ks: &str, from: ChangesFrom| ChangesRequest {
        keyspace: ks.into(),
        start: Bound::Unbounded,
        end: Bound::Unbounded,
        from,
        limit: 10,
        upto: None,
    };
    assert!(matches!(
        db.changes(&req("b", ChangesFrom::Beginning)),
        Err(Error::InvalidArgument(_))
    ));
    let page = db.changes(&req("a", ChangesFrom::Beginning)).unwrap();
    assert!(matches!(
        db.changes(&req("c", ChangesFrom::Cursor(page.cursor.clone()))),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        db.changes(&req("a", ChangesFrom::Cursor(vec![1, 2, 3]))),
        Err(Error::InvalidArgument(_))
    ));
    db.changes(&req("a", ChangesFrom::Cursor(page.cursor)))
        .unwrap();
    // A cursor inside a round is checked field by field: a forged one
    // could otherwise claim a watermark for changes never sent.
    for pk in 0..3u64 {
        db.write_batch(&[WriteOp::Put {
            keyspace: "a".into(),
            pk: zeta_core::tuple![pk],
            value: vec![1],
            keys: None,
            cond: None,
            ttl_ms: None,
        }])
        .unwrap();
    }
    let mid = db
        .changes(&ChangesRequest {
            limit: 1,
            upto: None,
            ..req("a", ChangesFrom::Beginning)
        })
        .unwrap()
        .cursor;
    let u64_at = |c: &[u8], i: usize| u64::from_be_bytes(c[i..i + 8].try_into().unwrap());
    let set = |c: &mut Vec<u8>, i: usize, v: u64| c[i..i + 8].copy_from_slice(&v.to_be_bytes());
    let (upto, after_ts) = (u64_at(&mid, 13), u64_at(&mid, 29 + 10));
    assert!(
        after_ts <= upto && u64_at(&mid, 21) == upto,
        "a bootstrap's quiet is its W"
    );
    let forged: Vec<Vec<u8>> = vec![
        // An older format.
        [&[1u8][..], &mid[1..]].concat(),
        // Deletions left out past the round's timestamp.
        {
            let mut c = mid.clone();
            set(&mut c, 21, upto + 1);
            c
        },
        // Deletions left out of a round that is not a bootstrap.
        {
            let mut c = mid.clone();
            set(&mut c, 5, 1);
            c
        },
        // A last entry past the round's timestamp.
        {
            let mut c = mid.clone();
            set(&mut c, 13, after_ts - 1);
            set(&mut c, 21, 0);
            c
        },
        // A last entry before the round's start.
        {
            let mut c = mid.clone();
            set(&mut c, 5, after_ts);
            set(&mut c, 21, 0);
            c
        },
    ];
    for (i, c) in forged.into_iter().enumerate() {
        assert!(
            matches!(
                db.changes(&req("a", ChangesFrom::Cursor(c))),
                Err(Error::InvalidArgument(_))
            ),
            "forged cursor {i}"
        );
    }
    db.changes(&req("a", ChangesFrom::Cursor(mid))).unwrap();
    // A round ends where asked, if resolved there (R-CDC-3).
    let resolved = db.resolved_ts().unwrap();
    let ask = |upto| {
        db.changes(&ChangesRequest {
            upto: Some(upto),
            ..req("a", ChangesFrom::Beginning)
        })
    };
    assert!(matches!(ask(resolved + 1), Err(Error::NotResolved { .. })));
    let page = ask(resolved - 1).unwrap();
    assert_eq!(page.watermark, Some(resolved - 1));
    assert_eq!(page.resolved, resolved);
    // A start the range has not resolved gets no watermark (R-CDC-3).
    let resolved = db.resolved_ts().unwrap();
    for t in [resolved + 1, u64::MAX] {
        match db.changes(&req("a", ChangesFrom::Timestamp(t))) {
            Err(Error::NotResolved { resolved: r }) => assert_eq!(r, resolved),
            other => panic!("from {t}: {other:?}"),
        }
    }
    let page = db
        .changes(&req("a", ChangesFrom::Timestamp(resolved)))
        .unwrap();
    assert_eq!(page.watermark, Some(resolved));
    let none = ChangesRequest {
        limit: 0,
        ..req("a", ChangesFrom::Beginning)
    };
    assert!(matches!(db.changes(&none), Err(Error::InvalidArgument(_))));
}

/// A record created and deleted in one commit never changed: the feed
/// shows nothing at that commit, and keeps the record's older deletion
/// where it was (R-CDC-2).
// spec: R-CDC-1, R-CDC-2
#[test]
fn a_record_created_and_deleted_in_one_commit_is_no_change() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    setup(&db, &mut Model::new());
    let pk = Tuple(vec![Component::I64(7)]);
    let put = WriteOp::Put {
        keyspace: "a".into(),
        pk: pk.clone(),
        value: b"v".to_vec(),
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let del = WriteOp::Delete {
        keyspace: "a".into(),
        pk: pk.clone(),
        cond: None,
    };
    let feed = |from| {
        db.changes(&ChangesRequest {
            keyspace: "a".into(),
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            from,
            limit: 100,
            upto: None,
        })
        .unwrap()
    };
    let mut at = db.applied_index();
    let mut commit = |ops: Vec<WriteOp>, ms: u64| {
        at += 1;
        db.stamp_next(hlc::from_millis(ms));
        let out = db.write_txn_at(
            &Txn {
                conditions: Vec::new(),
                ops,
            },
            Some(at),
        );
        assert!(matches!(out, Ok(Ok(TxnOutcome::Committed(_)))), "{out:?}");
        db.commit_ts()
    };
    // Never there before, and once deleted before.
    let t0 = commit(vec![put.clone(), del.clone()], 1_000);
    assert!(feed(ChangesFrom::Timestamp(0)).changes.is_empty());
    commit(vec![put.clone()], 2_000);
    let deleted = commit(vec![del.clone()], 3_000);
    let t1 = commit(vec![put, del], 4_000);
    db.check_changes().unwrap();
    let page = feed(ChangesFrom::Timestamp(t0));
    let got: Vec<_> = page
        .changes
        .iter()
        .map(|c| (c.ts, c.record.is_none()))
        .collect();
    assert_eq!(
        got,
        vec![(deleted, true)],
        "the deletion stays at {deleted}"
    );
    assert_eq!(page.watermark, Some(t1));
}

/// The same holds for a cross-range transaction's part, indexed when it
/// is resolved.
// spec: R-CDC-1, R-CDC-2, R-TXN-10
#[test]
fn a_part_that_creates_and_deletes_a_record_is_no_change() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    setup(&db, &mut Model::new());
    let pk = zeta_core::tuple![7u64];
    let put = WriteOp::Put {
        keyspace: "a".into(),
        pk: pk.clone(),
        value: b"v".to_vec(),
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let del = WriteOp::Delete {
        keyspace: "a".into(),
        pk,
        cond: None,
    };
    let mut at = db.applied_index();
    let mut apply = |stamp: u64, op: BatchOp| {
        at += 1;
        db.stamp_next(stamp);
        db.apply_batch_from_at(&[op], &[], Some(at)).unwrap();
        db.commit_ts()
    };
    let t0 = apply(100, BatchOp::Write(put.clone()));
    let deleted = apply(200, BatchOp::Write(del.clone()));
    apply(
        300,
        BatchOp::Cross(CrossOp::Prepare {
            id: 5,
            anchor: 1,
            age: 1,
            part: Txn {
                conditions: Vec::new(),
                ops: vec![put, del],
            },
            participants: Vec::new(),
        }),
    );
    let t1 = apply(
        400,
        BatchOp::Cross(CrossOp::Resolve {
            id: 5,
            commit: true,
            at: 0,
            ts: 350,
        }),
    );
    db.check_changes().unwrap();
    let page = db
        .changes(&ChangesRequest {
            keyspace: "a".into(),
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            from: ChangesFrom::Timestamp(t0),
            limit: 100,
            upto: None,
        })
        .unwrap();
    let got: Vec<_> = page
        .changes
        .iter()
        .map(|c| (c.ts, c.record.is_none()))
        .collect();
    assert_eq!(
        got,
        vec![(deleted, true)],
        "the deletion stays at {deleted}"
    );
    assert_eq!(page.watermark, Some(t1));
}

/// A round that outlives the history window goes on at the oldest
/// timestamp still kept, and still ends exact at its watermark: a
/// bootstrap delivers the deletions of records it already sent, and so
/// does a round that is not a bootstrap (R-CDC-3, R-CDC-4).
// spec: R-CDC-1, R-CDC-3, R-CDC-4
#[test]
fn a_round_outlives_the_history_window() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    setup(&db, &mut Model::new());
    // The live primary keys after each commit.
    let history: std::cell::RefCell<Vec<(u64, BTreeSet<u64>)>> =
        std::cell::RefCell::new(vec![(0, BTreeSet::new())]);
    let mut at = db.applied_index();
    let mut apply = |ms: u64, pk: u64, live: bool| {
        at += 1;
        db.stamp_next(hlc::from_millis(ms));
        let op = if live {
            WriteOp::Put {
                keyspace: "a".into(),
                pk: zeta_core::tuple![pk],
                value: vec![1],
                keys: None,
                cond: None,
                ttl_ms: None,
            }
        } else {
            WriteOp::Delete {
                keyspace: "a".into(),
                pk: zeta_core::tuple![pk],
                cond: None,
            }
        };
        db.write_batch_at(&[op], Some(at)).unwrap();
        let mut history = history.borrow_mut();
        let mut now = history.last().unwrap().1.clone();
        if live {
            now.insert(pk);
        } else {
            now.remove(&pk);
        }
        history.push((db.commit_ts(), now));
    };
    let req = |from| ChangesRequest {
        keyspace: "a".into(),
        start: Bound::Unbounded,
        end: Bound::Unbounded,
        from,
        limit: 2,
        upto: None,
    };
    let mut state = BTreeSet::new();
    let read = |from: ChangesFrom, state: &mut BTreeSet<u64>| {
        let page = db.changes(&req(from)).unwrap();
        for c in &page.changes {
            let Component::U64(pk) = c.pk.0[0] else {
                panic!("a u64 key")
            };
            match c.record {
                Some(_) => state.insert(pk),
                None => state.remove(&pk),
            };
        }
        (page.watermark, ChangesFrom::Cursor(page.cursor))
    };
    for pk in 0..6 {
        apply(1_000 + pk, pk, true);
    }
    // A bootstrap sends some records; one of them is deleted, then the
    // history moves past the round's timestamp.
    let (w, mut from) = read(ChangesFrom::Beginning, &mut state);
    assert_eq!(w, None, "the round goes on");
    let sent = *state.first().unwrap();
    apply(2_000, sent, false);
    apply(60_000, 9, true);
    // A round that is not a bootstrap, the same way.
    for round in 0..2 {
        let w = loop {
            let (w, f) = read(from, &mut state);
            from = f;
            if let Some(w) = w {
                break w;
            }
        };
        let history = history.borrow();
        let i = history.partition_point(|h| h.0 <= w) - 1;
        assert_eq!(state, history[i].1, "round {round}: exact at {w}");
        drop(history);
        if round == 0 {
            assert!(!state.contains(&sent), "the deletion was delivered");
            for pk in 10..16 {
                apply(61_000 + pk, pk, true);
            }
            let (w, f) = read(from, &mut state);
            from = f;
            assert_eq!(w, None, "the round goes on");
            apply(62_000, *state.iter().rev().nth(1).unwrap(), false);
            apply(120_000, 20, true);
        }
    }
}

/// Delete markers older than the retention are purged, a bounded number
/// a second; a cursor or start that needs one gets `CursorExpired`, and
/// deletions within the retention stay.
// spec: R-CDC-5, R-LAT-3
#[test]
fn old_deletions_are_purged_and_old_cursors_expire() {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    setup(&db, &mut Model::new());
    let pk = |i: i64| Tuple(vec![Component::I64(i)]);
    let put = |i: i64| WriteOp::Put {
        keyspace: "a".into(),
        pk: pk(i),
        value: b"v".to_vec(),
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let del = |i: i64| WriteOp::Delete {
        keyspace: "a".into(),
        pk: pk(i),
        cond: None,
    };
    let feed = |from, limit| {
        db.changes(&ChangesRequest {
            keyspace: "a".into(),
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            from,
            limit,
            upto: None,
        })
    };
    let mut at = db.applied_index();
    let mut commit = |ops: Vec<WriteOp>, ms: u64| {
        at += 1;
        db.stamp_next(hlc::from_millis(ms));
        for r in db.write_batch_at(&ops, Some(at)).unwrap() {
            r.unwrap();
        }
        db.commit_ts()
    };
    const N: i64 = 3000;
    for c in 0..6 {
        commit(
            (c * 500..(c + 1) * 500).map(put).collect(),
            1_000 + c as u64,
        );
    }
    let before = db.commit_ts();
    // A bootstrap under way, its first page read before the deletions.
    let bootstrap = feed(ChangesFrom::Beginning, 1).unwrap().cursor;
    let dels: Vec<u64> = (0..6)
        .map(|c| {
            commit(
                (c * 500..(c + 1) * 500).map(del).collect(),
                2_000 + c as u64,
            )
        })
        .collect();
    let markers = db.delete_markers("a").unwrap();
    assert_eq!(markers, N as u64);
    // Within the retention, nothing is purged.
    let mut ms = 2_000 + DAY - 10_000;
    commit(vec![put(N)], ms);
    assert_eq!(db.delete_markers("a").unwrap(), markers);
    assert!(feed(ChangesFrom::Timestamp(before), 10).is_ok());
    // A day on, the first commit of a second purges at most 1024.
    ms += 20_000;
    commit(vec![put(N)], ms);
    let left = db.delete_markers("a").unwrap();
    assert!(left < markers && left >= markers - 1024, "{left}");
    let r = feed(ChangesFrom::Timestamp(before), 10);
    assert!(matches!(r, Err(Error::CursorExpired)), "{r:?}");
    // The purge stopped within the third commit's deletions: a start
    // just below it needs some it took, a start at it none.
    assert_eq!(left, markers - 1024);
    let r = feed(ChangesFrom::Timestamp(dels[2] - 1), 10);
    assert!(matches!(r, Err(Error::CursorExpired)), "{r:?}");
    assert!(feed(ChangesFrom::Timestamp(dels[2]), 10).is_ok());
    // Each commit goes on with some more than it could add, even within the
    // second.
    commit(vec![put(N)], ms + 1);
    let then = db.delete_markers("a").unwrap();
    assert!(then < left && left - then < 100, "{then}");
    // A deletion now is kept, and a purged key can come back.
    let kept_from = db.commit_ts();
    let kept = commit(vec![del(N), put(5)], ms + 2);
    for _ in 0..4 {
        ms += 1_000;
        commit(vec![put(N + 1)], ms);
    }
    assert_eq!(db.delete_markers("a").unwrap(), 1, "only the recent one");
    db.check_changes().unwrap();
    let page = feed(ChangesFrom::Timestamp(kept_from), 100).unwrap();
    let got: Vec<_> = page
        .changes
        .iter()
        .filter(|c| c.ts == kept)
        .map(|c| (c.pk.clone(), c.record.is_some()))
        .collect();
    assert_eq!(got, vec![(pk(5), true), (pk(N), false)]);
    // A round under way goes on at the oldest history kept, which still
    // held the markers while it was within the history window; past it,
    // the round has expired too.
    commit(vec![put(N + 1)], ms + 40_000);
    let r = feed(ChangesFrom::Cursor(bootstrap), 10);
    assert!(matches!(r, Err(Error::CursorExpired)), "{r:?}");
    // From the beginning, the live records alone.
    let page = feed(ChangesFrom::Beginning, 100).unwrap();
    assert_eq!(page.watermark, Some(db.resolved_ts().unwrap()));
    let live: Vec<_> = page.changes.iter().map(|c| c.pk.clone()).collect();
    assert_eq!(live, vec![pk(5), pk(N + 1)]);
}

/// The retention a commit purges by is the one its log entry carries:
/// an hour purges an hour-old deletion that the default day keeps.
// spec: R-CDC-5
#[test]
fn the_retention_comes_with_each_commit() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    setup(&db, &mut Model::new());
    let pk = |i: i64| Tuple(vec![Component::I64(i)]);
    let mut at = db.applied_index();
    let mut commit = |op: WriteOp, ms: u64, retention: u64| {
        at += 1;
        db.stamp_next(hlc::from_millis(ms));
        db.set_cdc_retention(retention);
        for r in db.write_batch_at(&[op], Some(at)).unwrap() {
            r.unwrap();
        }
    };
    let put = |i| WriteOp::Put {
        keyspace: "a".into(),
        pk: pk(i),
        value: b"v".to_vec(),
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    commit(put(1), 1_000, 0);
    commit(
        WriteOp::Delete {
            keyspace: "a".into(),
            pk: pk(1),
            cond: None,
        },
        2_000,
        0,
    );
    const HOUR: u64 = 60 * 60 * 1000;
    // Two hours on, the default day keeps it.
    commit(put(2), 2_000 + 2 * HOUR, 0);
    assert_eq!(db.delete_markers("a").unwrap(), 1);
    // An entry saying an hour purges it.
    commit(put(3), 2_000 + 2 * HOUR + 2_000, HOUR);
    assert_eq!(db.delete_markers("a").unwrap(), 0);
}

/// The purge keeps up with deletions however fast they come, and the
/// markers' sizes by the minute say what is kept: what a retention by size
/// goes by.
// spec: R-CDC-5
#[test]
fn the_purge_keeps_up_and_sizes_are_counted() {
    let vfs = SimVfs::new();
    let opts = DbOptions {
        memtable_bytes: 256 << 10,
        ..DbOptions::default()
    };
    let open = || Db::open(Arc::new(vfs.clone()), "state", opts.clone()).unwrap();
    let mut db = open();
    setup(&db, &mut Model::new());
    let mut at = db.applied_index();
    // A thousand records written and deleted a second, for two minutes, and
    // twenty seconds kept.
    let mut most = 0;
    for step in 0..120u64 {
        let pk = |i: u64| tuple![step * 1000 + i];
        for part in 0..2 {
            at += 1;
            db.stamp_next(hlc::from_millis(1_000 + step * 1_000 + part));
            db.set_cdc_retention(20_000);
            let op = |i| match part {
                0 => WriteOp::Put {
                    keyspace: "a".into(),
                    pk: pk(i),
                    value: vec![],
                    keys: None,
                    cond: None,
                    ttl_ms: None,
                },
                _ => WriteOp::Delete {
                    keyspace: "a".into(),
                    pk: pk(i),
                    cond: None,
                },
            };
            let ops: Vec<WriteOp> = (0..1000).map(op).collect();
            for r in db.write_batch_at(&ops, Some(at)).unwrap() {
                r.unwrap();
            }
        }
        most = most.max(db.delete_markers("a").unwrap());
        if step % 30 == 0 {
            db.check_changes().unwrap();
            db.checkpoint().unwrap();
            while db.background_work().unwrap() {}
            db = open();
            at = db.applied_index();
        }
    }
    db.check_changes().unwrap();
    assert!((20_000..24_000).contains(&most), "{most} markers kept");
    let sizes = db.marker_sizes().unwrap();
    let total: u64 = sizes.iter().map(|(_, n)| n).sum();
    let kept = db.delete_markers("a").unwrap();
    assert!(
        (kept * 50..kept * 200).contains(&total),
        "{total} for {kept}"
    );
}

/// A replica may commit a batch of nothing at any time, to note how far it
/// applied, and one may restart. Neither changes what it purges, or replicas
/// would keep different markers.
// spec: R-CDC-5, R-REPL-3
#[test]
fn replicas_purge_alike_whatever_happens_to_them() {
    let run = |empty_batches: bool, restart: bool| {
        let vfs = SimVfs::new();
        let mut db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
        setup(&db, &mut Model::new());
        let mut at = db.applied_index();
        let mut commit = |ops: &[WriteOp], ms: u64| {
            at += 1;
            db.stamp_next(hlc::from_millis(ms));
            db.set_cdc_retention(1_000);
            for r in db.write_batch_at(ops, Some(at)).unwrap() {
                r.unwrap();
            }
            at
        };
        let put = |i: u64| WriteOp::Put {
            keyspace: "a".into(),
            pk: tuple![i],
            value: vec![],
            keys: None,
            cond: None,
            ttl_ms: None,
        };
        let del = |i: u64| WriteOp::Delete {
            keyspace: "a".into(),
            pk: tuple![i],
            cond: None,
        };
        commit(&(0..5_000).map(put).collect::<Vec<_>>(), 1_000);
        commit(&(0..5_000).map(del).collect::<Vec<_>>(), 1_001);
        let last = commit(&[put(0)], 9_000);
        assert!(db.purge_behind());
        if empty_batches {
            for _ in 0..3 {
                db.write_batch_at(&[], Some(last)).unwrap();
            }
        }
        if restart {
            db.checkpoint().unwrap();
            while db.background_work().unwrap() {}
            drop(db);
            db = Db::open(Arc::new(vfs), "state", DbOptions::default()).unwrap();
            // As the next entry sets it.
            db.set_cdc_retention(1_000);
        }
        assert!(db.purge_behind());
        let kept = (db.delete_markers("a").unwrap(), db.marker_sizes().unwrap());
        // Entries that carry nothing but the time finish it, some at once.
        let mut entries = 0;
        let mut left = Vec::new();
        while db.purge_behind() {
            db.advance_at(None).unwrap();
            entries += 1;
            left.push(db.delete_markers("a").unwrap());
        }
        assert!(entries <= 4, "{entries}");
        assert_eq!(db.delete_markers("a").unwrap(), 0);
        db.check_changes().unwrap();
        (kept, left)
    };
    let undisturbed = run(false, false);
    assert_eq!(undisturbed, run(true, false));
    assert_eq!(undisturbed, run(false, true));
}
