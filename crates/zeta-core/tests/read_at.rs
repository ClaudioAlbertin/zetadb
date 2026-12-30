//! Reads at a commit timestamp (R-STOR-4, R-CONS-3): a group reads exactly
//! as it was at any timestamp it has resolved and still keeps history for,
//! and refuses the others.

mod common;

use common::*;
use std::sync::Arc;
use zeta_core::hlc;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

fn open(vfs: &SimVfs) -> Db {
    let opts = DbOptions {
        // Small memtables, so that flushes and compactions drop history.
        memtable_bytes: 16 << 10,
        ..DbOptions::default()
    };
    Db::open(Arc::new(vfs.clone()), "state", opts).unwrap()
}

/// The model as of timestamp `ts`: the last state committed at or below it.
fn state_at(history: &[(u64, Model)], ts: u64) -> &Model {
    let i = history.partition_point(|(t, _)| *t <= ts);
    assert!(i > 0, "no state at {ts}");
    &history[i - 1].1
}

/// Random writes at a wall clock that moves on by up to a second each,
/// with reads at random past timestamps checked against the states they
/// should see, through flushes and compactions that drop old versions.
// spec: R-STOR-4, R-CONS-2, R-CONS-3
#[test]
fn reads_at_a_timestamp_see_the_state_then() {
    for seed in seeds(20) {
        let mut rng = SimRng::new(seed);
        let ctx = format!("seed {seed}");
        let vfs = SimVfs::new();
        let db = open(&vfs);
        let mut model = Model::new();
        setup(&db, &mut model);
        let mut history = vec![(db.commit_ts(), model.clone())];
        let mut ms = 1_000_000u64;
        let mut at = db.applied_index();
        let mut expired = 0;
        for step in 0..200 {
            ms += rng.range(0, 1000);
            at += 1;
            db.stamp_next(hlc::from_millis(ms));
            if rng.chance(1, 4) {
                let t = txn(&mut rng);
                let a = db.write_txn_at(&t, Some(at)).unwrap();
                assert!(same_txn(&a, &model.apply_txn(&t)), "{ctx}");
            } else {
                let ops: Vec<WriteOp> = (0..rng.range(1, 4)).map(|_| write_op(&mut rng)).collect();
                for (g, op) in db.write_batch_at(&ops, Some(at)).unwrap().iter().zip(&ops) {
                    assert!(same(g, &model.apply(op)), "{ctx}");
                }
            }
            let ts = db.commit_ts();
            assert!(ts > history.last().unwrap().0, "{ctx}: timestamps grow");
            history.push((ts, model.clone()));
            assert_eq!(db.resolved_ts().unwrap(), ts, "{ctx}: nothing pending");
            if rng.chance(1, 8) {
                db.checkpoint().unwrap();
                while db.background_work().unwrap() {}
            }
            // A timestamp not resolved yet.
            match db.at(ts + 1) {
                Err(Error::NotResolved { resolved }) => assert_eq!(resolved, ts, "{ctx}"),
                Err(e) => panic!("{ctx}: {e}"),
                Ok(_) => panic!("{ctx}: read above the resolved timestamp"),
            }
            // Any timestamp since the first commit, between commits too.
            let floor = db.history_floor().unwrap();
            for _ in 0..2 {
                let lo = history[0].0;
                let t = rng.range(lo, ts + 1);
                match db.at(t) {
                    Ok(view) => {
                        assert!(t >= floor, "{ctx}: read below the floor");
                        assert_eq!(view.ts(), t);
                        if let Some(d) = records_diff(|r| view.scan(r), state_at(&history, t)) {
                            panic!("{ctx}: step {step}, at {t}: {d}");
                        }
                        // And with filters (R-API-12).
                        let req = scan_request(&mut rng);
                        let got = scan_paged_with(|r| view.scan(r), &req);
                        let want = state_at(&history, t).scan_all(&req);
                        assert!(same(&got, &want), "{ctx}: step {step}, at {t}: {req:?}");
                    }
                    Err(Error::SnapshotExpired) => {
                        assert!(t < floor, "{ctx}: refused above the floor");
                        expired += 1;
                    }
                    Err(e) => panic!("{ctx}: {e}"),
                }
            }
        }
        // The window is 30 s of a clock that moved about 100 s.
        assert!(expired > 0, "{ctx}: old timestamps expire");
        assert!(db.history_floor().unwrap() > history[0].0, "{ctx}");
    }
}

/// A replica that installs a snapshot holds no history below it: it reads
/// at the snapshot's commit timestamp and later, and refuses earlier ones
/// even after a restart.
// spec: R-STOR-4, R-CONS-2
#[test]
fn an_installed_snapshot_is_the_history_floor() {
    let mut rng = SimRng::new(3);
    let (src_vfs, dst_vfs) = (SimVfs::new(), SimVfs::new());
    let (src, dst) = (open(&src_vfs), open(&dst_vfs));
    let mut model = Model::new();
    setup(&src, &mut Model::new());
    setup(&dst, &mut model);
    let mut at = src.applied_index();
    for i in 0..40u64 {
        at += 1;
        src.stamp_next(hlc::from_millis(1_000 + i));
        let ops = vec![write_op(&mut rng)];
        let _ = src.write_batch_at(&ops, Some(at)).unwrap();
        let _ = model.apply(&ops[0]);
    }
    let c = src.commit_ts();
    let (index, data) = src.export_snapshot().unwrap();
    dst.import_snapshot(&data, index, 1).unwrap();
    for db in [dst, open(&dst_vfs)] {
        assert_eq!(db.commit_ts(), c);
        assert_eq!(
            db.history_floor().unwrap(),
            c,
            "the floor survives a restart"
        );
        assert!(matches!(db.at(c - 1), Err(Error::SnapshotExpired)));
        let view = db.at(c).unwrap();
        assert!(records_diff(|r| view.scan(r), &model).is_none());
        drop(view);
        db.checkpoint().unwrap();
        while db.background_work().unwrap() {}
    }
}

/// Every page of a scan reads the state of its first page, whatever is
/// written between pages, until the history it reads is gone.
// spec: R-CONS-2
#[test]
fn a_paged_scan_reads_one_snapshot() {
    for seed in seeds(20) {
        let mut rng = SimRng::new(seed);
        let ctx = format!("seed {seed}");
        let db = open(&SimVfs::new());
        let mut model = Model::new();
        setup(&db, &mut model);
        let mut ms = 1_000_000u64;
        let mut at = db.applied_index();
        let mut write = |db: &Db, model: &mut Model, rng: &mut SimRng, ms: u64| {
            at += 1;
            db.stamp_next(hlc::from_millis(ms));
            let ops: Vec<WriteOp> = (0..rng.range(1, 4)).map(|_| write_op(rng)).collect();
            for (g, op) in db.write_batch_at(&ops, Some(at)).unwrap().iter().zip(&ops) {
                assert!(same(g, &model.apply(op)));
            }
        };
        for _ in 0..60 {
            ms += 10;
            write(&db, &mut model, &mut rng, ms);
        }
        for ks in model.keyspace_names() {
            let mut req = ScanRequest {
                keyspace: ks.clone(),
                index: None,
                start: std::ops::Bound::Unbounded,
                end: std::ops::Bound::Unbounded,
                reverse: rng.chance(1, 2),
                limit: 2,
                cursor: None,
                filters: vec![],
            };
            let want = model.scan_all(&req);
            let mut got = Vec::new();
            loop {
                let page = db.scan(&req).unwrap();
                got.extend(page.items);
                // Writes, flushes and compactions between pages.
                for _ in 0..rng.range(0, 4) {
                    ms += 10;
                    write(&db, &mut model, &mut rng, ms);
                }
                if rng.chance(1, 4) {
                    db.checkpoint().unwrap();
                    while db.background_work().unwrap() {}
                }
                match page.cursor {
                    None => break,
                    Some(c) => req.cursor = Some(c),
                }
            }
            assert!(same(&Ok(got), &want), "{ctx}: {ks}");
        }
        // A cursor older than the history kept expires.
        let req = ScanRequest {
            keyspace: model.keyspace_names()[0].clone(),
            index: None,
            start: std::ops::Bound::Unbounded,
            end: std::ops::Bound::Unbounded,
            reverse: false,
            limit: 1,
            cursor: None,
            filters: vec![],
        };
        let Some(cursor) = db.scan(&req).unwrap().cursor else {
            continue;
        };
        for _ in 0..40 {
            ms += 1_000;
            write(&db, &mut model, &mut rng, ms);
            db.checkpoint().unwrap();
            while db.background_work().unwrap() {}
        }
        let late = ScanRequest {
            cursor: Some(cursor),
            ..req
        };
        assert!(
            matches!(db.scan(&late), Err(Error::SnapshotExpired)),
            "{ctx}: an old cursor expires"
        );
    }
}

/// A scan's snapshot held by its pages keeps its history past the plain
/// window, for as long as pages keep coming; it lapses once the scan
/// sits idle too long, and after an hour in any case. A snapshot nobody
/// holds expires as before.
// spec: R-CONS-2, R-STOR-4 (E-0152)
#[test]
fn a_held_snapshot_outlives_the_history_window() {
    let mut rng = SimRng::new(7);
    let db = open(&SimVfs::new());
    let mut model = Model::new();
    setup(&db, &mut model);
    let mut ms = 1_000_000u64;
    let mut at = db.applied_index();
    let mut write = |db: &Db, model: &mut Model, rng: &mut SimRng, ms: u64| {
        at += 1;
        db.stamp_next(hlc::from_millis(ms));
        let ops: Vec<WriteOp> = (0..rng.range(1, 4)).map(|_| write_op(rng)).collect();
        for (g, op) in db.write_batch_at(&ops, Some(at)).unwrap().iter().zip(&ops) {
            assert!(same(g, &model.apply(op)));
        }
        db.checkpoint().unwrap();
        while db.background_work().unwrap() {}
    };
    for _ in 0..20 {
        ms += 10;
        write(&db, &mut model, &mut rng, ms);
    }
    let held = db.commit_ts();
    let unheld = held - 1;
    let state = model.clone();
    let now = |ms: u64| hlc::from_millis(ms);
    assert!(db.hold_snapshot(held, now(ms)));
    // Pages every 20 s for ten minutes keep it.
    for _ in 0..30 {
        for _ in 0..20 {
            ms += 1_000;
            write(&db, &mut model, &mut rng, ms);
        }
        assert!(db.hold_snapshot(held, now(ms)), "renewed");
        let view = db.at(held).expect("held snapshot readable");
        for ks in state.keyspace_names() {
            let req = ScanRequest {
                keyspace: ks.clone(),
                index: None,
                start: std::ops::Bound::Unbounded,
                end: std::ops::Bound::Unbounded,
                reverse: false,
                limit: 1_000,
                cursor: None,
                filters: vec![],
            };
            let got = view.scan(&req).unwrap();
            let want = state.scan_all(&req).unwrap();
            assert!(got.cursor.is_none(), "{ks}: one page");
            assert_eq!(got.items, want, "{ks}");
        }
    }
    assert!(
        matches!(db.at(unheld), Err(Error::SnapshotExpired)),
        "a snapshot nobody holds expires"
    );
    // Idle for longer than a hold lasts: it lapses.
    for _ in 0..100 {
        ms += 1_000;
        write(&db, &mut model, &mut rng, ms);
    }
    assert!(matches!(db.at(held), Err(Error::SnapshotExpired)));
    assert!(!db.hold_snapshot(held, now(ms)), "too old to hold again");

    // Held at most an hour, however often renewed.
    let held = db.commit_ts();
    assert!(db.hold_snapshot(held, now(ms)));
    for _ in 0..(3_600 / 30 + 5) {
        ms += 30_000;
        write(&db, &mut model, &mut rng, ms);
        db.hold_snapshot(held, now(ms));
    }
    assert!(matches!(db.at(held), Err(Error::SnapshotExpired)));
}

/// The history, and how long a scan's snapshot is held, are the ones set.
// spec: R-CONS-2, R-K8S-4
#[test]
fn history_is_kept_as_long_as_set() {
    let opts = DbOptions {
        memtable_bytes: 16 << 10,
        history_ms: 100_000,
        scan_idle_ms: 5_000,
        scan_max_ms: 8_000,
        ..DbOptions::default()
    };
    let db = Db::open(Arc::new(SimVfs::new()), "state", opts).unwrap();
    setup(&db, &mut Model::new());
    let mut at = db.applied_index();
    let mut write = |ms: u64| {
        at += 1;
        db.stamp_next(hlc::from_millis(ms));
        let op = WriteOp::Put {
            keyspace: "a".into(),
            pk: tuple![1u64],
            value: ms.to_be_bytes().to_vec(),
            keys: None,
            cond: None,
            ttl_ms: None,
        };
        db.write_batch_at(&[op], Some(at))
            .unwrap()
            .remove(0)
            .unwrap();
        db.checkpoint().unwrap();
        while db.background_work().unwrap() {}
        db.commit_ts()
    };
    let first = write(1_000_000);
    write(1_099_000);
    assert!(db.at(first).is_ok(), "within the history");
    write(1_102_000);
    assert!(matches!(db.at(first), Err(Error::SnapshotExpired)));
    // A scan of eight seconds in all, each page holding for five.
    let scan = db.commit_ts();
    let now = |ms| hlc::from_millis(ms);
    assert!(db.hold_snapshot(scan, now(1_102_000)));
    assert!(db.hold_snapshot(scan, now(1_109_999)));
    assert!(!db.hold_snapshot(scan, now(1_110_001)), "past its age");
}
