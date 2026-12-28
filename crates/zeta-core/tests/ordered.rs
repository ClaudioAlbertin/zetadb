//! What an ordered group asks of the engine (`Db::begin_order`,
//! proposals/ordered-groups.md): the cases that the simulation
//! in zeta-replica does not reach. `ZETA_SEED=n` reproduces a randomized run;
//! `ZETA_TEST_SCALE=k` runs k times as many.

mod common;

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use common::seeds;
use zeta_core::limits::{MAX_BATCH_OPS, SESSION_WINDOW};
use zeta_core::lsm::Lsm;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::workers::{Piece, Workers};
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

/// The number of the only keyspace.
const SHARD: u32 = layout::FIRST_SHARD;

fn origin(session: u128, seq: u64) -> Origin {
    Origin {
        shard: SHARD,
        session,
        seq,
    }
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
    run_txn(db, ts, &put(pk, ttl_ms));
}

/// Alone, after whatever is on the same records.
fn run_txn(db: &Db, ts: u64, txn: &Txn) {
    let outcome = run_one(db, ts, txn, None);
    assert!(matches!(outcome, TxnOutcome::Committed(_)), "{outcome:?}");
}

fn run_one(db: &Db, ts: u64, txn: &Txn, origin: Option<Origin>) -> TxnOutcome {
    let job = Job {
        ts,
        txn: Arc::new(txn.clone()),
        keys: [].into(),
        unheld: false,
        todo: Todo::Run(origin.map(Into::into)),
    };
    match db.run_batch(vec![job]).unwrap().pop() {
        Some(Did::Ran(o)) => o,
        _ => panic!("it ran"),
    }
}

/// Runs the pieces one after another, in any order.
struct Shuffled(Mutex<SimRng>);

impl Workers for Shuffled {
    fn width(&self) -> usize {
        4
    }

    fn least(&self) -> usize {
        2
    }

    fn run(&self, mut all: Vec<Piece>) {
        let mut rng = self.0.lock().unwrap();
        while !all.is_empty() {
            let i = rng.range(0, all.len() as u64) as usize;
            all.swap_remove(i)();
        }
    }
}

// spec: R-API-9, R-LAT-3
#[test]
fn the_commit_timestamp_waits_for_expired_records() {
    let db = open();
    db.begin_order(None).unwrap();
    let all = MAX_BATCH_OPS as u64 + 10;
    for pk in 0..all {
        run(&db, at(100 + pk), pk, Some(all + 1_000));
    }
    let end = at(3 * all + 5_000);
    db.settle(end, None).unwrap();
    // Not all at once, and nobody is told that the rest has settled.
    let first = db.commit_ts();
    assert!(first < end, "{first}");
    db.check_expiries().unwrap();
    db.settle(end, None).unwrap();
    assert_eq!(db.commit_ts(), end);
    db.check_expiries().unwrap();
    db.check_changes().unwrap();
}

// spec: R-API-6
#[test]
fn a_late_reply_does_not_replace_a_later_one() {
    let db = open();
    db.register_session_at(SHARD, 9, None).unwrap();
    db.begin_order(None).unwrap();
    let origin = |seq| origin(9, seq);
    let outcome = |version| TxnOutcome::Committed(vec![WriteOutcome::Written { version }]);
    let (old, new) = (origin(1), origin(1 + SESSION_WINDOW));
    db.remember(new, &outcome(2)).unwrap();
    db.remember(old, &outcome(1)).unwrap();
    let kept = db.replied(new).unwrap();
    assert_eq!(kept, Some(Ok(outcome(2))));
    // What the older one was is not known any more, but it does not run.
    assert!(matches!(db.replied(old).unwrap(), Some(Err(_))));
}

/// The keyspace was created, and the group had yet to hear of it. The request
/// comes again until it has.
// spec: R-API-6, R-PART-6
#[test]
fn a_reply_that_a_keyspace_is_missing_is_not_kept() {
    let db = open();
    db.register_session_at(SHARD, 9, None).unwrap();
    db.begin_order(None).unwrap();
    let missing = |k: &str| {
        let e = Error::KeyspaceNotFound(k.into());
        TxnOutcome::Aborted(vec![(TxnPart::Op(0), e)])
    };
    db.remember(origin(9, 1), &missing("later")).unwrap();
    assert_eq!(db.replied(origin(9, 1)).unwrap(), None);
    let mut txn = put(1, None);
    let WriteOp::Put { keyspace, .. } = &mut txn.ops[0] else {
        panic!("a put");
    };
    *keyspace = "later".into();
    let ran = run_one(&db, at(100), &txn, Some(origin(9, 2)));
    assert_eq!(ran, missing("later"));
    assert_eq!(db.replied(origin(9, 2)).unwrap(), None);
}

// spec: R-REPL-1, R-STOR-3
#[test]
fn a_snapshot_has_what_is_not_settled() {
    let db = open();
    db.begin_order(None).unwrap();
    run(&db, at(100), 1, None);
    db.settle(at(150), Some(5)).unwrap();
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

/// A group whose order stands still, as for a group without a leader, goes on
/// with transactions on other records. What was there before them is needed
/// until it settles, however far the groups beside it are by then.
// spec: R-STOR-4, R-CONS-4, R-REPL-3
#[test]
fn history_is_kept_until_it_settles() {
    let vfs = Arc::new(SimVfs::new());
    let store = Arc::new(Lsm::open(vfs, "db", DbOptions::default()).unwrap());
    let open = |group| {
        let db = Db::open_group(store.clone(), group).unwrap();
        db.create_keyspace(KS, &[IndexDef::new("u", true)]).unwrap();
        db.begin_order(None).unwrap();
        db
    };
    let (db, other) = (open(1), open(2));
    let mut unique = put(1, None);
    if let WriteOp::Put { keys, .. } = &mut unique.ops[0] {
        *keys = Some(vec![IndexKey::new("u", tuple![5u64])]);
    }
    run_txn(&db, at(100), &unique);
    db.settle(at(150), Some(5)).unwrap();
    let gone = Txn {
        conditions: Vec::new(),
        ops: vec![WriteOp::Delete {
            keyspace: KS.into(),
            pk: tuple![1u64],
            cond: None,
        }],
    };
    run_txn(&db, at(200), &gone);
    let holds = |now: u64| {
        other.settle(at(now), Some(now)).unwrap();
        // One flush drops what it has several versions of, a merge the rest.
        for i in 0..8 {
            run(&other, at(now + 1 + i), i, None);
            store.freeze(store.durable_tag() + 1);
            while store.background_work().unwrap() {}
        }
        let old = store.read().at(at(150));
        let ks = db.catalog().get(KS).unwrap().id;
        old.get(&zeta_core::layout::record_key(ks, &tuple![1u64].encode()))
    };
    assert!(holds(3_600_000).unwrap().is_some());
    let get = |ts| db.as_of(ts).unwrap().get(KS, &tuple![1u64]).unwrap();
    assert_eq!(
        db.at(at(150))
            .unwrap()
            .get(KS, &tuple![1u64])
            .unwrap()
            .map(|r| r.version),
        Some(at(100))
    );
    assert_eq!(get(at(200)), None);
    let holder = |ts| db.holder_at(ts, KS, "u", &tuple![5u64]).unwrap();
    assert_eq!(
        (holder(at(150)), holder(at(200))),
        (Some(tuple![1u64]), None)
    );
    // Then it may go.
    db.settle(at(3_600_000), Some(6)).unwrap();
    assert!(holds(7_200_000).unwrap().is_none());
}

/// A replica that is behind gets a change that has not settled to a record
/// which was gone before: it must not go on showing what it had.
// spec: R-REPL-3, R-CONS-3
#[test]
fn a_snapshot_says_what_was_gone_before_a_change_that_is_not_settled() {
    let open = || {
        let vfs = Arc::new(SimVfs::new());
        let store = Arc::new(Lsm::open(vfs, "db", DbOptions::default()).unwrap());
        let db = Db::open_group(store.clone(), 1).unwrap();
        db.create_keyspace(KS, &[]).unwrap();
        db.begin_order(None).unwrap();
        run(&db, at(100), 1, None);
        db.settle(at(150), Some(5)).unwrap();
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
    run_txn(&db, at(200), &gone);
    db.settle(at(250), Some(6)).unwrap();
    // Nobody reads as of the deletion any more, so its trace may go.
    run(&db, at(300), 1, None);
    let index = db.pin_snapshot(0).unwrap();
    let c = db.snapshot_chunk(index, None, usize::MAX).unwrap().unwrap();
    store.freeze(store.durable_tag() + 1);
    while store.background_work().unwrap() {}
    let mut stage = to.begin_snapshot_stage(index, 1).unwrap();
    to.append_snapshot_chunk(&mut stage, &c.data, true).unwrap();
    assert!(to.install_snapshot_stage(stage).unwrap().is_none());
    for db in [&db, &to] {
        let get = |ts| db.as_of(ts).unwrap().get(KS, &pk).unwrap();
        assert_eq!(get(at(250)), None);
        assert_eq!(get(at(300)).map(|r| r.version), Some(at(300)));
    }
}

// spec: R-API-9
#[test]
fn ordering_begins_once_expired_records_are_gone() {
    let db = open();
    db.stamp_next(at(100));
    let o = db.write_txn_at(&put(1, Some(50)), Some(1)).unwrap();
    assert!(matches!(o, Ok(TxnOutcome::Committed(_))));
    // Registering a session deletes nothing, whatever has expired.
    db.stamp_next(at(200));
    db.register_session_at(SHARD, 9, Some(2)).unwrap();
    assert!(!db.begin_order(Some(3)).unwrap());
    assert!(!db.ordered());
    assert_eq!(db.applied_index(), 3);
    db.advance_at(Some(4)).unwrap();
    assert!(db.begin_order(Some(5)).unwrap());
    db.settle(at(300), Some(6)).unwrap();
    // Writes that were on their way are refused, not lost sight of.
    assert!(db.write_txn_at(&put(2, None), Some(7)).unwrap().is_err());
    assert_eq!((db.applied_index(), db.commit_ts()), (7, at(300)));
}

// spec: R-REPL-3
#[test]
fn a_snapshot_may_be_behind_what_it_replaces() {
    let (db, vfs) = (open(), SimVfs::new());
    db.begin_order(None).unwrap();
    run(&db, at(100), 1, None);
    db.settle(at(150), Some(5)).unwrap();
    let (index, data) = db.export_snapshot().unwrap();
    let open = || Db::open(Arc::new(vfs.clone()), "db", DbOptions::default()).unwrap();
    let to = open();
    to.begin_order(None).unwrap();
    to.settle(at(900), Some(4)).unwrap();
    to.import_snapshot(&data, index, 1).unwrap();
    assert_eq!(to.commit_ts(), at(150));
    // Merged with what the snapshot left, as time still lies behind.
    for i in 0..20 {
        to.settle(at(160 + i), Some(6 + i)).unwrap();
        to.checkpoint().unwrap();
        while to.background_work().unwrap() {}
    }
    drop(to);
    let to = open();
    assert_eq!((to.applied_index(), to.commit_ts()), (25, at(179)));
}

/// A replica that ran transactions before the sender of its snapshot did runs
/// them again, each as if none of them had happened yet.
// spec: R-CONS-2, R-CDC-1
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
            let db = Db::open_group(s.clone(), 1).unwrap();
            db.create_keyspace(KS, &[IndexDef::new("u", true)]).unwrap();
            db.begin_order(None).unwrap();
            run(&db, at(100), 0, None);
            db.settle(at(150), Some(5)).unwrap();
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
            run_txn(db, *ts, t);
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
    let mut stage = to.begin_snapshot_stage(index, 2).unwrap();
    // In many chunks.
    while !stage.is_done() {
        let c = from.snapshot_chunk(index, stage.after(), 64);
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
    to.settle(at(300), Some(6)).unwrap();
    to.check_changes().unwrap();
}

// spec: R-REPL-3
#[test]
fn a_chunk_is_bounded_however_many_versions_a_record_has() {
    let open = || {
        let db = open();
        db.begin_order(None).unwrap();
        run(&db, at(100), 0, None);
        db.settle(at(150), Some(5)).unwrap();
        db
    };
    let (from, to) = (open(), open());
    let versions = 200;
    for i in 0..versions {
        run_txn(&from, at(200 + i), &put(1, None));
    }
    let index = from.pin_snapshot(0).unwrap();
    let mut stage = to.begin_snapshot_stage(index, 2).unwrap();
    let mut chunks = 0;
    while !stage.is_done() {
        let c = from.snapshot_chunk(index, stage.after(), 1000).unwrap();
        let c = c.expect("pinned");
        assert!(c.data.len() < 2000, "{} bytes", c.data.len());
        to.append_snapshot_chunk(&mut stage, &c.data, c.done)
            .unwrap();
        chunks += 1;
    }
    assert!(chunks > 5);
    assert!(to.install_snapshot_stage(stage).unwrap().is_none());
    let all = |db: &Db| db.export_snapshot().unwrap().1.len();
    assert!(all(&to) >= all(&from), "every version arrived");
    to.settle(at(500), Some(6)).unwrap();
    to.check_changes().unwrap();
}

// spec: R-API-6
#[test]
fn the_session_used_least_recently_is_forgotten() {
    let db = open();
    let max = zeta_core::limits::MAX_SESSIONS as u128;
    for id in 0..max {
        db.register_session_at(SHARD, id, None).unwrap();
    }
    // The second is used after the first was used again.
    let touch = |ids: Vec<u128>| {
        let all: Vec<Origin> = ids.into_iter().map(|id| origin(id, 0)).collect();
        db.touch_sessions(&all);
    };
    touch(vec![0, 1, 0, max + 7]);
    touch((3..max).collect());
    let gone = |id| {
        let o = origin(id, 1);
        let put = put(1, None);
        let all = db.write_batch_from_at(&put.ops, &[Some(o)], None).unwrap();
        matches!(all[0], Err(Error::SessionExpired))
    };
    for (i, id) in [2, 1, 0].into_iter().enumerate() {
        db.register_session_at(SHARD, max + i as u128, None)
            .unwrap();
        assert_eq!(db.sessions(), max as usize);
        assert!(gone(id), "{id}");
    }
    // Nothing is left of them to store.
    db.store_sessions().unwrap();
    assert_eq!(db.sessions(), max as usize);
    assert!(!gone(3));
}

/// A transaction that creates a record and deletes it again leaves the change
/// feed as it was: what it shows of the record is the deletion before.
// spec: R-CDC-1, R-CDC-2, R-TXN-10
#[test]
fn creating_and_deleting_a_record_at_once_is_no_change() {
    let db = open();
    db.begin_order(None).unwrap();
    let delete = WriteOp::Delete {
        keyspace: KS.into(),
        pk: tuple![7u64],
        cond: None,
    };
    let ops = |ops| Txn {
        conditions: Vec::new(),
        ops,
    };
    run(&db, at(100), 7, None);
    db.settle(at(100), None).unwrap();
    run_txn(&db, at(200), &ops(vec![delete.clone()]));
    let mut both = put(7, None);
    both.ops.push(delete);
    run_txn(&db, at(300), &both);
    db.settle(at(400), None).unwrap();
    db.check_changes().unwrap();
    let page = db
        .changes(&ChangesRequest {
            keyspace: KS.into(),
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            from: ChangesFrom::Timestamp(at(100)),
            limit: 100,
            upto: None,
        })
        .unwrap();
    let seen = page.changes.iter().map(|c| (c.ts, c.record.is_none()));
    assert_eq!(seen.collect::<Vec<_>>(), [(at(200), true)]);
    assert_eq!(page.watermark, Some(at(400)));
}

/// A new time to live counts from the transaction's place, however late the
/// transaction runs, and takes the place of the one before.
// spec: R-API-10, R-API-9, R-TXN-10
#[test]
fn a_new_time_to_live_counts_from_the_place() {
    let db = open();
    db.begin_order(None).unwrap();
    run(&db, at(1_000), 1, Some(100));
    let renew = WriteOp::SetTtl {
        keyspace: KS.into(),
        pk: tuple![1u64],
        ttl_ms: Some(500),
        cond: None,
    };
    let renew = Txn {
        conditions: Vec::new(),
        ops: vec![renew],
    };
    // A later one on another record has run by then.
    run(&db, at(2_000), 2, None);
    run_txn(&db, at(1_050), &renew);
    let expiry = |ts| {
        let r = db.as_of(ts).unwrap().get(KS, &tuple![1u64]).unwrap();
        r.map(|r| (r.version, r.expires_at_ms.unwrap()))
    };
    let begin = hlc::millis(at(0));
    assert_eq!(expiry(at(1_060)), Some((at(1_000), begin + 1_550)));
    assert!(expiry(at(1_549)).is_some());
    assert!(expiry(at(1_550)).is_none());
    db.settle(at(2_000), None).unwrap();
    db.check_expiries().unwrap();
}

/// Transactions that run in one go may come in any order of their places. What
/// the change feed's markers take is counted whichever comes last.
// spec: R-CDC-5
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
        let jobs = all.iter().map(|(ts, txn)| Job {
            ts: *ts,
            txn: Arc::new(txn.clone()),
            keys: [].into(),
            unheld: false,
            todo: Todo::Run(None),
        });
        db.run_batch(jobs.collect()).unwrap();
    };
    run(vec![(100, put(1))]);
    run(vec![(110, delete(1))]);
    run(vec![(120, put(1)), (105, put(2))]);
    db.settle(at(130), Some(1)).unwrap();
    db.check_changes().unwrap();
}

/// Running transactions in one go leaves exactly what running them one by one
/// leaves: change feed, markers, replies, expiries and history included. So does
/// storing what some of them came to when tried. They may share records, and may
/// be on several cores, in any order.
// spec: R-CDC-2, R-API-6, R-API-9, R-PERF-4
#[test]
fn running_together_is_running_one_by_one() {
    let (mut aborted, mut deleted, mut kept, mut shared, mut expired) = (0, 0, 0, 0, 0);
    for seed in seeds(300) {
        let mut rng = SimRng::new(seed);
        let open_at = |seed| {
            let store = Arc::new(Lsm::open(
                Arc::new(SimVfs::new()),
                "s",
                DbOptions::default(),
            ));
            let store = Arc::new(Arc::into_inner(store).unwrap().unwrap());
            if let Some(seed) = seed {
                store.set_workers(Arc::new(Shuffled(Mutex::new(SimRng::new(seed)))));
            }
            let db = Db::open_group(store, 1).unwrap();
            db.create_keyspace(KS, &[IndexDef::new("u", true)]).unwrap();
            db.register_session_at(SHARD, 9, None).unwrap();
            db.begin_order(None).unwrap();
            db
        };
        let (a, b) = (open_at(Some(seed)), open_at(None));
        let records = [4, 30, 200][rng.range(0, 3) as usize];
        let most = [6, 150][rng.range(0, 2) as usize];
        let mut now = 100;
        let mut from = ChangesFrom::Beginning;
        for round in 1..=12 {
            let mut all: Vec<(u64, Txn, Option<Origin>, Vec<u64>)> = Vec::new();
            // Of which nobody had the unique keys they name.
            let mut unheld = Vec::new();
            for _ in 0..rng.range(1, most) {
                now += rng.range(1, 20);
                let (mut keys, mut unique) = (Vec::new(), Vec::new());
                let ops = (0..rng.range(1, 5)).map(|_| {
                    let r = rng.range(0, records);
                    keys.push(r);
                    let (keyspace, pk) = (KS.into(), tuple![r]);
                    if rng.chance(2, 5) {
                        return WriteOp::Delete {
                            keyspace,
                            pk,
                            cond: None,
                        };
                    }
                    // Mostly its own, sometimes one that another has.
                    let u = if rng.chance(1, 5) {
                        rng.range(0, records)
                    } else {
                        r
                    };
                    let index = rng.chance(1, 3);
                    unique.extend(index.then_some(u));
                    WriteOp::Put {
                        keyspace,
                        pk,
                        value: rng.bytes(1),
                        keys: index.then(|| vec![IndexKey::new("u", tuple![u])]),
                        cond: rng.chance(1, 5).then_some(Condition::NotExists),
                        ttl_ms: rng.chance(1, 10).then(|| rng.range(1, 900)),
                    }
                });
                let txn = Txn {
                    conditions: Vec::new(),
                    ops: ops.collect(),
                };
                // As `zeta_replica::order` does: who has a unique key may be up
                // to an earlier one on it or on that record, so it waits for
                // the next batch.
                let mut free = true;
                for u in &unique {
                    let found = b.holder_at(at(now), KS, "u", &tuple![*u]).unwrap();
                    free &= found.is_none();
                    keys.extend(found.map(|pk| Tuple::first_u64(&pk.encode()).unwrap()));
                    keys.push(1_000 + u);
                }
                let about = |k: &u64| all.iter().any(|(.., of)| of.contains(k));
                if !unique.is_empty() && keys.iter().any(about) {
                    continue;
                }
                let seq = rng.range(0, 3 * SESSION_WINDOW);
                let origin = rng.chance(3, 10).then_some(origin(9, seq));
                all.push((at(now), txn, origin, keys));
                unheld.push(free);
            }
            let mut seen = BTreeMap::new();
            for (i, (.., keys)) in all.iter().enumerate() {
                let before = keys.iter().filter_map(|k| seen.insert(*k, i));
                shared += usize::from(before.filter(|b| *b != i).count() > 0);
            }
            let want: Vec<TxnOutcome> = all
                .iter()
                .map(|(ts, txn, origin, _)| run_one(&b, *ts, txn, *origin))
                .collect();
            // Some that share nothing are tried before, and stored with the
            // others. Whether what they came to is still there varies.
            let job = |i: usize, todo| {
                let (ts, txn, _, keys): &(u64, Txn, Option<Origin>, Vec<u64>) = &all[i];
                Job {
                    ts: *ts,
                    txn: Arc::new(txn.clone()),
                    keys: keys[..].into(),
                    unheld: unheld[i],
                    todo,
                }
            };
            let alone = |i: usize| {
                let (.., origin, keys) = &all[i];
                let mut others = all.iter().enumerate().filter(|(k, _)| *k != i);
                origin.is_none() && !others.any(|(_, (.., o))| o.iter().any(|k| keys.contains(k)))
            };
            let first = (0..all.len()).filter(|i| alone(*i) && rng.chance(1, 2));
            let first: Vec<usize> = first.collect();
            let tried = a.run_batch(first.iter().map(|i| job(*i, Todo::Try)).collect());
            let tried = first.iter().zip(tried.unwrap()).map(|(i, did)| match did {
                Did::Tried(o, t) => (*i, (o, t.filter(|_| rng.chance(4, 5)))),
                _ => panic!("it was tried"),
            });
            let mut tried: BTreeMap<usize, (TxnOutcome, Option<Tried>)> = tried.collect();
            let todo = (0..all.len()).filter_map(|i| {
                Some(match tried.get_mut(&i) {
                    None => job(i, Todo::Run(all[i].2.map(Into::into))),
                    Some((TxnOutcome::Committed(_), t)) => {
                        kept += usize::from(t.is_some());
                        job(i, Todo::Do(t.take()))
                    }
                    Some(_) => return None,
                })
            });
            let todo: Vec<Job> = todo.collect();
            let mut ran = a.run_batch(todo).unwrap().into_iter();
            let got: Vec<TxnOutcome> = (0..all.len())
                .map(|i| match tried.get(&i) {
                    Some((o, _)) => {
                        if let TxnOutcome::Committed(_) = o {
                            assert!(matches!(ran.next(), Some(Did::Done)));
                        }
                        o.clone()
                    }
                    None => match ran.next() {
                        Some(Did::Ran(o)) => o,
                        _ => panic!("it ran"),
                    },
                })
                .collect();
            assert_eq!(got, want, "seed {seed}");
            aborted += got
                .iter()
                .filter(|o| matches!(o, TxnOutcome::Aborted(_)))
                .count();
            for db in [&a, &b] {
                db.settle(at(now), Some(round)).unwrap();
                db.check_changes().unwrap();
                db.check_expiries().unwrap();
            }
            // Every state in between is there to read (R-CONS-3).
            for (ts, ..) in &all {
                let ts = *ts - rng.range(0, 2);
                let [x, y] = [&a, &b].map(|db| {
                    let at = db.as_of(ts).unwrap();
                    (0..records.min(30))
                        .map(|r| at.get(KS, &tuple![r]).unwrap())
                        .collect::<Vec<_>>()
                });
                assert_eq!(x, y, "seed {seed}, round {round} at {ts}");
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
                let replies = all.iter().filter_map(|(_, _, o, _)| *o);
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
        expired += a.expired_records();
    }
    let enough = shared > 1_000 && aborted > 100 && deleted > 100 && kept > 500 && expired > 100;
    assert!(enough, "{shared}, {aborted}, {deleted}, {kept}, {expired}");
}

/// Looks at the database after each piece.
struct Watched {
    db: Arc<Db>,
    ts: u64,
    looked: AtomicUsize,
}

impl Workers for Watched {
    fn width(&self) -> usize {
        4
    }

    fn least(&self) -> usize {
        1
    }

    fn run(&self, all: Vec<Piece>) {
        for piece in all {
            piece();
            for pk in 0..8u64 {
                let now = self.db.as_of(self.ts).unwrap();
                let found = now.get_by(KS, "u", &tuple![pk]).unwrap();
                assert_eq!(found, None, "it has expired");
            }
            self.looked.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// A read after a record expired may be under way while a later transaction
/// deletes it, as of when it expired. It finds the record gone, never its
/// index entry alone.
// spec: R-CONS-1, R-API-9
#[test]
fn a_read_sees_all_or_nothing_of_an_expired_record() {
    let keyed = |pk: u64, ttl_ms| {
        let mut txn = put(pk, ttl_ms);
        let WriteOp::Put { keys, .. } = &mut txn.ops[0] else {
            unreachable!()
        };
        *keys = Some(vec![IndexKey::new("u", tuple![pk])]);
        txn
    };
    // The pieces come in one order here, so try several places of the keys.
    for round in 0..8 {
        let store = Lsm::open(Arc::new(SimVfs::new()), "s", DbOptions::default());
        let store = Arc::new(store.unwrap());
        let db = Arc::new(Db::open_group(store.clone(), 1).unwrap());
        db.create_keyspace(KS, &[IndexDef::new("u", true)]).unwrap();
        db.begin_order(None).unwrap();
        for pk in 0..8 {
            run_txn(&db, at(100 + pk), &keyed(pk, Some(50 + round)));
        }
        db.settle(at(110), Some(1)).unwrap();
        let before = db.as_of(at(120)).unwrap();
        let found = before.get_by(KS, "u", &tuple![3u64]).unwrap();
        assert!(found.is_some());
        let watched = Arc::new(Watched {
            db: db.clone(),
            ts: at(300),
            looked: AtomicUsize::new(0),
        });
        store.set_workers(watched.clone());
        let jobs = (0..8).map(|pk| Job {
            ts: at(400 + pk),
            txn: Arc::new(put(pk, None)),
            keys: [pk].into(),
            unheld: false,
            todo: Todo::Run(None),
        });
        db.run_batch(jobs.collect()).unwrap();
        assert!(watched.looked.load(Ordering::Relaxed) >= 8);
    }
}

/// What a transaction would write is kept from when it was tried. If the group
/// looked for expired records since, it still learns of those that this adds.
// spec: R-API-9
#[test]
fn a_record_tried_before_a_look_expires_all_the_same() {
    let db = open();
    db.begin_order(None).unwrap();
    run(&db, at(100), 1, Some(50));
    let job = |todo| Job {
        ts: at(200),
        txn: Arc::new(put(2, Some(100))),
        keys: [].into(),
        unheld: false,
        todo,
    };
    let tried = match db.run_batch(vec![job(Todo::Try)]).unwrap().pop() {
        Some(Did::Tried(TxnOutcome::Committed(_), Some(t))) => t,
        _ => panic!("it works out"),
    };
    // Deletes the first, and finds no other.
    db.settle(at(180), None).unwrap();
    assert_eq!(db.check_expiries().unwrap(), 0);
    db.run_batch(vec![job(Todo::Do(Some(tried)))]).unwrap();
    assert_eq!(db.check_expiries().unwrap(), 1);
    db.settle(at(400), None).unwrap();
    assert_eq!(db.commit_ts(), at(400));
    assert_eq!(db.check_expiries().unwrap(), 0);
}
