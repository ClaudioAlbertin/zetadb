//! What an ordered group asks of the engine (`Db::begin_order`), an
//! experiment (proposals/ordered-groups.md): the cases that the simulation
//! in zeta-replica does not reach.

use std::sync::Arc;

use zeta_core::limits::{MAX_BATCH_OPS, SESSION_WINDOW};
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
