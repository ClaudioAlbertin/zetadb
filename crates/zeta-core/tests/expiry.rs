//! Records that expire (SPEC R-API-9): when, in what order and how many at
//! a time, and what a cross-range transaction does to it. The randomized
//! tests (`model_based`, `crash`, `changes`, `cross`) cover expiry together
//! with everything else.

mod common;

use std::sync::Arc;

use common::*;
use zeta_core::model::Model;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

const START_MS: u64 = 1_000_000;

/// A database whose log entries are stamped by hand.
struct Log {
    db: Db,
    at: u64,
}

impl Log {
    fn new() -> Log {
        let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
        setup(&db, &mut Model::new());
        Log { db, at: 0 }
    }

    /// Apply `ops` in one entry stamped `ms` after the start.
    fn entry(&mut self, ms: u64, ops: &[BatchOp]) -> Vec<BatchResult> {
        self.at += 1;
        self.db.stamp_next(hlc::from_millis(START_MS + ms));
        let r = self
            .db
            .apply_batch_from_at(ops, &[], Some(self.at))
            .unwrap();
        self.db.check_expiries().unwrap();
        self.db.check_changes().unwrap();
        r
    }

    fn write(&mut self, ms: u64, op: WriteOp) -> Result<WriteOutcome> {
        match self.entry(ms, &[BatchOp::Write(op)]).pop() {
            Some(BatchResult::Write(r)) => r,
            other => panic!("a write gave {other:?}"),
        }
    }

    fn cross(&mut self, ms: u64, op: CrossOp) -> CrossOutcome {
        match self.entry(ms, &[BatchOp::Cross(op)]).pop() {
            Some(BatchResult::Cross(r)) => r.unwrap(),
            other => panic!("a cross-range step gave {other:?}"),
        }
    }

    /// An entry that carries nothing but a timestamp.
    fn advance(&mut self, ms: u64) {
        self.at += 1;
        self.db.stamp_next(hlc::from_millis(START_MS + ms));
        self.db.advance_at(Some(self.at)).unwrap();
        self.db.check_expiries().unwrap();
        self.db.check_changes().unwrap();
    }

    fn get(&self, pk: u64) -> Option<Record> {
        self.db.get("a", &tuple![pk]).unwrap()
    }

    /// The record's expiry, relative to the start.
    fn expiry(&self, pk: u64) -> Option<u64> {
        let r = self.get(pk).expect("the record is there");
        r.expires_at_ms.map(|t| t - START_MS)
    }

    fn live(&self) -> usize {
        let req = ScanRequest::prefix("a", None, tuple![], 1000);
        scan_paged(&self.db, &req).unwrap().len()
    }
}

fn put(pk: u64, ttl_ms: Option<u64>) -> WriteOp {
    WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![pk],
        value: encode_number(1).to_vec(),
        keys: None,
        cond: None,
        ttl_ms,
    }
}

fn add(pk: u64, ttl_ms: Option<u64>) -> WriteOp {
    WriteOp::Add {
        keyspace: "a".into(),
        pk: tuple![pk],
        delta: 1,
        min: None,
        max: None,
        cond: None,
        ttl_ms,
    }
}

fn unique(pk: u64) -> Vec<IndexKey> {
    vec![IndexKey::new("uniq", tuple![pk])]
}

/// A record is there until the first entry at its expiry, and gone from
/// it on, with its index entries. A read at an earlier timestamp still
/// finds it.
// spec: R-API-9, R-CONS-3
#[test]
fn a_record_is_gone_from_its_expiry_on() {
    let mut l = Log::new();
    l.write(0, put(1, Some(100))).unwrap();
    let keys = WriteOp::AddKeys {
        keyspace: "a".into(),
        pk: tuple![1u64],
        keys: unique(7),
        cond: None,
    };
    l.write(1, keys).unwrap();
    assert_eq!(l.expiry(1), Some(100), "keys leave the expiry as it is");
    l.advance(99);
    assert!(l.get(1).is_some(), "not before its expiry");
    let before = l.db.commit_ts();
    l.advance(100);
    assert!(l.get(1).is_none());
    assert!(l.db.get_by("a", "uniq", &tuple![7u64]).unwrap().is_none());
    assert_eq!(l.db.next_expiry_ms(), u64::MAX);
    let then = l.db.at(before).unwrap();
    assert!(then.get("a", &tuple![1u64]).unwrap().is_some());
}

/// The entry that finds a record due deletes it before anything it
/// carries runs: its key and its unique key are free, and conditions take
/// it for absent.
// spec: R-API-9, R-API-1
#[test]
fn an_entry_deletes_what_is_due_before_its_own_writes() {
    let mut l = Log::new();
    let lock = |ttl| WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![1u64],
        value: vec![],
        keys: Some(unique(7)),
        cond: Some(Condition::NotExists),
        ttl_ms: Some(ttl),
    };
    l.write(0, lock(50)).unwrap();
    assert!(matches!(
        l.write(49, lock(50)),
        Err(Error::ConditionFailed { .. })
    ));
    l.write(50, lock(50)).unwrap();
    assert_eq!(l.expiry(1), Some(100));
    let other = WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![2u64],
        value: vec![],
        keys: Some(unique(7)),
        cond: None,
        ttl_ms: None,
    };
    assert!(matches!(
        l.write(99, other.clone()),
        Err(Error::UniqueViolation { .. })
    ));
    l.write(100, other).unwrap();
    assert!(l.get(1).is_none());
}

/// A put replaces the expiry, or takes it away; an add sets one only when
/// it creates the record.
// spec: R-API-9, R-API-7
#[test]
fn a_put_replaces_the_expiry_and_an_add_keeps_it() {
    let mut l = Log::new();
    l.write(0, put(1, Some(100))).unwrap();
    l.write(10, put(1, Some(200))).unwrap();
    assert_eq!(l.expiry(1), Some(210));
    l.write(20, add(1, Some(5))).unwrap();
    assert_eq!(l.expiry(1), Some(210), "an add keeps what is there");
    l.write(30, put(1, None)).unwrap();
    assert_eq!(l.expiry(1), None);
    l.write(40, add(1, Some(5))).unwrap();
    assert_eq!(l.expiry(1), None, "none is something to keep, too");
    // A counter over a window of 60 ms.
    l.write(50, add(2, Some(60))).unwrap();
    l.write(60, add(2, Some(60))).unwrap();
    assert_eq!(l.expiry(2), Some(110));
    let again = l.write(110, add(2, Some(60))).unwrap();
    assert!(matches!(again, WriteOutcome::Added { value: 1, .. }));
    assert_eq!(l.expiry(2), Some(170), "a new window");
    l.advance(1_000_000);
    assert!(l.get(1).is_some() && l.get(2).is_none());
}

// spec: R-API-9, R-DATA-8
#[test]
fn a_time_to_live_out_of_bounds_is_refused() {
    let mut l = Log::new();
    let max = zeta_core::limits::MAX_TTL_MS;
    for op in [put as fn(u64, Option<u64>) -> WriteOp, add] {
        assert!(matches!(
            l.write(0, op(1, Some(0))),
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(
            l.write(0, op(1, Some(max + 1))),
            Err(Error::LimitExceeded("time to live"))
        );
        assert!(l.get(1).is_none());
    }
    l.write(0, put(1, Some(max))).unwrap();
    assert_eq!(l.expiry(1), Some(max));
}

/// Of more records due at once than an entry may delete, it deletes the
/// earliest, and later entries the rest: 64 and one per operation, or
/// 1000 when the entry carries nothing.
// spec: R-API-9, R-LAT-3
#[test]
fn an_entry_deletes_a_bounded_number_the_earliest_first() {
    let mut l = Log::new();
    for i in 0..5u64 {
        // Later keys expire earlier.
        let ops: Vec<_> = (0..500)
            .map(|k| BatchOp::Write(put(i * 500 + k, Some(5_000 - (i * 500 + k)))))
            .collect();
        l.entry(0, &ops);
    }
    assert_eq!(l.live(), 2_500);
    let gone = |pk: u64| WriteOp::Delete {
        keyspace: "a".into(),
        pk: tuple![pk],
        cond: None,
    };
    let miss = BatchOp::Write(gone(1 << 40));
    l.entry(10_000, std::slice::from_ref(&miss));
    assert_eq!(l.live(), 2_500 - 65);
    assert!(l.get(2_499).is_none() && l.get(2_435).is_none() && l.get(2_434).is_some());
    l.entry(10_001, &vec![miss.clone(); 200]);
    assert_eq!(l.live(), 2_500 - 65 - 264);
    let txn = Txn {
        conditions: Vec::new(),
        ops: vec![gone(1 << 40); 36],
    };
    l.entry(10_002, &[BatchOp::Txn(txn)]);
    assert_eq!(l.live(), 2_500 - 65 - 264 - 100);
    l.advance(10_003);
    assert_eq!(l.live(), 2_500 - 65 - 264 - 100 - 1_000);
    assert!(l.db.next_expiry_ms() < START_MS + 10_003, "more are due");
    l.advance(10_004);
    l.advance(10_005);
    assert_eq!(l.live(), 0);
    assert_eq!(l.db.next_expiry_ms(), u64::MAX);
}

/// An entry stops once it has read 4 MiB of expired records, however few
/// they are.
// spec: R-API-9, R-LAT-3
#[test]
fn an_entry_deletes_a_bounded_number_of_bytes() {
    let mut l = Log::new();
    for pk in 0..10 {
        let mut op = put(pk, Some(100 + pk));
        if let WriteOp::Put { value, .. } = &mut op {
            *value = vec![0; zeta_core::limits::MAX_VALUE_BYTES];
        }
        l.write(0, op).unwrap();
    }
    l.advance(1_000);
    assert_eq!(l.live(), 6);
    assert_eq!(l.db.next_expiry_ms(), START_MS + 104);
    l.advance(1_001);
    l.advance(1_002);
    assert_eq!(l.live(), 0);
}

/// Keys count towards those bytes: deleting a record deletes its index
/// entries.
// spec: R-API-9, R-LAT-3
#[test]
fn keys_count_towards_the_bytes_an_entry_deletes() {
    let mut l = Log::new();
    for pk in 0..100u64 {
        let mut op = put(pk, Some(100));
        if let WriteOp::Put { keys, .. } = &mut op {
            let long = "k".repeat(900);
            let key = |i| IndexKey::new("uniq", tuple![pk, i, long.as_str()]);
            *keys = Some((0..64u64).map(key).collect());
        }
        l.write(0, op).unwrap();
    }
    l.advance(1_000);
    assert!((20..40).contains(&l.live()), "{} are left", l.live());
    l.advance(1_001);
    assert_eq!(l.live(), 0);
}

/// Records that a transaction holds locked past their expiry, however many
/// and large, do not keep others from expiring, nor have the range look at
/// them again until they are released.
// spec: R-API-9, R-TXN-6, R-LAT-3
#[test]
fn locked_records_do_not_hold_up_the_others() {
    let mut l = Log::new();
    let locked = 0..200u64;
    for pk in locked.clone() {
        let mut op = put(pk, Some(100));
        if let WriteOp::Put { value, .. } = &mut op
            && pk < 8
        {
            *value = vec![0; zeta_core::limits::MAX_VALUE_BYTES];
        }
        l.write(0, op).unwrap();
    }
    for pk in 1_000..1_010 {
        l.write(0, put(pk, Some(100))).unwrap();
    }
    let exists = |pk| TxnCondition {
        keyspace: "a".into(),
        target: Target::Pk(tuple![pk]),
        cond: Condition::Exists,
    };
    let prepare = CrossOp::Prepare {
        id: 9,
        anchor: 0,
        age: 1,
        part: Txn {
            conditions: locked.map(exists).collect(),
            ops: vec![],
        },
        participants: vec![0, 1],
    };
    let r = l.cross(50, prepare);
    assert!(matches!(r, CrossOutcome::Prepared { .. }), "{r:?}");
    l.write(200, put(5_000, None)).unwrap();
    assert_eq!(l.get(1_009), None);
    // Nothing left to propose an entry for.
    assert_eq!(l.db.next_expiry_ms(), u64::MAX);
    let resolve = CrossOp::Resolve {
        id: 9,
        commit: false,
        at: 0,
        ts: 0,
    };
    l.cross(300, resolve);
    assert_eq!(l.db.next_expiry_ms(), START_MS + 100);
    for ms in 301..304 {
        l.advance(ms);
    }
    assert_eq!(l.live(), 1);
}

/// Replicas delete the same records at the same entry even when one has
/// restarted, and so comes across locked records the other has passed,
/// while more are due than an entry may delete.
// spec: R-API-9, R-TXN-6, R-EXEC-3
#[test]
fn a_restart_while_records_are_locked_changes_nothing() {
    let run = |restarts: bool| {
        let vfs = SimVfs::new();
        let open = || Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
        let mut l = Log { db: open(), at: 0 };
        setup(&l.db, &mut Model::new());
        // Every other one of 400 records is locked, by two transactions.
        for pk in 0..400 {
            l.write(0, put(pk, Some(100 + pk))).unwrap();
        }
        for id in 0..2u64 {
            let exists = |i| TxnCondition {
                keyspace: "a".into(),
                target: Target::Pk(tuple![i * 4 + id * 2]),
                cond: Condition::Exists,
            };
            let prepare = CrossOp::Prepare {
                id: u128::from(id) + 1,
                anchor: 0,
                age: 1,
                part: Txn {
                    conditions: (0..100u64).map(exists).collect(),
                    ops: vec![],
                },
                participants: vec![0, 1],
            };
            let r = l.cross(50, prepare);
            assert!(matches!(r, CrossOutcome::Prepared { .. }), "{r:?}");
        }
        let mut left = Vec::new();
        for step in 0..9u64 {
            if restarts {
                l.db.checkpoint().unwrap();
                while l.db.background_work().unwrap() {}
                drop(l.db);
                l.db = open();
            }
            match step {
                2 | 4 => {
                    let resolve = CrossOp::Resolve {
                        id: u128::from(step / 2),
                        commit: false,
                        at: 0,
                        ts: 0,
                    };
                    l.cross(1_000 + step, resolve);
                }
                _ => drop(l.write(1_000 + step, put(9_999, None)).unwrap()),
            }
            let there = |pk: &u64| match l.db.get("a", &tuple![*pk]) {
                Ok(r) => r.is_some(),
                Err(Error::Locked { .. }) => true,
                Err(e) => panic!("{e}"),
            };
            left.push((0..400).filter(there).collect::<Vec<u64>>());
        }
        left
    };
    let left = run(false);
    let counts: Vec<_> = left.iter().map(Vec::len).collect();
    assert_eq!(counts[..2], [335, 270], "the budget, locks aside");
    assert_eq!(counts.last(), Some(&0));
    assert_eq!(left, run(true));
}

/// A replica that restarts, or gets its state by snapshot, goes on
/// expiring the same records as the others.
// spec: R-API-9, R-VER-5
#[test]
fn expiry_goes_on_after_a_restart_and_a_snapshot() {
    let vfs = SimVfs::new();
    let open = |vfs: &SimVfs| Db::open(Arc::new(vfs.clone()), "state", DbOptions::default());
    let mut l = Log {
        db: open(&vfs).unwrap(),
        at: 0,
    };
    setup(&l.db, &mut Model::new());
    l.write(0, put(1, Some(100))).unwrap();
    l.write(0, put(2, Some(200))).unwrap();
    l.write(0, put(3, None)).unwrap();
    l.db.checkpoint().unwrap();
    while l.db.background_work().unwrap() {}
    drop(l.db);
    l.db = open(&vfs).unwrap();
    assert_eq!(l.db.next_expiry_ms(), START_MS + 100);
    l.advance(100);
    assert_eq!(l.live(), 2);
    let (at, data) = l.db.export_snapshot().unwrap();
    l.db = open(&SimVfs::new()).unwrap();
    l.db.import_snapshot(&data, at, 1).unwrap();
    assert_eq!(l.db.next_expiry_ms(), START_MS + 200);
    l.advance(200);
    assert_eq!(l.live(), 1);
}

/// A record a cross-range transaction holds locked stays past its expiry
/// until the transaction is over; others due with it go. One the
/// transaction writes expires counting from its prepare.
// spec: R-API-9, R-TXN-6, R-TXN-10
#[test]
fn a_locked_record_expires_once_it_is_released() {
    for commit in [false, true] {
        let mut l = Log::new();
        l.write(0, put(1, Some(100))).unwrap();
        l.write(0, put(2, Some(100))).unwrap();
        // Holds record 1 by a condition, and writes record 3.
        let part = Txn {
            conditions: vec![TxnCondition {
                keyspace: "a".into(),
                target: Target::Pk(tuple![1u64]),
                cond: Condition::Exists,
            }],
            ops: vec![put(3, Some(300))],
        };
        let prepare = CrossOp::Prepare {
            id: 9,
            anchor: 0,
            age: 1,
            part,
            participants: vec![0, 1],
        };
        let CrossOutcome::Prepared { ts, .. } = l.cross(50, prepare) else {
            panic!("the part prepares");
        };
        l.advance(100);
        assert!(l.get(2).is_none(), "its neighbour is not locked");
        assert!(matches!(
            l.db.get("a", &tuple![1u64]),
            Err(Error::Locked { .. })
        ));
        let resolve = CrossOp::Resolve {
            id: 9,
            commit,
            at: 0,
            ts: if commit { ts + 7 } else { 0 },
        };
        l.cross(120, resolve);
        assert!(l.get(1).is_some(), "locked when the entry began");
        l.advance(121);
        assert!(l.get(1).is_none());
        if commit {
            assert_eq!(l.expiry(3), Some(350));
            l.advance(350);
        }
        assert_eq!(l.live(), 0);
        assert_eq!(l.db.next_expiry_ms(), u64::MAX);
    }
}
