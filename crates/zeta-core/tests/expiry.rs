//! Records that expire (SPEC R-API-9): from when on they are gone, in what
//! order and how many at a time they are deleted. The randomized tests
//! (`model_based`, `crash`, `changes`, and those of ordered groups) cover
//! expiry together with everything else.

mod common;

use std::sync::Arc;

use common::*;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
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

    /// How many records reads find.
    fn live(&self) -> usize {
        let req = ScanRequest::prefix("a", None, tuple![], 1000);
        scan_paged(&self.db, &req).unwrap().len()
    }

    /// How many records with an expiry have not been deleted yet.
    fn stored(&self) -> usize {
        self.db.check_expiries().unwrap()
    }
}

fn exists(pk: u64) -> TxnCondition {
    TxnCondition {
        keyspace: "a".into(),
        target: Target::Pk(tuple![pk]),
        cond: Condition::Exists,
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

fn set_ttl(pk: u64, ttl_ms: Option<u64>) -> WriteOp {
    WriteOp::SetTtl {
        keyspace: "a".into(),
        pk: tuple![pk],
        ttl_ms,
        cond: None,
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

/// To a write at its expiry the record is gone: its key and its unique
/// key are free, and conditions take it for absent.
// spec: R-API-9, R-API-1
#[test]
fn a_write_at_its_expiry_finds_a_record_gone() {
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

/// A time to live can be given, extended, shortened and taken away, and
/// nothing else about the record changes.
// spec: R-API-10, R-DATA-11
#[test]
fn set_ttl_changes_the_expiry_alone() {
    let mut l = Log::new();
    let made = WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![1u64],
        value: b"v".to_vec(),
        keys: Some(unique(7)),
        cond: None,
        ttl_ms: None,
    };
    l.write(0, made).unwrap();
    let before = l.get(1).unwrap();
    let version = before.version;
    for (ms, ttl, expiry) in [
        (10, Some(100), Some(110)),
        (20, Some(500), Some(520)),
        (30, Some(20), Some(50)),
        (40, None, None),
        (45, None, None),
        (50, Some(100), Some(150)),
    ] {
        let r = l.write(ms, set_ttl(1, ttl)).unwrap();
        assert_eq!(r, WriteOutcome::Written { version });
        assert_eq!(l.expiry(1), expiry);
        let expires_at_ms = expiry.map(|t| t + START_MS);
        assert_eq!(
            l.get(1).unwrap(),
            Record {
                expires_at_ms,
                ..before.clone()
            }
        );
        assert!(l.db.next_expiry_ms() <= expires_at_ms.unwrap_or(u64::MAX));
    }
    // No version was used up.
    let next = l.write(60, put(2, None)).unwrap();
    assert_eq!(
        next,
        WriteOutcome::Written {
            version: version + 1
        }
    );
    // The last one counts: gone at 150, its unique key with it.
    l.advance(149);
    assert!(l.get(1).is_some());
    l.advance(150);
    assert!(l.get(1).is_none());
    assert!(l.db.get_by("a", "uniq", &tuple![7u64]).unwrap().is_none());
}

/// It brings no record back, and holds to its condition.
// spec: R-API-10, R-API-1, R-API-4
#[test]
fn set_ttl_needs_a_record_that_has_not_expired() {
    let mut l = Log::new();
    assert_eq!(l.write(0, set_ttl(1, Some(100))), Err(Error::NotFound));
    l.write(0, put(1, Some(100))).unwrap();
    let version = l.get(1).unwrap().version;
    let renew = |v: u64| WriteOp::SetTtl {
        keyspace: "a".into(),
        pk: tuple![1u64],
        ttl_ms: Some(100),
        cond: Some(Condition::VersionIs(v)),
    };
    assert_eq!(
        l.write(50, renew(version + 1)),
        Err(Error::ConditionFailed {
            current_version: Some(version)
        })
    );
    assert_eq!(l.expiry(1), Some(100), "a refused one changes nothing");
    l.write(99, renew(version)).unwrap();
    assert_eq!(l.expiry(1), Some(199));
    assert_eq!(l.write(199, set_ttl(1, None)), Err(Error::NotFound));
    assert_eq!(
        l.write(199, renew(version)),
        Err(Error::ConditionFailed {
            current_version: None
        })
    );
    assert!(l.get(1).is_none());
    // In a transaction, it finds what an operation before it wrote.
    let t = Txn {
        conditions: vec![],
        ops: vec![put(3, None), set_ttl(3, Some(40))],
    };
    l.entry(200, &[BatchOp::Txn(t)]);
    assert_eq!(l.expiry(3), Some(240));
}

// spec: R-API-9, R-DATA-8
#[test]
fn a_time_to_live_of_zero_is_refused_and_none_is_too_long() {
    let mut l = Log::new();
    for op in [put as fn(u64, Option<u64>) -> WriteOp, add, set_ttl] {
        assert!(matches!(
            l.write(0, op(1, Some(0))),
            Err(Error::InvalidArgument(_))
        ));
        assert!(l.get(1).is_none());
    }
    // One that ends past the end of time is as good as none.
    for (at, op) in [(10, put as fn(u64, Option<u64>) -> WriteOp), (20, set_ttl)] {
        l.write(at, op(1, Some(u64::MAX))).unwrap();
        assert_eq!(l.expiry(1), Some(u64::MAX - START_MS));
    }
    l.advance(1_000_000);
    assert!(l.get(1).is_some());
}

/// Whether an expired record has been deleted yet makes no difference to
/// any read or write (E-0213).
// spec: R-API-9, R-API-1, R-API-7, R-CONS-3
#[test]
fn records_not_deleted_yet_are_gone_all_the_same() {
    let keyed = |pk: u64, key: u64, ttl_ms| WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![pk],
        value: encode_number(5).to_vec(),
        keys: Some(unique(key)),
        cond: Some(Condition::NotExists),
        ttl_ms,
    };
    let mut l = Log::new();
    // Enough that expire first to use up an entry's deletions, again and
    // again, before it is the turn of the last ten.
    let first: Vec<_> = (100..600)
        .map(|pk| BatchOp::Write(put(pk, Some(50))))
        .collect();
    l.entry(0, &first);
    for pk in 0..10 {
        l.write(0, keyed(pk, pk, Some(100))).unwrap();
    }
    l.write(0, put(1_000, None)).unwrap();
    l.write(1, put(1_001, None)).unwrap();
    let before = l.db.commit_ts();
    assert_eq!(l.live(), 512);

    l.write(100, put(1_002, None)).unwrap();
    assert_eq!(l.stored(), 510 - 17);
    let a = "a";
    assert_eq!(l.live(), 3);
    assert_eq!(l.get(0), None);
    assert_eq!(l.db.get_by(a, "uniq", &tuple![0u64]).unwrap(), None);
    let pks = [tuple![0u64], tuple![1_000u64], tuple![599u64]];
    let (many, _) = l.db.get_many_ts(a, &pks, usize::MAX).unwrap();
    let found: Vec<_> = many.iter().map(Option::is_some).collect();
    assert_eq!(found, [false, true, false]);
    let by_key = ScanRequest::prefix(a, Some("uniq"), tuple![], 100);
    assert_eq!(scan_paged(&l.db, &by_key).unwrap(), []);
    // A read at a time before finds them, and one at this time does not.
    let then = l.db.at(before).unwrap();
    assert!(then.get(a, &pks[0]).unwrap().is_some());
    assert!(then.get_by(a, "uniq", &tuple![0u64]).unwrap().is_some());
    assert_eq!(
        scan_paged_with(|r| then.scan(r), &by_key).unwrap().len(),
        10
    );
    let now = l.db.at(l.db.commit_ts()).unwrap();
    assert_eq!(now.get(a, &pks[0]).unwrap(), None);
    assert_eq!(now.get_by(a, "uniq", &tuple![0u64]).unwrap(), None);
    assert_eq!(scan_paged_with(|r| now.scan(r), &by_key).unwrap(), []);
    // Of what is there at each time, the first to expire.
    assert_eq!(then.first_expiry_ms(), Ok(START_MS + 50));
    assert_eq!(now.first_expiry_ms(), Ok(u64::MAX));
    drop((then, now));

    // Each write runs well before the background gets to its record.
    let gone = WriteOp::Delete {
        keyspace: a.into(),
        pk: tuple![0u64],
        cond: None,
    };
    let r = l.write(101, gone);
    assert_eq!(r, Ok(WriteOutcome::Deleted { existed: false }));
    let r = l.write(102, add(1, None)).unwrap();
    assert!(matches!(r, WriteOutcome::Added { value: 1, .. }), "{r:?}");
    assert_eq!(l.expiry(1), None, "a new record, with no expiry");
    let keys = WriteOp::AddKeys {
        keyspace: a.into(),
        pk: tuple![2u64],
        keys: unique(77),
        cond: None,
    };
    assert_eq!(l.write(103, keys), Err(Error::NotFound));
    l.write(104, keyed(3, 3, None)).unwrap();
    l.write(105, keyed(2_000, 4, None)).unwrap();
    let r = l.db.get_by(a, "uniq", &tuple![4u64]).unwrap().unwrap();
    assert_eq!(r.pk, tuple![2_000u64]);
    let absent = |target| TxnCondition {
        keyspace: a.into(),
        target,
        cond: Condition::NotExists,
    };
    let by_key = |key: u64| Target::Unique {
        index: "uniq".into(),
        key: tuple![key],
    };
    let txn = |conditions, ops| BatchOp::Txn(Txn { conditions, ops });
    let conditions = vec![absent(Target::Pk(tuple![5u64])), absent(by_key(6))];
    let r = l.entry(106, &[txn(conditions, vec![keyed(6, 5, None)])]);
    assert!(
        matches!(&r[..], [BatchResult::Txn(Ok(TxnOutcome::Committed(_)))]),
        "{r:?}"
    );
    let r = l.entry(107, &[txn(vec![exists(7)], vec![])]);
    assert!(
        matches!(&r[..], [BatchResult::Txn(Ok(TxnOutcome::Aborted(_)))]),
        "{r:?}"
    );
    assert!(l.stored() > 300, "{} are left", l.stored());
    assert_eq!(l.live(), 3 + 4);
    l.advance(108);
    assert_eq!((l.stored(), l.live()), (0, 3 + 4));
}

/// A scan passes over a bounded number of expired records a page. A page
/// of nothing else is empty but for its cursor, and following the cursors
/// finds every other record, in either direction.
// spec: R-API-9, R-DATA-6, R-LAT-3
#[test]
fn a_scan_passes_over_expired_records_a_page_at_a_time() {
    let mut l = Log::new();
    let live = [0u64, 1_500, 2_501];
    for start in [1u64, 1_001, 2_001] {
        let ops: Vec<_> = (start..(start + 1_000).min(2_501))
            .filter(|pk| !live.contains(pk))
            .map(|pk| BatchOp::Write(put(pk, Some(100))))
            .collect();
        l.entry(0, &ops);
    }
    for pk in live {
        l.write(1, put(pk, None)).unwrap();
    }
    l.write(200, put(9_999, None)).unwrap();
    assert!(l.stored() > 2_400);
    for reverse in [false, true] {
        let mut req = ScanRequest::prefix("a", None, tuple![], 2);
        req.reverse = reverse;
        let (mut found, mut pages, mut empty) = (Vec::new(), 0, 0);
        loop {
            let page = l.db.scan(&req).unwrap();
            pages += 1;
            empty += u32::from(page.items.is_empty());
            found.extend(page.items.into_iter().map(|i| i.record.pk));
            let Some(c) = page.cursor else { break };
            Db::scan_cursor_pk(&c).unwrap();
            req.cursor = Some(c);
        }
        let mut want: Vec<_> = live
            .into_iter()
            .chain([9_999])
            .map(|pk| tuple![pk])
            .collect();
        if reverse {
            want.reverse();
        }
        assert_eq!(found, want);
        assert!(empty >= 1 && pages <= 6, "{empty} of {pages} pages empty");
    }
}

/// A page does not end for its size at a first record that has expired. A range
/// is deleted by going on at the last key passed, so that would get no further.
// spec: R-API-8, R-API-9
#[test]
fn a_page_goes_on_after_a_large_expired_record() {
    let mut l = Log::new();
    for pk in [1, 2] {
        let mut op = put(pk, Some(100));
        if let WriteOp::Put { value, .. } = &mut op {
            *value = vec![0; 5 << 20];
        }
        l.write(0, op).unwrap();
    }
    l.write(0, put(3, None)).unwrap();
    // Reads as of then, before anything is deleted.
    let ts = hlc::from_millis(START_MS + 200);
    l.db.stamp_next(ts);
    let mut req = ScanRequest::prefix("a", None, tuple![], 1000);
    let mut found = Vec::new();
    for pages in 1.. {
        assert!(pages <= 3, "no progress from {:?}", req.start);
        let page = l.db.as_of(ts).unwrap().scan(&req).unwrap();
        found.extend(page.items.into_iter().map(|i| i.record.pk));
        let Some(c) = page.cursor else { break };
        req.start = std::ops::Bound::Included(Db::scan_cursor_pk(&c).unwrap());
    }
    // Nothing deleted it here, so the next page begins at it again.
    found.dedup();
    assert_eq!(found, [tuple![3u64]]);
}

/// Pages by an index end as those by primary key do, also where the values lie in a
/// blob file and are read many at a time: for their size, for the expired records
/// passed over, and not at a first one that has expired.
// spec: R-API-8, R-API-9, R-LAT-3
#[test]
fn pages_by_an_index_end_for_their_size_and_for_expired_records() {
    let mut l = Log::new();
    let mut write = |pk: u64, len: usize, ttl_ms| {
        let op = WriteOp::Put {
            keyspace: "a".into(),
            pk: tuple![pk],
            value: vec![pk as u8; len],
            keys: Some(unique(pk)),
            cond: None,
            ttl_ms,
        };
        l.write(0, op).unwrap();
    };
    // Large, first and last expired; then more expired ones than a page passes over,
    // with one between them.
    for pk in 0..12 {
        write(pk, 1 << 20, (pk == 0 || pk == 11).then_some(100));
    }
    for pk in 12..1_500 {
        write(pk, 600, (pk != 800).then_some(100));
    }
    l.db.checkpoint().unwrap();
    while l.db.background_work().unwrap() {}
    // Reads as of then, before anything is deleted.
    let ts = hlc::from_millis(START_MS + 200);
    l.db.stamp_next(ts);
    let at = l.db.as_of(ts).unwrap();
    for reverse in [false, true] {
        let pages = |index: Option<&str>| {
            let mut req = ScanRequest::prefix("a", index, tuple![], 1000);
            req.reverse = reverse;
            let mut pages = Vec::new();
            loop {
                let page = at.scan(&req).unwrap();
                pages.push(page.items.into_iter().map(|i| i.record).collect::<Vec<_>>());
                match page.cursor {
                    Some(c) => req.cursor = Some(c),
                    None => return pages,
                }
            }
        };
        let by_index = pages(Some("uniq"));
        assert_eq!(by_index, pages(None), "reverse {reverse}");
        let mut found: Vec<_> = by_index.iter().flatten().map(|r| r.pk.clone()).collect();
        if reverse {
            found.reverse();
        }
        let want = (1..11).chain([800]).map(|pk: u64| tuple![pk]);
        assert_eq!(found, want.collect::<Vec<_>>());
        assert!(by_index.iter().all(|p| p.len() <= 4), "4 MiB fill a page");
    }
}

/// Of more expired records than an entry may delete, it deletes the
/// earliest, and later entries the rest: 16 and one per operation, or
/// 1000 when the entry carries nothing. Reads find none of them.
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
    assert_eq!(l.stored(), 2_500 - 17);
    assert_eq!(l.live(), 0);
    // All but the 17 that expired first.
    assert_eq!(l.db.next_expiry_ms(), START_MS + 5_000 - (2_499 - 17));
    l.entry(10_001, &vec![miss.clone(); 200]);
    assert_eq!(l.stored(), 2_500 - 17 - 216);
    let txn = Txn {
        conditions: Vec::new(),
        ops: vec![gone(1 << 40); 36],
    };
    l.entry(10_002, &[BatchOp::Txn(txn)]);
    assert_eq!(l.stored(), 2_500 - 17 - 216 - 52);
    l.advance(10_003);
    assert_eq!(l.stored(), 2_500 - 17 - 216 - 52 - 1_000);
    assert!(l.db.next_expiry_ms() < START_MS + 10_003, "more are due");
    l.advance(10_004);
    l.advance(10_005);
    assert_eq!(l.stored(), 0);
    assert_eq!(l.db.next_expiry_ms(), u64::MAX);
    // It counts them (R-OBS-1).
    assert_eq!(l.db.expired_records(), 2_500);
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
            *value = vec![0; 1 << 20];
        }
        l.write(0, op).unwrap();
    }
    l.advance(1_000);
    assert_eq!((l.stored(), l.live()), (6, 0));
    assert_eq!(l.db.next_expiry_ms(), START_MS + 104);
    l.advance(1_001);
    l.advance(1_002);
    assert_eq!(l.stored(), 0);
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
    assert!((20..40).contains(&l.stored()), "{} are left", l.stored());
    l.advance(1_001);
    assert_eq!(l.stored(), 0);
}

/// A replica that restarts, or gets its state by snapshot, goes on
/// deleting the same records as the others.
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

/// Also when they are in several keyspaces.
// spec: R-API-9, R-LAT-3
#[test]
fn an_entry_deletes_the_earliest_of_all_keyspaces() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    let names = ["a", "b", "c", "d"];
    for ks in names {
        db.create_keyspace(ks, &[]).unwrap();
    }
    // In no order, each keyspace with some at the same time as others.
    let puts: Vec<BatchOp> = (0..400u64)
        .map(|i| {
            BatchOp::Write(WriteOp::Put {
                keyspace: names[i as usize % 3].into(),
                pk: tuple![i],
                value: vec![1],
                keys: None,
                cond: None,
                ttl_ms: Some(100 + i * 77 % 200),
            })
        })
        .collect();
    db.stamp_next(hlc::from_millis(START_MS));
    db.apply_batch_from_at(&puts, &[], Some(1)).unwrap();
    // The fourth keyspace has none, and one entry writes nothing that expires.
    let op = BatchOp::Write(put(1, None));
    let mut left = 400;
    for at in 2.. {
        db.stamp_next(hlc::from_millis(START_MS + 1000));
        db.apply_batch_from_at(std::slice::from_ref(&op), &[], Some(at))
            .unwrap();
        let now = db.check_expiries().unwrap();
        // Two expire at each time.
        let gone = 400 - now as u64;
        assert!(now < left, "entry {at} deleted none");
        left = now;
        if now == 0 {
            assert!(at > 5, "all at once");
            break;
        }
        assert_eq!(db.next_expiry_ms(), START_MS + 100 + gone / 2);
    }
}

/// Which expired records of several keyspaces an entry deletes depends only on
/// what is stored: a replica that was opened just now knows less of when they
/// expire, and must delete the same.
// spec: R-API-9, R-PART-1
#[test]
fn replicas_delete_the_same_whatever_they_know() {
    for seed in seeds(4) {
        let mut rng = SimRng::new(seed);
        let disks = [SimVfs::new(), SimVfs::new()];
        let open = |disk: &SimVfs| {
            Db::open(Arc::new(disk.clone()), "state", DbOptions::default()).unwrap()
        };
        let mut dbs = disks.each_ref().map(open);
        for db in &dbs {
            for ks in ["a", "b", "c"] {
                db.create_keyspace(ks, &[]).unwrap();
            }
        }
        let (mut ms, mut left) = (0, 0);
        for at in 1..100 {
            ms += rng.range(0, 30);
            let ops: Vec<BatchOp> = (0..rng.range(0, 60))
                .map(|_| {
                    BatchOp::Write(WriteOp::Put {
                        keyspace: (*rng.choose(&["a", "b", "c"])).into(),
                        pk: tuple![rng.range(0, 300)],
                        value: vec![1],
                        keys: None,
                        cond: None,
                        ttl_ms: rng.chance(4, 5).then(|| rng.range(1, 200)),
                    })
                })
                .collect();
            for db in &dbs {
                db.stamp_next(hlc::from_millis(START_MS + ms));
                match ops.is_empty() {
                    true => db.advance_at(Some(at)).unwrap(),
                    false => drop(db.apply_batch_from_at(&ops, &[], Some(at)).unwrap()),
                }
                left = left.max(db.check_expiries().unwrap());
                db.check_changes().unwrap();
            }
            let [one, two] = dbs.each_ref().map(|db| db.export_snapshot().unwrap());
            assert!(one == two, "seed {seed}: they differ after entry {at}");
            if rng.chance(1, 5) {
                dbs[1].checkpoint().unwrap();
                while dbs[1].background_work().unwrap() {}
                dbs[1] = open(&disks[1]);
                assert_eq!(dbs[1].applied_index(), at);
            }
        }
        assert!(left > 100, "seed {seed}: at most {left} at once");
    }
}
