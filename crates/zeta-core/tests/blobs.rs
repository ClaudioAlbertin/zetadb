//! Large values lie in files of their own, and only they do: what else a record
//! has is read without them (SPEC R-STOR-3).

mod common;

use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use common::{CountingVfs, seeds};
use zeta_core::lsm::Lsm;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

const START_MS: u64 = 1_000_000;

/// A database that caches nothing, so each read of a blob file is counted.
struct Log {
    store: Arc<Lsm>,
    db: Db,
    at: u64,
    reads: Arc<AtomicU64>,
}

impl Log {
    fn new() -> Log {
        let reads = Arc::new(AtomicU64::new(0));
        let vfs = CountingVfs {
            inner: SimVfs::new(),
            blob_reads: reads.clone(),
        };
        let opts = DbOptions {
            cache_bytes: 0,
            size_ratio: 2,
            ..DbOptions::default()
        };
        let store = Arc::new(Lsm::open(Arc::new(vfs), "state", opts).unwrap());
        let db = Db::open_group(store.clone(), 0).unwrap();
        db.create_keyspace("a", &[IndexDef::new("uniq", true)])
            .unwrap();
        let at = 1;
        Log {
            store,
            db,
            at,
            reads,
        }
    }

    /// Apply `ops` in one entry stamped `ms` after the start.
    fn entry(&mut self, ms: u64, ops: &[BatchOp]) {
        self.at += 1;
        self.db.stamp_next(hlc::from_millis(START_MS + ms));
        let at = Some(self.at);
        for r in self.db.apply_batch_from_at(ops, &[], at).unwrap() {
            match r {
                BatchResult::Write(r) => drop(r.unwrap()),
                BatchResult::Txn(r) => {
                    assert!(matches!(r.unwrap(), TxnOutcome::Committed(_)));
                }
            }
        }
    }

    /// Move all of it out of memory, and merge it with what is there.
    fn flush(&mut self) {
        self.store.freeze(self.store.durable_tag() + 1);
        while self.store.background_work().unwrap() {}
        assert_eq!(self.store.frozen(), 0);
        self.reads.store(0, Ordering::Relaxed);
    }

    fn blob_reads(&self) -> u64 {
        self.reads.swap(0, Ordering::Relaxed)
    }
}

fn put(pk: u64, value: &[u8], key: Option<u64>, ttl_ms: Option<u64>) -> WriteOp {
    WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![pk],
        value: value.to_vec(),
        keys: key.map(|k| vec![IndexKey::new("uniq", tuple![k])]),
        cond: None,
        ttl_ms,
    }
}

/// A scan that filters reads the values of the records it returns, and of no others:
/// in the order of their primary keys or of an index, filtered on either.
// spec: R-API-12
#[test]
fn a_filtered_scan_reads_no_value_it_leaves_out() {
    let mut l = Log::new();
    let value = vec![7u8; 100 << 10];
    for pk in 0..40 {
        l.entry(pk, &[BatchOp::Write(put(pk, &value, Some(100 + pk), None))]);
    }
    l.flush();
    let within = |index: Option<&str>, from: u64, to: u64| Filter {
        any: vec![KeySpan {
            index: index.map(Into::into),
            start: Bound::Included(tuple![from]),
            end: Bound::Excluded(tuple![to]),
        }],
        not: false,
    };
    for index in [None, Some("uniq")] {
        for filter in [within(None, 20, 25), within(Some("uniq"), 120, 125)] {
            let mut req = ScanRequest::prefix("a", index, tuple![], 100);
            req.filters = vec![filter];
            for reverse in [false, true] {
                req.reverse = reverse;
                let page = l.db.scan(&req).unwrap();
                assert_eq!(page.cursor, None);
                let mut pks: Vec<_> = page.items.iter().map(|i| i.record.pk.clone()).collect();
                pks.sort();
                assert_eq!(pks, (20..25u64).map(|i| tuple![i]).collect::<Vec<_>>());
                assert!(page.items.iter().all(|i| i.record.value == value));
                assert_eq!(l.blob_reads(), 5, "{req:?}");
            }
        }
    }
}

/// Overwriting, deleting and expiring records, and conditions on whether they are
/// there or on their version, read no blob file. What needs the value finds it,
/// in one read.
// spec: R-STOR-3, R-API-9
#[test]
fn only_what_needs_a_large_value_reads_it() {
    for seed in seeds(4) {
        let mut rng = SimRng::new(seed);
        let mut l = Log::new();
        let mut value = || {
            let n = rng.range(512, 5000) as usize;
            rng.bytes(n)
        };
        let values: Vec<Vec<u8>> = (0..10).map(|_| value()).collect();
        for (pk, v) in values.iter().enumerate() {
            let pk = pk as u64;
            // The last two expire.
            let ttl_ms = (pk >= 8).then_some(100);
            let op = put(pk, v, Some(100 + pk), ttl_ms);
            l.entry(pk, &[BatchOp::Write(op)]);
            if pk.is_multiple_of(3) {
                l.flush();
            }
        }
        l.flush();
        let get = |l: &Log, pk: u64| l.db.get("a", &tuple![pk]).unwrap();
        let versions: Vec<u64> = (0..10).map(|pk| get(&l, pk).unwrap().version).collect();
        assert_eq!(l.blob_reads(), 10, "seed {seed}: a read each");

        let txn = |pk: u64, cond, op| {
            BatchOp::Txn(Txn {
                conditions: vec![TxnCondition {
                    keyspace: "a".into(),
                    target: Target::Unique {
                        index: "uniq".into(),
                        key: tuple![100 + pk],
                    },
                    cond,
                }],
                ops: vec![op],
            })
        };
        let new = value();
        let ops = [
            BatchOp::Write(put(0, &new, None, None)),
            BatchOp::Write(WriteOp::Delete {
                keyspace: "a".into(),
                pk: tuple![1u64],
                cond: Some(Condition::VersionIs(versions[1])),
            }),
            // Replaced and deleted: the feed has to know whether it was there.
            BatchOp::Txn(Txn {
                conditions: vec![],
                ops: vec![
                    put(1, &new, None, None),
                    WriteOp::Delete {
                        keyspace: "a".into(),
                        pk: tuple![1u64],
                        cond: None,
                    },
                ],
            }),
            txn(2, Condition::Exists, put(3, &new, None, None)),
            txn(
                4,
                Condition::VersionIs(versions[4]),
                put(5, &new, None, None),
            ),
            // The key of a record that has expired by now.
            BatchOp::Write(put(20, &new, Some(108), None)),
        ];
        l.entry(1000, &ops);
        // The other expired one goes by itself.
        l.entry(1001, &[BatchOp::Write(put(21, b"", None, None))]);
        assert_eq!(l.blob_reads(), 0, "seed {seed}: no value was needed");
        assert_eq!(l.db.check_expiries().unwrap(), 0, "seed {seed}");

        l.flush();
        let is = Condition::ValueIs(values[6].clone());
        let ops = [
            txn(6, is, put(7, &new, None, None)),
            BatchOp::Write(WriteOp::RemoveKeys {
                keyspace: "a".into(),
                pk: tuple![2u64],
                keys: vec![IndexKey::new("uniq", tuple![102u64])],
                cond: None,
            }),
        ];
        l.entry(1002, &ops);
        assert_eq!(l.blob_reads(), 2, "seed {seed}: one for each value");
        for flushed in [false, true] {
            if flushed {
                l.flush();
            }
            for (pk, v) in values.iter().enumerate() {
                let want = match pk {
                    0 | 3 | 5 | 7 => Some(&new),
                    1 | 8 | 9 => None,
                    _ => Some(v),
                };
                let r = get(&l, pk as u64);
                assert_eq!(r.as_ref().map(|r| &r.value), want, "seed {seed}: {pk}");
                let keys = r.map(|r| r.keys.len());
                let want = want.map(|_| usize::from(pk != 2));
                assert_eq!(keys, want, "seed {seed}: the keys of {pk}");
            }
        }
    }
}
