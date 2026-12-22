//! Commit timestamps of applied log entries (R-TXN-10).

use std::sync::Arc;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

fn put(pk: u64) -> BatchOp {
    BatchOp::Write(WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![pk],
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    })
}

/// An entry commits at its leader's stamp, unless that is not above the
/// previous commit: then just above it. Entries with no stamp count up.
// spec: R-TXN-10
#[test]
fn commit_timestamps_follow_stamps_and_always_increase() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    db.stamp_next(0);
    db.create_keyspace_at("k", &[], true, Some(1)).unwrap();
    assert_eq!(db.commit_ts(), 1);
    let mut index = 1;
    let mut apply = |stamp: u64| {
        index += 1;
        db.stamp_next(stamp);
        db.apply_batch_from_at(&[put(index)], &[], Some(index))
            .unwrap();
        db.commit_ts()
    };
    assert_eq!(apply(100), 100, "the stamp, above the last");
    assert_eq!(apply(50), 101, "a stamp below: just above the last");
    assert_eq!(apply(101), 102, "a stamp equal to the last: above it");
    assert_eq!(apply(500), 500);
    // A write outside replication commits just above the last too, so
    // that a key's versions keep distinct, growing timestamps (E-0129).
    db.write_batch_at(
        &[WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![0u64],
            value: vec![],
            keys: None,
            cond: None,
            ttl_ms: None,
        }],
        None,
    )
    .unwrap();
    assert_eq!(db.commit_ts(), 501);
    assert_eq!(db.resolved_ts().unwrap(), 501, "and it is stored");
}
