//! Change feeds (R-CDC-1..6): which keyspaces keep one.

use std::sync::Arc;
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
