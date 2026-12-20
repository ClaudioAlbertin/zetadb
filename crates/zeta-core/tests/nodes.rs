//! The meta range's table of nodes (R-REPL-4b).

use std::sync::Arc;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

/// Removing, admitting and recording a zone change only what they name,
/// each idempotent; the table is the meta range's alone.
// spec: R-REPL-4b
#[test]
fn the_table_of_nodes_records_removals_and_zones() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    assert!(db.nodes().is_empty());
    db.change_nodes_at(&NodeChange::Zone(2, "b".into()), Some(1))
        .unwrap();
    db.change_nodes_at(&NodeChange::Remove(vec![2, 3]), Some(2))
        .unwrap();
    db.change_nodes_at(&NodeChange::Remove(vec![3]), Some(3))
        .unwrap();
    assert_eq!(db.removed_nodes(), [2, 3].into());
    assert_eq!(db.nodes()[&2].zone, "b");
    db.change_nodes_at(&NodeChange::Admit(vec![3]), Some(4))
        .unwrap();
    assert_eq!(db.removed_nodes(), [2].into());
    assert_eq!(db.applied_index(), 4);
    assert!(matches!(
        db.change_nodes_at(&NodeChange::Zone(1, "z".repeat(200)), Some(5)),
        Err(Error::LimitExceeded(_))
    ));

    let store = Arc::new(
        zeta_core::lsm::Lsm::open(Arc::new(SimVfs::new()), "s", DbOptions::default()).unwrap(),
    );
    let other = Db::open_range(store, 1).unwrap();
    assert!(matches!(
        other.change_nodes_at(&NodeChange::Remove(vec![2]), Some(1)),
        Err(Error::InvalidArgument(_))
    ));
}
