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

/// The table of placements changes only by a change planned against its
/// present version. New replicas get ids that no replica of the slot had, and
/// those they replace leave until the range reports that it does without
/// them. It survives a restart, and an error changes nothing.
// spec: R-PART-7
#[test]
fn the_table_of_placements_gives_each_replica_an_id_of_its_own() {
    let vfs = Arc::new(SimVfs::new());
    let open = || Db::open(vfs.clone(), "state", DbOptions::default()).unwrap();
    let db = open();
    let r = |id, node| PlacedReplica { id, node };
    let change = |after, ranges| PlacementChange {
        after,
        factor: (after == 0).then_some(3),
        ranges,
    };
    let founders = vec![r(1, 1), r(2, 2), r(3, 3)];
    db.change_placement_at(&change(0, vec![(1, Place::On(founders.clone()))]), Some(5))
        .unwrap();
    let refused = |c, at| {
        let was = db.placement();
        let e = db.change_placement_at(&c, Some(at)).unwrap_err();
        assert!(matches!(e, Error::InvalidArgument(_)), "{e}");
        assert_eq!(db.placement(), was);
    };
    // Planned before another change; a range, and a replica, unknown; two on
    // one node; none at all.
    refused(change(4, vec![(1, Place::Done)]), 6);
    refused(change(5, vec![(2, Place::Done)]), 6);
    refused(change(5, vec![(0, Place::On(founders.clone()))]), 6);
    refused(change(5, vec![(1, Place::On(vec![r(4, 4)]))]), 6);
    refused(change(5, vec![(1, Place::On(vec![r(1, 1), r(0, 1)]))]), 6);
    refused(change(5, vec![(1, Place::On(vec![]))]), 6);

    // Slot 3 lost its data, and node 9 with another id takes its place.
    let node = 3 | 9 << SLOT_BITS;
    let on = vec![r(1, 1), r(2, 2), r(0, node)];
    db.change_placement_at(&change(5, vec![(1, Place::On(on))]), Some(7))
        .unwrap();
    let new = r(3 | 7 << SLOT_BITS, node);
    let x = db.placement().ranges[&1].clone();
    assert_eq!((x.version, &x.leaving), (7, &vec![r(3, 3)]));
    assert_eq!(x.replicas, [r(1, 1), r(2, 2), new]);
    // Another order is nothing for the range to carry out.
    let on = vec![r(2, 2), r(1, 1), new];
    db.change_placement_at(&change(7, vec![(1, Place::On(on))]), Some(8))
        .unwrap();
    db.change_placement_at(&change(8, vec![(1, Place::Done)]), Some(9))
        .unwrap();
    let t = db.placement();
    assert_eq!((t.version, t.factor, t.ranges[&1].version), (9, 3, 7));
    assert_eq!(t.ranges[&1].replicas, [r(2, 2), r(1, 1), new]);
    assert!(t.ranges[&1].leaving.is_empty());
    // Node 2 cannot take up another while it still holds the one that leaves.
    let on = vec![r(1, 1), new];
    db.change_placement_at(&change(9, vec![(1, Place::On(on))]), Some(10))
        .unwrap();
    refused(
        change(10, vec![(1, Place::On(vec![r(1, 1), new, r(0, 2)]))]),
        11,
    );
    // But that one may come back, for another to go.
    let x = db.placement().ranges[&1].clone();
    assert_eq!((x.version, x.done, &x.leaving), (10, 7, &vec![r(2, 2)]));
    let on = vec![r(1, 1), r(2, 2)];
    db.change_placement_at(&change(10, vec![(1, Place::On(on))]), Some(11))
        .unwrap();
    let t = db.placement();
    let x = &t.ranges[&1];
    assert_eq!((x.version, x.done, &x.leaving), (11, 7, &vec![new]));

    while db.checkpoint().unwrap() < 11 {
        db.background_work().unwrap();
    }
    let copy = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    let (index, data) = db.export_snapshot().unwrap();
    copy.import_snapshot(&data, index, 1).unwrap();
    assert_eq!(copy.placement(), t);
    drop(db);
    assert_eq!(open().placement(), t);
}
