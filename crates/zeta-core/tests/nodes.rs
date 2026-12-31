//! The meta group's table of nodes (R-REPL-4b).

use std::sync::Arc;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

/// Removing, admitting and recording where a node is change only what they name,
/// each idempotent; the table is the meta group's alone.
// spec: R-REPL-4b, R-K8S-3
#[test]
fn the_table_of_nodes_records_removals_and_places() {
    let located = |slot, zone: &str, region: &str| NodeChange::Located {
        slot,
        zone: zone.into(),
        region: region.into(),
    };
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    assert!(db.nodes().is_empty());
    db.change_nodes_at(&located(2, "b", "r"), Some(1)).unwrap();
    db.change_nodes_at(&NodeChange::Remove(vec![2, 3]), Some(2))
        .unwrap();
    db.change_nodes_at(&NodeChange::Remove(vec![3]), Some(3))
        .unwrap();
    assert_eq!(db.removed_nodes(), [2, 3].into());
    let place = || {
        let n = &db.nodes()[&2];
        (n.zone.clone(), n.region.clone())
    };
    assert_eq!(place(), ("b".into(), "r".into()));
    db.change_nodes_at(&NodeChange::Admit(vec![3]), Some(4))
        .unwrap();
    assert_eq!(db.removed_nodes(), [2].into());
    assert_eq!(db.applied_index(), 4);
    // What a node could not tell stays as it was, but no region stays with
    // another zone.
    for (i, (zone, region), want) in [
        (5, ("b", ""), ("b", "r")),
        (6, ("", "s"), ("b", "s")),
        (7, ("c", ""), ("c", "")),
        (8, ("", "t"), ("c", "t")),
    ] {
        db.change_nodes_at(&located(2, zone, region), Some(i))
            .unwrap();
        assert_eq!(place(), (want.0.into(), want.1.into()));
    }
    assert_eq!(db.removed_nodes(), [2].into());
    let long = "z".repeat(200);
    for (zone, region) in [(&*long, ""), ("", &*long)] {
        assert!(matches!(
            db.change_nodes_at(&located(1, zone, region), Some(9)),
            Err(Error::LimitExceeded(_))
        ));
    }

    let store = Arc::new(
        zeta_core::lsm::Lsm::open(Arc::new(SimVfs::new()), "s", DbOptions::default()).unwrap(),
    );
    let other = Db::open_group(store, 1).unwrap();
    assert!(matches!(
        other.change_nodes_at(&NodeChange::Remove(vec![2]), Some(1)),
        Err(Error::InvalidArgument(_))
    ));
}

/// The table of placements changes only by a change planned against its
/// present version. New replicas get ids that no replica of the slot had, and
/// those they replace leave until the group reports that it does without
/// them. It survives a restart, and an error changes nothing.
// spec: R-PART-7
#[test]
fn the_table_of_placements_gives_each_replica_an_id_of_its_own() {
    let vfs = Arc::new(SimVfs::new());
    let open = || Db::open(vfs.clone(), "state", DbOptions::default()).unwrap();
    let db = open();
    let r = |id, node| PlacedReplica { id, node };
    let change = |after, groups| PlacementChange {
        after,
        factor: (after == 0).then_some(3),
        in_use: (after == 0).then_some(1),
        home: None,
        groups,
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
    // Planned before another change; a group that does not exist is done, or
    // the meta group is placed; a replica is unknown; two on one node; none at
    // all.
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
    let x = db.placement().groups[&1].clone();
    assert_eq!((x.version, &x.leaving), (7, &vec![r(3, 3)]));
    assert_eq!(x.replicas, [r(1, 1), r(2, 2), new]);
    // Another order is nothing for the group to carry out.
    let on = vec![r(2, 2), r(1, 1), new];
    db.change_placement_at(&change(7, vec![(1, Place::On(on))]), Some(8))
        .unwrap();
    db.change_placement_at(&change(8, vec![(1, Place::Done)]), Some(9))
        .unwrap();
    let t = db.placement();
    assert_eq!((t.version, t.factor, t.groups[&1].version), (9, 3, 7));
    assert_eq!(t.groups[&1].replicas, [r(2, 2), r(1, 1), new]);
    assert!(t.groups[&1].leaving.is_empty());
    // Node 2 cannot take up another while it still holds the one that leaves.
    let on = vec![r(1, 1), new];
    db.change_placement_at(&change(9, vec![(1, Place::On(on))]), Some(10))
        .unwrap();
    refused(
        change(10, vec![(1, Place::On(vec![r(1, 1), new, r(0, 2)]))]),
        11,
    );
    // But that one may come back, for another to go.
    let x = db.placement().groups[&1].clone();
    assert_eq!((x.version, x.done, &x.leaving), (10, 7, &vec![r(2, 2)]));
    let on = vec![r(1, 1), r(2, 2)];
    db.change_placement_at(&change(10, vec![(1, Place::On(on))]), Some(11))
        .unwrap();
    let t = db.placement();
    let x = &t.groups[&1];
    assert_eq!((x.version, x.done, &x.leaving), (11, 7, &vec![new]));

    // A group begins with new replicas, all of which found it until it says that
    // it is done.
    refused(change(11, vec![(2, Place::On(vec![r(1, 1)]))]), 12);
    let on = vec![r(0, node), r(0, 1)];
    db.change_placement_at(&change(11, vec![(2, Place::On(on))]), Some(12))
        .unwrap();
    let born = [r(3 | 12 << SLOT_BITS, node), r(1 | 12 << SLOT_BITS, 1)];
    let founders = |v: &[PlacedReplica]| v.iter().map(|r| r.id).collect::<Vec<_>>();
    let x = db.placement().groups[&2].clone();
    assert_eq!((x.version, x.done, &x.replicas[..]), (12, 0, &born[..]));
    assert_eq!(x.founders(), founders(&born));
    let on = vec![r(0, 2), born[1]];
    db.change_placement_at(&change(12, vec![(2, Place::On(on))]), Some(13))
        .unwrap();
    let mut all = db.placement().groups[&2].founders();
    all.sort_unstable_by_key(|id| std::cmp::Reverse(*id));
    assert_eq!(all, founders(&born));
    assert!(!db.placement().takes(2));
    let spare = PlacementChange {
        in_use: Some(2),
        ..change(13, vec![(2, Place::Done)])
    };
    db.change_placement_at(&spare, Some(14)).unwrap();
    let t = db.placement();
    assert!(t.takes(2) && t.groups[&2].founders().is_empty());

    while db.checkpoint().unwrap() < 14 {
        db.background_work().unwrap();
    }
    let copy = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    let (index, data) = db.export_snapshot().unwrap();
    copy.import_snapshot(&data, index, 1).unwrap();
    assert_eq!(copy.placement(), t);
    drop(db);
    assert_eq!(open().placement(), t);
}

/// Groups are led in the regions of the cluster's home or their own. A home
/// names regions that have nodes, and two if there are three; one group in use
/// always has the cluster's. New keyspaces go where theirs is. All survives a
/// restart, and an error changes nothing.
// spec: R-PART-9
#[test]
fn homes_say_where_groups_and_keyspaces_belong() {
    let vfs = Arc::new(SimVfs::new());
    let open = || Db::open(vfs.clone(), "state", DbOptions::default()).unwrap();
    let db = open();
    let on = |id| Place::On(vec![PlacedReplica { id, node: id }]);
    let first = PlacementChange {
        factor: Some(1),
        in_use: Some(3),
        groups: vec![(1, on(1)), (2, on(2)), (3, on(3))],
        ..PlacementChange::default()
    };
    db.change_placement_at(&first, Some(1)).unwrap();
    let home = |group, regions: &[&str]| PlacementChange {
        home: Some((group, regions.iter().map(|r| r.to_string()).collect())),
        ..PlacementChange::default()
    };
    let refused = |c: PlacementChange, why: &str| {
        let before = db.placement();
        let e = db.change_placement_at(&c, Some(90)).unwrap_err();
        assert!(matches!(e, Error::InvalidArgument(_)), "{e}");
        assert!(e.to_string().contains(why), "{e}");
        assert_eq!(db.placement(), before);
    };
    refused(home(0, &["a"]), "no node has reported its region");
    for (slot, region) in [(1, "a"), (2, "b"), (3, "")] {
        let located = NodeChange::Located {
            slot,
            zone: "z".into(),
            region: region.into(),
        };
        db.change_nodes_at(&located, Some(1 + slot)).unwrap();
    }
    refused(home(0, &["x"]), "the nodes are in a, b");
    refused(home(0, &["a", "a"]), "twice");
    refused(home(4, &["a"]), "no group 4");
    // One is enough for two regions, but not for three.
    db.change_placement_at(&home(0, &["a"]), Some(5)).unwrap();
    let located = NodeChange::Located {
        slot: 3,
        zone: String::new(),
        region: "c".into(),
    };
    db.change_nodes_at(&located, Some(6)).unwrap();
    refused(home(0, &["b"]), "second region");
    db.change_placement_at(&home(0, &["a", "b"]), Some(7))
        .unwrap();
    db.change_placement_at(&home(2, &["b", "a"]), Some(8))
        .unwrap();
    let t = db.placement();
    assert_eq!(t.home_of(1), ["a", "b"]);
    assert_eq!(t.home_of(2), ["b", "a"]);
    assert_eq!((t.rank(2, "b"), t.rank(2, "a"), t.rank(2, "c")), (0, 1, 2));

    // Keyspaces: two groups have the cluster's home, one another.
    let mut at = 8;
    let mut define = |name: &str, home: &str| {
        at += 1;
        let d = db.define_keyspace_at(name, &[], false, home, 4, Some(at));
        d.map(|d| d.group)
    };
    let groups = ["k1", "k2", "k3"].map(|k| define(k, "").unwrap());
    assert_eq!(groups, [1, 3, 1]);
    assert_eq!(define("k4", "b"), Ok(2));
    assert_eq!(define("k5", "a"), Ok(3));
    let e = define("k6", "c").unwrap_err();
    assert!(e.to_string().contains("there are homes in a, b"), "{e}");
    let e = define("k7", &"r".repeat(200)).unwrap_err();
    assert!(matches!(e, Error::LimitExceeded(_)), "{e}");
    // One that exists stays where it is.
    assert_eq!(define("k4", "a"), Ok(2));

    // Fewer groups: not if what is in one has no other with the same home.
    let in_use = |n| PlacementChange {
        in_use: Some(n),
        ..PlacementChange::default()
    };
    refused(in_use(1), "\"k4\" is in group 2");
    db.change_placement_at(&in_use(2), Some(20)).unwrap();
    refused(
        home(1, &["b", "a"]),
        "no group would have the cluster's home",
    );
    db.change_placement_at(&home(2, &[]), Some(21)).unwrap();
    db.change_placement_at(&in_use(1), Some(22)).unwrap();
    db.change_placement_at(&in_use(2), Some(23)).unwrap();
    db.change_placement_at(&home(2, &["b", "a"]), Some(24))
        .unwrap();

    let t = db.placement();
    while db.checkpoint().unwrap() < 24 {
        db.background_work().unwrap();
    }
    drop(db);
    assert_eq!(open().placement(), t);
}
