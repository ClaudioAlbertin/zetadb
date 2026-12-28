use std::sync::Arc;

use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::{Db, DbOptions};

use super::*;
use MemberChange::*;

/// A cluster that carries out every change to the table at once, as far as
/// its nodes are up.
struct Cluster {
    db: Db,
    index: u64,
    nodes: BTreeMap<u64, Node>,
}

fn node(id: u64, zone: &str) -> Node {
    Node {
        id,
        zone: zone.into(),
        removed: false,
        live: true,
        lost: false,
    }
}

impl Cluster {
    /// Nodes 1, 2 and on, in these zones.
    fn new(groups: u32, zones: &[&str], factor: usize) -> Cluster {
        let nodes: BTreeMap<u64, Node> = (1..).zip(zones).map(|(s, z)| (s, node(s, z))).collect();
        let mut c = Cluster {
            db: Db::open(Arc::new(SimVfs::new()), "s", DbOptions::default()).unwrap(),
            index: 5,
            nodes,
        };
        let slots = c.nodes.keys().copied().collect();
        c.apply(first_placement(1..=groups, &slots, factor));
        c
    }

    fn apply(&mut self, change: PlacementChange) {
        self.index += 1;
        let before = self.db.placement();
        self.db
            .change_placement_at(&change, Some(self.index))
            .unwrap();
        // At most one replica comes with a change, and one goes.
        for (group, x) in &self.db.placement().groups {
            let Some(was) = before.groups.get(group) else {
                continue;
            };
            let new = x.replicas.iter().filter(|r| !was.replicas.contains(r));
            assert!(new.count() <= 1 && x.leaving.len() <= was.leaving.len() + 1);
            // It gives none up for nothing, unless fewer are wanted or fewer
            // nodes are left.
            let stay = self.nodes.values().filter(|n| !n.removed && !n.lost);
            let want = stay.count().min(before.factor as usize);
            let (had, has) = (was.replicas.len(), x.replicas.len());
            assert!(has >= had.min(want), "{was:?} {x:?}");
        }
    }

    /// The version that a group has carried out: its entry's, once each
    /// new replica could get the group's data. A node that lost its data has
    /// none of the replicas it had.
    fn carried(&self, group: u32) -> u64 {
        let x = &self.db.placement().groups[&group];
        let there = |r: &PlacedReplica| {
            let node = self.nodes.get(&slot_of(r.id));
            node.is_some_and(|n| n.id == r.node && (n.live || !x.is_new(r)))
        };
        if x.replicas.iter().all(there) {
            x.version
        } else {
            0
        }
    }

    /// The next change to the table, if the groups do what they can.
    fn next(&self) -> Option<PlacementChange> {
        self.plan(|r| self.carried(r))
    }

    fn plan(&self, carried: impl Fn(u32) -> u64) -> Option<PlacementChange> {
        plan_placement(&self.db.placement(), &self.nodes, &BTreeSet::new(), carried)
    }

    /// Until nothing is left to do; how many replicas were placed.
    fn settle(&mut self) -> usize {
        let mut placed = 0;
        for _ in 0..10_000 {
            let Some(c) = self.next() else {
                self.check();
                return placed;
            };
            let new = |(_, p): &(u32, Place)| match p {
                Place::On(on) => on.iter().filter(|r| r.id == 0).count(),
                Place::Done => 0,
            };
            placed += c.groups.iter().map(new).sum::<usize>();
            self.apply(c);
        }
        panic!("never settles: {:?}", self.db.placement());
    }

    /// Until nothing is left to do, with nodes that are down.
    fn settle_down(&mut self) {
        for _ in 0..10_000 {
            let Some(c) = self.next() else {
                return;
            };
            self.apply(c);
        }
        panic!("never settles: {:?}", self.db.placement());
    }

    fn loads(&self, of: impl Fn(&Placed) -> Vec<PlacedReplica>) -> BTreeMap<u64, usize> {
        let stay = self.nodes.iter().filter(|(_, n)| !n.removed);
        let mut n: BTreeMap<u64, usize> = stay.map(|(s, _)| (*s, 0)).collect();
        for x in self.db.placement().groups.values() {
            for r in of(x) {
                *n.get_mut(&slot_of(r.id)).expect("on a removed node") += 1;
            }
        }
        n
    }

    /// Every group has its replicas, on nodes of their own, in as many zones
    /// as can be, and every node about as many as the others.
    fn check(&self) {
        let t = self.db.placement();
        let stay: Vec<&Node> = self.nodes.values().filter(|n| !n.removed).collect();
        let want = (t.factor as usize).min(stay.len());
        let zones: BTreeSet<&str> = stay.iter().map(|n| n.zone.as_str()).collect();
        for (group, x) in &t.groups {
            assert!(
                x.leaving.is_empty(),
                "group {group}: {x:?} {:?}",
                self.nodes
            );
            assert_eq!(x.replicas.len(), want, "group {group}: {x:?}");
            let slots: BTreeSet<u64> = x.replicas.iter().map(|r| slot_of(r.id)).collect();
            assert_eq!(slots.len(), want);
            if !zones.contains("") {
                let in_zones: BTreeSet<&str> =
                    slots.iter().map(|s| self.nodes[s].zone.as_str()).collect();
                // Unless a zone has too few nodes to be one of them.
                assert_eq!(in_zones.len(), want.min(zones.len()), "group {group}");
            }
        }
        if zones.len() <= 1 {
            let of = self.loads(|x| x.replicas.clone());
            assert!(of.values().max().unwrap() - of.values().min().unwrap() <= 1);
        }
    }
}

/// A new cluster of nodes without zones is nearly even already. One in zones is
/// corrected, and one that gets a node hands it its share, and no more.
// spec: R-PART-7, R-HA-1
#[test]
fn replicas_spread_over_zones_and_nodes() {
    assert_eq!(Cluster::new(10, &[""; 5], 3).settle(), 0);
    // Two groups more: two nodes got two replicas more than another.
    assert_eq!(Cluster::new(12, &[""; 5], 3).settle(), 1);
    let zones = ["a", "a", "b", "b", "c", "c"];
    let mut c = Cluster::new(12, &zones, 3);
    assert!(c.settle() > 0);
    let even = c.loads(|x| x.replicas.clone());
    assert!(even.values().all(|n| *n == 6), "{even:?}");

    let mut c = Cluster::new(12, &[""; 3], 3);
    for (slot, share) in [(4, 9), (5, 7), (6, 6)] {
        c.nodes.insert(slot, node(slot | 9 << SLOT_BITS, ""));
        let moved = c.settle();
        let of = c.loads(|x| x.replicas.clone());
        assert!((share..=share + 1).contains(&of[&slot]), "{of:?}");
        assert_eq!(moved, of[&slot], "only what the new node got");
        let leads = c.loads(|x| vec![x.replicas[0]]);
        assert!(leads.values().max().unwrap() - leads.values().min().unwrap() <= 1);
    }
}

/// A removed node's replicas go to others, or are dropped once every node
/// left has one; a node that lost its data gets its own back.
// spec: R-PART-7, R-REPL-4b
#[test]
fn replicas_leave_removed_nodes_and_return_to_empty_ones() {
    let mut c = Cluster::new(6, &["a", "b", "c", "a"], 3);
    c.settle();
    c.nodes.get_mut(&2).unwrap().removed = true;
    c.settle();
    c.nodes.get_mut(&3).unwrap().removed = true;
    c.settle();
    assert_eq!(c.db.placement().groups[&1].replicas.len(), 2);
    c.nodes.get_mut(&3).unwrap().removed = false;
    c.settle();

    let mut c = Cluster::new(6, &[""; 5], 3);
    let had = c.loads(|x| x.replicas.clone());
    let slots = |x: &Placed| -> Vec<u64> { x.replicas.iter().map(|r| slot_of(r.id)).collect() };
    let was = c.db.placement();
    let new = 2 | 77 << SLOT_BITS;
    c.nodes.get_mut(&2).unwrap().id = new;
    assert_eq!(c.settle(), had[&2]);
    for (group, x) in &c.db.placement().groups {
        assert_eq!(slots(x), slots(&was.groups[group]));
        for r in x.replicas.iter().filter(|r| slot_of(r.id) == 2) {
            assert!(r.node == new && r.id != 2);
        }
    }
}

/// A node that is down keeps its replicas and gets none; a new replica on a
/// node that was lost is placed elsewhere; and a group is left alone until it
/// has carried out its entry.
// spec: R-PART-7, R-HA-5
#[test]
fn only_a_new_replica_leaves_a_node_that_is_down() {
    let mut c = Cluster::new(6, &[""; 5], 3);
    for (_, n) in c.nodes.iter_mut().filter(|(s, _)| **s == 2) {
        (n.live, n.lost) = (false, true);
    }
    assert_eq!(c.next(), None);
    c.nodes.get_mut(&1).unwrap().removed = true;
    // Group 3 is on 4, 5 and 1; groups it shares with nobody else.
    let change = c.next().unwrap();
    let (group, Place::On(on)) = &change.groups[0] else {
        panic!("{change:?}")
    };
    let group = *group;
    let to = on.iter().find(|r| r.id == 0).unwrap().node;
    assert_ne!(to, 2);
    c.apply(change);
    let carried = |_| 0;
    let waits = |p: Option<PlacementChange>| p.is_none_or(|p| p.groups[0].0 != group);
    assert!(waits(c.plan(carried)));
    let n = c.nodes.get_mut(&to).unwrap();
    n.live = false;
    assert!(waits(c.plan(carried)), "down only for a moment");
    c.nodes.get_mut(&to).unwrap().lost = true;
    c.nodes.insert(6, node(6, ""));
    let change = c.plan(carried).unwrap();
    assert_eq!(change.groups[0].0, group);
    c.apply(change);
    let x = &c.db.placement().groups[&group];
    // The replica that was to go still has the group, so it stays for now.
    assert!(x.replicas.contains(&PlacedReplica { id: 1, node: 1 }));
    assert_eq!(x.leaving.len(), 1);
    assert_eq!(slot_of(x.leaving[0].id), to);
    c.settle_down();
    let x = &c.db.placement().groups[&group];
    assert!(x.replicas.iter().all(|r| ![1, to].contains(&slot_of(r.id))));
}

/// A move to a node that is lost is undone, and leaves the group with the
/// replicas it had.
// spec: R-PART-7, R-HA-5
#[test]
fn a_move_that_fails_is_undone() {
    let mut c = Cluster::new(1, &[""; 3], 3);
    let was = c.db.placement().groups[&1].replicas.clone();
    c.nodes.insert(4, node(4 | 9 << SLOT_BITS, ""));
    let on = |c: &Cluster| {
        let x = c.db.placement().groups[&1].clone();
        let mut on: Vec<u64> = x.replicas.iter().map(|r| slot_of(r.id)).collect();
        on.sort_unstable();
        (on, x)
    };
    let mut on_four = was.clone();
    on_four[2] = PlacedReplica {
        id: 0,
        node: 4 | 9 << SLOT_BITS,
    };
    c.apply(PlacementChange {
        after: c.db.placement().version,
        factor: None,
        groups: vec![(1, Place::On(on_four))],
    });
    let x = c.db.placement().groups[&1].clone();
    let left = x.leaving[0];
    let down = |c: &mut Cluster, slot: u64| {
        let n = c.nodes.get_mut(&slot).unwrap();
        (n.live, n.lost) = (false, true);
    };
    down(&mut c, 4);
    // Not while the one that left cannot come back either: it is waited for.
    c.nodes.get_mut(&slot_of(left.id)).unwrap().live = false;
    assert_eq!(c.next(), None);
    c.nodes.get_mut(&slot_of(left.id)).unwrap().live = true;
    c.settle_down();
    let (slots, x) = on(&c);
    assert_eq!(slots, [1, 2, 3]);
    assert!(was.iter().all(|r| x.replicas.contains(r)), "the same ones");
}

/// A new replica on a node that never returns does not hold up its group, even
/// if the group's entry changed since. One that held the group is waited for,
/// whatever its leader last announced.
// spec: R-PART-7, R-HA-5
#[test]
fn a_replica_is_new_until_its_group_is_done() {
    let mut c = Cluster::new(1, &[""; 3], 3);
    c.nodes.insert(4, node(4, ""));
    c.nodes.get_mut(&3).unwrap().removed = true;
    let first = c.next().unwrap();
    c.apply(first);
    let has = |c: &Cluster, slot: u64| {
        let x = c.db.placement().groups[&1].clone();
        x.replicas.iter().any(|r| slot_of(r.id) == slot)
    };
    assert!(has(&c, 4));
    // Before it is done, node 1 loses its data, and gets another replica.
    let n = c.nodes.get_mut(&4).unwrap();
    n.live = false;
    c.nodes.get_mut(&1).unwrap().id = 1 | 7 << SLOT_BITS;
    let second = c.next().unwrap();
    c.apply(second);
    assert_eq!(c.next(), None, "node 4 may be back soon");
    c.nodes.get_mut(&4).unwrap().lost = true;
    c.nodes.insert(5, node(5, ""));
    c.settle_down();
    assert!(!has(&c, 4) && has(&c, 5));

    // Node 5 took part. Nothing is known of the group now, as after a change
    // of leader, and node 5 is down.
    let n = c.nodes.get_mut(&5).unwrap();
    (n.live, n.lost) = (false, true);
    assert_eq!(c.plan(|_| 0), None);
}

/// Fewer replicas are wanted: those on nodes that are down go first.
// spec: R-HA-1, R-PART-7
#[test]
fn a_lower_factor_keeps_the_live_replicas() {
    let mut c = Cluster::new(1, &[""; 5], 5);
    for slot in [2, 4] {
        c.nodes.get_mut(&slot).unwrap().live = false;
    }
    c.apply(PlacementChange {
        after: 0,
        factor: Some(3),
        groups: Vec::new(),
    });
    c.settle_down();
    let x = c.db.placement().groups[&1].clone();
    let mut on: Vec<u64> = x.replicas.iter().map(|r| r.id).collect();
    on.sort_unstable();
    assert_eq!(on, [1, 3, 5]);
}

/// Whatever happens to the nodes, the table settles, and is as even as they
/// allow.
// spec: R-PART-7
#[test]
fn placement_settles_whatever_comes() {
    let mut rng = SimRng::new(11);
    let mut below = |n: u64| rng.below(n as usize) as u64;
    for _ in 0..2000 {
        let zones = ["a", "b", "c"];
        let zoned = below(2) == 0;
        let zone = |i: u64| if zoned { zones[(i % 3) as usize] } else { "" };
        let n = 3 + below(6);
        let all: Vec<&str> = (1..=n).map(zone).collect();
        let factor = 1 + below(5) as usize;
        let mut c = Cluster::new(1 + below(20) as u32, &all, factor);
        for _ in 0..8 {
            let slot = 1 + below(c.nodes.len() as u64);
            let left = c.nodes.values().filter(|n| !n.removed).count();
            let x = c.nodes.get_mut(&slot).unwrap();
            match below(7) {
                0 if left > 1 => x.removed = true,
                1 => x.removed = false,
                2 => x.id = slot | (1 + below(1 << 20)) << SLOT_BITS,
                3 => (x.live, x.lost) = (false, below(2) == 0),
                4 => (x.live, x.lost) = (true, false),
                5 => {
                    let factor = Some(1 + below(5) as u32);
                    c.apply(PlacementChange {
                        after: 0,
                        factor,
                        groups: Vec::new(),
                    });
                }
                _ => {
                    let slot = c.nodes.len() as u64 + 1;
                    c.nodes
                        .insert(slot, node(slot | 3 << SLOT_BITS, zone(slot)));
                }
            }
            // Some of the way, then something else happens.
            for _ in 0..below(6) {
                if let Some(p) = c.next() {
                    c.apply(p);
                }
            }
        }
        // With nodes down, and then with all of them.
        for n in c.nodes.values_mut().filter(|n| !n.live) {
            n.lost = true;
        }
        c.settle_down();
        for n in c.nodes.values_mut() {
            (n.live, n.lost) = (true, false);
        }
        if zoned && c.nodes.values().filter(|n| !n.removed).count() < 6 {
            continue; // A zone may have too few nodes left to check.
        }
        c.settle();
    }
}

/// The steps of a move: add, hand over, swap, or promote and remove, and
/// nothing by an older table or without a live majority.
// spec: R-PART-7, R-REPL-4
#[test]
fn a_group_moves_one_change_at_a_time() {
    let r = |id: u64| PlacedReplica { id, node: id };
    let new = 5 | 40 << SLOT_BITS;
    let placed = |on: &[u64], version| Placed {
        version,
        done: 0,
        replicas: on.iter().map(|&i| r(i)).collect(),
        leaving: Vec::new(),
    };
    let to = placed(&[1, 2, new], 40);
    let plan = |p: &Placed, follows, v: &[u64], l: &[u64], me, dead: &[u64], behind: &[u64]| {
        let matched = |id: u64| {
            let at = if behind.contains(&id) { 10 } else { 100 };
            (!dead.contains(&id)).then_some(at)
        };
        plan_move(p, follows, v, l, me, |s| s != 9, matched, 100)
    };
    let change = |c| Some(Move::Change(c));
    let all = &[1, 2, 3][..];
    assert_eq!(plan(&to, 7, all, &[], 1, &[], &[]), change(AddLearner(new)));
    assert_eq!(plan(&to, 41, all, &[], 1, &[], &[]), None, "an older table");
    assert_eq!(plan(&to, 40, all, &[new], 1, &[], &[new]), None);
    assert_eq!(plan(&to, 40, all, &[new], 1, &[new], &[]), None);
    // A learner that is down, or a node without an address, holds up no other.
    let six = 6 | 41 << SLOT_BITS;
    let two = placed(&[1, new, 9 | 41 << SLOT_BITS, six], 41);
    assert_eq!(plan(&two, 41, all, &[new], 1, &[], &[new]), None);
    assert_eq!(
        plan(&two, 41, all, &[new], 1, &[new], &[]),
        change(AddLearner(six))
    );
    assert_eq!(
        plan(&to, 40, all, &[new], 1, &[], &[]),
        change(Swap(new, 3))
    );
    // Never the leader itself: it hands over first, if there is another voter,
    // or votes beside the new one.
    let over = |to| Some(Move::HandOver(to));
    assert_eq!(plan(&to, 40, all, &[new], 3, &[1], &[]), over(2));
    let alone = placed(&[new], 40);
    assert_eq!(
        plan(&alone, 40, &[1], &[new], 1, &[], &[]),
        change(Promote(new))
    );
    assert_eq!(plan(&alone, 40, &[1, new], &[], 1, &[], &[]), over(new));
    // One replica more, with none to go; and of two to go, the dead one first.
    let more = placed(&[1, 2, 3, new], 40);
    assert_eq!(
        plan(&more, 40, all, &[new], 1, &[], &[]),
        change(Promote(new))
    );
    let two = placed(&[1, new], 40);
    assert_eq!(
        plan(&two, 40, all, &[new], 1, &[3], &[]),
        change(Swap(new, 3))
    );
    let four = &[1, 2, 3, new][..];
    assert_eq!(plan(&to, 40, four, &[], 1, &[], &[]), change(Remove(3)));
    assert_eq!(plan(&to, 40, four, &[], 1, &[3], &[]), change(Remove(3)));
    assert_eq!(
        plan(&to, 40, four, &[], 1, &[2, new], &[]),
        None,
        "one of three would be live"
    );
    assert_eq!(
        plan(&to, 40, four, &[], 3, &[1], &[new]),
        Some(Move::HandOver(2))
    );
    assert_eq!(plan(&to, 40, &[1, 2, new], &[], 1, &[], &[]), None);
    // Chosen anew before the learner voted.
    let other = 4 | 41 << SLOT_BITS;
    let to = placed(&[1, 2, other], 41);
    assert_eq!(plan(&to, 40, all, &[new], 1, &[], &[]), change(Remove(new)));
    // Nothing to change: the version alone is recorded.
    let same = placed(all, 6);
    assert_eq!(plan(&same, 0, all, &[], 1, &[], &[]), change(Record));
    assert_eq!(plan(&same, 6, all, &[], 1, &[], &[]), None);
    let far = placed(&[1, 2, 9 | 50 << SLOT_BITS], 50);
    assert_eq!(plan(&far, 6, all, &[], 1, &[], &[]), None, "no address");
}

/// A node takes up what the table gives it, once, and deletes what the table
/// no longer names, but not by a copy too old to name it.
// spec: R-PART-7, R-REPL-4c
#[test]
fn a_node_holds_what_the_table_says() {
    let (me, id) = (2 | 7 << SLOT_BITS, 2 | 40 << SLOT_BITS);
    let named = Placed {
        version: 40,
        done: 0,
        replicas: vec![
            PlacedReplica { id: 1, node: 1 },
            PlacedReplica { id, node: me },
        ],
        leaving: vec![PlacedReplica { id: 2, node: 2 }],
    };
    let plan = |version, p, node, held, last| plan_replica(version, p, node, held, last);
    assert_eq!(plan(40, Some(&named), me, 0, 0), Some(Hold::Assign(id)));
    assert_eq!(plan(40, Some(&named), me, id, id), None);
    assert_eq!(plan(40, Some(&named), me, 0, id), None, "deleted before");
    assert_eq!(plan(40, Some(&named), 2 | 8 << SLOT_BITS, 0, 0), None);
    // One on its way out stays until it is out.
    assert_eq!(plan(40, Some(&named), 2, 2, 2), None);
    let gone = Placed::default();
    assert_eq!(plan(41, Some(&gone), me, id, id), Some(Hold::Retire));
    assert_eq!(plan(39, Some(&gone), me, id, id), None);
    assert_eq!(plan(0, None, me, id, id), None, "no table yet");
}
