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
        region: String::new(),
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

    /// How many replicas were placed until nothing is left to do, with a node that
    /// did not say its region.
    fn settle_with_silent(&mut self) -> usize {
        let version = self.db.placement().version;
        self.settle_down();
        (self.db.placement().version - version) as usize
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

    /// What a cluster does about its groups and shards: one thing, by chance.
    /// Returns 1 if a group goes to other nodes to carry shards.
    fn step(&mut self, rng: &mut SimRng) -> usize {
        let (table, dir) = (self.db.placement(), self.db.directory());
        if rng.chance(1, 2) {
            // A shard gets to the next group, or stays where it is.
            let moving = dir.moving();
            if !moving.is_empty() {
                let (d, to) = moving[rng.below(moving.len())];
                let to = if rng.chance(1, 8) { d.group } else { to };
                self.index += 1;
                let at = Some(self.index);
                self.db.move_shard_at(d.id, to, d.term + 1, at).unwrap();
            }
            return 0;
        }
        let next = plan_placement(&table, &self.nodes, &dir.busy(), |r| self.carried(r));
        self.index += 1;
        let at = Some(self.index);
        if let Some(change) = next {
            self.db.change_placement_at(&change, at).unwrap();
            return 0;
        }
        let steps = plan_shards(&table, &dir, &self.nodes);
        assert!(steps.shards.len() <= MAX_STEPS);
        for s in steps.shards {
            match s {
                ShardStep::Send(k, to) => self.db.send_shard_at(&k, to, at),
                ShardStep::Pass(k, to) => self.db.pass_shard_at(&k, to, at),
            }
            .unwrap();
            self.index += 1;
        }
        let Some(change) = steps.place else { return 0 };
        self.db
            .change_placement_at(&change, Some(self.index))
            .unwrap();
        1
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
    ///
    /// In several regions, each has as many as the group can lose and it has
    /// nodes, those of the home first; the rest is where they go before others.
    fn check(&self) {
        let t = self.db.placement();
        let stay: Vec<&Node> = self.nodes.values().filter(|n| !n.removed).collect();
        let want = (t.factor as usize).min(stay.len());
        let mut in_region: BTreeMap<&str, usize> = BTreeMap::new();
        for n in &stay {
            *in_region.entry(&n.region).or_default() += 1;
        }
        if in_region.len() > 1 {
            assert!(!in_region.contains_key(""));
            let most = ((t.factor as usize - 1) / 2).max(1);
            let free: usize = in_region.values().map(|n| *n.min(&most)).sum();
            for (group, x) in &t.groups {
                assert_eq!(x.replicas.len(), want, "group {group}: {x:?}");
                let mut has: BTreeMap<&str, usize> = BTreeMap::new();
                for r in &x.replicas {
                    *has.entry(&self.nodes[&slot_of(r.id)].region).or_default() += 1;
                }
                let over: usize = has.values().map(|n| n.saturating_sub(most)).sum();
                assert_eq!(over, want.saturating_sub(free), "group {group}: {has:?}");
                let (mut left, mut over) = (want, over);
                for region in t.home_of(*group) {
                    let n = in_region.get(&**region).copied().unwrap_or(0);
                    let more = n.saturating_sub(most).min(over);
                    let due = (n.min(most) + more).min(left);
                    (left, over) = (left - due, over - more);
                    let has = has.get(&**region).copied().unwrap_or(0);
                    assert_eq!(has, due, "group {group}, region {region}: {x:?}");
                }
            }
            return;
        }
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
        ..PlacementChange::default()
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
    let r = |id: u64| PlacedReplica { id, node: id };
    let new = 4 | 40 << SLOT_BITS;
    let mut x = Placed {
        version: 40,
        done: 3,
        replicas: vec![r(1), r(2), r(new)],
        leaving: vec![r(3)],
    };
    assert_eq!(x.holding(), [r(1), r(2), r(3)]);
    x.done = 0;
    assert_eq!(x.holding(), x.replicas, "it begins");
    (x.done, x.leaving) = (40, vec![]);
    assert_eq!(x.holding(), x.replicas);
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
        ..PlacementChange::default()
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
        // Some are in regions, which the nodes say when they join.
        let regions = ["a", "b", "c", "d"];
        let many = [0, 0, 2, 3, 4][below(5) as usize];
        let region = |i: u64| regions[(i * 7 % 11 % many) as usize];
        for slot in (1..=n).filter(|_| many > 0) {
            c.nodes.get_mut(&slot).unwrap().region = region(slot).into();
            c.index += 1;
            let located = zeta_core::db::NodeChange::Located {
                slot,
                zone: String::new(),
                region: region(slot).into(),
            };
            c.db.change_nodes_at(&located, Some(c.index)).unwrap();
        }
        for group in 0..3 {
            let mut home: Vec<String> = regions.iter().map(|r| r.to_string()).collect();
            home.rotate_left(below(4) as usize);
            home.truncate(2);
            c.index += 1;
            let change = PlacementChange {
                home: Some((group, home)),
                ..PlacementChange::default()
            };
            // Refused if there is no node, or no such group.
            let _ = c.db.change_placement_at(&change, Some(c.index));
        }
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
                        ..PlacementChange::default()
                    });
                }
                _ => {
                    let slot = c.nodes.len() as u64 + 1;
                    let mut new = node(slot | 3 << SLOT_BITS, zone(slot));
                    if many > 0 {
                        new.region = region(slot).into();
                    }
                    c.nodes.insert(slot, new);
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
        if many == 0 && zoned && c.nodes.values().filter(|n| !n.removed).count() < 6 {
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
    // A founder founds the group even if it is on its way out already, unless
    // the group is past that.
    let born = |node: u64| node | 40 << SLOT_BITS;
    let founded = Placed {
        version: 41,
        done: 0,
        replicas: vec![
            PlacedReplica {
                id: born(1),
                node: 1,
            },
            PlacedReplica {
                id: 4 | 41 << SLOT_BITS,
                node: 4,
            },
        ],
        leaving: vec![PlacedReplica {
            id: born(3),
            node: 3,
        }],
    };
    assert_eq!(founded.founders(), [born(1), born(3)]);
    let begins = plan(41, Some(&founded), 3, 0, 0);
    assert_eq!(begins, Some(Hold::Begin(born(3))));
    assert_eq!(plan(41, Some(&founded), 3, 0, born(3)), None);
    let done = Placed {
        done: 40,
        ..founded.clone()
    };
    assert_eq!(plan(41, Some(&done), 3, 0, 0), None);
    let late = plan(41, Some(&done), 1, 0, 0);
    assert_eq!(late, Some(Hold::Assign(born(1))));
}

/// An operator changes how many groups are in use, and sends shards from
/// group to group, while nodes come, go and stay down for a while. In the end
/// as many groups as wanted exist and hold all shards, none is on its way, and
/// the replicas are as even as ever.
// spec: R-PART-5, R-PART-7, R-PART-8
#[test]
fn shards_get_to_where_they_are_to_be() {
    let mut carried = 0;
    for seed in 0..60 {
        let mut rng = SimRng::new(seed);
        let nodes = 3 + rng.below(4);
        let zones = vec![""; nodes];
        let mut c = Cluster::new(1 + rng.below(3) as u32, &zones, 3);
        let names: Vec<String> = (0..8).map(|i| format!("k{i}")).collect();
        for n in &names {
            c.index += 1;
            let at = Some(c.index);
            c.db.define_keyspace_at(n, &[], false, "", 1, at).unwrap();
        }
        for _ in 0..rng.range(1, 6) {
            for _ in 0..rng.below(30) {
                carried += c.step(&mut rng);
            }
            match rng.below(4) {
                0 | 1 => {
                    c.index += 1;
                    let in_use = Some(1 + rng.below(7) as u32);
                    let change = PlacementChange {
                        in_use,
                        ..PlacementChange::default()
                    };
                    let at = Some(c.index);
                    c.db.change_placement_at(&change, at).unwrap();
                }
                2 => {
                    let (k, g) = (&names[rng.below(8)], 1 + rng.below(6) as u32);
                    c.index += 1;
                    let sent = c.db.send_shard_at(k, g, Some(c.index));
                    assert_eq!(sent.is_ok(), g <= c.db.placement().in_use);
                }
                _ => {
                    let slot = 1 + rng.below(nodes) as u64;
                    let n = c.nodes.get_mut(&slot).unwrap();
                    n.live = !n.live;
                }
            }
        }
        for n in c.nodes.values_mut() {
            n.live = true;
        }
        let mut quiet = 0;
        for i in 0.. {
            let before = (c.db.placement().version, c.db.directory().version);
            carried += c.step(&mut rng);
            let same = before == (c.db.placement().version, c.db.directory().version);
            quiet = if same { quiet + 1 } else { 0 };
            if quiet > 20 {
                break;
            }
            assert!(i < 5_000, "seed {seed}: {:?}", c.db.placement());
        }
        let (table, dir) = (c.db.placement(), c.db.directory());
        for d in dir.keyspaces.by_name.values() {
            assert!((d.goal, d.moving) == (None, None), "seed {seed}: {d:?}");
            assert!((1..=table.in_use).contains(&d.group), "seed {seed}: {d:?}");
        }
        // Groups in use that nobody sent anything to or from since may have none,
        // but all of them exist.
        assert!(table.groups.len() >= table.in_use as usize);
        assert!(table.groups.values().all(|p| p.done == p.version));
        let used = table.groups.range(..=table.in_use);
        let mut load = BTreeMap::new();
        for r in used.flat_map(|(_, p)| &p.replicas) {
            *load.entry(r.node).or_insert(0) += 1;
        }
        let load = c.nodes.keys().map(|n| load.get(n).copied().unwrap_or(0));
        let (min, max) = (load.clone().min(), load.max());
        assert!(max.unwrap() - min.unwrap() <= 1, "seed {seed}: {table:?}");
    }
    assert!(carried > 30, "only {carried} moves of what carries shards");
}

/// A group begins with all the replicas it is to have, also while a node that
/// lost its data is being replaced, and is not among the nodes.
// spec: R-PART-5
#[test]
fn a_group_waits_for_all_its_founders() {
    let mut c = Cluster::new(1, &[""; 3], 3);
    c.settle();
    c.apply(PlacementChange {
        in_use: Some(2),
        after: c.db.placement().version,
        ..PlacementChange::default()
    });
    let away = c.nodes.remove(&3).unwrap();
    assert_eq!(c.next(), None);
    c.nodes.insert(3, away);
    c.settle();
    assert_eq!(c.db.placement().groups[&2].replicas.len(), 3);
}

/// A shard that waits on its way for a node that is down holds up no other.
// spec: R-PART-8
#[test]
fn a_shard_that_waits_holds_up_no_other() {
    // Groups 1 to 6 on nodes 1 to 3, 2 to 4 and so on.
    let mut c = Cluster::new(6, &[""; 6], 3);
    c.settle();
    let on = |c: &Cluster, g: u32| c.db.placement().settled_on(g);
    let slots = |c: &Cluster, g: u32| -> BTreeSet<u64> {
        on(c, g).unwrap().into_iter().map(slot_of).collect()
    };
    for k in ["a", "b"] {
        c.index += 1;
        c.db.define_keyspace_at(k, &[], false, "", 1, Some(c.index))
            .unwrap();
    }
    let group = |c: &Cluster, k: &str| c.db.directory().keyspaces.get(k).unwrap().group;
    let send = |c: &mut Cluster, k: &str, to: u32| {
        c.index += 1;
        c.db.send_shard_at(k, to, Some(c.index)).unwrap();
    };
    let (own, from) = (group(&c, "a"), group(&c, "b"));
    // A node that only the first shard's way needs.
    let (far, near, down) = (1..=6)
        .flat_map(|f| (1..=6).map(move |n| (f, n)))
        .filter(|(f, n)| ![own, from].contains(f) && ![*f, from].contains(n))
        .find_map(|(f, n)| {
            let used = &slots(&c, from) | &slots(&c, n);
            let only = slots(&c, f).difference(&used).next().copied();
            let far = slots(&c, f) != slots(&c, own);
            only.filter(|_| far).map(|d| (f, n, d))
        })
        .unwrap();
    let mut rng = SimRng::new(1);
    send(&mut c, "a", far);
    for _ in 0..10_000 {
        if group(&c, "a") > 6 {
            break;
        }
        c.step(&mut rng);
    }
    assert!(group(&c, "a") > 6, "never on its way");
    c.nodes.get_mut(&down).unwrap().live = false;
    send(&mut c, "b", near);
    for _ in 0..10_000 {
        c.step(&mut rng);
    }
    assert_eq!(group(&c, "b"), near);
    assert_ne!(group(&c, "a"), far);
    c.nodes.get_mut(&down).unwrap().live = true;
    for _ in 0..10_000 {
        c.step(&mut rng);
    }
    assert_eq!(group(&c, "a"), far);
}

/// Each group's replicas are named in the order of its home, and in every region
/// the nodes are first for as many groups, so that leaders are also spread if a
/// region is lost. That moves no replica.
// spec: R-PART-9, R-PART-3
#[test]
fn replicas_are_named_in_the_order_of_the_home() {
    let mut c = Cluster::new(4, &["", "", "", "", ""], 5);
    let regions = ["a", "a", "b", "b", "c"];
    for (n, region) in c.nodes.values_mut().zip(regions) {
        n.region = region.into();
        c.index += 1;
        let located = zeta_core::db::NodeChange::Located {
            slot: n.id,
            zone: String::new(),
            region: region.into(),
        };
        c.db.change_nodes_at(&located, Some(c.index)).unwrap();
    }
    let home = |group, regions: &[&str]| PlacementChange {
        home: Some((group, regions.iter().map(|r| r.to_string()).collect())),
        ..PlacementChange::default()
    };
    c.apply(home(0, &["a", "b"]));
    assert_eq!(c.settle(), 0);
    let order = |c: &Cluster, g: u32| -> Vec<u64> {
        let on = &c.db.placement().groups[&g].replicas;
        on.iter().map(|r| slot_of(r.id)).collect()
    };
    let firsts = |c: &Cluster, groups: &[u32], place: usize| {
        let mut all: Vec<u64> = groups.iter().map(|g| order(c, *g)[place]).collect();
        all.sort_unstable();
        all
    };
    for g in 1..=4 {
        let regions = order(&c, g).into_iter().map(|s| regions[s as usize - 1]);
        assert_eq!(regions.collect::<Vec<_>>(), ["a", "a", "b", "b", "c"]);
    }
    assert_eq!(firsts(&c, &[1, 2, 3, 4], 0), [1, 1, 2, 2]);
    assert_eq!(firsts(&c, &[1, 2, 3, 4], 2), [3, 3, 4, 4]);
    // One goes elsewhere, and all stay spread.
    c.apply(home(3, &["b", "a"]));
    c.apply(home(4, &["b", "a"]));
    assert_eq!(c.settle(), 0);
    assert_eq!(firsts(&c, &[3, 4], 0), [3, 4]);
    assert_eq!(firsts(&c, &[1, 2], 0), [1, 2]);
    // Its voters lead in that order, but for the meta group, which has no entry:
    // that goes by where nodes say they are.
    let (table, known) = (c.db.placement(), c.db.nodes());
    let all = [1, 2, 3, 4, 5];
    let led = |g, voters: &[u64]| leaders(g, voters, &all, &table, &known);
    assert_eq!(led(3, &all), order(&c, 3));
    assert_eq!(led(0, &[2, 3, 4, 5]), [2, 3, 4, 5]);
    c.apply(home(0, &["b", "a"]));
    let table = c.db.placement();
    assert_eq!(leaders(0, &all, &all, &table, &known), [3, 4, 1, 2, 5]);
    // One on a removed node would hand it on, so it is the last.
    c.index += 1;
    let gone = zeta_core::db::NodeChange::Remove(vec![3]);
    c.db.change_nodes_at(&gone, Some(c.index)).unwrap();
    let (known, home) = (c.db.nodes(), order(&c, 3));
    assert_eq!(leaders(0, &all, &all, &table, &known), [4, 1, 2, 5, 3]);
    let last = *leaders(3, &all, &all, &table, &known).last().unwrap();
    assert_eq!((last, home.contains(&3)), (3, true));
}

/// With fewer groups, keyspaces go to one with the same home, though others of
/// their group go elsewhere, and wait for one that has yet to begin.
// spec: R-PART-9, R-PART-5
#[test]
fn keyspaces_keep_their_home_when_there_are_fewer_groups() {
    let mut c = Cluster::new(4, &["", "", ""], 3);
    for (slot, region) in [(1, "a"), (2, "b"), (3, "b")] {
        c.nodes.get_mut(&slot).unwrap().region = region.into();
        c.index += 1;
        let located = zeta_core::db::NodeChange::Located {
            slot,
            zone: String::new(),
            region: region.into(),
        };
        c.db.change_nodes_at(&located, Some(c.index)).unwrap();
    }
    let change = |home, in_use| PlacementChange {
        home,
        in_use,
        ..PlacementChange::default()
    };
    for g in [2, 4] {
        c.apply(change(Some((g, vec!["b".into()])), None));
    }
    c.apply(change(Some((0, vec!["a".into()])), None));
    c.settle();
    for k in ["k1", "k2", "k3", "k4"] {
        c.index += 1;
        let at = Some(c.index);
        c.db.define_keyspace_at(k, &[], false, "b", 1, at).unwrap();
    }
    let of = |c: &Cluster, k: &str| c.db.directory().keyspaces.get(k).unwrap().group;
    let four: Vec<&str> = ["k1", "k2", "k3", "k4"]
        .into_iter()
        .filter(|k| of(&c, k) == 4)
        .collect();
    assert_eq!(four.len(), 2);
    // An operator sends one of them to group 1.
    c.index += 1;
    c.db.send_shard_at(four[0], 1, Some(c.index)).unwrap();
    c.apply(change(None, Some(3)));
    let steps = plan_shards(&c.db.placement(), &c.db.directory(), &c.nodes);
    assert_eq!(steps.shards, [ShardStep::Send(four[1].into(), 2)]);
    // Group 2 were just about to begin.
    let mut table = (*c.db.placement()).clone();
    table.groups.get_mut(&2).unwrap().done = 0;
    let steps = plan_shards(&table, &c.db.directory(), &c.nodes);
    assert_eq!(steps, ShardSteps::default());
}

/// Nodes in these regions and zones, slot by slot.
fn over(groups: u32, places: &[(&str, &str)], factor: usize) -> Cluster {
    let zones: Vec<&str> = places.iter().map(|p| p.1).collect();
    let mut c = Cluster::new(groups, &zones, factor);
    for (n, (region, _)) in c.nodes.values_mut().zip(places) {
        n.region = (*region).into();
    }
    c
}

/// No region has more replicas of a group than it can lose, whatever the zones.
/// A node that has yet to say its region gets none.
// spec: R-PART-9, R-PART-7, R-HA-1
#[test]
fn replicas_spread_over_regions() {
    // Three regions of three zones each: by zone alone, all could be in one.
    let all = ["a", "b", "c"].map(|r| ["1", "2", "3"].map(|z| (r, z)));
    let mut c = over(6, all.as_flattened(), 3);
    c.settle();
    let even = c.loads(|x| x.replicas.clone());
    assert!(even.values().all(|n| *n == 2), "{even:?}");
    // One region is lost for good: two are left, of which one has more.
    for s in 1..=3 {
        let n = c.nodes.get_mut(&s).unwrap();
        (n.live, n.lost, n.removed) = (false, true, true);
    }
    c.settle();

    // Two of a group's replicas in a region are in different zones.
    let places = [
        ("a", "1"),
        ("a", "1"),
        ("a", "2"),
        ("b", "1"),
        ("b", "2"),
        ("c", "1"),
    ];
    let mut c = over(4, &places, 5);
    c.settle();
    for x in c.db.placement().groups.values() {
        let on: Vec<u64> = x.replicas.iter().map(|r| slot_of(r.id)).collect();
        assert!(
            on.contains(&3) && !(on.contains(&1) && on.contains(&2)),
            "{on:?}"
        );
    }
    let before = c.db.placement();
    c.nodes.insert(7, node(7 | 9 << SLOT_BITS, "9"));
    assert_eq!(c.settle_with_silent(), 0);
    assert_eq!(c.db.placement(), before);
    // The regions whose loss would stop a group.
    let table = c.db.placement();
    let at = sites(&table, &c.nodes);
    assert_eq!(at.fatal(5, &[1, 3, 4, 5, 6]), [""; 0]);
    assert_eq!(at.fatal(5, &[1, 3, 4, 6]), ["a"]);
    assert_eq!(at.fatal(5, &[1, 4, 6]), ["a", "b", "c"]);
}

/// A replica that is to go waits for a node that has yet to say its region, rather
/// than that the group makes do without one; and one whose node is down stays
/// where it is, even if another region is better.
// spec: R-REPL-4b, R-HA-5, R-PART-9
#[test]
fn no_replica_goes_too_early() {
    let regions = [("a", ""), ("b", ""), ("c", "")];
    let on = |c: &Cluster, slot: u64| {
        let table = c.db.placement();
        let has = |x: &&Placed| x.replicas.iter().any(|r| slot_of(r.id) == slot);
        table.groups.values().filter(has).count()
    };
    let mut c = over(4, &regions, 3);
    c.nodes.insert(4, node(4 | 9 << SLOT_BITS, ""));
    c.nodes.get_mut(&3).unwrap().removed = true;
    assert_eq!(c.settle_with_silent(), 0);
    assert_eq!((on(&c, 3), on(&c, 4)), (4, 0));
    c.nodes.get_mut(&4).unwrap().region = "d".into();
    c.settle();
    assert_eq!((on(&c, 3), on(&c, 4)), (0, 4));

    let mut c = over(4, &regions, 3);
    c.nodes.get_mut(&3).unwrap().live = false;
    c.nodes.insert(4, node(4 | 9 << SLOT_BITS, ""));
    c.nodes.get_mut(&4).unwrap().region = "d".into();
    for (slot, region) in [(1, "a"), (2, "b"), (3, "c"), (4, "d")] {
        c.index += 1;
        let located = zeta_core::db::NodeChange::Located {
            slot,
            zone: String::new(),
            region: region.into(),
        };
        c.db.change_nodes_at(&located, Some(c.index)).unwrap();
    }
    c.apply(PlacementChange {
        home: Some((0, vec!["a".into(), "d".into()])),
        ..PlacementChange::default()
    });
    c.settle_down();
    assert_eq!(on(&c, 3), 4, "it is down");
    c.nodes.get_mut(&3).unwrap().live = true;
    c.settle();
    assert_eq!(on(&c, 4), 4);
}
