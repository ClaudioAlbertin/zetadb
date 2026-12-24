use std::sync::Arc;

use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::{Db, DbOptions};

use super::*;
use MemberChange::*;

/// A cluster that carries out every change to the table at once.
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
    fn new(ranges: u32, zones: &[&str], factor: usize) -> Cluster {
        let nodes: BTreeMap<u64, Node> = (1..).zip(zones).map(|(s, z)| (s, node(s, z))).collect();
        let mut c = Cluster {
            db: Db::open(Arc::new(SimVfs::new()), "s", DbOptions::default()).unwrap(),
            index: 5,
            nodes,
        };
        let slots = c.nodes.keys().copied().collect();
        c.apply(first_placement(1..=ranges, &slots, factor));
        c
    }

    fn apply(&mut self, change: PlacementChange) {
        self.index += 1;
        let before = self.db.placement();
        self.db
            .change_placement_at(&change, Some(self.index))
            .unwrap();
        // At most one replica comes with a change, and one goes.
        for (range, x) in &self.db.placement().ranges {
            if let Some(was) = before.ranges.get(range) {
                let new = x.replicas.iter().filter(|r| !was.replicas.contains(r));
                assert!(new.count() <= 1 && x.leaving.len() <= was.leaving.len() + 1);
            }
        }
    }

    fn plan(&self, carried: impl Fn(u32) -> u64) -> Option<PlacementChange> {
        plan_placement(&self.db.placement(), &self.nodes, carried)
    }

    /// Until nothing is left to do; how many replicas were placed.
    fn settle(&mut self) -> usize {
        let mut placed = 0;
        for _ in 0..10_000 {
            let Some(c) = self.plan(|_| u64::MAX) else {
                self.check();
                return placed;
            };
            let new = |(_, p): &(u32, Place)| match p {
                Place::On(on) => on.iter().filter(|r| r.id == 0).count(),
                Place::Done => 0,
            };
            placed += c.ranges.iter().map(new).sum::<usize>();
            self.apply(c);
        }
        panic!("never settles: {:?}", self.db.placement());
    }

    fn loads(&self, of: impl Fn(&Placed) -> Vec<PlacedReplica>) -> BTreeMap<u64, usize> {
        let stay = self.nodes.iter().filter(|(_, n)| !n.removed);
        let mut n: BTreeMap<u64, usize> = stay.map(|(s, _)| (*s, 0)).collect();
        for x in self.db.placement().ranges.values() {
            for r in of(x) {
                *n.get_mut(&slot_of(r.id)).expect("on a removed node") += 1;
            }
        }
        n
    }

    /// Every range has its replicas, on nodes of their own, in as many zones
    /// as can be, and every node about as many as the others.
    fn check(&self) {
        let t = self.db.placement();
        let stay: Vec<&Node> = self.nodes.values().filter(|n| !n.removed).collect();
        let want = (t.factor as usize).min(stay.len());
        let zones: BTreeSet<&str> = stay.iter().map(|n| n.zone.as_str()).collect();
        for (range, x) in &t.ranges {
            assert!(x.leaving.is_empty());
            assert_eq!(x.replicas.len(), want, "range {range}: {x:?}");
            let slots: BTreeSet<u64> = x.replicas.iter().map(|r| slot_of(r.id)).collect();
            assert_eq!(slots.len(), want);
            if !zones.contains("") {
                let in_zones: BTreeSet<&str> =
                    slots.iter().map(|s| self.nodes[s].zone.as_str()).collect();
                // Unless a zone has too few nodes to be one of them.
                assert_eq!(in_zones.len(), want.min(zones.len()), "range {range}");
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
    // Two ranges more: two nodes got two replicas more than another.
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
    assert_eq!(c.db.placement().ranges[&1].replicas.len(), 2);
    c.nodes.get_mut(&3).unwrap().removed = false;
    c.settle();

    let mut c = Cluster::new(6, &[""; 5], 3);
    let had = c.loads(|x| x.replicas.clone());
    let slots = |x: &Placed| -> Vec<u64> { x.replicas.iter().map(|r| slot_of(r.id)).collect() };
    let was = c.db.placement();
    let new = 2 | 77 << SLOT_BITS;
    c.nodes.get_mut(&2).unwrap().id = new;
    assert_eq!(c.settle(), had[&2]);
    for (range, x) in &c.db.placement().ranges {
        assert_eq!(slots(x), slots(&was.ranges[range]));
        for r in x.replicas.iter().filter(|r| slot_of(r.id) == 2) {
            assert!(r.node == new && r.id != 2);
        }
    }
}

/// A node that is down keeps its replicas and gets none; a new replica on a
/// node that was lost is placed elsewhere; and a range is left alone until it
/// has carried out its entry.
// spec: R-PART-7, R-HA-5
#[test]
fn only_a_new_replica_leaves_a_node_that_is_down() {
    let mut c = Cluster::new(6, &[""; 5], 3);
    for (_, n) in c.nodes.iter_mut().filter(|(s, _)| **s == 2) {
        (n.live, n.lost) = (false, true);
    }
    assert_eq!(c.plan(|_| u64::MAX), None);
    c.nodes.get_mut(&1).unwrap().removed = true;
    // Range 3 is on 4, 5 and 1; ranges it shares with nobody else.
    let change = c.plan(|_| u64::MAX).unwrap();
    let (range, Place::On(on)) = &change.ranges[0] else {
        panic!("{change:?}")
    };
    let range = *range;
    let to = on.iter().find(|r| r.id == 0).unwrap().node;
    assert_ne!(to, 2);
    c.apply(change);
    let version = c.db.placement().version;
    let carried = |r: u32| if r == range { version - 1 } else { u64::MAX };
    let waits = |p: Option<PlacementChange>| p.is_none_or(|p| p.ranges[0].0 != range);
    assert!(waits(c.plan(carried)));
    let n = c.nodes.get_mut(&to).unwrap();
    n.live = false;
    assert!(waits(c.plan(carried)), "down only for a moment");
    c.nodes.get_mut(&to).unwrap().lost = true;
    c.nodes.insert(6, node(6, ""));
    let change = c.plan(carried).unwrap();
    assert_eq!(change.ranges[0].0, range);
    c.apply(change);
    let x = &c.db.placement().ranges[&range];
    assert!(x.replicas.iter().all(|r| slot_of(r.id) != to));
    assert_eq!(x.leaving.len(), 2);
}

/// Whatever happens to the nodes, the table settles, and is as even as they
/// allow.
// spec: R-PART-7
#[test]
fn placement_settles_whatever_comes() {
    let mut rng = SimRng::new(11);
    let mut below = |n: u64| rng.below(n as usize) as u64;
    for _ in 0..150 {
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
            match below(4) {
                0 if left > 1 => x.removed = true,
                1 => x.removed = false,
                2 => x.id = slot | (1 + below(1 << 20)) << SLOT_BITS,
                _ => {
                    let slot = c.nodes.len() as u64 + 1;
                    c.nodes
                        .insert(slot, node(slot | 3 << SLOT_BITS, zone(slot)));
                }
            }
            // Some of the way, then something else happens.
            for _ in 0..below(6) {
                if let Some(p) = c.plan(|_| u64::MAX) {
                    c.apply(p);
                }
            }
        }
        if zoned && c.nodes.values().filter(|n| !n.removed).count() < 6 {
            continue; // A zone may have too few nodes left to check.
        }
        c.settle();
    }
}

/// The steps of a move: add, promote, hand over, remove, and nothing by an
/// older table or without a live majority.
// spec: R-PART-7, R-REPL-4
#[test]
fn a_range_moves_one_change_at_a_time() {
    let r = |id: u64| PlacedReplica { id, node: id };
    let new = 5 | 40 << SLOT_BITS;
    let placed = |on: &[u64], version| Placed {
        version,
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
    assert_eq!(
        plan(&to, 40, all, &[new], 1, &[], &[]),
        change(Promote(new))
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
