//! Which change the meta group's leader makes next to its members, the
//! cluster's nodes (R-REPL-4, R-REPL-4a, E-0114). A pure function, so the
//! server and the simulator run the same rules. The other groups follow the
//! table of placements instead ([`crate::placement`]).
//!
//! A replica id holds its node's slot in the low [`SLOT_BITS`] bits: the
//! node's place among its peers, by which they reach it. Above them is the
//! replica's incarnation: 0 for the replicas a cluster is created with, a
//! random one for a replica that joins it with empty data. Joining
//! replicas announce themselves; announcements may be stale, and leaders
//! may hear different ones, so removing a member never depends on them.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use zeta_core::layout::META_GROUP;

use crate::MemberChange;
use crate::sites::{Sites, Want};

pub use zeta_core::SLOT_BITS;

/// The slot of replica `id`.
pub fn slot_of(id: u64) -> u64 {
    id & ((1 << SLOT_BITS) - 1)
}

/// How far behind the leader's last index a learner may be when it is
/// made a voter: it then catches up within a heartbeat or two.
pub const CATCH_UP_ENTRIES: u64 = 64;

/// Whether a learner that holds the log up to `matched` may vote: it is close
/// to the leader's last index. One that holds nothing may not, however short
/// the log is: raft-rs takes a member just added for active before it answered.
pub fn caught_up(matched: u64, last: u64) -> bool {
    matched > 0 && matched + CATCH_UP_ENTRIES >= last
}

/// How many nodes vote in the meta group at most, unless the replication
/// factor is higher: each acknowledges every schema change.
pub const META_VOTERS: usize = 5;

/// A group's members.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Members {
    pub voters: Vec<u64>,
    pub learners: Vec<u64>,
}

impl Members {
    /// These voters and no learners.
    pub fn voters(voters: Vec<u64>) -> Members {
        Members {
            voters,
            learners: Vec::new(),
        }
    }

    fn all(&self) -> impl Iterator<Item = &u64> {
        self.voters.iter().chain(&self.learners)
    }

    /// Which replica of the new group `group` with these members node `id`
    /// holds: its own, 0 if it is not among them. Without any, it joined the
    /// cluster: then it is to be one of the meta group's, and holds no other
    /// group until the table of placements gives it one (R-PART-7).
    pub fn held_by(&self, group: u32, id: u64) -> u64 {
        let joins = group == META_GROUP && self.all().next().is_none();
        if joins || self.all().any(|m| *m == id) {
            id
        } else {
            0
        }
    }
}

/// How many nodes a group is on at most, and how many of them vote (R-HA-1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Size {
    members: usize,
    voters: usize,
}

/// The size of `group` with replication factor `factor`. The meta group is on
/// all of the cluster's `nodes` nodes, and an odd number of them vote: one
/// more would only make each majority larger (R-PART-6).
fn size(group: u32, nodes: usize, factor: usize) -> Size {
    if group != META_GROUP {
        return Size {
            members: factor,
            voters: factor,
        };
    }
    let n = nodes.min(factor.max(META_VOTERS));
    Size {
        members: usize::MAX,
        voters: if n > 2 { (n - 1) | 1 } else { n },
    }
}

/// The members that `group` is founded with, in a cluster of the nodes
/// `slots`: consecutive ones, starting one further for each group, so that
/// every node gets about as many. Every founder must come to the same
/// result, so it depends on nothing else.
pub fn founding_members(group: u32, slots: &BTreeSet<u64>, factor: usize) -> Members {
    let size = size(group, slots.len(), factor);
    let from = group as usize % slots.len().max(1);
    let all = slots.iter().cycle().skip(from).take(slots.len());
    let mut all = all.copied();
    let mut voters: Vec<u64> = all.by_ref().take(size.voters).collect();
    let mut learners: Vec<u64> = all.take(size.members - size.voters).collect();
    voters.sort_unstable();
    learners.sort_unstable();
    Members { voters, learners }
}

/// The next change to the meta group's members, if any:
/// - a replica announced for a reachable slot, and not a member, is added
///   as a learner (never one of incarnation 0, which only founding
///   creates);
/// - a live learner becomes a voter once it is within [`CATCH_UP_ENTRIES`]
///   of the leader's last index, unless another replica is announced for its
///   slot; and only if a voter of its slot is there to replace, or fewer
///   nodes vote than are to ([`META_VOTERS`]). It takes the place of one it
///   replaces that is not active, in one step. If fewer vote than are to, the
///   learner in the best region and zone is first, by the cluster's home
///   ([`Sites`]); one that has yet to say its region while the voters did waits;
/// - once as many vote as are to, a learner in a better region or zone and a
///   voter change places, both up and caught up, but never the leader;
/// - a voter is removed once another voter of its slot is active and it is
///   not: the one that replaced it votes already, so the number of live
///   voters never drops, and a stale announcement cannot remove a live one;
/// - a learner the leader does not hear from is removed once another replica
///   of its slot is announced or a member;
/// - a node removed from the cluster (R-REPL-4b) is never added or
///   promoted; its learners are removed, then its voters one at a time,
///   but only while the voters left would still hold a live majority
///   and never the leader itself, which hands its leadership on first
///   ([`must_hand_off`]).
///
/// `announced` holds each slot's newest replica among recent
/// announcements; `factor` is the replication factor; `sites` says where the
/// nodes are, for the replicas that vote, and `home` is the cluster's; `removed` the slots
/// removed from the cluster; `leader` the planning leader's id;
/// `matched(id)` is how much of the log a member holds, if the leader heard
/// from it recently.
#[allow(clippy::too_many_arguments)]
pub fn plan_member_change(
    factor: usize,
    sites: &Sites,
    home: &[String],
    voters: &[u64],
    learners: &[u64],
    announced: &BTreeMap<u64, u64>,
    removed: &BTreeSet<u64>,
    leader: u64,
    reachable: impl Fn(u64) -> bool,
    matched: impl Fn(u64) -> Option<u64>,
    last: u64,
) -> Option<MemberChange> {
    let member = |id: &u64| voters.contains(id) || learners.contains(id);
    let gone = |id: u64| removed.contains(&slot_of(id));
    if let Some(&id) = learners.iter().find(|&&l| gone(l)) {
        return Some(MemberChange::Remove(id));
    }
    let live = |id: u64| id == leader || matched(id).is_some();
    if let Some(&id) = voters.iter().find(|&&v| {
        let left = voters.len() - 1;
        let live_left = voters.iter().filter(|&&w| w != v && live(w)).count();
        gone(v) && v != leader && left > 0 && live_left * 2 > left
    }) {
        return Some(MemberChange::Remove(id));
    }
    let slots = |ids: &mut dyn Iterator<Item = &u64>| -> BTreeSet<u64> {
        ids.map(|&id| slot_of(id)).collect()
    };
    let mut on = slots(&mut voters.iter().chain(learners));
    on.retain(|s| sites.takes(*s) || removed.contains(s));
    let size = size(META_GROUP, on.len(), factor);
    if let Some((_, &id)) = announced.iter().find(|&(&slot, id)| {
        slot_of(*id) == slot
            && *id != slot
            && !removed.contains(&slot)
            && reachable(slot)
            && !member(id)
    }) {
        return Some(MemberChange::AddLearner(id));
    }
    let voting = slots(&mut voters.iter());
    let want = Want {
        home,
        replicas: size.voters,
    };
    let ready = |l: &u64| {
        announced.get(&slot_of(*l)).is_none_or(|a| a == l)
            && matched(*l).is_some_and(|m| caught_up(m, last))
    };
    let replaces = |l: &&u64| voting.contains(&slot_of(**l)) && ready(l);
    let new = |l: &&u64| {
        !voting.contains(&slot_of(**l)) && sites.takes(slot_of(**l)) && !gone(**l) && ready(l)
    };
    let others = |but: u64| -> Vec<u64> { voting.iter().copied().filter(|s| *s != but).collect() };
    let best = || {
        let new = learners.iter().filter(new);
        let new = new.filter(|_| voting.len() < size.voters);
        new.min_by_key(|l| (sites.crowd(want, &others(0), slot_of(**l)), **l))
    };
    if let Some(&id) = learners.iter().find(replaces).or_else(best) {
        let old = voters
            .iter()
            .find(|&&v| slot_of(v) == slot_of(id) && !live(v));
        return Some(old.map_or(MemberChange::Promote(id), |&v| MemberChange::Swap(id, v)));
    }
    if let Some(&id) = voters.iter().find(|&&v| {
        matched(v).is_none()
            && voters
                .iter()
                .any(|&w| w != v && slot_of(w) == slot_of(v) && matched(w).is_some())
    }) {
        return Some(MemberChange::Remove(id));
    }
    if let Some(&id) = learners.iter().find(|&&l| {
        let slot = slot_of(l);
        let other = |id: &u64| slot_of(*id) == slot && *id != l;
        let replaced = announced.contains_key(&slot) || voters.iter().chain(learners).any(other);
        matched(l).is_none() && announced.get(&slot) != Some(&l) && replaced
    }) {
        return Some(MemberChange::Remove(id));
    }
    // Everything is as it is to be but for where the voters are. While one is
    // down, the others are all needed.
    let all_live = voters.iter().all(|v| live(*v));
    if voting.len() < size.voters || voting.len() != voters.len() || !all_live {
        return None;
    }
    // More vote after the factor was lowered.
    let want = Want {
        replicas: voting.len(),
        ..want
    };
    let stays = |v: &&u64| **v == leader || gone(**v);
    let pairs = voters.iter().filter(|v| !stays(v)).flat_map(|v| {
        let new = learners.iter().filter(new);
        new.map(move |l| (*l, *v))
    });
    let gain = |&(l, v): &(u64, u64)| {
        let (from, to) = (slot_of(v), slot_of(l));
        sites.gain(want, &others(from), from, to)
    };
    let better = pairs.map(|p| (gain(&p), p)).filter(|(g, _)| {
        let region = g.region();
        region.is_gt() || region.is_eq() && g.zone > 0
    });
    let best = better.max_by_key(|(g, (l, v))| (*g, Reverse((*l, *v))));
    best.map(|(_, (l, v))| MemberChange::Exchange(l, v))
}

/// The voters of `group` in the order in which they are to lead it, in a
/// cluster of the nodes `nodes`, in the order of their slots (R-PART-3): from
/// the node at place `group` on, counted round. A group is founded on the nodes
/// from there on ([`founding_members`]), so each leads about as many as the
/// others.
pub fn preferred_leaders(group: u32, voters: &[u64], nodes: &[u64]) -> Vec<u64> {
    let first = match nodes {
        [] => 0,
        n => n[group as usize % n.len()],
    };
    let mut all = voters.to_vec();
    all.sort_unstable_by_key(|&v| (slot_of(v) < first, slot_of(v), v));
    all
}

/// Whether a leader must hand its leadership to another voter before its
/// group can finish removing the nodes in `removed`: its own node is one.
pub fn must_hand_off(leader: u64, removed: &BTreeSet<u64>) -> bool {
    removed.contains(&slot_of(leader))
}

#[cfg(test)]
mod tests {
    use super::*;
    use MemberChange::*;

    /// One change at a time towards each slot's announced replica, and no
    /// voter removed before its successor votes.
    // spec: R-REPL-4, R-REPL-4a
    #[test]
    fn members_move_towards_the_announced_replicas() {
        let new3 = 3 | 7 << SLOT_BITS;
        let reach = |s: u64| s <= 3;
        let announced: BTreeMap<u64, u64> = [(3, new3)].into();
        // Slot 3's old replica is dead: the leader hears from no one else.
        let alive = |id: u64| (id != 3).then_some(100);
        let behind = |id: u64| (id != 3).then_some(10);
        let plan =
            |v: &[u64], l: &[u64], a: &BTreeMap<u64, u64>, m: &dyn Fn(u64) -> Option<u64>| {
                plan_member_change(
                    9,
                    &Sites::default(),
                    &[],
                    v,
                    l,
                    a,
                    &BTreeSet::new(),
                    1,
                    reach,
                    m,
                    100,
                )
            };
        let none = BTreeMap::new();
        assert_eq!(plan(&[1, 2, 3], &[], &none, &alive), None);
        assert_eq!(
            plan(&[1, 2, 3], &[], &announced, &alive),
            Some(AddLearner(new3))
        );
        assert_eq!(plan(&[1, 2, 3], &[new3], &announced, &behind), None);
        assert_eq!(plan(&[1, 2, 3], &[new3], &announced, &|_| None), None);
        assert!(caught_up(1, 60) && !caught_up(0, 60) && !caught_up(1, 66));
        assert_eq!(
            plan(&[1, 2, 3], &[new3], &announced, &alive),
            Some(Swap(new3, 3))
        );
        // Both are active: one of them stays a voter until it is not.
        assert_eq!(
            plan(&[1, 2, 3], &[new3], &announced, &|_| Some(100)),
            Some(Promote(new3))
        );
        assert_eq!(
            plan(&[1, 2, 3, new3], &[], &announced, &alive),
            Some(Remove(3))
        );
        assert_eq!(plan(&[1, 2, new3], &[], &announced, &alive), None);
        // Removal does not need the announcement: another leader may never
        // have heard it.
        assert_eq!(plan(&[1, 2, 3, new3], &[], &none, &alive), Some(Remove(3)));
        // A stale announcement of the dead replica never removes the live
        // one, nor adds the dead one back.
        let stale: BTreeMap<u64, u64> = [(3, 3 | 5 << SLOT_BITS)].into();
        let old = 3 | 5 << SLOT_BITS;
        let only_new = |id: u64| (id != old).then_some(100);
        assert_eq!(
            plan(&[1, 2, old, new3], &[], &stale, &only_new),
            Some(Remove(old))
        );
        assert_eq!(
            plan(&[1, 2, new3], &[], &stale, &only_new),
            Some(AddLearner(old))
        );
        assert_eq!(plan(&[1, 2, new3], &[old], &stale, &only_new), None);
        assert_eq!(
            plan(&[1, 2, new3], &[old], &none, &only_new),
            Some(Remove(old))
        );
        // Both of a slot's voters live: neither is removed.
        assert_eq!(plan(&[1, 2, 3, new3], &[], &none, &|_| Some(100)), None);
        // An unreachable slot is not added; incarnation 0 never is.
        let four: BTreeMap<u64, u64> = [(4, 4 | 1 << SLOT_BITS)].into();
        assert_eq!(plan(&[1, 2, 3], &[], &four, &alive), None);
        let zero: BTreeMap<u64, u64> = [(3, 3)].into();
        assert_eq!(plan(&[1, 2, new3], &[], &zero, &alive), None);
    }

    /// A removed node's replicas leave one at a time, learners first, while
    /// a live majority of the voters stays; it is never added back, and the
    /// leader never removes itself.
    // spec: R-REPL-4b
    #[test]
    fn removed_nodes_leave_and_stay_out() {
        let all = |_: u64| Some(100);
        let plan = |v: &[u64], l: &[u64], gone: &[u64], leader, m: &dyn Fn(u64) -> Option<u64>| {
            let a: BTreeMap<u64, u64> = [(5, 5 | 9 << SLOT_BITS)].into();
            let removed: BTreeSet<u64> = gone.iter().copied().collect();
            plan_member_change(
                9,
                &Sites::default(),
                &[],
                v,
                l,
                &a,
                &removed,
                leader,
                |_| true,
                m,
                100,
            )
        };
        let new5 = 5 | 9 << SLOT_BITS;
        // Not removed: slot 5's announced replica would be added.
        assert_eq!(plan(&[1, 2, 3], &[], &[], 1, &all), Some(AddLearner(new5)));
        // Removed: never added, and its learner goes first.
        assert_eq!(plan(&[1, 2, 3], &[], &[5], 1, &all), None);
        assert_eq!(
            plan(&[1, 2, 3, 4], &[new5], &[4, 5], 1, &all),
            Some(Remove(new5))
        );
        assert_eq!(plan(&[1, 2, 3, 4], &[], &[4, 5], 1, &all), Some(Remove(4)));
        // Down too: removing it leaves 1, 2, 3 all live.
        let no4 = |id: u64| (id != 4).then_some(100);
        assert_eq!(plan(&[1, 2, 3, 4], &[], &[4, 5], 1, &no4), Some(Remove(4)));
        // Removing 3 would leave 1 and 2 with only 1 live: it waits.
        let only1 = |id: u64| (id == 1).then_some(100);
        assert_eq!(plan(&[1, 2, 3], &[], &[3, 5], 1, &only1), None);
        // The leader never removes itself, nor the last voter goes.
        assert_eq!(plan(&[1, 2, 3], &[], &[1, 5], 1, &all), None);
        assert!(must_hand_off(1, &[1].into()));
        assert!(!must_hand_off(2, &[1].into()));
        assert_eq!(plan(&[1, 2, 3], &[], &[1], 2, &all), Some(Remove(1)));
        assert_eq!(plan(&[2], &[], &[2, 5], 1, &all), None);
        // Down to one node.
        assert_eq!(plan(&[1, 2], &[], &[2], 1, &all), Some(Remove(2)));
    }
    /// Consecutive nodes, as many as the factor, and every node with as
    /// many replicas as the others, give or take one.
    // spec: R-HA-1, R-PART-6
    #[test]
    fn groups_are_founded_spread_over_the_nodes() {
        let slots = |n: u64| (1..=n).collect::<BTreeSet<u64>>();
        let m = |group, n, factor| founding_members(group, &slots(n), factor);
        assert_eq!(m(1, 5, 3), Members::voters(vec![2, 3, 4]));
        assert_eq!(m(4, 5, 3), Members::voters(vec![1, 2, 5]));
        assert_eq!(m(1, 2, 3), Members::voters(vec![1, 2]), "too few nodes");
        // Only the slots count, not that they are consecutive.
        let some = [2, 7, 9, 40].into();
        assert_eq!(
            founding_members(2, &some, 3),
            Members::voters(vec![2, 9, 40])
        );
        // The meta group is on every node, but few vote.
        for (nodes, factor, voters) in [
            (1, 3, 1),
            (2, 3, 2),
            (3, 3, 3),
            (4, 3, 3),
            (5, 3, 5),
            (5, 1, 5),
            (100, 3, 5),
            (100, 6, 5),
            (100, 7, 7),
        ] {
            let meta = m(META_GROUP, nodes, factor);
            assert_eq!(meta.voters, (1..=voters).collect::<Vec<_>>());
            assert_eq!(meta.learners, (voters + 1..=nodes).collect::<Vec<_>>());
        }
        for (nodes, factor, groups) in [(3, 3, 12), (5, 3, 12), (7, 3, 12), (100, 3, 200)] {
            let mut held = BTreeMap::<u64, usize>::new();
            for r in 1..=groups {
                for s in m(r, nodes, factor).voters {
                    *held.entry(s).or_default() += 1;
                }
            }
            let (min, max) = (held.values().min(), held.values().max());
            assert!(held.len() == nodes as usize && max.unwrap() - min.unwrap() <= factor);
        }
    }

    /// Every node is to lead as many groups as the others, give or take one,
    /// when there are as many nodes as replicas and when there are more.
    // spec: R-PART-3, R-PART-5
    #[test]
    fn leaders_are_spread_over_the_nodes() {
        for nodes in 1..=12u64 {
            let slots: BTreeSet<u64> = (1..=nodes).map(|n| n * 3).collect();
            let all: Vec<u64> = slots.iter().copied().collect();
            let mut leads: BTreeMap<u64, usize> = all.iter().map(|&n| (n, 0)).collect();
            for r in 1..=24 {
                let voters = founding_members(r, &slots, 3).voters;
                let to = preferred_leaders(r, &voters, &all)[0];
                assert!(voters.contains(&to));
                *leads.get_mut(&to).unwrap() += 1;
            }
            let (min, max) = (leads.values().min(), leads.values().max());
            assert!(max.unwrap() - min.unwrap() <= 1, "{nodes} nodes: {leads:?}");
        }
        // A replica that joined counts by its slot. The next node leads if
        // the one meant to has no vote, or is gone.
        let new = |s: u64| s | 7 << SLOT_BITS;
        assert_eq!(
            preferred_leaders(1, &[1, 3, new(2)], &[1, 2, 3])
                .first()
                .copied(),
            Some(new(2))
        );
        assert_eq!(preferred_leaders(1, &[1, 3], &[1, 2, 3]), [3, 1]);
        assert_eq!(preferred_leaders(3, &[1, 2], &[1, 2, 3, 4]), [1, 2]);
        assert_eq!(preferred_leaders(5, &[4, 6], &[]), [4, 6]);
    }

    /// Votes in the meta group go to the regions of the home, as many as can be
    /// lost with one, and to different zones there. A vote passes from a node that
    /// is up to another, never from the leader.
    // spec: R-PART-9, R-PART-6
    #[test]
    fn votes_go_to_the_regions_of_the_home() {
        let at = |slot: u64| match slot {
            1 | 2 => ("a", "x"),
            3 => ("a", "y"),
            4 | 5 => ("b", "x"),
            6 => ("b", "y"),
            7 | 8 => ("c", "x"),
            10 => ("a", "z"),
            _ => ("", ""),
        };
        let home = ["b".to_string(), "a".to_string()];
        let none = BTreeSet::new();
        let next = |v: &[u64], l: &[u64], leader: u64, dead: &[u64]| {
            let all = v.iter().chain(l).map(|&s| (s, at(s).0, at(s).1));
            let sites = Sites::new(all, &v.iter().copied().collect());
            let heard = |i: u64| (!dead.contains(&i)).then_some(100);
            let known = BTreeMap::new();
            plan_member_change(
                3,
                &sites,
                &home,
                v,
                l,
                &known,
                &none,
                leader,
                |_| true,
                heard,
                100,
            )
        };
        // All that vote are in one place, and end up as 2 + 2 + 1.
        let (mut v, mut l) = (vec![1, 2, 3, 7, 8], vec![4, 5, 6]);
        while let Some(change) = next(&v, &l, 1, &[]) {
            let Exchange(new, old) = change else {
                panic!("{change:?}");
            };
            assert_ne!(old, 1);
            v.retain(|id| *id != old);
            l.retain(|id| *id != new);
            v.push(new);
            l.push(old);
        }
        v.sort_unstable();
        // The leader has zone x, and one of the two in c stays.
        assert_eq!((&v[..2], v[3]), (&[1, 3][..], 6), "{v:?}");
        assert!(v[2] == 4 || v[2] == 5, "{v:?}");
        // Nothing moves to one that is down, nor away from one (R-HA-5).
        assert_eq!(next(&[1, 2, 3, 4, 7], &[6], 1, &[6]), None);
        assert_eq!(next(&[1, 2, 3, 4, 7], &[6], 1, &[3]), None);
        let swap = next(&[1, 2, 3, 4, 7], &[6], 1, &[]);
        assert!(matches!(swap, Some(Exchange(6, _))), "{swap:?}");
        // More vote than are to: 4 + 1 + 2 of seven, and then 3 + 2 + 2.
        let swap = next(&[1, 2, 3, 10, 4, 7, 8], &[6], 1, &[]);
        assert!(matches!(swap, Some(Exchange(6, _))), "{swap:?}");
        // If more are to vote, the best comes first, and not one that did not
        // say where it is.
        assert_eq!(next(&[1, 3, 4], &[2, 7, 6, 9], 1, &[]), Some(Promote(6)));
        assert_eq!(next(&[1, 3, 4], &[9], 1, &[]), None);
    }

    /// Every node joins the meta group, and up to five vote.
    // spec: R-HA-1, R-REPL-4, R-PART-6
    #[test]
    fn every_node_is_in_the_meta_group() {
        let id = |slot: u64| slot | 7 << SLOT_BITS;
        let meta = |v: &[u64], l: &[u64], joined: &[u64], dead: &[u64]| {
            let announced = joined.iter().map(|&i| (slot_of(i), i)).collect();
            let matched = |i: u64| (!dead.contains(&i)).then_some(100);
            let none = BTreeSet::new();
            plan_member_change(
                3,
                &Sites::default(),
                &[],
                v,
                l,
                &announced,
                &none,
                1,
                |_| true,
                matched,
                100,
            )
        };
        // The fourth does not
        // vote; the fifth makes both of them voters.
        assert_eq!(
            meta(&[1, 2, 3], &[], &[id(4)], &[]),
            Some(AddLearner(id(4)))
        );
        assert_eq!(meta(&[1, 2, 3], &[id(4)], &[id(4)], &[]), None);
        assert_eq!(
            meta(&[1, 2, 3], &[id(4)], &[id(4), id(5)], &[]),
            Some(AddLearner(id(5)))
        );
        let two = [id(4), id(5)];
        assert_eq!(meta(&[1, 2, 3], &two, &two, &[]), Some(Promote(id(4))));
        assert_eq!(
            meta(&[1, 2, 3, id(4)], &[id(5)], &two, &[]),
            Some(Promote(id(5)))
        );
        // One that lost its data replaces itself, voter or not.
        assert_eq!(
            meta(&[1, 2, 3], &[4, id(3)], &[id(3)], &[3]),
            Some(Swap(id(3), 3))
        );
        assert_eq!(
            meta(&[1, 2, 3], &[4], &[id(4)], &[4]),
            Some(AddLearner(id(4)))
        );
        assert_eq!(
            meta(&[1, 2, 3], &[4, id(4)], &[id(4)], &[4]),
            Some(Remove(4))
        );
        // A founder that is down stays: it does not announce itself, so it
        // could not come back.
        assert_eq!(meta(&[1, 2, 3], &[4], &[], &[4]), None);
        // So does one that joined: it is still one of the cluster's nodes.
        assert_eq!(meta(&[1, 2, 3], &[id(4)], &[], &[id(4)]), None);
        // A founder's vote is needed once voters are gone.
        assert_eq!(meta(&[1, 2, 3, 4], &[6, 7], &[], &[]), Some(Promote(6)));
    }
}
