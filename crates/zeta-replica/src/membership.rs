//! Which change a range's leader makes next to its members (R-REPL-4,
//! R-REPL-4a, E-0114). A pure function, so the server and the simulator
//! run the same rules.
//!
//! A replica id holds its node's slot in the low [`SLOT_BITS`] bits: the
//! node's place among its peers, by which they reach it. Above them is the
//! replica's incarnation: 0 for the replicas a cluster is created with, a
//! random one for a replica that joins it with empty data. Joining
//! replicas announce themselves; announcements may be stale, and leaders
//! may hear different ones, so removing a member never depends on them.

use std::collections::{BTreeMap, BTreeSet};

use zeta_core::layout::META_RANGE;

use crate::MemberChange;

pub const SLOT_BITS: u32 = 16;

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

/// How many nodes vote in the meta range at most, unless the replication
/// factor is higher: each acknowledges every schema change.
pub const META_VOTERS: usize = 5;

/// A range's members.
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

    /// Which replica of a new range with these members node `id` holds: its
    /// own, 0 if it is not among them; `id` if there are none yet, as it is
    /// to join them.
    pub fn held_by(&self, id: u64) -> u64 {
        if self.all().next().is_none() || self.all().any(|m| *m == id) {
            id
        } else {
            0
        }
    }
}

/// How many nodes a range is on at most, and how many of them vote (R-HA-1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Size {
    members: usize,
    voters: usize,
}

/// The size of `range` with replication factor `factor`. The meta range is on
/// all of the cluster's `nodes` nodes, and an odd number of them vote: one
/// more would only make each majority larger (R-PART-6).
fn size(range: u32, nodes: usize, factor: usize) -> Size {
    if range != META_RANGE {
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

/// The members that `range` is founded with, in a cluster of the nodes
/// `slots`: consecutive ones, starting one further for each range, so that
/// every node gets about as many. Every founder must come to the same
/// result, so it depends on nothing else.
pub fn founding_members(range: u32, slots: &BTreeSet<u64>, factor: usize) -> Members {
    let size = size(range, slots.len(), factor);
    let from = range as usize % slots.len().max(1);
    let all = slots.iter().cycle().skip(from).take(slots.len());
    let mut all = all.copied();
    let mut voters: Vec<u64> = all.by_ref().take(size.voters).collect();
    let mut learners: Vec<u64> = all.take(size.members - size.voters).collect();
    voters.sort_unstable();
    learners.sort_unstable();
    Members { voters, learners }
}

/// The next change to a range's members, if any:
/// - a replica announced for a reachable slot, and not a member, is added
///   as a learner (never one of incarnation 0, which only founding
///   creates), if another of its slot is a member, or the range is on fewer
///   nodes than its size;
/// - a live learner becomes a voter once it is within [`CATCH_UP_ENTRIES`]
///   of the leader's last index, unless another replica is announced for its
///   slot; and only if a voter of its slot is there to replace, or fewer
///   nodes vote than its size;
/// - a voter is removed once another voter of its slot is active and it is
///   not: the one that replaced it votes already, so the number of live
///   voters never drops, and a stale announcement cannot remove a live one;
/// - a learner the leader does not hear from, and that is not its slot's
///   announced replica, is removed; but one of the meta range, whose members
///   are the cluster's nodes, or of incarnation 0, which does not announce
///   itself and could not come back, only once another replica of its slot is
///   announced or a member;
/// - a node removed from the cluster (R-REPL-4b) is never added or
///   promoted; its learners are removed, then its voters one at a time,
///   but only while the voters left would still hold a live majority
///   and never the leader itself, which hands its leadership on first
///   ([`must_hand_off`]).
///
/// `announced` holds each slot's newest replica among recent
/// announcements; `factor` is the replication factor; `removed` the slots
/// removed from the cluster; `leader` the planning leader's id;
/// `matched(id)` is how much of the log a member holds, if the leader heard
/// from it recently.
#[allow(clippy::too_many_arguments)]
pub fn plan_member_change(
    range: u32,
    factor: usize,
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
    let on = slots(&mut voters.iter().chain(learners));
    let size = size(range, on.len(), factor);
    if let Some((_, &id)) = announced.iter().find(|&(&slot, id)| {
        slot_of(*id) == slot
            && *id != slot
            && (on.contains(&slot) || on.len() < size.members)
            && !removed.contains(&slot)
            && reachable(slot)
            && !member(id)
    }) {
        return Some(MemberChange::AddLearner(id));
    }
    let voting = slots(&mut voters.iter());
    if let Some(&id) = learners.iter().find(|&&l| {
        announced.get(&slot_of(l)).is_none_or(|a| *a == l)
            && (voting.contains(&slot_of(l)) || voting.len() < size.voters)
            && matched(l).is_some_and(|m| caught_up(m, last))
    }) {
        return Some(MemberChange::Promote(id));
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
        let stays = l == slot || range == META_RANGE;
        matched(l).is_none() && announced.get(&slot) != Some(&l) && (replaced || !stays)
    }) {
        return Some(MemberChange::Remove(id));
    }
    None
}

/// The voter that is to lead `range` in a cluster of the nodes `nodes`, in
/// the order of their slots (R-PART-3): the first at or after the node at
/// place `range`, counted round. A range is founded on the nodes from there on
/// ([`founding_members`]), so each leads about as many as the others.
pub fn preferred_leader(range: u32, voters: &[u64], nodes: &[u64]) -> Option<u64> {
    let first = match nodes {
        [] => 0,
        n => n[range as usize % n.len()],
    };
    let after = |v: u64| (slot_of(v) < first, slot_of(v), v);
    voters.iter().copied().min_by_key(|&v| after(v))
}

/// Whether a leader must hand its leadership to another voter before its
/// range can finish removing the nodes in `removed`: its own node is one.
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
                plan_member_change(1, 9, v, l, a, &BTreeSet::new(), 1, reach, m, 100)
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
            plan_member_change(1, 9, v, l, &a, &removed, leader, |_| true, m, 100)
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
    fn ranges_are_founded_spread_over_the_nodes() {
        let slots = |n: u64| (1..=n).collect::<BTreeSet<u64>>();
        let m = |range, n, factor| founding_members(range, &slots(n), factor);
        assert_eq!(m(1, 5, 3), Members::voters(vec![2, 3, 4]));
        assert_eq!(m(4, 5, 3), Members::voters(vec![1, 2, 5]));
        assert_eq!(m(1, 2, 3), Members::voters(vec![1, 2]), "too few nodes");
        // Only the slots count, not that they are consecutive.
        let some = [2, 7, 9, 40].into();
        assert_eq!(
            founding_members(2, &some, 3),
            Members::voters(vec![2, 9, 40])
        );
        // The meta range is on every node, but few vote.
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
            let meta = m(META_RANGE, nodes, factor);
            assert_eq!(meta.voters, (1..=voters).collect::<Vec<_>>());
            assert_eq!(meta.learners, (voters + 1..=nodes).collect::<Vec<_>>());
        }
        for (nodes, factor, ranges) in [(3, 3, 12), (5, 3, 12), (7, 3, 12), (100, 3, 200)] {
            let mut held = BTreeMap::<u64, usize>::new();
            for r in 1..=ranges {
                for s in m(r, nodes, factor).voters {
                    *held.entry(s).or_default() += 1;
                }
            }
            let (min, max) = (held.values().min(), held.values().max());
            assert!(held.len() == nodes as usize && max.unwrap() - min.unwrap() <= factor);
        }
    }

    /// Every node is to lead as many ranges as the others, give or take one,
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
                let to = preferred_leader(r, &voters, &all).unwrap();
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
            preferred_leader(1, &[1, 3, new(2)], &[1, 2, 3]),
            Some(new(2))
        );
        assert_eq!(preferred_leader(1, &[1, 3], &[1, 2, 3]), Some(3));
        assert_eq!(preferred_leader(3, &[1, 2], &[1, 2, 3, 4]), Some(1));
        assert_eq!(preferred_leader(5, &[4, 6], &[]), Some(4));
    }

    /// A joining node becomes a member where its slot has a replica to
    /// replace, or where a range is on too few nodes.
    // spec: R-HA-1, R-REPL-4, R-PART-6
    #[test]
    fn a_range_is_on_as_many_nodes_as_the_factor() {
        let id = |slot: u64| slot | 7 << SLOT_BITS;
        let plan = |range, v: &[u64], l: &[u64], joined: &[u64], dead: &[u64]| {
            let announced = joined.iter().map(|&i| (slot_of(i), i)).collect();
            let matched = |i: u64| (!dead.contains(&i)).then_some(100);
            let none = BTreeSet::new();
            plan_member_change(range, 3, v, l, &announced, &none, 1, |_| true, matched, 100)
        };
        assert_eq!(plan(1, &[1, 2, 3], &[], &[id(4)], &[]), None);
        assert_eq!(
            plan(1, &[1, 2], &[], &[id(4)], &[]),
            Some(AddLearner(id(4)))
        );
        assert_eq!(
            plan(1, &[1, 2, 3], &[], &[id(3), id(4)], &[3]),
            Some(AddLearner(id(3)))
        );
        assert_eq!(
            plan(1, &[1, 2, 3], &[id(3)], &[id(3), id(4)], &[3]),
            Some(Promote(id(3)))
        );
        assert_eq!(
            plan(1, &[1, 2, 3, id(3)], &[], &[id(4)], &[3]),
            Some(Remove(3))
        );
        // Every node is a member of the meta range. The fourth does not
        // vote; the fifth makes both of them voters.
        let meta = |v: &[u64], l: &[u64], joined: &[u64], dead: &[u64]| plan(0, v, l, joined, dead);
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
            Some(Promote(id(3)))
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
        assert_eq!(
            plan(1, &[1, 2, 3], &[id(4)], &[], &[id(4)]),
            Some(Remove(id(4)))
        );
        // A founder's vote is needed once voters are gone.
        assert_eq!(meta(&[1, 2, 3, 4], &[6, 7], &[], &[]), Some(Promote(6)));
    }
}
