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

use crate::MemberChange;

pub const SLOT_BITS: u32 = 16;

/// The slot of replica `id`.
pub fn slot_of(id: u64) -> u64 {
    id & ((1 << SLOT_BITS) - 1)
}

/// How far behind the leader's last index a learner may be when it is
/// made a voter: it then catches up within a heartbeat or two.
pub const CATCH_UP_ENTRIES: u64 = 64;

/// The next change to a range's members, if any:
/// - a replica announced for a reachable slot, and not a member, is added
///   as a learner (never one of incarnation 0, which only founding
///   creates);
/// - a learner that is its slot's announced replica becomes a voter once
///   the leader hears from it and it is within [`CATCH_UP_ENTRIES`] of
///   the leader's last index;
/// - a voter is removed once another voter of its slot is active and it is
///   not: the one that replaced it votes already, so the number of live
///   voters never drops, and a stale announcement cannot remove a live one;
/// - a learner the leader does not hear from, and that is not its slot's
///   announced replica, is removed;
/// - a node removed from the cluster (R-REPL-4b) is never added or
///   promoted; its learners are removed, then its voters one at a time,
///   but only while the voters left would still hold a live majority
///   and never the leader itself, which hands its leadership on first
///   ([`must_hand_off`]).
///
/// `announced` holds each slot's newest replica among recent
/// announcements; `removed` the slots removed from the cluster; `leader`
/// the planning leader's id; `matched(id)` is how much of the log a
/// member holds, if the leader heard from it recently.
#[allow(clippy::too_many_arguments)]
pub fn plan_member_change(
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
    if let Some((_, &id)) = announced.iter().find(|&(&slot, id)| {
        slot_of(*id) == slot
            && *id != slot
            && !removed.contains(&slot)
            && reachable(slot)
            && !member(id)
    }) {
        return Some(MemberChange::AddLearner(id));
    }
    if let Some(&id) = learners.iter().find(|&&l| {
        announced.get(&slot_of(l)) == Some(&l)
            && matched(l).is_some_and(|m| m + CATCH_UP_ENTRIES >= last)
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
    if let Some(&id) = learners
        .iter()
        .find(|&&l| matched(l).is_none() && announced.get(&slot_of(l)) != Some(&l))
    {
        return Some(MemberChange::Remove(id));
    }
    None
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
                plan_member_change(v, l, a, &BTreeSet::new(), 1, reach, m, 100)
            };
        let none = BTreeMap::new();
        assert_eq!(plan(&[1, 2, 3], &[], &none, &alive), None);
        assert_eq!(
            plan(&[1, 2, 3], &[], &announced, &alive),
            Some(AddLearner(new3))
        );
        assert_eq!(plan(&[1, 2, 3], &[new3], &announced, &behind), None);
        assert_eq!(plan(&[1, 2, 3], &[new3], &announced, &|_| None), None);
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
            plan_member_change(v, l, &a, &removed, leader, |_| true, m, 100)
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
}
