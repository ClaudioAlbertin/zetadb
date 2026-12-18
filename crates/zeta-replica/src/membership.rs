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

use std::collections::BTreeMap;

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
///   announced replica, is removed.
///
/// `announced` holds each slot's newest replica among recent
/// announcements; `matched(id)` is how much of the log a member holds, if
/// the leader heard from it recently.
pub fn plan_member_change(
    voters: &[u64],
    learners: &[u64],
    announced: &BTreeMap<u64, u64>,
    reachable: impl Fn(u64) -> bool,
    matched: impl Fn(u64) -> Option<u64>,
    last: u64,
) -> Option<MemberChange> {
    let member = |id: &u64| voters.contains(id) || learners.contains(id);
    if let Some((_, &id)) = announced
        .iter()
        .find(|&(&slot, id)| slot_of(*id) == slot && *id != slot && reachable(slot) && !member(id))
    {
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
                plan_member_change(v, l, a, reach, m, 100)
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
}
