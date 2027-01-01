//! Which nodes are best for the replicas of a group, by the regions and zones
//! they are in (R-HA-1, R-PART-9): for where its replicas go as for which of the
//! meta group's vote.

use std::collections::{BTreeMap, BTreeSet};

use zeta_core::db::Nodes;

use crate::membership::slot_of;

/// Where the nodes are, by slot.
#[derive(Clone, Debug, Default)]
pub struct Sites<'a> {
    /// Each node's region and zone, empty if it reported none.
    at: BTreeMap<u64, (&'a str, &'a str)>,
    /// Whether regions count: the nodes are in several, and all that hold
    /// something said in which.
    regions: bool,
}

/// How bad a place a node is for a replica, given where the others are: whether
/// its region has as many already as a group can lose, the place of its
/// region on the group's list, and how many are in its zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Crowd {
    full: bool,
    rank: usize,
    zone: usize,
}

/// How much better one place is than another ([`Sites::gain`]): by region first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Gain {
    full: i8,
    rank: isize,
    pub zone: isize,
}

impl Gain {
    /// By region: better, as good, or worse.
    pub fn region(&self) -> std::cmp::Ordering {
        (self.full, self.rank).cmp(&(0, 0))
    }
}

/// What the replicas of a group are placed by: its home, best region first, and
/// how many they are to be.
#[derive(Clone, Copy, Debug)]
pub struct Want<'a> {
    pub home: &'a [String],
    pub replicas: usize,
}

impl Want<'_> {
    /// How many replicas a region gets at most, so that the others are a
    /// majority without it: one of three, two of five. With fewer than three no
    /// region can be lost.
    fn most(&self) -> usize {
        (self.replicas.saturating_sub(1) / 2).max(1)
    }
}

impl<'a> Sites<'a> {
    /// Of these nodes, each with its slot, region and zone; those that were
    /// removed left out, also of `holding`, the slots that have replicas. One of
    /// these that is not among the nodes has said nothing yet.
    pub fn new(
        nodes: impl IntoIterator<Item = (u64, &'a str, &'a str)>,
        holding: &BTreeSet<u64>,
    ) -> Sites<'a> {
        let all = nodes.into_iter().map(|(slot, r, z)| (slot, (r, z)));
        let at: BTreeMap<_, _> = all.collect();
        let named = at.values().filter(|n| !n.0.is_empty());
        let several = named.map(|n| n.0).collect::<BTreeSet<_>>().len() > 1;
        let said = holding
            .iter()
            .all(|s| at.get(s).is_some_and(|n| !n.0.is_empty()));
        Sites {
            regions: several && said,
            at,
        }
    }

    /// As the table of nodes `known` has them, for a group with replicas `on`.
    pub fn of(known: &'a Nodes, on: impl IntoIterator<Item = u64>) -> Sites<'a> {
        let stay = known.iter().filter(|(_, n)| !n.removed);
        let removed = |s: &u64| known.get(s).is_some_and(|n| n.removed);
        let on = on.into_iter().map(slot_of).filter(|s| !removed(s));
        let on = on.collect();
        Sites::new(stay.map(|(s, n)| (*s, &*n.region, &*n.zone)), &on)
    }

    /// Whether regions count.
    pub fn by_region(&self) -> bool {
        self.regions
    }

    /// Whether the node may take a replica: not while the others go by region
    /// and it has yet to report its own.
    pub fn takes(&self, slot: u64) -> bool {
        !self.regions || !self.region(slot).is_empty()
    }

    fn region(&self, slot: u64) -> &'a str {
        self.at.get(&slot).map_or("", |n| n.0)
    }

    /// The node's zone, which is one of its region; for a node that reported
    /// none, itself.
    fn zone(&self, slot: u64) -> (&'a str, &'a str, u64) {
        match self.at.get(&slot) {
            Some(&(region, zone)) if !zone.is_empty() => (region, zone, 0),
            _ => ("", "", slot),
        }
    }

    /// How bad a place the node is, with the group's other replicas on `others`.
    pub fn crowd(&self, want: Want, others: &[u64], slot: u64) -> Crowd {
        let count = |same: &dyn Fn(u64) -> bool| others.iter().filter(|s| same(**s)).count();
        let (region, zone) = (self.region(slot), self.zone(slot));
        let there = count(&|s| self.region(s) == region);
        let rank = want.home.iter().position(|h| h == region);
        Crowd {
            full: self.regions && there >= want.most(),
            rank: if self.regions {
                rank.unwrap_or(want.home.len())
            } else {
                0
            },
            zone: count(&|s| self.zone(s) == zone),
        }
    }

    /// What it gains to have a replica on node `to` rather than `from`, with the
    /// others on `others`.
    pub fn gain(&self, want: Want, others: &[u64], from: u64, to: u64) -> Gain {
        let (from, to) = (self.crowd(want, others, from), self.crowd(want, others, to));
        // Invariant: these count replicas or regions, so they are small.
        let less = |a: usize, b: usize| a as isize - b as isize;
        Gain {
            full: i8::from(from.full) - i8::from(to.full),
            rank: less(from.rank, to.rank),
            zone: less(from.zone, to.zone),
        }
    }

    /// The regions whose loss would leave a group without a majority, if the
    /// replicas of its `voters` replicas that are up are on `up`. None if the
    /// nodes are not in several regions.
    pub fn fatal(&self, voters: usize, up: &[u64]) -> Vec<&'a str> {
        if !self.regions {
            return Vec::new();
        }
        // Empty for one that was removed.
        let all = up.iter().map(|s| self.region(*s)).filter(|r| !r.is_empty());
        let all: BTreeSet<&str> = all.collect();
        let left = |r: &&str| up.iter().filter(|s| self.region(**s) != *r).count();
        all.into_iter().filter(|r| left(r) * 2 <= voters).collect()
    }
}

#[cfg(test)]
mod tests {
    use zeta_core::db::NodeInfo;

    use super::*;

    /// Regions count once every node that holds something said its own, also one
    /// that the table of nodes does not list yet, but for those that were removed.
    // spec: R-PART-9, R-K8S-3
    #[test]
    fn a_node_that_said_nothing_is_not_trusted() {
        let node = |region: &str, removed| NodeInfo {
            removed,
            zone: String::new(),
            region: region.into(),
        };
        let mut known = Nodes::from([(1, node("a", false)), (2, node("b", false))]);
        assert!(Sites::of(&known, [1, 2]).by_region());
        // Node 3 is not listed.
        let sites = Sites::of(&known, [1, 2, 3]);
        assert!(!sites.by_region() && sites.takes(3));
        assert_eq!(sites.fatal(3, &[1, 2]), [""; 0]);
        assert!(!Sites::of(&known, [1, 2]).takes(3));
        // It has a zone, but no region.
        known.insert(3, node("", false));
        assert!(!Sites::of(&known, [1, 2, 3]).by_region());
        known.insert(3, node("", true));
        let sites = Sites::of(&known, [1, 2, 3]);
        assert!(sites.by_region());
        assert_eq!(sites.fatal(3, &[1, 2, 3]), ["a", "b"][..0]);
        assert_eq!(sites.fatal(3, &[1, 3]), ["a"]);
        known.insert(3, node("c", false));
        assert!(Sites::of(&known, [1, 2, 3]).by_region());
    }
}
