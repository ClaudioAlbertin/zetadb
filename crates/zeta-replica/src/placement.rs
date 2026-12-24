//! Where ranges are to be, and how they get there (R-PART-7). Pure
//! functions, so the server and the simulator run the same rules:
//! - the meta range's leader decides what its table of placements says next
//!   ([`plan_placement`]), one replica of one range at a time;
//! - each range's leader moves the range's members towards the table
//!   ([`plan_move`]), one change at a time, and announces what version of it
//!   the range has carried out;
//! - each node takes up and deletes its replicas by the table
//!   ([`plan_replica`]).
//!
//! A copy of the table may be old. Three things make that harmless. A range's
//! configuration records the version it follows, and no leader with an older
//! copy changes it. A replica's id is never used twice. And a node deletes a
//! replica only if its copy is newer than the entry that placed it.

use std::collections::{BTreeMap, BTreeSet};
use std::io;

use zeta_core::{Place, Placed, PlacedReplica, Placement, PlacementChange};

use crate::membership::{SLOT_BITS, caught_up, founding_members, slot_of};
use crate::{MemberChange, Replica};

/// The first table, of a cluster founded by the nodes `slots`: the replicas
/// that they created `ranges` with ([`founding_members`]), the first of
/// each preferred as its leader.
pub fn first_placement(
    ranges: impl IntoIterator<Item = u32>,
    slots: &BTreeSet<u64>,
    factor: usize,
) -> PlacementChange {
    let place = |range: u32| {
        let mut on = founding_members(range, slots, factor).voters;
        let from = range as usize % slots.len().max(1);
        let first = slots.iter().nth(from).copied().unwrap_or(0);
        on.sort_unstable_by_key(|&id| (id < first, id));
        let replica = |id| PlacedReplica { id, node: id };
        (range, Place::On(on.into_iter().map(replica).collect()))
    };
    PlacementChange {
        after: 0,
        factor: Some(factor as u32),
        ranges: ranges.into_iter().map(place).collect(),
    }
}

/// What a range's leader does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Move {
    Change(MemberChange),
    /// Hand leadership to this voter: the leader's own replica is to go.
    HandOver(u64),
}

/// The next step of a range's leader, `me`, from the members it has towards
/// those `placed` names, if any:
/// 1. a learner that is not wanted is removed;
/// 2. a wanted replica that is no member is added as a learner, one at a
///    time;
/// 3. a learner becomes a voter once it is close to the leader's last index
///    ([`caught_up`]);
/// 4. once every wanted replica votes, the other voters are removed, dead
///    ones first, while the voters left hold a live majority. The leader hands
///    over before its own turn;
/// 5. the configuration records the version it now follows, if no change
///    did.
///
/// `follows` is the version it records already: with an older table the
/// leader does nothing. `matched(id)` is how much of the log a member holds,
/// if the leader heard from it recently; `last` its last index.
#[allow(clippy::too_many_arguments)]
pub fn plan_move(
    placed: &Placed,
    follows: u64,
    voters: &[u64],
    learners: &[u64],
    me: u64,
    reachable: impl Fn(u64) -> bool,
    matched: impl Fn(u64) -> Option<u64>,
    last: u64,
) -> Option<Move> {
    if placed.version < follows {
        return None;
    }
    let wanted = |id: u64| placed.replicas.iter().any(|r| r.id == id);
    let live = |id: u64| id == me || matched(id).is_some();
    if let Some(&id) = learners.iter().find(|&&l| !wanted(l)) {
        return Some(Move::Change(MemberChange::Remove(id)));
    }
    let member = |id: u64| voters.contains(&id) || learners.contains(&id);
    let missing = placed.replicas.iter().find(|r| !member(r.id));
    if let Some(r) = missing.filter(|r| learners.is_empty() && reachable(slot_of(r.id))) {
        return Some(Move::Change(MemberChange::AddLearner(r.id)));
    }
    let ready = |id: u64| matched(id).is_some_and(|m| caught_up(m, last));
    if let Some(&id) = learners.iter().find(|&&l| ready(l)) {
        return Some(Move::Change(MemberChange::Promote(id)));
    }
    if missing.is_some() || !learners.is_empty() {
        return None;
    }
    let mut out: Vec<u64> = voters.iter().copied().filter(|&v| !wanted(v)).collect();
    out.sort_unstable_by_key(|&v| (v == me, live(v)));
    if let Some(&id) = out.first() {
        if id == me {
            // The best informed first: it takes over at once.
            let to = voters.iter().copied().filter(|&v| v != me && live(v));
            return to.max_by_key(|&v| matched(v)).map(Move::HandOver);
        }
        let left = voters.len() - 1;
        let live_left = voters.iter().filter(|&&v| v != id && live(v)).count();
        return (live_left * 2 > left).then_some(Move::Change(MemberChange::Remove(id)));
    }
    (placed.version > follows).then_some(Move::Change(MemberChange::Record))
}

/// The version of its placement that a range has carried out, 0 if none: its
/// leader's members are the ones `placed` names, and the change that says so
/// cannot be undone (`settled`, [`Replica::conf_settled`]). Nobody needs the
/// replicas then that were leaving.
pub fn carried(
    placed: &Placed,
    follows: u64,
    voters: &[u64],
    learners: &[u64],
    settled: bool,
) -> u64 {
    let wanted = placed.replicas.iter().all(|r| voters.contains(&r.id));
    let same = wanted && learners.is_empty() && voters.len() == placed.replicas.len();
    if settled && same && follows == placed.version {
        placed.version
    } else {
        0
    }
}

/// What a node does with its replica of a range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
    /// Take this one up.
    Assign(u64),
    /// Delete the one it has.
    Retire,
}

/// By the node's copy of the table, `version` and the range's entry: what the
/// node `node` does that holds replica `held` of the range, 0 for none, and
/// held none later than `last`.
pub fn plan_replica(
    version: u64,
    placed: Option<&Placed>,
    node: u64,
    held: u64,
    last: u64,
) -> Option<Hold> {
    let placed = placed?;
    if held != 0 {
        let named = placed.all().any(|r| r.id == held);
        // Not by a copy older than the replica: it could not name it yet.
        return (!named && version >= held >> SLOT_BITS).then_some(Hold::Retire);
    }
    let mine = placed.replicas.iter().find(|r| r.node == node);
    mine.filter(|r| r.id > last).map(|r| Hold::Assign(r.id))
}

/// What a node did for a range to follow the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// It took up this replica.
    Assigned(u64),
    /// It deleted this one.
    Retired(u64),
    /// As leader, it proposed this change of the range's members.
    Proposed(MemberChange),
    /// As leader, it hands over to this replica.
    HandingOver(u64),
}

/// Bring the node `node`, and `range` if it leads it, one step closer to its
/// copy of the table; `x` is its replica of the range. Call it once a tick.
/// `reachable(slot)` is whether an address of the node is known; for
/// `matched` see [`plan_move`].
pub fn follow(
    x: &mut Replica,
    range: u32,
    table: &Placement,
    node: u64,
    reachable: impl Fn(u64) -> bool,
    matched: impl Fn(&Replica, u64) -> Option<u64>,
) -> io::Result<Option<Step>> {
    let placed = table.ranges.get(&range);
    let held = x.id();
    match plan_replica(table.version, placed, node, held, x.last_id()) {
        Some(Hold::Retire) => {
            x.retire()?;
            return Ok(Some(Step::Retired(held)));
        }
        Some(Hold::Assign(id)) => return Ok(x.assign(id)?.then_some(Step::Assigned(id))),
        None => {}
    }
    let Some(placed) = placed.filter(|_| x.is_leader() && !x.transferring()) else {
        return Ok(None);
    };
    let (voters, learners) = x.conf();
    let next = plan_move(
        placed,
        x.conf_placed(),
        &voters,
        &learners,
        held,
        reachable,
        |id| matched(x, id),
        x.last_index(),
    );
    Ok(match next {
        Some(Move::Change(c)) => x
            .propose_conf_change(c, placed.version)
            .then_some(Step::Proposed(c)),
        Some(Move::HandOver(to)) => {
            x.transfer_leader(to);
            Some(Step::HandingOver(to))
        }
        None => None,
    })
}

/// A node, as the meta range's leader knows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// Its own id, that of its replica of the meta range.
    pub id: u64,
    /// The zone it reported, empty if none: then it counts as one of its own.
    pub zone: String,
    /// Removed from the cluster: its replicas go elsewhere.
    pub removed: bool,
    pub live: bool,
    /// Not heard from for so long that a replica just placed there is better
    /// placed elsewhere.
    pub lost: bool,
}

/// What [`plan_placement`] goes by.
struct Plan<'a> {
    table: &'a Placement,
    nodes: &'a BTreeMap<u64, Node>,
    /// How many replicas the table gives each node.
    load: BTreeMap<u64, usize>,
    /// Nodes that are to take a replica up, and those giving one up.
    receiving: BTreeSet<u64>,
    giving: BTreeSet<u64>,
}

/// A node's zone, or for one that reported none, itself.
type Zone<'a> = (&'a str, u64);

impl<'a> Plan<'a> {
    fn zone(&self, slot: u64) -> Zone<'_> {
        match self.nodes.get(&slot) {
            Some(n) if !n.zone.is_empty() => (&n.zone, 0),
            _ => ("", slot),
        }
    }

    fn load(&self, slot: u64) -> usize {
        self.load.get(&slot).copied().unwrap_or(0)
    }

    /// How many of `on` are in the zone.
    fn in_zone(&self, on: &[PlacedReplica], zone: Zone) -> usize {
        let same = |r: &&PlacedReplica| self.zone(slot_of(r.id)) == zone;
        on.iter().filter(same).count()
    }

    /// Whether the replica's node will not have it again: it was removed, or
    /// lost its data. (One that is only down comes back with it, R-HA-5.)
    fn gone(&self, r: &PlacedReplica) -> bool {
        let node = self.nodes.get(&slot_of(r.id));
        node.is_some_and(|n| n.removed || n.id != r.node)
    }

    /// The nodes that could have another replica of the range: not those
    /// that have one, nor while they still hold one that is leaving.
    fn others<'b>(&'b self, x: &'b Placed) -> impl Iterator<Item = (u64, &'a Node)> + use<'a, 'b> {
        let nodes = self.nodes.iter().map(|(s, n)| (*s, n));
        nodes.filter(move |(slot, n)| {
            let has = x.replicas.iter().any(|r| slot_of(r.id) == *slot);
            !n.removed && !has && !x.leaving.iter().any(|r| r.node == n.id)
        })
    }

    /// Of those, the one to take a replica now, if any can: in the zone with
    /// the fewest replicas of the range, and with the fewest of all.
    fn target(&self, x: &Placed) -> Option<(u64, &'a Node)> {
        let on = &x.replicas;
        self.others(x)
            .filter(|(s, n)| n.live && !self.receiving.contains(s))
            .min_by_key(|(s, _)| (self.in_zone(on, self.zone(*s)), self.load(*s), *s))
    }

    fn change(&self, range: u32, place: Place) -> PlacementChange {
        PlacementChange {
            after: self.table.version,
            factor: None,
            ranges: vec![(range, place)],
        }
    }

    /// The range with the replica at `at` replaced by a new one on `node`, or
    /// one more if there is none.
    fn put(&self, range: u32, at: usize, node: &Node) -> PlacementChange {
        let mut on = self.table.ranges[&range].replicas.clone();
        let new = PlacedReplica {
            id: 0,
            node: node.id,
        };
        match on.get_mut(at) {
            Some(r) => *r = new,
            None => on.push(new),
        }
        self.change(range, Place::On(on))
    }

    fn without(&self, range: u32, at: usize) -> PlacementChange {
        let mut on = self.table.ranges[&range].replicas.clone();
        on.remove(at);
        self.change(range, Place::On(on))
    }

    /// The range without its replica at `at`: a new one goes to the same node
    /// if it is there, but lost its data, however many it gets back at once,
    /// and else to another. If every node left has one, the range is on one
    /// node fewer.
    fn replace(&self, range: u32, x: &Placed, at: usize) -> Option<PlacementChange> {
        let r = &x.replicas[at];
        let slot = slot_of(r.id);
        let back = self.nodes.get(&slot);
        if let Some(n) = back.filter(|n| !n.removed && !n.lost && n.id != r.node) {
            return n.live.then(|| self.put(range, at, n));
        }
        if let Some((_, n)) = self.target(x) {
            return Some(self.put(range, at, n));
        }
        let last = self.others(x).next().is_none() && x.replicas.len() > 1;
        last.then(|| self.without(range, at))
    }

    /// The most crowded place among `on`: where the zone has the most of them
    /// and the node the most replicas.
    fn crowded(&self, on: &[PlacedReplica]) -> Option<usize> {
        let crowd = |i: &usize| {
            let slot = slot_of(on[*i].id);
            (self.in_zone(on, self.zone(slot)), self.load(slot), *i)
        };
        (0..on.len()).max_by_key(crowd)
    }
}

/// The next change to the table, if any. The first that applies of:
/// 1. a range that has carried out its entry is rid of the replicas that
///    were leaving;
/// 2. a range that has not carried out its entry yet is left alone, unless it
///    cannot: a replica on a removed node, or on one that lost its data, or a
///    new one on a node that was lost, is replaced;
/// 3. so is a replica on a removed node, or on one that lost its data, of any
///    other range;
/// 4. a range on fewer nodes than the factor, and than there are, gets one
///    more; one on more nodes than the factor gives one up;
/// 5. a replica moves to a zone that has two fewer of its range;
/// 6. a replica moves to a node that has two fewer, unless zones got less
///    even;
/// 7. the preferred leader changes to a node that is it for two ranges fewer.
///
/// The last three wait until no replica is gone (3).
///
/// Nothing is placed on a node that is down, but nothing moves away from it
/// either (R-HA-5). A node takes up one replica at a time, except for those it
/// lost with its data, and gives one up at a time for balance.
///
/// `nodes` holds, by slot, each node with exactly one replica of the meta
/// range; `carried(range)` is the version the range has carried out, as its
/// leader last announced, 0 if unknown.
pub fn plan_placement(
    table: &Placement,
    nodes: &BTreeMap<u64, Node>,
    carried: impl Fn(u32) -> u64,
) -> Option<PlacementChange> {
    let mut p = Plan {
        table,
        nodes,
        load: BTreeMap::new(),
        receiving: BTreeSet::new(),
        giving: BTreeSet::new(),
    };
    let done = |range: u32, x: &Placed| carried(range) >= x.version;
    // The change that made this version placed it.
    let new = |x: &Placed, r: &PlacedReplica| r.id >> SLOT_BITS == x.version && x.version > 0;
    let mut settled = Vec::new();
    for (&range, x) in &table.ranges {
        for r in &x.replicas {
            *p.load.entry(slot_of(r.id)).or_default() += 1;
        }
        if done(range, x) && x.leaving.is_empty() {
            settled.push((range, x));
            continue;
        }
        let taken_up = x.replicas.iter().filter(|r| new(x, r) && !p.gone(r));
        let taken_up: Vec<u64> = taken_up.map(|r| slot_of(r.id)).collect();
        p.receiving.extend(taken_up);
        p.giving.extend(x.leaving.iter().map(|r| slot_of(r.id)));
    }
    for (&range, x) in &table.ranges {
        if done(range, x) {
            if !x.leaving.is_empty() {
                return Some(p.change(range, Place::Done));
            }
            continue;
        }
        let stuck = |r: &PlacedReplica| {
            let lost = nodes.get(&slot_of(r.id)).is_some_and(|n| n.lost);
            p.gone(r) || new(x, r) && lost
        };
        let at = x.replicas.iter().position(stuck);
        if let Some(c) = at.and_then(|at| p.replace(range, x, at)) {
            return Some(c);
        }
    }
    for (range, x) in &settled {
        let at = x.replicas.iter().position(|r| p.gone(r));
        if let Some(c) = at.and_then(|at| p.replace(*range, x, at)) {
            return Some(c);
        }
    }
    for (range, x) in &settled {
        let factor = table.factor as usize;
        if x.replicas.len() < factor
            && let Some((_, n)) = p.target(x)
        {
            return Some(p.put(*range, x.replicas.len(), n));
        }
        if x.replicas.len() > factor
            && let Some(at) = p.crowded(&x.replicas)
        {
            return Some(p.without(*range, at));
        }
    }
    // Rebuilding goes before balance.
    let gone = |x: &Placed| x.replicas.iter().any(|r| p.gone(r));
    if table.ranges.values().any(gone) {
        return None;
    }
    // The best move for balance: how much more even it makes the zones, and
    // then the nodes.
    let mut best: Option<((usize, usize), u32, usize, &Node)> = None;
    for (range, x) in &settled {
        for (at, r) in x.replicas.iter().enumerate() {
            let from = slot_of(r.id);
            if p.giving.contains(&from) || p.gone(r) {
                continue;
            }
            let crowd = p.in_zone(&x.replicas, p.zone(from));
            for (to, node) in p.others(x) {
                if !node.live || p.receiving.contains(&to) {
                    continue;
                }
                let same = p.zone(to) == p.zone(from);
                let there = p.in_zone(&x.replicas, p.zone(to)) + usize::from(!same);
                let zones = crowd.saturating_sub(there);
                let nodes = p.load(from).saturating_sub(p.load(to));
                let even = crowd >= there && (zones > 0 || nodes >= 2);
                if even && best.as_ref().is_none_or(|b| (zones, nodes) > b.0) {
                    best = Some(((zones, nodes), *range, at, node));
                }
            }
        }
    }
    if let Some((_, range, at, node)) = best {
        return Some(p.put(range, at, node));
    }
    let mut leads = BTreeMap::<u64, usize>::new();
    for x in table.ranges.values() {
        if let Some(r) = x.replicas.first() {
            *leads.entry(slot_of(r.id)).or_default() += 1;
        }
    }
    let leads = |r: &PlacedReplica| leads.get(&slot_of(r.id)).copied().unwrap_or(0);
    settled.iter().find_map(|(range, x)| {
        let (first, rest) = x.replicas.split_first()?;
        let (at, to) = rest.iter().enumerate().min_by_key(|(_, r)| leads(r))?;
        (leads(first) >= leads(to) + 2).then(|| {
            let mut on = x.replicas.clone();
            on.swap(0, at + 1);
            p.change(*range, Place::On(on))
        })
    })
}

#[cfg(test)]
mod tests;
