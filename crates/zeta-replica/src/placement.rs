//! Where groups are to be, and how they get there (R-PART-7). Pure
//! functions, so the server and the simulator run the same rules:
//! - the meta group's leader decides what its table of placements says next
//!   ([`plan_placement`]), one replica of one group at a time;
//! - each group's leader moves the group's members towards the table
//!   ([`plan_move`]), one change at a time, and announces what version of it
//!   the group has carried out;
//! - each node takes up and deletes its replicas by the table
//!   ([`plan_replica`]).
//!
//! A copy of the table may be old. Three things make that harmless. A group's
//! configuration records the version it follows, and no leader with an older
//! copy changes it. A replica's id is never used twice. And a node deletes a
//! replica only if its copy is newer than the entry that placed it.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::io;

use zeta_core::db::Nodes;
use zeta_core::{Place, Placed, PlacedReplica, Placement, PlacementChange};

use crate::membership::{SLOT_BITS, caught_up, founding_members, preferred_leaders, slot_of};
use crate::sites::{Gain, Sites, Want};
use crate::{MemberChange, Replica};

/// The first table, of a cluster founded by the nodes `slots`: the replicas
/// that they created `groups` with ([`founding_members`]), the first of
/// each preferred as its leader. All of them are in use.
pub fn first_placement(
    groups: impl IntoIterator<Item = u32>,
    slots: &BTreeSet<u64>,
    factor: usize,
) -> PlacementChange {
    let place = |group: u32| {
        let mut on = founding_members(group, slots, factor).voters;
        let from = group as usize % slots.len().max(1);
        let first = slots.iter().nth(from).copied().unwrap_or(0);
        on.sort_unstable_by_key(|&id| (id < first, id));
        let replica = |id| PlacedReplica { id, node: id };
        (group, Place::On(on.into_iter().map(replica).collect()))
    };
    let groups: Vec<_> = groups.into_iter().map(place).collect();
    PlacementChange {
        after: 0,
        factor: Some(factor as u32),
        in_use: groups.iter().map(|(g, _)| *g).max(),
        groups,
        home: None,
    }
}

/// The voters of `group` in the order in which they are to lead it: as the
/// table of placements names them, any others last. The meta group, and any
/// before there is a table, has no entry: then those in the regions of its home
/// first (R-PART-9), and otherwise as [`preferred_leaders`]. Those on removed
/// nodes, which would hand it on, come after all others. `nodes` are the
/// cluster's, in the order of their slots, and `known` the table of nodes.
pub fn leaders(
    group: u32,
    voters: &[u64],
    nodes: &[u64],
    table: &Placement,
    known: &Nodes,
) -> Vec<u64> {
    let mut all = preferred_leaders(group, voters, nodes);
    match table.groups.get(&group) {
        Some(p) => {
            let at = |id: &u64| p.replicas.iter().position(|r| r.id == *id);
            all.sort_by_key(|id| at(id).unwrap_or(p.replicas.len()));
        }
        None => all.sort_by_key(|id| {
            let node = known.get(&slot_of(*id));
            table.rank(group, node.map_or("", |n| &n.region))
        }),
    }
    all.sort_by_key(|id| known.get(&slot_of(*id)).is_some_and(|n| n.removed));
    all
}

/// What a group's leader does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Move {
    Change(MemberChange),
    /// Hand leadership to this voter: the leader's own replica is to go.
    HandOver(u64),
}

/// The next step of a group's leader, `me`, from the members it has towards
/// those `placed` names, if any:
/// 1. a learner that is not wanted is removed;
/// 2. a wanted replica that is no member is added as a learner, one at a
///    time, not counting learners that are down;
/// 3. a learner becomes a voter once it is close to the leader's last index
///    ([`caught_up`]): in the place of a voter that is not wanted, a dead one
///    first, if there is one. If only the leader itself is left to replace, it
///    hands over first, or, as the only voter, votes beside the new one;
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
    let mut missing = placed.replicas.iter().filter(|r| !member(r.id)).peekable();
    let complete = missing.peek().is_none();
    if !learners.iter().any(|&l| live(l))
        && let Some(r) = missing.find(|r| reachable(slot_of(r.id)))
    {
        return Some(Move::Change(MemberChange::AddLearner(r.id)));
    }
    let ready = |id: u64| matched(id).is_some_and(|m| caught_up(m, last));
    let mut out: Vec<u64> = voters.iter().copied().filter(|&v| !wanted(v)).collect();
    out.sort_unstable_by_key(|&v| (v == me, live(v)));
    let out = out.first().copied();
    let hand_over = || {
        // The first that is to lead of those that take over at once, or else
        // the best informed.
        let ids = placed.replicas.iter().map(|r| r.id);
        let mut next = ids.filter(|&v| v != me && voters.contains(&v));
        let to = next.find(|&v| matched(v).is_some_and(|m| caught_up(m, last)));
        let others = voters.iter().copied().filter(|&v| v != me && live(v));
        to.or_else(|| others.max_by_key(|&v| (wanted(v), matched(v))))
            .map(Move::HandOver)
    };
    if let Some(&id) = learners.iter().find(|&&l| ready(l)) {
        let promote = Move::Change(MemberChange::Promote(id));
        return match out {
            None => Some(promote),
            Some(old) if old == me => hand_over().or(Some(promote)),
            Some(old) => Some(Move::Change(MemberChange::Swap(id, old))),
        };
    }
    if !complete || !learners.is_empty() {
        return None;
    }
    if let Some(id) = out {
        if id == me {
            return hand_over();
        }
        let left = voters.len() - 1;
        let live_left = voters.iter().filter(|&&v| v != id && live(v)).count();
        return (live_left * 2 > left).then_some(Move::Change(MemberChange::Remove(id)));
    }
    (placed.version > follows).then_some(Move::Change(MemberChange::Record))
}

/// The version of its placement that a group has carried out, 0 if none: its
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

/// What a node does with its replica of a group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
    /// Take this one up.
    Assign(u64),
    /// Found the group as this one.
    Begin(u64),
    /// Delete the one it has.
    Retire,
}

/// By the node's copy of the table, `version` and the group's entry: what the
/// node `node` does that holds replica `held` of the group, 0 for none, and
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
    // Also if it is to be replaced already: the others may need its vote for
    // that.
    let founders = placed.founders();
    let mut mine = placed.all().filter(|r| r.node == node);
    if last == 0
        && let Some(r) = mine.find(|r| founders.contains(&r.id))
    {
        return Some(Hold::Begin(r.id));
    }
    let mine = placed.replicas.iter().find(|r| r.node == node);
    mine.filter(|r| r.id > last).map(|r| Hold::Assign(r.id))
}

/// What a node did for a group to follow the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// It took up this replica.
    Assigned(u64),
    /// It founded the group as this one.
    Begun(u64),
    /// It deleted this one.
    Retired(u64),
    /// As leader, it proposed this change of the group's members.
    Proposed(MemberChange),
    /// As leader, it hands over to this replica.
    HandingOver(u64),
}

/// Bring the node `node`, and `group` if it leads it, one step closer to its
/// copy of the table; `x` is its replica of the group. Call it once a tick.
/// `reachable(slot)` is whether an address of the node is known; for
/// `matched` see [`plan_move`].
pub fn follow(
    x: &mut Replica,
    group: u32,
    table: &Placement,
    node: u64,
    reachable: impl Fn(u64) -> bool,
    matched: impl Fn(&Replica, u64) -> Option<u64>,
) -> io::Result<Option<Step>> {
    let placed = table.groups.get(&group);
    let held = x.id();
    match plan_replica(table.version, placed, node, held, x.last_id()) {
        Some(Hold::Retire) => {
            x.retire()?;
            return Ok(Some(Step::Retired(held)));
        }
        Some(Hold::Assign(id)) => return Ok(x.assign(id)?.then_some(Step::Assigned(id))),
        Some(Hold::Begin(id)) => {
            let with = placed.map(Placed::founders).unwrap_or_default();
            let begun = x.begin(id, &with)?;
            if begun && with.len() == 1 {
                // There is nobody to wait for.
                x.campaign();
            }
            return Ok(begun.then_some(Step::Begun(id)));
        }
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
        Some(Move::HandOver(_)) if x.rests() => None,
        Some(Move::HandOver(to)) => {
            x.transfer_leader(to);
            Some(Step::HandingOver(to))
        }
        None => None,
    })
}

/// A node, as the meta group's leader knows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// Its own id, that of its replica of the meta group.
    pub id: u64,
    /// The zone it reported, empty if none: then it counts as one of its own.
    pub zone: String,
    /// The region it reported, empty if none.
    pub region: String,
    /// Removed from the cluster: its replicas go elsewhere.
    pub removed: bool,
    pub live: bool,
    /// Not heard from for so long that a replica which may never have held
    /// its group is better placed elsewhere.
    pub lost: bool,
}

/// What [`plan_placement`] goes by.
struct Plan<'a> {
    table: &'a Placement,
    nodes: &'a BTreeMap<u64, Node>,
    sites: Sites<'a>,
    /// How many replicas of groups in use the table gives each node, and how
    /// many groups it is to lead: those that it comes first for, and those that
    /// it would lead of the ones whose first regions are lost, by the place of
    /// its region on their list (R-PART-9).
    load: BTreeMap<u64, usize>,
    leads: BTreeMap<(usize, u64), usize>,
    /// Nodes that are to take a replica up, and those giving one up.
    receiving: BTreeSet<u64>,
    giving: BTreeSet<u64>,
}

impl<'a> Plan<'a> {
    /// What the group's replicas are placed by.
    fn want(&self, group: u32) -> Want<'_> {
        Want {
            home: self.table.home_of(group),
            replicas: self.table.factor as usize,
        }
    }

    fn load(&self, slot: u64) -> usize {
        self.load.get(&slot).copied().unwrap_or(0)
    }

    /// Whether the replica is gone with its node's data. (A node that is only
    /// down comes back with it, R-HA-5.)
    fn gone(&self, r: &PlacedReplica) -> bool {
        let node = self.nodes.get(&slot_of(r.id));
        node.is_some_and(|n| n.id != r.node)
    }

    /// Whether the replica is to go elsewhere: it is gone, or its node was
    /// removed.
    fn unwanted(&self, r: &PlacedReplica) -> bool {
        let removed = |n: &Node| n.removed;
        self.gone(r) || self.nodes.get(&slot_of(r.id)).is_some_and(removed)
    }

    /// The nodes that could have another replica of the group: not those
    /// that have one, nor while they still hold one that is leaving.
    fn free<'b>(&'b self, x: &'b Placed) -> impl Iterator<Item = (u64, &'a Node)> + use<'a, 'b> {
        let nodes = self.nodes.iter().map(|(s, n)| (*s, n));
        nodes.filter(move |(slot, n)| {
            let has = x.replicas.iter().any(|r| slot_of(r.id) == *slot);
            !n.removed && !has && !x.leaving.iter().any(|r| r.node == n.id)
        })
    }

    /// Those of them that may take one now, as their place is known.
    fn others<'b>(&'b self, x: &'b Placed) -> impl Iterator<Item = (u64, &'a Node)> + use<'a, 'b> {
        self.free(x).filter(|(s, _)| self.sites.takes(*s))
    }

    /// Of those, the one to take a replica now, if any can, in the place of the
    /// one at `at`: in the best region and zone, and with the fewest replicas of
    /// all. Only a group in the middle of a move takes one that is busy taking
    /// up another, or two such groups could wait for each other.
    fn target(&self, group: u32, x: &Placed, at: usize) -> Option<(u64, &'a Node)> {
        let (on, want) = (slots_but(&x.replicas, at), self.want(group));
        self.others(x)
            .map(|(s, n)| (s, n, self.receiving.contains(&s)))
            .filter(|(_, n, busy)| n.live && (!busy || x.done != x.version))
            .min_by_key(|(s, _, busy)| (*busy, self.sites.crowd(want, &on, *s), self.load(*s), *s))
            .map(|(s, n, _)| (s, n))
    }

    /// The place of the node's region on the group's list (R-PART-9). That of
    /// one that said nothing is behind all.
    fn rank(&self, group: u32, r: &PlacedReplica) -> usize {
        let node = self.nodes.get(&slot_of(r.node));
        self.table.rank(group, node.map_or("", |n| &n.region))
    }

    /// The group's replicas as they are named: those of each region on its list
    /// together, and among them as they are.
    fn in_order(&self, group: u32, on: &[PlacedReplica]) -> Vec<PlacedReplica> {
        let mut on = on.to_vec();
        on.sort_by_key(|r| self.rank(group, r));
        on
    }

    fn change(&self, group: u32, mut place: Place) -> PlacementChange {
        if let Place::On(on) = &mut place {
            *on = self.in_order(group, on);
        }
        PlacementChange {
            after: self.table.version,
            groups: vec![(group, place)],
            ..PlacementChange::default()
        }
    }

    /// Begin `group` on the nodes with the fewest replicas, in the best regions and
    /// zones, first the one that leads the fewest groups. Only once enough are
    /// up: with fewer founders, it could be lost with one of them. A node that
    /// is just being replaced is not in `nodes`, but comes back.
    fn begin(&self, group: u32) -> Option<PlacementChange> {
        let all = self.table.groups.values().flat_map(Placed::all);
        let mut stay: BTreeSet<u64> = all.map(|r| slot_of(r.id)).collect();
        stay.extend(self.nodes.keys());
        let takes = |s: &u64| self.sites.takes(*s);
        stay.retain(|s| self.nodes.get(s).is_none_or(|n| !n.removed && takes(s)));
        let stay = stay.len();
        let mut x = Placed::default();
        for _ in 0..stay.min(self.table.factor as usize) {
            let on = slots_but(&x.replicas, usize::MAX);
            let crowd = |s| self.sites.crowd(self.want(group), &on, s);
            let at = |(s, _): &(u64, &Node)| (crowd(*s), self.load(*s), *s);
            let all = self.others(&x).filter(|(_, n)| n.live);
            let (slot, n) = all.min_by_key(at)?;
            let (id, node) = (slot, n.id);
            x.replicas.push(PlacedReplica { id, node });
        }
        let first = |r: &PlacedReplica| self.leads(self.rank(group, r), r);
        x.replicas.sort_by_key(first);
        for r in &mut x.replicas {
            r.id = 0;
        }
        (!x.replicas.is_empty()).then(|| self.change(group, Place::On(x.replicas)))
    }

    /// How many groups in use the replica's node is to lead, as one in a region
    /// at this place on their lists.
    fn leads(&self, rank: usize, r: &PlacedReplica) -> usize {
        self.leads.get(&(rank, slot_of(r.id))).copied().unwrap_or(0)
    }

    /// The group's leaders in another order, if that spreads them better: in
    /// each region, the first is one that is that for two groups more than
    /// another there.
    fn spread(&self, group: u32, x: &Placed) -> Option<PlacementChange> {
        let mut start = 0;
        for same in x
            .replicas
            .chunk_by(|a, b| self.rank(group, a) == self.rank(group, b))
        {
            let rank = self.rank(group, &same[0]);
            let all = same.iter().enumerate();
            // Invariant: no chunk is empty.
            let (at, to) = all.min_by_key(|(_, r)| self.leads(rank, r))?;
            if self.leads(rank, &same[0]) >= self.leads(rank, to) + 2 {
                let mut on = x.replicas.clone();
                on.swap(start, start + at);
                return Some(self.change(group, Place::On(on)));
            }
            start += same.len();
        }
        None
    }

    /// The group with the replica at `at` replaced by a new one on `node`, or
    /// one more if there is none.
    fn put(&self, group: u32, at: usize, node: &Node) -> PlacementChange {
        let mut on = self.table.groups[&group].replicas.clone();
        let new = PlacedReplica {
            id: 0,
            node: node.id,
        };
        match on.get_mut(at) {
            Some(r) => *r = new,
            None => on.push(new),
        }
        self.change(group, Place::On(on))
    }

    fn without(&self, group: u32, at: usize) -> PlacementChange {
        let mut on = self.table.groups[&group].replicas.clone();
        on.remove(at);
        self.change(group, Place::On(on))
    }

    /// The group without its replica at `at`. In its place comes, whichever is
    /// possible first:
    /// - a new one on the same node, if that is there but lost its data,
    ///   however many it gets back at once;
    /// - one that is leaving, which still has the group;
    /// - a new one on another node;
    /// - none, if every node left has one, and none that is leaving can come
    ///   back later. One that has yet to say its region may still take it.
    fn replace(&self, group: u32, x: &Placed, at: usize) -> Option<PlacementChange> {
        let r = &x.replicas[at];
        let slot = slot_of(r.id);
        let back = self.nodes.get(&slot);
        if let Some(n) = back.filter(|n| !n.removed && !n.lost && n.id != r.node) {
            return n.live.then(|| self.put(group, at, n));
        }
        let holds = |r: &&PlacedReplica| {
            let node = self.nodes.get(&slot_of(r.id));
            node.is_some_and(|n| n.id == r.node && n.live)
        };
        if let Some(r) = x.leaving.iter().find(holds) {
            let mut on = x.replicas.clone();
            on[at] = *r;
            return Some(self.change(group, Place::On(on)));
        }
        if let Some((_, n)) = self.target(group, x, at) {
            return Some(self.put(group, at, n));
        }
        let last = self.free(x).next().is_none()
            && x.leaving.iter().all(|r| self.unwanted(r))
            && x.replicas.len() > 1;
        last.then(|| self.without(group, at))
    }

    /// The one of `on` to give up: one on a node that is down, or else in the
    /// worst place, by region and zone, and where the node has the most replicas.
    fn spare(&self, group: u32, on: &[PlacedReplica]) -> Option<usize> {
        let crowd = |i: &usize| {
            let slot = slot_of(on[*i].id);
            let down = self.nodes.get(&slot).is_none_or(|n| !n.live);
            let crowd = self.sites.crowd(self.want(group), &slots_but(on, *i), slot);
            (down, crowd, self.load(slot), *i)
        };
        (0..on.len()).max_by_key(crowd)
    }
}

/// Where the nodes are, for the replicas of the groups in use.
pub fn sites<'a>(table: &Placement, nodes: &'a BTreeMap<u64, Node>) -> Sites<'a> {
    let used = table.groups.range(..=table.in_use);
    let holding = used.flat_map(|(_, p)| &p.replicas).map(|r| slot_of(r.id));
    // One that is missing is just being replaced.
    let holding = holding.filter(|s| nodes.get(s).is_some_and(|n| !n.removed));
    let stay = nodes.iter().filter(|(_, n)| !n.removed);
    Sites::new(
        stay.map(|(s, n)| (*s, &*n.region, &*n.zone)),
        &holding.collect(),
    )
}

/// The slots of these replicas, but for the one at `at`.
fn slots_but(on: &[PlacedReplica], at: usize) -> Vec<u64> {
    let all = on.iter().enumerate().filter(|(i, _)| *i != at);
    all.map(|(_, r)| slot_of(r.id)).collect()
}

/// The next change to the table, if any. The first that applies of:
/// 1. a group's replicas are named in the order of the regions of its home,
///    which moves none;
/// 2. the table says so once a group has carried out its entry, which is rid
///    then of the replicas that were leaving;
/// 3. a group that has not carried out its entry yet is left alone, unless it
///    cannot: a replica whose node lost its data, or a new one whose node was
///    lost, is replaced, by one that was leaving if possible;
/// 4. so is a replica on a removed node, or on one that lost its data, of any
///    other group;
/// 5. a group on fewer nodes than the factor, and than there are, gets one
///    more; one on more nodes than the factor gives one up;
/// 6. a group that is to be in use and does not exist yet begins;
/// 7. a replica moves to a better region ([`Sites`]), or in one as good to a zone
///    that has two fewer of its group;
/// 8. a replica moves to a node that has two fewer, unless regions or zones got
///    worse;
/// 9. the preferred leader changes to a node that is it for two groups fewer,
///    in the same region if the group has a home.
///
/// The last four wait until no replica is to be replaced (4). Spare groups
/// ([`Placement::in_use`]) count for none of the last three: they are where
/// [`plan_shards`] wants them.
///
/// Nothing is placed on a node that is down, but nothing moves away from it
/// either (R-HA-5). A node takes up one replica at a time, except for those it
/// lost with its data and those that a move cannot go on without, and gives one
/// up at a time for balance.
///
/// `nodes` holds, by slot, each node with exactly one replica of the meta
/// group. A removed node keeps that until no group is on it. `carried(group)`
/// is the version the group has carried out, as its leader last announced, 0 if
/// unknown. Groups that are `busy` stay where they are
/// ([`zeta_core::Directory::busy`]).
pub fn plan_placement(
    table: &Placement,
    nodes: &BTreeMap<u64, Node>,
    busy: &BTreeSet<u32>,
    carried: impl Fn(u32) -> u64,
) -> Option<PlacementChange> {
    let mut p = Plan {
        table,
        nodes,
        sites: sites(table, nodes),
        load: BTreeMap::new(),
        leads: BTreeMap::new(),
        receiving: BTreeSet::new(),
        giving: BTreeSet::new(),
    };
    let mut settled = Vec::new();
    for (&group, x) in &table.groups {
        let used = group <= table.in_use;
        for r in x.replicas.iter().filter(|_| used) {
            *p.load.entry(slot_of(r.id)).or_default() += 1;
        }
        let mut last = None;
        for r in x.replicas.iter().filter(|_| used) {
            let rank = p.rank(group, r);
            if last.replace(rank) != Some(rank) {
                *p.leads.entry((rank, slot_of(r.id))).or_default() += 1;
            }
        }
        if x.done == x.version {
            if !busy.contains(&group) {
                settled.push((group, x));
            }
            continue;
        }
        let taken_up = x.replicas.iter().filter(|r| x.is_new(r) && !p.gone(r));
        let taken_up: Vec<u64> = taken_up.map(|r| slot_of(r.id)).collect();
        p.receiving.extend(taken_up);
        p.giving.extend(x.leaving.iter().map(|r| slot_of(r.id)));
    }
    for (&group, x) in &table.groups {
        // A group that begins needs its first entry as it is, and spare ones go
        // where `plan_shards` wants them.
        let may = group <= table.in_use && x.done > 0 && !busy.contains(&group);
        if may && p.in_order(group, &x.replicas) != x.replicas {
            return Some(p.change(group, Place::On(x.replicas.clone())));
        }
    }
    for (&group, x) in &table.groups {
        if x.done == x.version {
            continue;
        }
        if carried(group) >= x.version {
            return Some(p.change(group, Place::Done));
        }
        let stuck = |r: &PlacedReplica| {
            let lost = nodes.get(&slot_of(r.id)).is_some_and(|n| n.lost);
            p.gone(r) || x.is_new(r) && lost
        };
        let at = x.replicas.iter().position(stuck);
        if let Some(c) = at.and_then(|at| p.replace(group, x, at)) {
            return Some(c);
        }
    }
    for (group, x) in &settled {
        let at = x.replicas.iter().position(|r| p.unwanted(r));
        if let Some(c) = at.and_then(|at| p.replace(*group, x, at)) {
            return Some(c);
        }
    }
    for (group, x) in &settled {
        let factor = table.factor as usize;
        if x.replicas.len() < factor
            && let Some((_, n)) = p.target(*group, x, usize::MAX)
        {
            return Some(p.put(*group, x.replicas.len(), n));
        }
        if x.replicas.len() > factor
            && let Some(at) = p.spare(*group, &x.replicas)
        {
            return Some(p.without(*group, at));
        }
    }
    // Rebuilding goes before balance.
    let unwanted = |x: &Placed| x.replicas.iter().any(|r| p.unwanted(r));
    if table.groups.values().any(unwanted) {
        return None;
    }
    let new = (1..=table.in_use).find(|g| !table.groups.contains_key(g));
    if let Some(c) = new.and_then(|g| p.begin(g)) {
        return Some(c);
    }
    settled.retain(|(group, _)| *group <= table.in_use);
    // The best move for balance: how much better the region is, and how much more
    // even it makes the zones, and then the nodes.
    let mut best: Option<((Gain, isize), u32, usize, &Node)> = None;
    for (group, x) in &settled {
        for (at, r) in x.replicas.iter().enumerate() {
            let from = slot_of(r.id);
            // One on a node that is down stays there (R-HA-5).
            let up = nodes.get(&from).is_some_and(|n| n.live);
            if !up || p.giving.contains(&from) {
                continue;
            }
            let others = slots_but(&x.replicas, at);
            for (to, node) in p.others(x) {
                if !node.live || p.receiving.contains(&to) {
                    continue;
                }
                let gain = p.sites.gain(p.want(*group), &others, from, to);
                // Invariant: a node has far fewer than 2^63 replicas.
                let nodes = p.load(from) as isize - p.load(to) as isize;
                let better = match gain.region() {
                    Ordering::Greater => true,
                    Ordering::Equal => gain.zone > 0 || gain.zone == 0 && nodes >= 2,
                    Ordering::Less => false,
                };
                if better && best.as_ref().is_none_or(|b| (gain, nodes) > b.0) {
                    best = Some(((gain, nodes), *group, at, node));
                }
            }
        }
    }
    if let Some((_, group, at, node)) = best {
        return Some(p.put(group, at, node));
    }
    settled.iter().find_map(|(group, x)| p.spread(*group, x))
}

mod shards;
pub use shards::{MAX_STEPS, ShardStep, ShardSteps, plan_shards};

#[cfg(test)]
mod tests;
