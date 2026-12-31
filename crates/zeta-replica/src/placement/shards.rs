//! How shards get to the groups they are to be in (R-PART-8).
//!
//! A shard passes only between groups on the same nodes, where nothing is
//! copied. To get to others, it goes into a spare group on the nodes where it
//! is, that group's replicas move to the nodes where it is to be, as those of
//! any group do, and it passes on from there. So Raft copies the data, once to
//! each new node, while the shard is used. All that go the same way go together.
//! A group that is no longer to be in use needs no other to carry what it has:
//! it moves itself.
//!
//! What to do next follows from the table of placements and the directory
//! alone, so whoever leads the meta group goes on with it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use zeta_core::catalog::KeyspaceDef;
use zeta_core::{Directory, Place, PlacedReplica, Placement, PlacementChange, layout};

use crate::membership::slot_of;
use crate::order::MAX_GROUPS;
use crate::placement::Node;

/// How many shards are on their way between two groups at a time, and how
/// many get a goal at once.
pub const MAX_STEPS: usize = 64;

/// What the directory is to say of a keyspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardStep {
    /// It is to end up in this group.
    Send(String, u32),
    /// It moves to this group next, on its way there.
    Pass(String, u32),
}

/// What the meta group's leader does next about shards.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardSteps {
    pub shards: Vec<ShardStep>,
    /// Where a group goes, to carry them.
    pub place: Option<PlacementChange>,
}

struct Plan<'a> {
    table: &'a Placement,
    /// Every shard, in the order of their numbers.
    shards: Vec<&'a Arc<KeyspaceDef>>,
    nodes: &'a BTreeMap<u64, Node>,
}

/// The next steps, if any, by the table of placements and the directory. A
/// shard whose group is not to be in use gets a goal first: all of a group get
/// the same, as some may be used together. `nodes` is as for
/// [`crate::placement::plan_placement`]: nothing starts that has to wait for one
/// that is down, or for a replica that is lost.
///
/// For when [`crate::placement::plan_placement`] has nothing to do.
pub fn plan_shards(table: &Placement, dir: &Directory, nodes: &BTreeMap<u64, Node>) -> ShardSteps {
    let all = dir.keyspaces.by_name.values();
    let to_do = |d: &&Arc<KeyspaceDef>| d.goal.is_some() || d.group > table.in_use;
    let mut shards: Vec<_> = all.filter(to_do).collect();
    if table.version == 0 || shards.is_empty() {
        return ShardSteps::default();
    }
    shards.sort_unstable_by_key(|d| d.id);
    let p = Plan {
        table,
        shards,
        nodes,
    };
    let goals = p.goals(dir);
    if !goals.is_empty() {
        return ShardSteps {
            shards: goals,
            place: None,
        };
    }
    let mut out = ShardSteps::default();
    let under_way = p.shards.iter().filter(|d| d.moving.is_some()).count();
    let mut room = MAX_STEPS.saturating_sub(under_way);
    for d in p.waiting() {
        if room > 0 && p.together(d.group, d.home()) {
            out.shards.push(ShardStep::Pass(d.name.clone(), d.home()));
            room -= 1;
        }
    }
    p.carry(room, &mut out);
    out
}

impl Plan<'_> {
    /// Those that are to go on and are not on their way.
    fn waiting(&self) -> impl Iterator<Item = &Arc<KeyspaceDef>> {
        let all = self.shards.iter().copied();
        all.filter(|d| d.goal.is_some() && d.moving.is_none())
    }

    /// Goals for the shards that are to end up in a group that is not in use.
    fn goals(&self, dir: &Directory) -> Vec<ShardStep> {
        let stray = |d: &&&Arc<KeyspaceDef>| d.home() > self.table.in_use;
        let Some(from) = self.shards.iter().find(stray).map(|d| d.home()) else {
            return Vec::new();
        };
        // One with the same home, which there was when these were to go
        // (R-PART-9), unless an operator changed one since.
        let home = self.table.home_of(from);
        let same = |g: &u32| self.table.home_of(*g) == home;
        let any = !(1..=self.table.in_use).any(|g| same(&g));
        let fits = |g: &u32| *g <= self.table.in_use && (any || same(g));
        // Where others of the group go already.
        let others = self.shards.iter().filter(|d| d.group == from);
        let to = others.map(|d| d.home()).find(fits);
        let all = (1..=self.table.in_use).filter(|g| self.table.takes(*g));
        // If it has yet to begin, they wait.
        let Some(to) = to.or_else(|| dir.emptiest(all.filter(fits))) else {
            return Vec::new();
        };
        let all = self.shards.iter().filter(|d| d.home() == from);
        let send = all.map(|d| ShardStep::Send(d.name.clone(), to));
        send.take(MAX_STEPS).collect()
    }

    /// The nodes that the group is on, if it is not on its way and all are up.
    fn on(&self, group: u32) -> Option<BTreeSet<u64>> {
        let on = self.table.settled_on(group)?;
        let up = |id: &u64| {
            let node = self.nodes.get(&slot_of(*id));
            node.is_some_and(|n| n.id == *id && n.live && !n.removed)
        };
        on.iter().all(up).then_some(on)
    }

    fn together(&self, a: u32, b: u32) -> bool {
        let on = self.on(a);
        on.is_some() && on == self.on(b)
    }

    /// Whether the group stays as it is until a node of its is back.
    fn waits(&self, group: u32) -> bool {
        self.table.settled_on(group).is_some() && self.on(group).is_none()
    }

    /// Go on with what a group carries to other nodes, or let one begin. What
    /// waits for a node that is down does not hold up the others.
    fn carry(&self, room: usize, out: &mut ShardSteps) {
        let spare = |g: u32| g > self.table.in_use;
        // A group is about to have more, or less, or there is no room for that.
        if room == 0 || self.shards.iter().any(|d| d.moving.is_some_and(spare)) {
            return;
        }
        let goes = |d: &&&Arc<KeyspaceDef>| !self.waits(d.group) && !self.waits(d.home());
        let loaded = self.shards.iter().filter(|d| spare(d.group)).filter(goes);
        let loaded = loaded.min_by_key(|d| (d.group, d.id));
        let first = |d: &&Arc<KeyspaceDef>| {
            let on = self.on(d.group);
            on.is_some() && self.on(d.home()).is_some_and(|to| Some(to) != on)
        };
        let Some(d) = loaded.copied().or_else(|| self.waiting().find(first)) else {
            return;
        };
        let (from, to) = (d.group, d.home());
        if d.moving.is_some() || self.on(from).is_none() || self.together(from, to) {
            return;
        }
        let by = if spare(from) {
            from
        } else {
            let all = self.table.groups.range(self.table.in_use + 1..);
            let empty = |g: &u32| !self.shards.iter().any(|d| d.group == *g);
            let all = all.map(|(g, _)| *g).filter(|g| !self.waits(*g));
            let all: Vec<u32> = all.filter(empty).collect();
            let near = all.iter().find(|g| self.together(**g, from));
            match near.or(all.first()) {
                Some(g) => *g,
                None => {
                    out.place = self.like(from, None);
                    return;
                }
            }
        };
        if !self.together(by, from) {
            out.place = self.like(from, Some(by));
            return;
        }
        let along = self
            .waiting()
            .filter(|d| d.home() == to && d.group != by && self.together(d.group, by));
        let along = along.map(|d| ShardStep::Pass(d.name.clone(), by));
        let before = out.shards.len();
        out.shards.extend(along.take(room));
        let leaves = |d: &&Arc<KeyspaceDef>| d.group == by && d.moving.is_some();
        if out.shards.len() == before && !self.shards.iter().any(leaves) {
            out.place = self.like(to, Some(by));
        }
    }

    /// Group `by`, or a new one, goes to the nodes that `group` is on.
    fn like(&self, group: u32, by: Option<u32>) -> Option<PlacementChange> {
        self.on(group)?;
        if let Some(by) = by {
            self.table.settled_on(by)?;
        }
        let held = by.and_then(|g| self.table.groups.get(&g));
        let held = held.map_or(&[][..], |p| &p.replicas);
        let same = |r: &PlacedReplica| {
            let h = held.iter().find(|h| h.node == r.node);
            h.copied().unwrap_or(PlacedReplica {
                id: 0,
                node: r.node,
            })
        };
        let on = self.table.groups[&group]
            .replicas
            .iter()
            .map(same)
            .collect();
        let last = self.table.groups.keys().next_back().copied();
        let new = last.unwrap_or(layout::META_GROUP).max(self.table.in_use) + 1;
        let by = by.unwrap_or(new);
        (by < MAX_GROUPS).then(|| PlacementChange {
            after: self.table.version,
            groups: vec![(by, Place::On(on))],
            ..PlacementChange::default()
        })
    }
}
