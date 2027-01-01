//! Replicas that move between the nodes of a simulation (R-PART-7), as the
//! server moves them: each node follows its copy of the table of placements,
//! and the leader of group 0, the meta group, changes the table. Meanwhile
//! nodes are drained and brought back, some lose their disks and come back as
//! others, and an operator changes the replication factor. With regions
//! ([`region_of`]), each group has a home (R-PART-9), which the operator changes
//! instead, and every node has a replica of each group.

use std::collections::BTreeMap;
use std::sync::Arc;

use zeta_core::db::NodeChange;
use zeta_core::rng::SimRng;
use zeta_core::{Placement, PlacementChange};
use zeta_replica::membership::{SLOT_BITS, plan_member_change, slot_of};
use zeta_replica::placement::{self, Step, first_placement, plan_placement};
use zeta_replica::sites::Sites;
use zeta_replica::store::Store;
use zeta_replica::*;

/// How many replicas a group has at first.
pub const FACTOR: usize = 3;
/// How often to call [`Mover::step`].
pub const TICK_MS: u64 = 10;

/// How many replicas each group gets, in a run with regions.
pub const COPIES: u32 = 5;

/// The region of the node at `slot`, one of these nodes.
pub fn region_of(regions: &[&'static str], slot: u64) -> &'static str {
    regions[slot as usize - 1]
}

/// The nodes by slot, from 1 on: each one's own id, and what it holds unless
/// it is down.
pub type Nodes<'a> = [(u64, Option<&'a Store>)];

/// To the node at slot `to`: a group has carried out this version of its
/// placement.
#[derive(Clone, Copy, Debug)]
pub struct Carried {
    pub from: u64,
    pub to: u64,
    pub group: u32,
    pub version: u64,
}

/// What a node remembers until it crashes.
#[derive(Clone, Default)]
struct Known {
    carried: BTreeMap<u32, u64>,
    /// When it, leading the meta group, last heard from each node.
    heard: BTreeMap<u64, u64>,
}

pub struct Mover {
    /// Its own draws.
    rng: SimRng,
    zones: bool,
    /// The nodes are in these, by slot. None: they say nothing of regions.
    pub regions: &'static [&'static str],
    /// The groups that there are at first, but for group 0.
    groups: Vec<u32>,
    /// How many an operator may have in use later. None if 0.
    most: u32,
    /// The nodes as the meta group's leader knows them, if it has nothing to do
    /// about replicas.
    pub idle: Option<BTreeMap<u64, placement::Node>>,
    known: Vec<Known>,
    /// How long the factor stays and no node is drained, as one just lost its
    /// disk: a group with two replicas left must not count on that one.
    rebuilding: u64,
    /// Nodes to be emptied of their replicas.
    pub drained: Vec<bool>,
    /// What happened since the caller last took it.
    pub stats: Vec<&'static str>,
}

/// The newest table of placements of any node.
pub fn table(nodes: &Nodes) -> Arc<Placement> {
    let of = nodes.iter().filter_map(|(_, s)| *s);
    of.map(table_of)
        .max_by_key(|t| t.version)
        .unwrap_or_default()
}

/// The node's copy of the table of placements, in its replica of group 0.
pub fn table_of(store: &Store) -> Arc<Placement> {
    store.replica(0).unwrap().db().placement()
}

impl Mover {
    pub fn new(seed: u64, nodes: usize, groups: Vec<u32>, most: u32) -> Mover {
        Mover {
            rng: SimRng::new(seed ^ 0x6d6f_7665),
            zones: (seed / 2).is_multiple_of(2),
            regions: &[],
            groups,
            most,
            idle: None,
            known: vec![Known::default(); nodes],
            rebuilding: 0,
            drained: vec![false; nodes],
            stats: Vec::new(),
        }
    }

    pub fn hear(&mut self, c: Carried) {
        let known = &mut self.known[c.to as usize - 1].carried;
        let v = known.entry(c.group).or_default();
        *v = c.version.max(*v);
    }

    /// The node at `slot` crashed. Whether it is away for longer than it takes
    /// to be lost.
    pub fn crashed(&mut self, slot: u64) -> bool {
        self.known[slot as usize - 1] = Known::default();
        self.rng.chance(1, 8)
    }

    /// The id under which the node at `slot` comes back if it now loses its
    /// disk. `None` if it is to keep it.
    ///
    /// It may lose it only where no group loses its majority by it: as far as
    /// any node knows, each group has three voters or more, and all have what
    /// they acknowledged. This node's too: were it lost before and about to be
    /// replaced, that one would count twice. Replicas may be on the move.
    pub fn loses_disk(&mut self, slot: u64, nodes: &Nodes) -> Option<u64> {
        if !self.rng.chance(1, 2) {
            return None;
        }
        let table = table(nodes);
        if table.version == 0 {
            return None;
        }
        let stores: Option<Vec<&Store>> = nodes.iter().map(|(_, s)| *s).collect();
        let stores = stores?;
        let holds = |group: u32, id: u64| {
            let x = stores[slot_of(id) as usize - 1].replica(group);
            x.is_some_and(|x| x.id() == id)
        };
        let whole = |group: u32| {
            stores.iter().all(|s| {
                let x = s.replica(group);
                let (id, voters) = x.map_or((0, Vec::new()), |x| (x.id(), x.conf().0));
                id == 0 || voters.len() >= 3 && voters.iter().all(|&id| holds(group, id))
            })
        };
        // The factor may be about to be lower, or too few nodes be left for it.
        let stay = self.drained.iter().filter(|d| !**d).count();
        let many = table.factor >= 3
            && stay >= FACTOR
            && table.groups.values().all(|p| p.replicas.len() >= 3);
        if !many || !whole(0) || !table.groups.keys().all(|r| whole(*r)) {
            return None;
        }
        if table.groups.values().any(|p| p.done != p.version) {
            self.stats.push("disks lost during a move");
        }
        self.stats.push("disks lost");
        self.rebuilding = u64::MAX;
        Some(slot | self.rng.range(1, 1 << 40) << SLOT_BITS)
    }

    /// Move everything a step on. `load`: replicas get reasons to move, too.
    /// Returns what the nodes tell each other.
    pub fn step(&mut self, now: u64, load: bool, nodes: &Nodes) -> Vec<Carried> {
        if load && self.rng.chance(1, 40) && now >= self.rebuilding {
            let i = self.rng.below(nodes.len());
            let stay = self.drained.iter().filter(|d| !**d).count();
            // Down to fewer than the factor.
            if self.drained[i] || stay >= FACTOR {
                self.drained[i] ^= true;
            }
        }
        let mut told = Vec::new();
        self.idle = None;
        for (i, (id, store)) in nodes.iter().enumerate() {
            let Some(store) = store else { continue };
            let table = table_of(store);
            for &group in [0].iter().chain(table.groups.keys()) {
                let Some(mut x) = store.replica(group) else {
                    continue;
                };
                let step =
                    placement::follow(&mut x, group, &table, *id, |_| true, |x, id| x.matched(id));
                match step.unwrap() {
                    Some(Step::Assigned(_)) => self.stats.push("replicas taken up"),
                    Some(Step::Begun(_)) => self.stats.push("groups begun"),
                    Some(Step::Retired(_)) => self.stats.push("replicas deleted"),
                    Some(Step::Proposed(MemberChange::Swap(..))) => {
                        self.stats.push("swaps proposed");
                    }
                    Some(Step::Proposed(_)) => self.stats.push("changes proposed"),
                    Some(Step::HandingOver(_)) => self.stats.push("handed over"),
                    None => {}
                }
                let Some(p) = table.groups.get(&group).filter(|_| x.is_leader()) else {
                    continue;
                };
                let (voters, learners) = x.conf();
                let follows = x.conf_placed();
                let version = placement::carried(p, follows, &voters, &learners, x.conf_settled());
                if version > 0 && now.is_multiple_of(5 * TICK_MS) {
                    told.extend((1..=nodes.len() as u64).map(|to| Carried {
                        from: i as u64 + 1,
                        to,
                        group,
                        version,
                    }));
                }
            }
            self.lead_meta(i, now, load, nodes, store, &table);
        }
        told
    }

    /// What the meta group's leader does, if node `i` is it.
    fn lead_meta(
        &mut self,
        i: usize,
        now: u64,
        load: bool,
        nodes: &Nodes,
        store: &Store,
        table: &Placement,
    ) {
        let known = &mut self.known[i];
        let mut meta = store.replica(0).unwrap();
        if !meta.is_leader() {
            known.heard.clear();
            return;
        }
        if table.version == 0 {
            // Only a founder leads before there is a table.
            assert_eq!(nodes[i].0, i as u64 + 1, "a node joined before the table");
            let all = (1..=nodes.len() as u64).collect();
            let groups = self.groups.iter().copied();
            meta.propose_placement(&first_placement(groups, &all, FACTOR));
            return;
        }
        let (voters, learners) = meta.conf();
        let me = meta.id();
        let mut all = BTreeMap::new();
        let zones = self.zones;
        let zone = |slot: u64| ["a", "b", "c"][slot as usize % 3];
        let zone = |slot| if zones { zone(slot) } else { "" };
        for &id in voters.iter().chain(&learners) {
            let live = id == me || meta.matched(id).is_some();
            let slot = slot_of(id);
            let heard = known.heard.entry(slot).or_insert(now);
            if live {
                *heard = now;
            }
            let known = meta.db().nodes();
            let region = known.get(&slot).map(|n| n.region.clone());
            let info = placement::Node {
                id,
                zone: zone(slot).to_string(),
                region: region.unwrap_or_default(),
                removed: self.drained[slot as usize - 1],
                live,
                lost: now - *heard > 700,
            };
            if all.insert(slot, info).is_some() {
                all.remove(&slot);
            }
        }
        let carried = |r: u32| known.carried.get(&r).copied().unwrap_or(0);
        if !self.regions.is_empty() && set_up(&mut meta, table, self.regions) {
            return;
        }
        // An operator changes the replication factor.
        if self.rebuilding == u64::MAX {
            self.rebuilding = now + 1_000;
        }
        if !self.regions.is_empty() && load && self.rng.chance(1, 100) {
            self.stats.push("homes changed");
            let group = self.rng.below(self.groups.len() + 1) as u32;
            let first = self.rng.below(2);
            let mut home = vec!["a".to_string(), "b".to_string()];
            home.rotate_left(first);
            meta.propose_placement(&PlacementChange {
                home: Some((group, home)),
                ..PlacementChange::default()
            });
        } else if self.regions.is_empty()
            && load
            && now >= self.rebuilding
            && self.rng.chance(1, 200)
        {
            self.stats.push("factor changed");
            meta.propose_placement(&PlacementChange {
                factor: Some(2 + self.rng.below(3) as u32),
                ..PlacementChange::default()
            });
        } else if load && self.most > 0 && self.rng.chance(1, 60) {
            self.stats.push("number of groups changed");
            meta.propose_placement(&PlacementChange {
                in_use: Some(1 + self.rng.below(self.most as usize) as u32),
                ..PlacementChange::default()
            });
        } else if let Some(c) = plan_placement(table, &all, &meta.db().directory().busy(), carried)
        {
            meta.propose_placement(&c);
        } else {
            self.idle = Some(all);
        }
        // Nodes that lost their disks join the meta group again.
        let joined: BTreeMap<u64, u64> = nodes
            .iter()
            .map(|(id, _)| (slot_of(*id), *id))
            .filter(|(slot, id)| slot != id)
            .collect();
        let known = meta.db().nodes();
        let region = |slot| known.get(&slot).map_or("", |n| n.region.as_str());
        let slots = 1..=nodes.len() as u64;
        let votes = voters.iter().map(|id| slot_of(*id)).collect();
        let sites = Sites::new(slots.map(|s| (s, region(s), zone(s))), &votes);
        let change = plan_member_change(
            table.factor as usize,
            &sites,
            table.home_of(0),
            &voters,
            &learners,
            &joined,
            &Default::default(),
            me,
            |_| true,
            |id| meta.matched(id),
            meta.last_index(),
        );
        if let Some(c) = change
            && meta.propose_conf_change(c, 0)
            && matches!(c, MemberChange::Exchange(..))
        {
            self.stats.push("votes moved");
        }
    }

    /// Who holds what, for a run that never settles.
    pub fn standing(&self, nodes: &Nodes, groups: &[u32]) -> String {
        let mut out = format!("{:?}\n", table(nodes));
        for ((id, s), drained) in nodes.iter().zip(&self.drained) {
            out += &format!("node {id} drained {drained}\n");
            let Some(s) = s else { continue };
            let version = table_of(s).version;
            for &r in groups {
                let Some(x) = s.replica(r) else { continue };
                out += &format!(
                    "  group {r}: id {} last id {} wiped {} leads {} {:?} follows {} term {} last {:?} \
                 applied {} table {}\n",
                    x.id(),
                    x.last_id(),
                    x.wiped(),
                    x.is_leader(),
                    x.conf(),
                    x.conf_placed(),
                    x.term(),
                    x.last_entry(),
                    x.db().applied_index(),
                    version,
                );
            }
        }
        out
    }

    /// Whether everything is where it is to be: every group has its replicas, as
    /// many as the factor says or there are nodes to have them, nobody has others,
    /// and the meta group has every node.
    pub fn settled(&self, nodes: &Nodes) -> bool {
        let table = table(nodes);
        let ids: Vec<u64> = nodes.iter().map(|(id, _)| *id).collect();
        let placed = |id: u64, s: &Store| {
            table.groups.iter().all(|(r, p)| {
                let Some(x) = s.replica(*r) else {
                    return false;
                };
                let mine = p.replicas.iter().find(|r| r.node == id);
                let mut want: Vec<u64> = p.replicas.iter().map(|r| r.id).collect();
                want.sort_unstable();
                x.id() == mine.map_or(0, |r| r.id)
                    && (mine.is_none() && x.wiped() || x.conf() == (want, vec![]))
                    && p.leaving.is_empty()
                    && p.replicas.iter().all(|r| ids.contains(&r.node))
            })
        };
        let stay = self.drained.iter().filter(|d| !**d).count();
        let many = stay.min(table.factor as usize);
        table.version > 0
            && table.groups.len() >= table.in_use as usize
            && table.groups.values().all(|p| p.replicas.len() == many)
            && nodes.iter().all(|(id, s)| {
                s.is_some_and(|s| {
                    let (voters, learners) = s.replica(0).unwrap().conf();
                    let mut all: Vec<u64> = voters.into_iter().chain(learners).collect();
                    all.sort_unstable_by_key(|&id| slot_of(id));
                    all == ids && placed(*id, s)
                })
            })
    }
}

/// Before anything else: every node says where it is, every node gets a
/// replica of each group, and the groups a home. Whether something was
/// missing.
fn set_up(meta: &mut Replica, table: &Placement, regions: &[&'static str]) -> bool {
    let known = meta.db().nodes();
    let mut change = PlacementChange::default();
    let new = (1..=regions.len() as u64).find(|s| !known.contains_key(s));
    if let Some(slot) = new {
        let located = NodeChange::Located {
            slot,
            zone: String::new(),
            region: region_of(regions, slot).into(),
        };
        meta.propose(Proposal::Nodes(0, located));
        return true;
    } else if table.homes.is_empty() {
        change.home = Some((0, vec!["a".into(), "b".into()]));
    } else if table.factor != COPIES {
        change.factor = Some(COPIES);
    } else {
        return false;
    }
    meta.propose_placement(&change);
    true
}
