//! Replicas that move between the nodes of a simulation (R-PART-7), as the
//! server moves them: each node follows its copy of the table of placements,
//! and the leader of range 0, the meta range, changes the table. Meanwhile
//! nodes are drained and brought back, some lose their disks and come back as
//! others, and an operator changes the replication factor.

use std::collections::BTreeMap;
use std::sync::Arc;

use zeta_core::rng::SimRng;
use zeta_core::{Placement, PlacementChange};
use zeta_replica::membership::{SLOT_BITS, plan_member_change, slot_of};
use zeta_replica::placement::{self, Step, first_placement, plan_placement};
use zeta_replica::store::Store;
use zeta_replica::*;

/// How many replicas a range has at first.
pub const FACTOR: usize = 3;
/// How often to call [`Mover::step`].
pub const TICK_MS: u64 = 10;

/// The nodes by slot, from 1 on: each one's own id, and what it holds unless
/// it is down.
pub type Nodes<'a> = [(u64, Option<&'a Store>)];

/// To the node at slot `to`: a range has carried out this version of its
/// placement.
#[derive(Clone, Copy, Debug)]
pub struct Carried {
    pub from: u64,
    pub to: u64,
    pub range: u32,
    pub version: u64,
}

/// What a node remembers until it crashes.
#[derive(Clone, Default)]
struct Known {
    carried: BTreeMap<u32, u64>,
    /// When it, leading the meta range, last heard from each node.
    heard: BTreeMap<u64, u64>,
}

pub struct Mover {
    /// Its own draws.
    rng: SimRng,
    zones: bool,
    /// The ranges that move: all but range 0.
    ranges: Vec<u32>,
    known: Vec<Known>,
    /// Nodes to be emptied of their replicas.
    drained: Vec<bool>,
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

/// The node's copy of the table of placements, in its replica of range 0.
pub fn table_of(store: &Store) -> Arc<Placement> {
    store.replica(0).unwrap().db().placement()
}

impl Mover {
    pub fn new(seed: u64, nodes: usize, ranges: Vec<u32>) -> Mover {
        Mover {
            rng: SimRng::new(seed ^ 0x6d6f_7665),
            zones: (seed / 2).is_multiple_of(2),
            ranges,
            known: vec![Known::default(); nodes],
            drained: vec![false; nodes],
            stats: Vec::new(),
        }
    }

    pub fn hear(&mut self, c: Carried) {
        let known = &mut self.known[c.to as usize - 1].carried;
        let v = known.entry(c.range).or_default();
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
    /// It may lose it only where no range loses its majority by it: as far as
    /// any node knows, each range has three voters or more, and all but this
    /// node's have what they acknowledged. Replicas may be on the move.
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
        let holds = |range: u32, id: u64| {
            let x = stores[slot_of(id) as usize - 1].replica(range).unwrap();
            x.id() == id
        };
        let whole = |range: u32| {
            stores.iter().all(|s| {
                let (id, voters) = {
                    let x = s.replica(range).unwrap();
                    (x.id(), x.conf().0)
                };
                let there = |&id: &u64| slot_of(id) == slot || holds(range, id);
                id == 0 || voters.len() >= 3 && voters.iter().all(there)
            })
        };
        // The factor may be about to be lower.
        let many = table.ranges.values().all(|p| p.replicas.len() >= 3);
        if !many || !whole(0) || !self.ranges.iter().all(|r| whole(*r)) {
            return None;
        }
        if table.ranges.values().any(|p| p.done != p.version) {
            self.stats.push("disks lost during a move");
        }
        self.stats.push("disks lost");
        Some(slot | self.rng.range(1, 1 << 40) << SLOT_BITS)
    }

    /// Move everything a step on. `load`: replicas get reasons to move, too.
    /// Returns what the nodes tell each other.
    pub fn step(&mut self, now: u64, load: bool, nodes: &Nodes) -> Vec<Carried> {
        if load && self.rng.chance(1, 40) {
            let i = self.rng.below(nodes.len());
            let stay = self.drained.iter().filter(|d| !**d).count();
            // Down to fewer than the factor.
            if self.drained[i] || stay >= FACTOR {
                self.drained[i] ^= true;
            }
        }
        let mut told = Vec::new();
        for (i, (id, store)) in nodes.iter().enumerate() {
            let Some(store) = store else { continue };
            let table = table_of(store);
            for &range in [0].iter().chain(&self.ranges) {
                let mut x = store.replica(range).unwrap();
                let step =
                    placement::follow(&mut x, range, &table, *id, |_| true, |x, id| x.matched(id));
                match step.unwrap() {
                    Some(Step::Assigned(_)) => self.stats.push("replicas taken up"),
                    Some(Step::Retired(_)) => self.stats.push("replicas deleted"),
                    Some(Step::Proposed(MemberChange::Swap(..))) => {
                        self.stats.push("swaps proposed");
                    }
                    Some(Step::Proposed(_)) => self.stats.push("changes proposed"),
                    Some(Step::HandingOver(_)) => self.stats.push("handed over"),
                    None => {}
                }
                let Some(p) = table.ranges.get(&range).filter(|_| x.is_leader()) else {
                    continue;
                };
                let (voters, learners) = x.conf();
                let follows = x.conf_placed();
                let version = placement::carried(p, follows, &voters, &learners, x.conf_settled());
                if version > 0 && now.is_multiple_of(5 * TICK_MS) {
                    told.extend((1..=nodes.len() as u64).map(|to| Carried {
                        from: i as u64 + 1,
                        to,
                        range,
                        version,
                    }));
                }
            }
            self.lead_meta(i, now, load, nodes, store, &table);
        }
        told
    }

    /// What the meta range's leader does, if node `i` is it.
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
            let ranges = self.ranges.iter().copied();
            meta.propose_placement(&first_placement(ranges, &all, FACTOR));
            return;
        }
        let (voters, learners) = meta.conf();
        let me = meta.id();
        let mut all = BTreeMap::new();
        for &id in voters.iter().chain(&learners) {
            let live = id == me || meta.matched(id).is_some();
            let slot = slot_of(id);
            let heard = known.heard.entry(slot).or_insert(now);
            if live {
                *heard = now;
            }
            let zone = ["a", "b", "c"][slot as usize % 3];
            let info = placement::Node {
                id,
                zone: if self.zones { zone } else { "" }.to_string(),
                removed: self.drained[slot as usize - 1],
                live,
                lost: now - *heard > 700,
            };
            if all.insert(slot, info).is_some() {
                all.remove(&slot);
            }
        }
        let carried = |r: u32| known.carried.get(&r).copied().unwrap_or(0);
        // An operator changes the replication factor.
        if load && self.rng.chance(1, 200) {
            self.stats.push("factor changed");
            meta.propose_placement(&PlacementChange {
                after: 0,
                factor: Some(2 + self.rng.below(3) as u32),
                ranges: Vec::new(),
            });
        } else if let Some(c) = plan_placement(table, &all, carried) {
            meta.propose_placement(&c);
        }
        // Nodes that lost their disks join the meta range again.
        let joined: BTreeMap<u64, u64> = nodes
            .iter()
            .map(|(id, _)| (slot_of(*id), *id))
            .filter(|(slot, id)| slot != id)
            .collect();
        let change = plan_member_change(
            table.factor as usize,
            &voters,
            &learners,
            &joined,
            &Default::default(),
            me,
            |_| true,
            |id| meta.matched(id),
            meta.last_index(),
        );
        if let Some(c) = change {
            meta.propose_conf_change(c, 0);
        }
    }

    /// Who holds what, for a run that never settles.
    pub fn standing(&self, nodes: &Nodes, ranges: &[u32]) -> String {
        let mut out = format!("{:?}\n", table(nodes));
        for ((id, s), drained) in nodes.iter().zip(&self.drained) {
            out += &format!("node {id} drained {drained}\n");
            let Some(s) = s else { continue };
            let version = table_of(s).version;
            for &r in ranges {
                let x = s.replica(r).unwrap();
                out += &format!(
                    "  range {r}: id {} last id {} wiped {} leads {} {:?} follows {} term {} last {:?} \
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

    /// Whether everything is where it is to be: every range has its replicas, as
    /// many as the factor says or there are nodes to have them, nobody has others,
    /// and the meta range has every node.
    pub fn settled(&self, nodes: &Nodes) -> bool {
        let table = table(nodes);
        let ids: Vec<u64> = nodes.iter().map(|(id, _)| *id).collect();
        let placed = |id: u64, s: &Store| {
            table.ranges.iter().all(|(r, p)| {
                let x = s.replica(*r).unwrap();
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
            && table.ranges.values().all(|p| p.replicas.len() == many)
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
