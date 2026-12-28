//! The meta group's table of placements (R-PART-7): the replication factor,
//! and for each group the replicas it is to have and those on their way out.
//! The meta group's leader decides; each group's leader moves the group's
//! members towards its entry, and each node takes up and deletes replicas by
//! it. Every node reads its own copy, which may be behind.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::layout;
use crate::lsm::Lsm;

use super::{Db, record_applied};

/// The low bits of a replica id that hold its node's slot.
pub const SLOT_BITS: u32 = 16;

/// A replica of a group on one node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PlacedReplica {
    /// Its id: the node's slot in the low [`SLOT_BITS`] bits, and above
    /// them the log index of the entry that placed it, 0 for one the cluster
    /// was founded with. So a slot's later replica of a group always has the
    /// higher id, and none is ever used again.
    pub id: u64,
    /// The node's own id when it was placed. A node that lost its data has
    /// another, and never takes this replica up.
    pub node: u64,
}

/// Where a group is to be.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Placed {
    /// The table's version when these replicas were chosen: the group's
    /// configuration records the one it follows.
    pub version: u64,
    /// The latest version that the group has carried out. A replica placed
    /// since may never have held the group.
    pub done: u64,
    /// The replicas it is to have, the preferred leader first.
    pub replicas: Vec<PlacedReplica>,
    /// Those it had, until its leader reports that it does without them.
    pub leaving: Vec<PlacedReplica>,
}

impl Placed {
    /// Whether the replica was placed since the group last carried an entry
    /// out.
    pub fn is_new(&self, r: &PlacedReplica) -> bool {
        r.id >> SLOT_BITS > self.done
    }

    /// The replicas that a group begins with, while it may not have carried
    /// out any entry: those of its first. Each founds it with all of them as
    /// members, as the nodes of a new cluster do with its first groups. None
    /// of them is forgotten until then, whatever becomes of its node.
    pub fn founders(&self) -> Vec<u64> {
        if self.done > 0 {
            return Vec::new();
        }
        let born = self.all().map(|r| r.id >> SLOT_BITS).min();
        let first = self.all().filter(|r| Some(r.id >> SLOT_BITS) == born);
        first.map(|r| r.id).collect()
    }

    /// Every replica named, on its way in or out.
    pub fn all(&self) -> impl Iterator<Item = &PlacedReplica> {
        self.replicas.iter().chain(&self.leaving)
    }
}

/// The table of placements.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Placement {
    /// The log index of the entry that last changed it; 0 before the first.
    pub version: u64,
    /// On how many nodes each group is to be.
    pub factor: u32,
    /// Shards belong in the groups 1 to this. Those after them are spare: they
    /// were emptied, or shards pass through them on their way to other nodes.
    /// No group ever ends, so a number means the same group for good.
    pub in_use: u32,
    /// Every group but the meta group, which is on every node.
    pub groups: BTreeMap<u32, Placed>,
}

impl Placement {
    /// How many replicas node `slot` has, on their way in or out included.
    pub fn replicas_on(&self, slot: u64) -> usize {
        let on = |r: &&PlacedReplica| r.id & ((1 << SLOT_BITS) - 1) == slot;
        let all = self.groups.values().flat_map(Placed::all);
        all.filter(on).count()
    }

    /// The nodes that `group` has its replicas on, unless some are on their way
    /// or it has none yet.
    pub fn settled_on(&self, group: u32) -> Option<BTreeSet<u64>> {
        let p = self.groups.get(&group).filter(|p| p.done == p.version)?;
        Some(p.replicas.iter().map(|r| r.node).collect())
    }

    /// Whether a new shard may go to the group.
    pub fn takes(&self, group: u32) -> bool {
        group <= self.in_use && self.groups.get(&group).is_some_and(|p| p.done > 0)
    }

    /// How many groups have yet to carry out their entry.
    pub fn moving(&self) -> usize {
        let moving = |p: &&Placed| p.done != p.version;
        self.groups.values().filter(moving).count()
    }
}

/// What a change says of one group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// It is to have these replicas, the preferred leader first. One with id
    /// 0 is new: the change gives it its id. Any other it has, or had and is
    /// not rid of yet. Those left out are leaving.
    On(Vec<PlacedReplica>),
    /// It has carried out its entry: its leaving replicas are out.
    Done,
}

/// A change to the table. One that places groups was planned against the
/// table's version `after`, and changes nothing if another came first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlacementChange {
    pub after: u64,
    /// The new replication factor, if it changes.
    pub factor: Option<u32>,
    /// How many groups shards belong in, if that changes.
    pub in_use: Option<u32>,
    /// A group that the table does not have yet begins with the replicas
    /// named, all of them new.
    pub groups: Vec<(u32, Place)>,
}

/// The replicas one group may have, on their way in or out. Only a bound: the
/// factor is far below it.
const MAX_REPLICAS: usize = 1024;

impl Placed {
    fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(20 + 16 * (self.replicas.len() + self.leaving.len()));
        v.extend_from_slice(&self.version.to_be_bytes());
        v.extend_from_slice(&self.done.to_be_bytes());
        v.extend_from_slice(&(self.replicas.len() as u32).to_be_bytes());
        for r in self.all() {
            v.extend_from_slice(&r.id.to_be_bytes());
            v.extend_from_slice(&r.node.to_be_bytes());
        }
        v
    }

    fn decode(b: &[u8]) -> Result<Placed> {
        let bad = || Error::Corruption("bad placement entry".into());
        let (version, b) = b.split_first_chunk::<8>().ok_or_else(bad)?;
        let (done, b) = b.split_first_chunk::<8>().ok_or_else(bad)?;
        let (n, b) = b.split_first_chunk::<4>().ok_or_else(bad)?;
        let (pairs, []) = b.as_chunks::<16>() else {
            return Err(bad());
        };
        let mut all = pairs.iter().map(|p| {
            // Invariant: a chunk of 16 bytes is two of 8.
            let (id, node) = p.split_first_chunk::<8>().expect("16 bytes");
            PlacedReplica {
                id: u64::from_be_bytes(*id),
                node: u64::from_be_bytes(node.try_into().expect("8 bytes")),
            }
        });
        let n = u32::from_be_bytes(*n) as usize;
        if n > pairs.len() {
            return Err(bad());
        }
        Ok(Placed {
            version: u64::from_be_bytes(*version),
            done: u64::from_be_bytes(*done),
            replicas: all.by_ref().take(n).collect(),
            leaving: all.collect(),
        })
    }

    /// This entry with the replicas `on`, as chosen by the change at `at`.
    fn with(&self, on: &[PlacedReplica], at: u64, first: bool) -> Result<Placed> {
        let slot = |id: u64| id & ((1 << SLOT_BITS) - 1);
        let bad = |what: &str| Err(Error::InvalidArgument(format!("placement: {what}")));
        let mut replicas = Vec::with_capacity(on.len());
        for r in on {
            let id = match r.id {
                0 => slot(r.node) | at << SLOT_BITS,
                id if first || self.all().any(|h| h == r) => id,
                _ => return bad("keeps a replica that the group does not have"),
            };
            if r.id == 0 && self.leaving.iter().any(|h| h.node == r.node) {
                return bad("a node holds a replica of the group that is leaving");
            }
            if slot(id) == 0 || slot(id) != slot(r.node) {
                return bad("a replica's id does not name its node");
            }
            if replicas
                .iter()
                .any(|h: &PlacedReplica| slot(h.id) == slot(id))
            {
                return bad("two replicas on one node");
            }
            replicas.push(PlacedReplica { id, node: r.node });
        }
        if replicas.is_empty() || replicas.len() + self.leaving.len() > MAX_REPLICAS {
            return bad("too few or too many replicas");
        }
        let left = self.all().filter(|h| !replicas.contains(h));
        let leaving: Vec<PlacedReplica> = left.copied().collect();
        // Another order of the same replicas moves none.
        let same = replicas.len() == self.replicas.len()
            && self.replicas.iter().all(|h| replicas.contains(h));
        Ok(Placed {
            version: if same { self.version } else { at },
            // The founders' groups are where the first table says.
            done: if first { at } else { self.done },
            replicas,
            leaving,
        })
    }
}

/// The table's own entry comes first, under the meta group's number: its
/// version, the factor and how many groups are in use.
fn encode_head(t: &Placement) -> Vec<u8> {
    let counts = [t.factor.to_be_bytes(), t.in_use.to_be_bytes()].concat();
    [&t.version.to_be_bytes()[..], &counts].concat()
}

/// The table in `store`, if group `sys` is the meta group.
pub(super) fn load_placement(sys: u32, store: &Lsm) -> Result<Placement> {
    let mut out = Placement::default();
    if sys != layout::system_ks(layout::META_GROUP) {
        return Ok(out);
    }
    let bad = || Error::Corruption("bad placement table".into());
    let p = layout::prefix(sys, layout::PLACEMENT_INDEX);
    let (lo, hi) = layout::prefix_range(&p);
    store.read().scan(
        lo.as_ref().map(Vec::as_slice),
        hi.as_ref().map(Vec::as_slice),
        false,
        |k, v| {
            let group = k.get(p.len()..).and_then(|s| <[u8; 4]>::try_from(s).ok());
            let group = u32::from_be_bytes(group.ok_or_else(bad)?);
            if group == layout::META_GROUP {
                let (version, rest) = v.split_first_chunk::<8>().ok_or_else(bad)?;
                let (factor, in_use) = rest.split_first_chunk::<4>().ok_or_else(bad)?;
                out.version = u64::from_be_bytes(*version);
                out.factor = u32::from_be_bytes(*factor);
                out.in_use = u32::from_be_bytes(in_use.try_into().map_err(|_| bad())?);
            } else {
                out.groups.insert(group, Placed::decode(v)?);
            }
            Ok(true)
        },
    )?;
    Ok(out)
}

impl Db {
    /// In the meta group: the table of placements; empty elsewhere, and
    /// before the first change.
    pub fn placement(&self) -> Arc<Placement> {
        // Invariant: no code panics while holding this lock.
        self.placement
            .read()
            .expect("placement lock poisoned")
            .clone()
    }

    /// In the meta group: apply `change`, the command at log index `at`. An
    /// error changes nothing. The first change founds the table: it names each
    /// group's replicas with their ids.
    pub fn change_placement_at(&self, change: &PlacementChange, at: Option<u64>) -> Result<()> {
        if self.sys != layout::system_ks(layout::META_GROUP) {
            return Err(Error::InvalidArgument(
                "the table of placements is in the meta group".into(),
            ));
        }
        let mut w = self.lock_writer();
        let held = self.placement();
        let nodes = self.nodes();
        let founds = held.version == 0;
        let busy = self.directory().busy();
        if change.after != held.version && (founds || !change.groups.is_empty()) {
            return Err(Error::InvalidArgument(
                "placement: planned against another version".into(),
            ));
        }
        let version = at.unwrap_or(held.version + 1);
        let mut next = Placement {
            version,
            factor: change.factor.unwrap_or(held.factor),
            in_use: change.in_use.unwrap_or(held.in_use),
            groups: held.groups.clone(),
        };
        if next.factor == 0 {
            return Err(Error::InvalidArgument("placement: no factor".into()));
        }
        for (group, place) in &change.groups {
            let was = held.groups.get(group);
            if busy.contains(group) && *place != Place::Done {
                return Err(Error::InvalidArgument(format!(
                    "placement: a shard moves to or from group {group}"
                )));
            }
            let placed = match (place, was) {
                _ if *group == layout::META_GROUP => None,
                (Place::On(on), None) if *group < layout::MAX_GROUPS => {
                    Some(Placed::default().with(on, version, founds)?)
                }
                (Place::On(on), Some(p)) => Some(p.with(on, version, false)?),
                (Place::Done, Some(p)) => Some(Placed {
                    done: p.version,
                    leaving: Vec::new(),
                    ..p.clone()
                }),
                _ => None,
            };
            let placed = placed.ok_or_else(|| {
                Error::InvalidArgument(format!("placement: group {group} is not in the table"))
            })?;
            // A node that was removed meanwhile may be out already.
            let new = placed
                .replicas
                .iter()
                .filter(|r| r.id >> SLOT_BITS == version);
            let slot = |r: &PlacedReplica| r.id & ((1 << SLOT_BITS) - 1);
            if new
                .map(slot)
                .any(|s| nodes.get(&s).is_some_and(|n| n.removed))
            {
                return Err(Error::InvalidArgument(
                    "placement: a new replica on a removed node".into(),
                ));
            }
            next.groups.insert(*group, placed);
        }
        if next.in_use == 0 || next.in_use >= layout::MAX_GROUPS {
            return Err(Error::InvalidArgument(format!(
                "placement: {} groups",
                next.in_use
            )));
        }
        let ts = w.next_ts();
        self.store.make_room()?;
        self.commit(ts, |tx| {
            let head = layout::placement_key(layout::META_GROUP);
            tx.insert(&head, &encode_head(&next))?;
            for (group, _) in &change.groups {
                let placed = &next.groups[group];
                tx.insert(&layout::placement_key(*group), &placed.encode())?;
            }
            record_applied(self.sys, tx, at, ts)
        })?;
        self.committed(&mut w, at, ts);
        *self.placement.write().expect("placement lock poisoned") = Arc::new(next);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-PART-7
    #[test]
    fn entries_round_trip() {
        let r = |id, node| PlacedReplica { id, node };
        for p in [
            Placed::default(),
            Placed {
                version: 9,
                done: 7,
                replicas: vec![r(1, 1), r(2 | 9 << SLOT_BITS, 2 | 7 << SLOT_BITS)],
                leaving: vec![r(3, 3)],
            },
        ] {
            let b = p.encode();
            assert_eq!(Placed::decode(&b).unwrap(), p);
            assert!(Placed::decode(&b[..b.len() - 1]).is_err());
        }
        // More replicas than there are entries.
        let mut b = Placed::default().encode();
        b[19] = 1;
        assert!(Placed::decode(&b).is_err());
    }
}
