//! The meta range's table of placements (R-PART-7): the replication factor,
//! and for each range the replicas it is to have and those on their way out.
//! The meta range's leader decides; each range's leader moves the range's
//! members towards its entry, and each node takes up and deletes replicas by
//! it. Every node reads its own copy, which may be behind.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::layout;
use crate::lsm::Lsm;

use super::{Db, record_applied};

/// The low bits of a replica id that hold its node's slot.
pub const SLOT_BITS: u32 = 16;

/// A replica of a range on one node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PlacedReplica {
    /// Its id: the node's slot in the low [`SLOT_BITS`] bits, and above
    /// them the log index of the entry that placed it, 0 for one the cluster
    /// was founded with. So a slot's later replica of a range always has the
    /// higher id, and none is ever used again.
    pub id: u64,
    /// The node's own id when it was placed. A node that lost its data has
    /// another, and never takes this replica up.
    pub node: u64,
}

/// Where a range is to be.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Placed {
    /// The table's version when these replicas were chosen: the range's
    /// configuration records the one it follows.
    pub version: u64,
    /// The latest version that the range has carried out. A replica placed
    /// since may never have held the range.
    pub done: u64,
    /// The replicas it is to have, the preferred leader first.
    pub replicas: Vec<PlacedReplica>,
    /// Those it had, until its leader reports that it does without them.
    pub leaving: Vec<PlacedReplica>,
}

impl Placed {
    /// Whether the replica was placed since the range last carried an entry
    /// out.
    pub fn is_new(&self, r: &PlacedReplica) -> bool {
        r.id >> SLOT_BITS > self.done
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
    /// On how many nodes each range is to be.
    pub factor: u32,
    /// Every range but the meta range, which is on every node.
    pub ranges: BTreeMap<u32, Placed>,
}

impl Placement {
    /// How many replicas node `slot` has, on their way in or out included.
    pub fn replicas_on(&self, slot: u64) -> usize {
        let on = |r: &&PlacedReplica| r.id & ((1 << SLOT_BITS) - 1) == slot;
        let all = self.ranges.values().flat_map(Placed::all);
        all.filter(on).count()
    }

    /// How many ranges have yet to carry out their entry.
    pub fn moving(&self) -> usize {
        let moving = |p: &&Placed| p.done != p.version;
        self.ranges.values().filter(moving).count()
    }
}

/// What a change says of one range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// It is to have these replicas, the preferred leader first. One with id
    /// 0 is new: the change gives it its id. Any other it has, or had and is
    /// not rid of yet. Those left out are leaving.
    On(Vec<PlacedReplica>),
    /// It has carried out its entry: its leaving replicas are out.
    Done,
}

/// A change to the table. One that places ranges was planned against the
/// table's version `after`, and changes nothing if another came first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlacementChange {
    pub after: u64,
    /// The new replication factor, if it changes.
    pub factor: Option<u32>,
    pub ranges: Vec<(u32, Place)>,
}

/// The replicas one range may have, on their way in or out. Only a bound: the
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
                _ => return bad("keeps a replica that the range does not have"),
            };
            if r.id == 0 && self.leaving.iter().any(|h| h.node == r.node) {
                return bad("a node holds a replica of the range that is leaving");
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
            // The founders' ranges are where the first table says.
            done: if first { at } else { self.done },
            replicas,
            leaving,
        })
    }
}

/// The table's own entry comes first, under the meta range's number: its
/// version and the factor.
fn encode_head(version: u64, factor: u32) -> Vec<u8> {
    [&version.to_be_bytes()[..], &factor.to_be_bytes()].concat()
}

/// The table in `store`, if range `sys` is the meta range.
pub(super) fn load_placement(sys: u32, store: &Lsm) -> Result<Placement> {
    let mut out = Placement::default();
    if sys != layout::system_ks(layout::META_RANGE) {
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
            let range = k.get(p.len()..).and_then(|s| <[u8; 4]>::try_from(s).ok());
            let range = u32::from_be_bytes(range.ok_or_else(bad)?);
            if range == layout::META_RANGE {
                let (version, factor) = v.split_first_chunk::<8>().ok_or_else(bad)?;
                out.version = u64::from_be_bytes(*version);
                out.factor = u32::from_be_bytes(factor.try_into().map_err(|_| bad())?);
            } else {
                out.ranges.insert(range, Placed::decode(v)?);
            }
            Ok(true)
        },
    )?;
    Ok(out)
}

impl Db {
    /// In the meta range: the table of placements; empty elsewhere, and
    /// before the first change.
    pub fn placement(&self) -> Arc<Placement> {
        // Invariant: no code panics while holding this lock.
        self.placement
            .read()
            .expect("placement lock poisoned")
            .clone()
    }

    /// In the meta range: apply `change`, the command at log index `at`. An
    /// error changes nothing. The first change founds the table: it names each
    /// range's replicas with their ids.
    pub fn change_placement_at(&self, change: &PlacementChange, at: Option<u64>) -> Result<()> {
        if self.sys != layout::system_ks(layout::META_RANGE) {
            return Err(Error::InvalidArgument(
                "the table of placements is in the meta range".into(),
            ));
        }
        let mut w = self.lock_writer();
        let held = self.placement();
        let nodes = self.nodes();
        let founds = held.version == 0;
        if change.after != held.version && (founds || !change.ranges.is_empty()) {
            return Err(Error::InvalidArgument(
                "placement: planned against another version".into(),
            ));
        }
        let version = at.unwrap_or(held.version + 1);
        let mut next = Placement {
            version,
            factor: change.factor.unwrap_or(held.factor),
            ranges: held.ranges.clone(),
        };
        if next.factor == 0 {
            return Err(Error::InvalidArgument("placement: no factor".into()));
        }
        for (range, place) in &change.ranges {
            let was = held.ranges.get(range);
            let placed = match (place, was) {
                _ if *range == layout::META_RANGE => None,
                (Place::On(on), None) if held.version == 0 => {
                    Some(Placed::default().with(on, version, true)?)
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
                Error::InvalidArgument(format!("placement: range {range} is not in the table"))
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
            next.ranges.insert(*range, placed);
        }
        let ts = w.next_ts();
        self.store.make_room()?;
        self.commit(ts, |tx| {
            let head = layout::placement_key(layout::META_RANGE);
            tx.insert(&head, &encode_head(next.version, next.factor))?;
            for (range, _) in &change.ranges {
                let placed = &next.ranges[range];
                tx.insert(&layout::placement_key(*range), &placed.encode())?;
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
