//! The meta range's table of nodes (R-REPL-4b): for each node, by its
//! slot, whether it was removed from the cluster and the zone it last
//! reported. Range leaders read it to take a removed node's replicas out
//! of their ranges and never to add one back; an evacuation (R-HA-5)
//! finds a zone's nodes in it, including nodes that are down.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::layout;
use crate::lsm::Lsm;

use super::{Db, record_applied};

/// What the cluster knows of one node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeInfo {
    /// Removed from the cluster: no range keeps or adds a replica of it
    /// until it is admitted again.
    pub removed: bool,
    /// The zone it last reported (R-K8S-3); empty if none.
    pub zone: String,
}

impl NodeInfo {
    fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(1 + self.zone.len());
        v.push(u8::from(self.removed));
        v.extend_from_slice(self.zone.as_bytes());
        v
    }

    fn decode(b: &[u8]) -> Result<NodeInfo> {
        let (&flag, zone) = b
            .split_first()
            .ok_or_else(|| Error::Corruption("empty node entry".into()))?;
        if flag > 1 {
            return Err(Error::Corruption("bad node entry".into()));
        }
        Ok(NodeInfo {
            removed: flag == 1,
            zone: String::from_utf8(zone.to_vec())
                .map_err(|_| Error::Corruption("node zone is not UTF-8".into()))?,
        })
    }
}

/// A change to the table of nodes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeChange {
    /// Remove these nodes from the cluster.
    Remove(Vec<u64>),
    /// Admit these removed nodes again.
    Admit(Vec<u64>),
    /// Record that node `slot` runs in `zone`.
    Zone(u64, String),
}

/// Nodes one change names at most, and the longest zone name.
pub const MAX_NODE_CHANGE: usize = 256;
pub const MAX_ZONE_BYTES: usize = 128;

/// The table of nodes, by slot.
pub type Nodes = BTreeMap<u64, NodeInfo>;

/// The table of nodes in `store`, if range `sys` is the meta range.
pub(super) fn load_nodes(sys: u32, store: &Lsm) -> Result<Nodes> {
    let mut out = BTreeMap::new();
    if sys != layout::system_ks(layout::META_RANGE) {
        return Ok(out);
    }
    {
        let view = store.read();
        let p = layout::prefix(sys, layout::NODES_INDEX);
        let (lo, hi) = layout::prefix_range(&p);
        view.scan(
            lo.as_ref().map(Vec::as_slice),
            hi.as_ref().map(Vec::as_slice),
            false,
            |k, v| {
                let slot = k
                    .get(p.len()..)
                    .and_then(|s| <[u8; 8]>::try_from(s).ok())
                    .map(u64::from_be_bytes)
                    .ok_or_else(|| Error::Corruption("bad node key".into()))?;
                out.insert(slot, NodeInfo::decode(v)?);
                Ok(true)
            },
        )?;
    }
    Ok(out)
}

impl Db {
    /// In the meta range: the table of nodes, by slot; empty elsewhere.
    pub fn nodes(&self) -> Arc<Nodes> {
        // Invariant: no code panics while holding this lock.
        self.nodes.read().expect("nodes lock poisoned").clone()
    }

    /// In the meta range: the slots removed from the cluster.
    pub fn removed_nodes(&self) -> std::collections::BTreeSet<u64> {
        self.nodes()
            .iter()
            .filter(|(_, n)| n.removed)
            .map(|(&s, _)| s)
            .collect()
    }

    /// In the meta range: the removed slots that no range has a replica on
    /// any more, nor is to have one (R-REPL-4b). They may leave for good.
    pub fn nodes_out(&self) -> std::collections::BTreeSet<u64> {
        let mut removed = self.removed_nodes();
        if !removed.is_empty() {
            let table = self.placement();
            removed.retain(|s| table.replicas_on(*s) == 0);
        }
        removed
    }

    /// In the meta range: apply `change` to the table of nodes, as the
    /// command at log index `at`. Removing a removed node or admitting a
    /// present one changes nothing; so does recording the zone it has.
    pub fn change_nodes_at(&self, change: &NodeChange, at: Option<u64>) -> Result<()> {
        if self.sys != layout::system_ks(layout::META_RANGE) {
            return Err(Error::InvalidArgument(
                "the table of nodes is in the meta range".into(),
            ));
        }
        let slots = match change {
            NodeChange::Remove(s) | NodeChange::Admit(s) => s.clone(),
            NodeChange::Zone(s, zone) => {
                if zone.len() > MAX_ZONE_BYTES {
                    return Err(Error::LimitExceeded("zone name"));
                }
                vec![*s]
            }
        };
        if slots.len() > MAX_NODE_CHANGE {
            return Err(Error::LimitExceeded("nodes per change"));
        }
        let mut w = self.lock_writer();
        let held = self.nodes();
        let mut next = (*held).clone();
        let ts = w.next_ts();
        self.store.make_room()?;
        self.commit(ts, |tx| {
            for slot in slots {
                let mut info = held.get(&slot).cloned().unwrap_or_default();
                match change {
                    NodeChange::Remove(_) => info.removed = true,
                    NodeChange::Admit(_) => info.removed = false,
                    NodeChange::Zone(_, zone) => info.zone = zone.clone(),
                }
                tx.insert(&layout::node_key(slot), &info.encode())?;
                next.insert(slot, info);
            }
            record_applied(self.sys, tx, at, ts)
        })?;
        self.committed(&mut w, at, ts);
        *self.nodes.write().expect("nodes lock poisoned") = Arc::new(next);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-REPL-4b
    #[test]
    fn node_entries_round_trip() {
        for info in [
            NodeInfo::default(),
            NodeInfo {
                removed: true,
                zone: "eu-west-1b".into(),
            },
        ] {
            assert_eq!(NodeInfo::decode(&info.encode()).unwrap(), info);
        }
        assert!(NodeInfo::decode(&[]).is_err());
        assert!(NodeInfo::decode(&[2]).is_err());
    }
}
