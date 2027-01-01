//! Which node leads each group. A replica learns it from Raft; so that a
//! node without one knows too, each leader tells every node which groups
//! it leads, on each change and once a second (R-WIRE-2, E-0256). Every node
//! also tells how new its table of placements is.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use zeta_proto::ipb;
use zeta_replica::membership::slot_of;
use zeta_replica::order::MAX_GROUPS;

use crate::ctx::Ctx;
use crate::net::PeerMsg;

/// How often a leader says so when nothing changes.
const ANNOUNCE_EVERY: Duration = Duration::from_secs(1);
/// How long an announcement counts: a leader that has not repeated it by
/// then is gone, or cannot be reached.
const ANNOUNCED_FOR: Duration = Duration::from_secs(3);

/// What each group's leader last announced.
pub(crate) struct Announced {
    /// And when it was heard.
    groups: Vec<Mutex<Option<(ipb::Led, Instant)>>>,
    /// The version of each node's table of placements, by slot.
    tables: Mutex<BTreeMap<u64, u64>>,
    /// This node leads another group, a group it leads installed keyspaces
    /// or carried out its placement, or a link to a node came up: announce
    /// now.
    pub(crate) changed: Notify,
}

impl Announced {
    pub(crate) fn new() -> Announced {
        Announced {
            groups: (0..MAX_GROUPS).map(|_| Mutex::default()).collect(),
            tables: Mutex::default(),
            changed: Notify::new(),
        }
    }

    /// Take in what a leader announced, unless one of a later term did.
    pub(crate) fn hear(&self, leads: ipb::Leads) {
        // Invariant: no code panics while holding this lock.
        let mut tables = self.tables.lock().expect("tables lock poisoned");
        // It only goes back on a node that lost its data.
        tables.insert(leads.node, leads.table);
        drop(tables);
        for mut led in leads.groups {
            let Some(last) = self.groups.get(led.group as usize) else {
                continue;
            };
            // Invariant: no code panics while holding this lock.
            let mut last = last.lock().expect("announced lock poisoned");
            if last.as_ref().is_none_or(|(l, _)| led.term >= l.term) {
                // A new leader may not know yet how far the group got.
                if let Some((l, _)) = last.as_ref() {
                    led.catalog_version = led.catalog_version.max(l.catalog_version);
                    led.placed = led.placed.max(l.placed);
                }
                *last = Some((led, Instant::now()));
            }
        }
    }

    /// What `f` makes of the group's last announcement and when it was
    /// heard; the default if there is none.
    fn read<T: Default>(&self, group: u32, f: impl FnOnce(&ipb::Led, Instant) -> T) -> T {
        // Invariant: no code panics while holding this lock.
        let last = self.groups[group as usize]
            .lock()
            .expect("announced lock poisoned");
        last.as_ref()
            .map(|(led, at)| f(led, *at))
            .unwrap_or_default()
    }

    /// The node that last announced itself as the group's leader, if
    /// lately; else 0.
    pub(crate) fn leader(&self, group: u32, now: Instant) -> u64 {
        self.led_by(group, now).0
    }

    /// The same, and its term.
    fn led_by(&self, group: u32, now: Instant) -> (u64, u64) {
        self.read(group, |led, at| {
            let lately = now.duration_since(at) < ANNOUNCED_FOR;
            if lately { (led.node, led.term) } else { (0, 0) }
        })
    }

    /// The version of the directory the group has installed, as its leader
    /// last announced; 0 if none did. It never goes back.
    pub(crate) fn installed_version(&self, group: u32) -> u64 {
        self.read(group, |led, _| led.catalog_version)
    }

    /// The slots of the nodes that hold the group, as its leader last
    /// announced; empty if none did.
    pub(crate) fn holders(&self, group: u32) -> Vec<u64> {
        self.read(group, |led, _| led.holders.clone())
    }

    /// The version of the table of placements that the node at `slot` has, as
    /// it last said; 0 if it did not.
    pub(crate) fn table_of(&self, slot: u64) -> u64 {
        // Invariant: no code panics while holding this lock.
        let tables = self.tables.lock().expect("tables lock poisoned");
        tables.get(&slot).copied().unwrap_or(0)
    }

    /// The version of its placement that the group has carried out, as its
    /// leaders announced; 0 if none did. It never goes back.
    pub(crate) fn placed(&self, group: u32) -> u64 {
        self.read(group, |led, _| led.placed)
    }
}

/// Where a request for a group goes: the group's leader runs it, and any
/// other node passes it to the leader last announced.
impl Ctx {
    /// Whether this node leads the group. By slot: a node's replica has an
    /// id of its own in each group.
    pub(crate) fn leads(&self, group: u32) -> bool {
        slot_of(self.leaders[group as usize].load(Ordering::Acquire)) == self.cfg.id
    }

    /// The node that leads `group`, and since which term, as far as this node
    /// knows. A node that lost its lead and got it back has another term, and
    /// tells nobody what came of what it had before.
    pub(crate) fn led_by(&self, group: u32) -> (u64, u64) {
        if self.leads(group) {
            let status = &self.status[group as usize];
            return (self.cfg.id, status.term.load(Ordering::Acquire));
        }
        // Not this node's own term: it may learn that later than the leader.
        self.announced.led_by(group, Instant::now())
    }

    /// The node leading the group as far as this one knows, 0 if it does
    /// not. That node may have stopped leading, or be gone.
    pub(crate) fn leader(&self, group: u32) -> u64 {
        if self.leads(group) {
            self.cfg.id
        } else {
            self.announced.leader(group, Instant::now())
        }
    }

    /// The slots of the nodes holding the group, as this node's replica
    /// knows them.
    fn holding(&self, group: u32) -> Vec<u64> {
        // Invariant: no code panics while holding this lock.
        let members = self.status[group as usize]
            .members
            .lock()
            .expect("members lock poisoned");
        holding(&members.0, &members.1)
    }

    /// The address of the node leading the group, if it is known and
    /// another one.
    pub(crate) fn leader_addr(&self, group: u32) -> Option<String> {
        let leader = self.leader(group);
        if leader == self.cfg.id {
            return None;
        }
        self.peer_addr(leader)
    }
}

/// Tell every other node which groups this node leads, and how new its table of
/// placements is.
pub(crate) async fn announce_leads(ctx: Arc<Ctx>) {
    loop {
        let groups: Vec<ipb::Led> = (0..ctx.dbs.count())
            .filter(|&r| ctx.leads(r))
            .map(|group| ipb::Led {
                group,
                node: ctx.cfg.id,
                term: ctx.status[group as usize].term.load(Ordering::Acquire),
                catalog_version: ctx.dbs[group as usize].catalog_version(),
                holders: ctx.holding(group),
                placed: ctx.status[group as usize].placed.load(Ordering::Relaxed),
            })
            // Still leading: or the term may be its successor's.
            .filter(|l| ctx.leads(l.group))
            .collect();
        let meta = &ctx.dbs[zeta_core::layout::META_GROUP as usize];
        let leads = ipb::Leads {
            groups,
            node: ctx.cfg.id,
            table: meta.placement().version,
        };
        // Here too: once another leads, no earlier leader counts.
        ctx.announced.hear(leads.clone());
        for p in ctx.peers.values() {
            p.send(PeerMsg::Leads(leads.clone()));
        }
        for (_, p) in ctx.book.snapshot().into_values() {
            p.send(PeerMsg::Leads(leads.clone()));
        }
        // Whether it changed or the time was up.
        let _ = tokio::time::timeout(ANNOUNCE_EVERY, ctx.announced.changed.notified()).await;
    }
}

/// The slots of the nodes holding a group with these replicas: its voters',
/// but not one with a learner too, which lost its data and is copying it
/// again.
fn holding(voters: &[u64], learners: &[u64]) -> Vec<u64> {
    let copying = |slot: &u64| learners.iter().any(|l| slot_of(*l) == *slot);
    let slots = voters.iter().map(|id| slot_of(*id));
    let mut slots: Vec<u64> = slots.filter(|s| !copying(s)).collect();
    slots.sort_unstable();
    slots.dedup();
    slots
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A node that lost its data holds the group once its new replica
    /// votes, whether or not the old one is out yet.
    // spec: R-WIRE-2
    #[test]
    fn a_node_copying_its_data_does_not_hold_the_group() {
        let new = 3 | 7 << zeta_replica::membership::SLOT_BITS;
        assert_eq!(holding(&[1, 2, 3], &[]), [1, 2, 3]);
        assert_eq!(holding(&[1, 2, 3], &[4]), [1, 2, 3]);
        assert_eq!(holding(&[1, 2, 3], &[new]), [1, 2]);
        assert_eq!(holding(&[1, 2, 3, new], &[]), [1, 2, 3]);
        assert_eq!(holding(&[1, 2, new], &[]), [1, 2, 3]);
    }

    fn led(group: u32, node: u64, term: u64) -> ipb::Leads {
        ipb::Leads {
            groups: vec![ipb::Led {
                group,
                node,
                term,
                catalog_version: term,
                holders: vec![node],
                placed: term,
            }],
            node,
            table: term,
        }
    }

    /// The announcement of the latest term counts, whatever order they
    /// arrive in; one for a group there is not is left alone.
    // spec: R-WIRE-2
    #[test]
    fn the_latest_leader_counts() {
        let a = Announced::new();
        let now = Instant::now;
        assert_eq!((a.leader(1, now()), a.installed_version(1)), (0, 0));
        a.hear(led(1, 2, 5));
        a.hear(led(1, 3, 4));
        assert_eq!(a.leader(1, now()), 2);
        assert_eq!(a.led_by(1, now()), (2, 5));
        a.hear(led(1, 3, 6));
        assert_eq!((a.leader(1, now()), a.installed_version(1)), (3, 6));
        assert_eq!((a.holders(1), a.holders(0)), (vec![3], vec![]));
        a.hear(led(2, 3, 6));
        assert_eq!(a.leader(0, now()), 0);
        // It has not repeated it, and what is installed stays installed.
        let later = now() + ANNOUNCED_FOR;
        assert_eq!((a.leader(1, later), a.installed_version(1)), (0, 6));
        let mut behind = led(1, 2, 7);
        behind.groups[0].catalog_version = 5;
        behind.groups[0].placed = 0;
        a.hear(behind);
        assert_eq!((a.leader(1, now()), a.installed_version(1)), (2, 6));
        assert_eq!(a.placed(1), 6);
    }
}
