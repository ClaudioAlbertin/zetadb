//! Which node leads each range. A replica learns it from Raft; so that a
//! node without one knows too, each leader tells every node which ranges
//! it leads, on each change and once a second (R-WIRE-2, E-0256).

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use zeta_proto::ipb;
use zeta_replica::membership::slot_of;

use crate::ctx::Ctx;
use crate::net::PeerMsg;

/// How often a leader says so when nothing changes.
const ANNOUNCE_EVERY: Duration = Duration::from_secs(1);
/// How long an announcement counts: a leader that has not repeated it by
/// then is gone, or cannot be reached.
const ANNOUNCED_FOR: Duration = Duration::from_secs(3);

/// What each range's leader last announced.
pub(crate) struct Announced {
    /// And when it was heard.
    ranges: Vec<Mutex<Option<(ipb::Led, Instant)>>>,
    /// This node leads another range, a range it leads installed keyspaces
    /// or carried out its placement, or a link to a node came up: announce
    /// now.
    pub(crate) changed: Notify,
}

impl Announced {
    pub(crate) fn new(ranges: u32) -> Announced {
        Announced {
            ranges: (0..ranges).map(|_| Mutex::default()).collect(),
            changed: Notify::new(),
        }
    }

    /// Take in what a leader announced, unless one of a later term did.
    pub(crate) fn hear(&self, leads: ipb::Leads) {
        for mut led in leads.ranges {
            let Some(last) = self.ranges.get(led.range as usize) else {
                continue;
            };
            // Invariant: no code panics while holding this lock.
            let mut last = last.lock().expect("announced lock poisoned");
            if last.as_ref().is_none_or(|(l, _)| led.term >= l.term) {
                // A new leader may not know yet how far the range got.
                if let Some((l, _)) = last.as_ref() {
                    led.catalog_version = led.catalog_version.max(l.catalog_version);
                    led.placed = led.placed.max(l.placed);
                }
                *last = Some((led, Instant::now()));
            }
        }
    }

    /// What `f` makes of the range's last announcement and when it was
    /// heard; the default if there is none.
    fn read<T: Default>(&self, range: u32, f: impl FnOnce(&ipb::Led, Instant) -> T) -> T {
        // Invariant: no code panics while holding this lock.
        let last = self.ranges[range as usize]
            .lock()
            .expect("announced lock poisoned");
        last.as_ref()
            .map(|(led, at)| f(led, *at))
            .unwrap_or_default()
    }

    /// The node that last announced itself as the range's leader, if
    /// lately; else 0.
    pub(crate) fn leader(&self, range: u32, now: Instant) -> u64 {
        self.read(range, |led, at| {
            let lately = now.duration_since(at) < ANNOUNCED_FOR;
            if lately { led.node } else { 0 }
        })
    }

    /// The version of the directory the range has installed, as its leader
    /// last announced; 0 if none did. It never goes back.
    pub(crate) fn installed_version(&self, range: u32) -> u64 {
        self.read(range, |led, _| led.catalog_version)
    }

    /// The slots of the nodes that hold the range, as its leader last
    /// announced; empty if none did.
    pub(crate) fn holders(&self, range: u32) -> Vec<u64> {
        self.read(range, |led, _| led.holders.clone())
    }

    /// The version of its placement that the range has carried out, as its
    /// leaders announced; 0 if none did. It never goes back.
    pub(crate) fn placed(&self, range: u32) -> u64 {
        self.read(range, |led, _| led.placed)
    }
}

/// Where a request for a range goes: the range's leader runs it, and any
/// other node passes it to the leader last announced.
impl Ctx {
    /// Whether this node leads the range. By slot: a node's replica has an
    /// id of its own in each range.
    pub(crate) fn leads(&self, range: u32) -> bool {
        slot_of(self.leaders[range as usize].load(Ordering::Acquire)) == self.cfg.id
    }

    /// The node leading the range as far as this one knows, 0 if it does
    /// not. That node may have stopped leading, or be gone.
    pub(crate) fn leader(&self, range: u32) -> u64 {
        if self.leads(range) {
            self.cfg.id
        } else {
            self.announced.leader(range, Instant::now())
        }
    }

    /// The slots of the nodes holding the range, as this node's replica
    /// knows them.
    fn holding(&self, range: u32) -> Vec<u64> {
        // Invariant: no code panics while holding this lock.
        let members = self.status[range as usize]
            .members
            .lock()
            .expect("members lock poisoned");
        holding(&members.0, &members.1)
    }

    /// The address of the node leading the range, if it is known and
    /// another one.
    pub(crate) fn leader_addr(&self, range: u32) -> Option<String> {
        let leader = self.leader(range);
        if leader == self.cfg.id {
            return None;
        }
        self.peer_addr(leader)
    }
}

/// Tell every other node which ranges this node leads.
pub(crate) async fn announce_leads(ctx: Arc<Ctx>) {
    loop {
        let ranges: Vec<ipb::Led> = (0..ctx.cfg.all_ranges())
            .filter(|&r| ctx.leads(r))
            .map(|range| ipb::Led {
                range,
                node: ctx.cfg.id,
                term: ctx.status[range as usize].term.load(Ordering::Acquire),
                catalog_version: ctx.dbs[range as usize].catalog_version(),
                holders: ctx.holding(range),
                placed: ctx.status[range as usize].placed.load(Ordering::Relaxed),
            })
            // Still leading: or the term may be its successor's.
            .filter(|l| ctx.leads(l.range))
            .collect();
        if !ranges.is_empty() {
            let leads = ipb::Leads { ranges };
            // Here too: once another leads, no earlier leader counts.
            ctx.announced.hear(leads.clone());
            for p in ctx.peers.values() {
                p.send(PeerMsg::Leads(leads.clone()));
            }
            for (_, p) in ctx.book.snapshot().into_values() {
                p.send(PeerMsg::Leads(leads.clone()));
            }
        }
        // Whether it changed or the time was up.
        let _ = tokio::time::timeout(ANNOUNCE_EVERY, ctx.announced.changed.notified()).await;
    }
}

/// The slots of the nodes holding a range with these replicas: its voters',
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

    /// A node that lost its data holds the range once its new replica
    /// votes, whether or not the old one is out yet.
    // spec: R-WIRE-2
    #[test]
    fn a_node_copying_its_data_does_not_hold_the_range() {
        let new = 3 | 7 << zeta_replica::membership::SLOT_BITS;
        assert_eq!(holding(&[1, 2, 3], &[]), [1, 2, 3]);
        assert_eq!(holding(&[1, 2, 3], &[4]), [1, 2, 3]);
        assert_eq!(holding(&[1, 2, 3], &[new]), [1, 2]);
        assert_eq!(holding(&[1, 2, 3, new], &[]), [1, 2, 3]);
        assert_eq!(holding(&[1, 2, new], &[]), [1, 2, 3]);
    }

    fn led(range: u32, node: u64, term: u64) -> ipb::Leads {
        ipb::Leads {
            ranges: vec![ipb::Led {
                range,
                node,
                term,
                catalog_version: term,
                holders: vec![node],
                placed: term,
            }],
        }
    }

    /// The announcement of the latest term counts, whatever order they
    /// arrive in; one for a range there is not is left alone.
    // spec: R-WIRE-2
    #[test]
    fn the_latest_leader_counts() {
        let a = Announced::new(2);
        let now = Instant::now;
        assert_eq!((a.leader(1, now()), a.installed_version(1)), (0, 0));
        a.hear(led(1, 2, 5));
        a.hear(led(1, 3, 4));
        assert_eq!(a.leader(1, now()), 2);
        a.hear(led(1, 3, 6));
        assert_eq!((a.leader(1, now()), a.installed_version(1)), (3, 6));
        assert_eq!((a.holders(1), a.holders(0)), (vec![3], vec![]));
        a.hear(led(2, 3, 6));
        assert_eq!(a.leader(0, now()), 0);
        // It has not repeated it, and what is installed stays installed.
        let later = now() + ANNOUNCED_FOR;
        assert_eq!((a.leader(1, later), a.installed_version(1)), (0, 6));
        let mut behind = led(1, 2, 7);
        behind.ranges[0].catalog_version = 5;
        behind.ranges[0].placed = 0;
        a.hear(behind);
        assert_eq!((a.leader(1, now()), a.installed_version(1)), (2, 6));
        assert_eq!(a.placed(1), 6);
    }
}
