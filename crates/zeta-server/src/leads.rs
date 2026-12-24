//! Which node leads each range. A replica learns it from Raft; so that a
//! node without one knows too, each leader tells every node which ranges
//! it leads, on each change and once a second (R-WIRE-2, E-0256).

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use zeta_core::Error;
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
    /// This node leads another range, a range it leads installed
    /// keyspaces, or a link to a node came up: announce now.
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
                // A new leader may not have applied the last install yet.
                let known = last.as_ref().map_or(0, |(l, _)| l.catalog_version);
                led.catalog_version = led.catalog_version.max(known);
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

    /// The slots of the nodes with a voter of the range, and those with one
    /// its leader did not hear from, as it last announced.
    pub(crate) fn voting(&self, range: u32) -> (Vec<u64>, BTreeSet<u64>) {
        self.read(range, |led, _| {
            let silent: BTreeSet<u64> = led.silent.iter().copied().collect();
            let all = led.holders.iter().chain(&silent).copied();
            let all: BTreeSet<u64> = all.collect();
            (all.into_iter().collect(), silent)
        })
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

    /// The slots with a voter of the range that this node, its leader, has
    /// not heard from lately.
    fn silent(&self, range: u32) -> Vec<u64> {
        let s = &self.status[range as usize];
        // Invariant: no code panics while holding these locks.
        let voters = s.members.lock().expect("members lock poisoned").0.clone();
        let live = s.live.lock().expect("live lock poisoned");
        let silent = voters.iter().filter(|v| !live.contains(v));
        silent.map(|v| slot_of(*v)).collect()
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
                silent: ctx.silent(range),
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

/// Refuse to remove the nodes `remove` if a range with voters on the nodes
/// `holders` could not do without them (R-REPL-4b). It needs a leader, `led`, and a live
/// majority, now, or its members cannot change any more; and a live majority
/// of the nodes it keeps. `gone(slot)` is whether a node is removed, now or
/// before; `up` are the nodes whose voter is live. Who holds a range is unknown until a
/// leader of it announced so.
pub(crate) fn spares(
    range: u32,
    holders: &[u64],
    led: bool,
    remove: &[u64],
    gone: impl Fn(u64) -> bool,
    up: &BTreeSet<u64>,
) -> Result<(), Error> {
    if !holders.is_empty() && !holders.iter().any(|s| remove.contains(s)) {
        return Ok(());
    }
    let live = |of: &[u64]| of.iter().filter(|s| up.contains(s)).count();
    let left: Vec<u64> = holders.iter().copied().filter(|s| !gone(*s)).collect();
    let refused = if !led || live(holders) * 2 <= holders.len() {
        format!(
            "range {range} has no live leader, so most of its nodes may be down, \
             and removing one could lose it; try again once it has one"
        )
    } else if left.is_empty() {
        format!("that would remove every node that holds range {range}")
    } else if live(&left) * 2 <= left.len() {
        format!(
            "that would leave range {range} on {} live of {} nodes, not a majority",
            live(&left),
            left.len()
        )
    } else {
        return Ok(());
    };
    Err(Error::InvalidArgument(refused))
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

    /// Nodes 2 and 3 are down, or were just removed.
    // spec: R-REPL-4b
    #[test]
    fn a_removal_spares_a_live_majority_of_each_range() {
        let refused = |holders: &[u64], led, remove: &[u64], up: &[u64]| {
            let gone = |s: u64| remove.contains(&s) || s == 9;
            let up = up.iter().copied().collect();
            spares(1, holders, led, remove, gone, &up)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        };
        let none = "no live leader";
        assert_eq!(refused(&[2, 3, 4], true, &[2], &[1, 2, 3, 4]), "");
        // The dead one is what a range can do without.
        assert_eq!(refused(&[2, 3, 4], true, &[2], &[1, 3, 4]), "");
        assert!(refused(&[2, 3, 4], true, &[4], &[1, 3, 4]).contains("1 live of 2"));
        // Node 4 lost its disk and is still copying: its old voter counts.
        assert!(refused(&[2, 3, 4], true, &[2], &[1, 2, 3]).contains("1 live of 2"));
        // Its last leader is up, but leads no more: one of three is live.
        assert!(refused(&[2, 3, 4], false, &[2, 3], &[1, 4]).contains(none));
        assert!(refused(&[2, 3, 4], true, &[2, 3], &[1, 4]).contains(none));
        // That is nothing to a node that does not hold it.
        assert_eq!(refused(&[2, 3, 4], false, &[5], &[1, 4]), "");
        // Unless nobody said who does.
        assert!(refused(&[], false, &[5], &[1, 4]).contains(none));
        assert!(refused(&[2, 3], true, &[2, 3], &[1, 2, 3]).contains("every node"));
        // Node 9 was removed before, and is not out yet.
        assert!(refused(&[2, 9], true, &[2], &[1, 2, 9]).contains("every node"));
    }

    fn led(range: u32, node: u64, term: u64) -> ipb::Leads {
        ipb::Leads {
            ranges: vec![ipb::Led {
                range,
                node,
                term,
                catalog_version: term,
                holders: vec![node],
                silent: vec![node + 1],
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
        assert_eq!(a.voting(1), (vec![3, 4], [4].into()));
        a.hear(led(2, 3, 6));
        assert_eq!(a.leader(0, now()), 0);
        // It has not repeated it, and what is installed stays installed.
        let later = now() + ANNOUNCED_FOR;
        assert_eq!((a.leader(1, later), a.installed_version(1)), (0, 6));
        let mut behind = led(1, 2, 7);
        behind.ranges[0].catalog_version = 5;
        a.hear(behind);
        assert_eq!((a.leader(1, now()), a.installed_version(1)), (2, 6));
    }
}
