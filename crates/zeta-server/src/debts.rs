//! How far behind the storage of other nodes is, so that a leader paces
//! writes by what a quorum absorbs (R-LAT-4). A node's ranges share its
//! storage, so it reports once for all of them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use zeta_core::lsm::pace::Debt;
use zeta_proto::ipb;
use zeta_replica::membership::slot_of;

use crate::ctx::Ctx;
use crate::net::PeerMsg;

/// What each node last reported.
pub(crate) struct Debts {
    /// How long a report counts.
    fresh_for: Duration,
    /// By node, with when it was heard.
    nodes: Mutex<BTreeMap<u64, (Debt, Instant)>>,
}

impl Debts {
    pub(crate) fn new(fresh_for: Duration) -> Debts {
        Debts {
            fresh_for,
            nodes: Mutex::default(),
        }
    }

    /// Take in a report, unless its sender cannot be a node.
    pub(crate) fn hear(&self, d: &ipb::NodeDebt, now: Instant) {
        if d.node == 0 || slot_of(d.node) != d.node {
            return;
        }
        let debt = Debt {
            frozen: d.frozen as usize,
            max_frozen: d.max_frozen as usize,
            l0_runs: d.l0_runs as usize,
            log_unsynced: d.log_unsynced as usize,
            max_log_unsynced: d.max_log_unsynced as usize,
        };
        // Invariant: no code panics while holding this lock.
        let mut nodes = self.nodes.lock().expect("debts lock poisoned");
        nodes.insert(d.node, (debt, now));
    }

    /// The debt of each node that reported lately. What the others reported is
    /// dropped, which bounds the reports kept by the nodes there are.
    pub(crate) fn lately(&self, now: Instant) -> BTreeMap<u64, Debt> {
        // Invariant: no code panics while holding this lock.
        let mut nodes = self.nodes.lock().expect("debts lock poisoned");
        nodes.retain(|_, (_, at)| now.duration_since(*at) <= self.fresh_for);
        nodes.iter().map(|(n, (d, _))| (*n, *d)).collect()
    }
}

/// What node `node` reports of its debt.
fn report(node: u64, d: Debt) -> ipb::NodeDebt {
    let n = |v: usize| u32::try_from(v).unwrap_or(u32::MAX);
    ipb::NodeDebt {
        node,
        frozen: n(d.frozen),
        max_frozen: n(d.max_frozen),
        l0_runs: n(d.l0_runs),
        log_unsynced: n(d.log_unsynced),
        max_log_unsynced: n(d.max_log_unsynced),
    }
}

/// Tell each node that leads a range held here how far behind this node's
/// storage is, once per heartbeat interval. Not once this node is removed:
/// then it acknowledges nothing, and no write waits for it.
pub(crate) async fn report_debt(ctx: Arc<Ctx>) {
    let every = ctx.cfg.tick * ctx.cfg.tuning.heartbeat_ticks as u32;
    loop {
        tokio::time::sleep(every).await;
        if ctx.removed.load(Ordering::Acquire) {
            continue;
        }
        let leaders: BTreeSet<u64> = ctx
            .leaders
            .iter()
            .map(|l| slot_of(l.load(Ordering::Acquire)))
            .filter(|&n| n != 0 && n != ctx.cfg.id)
            .collect();
        if leaders.is_empty() {
            continue;
        }
        let debt = report(ctx.cfg.id, ctx.storage_debt());
        let learned = ctx.book.snapshot();
        for node in leaders {
            let learned = learned.get(&node).map(|(_, p)| p);
            if let Some(p) = learned.or_else(|| ctx.peers.get(&node)) {
                p.send(PeerMsg::Debt(debt));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runs(l0_runs: usize) -> Debt {
        Debt {
            l0_runs,
            ..Default::default()
        }
    }

    /// Every part of a debt arrives as what it was, and only from a node.
    // spec: R-LAT-4
    #[test]
    fn a_report_says_what_the_debt_is() {
        let debts = Debts::new(Duration::from_secs(1));
        let now = Instant::now();
        let debt = Debt {
            frozen: 1,
            max_frozen: 2,
            l0_runs: 3,
            log_unsynced: 4,
            max_log_unsynced: 5,
        };
        debts.hear(&report(2, debt), now);
        debts.hear(&report(0, debt), now);
        let replica = 2 | 1 << zeta_replica::membership::SLOT_BITS;
        debts.hear(&report(replica, debt), now);
        assert_eq!(debts.lately(now), BTreeMap::from([(2, debt)]));
    }

    /// The last report of a node counts, and only for so long: a node that
    /// stopped reporting is neither healthy nor behind.
    // spec: R-LAT-4
    #[test]
    fn a_report_counts_until_the_next_or_until_it_is_old() {
        let debts = Debts::new(Duration::from_secs(1));
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let known = |ms| -> Vec<(u64, usize)> {
            let nodes = debts.lately(at(ms));
            nodes.iter().map(|(n, d)| (*n, d.l0_runs)).collect()
        };
        assert_eq!(known(0), []);
        debts.hear(&report(2, runs(7)), at(0));
        debts.hear(&report(3, runs(1)), at(100));
        assert_eq!(known(200), [(2, 7), (3, 1)]);
        debts.hear(&report(2, runs(9)), at(800));
        assert_eq!(known(1100), [(2, 9), (3, 1)]);
        assert_eq!(known(1101), [(2, 9)]);
        assert_eq!(known(1801), []);
        assert!(debts.nodes.lock().unwrap().is_empty());
    }

    /// In a running cluster each node that leads hears from the nodes that
    /// follow it, and paces by what they report; with too few of them left it
    /// no longer claims to know.
    // spec: R-LAT-4
    #[tokio::test(flavor = "multi_thread")]
    async fn leaders_hear_from_their_followers() {
        use crate::{Config, Server};
        let ports: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers: BTreeMap<u64, String> = (1..=3)
            .zip(&ports)
            .map(|(id, l)| (id, l.local_addr().unwrap().to_string()))
            .collect();
        drop(ports);
        let dir = std::env::temp_dir().join(format!("zeta-debts-{}", std::process::id()));
        // All at once: the founders wait for each other.
        let mut starting = Vec::new();
        for id in 1..=3 {
            let cfg = Config {
                id,
                listen: peers[&id].parse().unwrap(),
                peers: peers.clone(),
                data: dir.join(format!("n{id}")),
                tick: Duration::from_millis(10),
                ranges: 6,
                ..Config::default()
            };
            starting.push((id, tokio::spawn(Server::start(cfg))));
        }
        let mut nodes = BTreeMap::new();
        for (id, s) in starting {
            nodes.insert(id, s.await.unwrap().unwrap());
        }
        let paces = |s: &Server| {
            let threads = s.ctx.quorum_debt.iter();
            threads.filter_map(|d| *d.lock().unwrap()).next().is_some()
        };
        let heard = |s: &Server| -> Vec<u64> {
            let nodes = s.ctx.debts.lately(Instant::now());
            nodes.into_keys().collect()
        };
        let wait = async |what: &str, done: &dyn Fn() -> bool| {
            for _ in 0..1000 {
                if done() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("never: {what}");
        };
        // Leaders spread over the nodes (R-PART-3), so each hears from both.
        wait("every node hears from both others", &|| {
            nodes.iter().all(|(id, s)| {
                let others: Vec<u64> = (1..=3).filter(|n| n != id).collect();
                heard(s) == others && paces(s)
            })
        })
        .await;
        nodes.remove(&3).unwrap().kill();
        wait("a quorum of two is enough", &|| {
            nodes.values().any(|s| heard(s).len() == 1 && paces(s))
        })
        .await;
        nodes.remove(&2).unwrap().kill();
        wait("a node alone knows of nobody", &|| {
            heard(&nodes[&1]).is_empty() && !paces(&nodes[&1])
        })
        .await;
        nodes.remove(&1).unwrap().kill();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
