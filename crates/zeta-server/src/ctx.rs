//! What every request and background task of a node shares.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;
use zeta_core::hlc::Hlc;
use zeta_core::lsm::pace::{Debt, Pacer};
use zeta_core::{Directory, PlacedReplica, layout};
use zeta_proto::ipb;
use zeta_replica::intake::Admission;
use zeta_replica::log::LogWriter as _;
use zeta_replica::membership::slot_of;

use crate::config::Config;
use crate::datadir::Recovery;
use crate::debts::Debts;
use crate::export::Exporter;
use crate::groups::Groups;
use crate::join::Founding;
use crate::leads::Announced;
use crate::logs::Limiter;
use crate::net::{Peer, spawn_peer};
use crate::queue::Router;
use crate::read::strong_read;
use crate::{forward, logwriter, metrics, vfs};

pub(crate) struct Ctx {
    /// The state of each group that this node knows of, and its lease.
    pub(crate) dbs: Arc<Groups>,
    /// Client requests being worked on, at most `input_queue` (R-LAT-2).
    pub(crate) requests: AtomicUsize,
    /// Client connections that may still be opened.
    pub(crate) client_conns: Arc<Semaphore>,
    /// Turns to wait for the disk (`request::MAX_DISK_READS`).
    pub(crate) disk_reads: Arc<Semaphore>,
    /// Turns to coordinate a transaction across groups
    /// (`order::MAX_COORDINATED`).
    pub(crate) coordinating: Semaphore,
    /// What the keyspaces are used for.
    pub(crate) usage: crate::usage::Usage,
    /// Requests waiting for ordered groups.
    pub(crate) order: Arc<crate::order::Clients>,
    /// Change feed pages being read (R-CDC-6).
    pub(crate) feed_reads: AtomicU64,
    /// Places for requests that wait for a change feed to have something
    /// ([`Config::max_feed_waits`]).
    pub(crate) feed_waits: Semaphore,
    pub(crate) input: Router,
    pub(crate) admission: Arc<Admission>,
    /// Paces writes to what storage absorbs (R-LAT-4), from `epoch`.
    pub(crate) pacer: Pacer,
    pub(crate) epoch: Instant,
    /// The id of each group's leader as this node's replica of it knows,
    /// 0 if none. See [`Ctx::leads`] and [`Ctx::leader`].
    pub(crate) leaders: Arc<Vec<AtomicU64>>,
    /// What the groups' leaders announce.
    pub(crate) announced: Arc<Announced>,
    /// What other nodes report of their storage debt.
    pub(crate) debts: Arc<Debts>,
    /// The storage debt of the followers commits wait for: the worst over
    /// the groups this node leads, one slot per replica thread. The pacer
    /// takes the worst slot, as there is one engine and one pacer.
    pub(crate) quorum_debt: Arc<Vec<std::sync::Mutex<Option<Debt>>>>,
    /// Connections to peers for requests this node forwards.
    pub(crate) forwarder: forward::Forwarder,
    /// Request metrics for the admin endpoint (R-OBS-1).
    pub(crate) metrics: metrics::Metrics,
    pub(crate) gauges: Arc<metrics::Gauges>,
    /// The directories of the data and of the log, which may be the same,
    /// and what was done in each.
    pub(crate) disks: [(&'static str, Arc<vfs::Disk>); 2],
    /// Each group's replication state, as its replica thread last
    /// published it (R-OBS-3).
    pub(crate) status: Arc<Vec<metrics::GroupStatus>>,
    /// Set once the node has caught up since it started (R-K8S-5).
    pub(crate) caught_up: AtomicBool,
    /// This node learned from the meta group's leader that it was
    /// removed (R-REPL-4b).
    pub(crate) removed: Arc<AtomicBool>,
    /// The change feed retention its leaders propose with, shortened while
    /// deletions take more than they may (R-CDC-5).
    pub(crate) cdc_retention: Arc<AtomicU64>,
    /// About how much all deletions kept on the node take.
    pub(crate) deletion_bytes: AtomicU64,
    /// How many seconds ago the oldest of them was made.
    pub(crate) deletion_age: AtomicU64,
    /// When the server started, also as milliseconds of wall-clock time.
    pub(crate) started: Instant,
    pub(crate) started_ms: u64,
    /// This node's replica id ([`slot_of`]).
    pub(crate) id: u64,
    /// The node's clock (R-TXN-7).
    pub(crate) hlc: Arc<Hlc>,
    /// The newest replica id each slot announced while joining (E-0114):
    /// what the leaders move their groups' members towards.
    pub(crate) members: Members,
    /// Latched once the cluster has formed ([`Ctx::formed`]).
    pub(crate) formed: AtomicBool,
    /// The log writer, for how far the disk lags (R-STOR-3).
    pub(crate) log: Arc<logwriter::ThreadWriter>,
    /// `Ack::Memory`: how many groups are still recovering from an
    /// unclean stop; such a node is not ready (E-0189).
    pub(crate) recovery: Option<Arc<Recovery>>,
    /// What the node founded the cluster with, if it did.
    pub(crate) founding: Founding,
    pub(crate) book: Arc<PeerBook>,
    /// The link to each peer this node started with, by slot; the rest are
    /// in `book`.
    pub(crate) peers: BTreeMap<u64, Peer>,
    /// For the log line of a slow request.
    pub(crate) slow_log: Limiter,
    /// Sends traces to a collector, if there is one (R-OBS-6).
    pub(crate) exporter: Option<Arc<Exporter>>,
    pub(crate) cfg: Config,
}

/// Each slot's newest joining replica, as its probes announced it, and
/// when; at most one entry per slot.
pub(crate) type Members = Arc<std::sync::Mutex<BTreeMap<u64, (u64, Instant)>>>;

/// Peers this node learned of after it started: nodes added to a grown
/// cluster, which announce their addresses (E-0114). The peers this node
/// started with are not here. One entry per slot, at most
/// [`MAX_LEARNED_PEERS`]; a slot that announces another address is
/// reconnected there.
#[derive(Default)]
pub(crate) struct PeerBook {
    /// Bumped on each change: replica threads copy the book only then.
    pub(crate) generation: AtomicU64,
    peers: std::sync::Mutex<BTreeMap<u64, (String, Peer)>>,
}

impl PeerBook {
    /// Connect to a slot's address, unless it is known already. Runs on
    /// the server's runtime.
    fn learn(&self, slot: u64, addr: &str, ctx: &Ctx) {
        // Invariant: no code panics while holding this lock.
        let mut peers = self.peers.lock().expect("peer book lock poisoned");
        match peers.get(&slot) {
            Some((a, _)) if a == addr => return,
            None if peers.len() >= MAX_LEARNED_PEERS => return,
            _ => {}
        }
        tracing::info!(node = slot, addr = %addr, "learned a peer's address");
        peers.insert(
            slot,
            (
                addr.to_string(),
                spawn_peer(
                    slot,
                    addr.to_string(),
                    ctx.hlc.clone(),
                    ctx.gauges.clone(),
                    ctx.announced.clone(),
                ),
            ),
        );
        self.generation.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn addr(&self, slot: u64) -> Option<String> {
        // Invariant: no code panics while holding this lock.
        let peers = self.peers.lock().expect("peer book lock poisoned");
        peers.get(&slot).map(|(a, _)| a.clone())
    }

    fn peer(&self, slot: u64) -> Option<Peer> {
        // Invariant: no code panics while holding this lock.
        let peers = self.peers.lock().expect("peer book lock poisoned");
        peers.get(&slot).map(|(_, p)| p.clone())
    }

    pub(crate) fn snapshot(&self) -> BTreeMap<u64, (String, Peer)> {
        // Invariant: no code panics while holding this lock.
        self.peers.lock().expect("peer book lock poisoned").clone()
    }
}

impl Ctx {
    /// `Ack::Memory`: whether a group is still recovering from an unclean
    /// stop.
    pub(crate) fn recovering(&self) -> bool {
        self.recovery.as_ref().is_some_and(|r| r.any())
    }

    /// `Ack::Memory`: how many groups are still recovering; 0 otherwise.
    pub(crate) fn recovering_groups(&self) -> u64 {
        self.recovery
            .as_ref()
            .map_or(0, |r| r.recovering.load(Ordering::Acquire))
    }

    /// How far this node's storage and log are behind, for write pacing
    /// (R-LAT-4).
    pub(crate) fn storage_debt(&self) -> Debt {
        // One engine holds every group.
        let mut debt = self.dbs[layout::META_GROUP as usize].storage_debt();
        let (lag, max) = self.log.lag();
        debt.log_unsynced = lag as usize;
        debt.max_log_unsynced = max as usize;
        debt
    }

    /// The group holding keyspace `name`, as this node's replica of the
    /// meta group's directory says (R-PART-6). One that this node is just about
    /// to open does not count yet.
    pub(crate) fn locate(&self, name: &str) -> Option<u32> {
        let group = self.dbs[layout::META_GROUP as usize].locate(name).ok();
        group.filter(|g| *g < self.dbs.count())
    }

    /// The groups that are to have a leader: one that was only just decided on
    /// may not have it yet. Without a table, all that the cluster is founded with.
    pub(crate) fn begun(&self) -> impl Iterator<Item = u32> {
        let table = self.dbs[layout::META_GROUP as usize].placement();
        let begun = move |g: &u32| match table.groups.get(g) {
            Some(p) => p.done > 0,
            None => *g == layout::META_GROUP || table.version == 0,
        };
        (0..self.dbs.count()).filter(begun)
    }

    /// The number of keyspace `name`'s shard.
    pub(crate) fn shard(&self, name: &str) -> Option<u32> {
        let dir = self.dbs[layout::META_GROUP as usize].directory();
        Some(dir.keyspaces.get(name).ok()?.id)
    }

    /// Whether keyspace `name` of directory `dir` is in place in its group:
    /// this node's replica holds its definition, or the group's leader
    /// announced that it does.
    pub(crate) fn installed(&self, dir: &Directory, name: &str) -> bool {
        let Ok(def) = dir.keyspaces.get(name) else {
            return true;
        };
        let db = self.dbs.get(def.group as usize);
        db.is_some_and(|db| db.catalog().by_name.get(name) == Some(def))
            || self.announced.installed_version(def.group) >= dir.version
    }

    /// Nanoseconds since `epoch`, the clock of the read gates, of writes on
    /// their way in and of the admin endpoint.
    pub(crate) fn started_ns(&self) -> u64 {
        self.since_epoch(Instant::now())
    }

    /// `at` on that clock; 0 if it was before `epoch`.
    pub(crate) fn since_epoch(&self, at: Instant) -> u64 {
        at.duration_since(self.epoch).as_nanos() as u64
    }

    /// Whether the cluster this node belongs to has formed: it joined one,
    /// or some group is past the term it was created in, so a quorum of
    /// founders ran and some replica may have voted. A node with empty
    /// data that founded it now could be one that voted and forgot it, so
    /// it must join instead (E-0114). Latched, and set at start from the
    /// node's data, so a node that has just restarted never answers that
    /// the cluster is still forming.
    fn formed(&self) -> bool {
        if self.formed.load(Ordering::Relaxed) {
            return true;
        }
        let formed = self
            .status
            .iter()
            .any(|s| s.term.load(Ordering::Relaxed) > zeta_replica::log::INIT_TERM);
        if formed {
            self.formed.store(true, Ordering::Relaxed);
        }
        formed
    }

    /// The link to another node, whether it was there when this one started or
    /// joined since.
    pub(crate) fn peer(&self, slot: u64) -> Option<Peer> {
        let known = self.peers.get(&slot).cloned();
        known.or_else(|| self.book.peer(slot))
    }

    /// A slot's address: from the configuration, or as it announced it.
    pub(crate) fn peer_addr(&self, slot: u64) -> Option<String> {
        match self.cfg.peers.get(&slot) {
            Some(a) => Some(a.clone()),
            None => self.book.addr(slot),
        }
    }

    /// Answer a peer's probe, noting a joining replica's id, and its
    /// address if this node did not start with it.
    /// It is `removed` if it [is out for good](Ctx::is_gone).
    pub(crate) fn probe_reply(&self, p: &ipb::PeerProbe, removed: bool) -> ipb::PeerProbeReply {
        // Only a replica that joined announces itself, never one of
        // incarnation 0, which only founding creates.
        if p.joining
            && p.slot != 0
            && p.slot == slot_of(p.slot)
            && slot_of(p.id) == p.slot
            && p.id != p.slot
        {
            if p.slot != self.cfg.id && !p.addr.is_empty() && !self.cfg.peers.contains_key(&p.slot)
            {
                self.book.learn(p.slot, &p.addr, self);
            }
            // Invariant: no code panics while holding this lock.
            self.members
                .lock()
                .expect("members lock poisoned")
                .insert(p.slot, (p.id, Instant::now()));
        }
        let state = if self.formed() {
            ipb::peer_probe_reply::State::Formed
        } else {
            ipb::peer_probe_reply::State::Founding
        };
        self.founding.reply(state, self.id, removed)
    }

    /// Whether the node that asks is out of the cluster for good, as only the
    /// meta group's leader can say, by a strong read: that group is rid of it, and either the node is still removed, or it was a founder, which
    /// never announces itself and so could not come back. Until then admitting
    /// it takes its removal back, data and all (R-REPL-4b).
    pub(crate) async fn is_gone(&self, p: &ipb::PeerProbe) -> bool {
        let meta = &self.status[layout::META_GROUP as usize];
        let gone = || {
            // Invariant: no code panics while holding this lock.
            let members = meta.members.lock().expect("members lock poisoned");
            let member = members.0.contains(&p.id) || members.1.contains(&p.id);
            !member && (self.is_out(p.slot) || p.id == p.slot)
        };
        if !self.leads(layout::META_GROUP) || !gone() {
            return false;
        }
        let by = Instant::now() + Duration::from_millis(500);
        let read = strong_read(self, by, || Ok(gone()));
        read.await.unwrap_or(false)
    }

    /// Whether node `slot` was removed and no group has a replica on it any
    /// more, by this node's copy of the meta group (R-REPL-4b).
    pub(crate) fn is_out(&self, slot: u64) -> bool {
        self.dbs[layout::META_GROUP as usize]
            .nodes_out()
            .contains(&slot)
    }

    /// A group this node is still to become a settled member of. In the meta
    /// group, which every node holds: a voter or a learner, and the only replica
    /// of its slot, so that it has replaced whatever replica it succeeds. In
    /// any other, only if this node lost a replica of it: the table of
    /// placements names that one (R-PART-7) until the group has another in its
    /// place. A replica the node is to take over from another does not count:
    /// that one stays until this one votes.
    pub(crate) fn unsettled(&self) -> Option<u32> {
        let settled = |r: u32| self.status[r as usize].member.load(Ordering::Relaxed) == 1;
        if !settled(layout::META_GROUP) {
            return Some(layout::META_GROUP);
        }
        let table = self.dbs[layout::META_GROUP as usize].placement();
        let lost = |r: &PlacedReplica| slot_of(r.id) == self.cfg.id && r.node != self.id;
        let mut groups = table.groups.iter();
        groups
            .find(|(_, p)| p.all().any(lost))
            .map(|(group, _)| *group)
    }

    /// Whether this node's replica is a member of the group.
    pub(crate) fn is_member(&self, group: u32) -> bool {
        // Invariant: no code panics while holding this lock.
        let members = &self.status[group as usize].members;
        // A replica knows its group's members once it is one.
        !members.lock().expect("members lock poisoned").0.is_empty()
    }
}

/// At most this many peers learned after the start (E-0114).
const MAX_LEARNED_PEERS: usize = 256;
