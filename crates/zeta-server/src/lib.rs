//! The Zeta server: one node of a cluster of groups, each its own Raft
//! group, all fixed when the cluster is created, on as many nodes as the
//! replication factor says. The meta group is on every node.
//!
//! A request's way through the node (ARCHITECTURE §3):
//! 1. A connection's task (`net`) reads its frame and starts a task for
//!    it. Clients and the other nodes use the same port. A node works on a
//!    limited number of requests at once and refuses the next with
//!    `Overloaded` (R-LAT-2).
//! 2. That task (`request`) finds the group of its keyspace. If another
//!    node leads it, the request is forwarded there (`forward`, R-WIRE-2)
//!    or, if it asks for that, answered `NotLeader`. A transaction over
//!    several groups is coordinated here (`order`).
//! 3. A read runs on the same task against a snapshot, once the leader's
//!    lease or a quorum allows it (`read`, R-HA-2).
//! 4. A write waits until storage can take it (R-LAT-4), then enters the
//!    input queue of its group's replica thread (`queue`).
//! 5. The replica thread (`driver`) proposes waiting writes as one log
//!    entry, ticks Raft, sends its messages to the peers, and hands each
//!    result back to the task waiting for it. A write whose deadline has
//!    passed is dropped, not proposed (R-API-3).
//!
//! Every queue is bounded. Raft messages have room of their own in the
//! input queue, so client overload cannot starve heartbeats and cause
//! elections; a full queue to a peer drops messages, which Raft tolerates.
//!
//! Starting a node is in `datadir` (whose data is this?) and `join` (does
//! the cluster exist yet?); what it does now and then is in `tasks`.

mod admin;
mod config;
mod cores;
mod ctx;
mod datadir;
mod debts;
mod direct;
mod driver;
mod export;
mod forward;
mod groups;
mod join;
mod leads;
mod logs;
mod logwriter;
mod metrics;
mod net;
mod order;
#[cfg(test)]
#[path = "../tests/ports/mod.rs"]
mod ports;
mod process;
mod prometheus;
mod queue;
mod read;
mod request;
mod tasks;
mod trace;
mod usage;
pub mod vfs;
pub mod zone;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, mpsc as smpsc};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use zeta_core::lsm::pace::Pacer;
use zeta_core::{Error, layout};
use zeta_replica::ReplicaConfig;
use zeta_replica::intake::Admission;
use zeta_replica::membership::{Members, founding_members};
use zeta_replica::order::MAX_GROUPS;
use zeta_replica::store::Store;

use crate::ctx::Ctx;
use crate::datadir::{
    CleanStop, REMOVED_FILE, check_log_dir, forgetful, pair_log_dir, removed_error,
};
use crate::debts::{Debts, report_debt};
use crate::export::Exporter;
use crate::groups::{Groups, last_group};
use crate::join::{Identity, announce, identity};
use crate::leads::{Announced, announce_leads};
use crate::logs::Limiter;
use crate::net::{accept_connections, spawn_peer};
use crate::queue::{Input, RAFT_HEADROOM, Router, Wakers};
use crate::tasks::{check_removed, limit_deletions, report_location};

pub use config::{Config, parse_duration, parse_size, stateful_set_peers};
pub use zeta_replica::membership::{SLOT_BITS, slot_of};
pub use zeta_replica::{Ack, Tuning};

/// A running server.
pub struct Server {
    pub addr: SocketAddr,
    /// The admin endpoint's address (R-WIRE-3), if it has one.
    pub admin_addr: Option<SocketAddr>,
    admin: Option<tokio::task::JoinHandle<()>>,
    accept: tokio::task::JoinHandle<()>,
    input: Router,
    exporter: Option<Arc<Exporter>>,
    /// The way to wake the replica threads ([`Wakers`]); it lives as long as
    /// the server.
    _wake: Arc<Vec<smpsc::SyncSender<Input>>>,
    ctx: Arc<Ctx>,
    id: u64,
    announce: Option<tokio::task::JoinHandle<()>>,
    location_report: Option<tokio::task::JoinHandle<()>>,
    removal_check: Option<tokio::task::JoinHandle<()>>,
    leads: tokio::task::JoinHandle<()>,
    debt_report: tokio::task::JoinHandle<()>,
    deletions: tokio::task::JoinHandle<()>,
    order_watch: tokio::task::JoinHandle<()>,
    /// `Ack::Memory`: what a graceful stop needs to leave the log durable
    /// and say so.
    clean_stop: Option<CleanStop>,
}

/// Replica threads for the groups that begin later: with one group for each
/// node, a node holds about as many as the replication factor says.
const ROOM_TO_GROW: usize = 8;

/// Milliseconds of wall-clock time.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn unavailable(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(e.to_string())
}

impl Server {
    /// Open the node's data, start the replica thread and accept
    /// connections.
    pub async fn start(cfg: Config) -> Result<Server, Error> {
        cfg.check()?;
        check_log_dir(&cfg)?;
        pair_log_dir(&cfg)?;
        if cfg.data.join(REMOVED_FILE).exists() {
            return Err(removed_error(cfg.id));
        }
        // One for the log even in the same directory, so that each counts
        // and times its own work (R-OBS-1).
        let vfs = Arc::new(vfs::DirVfs::open(&cfg.data).map_err(unavailable)?);
        let log_dir = cfg.log_dir.as_ref().unwrap_or(&cfg.data);
        let log_vfs = Arc::new(vfs::DirVfs::open(log_dir).map_err(unavailable)?);
        let disks = [
            ("data", vfs.disk().clone()),
            ("log", log_vfs.disk().clone()),
        ];
        // Peers ask a node with empty data whether a cluster exists before
        // it decides to found one: listen first (E-0114).
        let listener = TcpListener::bind(cfg.listen).await.map_err(unavailable)?;
        let addr = listener.local_addr().map_err(unavailable)?;
        let Identity { id, founding } = identity(&cfg, &listener).await?;
        // A node that founds the cluster creates its groups with their
        // first members. One that joins has the meta group alone, without
        // members, and waits to be added (R-REPL-4).
        let first: Vec<_> = if id == cfg.id {
            let founded = |r| founding_members(r, &founding.slots, founding.factor);
            (0..founding.groups).map(|r| (r, founded(r))).collect()
        } else {
            vec![(layout::META_GROUP, Members::default())]
        };
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        // Replica threads, each driving a share of the groups: as many as
        // the node has cores (its CPU quota, in a container), but no more
        // than it is likely to have groups, as each takes some memory.
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get() as u32);
        let threads = match cfg.replica_threads {
            0 => cores.min(first.len().max(ROOM_TO_GROW) as u32),
            n => n,
        };
        let (txs, rxs): (Vec<_>, Vec<_>) = (0..threads)
            .map(|_| smpsc::sync_channel(cfg.input_queue + RAFT_HEADROOM))
            .unzip();
        let input = Router(txs);
        let wake_tx = Arc::new(input.0.clone());
        let wakers = Arc::new(Wakers::new(&wake_tx));
        let (ack, recovery) = match cfg.ack {
            Ack::Disk => (Ack::Disk, None),
            Ack::Memory { .. } => {
                let (forgetful, recovery) = forgetful(&cfg)?;
                (Ack::Memory { forgetful }, Some(recovery))
            }
        };
        let in_memory = ack != Ack::Disk;
        let data_dir = cfg.data.clone();
        let wake = wakers.clone();
        let writer = logwriter::ThreadWriter::spawn(in_memory, move |done| wake.durable(done))
            .map_err(unavailable)?;
        // The node's clock for commit timestamps (R-TXN-7): the system
        // clock, in milliseconds.
        let hlc = Arc::new(zeta_core::hlc::Hlc::new(Arc::new(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64)
        })));
        let mut tuning = cfg.tuning.clone();
        let uncommitted = tuning.max_uncommitted_bytes as usize;
        tuning.max_uncommitted_bytes = cfg.request_budget(uncommitted) as u64;
        let store = Store::open(
            &ReplicaConfig {
                id,
                members: Members::default(), // Each group's own.
                db: cfg.db.clone(),
                tuning,
                seed,
                record_applied: false,
                hlc: hlc.clone(),
                ack,
            },
            &first,
            vfs,
            log_vfs,
            writer.clone(),
        )
        .map_err(|e| Error::Storage(e.to_string()))?;
        // Those it was founded with, then those that began since.
        let dbs = Arc::new(Groups::new());
        let open = |last| {
            let opened = dbs.open(&store, last, recovery.as_deref());
            opened.map_err(|e| Error::Storage(e.to_string()))
        };
        open(first.len() as u32 - 1)?;
        open(last_group(&dbs[layout::META_GROUP as usize].placement()))?;
        // Each group's voters come from its log once it exists (E-0110):
        // the arguments only say how to reach them, by slot.
        let stored = store
            .replica(0)
            // Invariant: the store opened every group asked for.
            .expect("group 0 is open")
            .conf();
        let stored = [stored.0, stored.1].concat();
        for &v in &stored {
            if v != id && !cfg.peers.contains_key(&slot_of(v)) {
                tracing::warn!(
                    replica = v,
                    node = slot_of(v),
                    "a member has no address: this node cannot reach it"
                );
            }
        }
        let single = stored == [id] && cfg.peers.len() <= 1;
        let formed = id != slot_of(id)
            || (0..dbs.count()).any(|r| {
                store
                    .replica(r)
                    // Invariant: the store opened every group asked for.
                    .expect("every group is open")
                    .term()
                    > zeta_replica::log::INIT_TERM
            });
        // The clock of read gates and the pacer.
        let epoch = Instant::now();
        let gauges = Arc::new(metrics::Gauges::new(threads as usize));
        let announced = Arc::new(Announced::new());
        let mut peer_tx = BTreeMap::new();
        for (&id, a) in &cfg.peers {
            if id != cfg.id {
                peer_tx.insert(
                    id,
                    spawn_peer(
                        id,
                        a.clone(),
                        hlc.clone(),
                        gauges.clone(),
                        announced.clone(),
                    ),
                );
            }
        }
        // `Config::check` refused an address that is none.
        let collector = cfg.trace_collector.as_deref();
        let collector = collector.and_then(|c| export::endpoint(c).ok());
        let exporter = collector
            .map(|c| Exporter::start(&c, &cfg))
            .transpose()
            .map_err(|e| Error::InvalidArgument(format!("cannot export traces: {e}")))?
            .map(Arc::new);
        let leaders: Arc<Vec<_>> = Arc::new((0..MAX_GROUPS).map(|_| AtomicU64::new(0)).collect());
        let ctx = Arc::new(Ctx {
            requests: AtomicUsize::new(0),
            client_conns: Arc::new(Semaphore::new(cfg.max_client_conns)),
            disk_reads: Arc::new(Semaphore::new(request::MAX_DISK_READS)),
            coordinating: Semaphore::new(order::MAX_COORDINATED),
            usage: usage::Usage::new(),
            order: Arc::new(crate::order::Clients::new(cfg.id)),
            feed_reads: AtomicU64::new(0),
            feed_waits: Semaphore::new(cfg.max_feed_waits()),
            hlc,
            dbs,
            input: input.clone(),
            admission: Arc::new(Admission::new(
                cfg.input_queue,
                cfg.request_budget(cfg.max_queued_bytes),
            )),
            pacer: Pacer::new(),
            epoch,
            leaders,
            announced,
            debts: Arc::new(Debts::new(cfg.tick * cfg.tuning.election_ticks as u32)),
            quorum_debt: Arc::new((0..threads).map(|_| Default::default()).collect()),
            forwarder: forward::Forwarder::new(gauges.clone()),
            metrics: metrics::Metrics::default(),
            gauges: gauges.clone(),
            disks,
            status: Arc::new((0..MAX_GROUPS).map(|_| Default::default()).collect()),
            caught_up: AtomicBool::new(false),
            removed: Arc::new(AtomicBool::new(false)),
            cdc_retention: Arc::new(AtomicU64::new(cfg.retention_ms())),
            deletion_bytes: AtomicU64::new(0),
            deletion_age: AtomicU64::new(0),
            started: Instant::now(),
            started_ms: now_ms(),
            id,
            members: Arc::default(),
            formed: AtomicBool::new(formed),
            log: writer.clone(),
            recovery: recovery.clone(),
            founding,
            book: Arc::default(),
            slow_log: Limiter::every(1),
            exporter: exporter.clone(),
            peers: peer_tx.clone(),
            cfg,
        });
        driver::spawn_threads(&ctx, store, rxs, &wakers, &peer_tx, single)?;
        // A joining node keeps telling its peers it is there until it is
        // settled in every group it is to hold (E-0114).
        let announce = (id != slot_of(id)).then(|| tokio::spawn(announce(ctx.clone())));
        // Every node asks its peers now and then whether it was removed:
        // one removed while down hears it from nobody else.
        let removal_check =
            (!ctx.cfg.peers.is_empty()).then(|| tokio::spawn(check_removed(ctx.clone())));
        let leads = tokio::spawn(announce_leads(ctx.clone()));
        let debt_report = tokio::spawn(report_debt(ctx.clone()));
        let deletions = tokio::spawn(limit_deletions(ctx.clone()));
        let order_watch = tokio::spawn(order::watch(ctx.clone()));
        let located = ctx.cfg.zone.is_some() || ctx.cfg.region.is_some();
        let location_report = located.then(|| tokio::spawn(report_location(ctx.clone())));
        let admin = match ctx.cfg.admin {
            Some(addr) => admin::listen(addr, ctx.clone()).await,
            None => None,
        };
        let accept = tokio::spawn(accept_connections(listener, ctx.clone()));
        let (admin, admin_addr) = admin.unzip();
        let clean_stop = recovery.map(|recovery| CleanStop {
            recovery,
            log: writer.clone(),
            dir: data_dir,
        });
        Ok(Server {
            clean_stop,
            addr,
            admin_addr,
            admin,
            accept,
            input,
            exporter,
            ctx,
            _wake: wake_tx,
            id,
            announce,
            location_report,
            removal_check,
            leads,
            debt_report,
            deletions,
            order_watch,
        })
    }

    /// This node's replica id: its slot, plus an incarnation if it joined
    /// an existing cluster with empty data (E-0114).
    pub fn id(&self) -> u64 {
        self.id
    }

    /// How many groups for keyspaces this node knows of, besides the meta
    /// group. None at first, if it joins.
    pub fn groups(&self) -> u32 {
        self.ctx.dbs.count() - 1
    }

    /// The number of the node leading a group as far as this node knows, 0
    /// if it does not.
    pub fn leader_of(&self, group: u32) -> u64 {
        if group < self.ctx.dbs.count() {
            self.ctx.leader(group)
        } else {
            0
        }
    }

    /// Stop gracefully: hand leadership to a follower first (R-HA-4).
    pub async fn stop(self) {
        let (tx, rx) = smpsc::channel();
        // Every replica thread acknowledges once it has handed off its own
        // groups, and then stops: wait for all of them, within one deadline.
        let threads = self.input.0.len();
        let mut stopped = false;
        if self.input.send(Input::Shutdown(tx)).is_ok() {
            stopped = tokio::task::spawn_blocking(move || {
                let deadline = Instant::now() + Duration::from_secs(5);
                (0..threads).all(|_| {
                    let left = deadline.saturating_duration_since(Instant::now());
                    rx.recv_timeout(left).is_ok()
                })
            })
            .await
            .unwrap_or(false);
        }
        if !stopped {
            tracing::warn!("the replica threads did not stop in time");
        }
        if let Some(c) = &self.clean_stop
            && stopped
        {
            c.finish().await;
        }
        if let Some(e) = self.exporter.clone() {
            let _ = tokio::task::spawn_blocking(move || e.stop()).await;
        }
        self.stop_tasks();
    }

    /// Stop the listeners, with their connections, and the background tasks.
    fn stop_tasks(&self) {
        let optional = [
            &self.admin,
            &self.announce,
            &self.location_report,
            &self.removal_check,
        ];
        for task in [
            &self.accept,
            &self.leads,
            &self.debt_report,
            &self.deletions,
            &self.order_watch,
        ]
        .into_iter()
        .chain(optional.into_iter().flatten())
        {
            task.abort();
        }
    }

    /// Stop abruptly, as in a crash: no hand-off.
    pub fn kill(self) {
        self.stop_tasks();
        let _ = self.input.send(Input::Kill);
    }
}

/// Report a storage failure that stops the node, and give the log writer a
/// moment to write it before the process aborts.
fn fatal(e: &dyn std::fmt::Display) {
    tracing::error!(error = %e, "fatal storage error");
    std::thread::sleep(Duration::from_millis(100));
}
