//! The Zeta server: one node of a cluster of ranges, each its own Raft
//! group, all fixed when the cluster is created, on as many nodes as the
//! replication factor says. The meta range is on every node.
//!
//! A request's way through the node (ARCHITECTURE §3):
//! 1. A connection's task (`net`) reads its frame and starts a task for
//!    it. Clients and the other nodes use the same port. A node works on a
//!    limited number of requests at once and refuses the next with
//!    `Overloaded` (R-LAT-2).
//! 2. That task (`request`) finds the range of its keyspace. If another
//!    node leads it, the request is forwarded there (`forward`, R-WIRE-2)
//!    or, if it asks for that, answered `NotLeader`. A transaction over
//!    several ranges is coordinated here (`cross`).
//! 3. A read runs on the same task against a snapshot, once the leader's
//!    lease or a quorum allows it (`read`, R-HA-2).
//! 4. A write waits until storage can take it (R-LAT-4), then enters the
//!    input queue of its range's replica thread (`queue`).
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
mod cross;
mod ctx;
mod datadir;
mod driver;
mod export;
mod forward;
mod join;
mod leads;
mod logs;
mod logwriter;
mod metrics;
mod net;
mod process;
mod prometheus;
mod queue;
mod read;
mod request;
mod tasks;
mod trace;
pub mod vfs;
pub mod zone;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc as smpsc};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use zeta_core::lsm::pace::Pacer;
use zeta_core::{Db, Error, layout};
use zeta_replica::ReplicaConfig;
use zeta_replica::membership::{Members, founding_members};
use zeta_replica::store::Store;

use crate::cross::sweep_stale;
use crate::ctx::Ctx;
use crate::datadir::{
    CleanStop, REMOVED_FILE, check_log_dir, check_ranges, forgetful, pair_log_dir, removed_error,
};
use crate::export::Exporter;
use crate::join::{Identity, announce, identity};
use crate::leads::{Announced, announce_leads};
use crate::logs::Limiter;
use crate::net::{accept_connections, spawn_peer};
use crate::queue::{Admission, Input, RAFT_HEADROOM, Router};
use crate::tasks::{check_removed, limit_deletions, report_zone};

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
    /// The log writer's way to wake the replica threads; it lives as long
    /// as the server.
    _wake: Arc<Vec<smpsc::SyncSender<Input>>>,
    ctx: Arc<Ctx>,
    id: u64,
    announce: Option<tokio::task::JoinHandle<()>>,
    zone_report: Option<tokio::task::JoinHandle<()>>,
    removal_check: Option<tokio::task::JoinHandle<()>>,
    leads: tokio::task::JoinHandle<()>,
    deletions: tokio::task::JoinHandle<()>,
    stale_sweep: tokio::task::JoinHandle<()>,
    /// `Ack::Memory`: what a graceful stop needs to leave the log durable
    /// and say so.
    clean_stop: Option<CleanStop>,
}

fn unavailable(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(e.to_string())
}

fn unknown_outcome() -> Error {
    unavailable("deadline passed; the write may or may not have been applied")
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
        check_ranges(&cfg)?;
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
        // A node that founds the cluster creates its ranges with their
        // first members; one that joins creates them with none, and waits to
        // be added (R-REPL-4).
        let founded = |r| {
            if id == cfg.id {
                founding_members(r, &founding.slots, founding.factor)
            } else {
                Members::default()
            }
        };
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        // Replica threads, each driving a share of the ranges: as many as
        // the node has cores (its CPU quota, in a container), and no more
        // than it has ranges.
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get() as u32);
        let threads = match cfg.replica_threads {
            0 => cores,
            n => n,
        }
        .clamp(1, cfg.all_ranges().max(1));
        let (txs, rxs): (Vec<_>, Vec<_>) = (0..threads)
            .map(|_| smpsc::sync_channel(cfg.input_queue + RAFT_HEADROOM))
            .unzip();
        let input = Router(txs);
        // The writer wakes the replica threads through their input queues,
        // at most one wake-up queued at a time each. It holds the senders
        // weakly, so the queues still disconnect once the server is gone.
        let wake_tx = Arc::new(input.0.clone());
        let wake = Arc::downgrade(&wake_tx);
        let wake_queued: Vec<Arc<AtomicBool>> = (0..threads)
            .map(|_| Arc::new(AtomicBool::new(false)))
            .collect();
        let queued = wake_queued.clone();
        let (ack, recovery) = match cfg.ack {
            Ack::Disk => (Ack::Disk, None),
            Ack::Memory { .. } => {
                let (forgetful, recovery) = forgetful(&cfg)?;
                (Ack::Memory { forgetful }, Some(recovery))
            }
        };
        let in_memory = ack != Ack::Disk;
        let data_dir = cfg.data.clone();
        let writer = logwriter::ThreadWriter::spawn(in_memory, move || {
            let Some(txs) = wake.upgrade() else {
                return;
            };
            for (tx, queued) in txs.iter().zip(&queued) {
                // A full queue means the replica thread runs anyway.
                if !queued.swap(true, Ordering::AcqRel) && tx.try_send(Input::Persisted).is_err() {
                    queued.store(false, Ordering::Release);
                }
            }
        })
        .map_err(unavailable)?;
        let ranges: Vec<_> = (0..cfg.all_ranges()).map(|r| (r, founded(r))).collect();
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
                members: Members::default(), // Each range's own.
                db: cfg.db.clone(),
                tuning,
                seed,
                record_applied: false,
                hlc: hlc.clone(),
                ack,
            },
            &ranges,
            vfs,
            log_vfs,
            writer.clone(),
        )
        .map_err(|e| Error::Storage(e.to_string()))?;
        // Each range's voters come from its log once it exists (E-0110):
        // the arguments only say how to reach them, by slot.
        let stored = store
            .replica(0)
            // Invariant: the store opened every range asked for.
            .expect("range 0 is open")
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
            || (0..cfg.all_ranges()).any(|r| {
                store
                    .replica(r)
                    // Invariant: the store opened every range asked for.
                    .expect("every range is open")
                    .term()
                    > zeta_replica::log::INIT_TERM
            });
        let (dbs, gates) = ranges
            .iter()
            .map(|&(r, _)| {
                // Invariant: the store opened every range asked for.
                let x = store.replica(r).expect("opened above");
                (x.db().clone(), x.read_gate())
            })
            .unzip();
        let dbs: Vec<Arc<Db>> = dbs;
        // A node removed from the cluster stays out (R-REPL-4b): it comes
        // back only with empty data, as a new replica, once admitted.
        let meta = &dbs[layout::META_RANGE as usize];
        if meta.nodes().get(&cfg.id).is_some_and(|n| n.removed) {
            return Err(removed_error(cfg.id));
        }
        // The clock of read gates and the pacer.
        let epoch = Instant::now();
        let gauges = Arc::new(metrics::Gauges::new(threads as usize));
        let announced = Arc::new(Announced::new(cfg.all_ranges()));
        let mut peer_tx = BTreeMap::new();
        for (&id, a) in &cfg.peers {
            if id != cfg.id {
                peer_tx.insert(
                    id,
                    spawn_peer(
                        id,
                        a.clone(),
                        cfg.all_ranges(),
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
            .map(|c| Exporter::start(&c, cfg.id, cfg.zone.as_deref()))
            .transpose()
            .map_err(|e| Error::InvalidArgument(format!("cannot export traces: {e}")))?
            .map(Arc::new);
        let leaders: Arc<Vec<_>> = Arc::new(ranges.iter().map(|_| AtomicU64::new(0)).collect());
        let ctx = Arc::new(Ctx {
            requests: AtomicUsize::new(0),
            client_conns: Arc::new(Semaphore::new(cfg.max_client_conns)),
            cross_recoveries: AtomicU64::new(0),
            feed_reads: AtomicU64::new(0),
            hlc,
            dbs,
            input: input.clone(),
            admission: Arc::new(Admission::new(cfg.request_budget(cfg.max_queued_bytes))),
            pacer: std::sync::Mutex::new(Pacer::new()),
            epoch,
            gates,
            leaders,
            announced,
            quorum_debt: Arc::new((0..threads).map(|_| Default::default()).collect()),
            forwarder: forward::Forwarder::new(cfg.all_ranges(), gauges.clone()),
            metrics: metrics::Metrics::default(),
            gauges: gauges.clone(),
            disks,
            status: Arc::new(ranges.iter().map(|_| Default::default()).collect()),
            caught_up: AtomicBool::new(false),
            removed: AtomicBool::new(false),
            cdc_retention: Arc::new(AtomicU64::new(cfg.retention_ms())),
            deletion_bytes: AtomicU64::new(0),
            deletion_age: AtomicU64::new(0),
            started: Instant::now(),
            started_ms: cross::now_ms(),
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
        driver::spawn_threads(&ctx, store, rxs, wake_queued, &peer_tx, single)?;
        // A joining node keeps telling its peers it is there until it is
        // settled in every range it is to hold (E-0114).
        let announce = (id != slot_of(id)).then(|| tokio::spawn(announce(ctx.clone())));
        // Every node asks its peers now and then whether it was removed:
        // one removed while down hears it from nobody else.
        let removal_check =
            (!ctx.cfg.peers.is_empty()).then(|| tokio::spawn(check_removed(ctx.clone())));
        let leads = tokio::spawn(announce_leads(ctx.clone()));
        let deletions = tokio::spawn(limit_deletions(ctx.clone()));
        let stale_sweep = tokio::spawn(sweep_stale(ctx.clone()));
        let zone_report = ctx
            .cfg
            .zone
            .clone()
            .map(|z| tokio::spawn(report_zone(ctx.clone(), z)));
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
            zone_report,
            removal_check,
            leads,
            deletions,
            stale_sweep,
        })
    }

    /// This node's replica id: its slot, plus an incarnation if it joined
    /// an existing cluster with empty data (E-0114).
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The number of the node leading a range as far as this node knows, 0
    /// if it does not.
    pub fn leader_of(&self, range: u32) -> u64 {
        if range < self.ctx.cfg.all_ranges() {
            self.ctx.leader(range)
        } else {
            0
        }
    }

    /// Stop gracefully: hand leadership to a follower first (R-HA-4).
    pub async fn stop(self) {
        let (tx, rx) = smpsc::channel();
        // Every replica thread acknowledges once it has handed off its own
        // ranges, and then stops: wait for all of them, within one deadline.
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
            &self.zone_report,
            &self.removal_check,
        ];
        for task in [
            &self.accept,
            &self.leads,
            &self.deletions,
            &self.stale_sweep,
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
