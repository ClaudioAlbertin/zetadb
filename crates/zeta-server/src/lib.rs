//! The Zeta server: one node of a cluster of ranges, each its own Raft
//! group, all fixed when the cluster is created. Every node holds a
//! replica of every range.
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
mod forward;
mod join;
mod logwriter;
mod metrics;
mod net;
mod queue;
mod read;
mod request;
mod tasks;
pub mod vfs;
pub mod zone;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc as smpsc};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use zeta_core::lsm::pace::Pacer;
use zeta_core::{Db, Error, layout};
use zeta_proto::MAX_FRAME_BODY;
use zeta_replica::ReplicaConfig;
use zeta_replica::store::Store;

use crate::config::retention_ms;
use crate::cross::sweep_stale;
use crate::ctx::{Ctx, Members, PeerBook};
use crate::datadir::{
    CleanStop, REMOVED_FILE, check_log_dir, check_ranges, forgetful, pair_log_dir, removed_error,
};
use crate::driver::Driver;
use crate::join::{announce, identity};
use crate::net::{MAX_PEER_FRAME, handle_conn, spawn_peer};
use crate::queue::{Admission, Input, RAFT_HEADROOM, Router};
use crate::tasks::{cdc_disk_budget, check_removed, report_zone};

pub use config::{Config, parse_duration, stateful_set_peers};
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
    /// The log writer's way to wake the replica threads; it lives as long
    /// as the server.
    _wake: Arc<Vec<smpsc::SyncSender<Input>>>,
    leaders: Arc<Vec<AtomicU64>>,
    id: u64,
    announce: Option<tokio::task::JoinHandle<()>>,
    zone_report: Option<tokio::task::JoinHandle<()>>,
    removal_check: Option<tokio::task::JoinHandle<()>>,
    disk_budget: tokio::task::JoinHandle<()>,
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
        if cfg
            .cdc_retention
            .is_some_and(|r| r < Duration::from_secs(60))
        {
            return Err(Error::InvalidArgument(
                "the change feed retention must be at least a minute".into(),
            ));
        }
        // The largest frame this node sends must fit what its peers accept:
        // an append of up to `max_msg_bytes` of entries plus one more entry
        // (a batch, plus the request that overflowed it), or a snapshot
        // chunk plus one record.
        let append = cfg.tuning.max_msg_bytes as usize + cfg.max_batch_bytes + MAX_FRAME_BODY;
        let chunk = cfg.tuning.snapshot_chunk_bytes + MAX_FRAME_BODY;
        if append.max(chunk) + (1 << 20) > MAX_PEER_FRAME {
            return Err(Error::InvalidArgument(format!(
                "peer frames of up to {} bytes would exceed the {MAX_PEER_FRAME}-byte limit",
                append.max(chunk)
            )));
        }
        if cfg.ranges == 0 || cfg.ranges > zeta_core::layout::MAX_RANGES {
            return Err(Error::InvalidArgument(format!(
                "a cluster has 1 to {} ranges",
                zeta_core::layout::MAX_RANGES
            )));
        }
        check_log_dir(&cfg)?;
        pair_log_dir(&cfg)?;
        if cfg.data.join(REMOVED_FILE).exists() {
            return Err(removed_error(cfg.id));
        }
        check_ranges(&cfg)?;
        let vfs: Arc<dyn zeta_core::vfs::Vfs> =
            Arc::new(vfs::DirVfs::open(&cfg.data).map_err(unavailable)?);
        let log_vfs: Arc<dyn zeta_core::vfs::Vfs> = match &cfg.log_dir {
            Some(dir) => Arc::new(vfs::DirVfs::open(dir).map_err(unavailable)?),
            None => vfs.clone(),
        };
        let slots: Vec<u64> = if cfg.peers.is_empty() {
            vec![cfg.id]
        } else {
            cfg.peers.keys().copied().collect()
        };
        if !slots.contains(&cfg.id) || slots.iter().any(|&s| s == 0 || s != slot_of(s)) {
            return Err(Error::InvalidArgument(format!(
                "node id {} is not among the peers (1 to {})",
                cfg.id,
                slot_of(u64::MAX)
            )));
        }
        // Peers ask a node with empty data whether a cluster exists before
        // it decides to found one: listen first (E-0114).
        let listener = TcpListener::bind(cfg.listen).await.map_err(unavailable)?;
        let addr = listener.local_addr().map_err(unavailable)?;
        let id = identity(&cfg, &listener).await?;
        // A node that founds the cluster creates its ranges with every
        // slot's first replica as voters; one that joins creates them with
        // none, and waits to be added (R-REPL-4).
        let voters = if id == cfg.id {
            slots.clone()
        } else {
            Vec::new()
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
        .clamp(1, cfg.ranges.max(1));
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
        let ranges: Vec<u32> = (0..cfg.ranges).collect();
        // The node's clock for commit timestamps (R-TXN-7): the system
        // clock, in milliseconds.
        let hlc = Arc::new(zeta_core::hlc::Hlc::new(Arc::new(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64)
        })));
        let store = Store::open(
            &ReplicaConfig {
                id,
                voters: voters.clone(),
                db: cfg.db.clone(),
                tuning: cfg.tuning.clone(),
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
            .voters();
        for &v in &stored {
            if v != id && !cfg.peers.contains_key(&slot_of(v)) {
                tracing::warn!(
                    voter = v,
                    slot = slot_of(v),
                    "a voter has no address: this node cannot reach it"
                );
            }
        }
        let single = stored == [id] && cfg.peers.len() <= 1;
        let formed = id != slot_of(id)
            || (0..cfg.ranges).any(|r| {
                store
                    .replica(r)
                    // Invariant: the store opened every range asked for.
                    .expect("every range is open")
                    .term()
                    > zeta_replica::log::INIT_TERM
            });
        let (dbs, gates) = ranges
            .iter()
            .map(|&r| {
                // Invariant: the store opened every range asked for.
                let x = store.replica(r).expect("opened above");
                (x.db().clone(), x.read_gate())
            })
            .unzip();
        let dbs: Vec<Arc<Db>> = dbs;
        let meta = dbs[layout::META_RANGE as usize].clone();
        // A node removed from the cluster stays out (R-REPL-4b): it comes
        // back only with empty data, as a new replica, once admitted.
        if meta.nodes().get(&cfg.id).is_some_and(|n| n.removed) {
            return Err(removed_error(cfg.id));
        }
        // The clock of read gates and the pacer.
        let epoch = Instant::now();
        let members: Members = Arc::default();
        let cdc_retention = Arc::new(AtomicU64::new(retention_ms(cfg.cdc_retention)));
        let book: Arc<PeerBook> = Arc::default();
        let mut peer_tx = BTreeMap::new();
        for (&id, a) in &cfg.peers {
            if id != cfg.id {
                peer_tx.insert(id, spawn_peer(a.clone(), cfg.ranges, hlc.clone()));
            }
        }
        let admission = Arc::new(Admission::default());
        let rt = tokio::runtime::Handle::current();
        let leaders: Arc<Vec<AtomicU64>> =
            Arc::new(ranges.iter().map(|_| AtomicU64::new(0)).collect());
        let quorum_debt: Arc<Vec<_>> =
            Arc::new((0..threads).map(|_| std::sync::Mutex::new(None)).collect());
        let status: Arc<Vec<metrics::RangeStatus>> = Arc::new(
            ranges
                .iter()
                .map(|_| metrics::RangeStatus::default())
                .collect(),
        );
        let gauges = Arc::new(metrics::Gauges::new(threads as usize));
        for (i, ((store, rx), wake_queued)) in store
            .split(threads)
            .into_iter()
            .zip(rxs)
            .zip(wake_queued)
            .enumerate()
        {
            let driver = Driver {
                recovery: recovery.clone(),
                leaders: leaders.clone(),
                status: status.clone(),
                gauges: gauges.clone(),
                quorum_debt: quorum_debt.clone(),
                wake_queued,
                admission: admission.clone(),
                next_tick: Instant::now() + cfg.tick,
                store,
                peers: peer_tx.clone(),
                addrs: cfg.peers.clone(),
                id,
                members: members.clone(),
                book: book.clone(),
                book_seen: 0,
                next_reconcile: Instant::now(),
                cdc_retention: cdc_retention.clone(),
                heard: HashMap::new(),
                marked_removed: false,
                meta: meta.clone(),
                installs: HashMap::new(),
                single,
                cfg: cfg.clone(),
                waiting: HashMap::new(),
                next_token: 1,
                batches: ranges.iter().map(|_| (Vec::new(), 0)).collect(),
                thread: i,
                maintains: i == 0,
                // Maintaining stops every thread, so with several it waits
                // for the memtable to fill or 5 ms; alone it costs nothing
                // more than it did, so it runs on every pass.
                maintain_every: if threads == 1 {
                    Duration::ZERO
                } else {
                    Duration::from_millis(5)
                },
                next_maintain: Instant::now(),
                epoch,
            };
            let rt = rt.clone();
            std::thread::Builder::new()
                .name(format!("zeta-replica-{i}"))
                .spawn(move || {
                    let _rt = rt.enter();
                    if i == 0 {
                        driver.run(rx);
                    } else {
                        driver.run_loop(rx);
                    }
                })
                .map_err(unavailable)?;
        }
        let ctx = Arc::new(Ctx {
            requests: AtomicUsize::new(0),
            client_conns: Arc::new(Semaphore::new(cfg.max_client_conns)),
            cross_recoveries: AtomicU64::new(0),
            feed_reads: AtomicU64::new(0),
            hlc: hlc.clone(),
            dbs,
            input: input.clone(),
            admission,
            pacer: std::sync::Mutex::new(Pacer::new()),
            epoch,
            gates,
            leaders: leaders.clone(),
            quorum_debt,
            forwarder: forward::Forwarder::default(),
            metrics: metrics::Metrics::default(),
            gauges,
            status,
            caught_up: AtomicBool::new(false),
            removed: AtomicBool::new(false),
            cdc_retention: cdc_retention.clone(),
            started: Instant::now(),
            id,
            members,
            formed: AtomicBool::new(formed),
            log: writer.clone(),
            recovery: recovery.clone(),
            founders: {
                let mut f = stored.clone();
                f.sort_unstable();
                f
            },
            book,
            cfg,
        });
        // A joining node keeps telling its peers it is there until it is a
        // voter in every range (E-0114).
        let announce = (id != slot_of(id)).then(|| tokio::spawn(announce(ctx.clone())));
        // Every node asks its peers now and then whether it was removed:
        // one removed while down hears it from nobody else.
        let removal_check =
            (!ctx.cfg.peers.is_empty()).then(|| tokio::spawn(check_removed(ctx.clone())));
        let disk_budget = tokio::spawn(cdc_disk_budget(ctx.clone()));
        let stale_sweep = tokio::spawn(sweep_stale(ctx.clone()));
        let zone_report = ctx
            .cfg
            .zone
            .clone()
            .map(|z| tokio::spawn(report_zone(ctx.clone(), z)));
        // The admin endpoint is not on the data path: a node that cannot
        // open it still serves, and says so (its readiness probe fails).
        let admin = match ctx.cfg.admin {
            Some(a) => match TcpListener::bind(a)
                .await
                .and_then(|l| Ok((l.local_addr()?, l)))
            {
                Ok((admin_addr, l)) => Some((admin::spawn(l, ctx.clone()), admin_addr)),
                Err(e) => {
                    tracing::error!(addr = %a, error = %e, "no admin endpoint: cannot listen");
                    None
                }
            },
            None => None,
        };
        // The connections belong to this task: stopping it (a stop or a
        // kill) closes them, as the end of the process would. Otherwise a
        // stopped node's connections would keep answering for it.
        let accept = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    r = listener.accept() => match r {
                        Ok((stream, _)) => {
                            conns.spawn(handle_conn(stream, ctx.clone()));
                        }
                        Err(e) => {
                            if once_per_second(&ACCEPT_FAILED) {
                                tracing::warn!(error = %e, "accepting a connection failed");
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    },
                    Some(_) = conns.join_next(), if !conns.is_empty() => {}
                }
            }
        });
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
            leaders,
            _wake: wake_tx,
            id,
            announce,
            zone_report,
            removal_check,
            disk_budget,
            stale_sweep,
        })
    }

    /// This node's replica id: its slot, plus an incarnation if it joined
    /// an existing cluster with empty data (E-0114).
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The id of a range's leader as this node knows it, 0 if none.
    pub fn leader_of(&self, range: u32) -> u64 {
        self.leaders
            .get(range as usize)
            .map_or(0, |l| l.load(Ordering::Relaxed))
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
        for task in [&self.accept, &self.disk_budget, &self.stale_sweep]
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

static ACCEPT_FAILED: AtomicU64 = AtomicU64::new(0);

/// Rate-limit a log line repeated in a loop (R-OBS-2): true at most once a
/// second per `last`, which holds the second it last said yes.
fn once_per_second(last: &AtomicU64) -> bool {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    last.swap(now, Ordering::Relaxed) != now
}
