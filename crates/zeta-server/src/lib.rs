//! The Zeta server: one node of a cluster of ranges, each its own Raft
//! group, all fixed when the cluster is created (step M2 of the
//! multi-range plan). Every node holds a replica of every range.
//!
//! Structure (ARCHITECTURE §3):
//! - The **replica thread** owns the [`Store`] of the node's ranges. It drains a bounded input
//!   queue (client writes, read requests, Raft messages), proposes waiting
//!   writes as one log entry (group commit), ticks Raft, and routes the
//!   output: Raft messages to peers, results to waiting requests.
//! - **Reads** ask the replica thread for permission (the leader's lease,
//!   R-HA-2), then run on the request's own task against a snapshot,
//!   concurrently with everything else.
//! - **Peers** use the same port as clients: their frames
//!   (`ipb::NodeFrame`) carry `ReplicaMessage`s, each naming its range and
//!   holding a Raft message or one of Zeta's own (snapshot chunks, storage
//!   debt). Each peer has one outgoing connection with a bounded
//!   queue; when it is full, messages are dropped (Raft tolerates loss).
//! - Every queue is bounded. A node works on at most `input_queue` client
//!   requests at once, whatever path serves them (a lease read never
//!   reaches the input queue), and refuses the next with `Overloaded`
//!   immediately; requests are admitted into the input queue only up to
//!   a count and a byte budget, and are otherwise refused the same way
//!   (R-LAT-2). Raft messages have reserved
//!   room, so client overload cannot starve heartbeats and cause elections.
//!   Writes are paced first to what storage absorbs (R-LAT-4): a write
//!   waits on its own task, never on the replica thread. Each request
//!   carries a deadline;
//!   writes whose deadline has passed are dropped, not proposed (R-API-3).
//! - Each request goes to the range holding its keyspace
//!   (`wire::request_range`). A node that does not lead that range forwards
//!   the request to the range's leader (R-WIRE-2), or, if the request asks
//!   for it with `no_forward` (smart clients do), answers `NotLeader`
//!   with the leader's address, and the client retries there.

mod admin;
mod forward;
mod logwriter;
mod metrics;
pub mod vfs;
pub mod zone;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc as smpsc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use ipb::node_frame::Body;
use prost::Message;
use protobuf::Message as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use zeta_core::hlc::Hlc;
use zeta_core::lsm::Lsm;
use zeta_core::lsm::pace::{Debt, Pacer};
use zeta_core::{
    BatchOp, CrossOp, CrossOutcome, Db, DbOptions, Error, IndexDef, NodeChange, ScanRequest,
    TxnOutcome, coord, layout,
};
use zeta_proto::{self as wire, MAX_FRAME_BODY, ipb, pb};
pub use zeta_replica::Ack;
pub use zeta_replica::Tuning;
use zeta_replica::raft::prelude::Message as RaftMessage;
use zeta_replica::store::Store;
use zeta_replica::{Prepared, Proposal, ReadGate, ReplicaConfig, Reply, Token};

/// Largest frame between nodes. An append carries up to `max_msg_bytes`
/// (4 MiB) of entries plus at least one entry, itself at most one batch
/// (`max_batch_bytes`, 4 MiB) plus one client request (`MAX_FRAME_BODY`);
/// a snapshot chunk carries about 1 MiB plus at least one record.
/// `Server::start` refuses settings that would exceed it.
const MAX_PEER_FRAME: usize = 4 * MAX_FRAME_BODY;

/// A message to another node, for one range.
enum PeerMsg {
    Raft(u32, RaftMessage),
    Peer(u32, ipb::PeerMessage),
}
/// Room in the input queue that only Raft messages can use.
const RAFT_HEADROOM: usize = 4096;
/// Most bytes of client requests waiting in the input queue.
const MAX_QUEUED_BYTES: usize = 256 << 20;
/// Charge for a request whose size is not tracked.
const SMALL_REQUEST: usize = 64;

/// A client request counted against the node's limit (`Ctx::requests`),
/// released when the request ends, even by a panic.
struct Working(Arc<Ctx>);

impl Working {
    fn take(ctx: &Arc<Ctx>) -> Option<Working> {
        if ctx.requests.fetch_add(1, Ordering::AcqRel) >= ctx.cfg.input_queue {
            ctx.requests.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Working(ctx.clone()))
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        self.0.requests.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Admission control for client requests into the input queue.
#[derive(Default)]
struct Admission {
    count: std::sync::atomic::AtomicUsize,
    bytes: std::sync::atomic::AtomicUsize,
}

impl Admission {
    fn admit(&self, max_count: usize, bytes: usize) -> bool {
        let c = self.count.fetch_add(1, Ordering::AcqRel);
        let b = self.bytes.fetch_add(bytes, Ordering::AcqRel);
        if c >= max_count || b + bytes > MAX_QUEUED_BYTES {
            self.release(bytes);
            return false;
        }
        true
    }

    fn release(&self, bytes: usize) {
        self.count.fetch_sub(1, Ordering::AcqRel);
        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
    }

    /// Hold `bytes` of the budget for a write still waiting in the pacer,
    /// whose body counts against memory before it is queued (T-023).
    fn reserve(&self, bytes: usize) -> bool {
        let b = self.bytes.fetch_add(bytes, Ordering::AcqRel);
        if b + bytes > MAX_QUEUED_BYTES {
            self.bytes.fetch_sub(bytes, Ordering::AcqRel);
            return false;
        }
        true
    }

    /// Queue a write whose bytes are reserved: take a place in the queue.
    fn admit_reserved(&self, max_count: usize) -> bool {
        if self.count.fetch_add(1, Ordering::AcqRel) >= max_count {
            self.count.fetch_sub(1, Ordering::AcqRel);
            return false;
        }
        true
    }
}

/// Bytes a write holds of the admission budget while it waits in the
/// pacer; given back on drop unless the write was queued.
struct Reserved<'a> {
    admission: &'a Admission,
    bytes: usize,
}

impl<'a> Reserved<'a> {
    fn new(admission: &'a Admission, bytes: usize) -> Result<Reserved<'a>, Error> {
        if admission.reserve(bytes) {
            Ok(Reserved { admission, bytes })
        } else {
            Err(Error::Overloaded {
                retry_after_ms: None,
            })
        }
    }
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        self.admission.bytes.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    /// This node's id, 1-based, unique in the group.
    pub id: u64,
    pub listen: SocketAddr,
    /// Every voter's id and address (clients and peers use the same
    /// address), including this node. Empty: a single-node group.
    pub peers: BTreeMap<u64, String>,
    /// Directory for the Raft log and the state machine.
    pub data: PathBuf,
    /// Directory for the Raft log instead, if set: a volume of its own
    /// keeps the state machine's background writes from slowing the log's
    /// fsyncs (E-0094). Must stay with its data directory.
    pub log_dir: Option<PathBuf>,
    pub db: DbOptions,
    /// Capacity of the replica thread's input queue, and the most client
    /// requests a node works on at once, on any path (R-LAT-2).
    pub input_queue: usize,
    /// Most write operations, and bytes, proposed in one log entry.
    pub max_batch: usize,
    pub max_batch_bytes: usize,
    pub max_inflight_per_conn: usize,
    /// Client connections served at once (R-LAT-2); peers' do not count.
    /// Not a setting operators see; tests shrink it.
    pub max_client_conns: usize,
    /// Deadline for requests that do not set one.
    pub default_timeout: Duration,
    /// Raft tick. Elections take 10 to 20 ticks.
    pub tick: Duration,
    /// Internal sizes (not configuration, R-K8S-4): tests shrink them to
    /// exercise checkpoints and snapshots.
    pub tuning: Tuning,
    /// The cluster's ranges, the same on every node and fixed when the
    /// cluster is created: a node refuses to start on data written with
    /// another count. Provisional: splits (M4) replace it.
    pub ranges: u32,
    /// Replica threads: 0 (the default) for one per core, up to one per
    /// range (R-PERF-4). Not a setting operators see; tests fix it.
    pub replica_threads: u32,
    /// Where the admin endpoint listens (R-WIRE-3): health, readiness,
    /// metrics and status. `None`: no endpoint.
    pub admin: Option<SocketAddr>,
    /// Whether a keyspace created without saying keeps a change feed
    /// (R-CDC-5). The cluster's setting: give every node the same.
    pub changes: bool,
    /// The zone this node runs in (R-K8S-3), if known: see [`zone`].
    pub zone: Option<String>,
    /// How long change feeds keep delete markers (R-CDC-5); `None` for
    /// the default day. Each log entry carries its leader's value, so
    /// nodes may differ while it is being changed.
    pub cdc_retention: Option<Duration>,
    /// When a write counts as held by a replica (E-0185, E-0189): durable
    /// on disk (the default), or in process memory with `Ack::Memory`,
    /// for the whole node. Provisional: the
    /// proposal makes it a keyspace's choice.
    pub ack: Ack,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            id: 1,
            listen: "127.0.0.1:7400".parse().expect("valid address"),
            peers: BTreeMap::new(),
            data: PathBuf::from("zeta-data"),
            log_dir: None,
            db: DbOptions::default(),
            input_queue: 16384,
            max_batch: 1024,
            max_batch_bytes: 4 << 20,
            max_inflight_per_conn: 1024,
            max_client_conns: 4096,
            default_timeout: Duration::from_secs(5),
            tick: Duration::from_millis(100),
            tuning: Tuning::default(),
            ranges: 1,
            replica_threads: 0,
            admin: None,
            changes: true,
            zone: None,
            cdc_retention: None,
            ack: Ack::Disk,
        }
    }
}

/// A StatefulSet member's id and its peers (R-K8S-2): pod `<set>-<n>` is
/// node `n + 1`, and the cluster is pods `<set>-0` to `<set>-<size - 1>`,
/// each at `<pod>.<service>:<port>` through the headless Service's DNS.
/// Every member derives the same voters from the StatefulSet's name and
/// size alone, so no partial view of the cluster can form a second one.
pub fn stateful_set_peers(
    pod: &str,
    service: &str,
    size: u32,
    port: u16,
) -> Result<(u64, BTreeMap<u64, String>), String> {
    let (set, ordinal) = pod
        .rsplit_once('-')
        .ok_or_else(|| format!("pod name {pod:?} does not end in -<ordinal>"))?;
    let ordinal: u32 = ordinal
        .parse()
        .map_err(|_| format!("pod name {pod:?} does not end in -<ordinal>"))?;
    if set.is_empty() || service.is_empty() {
        return Err("a StatefulSet member needs its set's name and its Service".into());
    }
    if size == 0 {
        return Err("the cluster size must be at least 1".into());
    }
    if ordinal >= size {
        return Err(format!(
            "pod {pod} is beyond the cluster's {size} members: a cluster cannot grow \
             after it was created until membership changes exist"
        ));
    }
    let peers = (0..size)
        .map(|i| (u64::from(i) + 1, format!("{set}-{i}.{service}:{port}")))
        .collect();
    Ok((u64::from(ordinal) + 1, peers))
}

/// Where a request's result goes.
type ReplyTx = oneshot::Sender<Result<Reply, Error>>;

/// Input for the replica thread. Everything but the node-wide ones names
/// its range.
enum Input {
    Raft(u32, RaftMessage),
    Peer(u32, ipb::PeerMessage),
    /// A write or a transaction, encoded for the log already by the task
    /// that received it.
    Write {
        range: u32,
        op: Prepared,
        bytes: usize,
        deadline: Instant,
        reply: ReplyTx,
    },
    CreateKeyspace(u32, String, Vec<IndexDef>, bool, ReplyTx),
    CreateIndex(u32, String, IndexDef, ReplyTx),
    /// Register a client session (R-API-6).
    RegisterSession(u32, u128, ReplyTx),
    /// Change the meta range's table of nodes (R-REPL-4b).
    Nodes(u32, pb::NodesRequest, ReplyTx),
    Read(u32, oneshot::Sender<Result<(), Error>>),
    /// Hand off leadership (R-HA-4), then stop; acknowledged when done.
    Shutdown(smpsc::Sender<()>),
    /// Stop at once, as in a crash.
    Kill,
    /// Log writes became durable.
    Persisted,
}

/// The replica threads' input queues; range `r` is driven by thread
/// `r % len` (R-PERF-4).
#[derive(Clone)]
struct Router(Vec<smpsc::SyncSender<Input>>);

impl Router {
    // The channel's own error, which hands the input back; boxing it
    // would allocate on every refused send.
    #[allow(clippy::result_large_err)]
    fn try_send(&self, i: Input) -> Result<(), smpsc::TrySendError<Input>> {
        let n = self.0.len() as u32;
        match i.range() {
            Some(r) => self.0[(r % n) as usize].try_send(i),
            None => {
                // Node-wide inputs go to every thread.
                for tx in &self.0[1..] {
                    let copy = match &i {
                        Input::Shutdown(ack) => Input::Shutdown(ack.clone()),
                        Input::Kill => Input::Kill,
                        _ => Input::Persisted,
                    };
                    let _ = tx.try_send(copy);
                }
                self.0[0].try_send(i)
            }
        }
    }

    // The channel's own error, which hands the input back; boxing it
    // would allocate on every refused send.
    #[allow(clippy::result_large_err)]
    fn send(&self, i: Input) -> Result<(), smpsc::SendError<Input>> {
        // Only node-wide inputs are sent blocking (stop and kill).
        for tx in &self.0[1..] {
            let copy = match &i {
                Input::Shutdown(ack) => Input::Shutdown(ack.clone()),
                _ => Input::Kill,
            };
            let _ = tx.send(copy);
        }
        self.0[0].send(i)
    }
}

impl Input {
    fn range(&self) -> Option<u32> {
        match self {
            Input::Raft(r, _) | Input::Peer(r, _) => Some(*r),
            Input::Write { range, .. } => Some(*range),
            Input::CreateKeyspace(r, ..)
            | Input::CreateIndex(r, ..)
            | Input::RegisterSession(r, ..)
            | Input::Nodes(r, ..)
            | Input::Read(r, _) => Some(*r),
            Input::Shutdown(_) | Input::Kill | Input::Persisted => None,
        }
    }

    /// What a client request was charged on admission; None for the rest.
    fn admitted_bytes(&self) -> Option<usize> {
        match self {
            Input::Write { bytes, .. } => Some(*bytes),
            Input::CreateKeyspace(..)
            | Input::CreateIndex(..)
            | Input::RegisterSession(..)
            | Input::Nodes(..)
            | Input::Read(..) => Some(SMALL_REQUEST),
            Input::Raft(..)
            | Input::Peer(..)
            | Input::Shutdown(_)
            | Input::Kill
            | Input::Persisted => None,
        }
    }
}

struct Ctx {
    /// Each range's state, by range id.
    dbs: Vec<Arc<Db>>,
    /// Client requests being worked on, at most `input_queue` (R-LAT-2).
    requests: AtomicUsize,
    /// Client connections that may still be opened.
    client_conns: Arc<Semaphore>,
    /// Recoveries of cross-range transactions this node started: by a
    /// coordinator whose step's outcome was unknown or that gave way to
    /// another transaction, or for a lock whose holder seemed gone
    /// (R-TXN-6).
    cross_recoveries: AtomicU64,
    /// Change feed pages being read (R-CDC-6).
    feed_reads: AtomicU64,
    input: Router,
    admission: Arc<Admission>,
    /// Each range's lease, for strong reads served on the request's task
    /// (E-0104).
    gates: Vec<Arc<ReadGate>>,
    /// Paces writes to what storage absorbs (R-LAT-4), from `epoch`.
    pacer: std::sync::Mutex<Pacer>,
    epoch: Instant,
    /// Each range's leader as this node knows it, so that only the
    /// leader paces.
    leaders: Arc<Vec<AtomicU64>>,
    /// The storage debt of the followers commits wait for: the worst over
    /// the ranges this node leads, one slot per replica thread. The pacer
    /// takes the worst slot, as there is one engine and one pacer.
    quorum_debt: Arc<Vec<std::sync::Mutex<Option<Debt>>>>,
    /// Connections to peers for requests this node forwards.
    forwarder: forward::Forwarder,
    /// Request metrics for the admin endpoint (R-OBS-1).
    metrics: metrics::Metrics,
    gauges: Arc<metrics::Gauges>,
    /// Each range's replication state, as its replica thread last
    /// published it (R-OBS-3).
    status: Arc<Vec<metrics::RangeStatus>>,
    /// Set once the node has caught up since it started (R-K8S-5).
    caught_up: AtomicBool,
    /// This node learned from the meta range's leader that it was
    /// removed (R-REPL-4b).
    removed: AtomicBool,
    /// The change feed retention its leaders propose with, shortened while
    /// the data volume is nearly full (R-CDC-5).
    cdc_retention: Arc<AtomicU64>,
    /// When the server started.
    started: Instant,
    /// This node's replica id ([`slot_of`]).
    id: u64,
    /// The node's clock (R-TXN-7).
    hlc: Arc<Hlc>,
    /// The newest replica id each slot announced while joining (E-0114):
    /// what the leaders move their ranges' members towards.
    members: Members,
    /// Latched once the cluster has formed ([`Ctx::formed`]).
    formed: AtomicBool,
    /// The log writer, for how far the disk lags (R-STOR-3).
    log: Arc<logwriter::ThreadWriter>,
    /// `Ack::Memory`: how many ranges are still recovering from an
    /// unclean stop; such a node is not ready (E-0189).
    recovery: Option<Arc<Recovery>>,
    /// Range 0's voters when the node started: the slots it founded the
    /// cluster with, if it did.
    founders: Vec<u64>,
    book: Arc<PeerBook>,
    cfg: Config,
}

/// Each slot's newest joining replica, as its probes announced it, and
/// when; at most one entry per slot.
type Members = Arc<std::sync::Mutex<BTreeMap<u64, (u64, Instant)>>>;

/// Peers this node learned of after it started: nodes added to a grown
/// cluster, which announce their addresses (E-0114). The peers this node
/// started with are not here. One entry per slot, at most
/// [`MAX_LEARNED_PEERS`]; a slot that announces another address is
/// reconnected there.
#[derive(Default)]
struct PeerBook {
    /// Bumped on each addition: replica threads copy the book only when
    /// it changed.
    generation: AtomicU64,
    peers: std::sync::Mutex<BTreeMap<u64, (String, mpsc::Sender<PeerMsg>)>>,
}

impl PeerBook {
    /// Connect to a slot's address, unless it is known already. Runs on
    /// the server's runtime.
    fn learn(&self, slot: u64, addr: &str, ranges: u32, hlc: &Arc<Hlc>) {
        // Invariant: no code panics while holding this lock.
        let mut peers = self.peers.lock().expect("peer book lock poisoned");
        match peers.get(&slot) {
            Some((a, _)) if a == addr => return,
            None if peers.len() >= MAX_LEARNED_PEERS => return,
            _ => {}
        }
        tracing::info!(slot, addr = %addr, "learned a peer's address");
        peers.insert(
            slot,
            (
                addr.to_string(),
                spawn_peer(addr.to_string(), ranges, hlc.clone()),
            ),
        );
        self.generation.fetch_add(1, Ordering::Release);
    }

    fn addr(&self, slot: u64) -> Option<String> {
        // Invariant: no code panics while holding this lock.
        let peers = self.peers.lock().expect("peer book lock poisoned");
        peers.get(&slot).map(|(a, _)| a.clone())
    }

    fn snapshot(&self) -> BTreeMap<u64, (String, mpsc::Sender<PeerMsg>)> {
        // Invariant: no code panics while holding this lock.
        self.peers.lock().expect("peer book lock poisoned").clone()
    }
}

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

/// `Ack::Memory` (E-0189): a graceful stop waits for the log to be
/// durable, then leaves a `CLEAN` file, so that the next start need not
/// treat the log as possibly missing what it acknowledged.
struct CleanStop {
    recovery: Arc<Recovery>,
    log: Arc<logwriter::ThreadWriter>,
    dir: PathBuf,
}

impl Ctx {
    /// `Ack::Memory`: whether a range is still recovering from an unclean
    /// stop.
    fn recovering(&self) -> bool {
        self.recovery.as_ref().is_some_and(|r| r.any())
    }

    /// `Ack::Memory`: how many ranges are still recovering; 0 otherwise.
    fn recovering_ranges(&self) -> u64 {
        self.recovery
            .as_ref()
            .map_or(0, |r| r.recovering.load(Ordering::Acquire))
    }

    /// The range holding keyspace `name`, as this node's replica of the
    /// meta range's directory says (R-PART-6).
    fn locate(&self, name: &str) -> Option<u32> {
        self.dbs[layout::META_RANGE as usize]
            .directory()
            .locate(name)
            .ok()
    }

    /// Whether keyspace `name` is in the directory, but its range's
    /// replica here does not hold that definition yet.
    fn installing(&self, name: &str) -> bool {
        let dir = self.dbs[layout::META_RANGE as usize].directory();
        let Ok(def) = dir.keyspaces.get(name) else {
            return false;
        };
        let Some(db) = self.dbs.get(layout::range_of(def.id) as usize) else {
            return false;
        };
        db.catalog().by_name.get(name) != Some(def)
    }
    /// Nanoseconds since `epoch`, the clock of the read gates and the
    /// admin endpoint.
    fn started_ns(&self) -> u64 {
        Instant::now().duration_since(self.epoch).as_nanos() as u64
    }

    /// Whether the cluster this node belongs to has formed: it joined one,
    /// or some range is past the term it was created in, so a quorum of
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

    /// A slot's address: from the configuration, or as it announced it.
    fn peer_addr(&self, slot: u64) -> Option<String> {
        match self.cfg.peers.get(&slot) {
            Some(a) => Some(a.clone()),
            None => self.book.addr(slot),
        }
    }

    /// Answer a peer's probe, noting a joining replica's id, and its
    /// address if this node did not start with it.
    fn probe_reply(&self, p: &ipb::PeerProbe) -> ipb::PeerProbeReply {
        // Only a replica that joined announces itself, never one of
        // incarnation 0, which only founding creates.
        if p.joining
            && p.slot != 0
            && p.slot == slot_of(p.slot)
            && slot_of(p.id) == p.slot
            && p.id != p.slot
            && p.ranges == self.cfg.ranges
        {
            if p.slot != self.cfg.id && !p.addr.is_empty() && !self.cfg.peers.contains_key(&p.slot)
            {
                self.book.learn(p.slot, &p.addr, self.cfg.ranges, &self.hlc);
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
        let meta = layout::META_RANGE as usize;
        let removed = self.leaders[meta].load(Ordering::Relaxed) == self.id
            && self.dbs[meta]
                .nodes()
                .get(&p.slot)
                .is_some_and(|n| n.removed);
        ipb::PeerProbeReply {
            state: state as i32,
            id: self.id,
            voters: self.founders.clone(),
            removed,
        }
    }

    /// Whether this node's replica is a voter in every range, and the only
    /// member of its slot: it has replaced whatever replica it succeeds.
    fn settled(&self) -> bool {
        self.status
            .iter()
            .all(|s| s.member.load(Ordering::Relaxed) == 1)
    }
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

/// Owns the node's ranges; runs on its own thread.
struct Driver {
    /// With `Ack::Memory`: told as each replica recovers from a start that
    /// did not follow a clean stop.
    recovery: Option<Arc<Recovery>>,
    leaders: Arc<Vec<AtomicU64>>,
    /// Each range's replication state, published for the admin endpoint.
    status: Arc<Vec<metrics::RangeStatus>>,
    gauges: Arc<metrics::Gauges>,
    quorum_debt: Arc<Vec<std::sync::Mutex<Option<Debt>>>>,
    /// This thread's number, its slot in `quorum_debt`.
    thread: usize,
    /// A wake-up from the log writer is queued.
    wake_queued: Arc<AtomicBool>,
    admission: Arc<Admission>,
    /// When the next tick period ends.
    next_tick: Instant,
    store: Store,
    /// Connections and addresses by slot ([`slot_of`]): every replica of a
    /// slot is reached at its address.
    peers: BTreeMap<u64, mpsc::Sender<PeerMsg>>,
    addrs: BTreeMap<u64, String>,
    /// This node's replica id.
    id: u64,
    members: Members,
    /// Peers learned after the start, and the book's generation last
    /// copied into `peers` and `addrs`.
    book: Arc<PeerBook>,
    book_seen: u64,
    next_reconcile: Instant,
    /// When this node, leading a range, last heard from each member
    /// (R-REPL-4b). Raft's own flag of it is cleared every election
    /// timeout, so on its own it flickers.
    heard: HashMap<u64, Instant>,
    /// The change feed retention this node's leaders write into their
    /// entries, in milliseconds; 0 for the default (R-CDC-5).
    cdc_retention: Arc<AtomicU64>,
    /// Whether this thread marked the data directory as removed.
    marked_removed: bool,
    /// This node's replica of the meta range, whose directory the ranges
    /// this thread leads install from (R-PART-6).
    meta: Arc<Db>,
    /// Each range's last install proposed: after how many installs, and
    /// when.
    installs: HashMap<u32, (u64, Instant)>,
    single: bool,
    cfg: Config,
    waiting: HashMap<Token, Waiter>,
    next_token: Token,
    /// Each range's writes waiting to be proposed together, and their
    /// bytes.
    batches: Vec<(Batch, usize)>,
    /// Whether this thread maintains the store (freezes and checkpoints),
    /// and when next: it locks every range, so not on every pass. One
    /// thread does, thread 0.
    maintains: bool,
    maintain_every: Duration,
    next_maintain: Instant,
    /// The clock of the read gates.
    epoch: Instant,
}

/// Writes proposed together in one log entry.
type Batch = Vec<(Token, Prepared)>;

enum Waiter {
    Write(ReplyTx),
    Read(oneshot::Sender<Result<(), Error>>),
}

/// Threads running the storage engine's background work: two can flush
/// while the third compacts (E-0059).
const STORAGE_WORKERS: usize = 3;

/// Runs the storage engine's background work (flushes, merges) until
/// `stop`, off the replica thread so it never delays apply (E-0042).
fn storage_loop(engine: &Lsm, stop: &AtomicBool, gauges: &metrics::Gauges) {
    while !stop.load(Ordering::Relaxed) {
        let began = Instant::now();
        match engine.background_work() {
            Ok(true) => {
                let ns = began.elapsed().as_nanos() as u64;
                gauges.storage_busy_ns.fetch_add(ns, Ordering::Relaxed);
            }
            Ok(false) => std::thread::sleep(Duration::from_millis(5)),
            Err(e) => {
                tracing::error!(error = %e, "storage background work failed");
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
}

impl Driver {
    fn run(self, rx: smpsc::Receiver<Input>) {
        let stop = Arc::new(AtomicBool::new(false));
        // Several workers, so a flush never waits behind a long compaction
        // (E-0054, E-0059).
        let storage: Vec<_> = (0..STORAGE_WORKERS)
            .map(|i| {
                let engine = self.store.engine().clone();
                let stop = stop.clone();
                let gauges = self.gauges.clone();
                std::thread::Builder::new()
                    .name(format!("zeta-storage-{i}"))
                    .spawn(move || {
                        let run =
                            std::panic::AssertUnwindSafe(|| storage_loop(&engine, &stop, &gauges));
                        if std::panic::catch_unwind(run).is_err() {
                            // A failed assertion in the storage engine is
                            // fatal to the node (R-IMPL-3); the message is
                            // printed.
                            std::process::abort();
                        }
                    })
            })
            .collect();
        self.run_loop(rx);
        stop.store(true, Ordering::Relaxed);
        for worker in storage {
            match worker {
                Ok(h) => {
                    let _ = h.join();
                }
                Err(e) => tracing::error!(error = %e, "could not start a storage thread"),
            }
        }
    }

    fn run_loop(mut self, rx: smpsc::Receiver<Input>) {
        if self.single {
            for (_, mut x) in self.store.replicas_mut() {
                x.campaign();
            }
            self.ready();
        }
        let mut shutdown: Option<(smpsc::Sender<()>, Instant)> = None;
        loop {
            let wait = self.next_tick.saturating_duration_since(Instant::now());
            let got = rx.recv_timeout(wait);
            // Account for all the time that passed (including any stall in
            // the last round) before the replica sees any input: the lease
            // depends on it (E-0036).
            self.catch_up_clock();
            match got {
                Ok(Input::Kill) => return,
                Ok(i) => {
                    if let Some(ack) = self.input(i) {
                        shutdown = Some((ack, Instant::now() + Duration::from_secs(3)));
                    }
                    // Drain whatever else is waiting, so it shares one
                    // proposal and one fsync.
                    let mut drained = 1;
                    while let Ok(i) = rx.try_recv() {
                        if matches!(i, Input::Kill) {
                            return;
                        }
                        drained += 1;
                        if let Some(ack) = self.input(i) {
                            shutdown = Some((ack, Instant::now() + Duration::from_secs(3)));
                        }
                    }
                    self.gauges.queue_depth[self.thread].store(drained, Ordering::Relaxed);
                }
                Err(smpsc::RecvTimeoutError::Timeout) => {
                    self.gauges.queue_depth[self.thread].store(0, Ordering::Relaxed);
                }
                Err(smpsc::RecvTimeoutError::Disconnected) => return,
            }
            self.flush_batches();
            self.catch_up_clock();
            if shutdown.is_some() {
                self.hand_off();
            } else {
                // Spread range leaders over the nodes (R-PART-3).
                self.store.balance();
                self.reconcile();
                self.install_catalogs();
            }
            self.ready();
            if let Some((ack, until)) = &shutdown
                && (self.single || !self.leads_any() || Instant::now() >= *until)
            {
                let _ = ack.send(());
                return;
            }
        }
    }

    /// Once a tick: publish whether this node's replica of each range has
    /// settled, and in each range this node leads, move the members one
    /// change towards the replicas the slots announced (R-REPL-4).
    fn reconcile(&mut self) {
        let now = Instant::now();
        if now < self.next_reconcile {
            return;
        }
        self.next_reconcile = now + self.cfg.tick;
        let generation = self.book.generation.load(Ordering::Acquire);
        if generation != self.book_seen {
            self.book_seen = generation;
            for (slot, (addr, tx)) in self.book.snapshot() {
                self.addrs.entry(slot).or_insert(addr);
                self.peers.entry(slot).or_insert(tx);
            }
        }
        // Invariant: no code panics while holding this lock.
        let announced: BTreeMap<u64, u64> = self
            .members
            .lock()
            .expect("members lock poisoned")
            .iter()
            .filter(|(_, (_, at))| now.duration_since(*at) < ANNOUNCE_TTL)
            .map(|(slot, (id, _))| (*slot, *id))
            .collect();
        let me = self.id;
        let removed = self.meta.removed_nodes();
        let retention = self.cdc_retention.load(Ordering::Relaxed);
        if !self.marked_removed && removed.contains(&self.cfg.id) {
            match write_file(&self.cfg.data, REMOVED_FILE, "removed from the cluster\n") {
                Ok(()) => {
                    self.marked_removed = true;
                    tracing::warn!("this node was removed from the cluster");
                }
                Err(e) => {
                    static MARK_FAILED: AtomicU64 = AtomicU64::new(0);
                    if once_per_second(&MARK_FAILED) {
                        tracing::error!(error = %e, "cannot mark the data as removed");
                    }
                }
            }
        }
        let window = self.live_window();
        // Older entries count for nothing: dropping them keeps the map to
        // the members heard from lately.
        self.heard.retain(|_, t| now.duration_since(*t) < window);
        for (range, mut x) in self.store.replicas_mut() {
            x.set_cdc_retention(retention);
            let (voters, learners) = x.conf();
            let settled = voters.contains(&me)
                && !voters
                    .iter()
                    .chain(&learners)
                    .any(|&v| v != me && slot_of(v) == slot_of(me));
            let s = &self.status[range as usize];
            {
                // Invariant: no code panics while holding this lock.
                let mut m = s.members.lock().expect("members lock poisoned");
                if m.0 != voters || m.1 != learners {
                    *m = (voters.clone(), learners.clone());
                }
            }
            s.member.store(u64::from(settled), Ordering::Relaxed);
            if !x.is_leader() || self.single {
                // Only a leader knows whom it hears from.
                // Invariant: no code panics while holding this lock.
                let mut live = s.live.lock().expect("live lock poisoned");
                if !live.is_empty() {
                    live.clear();
                }
                continue;
            }
            {
                for &v in voters.iter().chain(&learners) {
                    if v == me || x.matched(v).is_some() {
                        self.heard.insert(v, now);
                    }
                }
                let heard = &self.heard;
                let live: Vec<u64> = voters
                    .iter()
                    .chain(&learners)
                    .copied()
                    .filter(|v| {
                        heard
                            .get(v)
                            .is_some_and(|t| now.duration_since(*t) < window)
                    })
                    .collect();
                // Invariant: no code panics while holding this lock.
                *s.live.lock().expect("live lock poisoned") = live;
            }
            // How much of the log a member holds, if it is live: heard from
            // within the window, not only since raft-rs last cleared its
            // flag (R-REPL-4b).
            let heard = &self.heard;
            let matched = |id: u64| {
                heard
                    .get(&id)
                    .filter(|t| now.duration_since(**t) < window)
                    .and_then(|_| x.progress(id))
            };
            // A leader on a removed node hands its leadership on first: it
            // never removes itself.
            if must_hand_off(me, &removed) {
                if !x.transferring()
                    && let Some(to) = voters
                        .iter()
                        .copied()
                        .filter(|&v| {
                            v != me && !removed.contains(&slot_of(v)) && matched(v).is_some()
                        })
                        .max_by_key(|&v| matched(v))
                {
                    x.transfer_leader(to);
                    tracing::info!(range, to, "handing leadership away from a removed node");
                }
                continue;
            }
            let last = x.last_index();
            let addrs = &self.addrs;
            if let Some(c) = plan_member_change(
                &voters,
                &learners,
                &announced,
                &removed,
                me,
                |slot| addrs.contains_key(&slot),
                matched,
                last,
            ) && x.propose_conf_change(c)
            {
                tracing::info!(range, change = ?c, "proposed a membership change");
            }
        }
    }

    /// In each range this node leads, install what the meta range's
    /// directory holds for it and its catalog lacks (R-PART-6). One
    /// install in flight per range: another follows once it applied, or
    /// after [`INSTALL_RETRY`] if it was lost.
    fn install_catalogs(&mut self) {
        let dir = self.meta.directory();
        let now = Instant::now();
        for (range, mut x) in self.store.replicas_mut() {
            if !x.is_leader() || dir.version <= x.db().catalog_version() {
                continue;
            }
            let after = x.db().catalog_installs();
            if self
                .installs
                .get(&range)
                .is_some_and(|(a, at)| *a == after && now.duration_since(*at) < INSTALL_RETRY)
            {
                continue;
            }
            match x.db().catalog_behind(&dir) {
                Ok(Some(i)) => {
                    if x.propose_install(&i) {
                        self.installs.insert(range, (after, now));
                    }
                }
                Ok(None) => {}
                Err(e) => tracing::warn!(range, error = %e, "cannot compare a range's catalog"),
            }
        }
    }

    /// Tell the replica about every tick period that has ended.
    fn catch_up_clock(&mut self) {
        let now = Instant::now();
        if now < self.next_tick {
            return;
        }
        let tick = self.cfg.tick;
        let periods = 1 + ((now - self.next_tick).as_nanos() / tick.as_nanos()) as u64;
        for (_, mut x) in self.store.replicas_mut() {
            x.tick_elapsed(periods);
            if x.take_recovered()
                && let Some(b) = &self.recovery
            {
                b.recovered();
            }
        }
        self.next_tick += tick * periods as u32;
    }

    /// Handle one input. Returns the acknowledgement channel on shutdown.
    fn input(&mut self, i: Input) -> Option<smpsc::Sender<()>> {
        if let Some(bytes) = i.admitted_bytes() {
            self.admission.release(bytes);
        }
        match i {
            // For a replica of this slot that no longer exists: its data
            // was lost, and this node replaced it (E-0114).
            Input::Raft(_, m) if m.to != self.id => {}
            Input::Raft(range, m) => {
                use zeta_replica::raft::prelude::MessageType;
                // Appends carry the leader's commit index (heartbeats the
                // part of it this node holds): readiness waits until this
                // node has applied it (R-K8S-5).
                // A snapshot's index is committed too.
                let t = m.get_msg_type();
                let commit = match t {
                    MessageType::MsgAppend | MessageType::MsgHeartbeat => Some(m.commit),
                    MessageType::MsgSnapshot => Some(m.get_snapshot().get_metadata().index),
                    _ => None,
                };
                if let Some(commit) = commit {
                    let s = &self.status[range as usize];
                    s.leader_commit.fetch_max(commit, Ordering::Relaxed);
                    if s.contact_since.load(Ordering::Relaxed) == 0 {
                        let now = Instant::now().duration_since(self.epoch).as_nanos() as u64;
                        s.contact_since.store(now.max(1), Ordering::Relaxed);
                    }
                }
                if let Some(mut x) = self.store.replica_mut(range) {
                    x.step(m);
                }
            }
            Input::Peer(range, m) => {
                if let Some(mut x) = self.store.replica_mut(range) {
                    x.step_peer(m);
                }
            }
            Input::Write {
                range,
                op,
                bytes,
                deadline,
                reply,
            } => {
                if deadline <= Instant::now() {
                    let _ = reply.send(Err(Error::DeadlineExceeded));
                    return None;
                }
                self.batch(range, op, bytes, reply);
            }
            Input::CreateKeyspace(range, name, idx, changes, reply) => {
                let t = self.token(Waiter::Write(reply));
                let ranges = self.cfg.ranges;
                self.propose(
                    range,
                    Proposal::CreateKeyspace(t, name, idx, changes, ranges),
                );
            }
            Input::CreateIndex(range, ks, idx, reply) => {
                let t = self.token(Waiter::Write(reply));
                self.propose(range, Proposal::CreateIndex(t, ks, idx));
            }
            Input::RegisterSession(range, id, reply) => {
                let t = self.token(Waiter::Write(reply));
                self.propose(range, Proposal::RegisterSession(t, id));
            }
            Input::Nodes(range, req, reply) => match self.node_change(range, req) {
                Ok(c) => {
                    let t = self.token(Waiter::Write(reply));
                    self.propose(range, Proposal::Nodes(t, c));
                }
                Err(e) => {
                    let _ = reply.send(Err(e));
                }
            },
            Input::Read(range, reply) => {
                // Draining a long queue takes time: the lease check must see
                // the current time.
                self.catch_up_clock();
                let t = self.token(Waiter::Read(reply));
                self.replica(range).read(t);
            }
            Input::Kill => unreachable!("handled by the loop"),
            // Handled by the ready that follows every input.
            Input::Persisted => self.wake_queued.store(false, Ordering::Release),
            Input::Shutdown(ack) => {
                self.hand_off();
                return Some(ack);
            }
        }
        None
    }

    /// Hand each range this node leads to its most caught-up live
    /// follower; Raft completes a transfer once the follower has
    /// everything. Called on every pass while stopping, so a transfer Raft
    /// dropped (it gives up after an election timeout) is tried again.
    fn hand_off(&mut self) {
        if self.single {
            return;
        }
        for (_, mut x) in self.store.replicas_mut() {
            if x.is_leader()
                && !x.transferring()
                && let Some(to) = x.transfer_target()
            {
                x.transfer_leader(to);
            }
        }
    }

    /// The change a node request asks of the table of nodes, checked
    /// against it and, for a removal, against the meta range's voters as
    /// this leader sees them (R-REPL-4b): the nodes left must hold a live
    /// majority. A follower checks nothing: its proposal fails anyway.
    fn node_change(&mut self, range: u32, req: pb::NodesRequest) -> Result<NodeChange, Error> {
        use pb::nodes_request::Action;
        if req.slots.len() > zeta_core::db::MAX_NODE_CHANGE {
            return Err(Error::LimitExceeded("nodes in a request"));
        }
        let me = self.id;
        let table = self.meta.nodes();
        let now = Instant::now();
        let window = self.live_window();
        let heard = self.heard.clone();
        let x = self.replica(range);
        let action = req.action();
        let remove = match action {
            Action::List => {
                return Err(Error::InvalidArgument("listing changes nothing".into()));
            }
            Action::Zone => {
                return match req.slots.as_slice() {
                    [slot] if !req.zone.is_empty() => Ok(NodeChange::Zone(*slot, req.zone)),
                    _ => Err(Error::InvalidArgument(
                        "a zone report names one node and its zone".into(),
                    )),
                };
            }
            Action::Admit => {
                if req.slots.is_empty() {
                    return Err(Error::InvalidArgument("name the nodes to admit".into()));
                }
                if let Some(s) = req
                    .slots
                    .iter()
                    .find(|s| !table.get(s).is_some_and(|n| n.removed))
                {
                    return Err(Error::InvalidArgument(format!("node {s} is not removed")));
                }
                return Ok(NodeChange::Admit(req.slots));
            }
            Action::Remove => req.slots,
            Action::Evacuate => {
                let slots: Vec<u64> = table
                    .iter()
                    .filter(|(_, n)| n.zone == req.zone && !n.removed)
                    .map(|(&s, _)| s)
                    .collect();
                if req.zone.is_empty() || slots.is_empty() {
                    return Err(Error::InvalidArgument(format!(
                        "no node that is not removed reported zone {:?}",
                        req.zone
                    )));
                }
                slots
            }
        };
        if remove.is_empty() {
            return Err(Error::InvalidArgument("name the nodes to remove".into()));
        }
        if !x.is_leader() {
            return Ok(NodeChange::Remove(remove));
        }
        let (voters, learners) = x.conf();
        if let Some(s) = remove.iter().find(|&&s| {
            !voters.iter().chain(&learners).any(|&v| slot_of(v) == s) && !table.contains_key(&s)
        }) {
            return Err(Error::InvalidArgument(format!("there is no node {s}")));
        }
        let gone = |v: u64| {
            let s = slot_of(v);
            remove.contains(&s) || table.get(&s).is_some_and(|n| n.removed)
        };
        let left = voters.iter().filter(|&&v| !gone(v)).count();
        let live = voters
            .iter()
            .filter(|&&v| {
                !gone(v)
                    && (v == me
                        || heard
                            .get(&v)
                            .is_some_and(|t| now.duration_since(*t) < window))
            })
            .count();
        if left == 0 {
            return Err(Error::InvalidArgument(
                "that would remove every node of the cluster".into(),
            ));
        }
        if live * 2 <= left {
            return Err(Error::InvalidArgument(format!(
                "that would leave {live} live of {left} nodes, not a majority"
            )));
        }
        Ok(NodeChange::Remove(remove))
    }

    /// How recently a member must have been heard from to count as live:
    /// two election timeouts.
    fn live_window(&self) -> Duration {
        self.cfg.tick * 2 * self.cfg.tuning.election_ticks as u32
    }

    fn token(&mut self, w: Waiter) -> Token {
        let t = self.next_token;
        self.next_token += 1;
        self.waiting.insert(t, w);
        t
    }

    /// Propose something that is not a batched write in `range`, after
    /// the range's writes queued before it.
    fn propose(&mut self, range: u32, p: Proposal) {
        self.flush_batch(range);
        self.replica(range).propose(p);
    }

    /// A range of a client request: `request_range` bounds it by the
    /// node's range count.
    fn replica(&mut self, range: u32) -> zeta_replica::store::Guard<'_> {
        // Invariant: every request's range is below the count, and the
        // store opened them all.
        self.store
            .replica_mut(range)
            .expect("requests name ranges the store holds")
    }

    /// Queue a write or a transaction for the range's next entry, which
    /// the pass proposes once it has drained its inputs (group commit).
    fn batch(&mut self, range: u32, op: Prepared, bytes: usize, reply: ReplyTx) {
        let (batch, batch_bytes) = &self.batches[range as usize];
        if batch.len() >= self.cfg.max_batch || batch_bytes + bytes > self.cfg.max_batch_bytes {
            self.flush_batch(range);
        }
        let t = self.token(Waiter::Write(reply));
        let (batch, batch_bytes) = &mut self.batches[range as usize];
        batch.push((t, op));
        *batch_bytes += bytes;
    }

    fn flush_batch(&mut self, range: u32) {
        let (batch, bytes) = &mut self.batches[range as usize];
        if !batch.is_empty() {
            *bytes = 0;
            let p = Proposal::Write(std::mem::take(batch));
            self.replica(range).propose(p);
        }
    }

    fn flush_batches(&mut self) {
        for r in 0..self.batches.len() as u32 {
            self.flush_batch(r);
        }
    }

    fn leads_any(&self) -> bool {
        self.store
            .ranges()
            .any(|r| self.store.replica(r).is_some_and(|x| x.is_leader()))
    }

    fn ready(&mut self) {
        let Driver {
            store,
            peers,
            addrs,
            waiting,
            leaders,
            status,
            quorum_debt,
            thread,
            maintains,
            maintain_every,
            next_maintain,
            next_tick,
            epoch,
            cfg,
            ..
        } = self;
        let mut debt: Option<Debt> = None;
        for (range, mut x) in store.replicas_mut() {
            let mut send = |msgs: Vec<RaftMessage>| {
                for m in msgs {
                    if let Some(tx) = peers.get(&slot_of(m.to)) {
                        let _ = tx.try_send(PeerMsg::Raft(range, m));
                    }
                }
            };
            // Each entry's replies leave as soon as it is applied. A
            // `NotLeader` among them gets the leader known before this
            // call; the ones after it, below, the leader known after.
            let hint = addrs.get(&slot_of(x.leader_id())).cloned();
            let mut reply = |t: Token, _: u64, r: Result<Reply, Error>| {
                if let Some(Waiter::Write(tx)) = waiting.remove(&t) {
                    let _ = tx.send(r.map_err(|e| with_hint(e, &hint)));
                }
            };
            if let Err(e) = x.handle_ready_with(Some(&mut send), Some(&mut reply)) {
                // Invariant: a replica whose storage failed must not continue
                // (it may have lost data it acknowledged to its peers).
                fatal(&e);
                std::process::abort();
            }
            // The status first, then the leader with Release: a reader
            // that sees the leader sees a status at least this new.
            let s = &status[range as usize];
            s.term.store(x.term(), Ordering::Relaxed);
            s.commit.store(x.committed(), Ordering::Relaxed);
            s.applied.store(x.applied(), Ordering::Relaxed);
            s.last_index.store(x.last_index(), Ordering::Relaxed);
            s.lease.store(x.lease_ticks_left(), Ordering::Relaxed);
            leaders[range as usize].store(x.leader_id(), Ordering::Release);
            let stale = s.stale_reads_at.load(Ordering::Relaxed);
            x.want_fresh(stale != 0 && now_ms().saturating_sub(stale) < FRESH_WANTED_FOR_MS);
            x.publish_read_gate(zeta_replica::lease_until(
                x.lease_ticks_left(),
                next_tick.saturating_duration_since(*epoch).as_nanos() as u64,
                cfg.tick.as_nanos() as u64,
            ));
            if let Some(q) = x.quorum_debt()
                && debt.is_none_or(|d| q.pressure() > d.pressure())
            {
                debt = Some(q);
            }
            let hint = addrs.get(&slot_of(x.leader_id())).cloned();
            let fix = |e: Error| with_hint(e, &hint);
            let out = x.take_output();
            for m in out.messages {
                if let Some(tx) = peers.get(&slot_of(m.to)) {
                    let _ = tx.try_send(PeerMsg::Raft(range, m));
                }
            }
            for m in out.peer_messages {
                if let Some(tx) = peers.get(&slot_of(m.to)) {
                    let _ = tx.try_send(PeerMsg::Peer(range, m));
                }
            }
            for (t, _, r) in out.replies {
                if let Some(Waiter::Write(tx)) = waiting.remove(&t) {
                    let _ = tx.send(r.map_err(fix));
                }
            }
            for (t, r) in out.reads {
                if let Some(Waiter::Read(tx)) = waiting.remove(&t) {
                    let _ = tx.send(r.map_err(fix));
                }
            }
        }
        // Invariant: no code panics while holding this lock.
        *quorum_debt[*thread].lock().expect("debt lock poisoned") = debt;
        let now = Instant::now();
        let due = *maintains
            && (now >= *next_maintain
                || store.engine().active_bytes() >= store.engine().memtable_bytes());
        if !due {
            return;
        }
        *next_maintain = now + *maintain_every;
        if let Err(e) = store.maintain() {
            // Invariant: as above, a failed log or engine is fatal.
            fatal(&e);
            std::process::abort();
        }
    }
}

/// Name the leader in a `NotLeader` error that names none, if it is known.
fn with_hint(e: Error, hint: &Option<String>) -> Error {
    match e {
        Error::NotLeader { leader: None } => Error::NotLeader {
            leader: hint.clone(),
        },
        e => e,
    }
}

/// Whether `dir` holds a file whose name starts with `prefix`.
fn holds(dir: &std::path::Path, prefix: &str) -> bool {
    std::fs::read_dir(dir).is_ok_and(|d| {
        d.flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with(prefix))
    })
}

/// With the log in a directory of its own, refuse to start on two
/// directories that do not belong together: a log left behind in the data
/// directory (`--log-dir` added to an existing node), or state with no log
/// or a log with no state (a lost, empty or wrong volume). A node started
/// on either would forget its votes or acknowledged writes (E-0094).
fn check_log_dir(cfg: &Config) -> Result<(), Error> {
    let Some(log_dir) = &cfg.log_dir else {
        return Ok(());
    };
    let same = |a: &std::path::Path, b: &std::path::Path| {
        a == b
            || a.canonicalize()
                .ok()
                .is_some_and(|a| b.canonicalize().ok() == Some(a))
    };
    if same(log_dir, &cfg.data) {
        return Ok(());
    }
    let refuse = |why: String| {
        Err(Error::InvalidArgument(format!(
            "{why}; the data directory {} and the log directory {} must be used \
             together (a node that never held data may start over with both empty)",
            cfg.data.display(),
            log_dir.display()
        )))
    };
    if holds(&cfg.data, "raft-") {
        return refuse(
            "the data directory holds log segments (raft-*.log): move them to the log directory"
                .into(),
        );
    }
    match (holds(&cfg.data, "state-"), holds(log_dir, "raft-")) {
        (true, false) => refuse("the data directory has state but the log directory no log".into()),
        (false, true) => {
            refuse("the log directory has a log but the data directory no state".into())
        }
        _ => Ok(()),
    }
}

/// With the log apart, mark both directories with one random store id
/// when they are new, and refuse two that carry different ones: each
/// holds a valid store, but of different nodes or clusters, and the state
/// would be replayed against another node's log.
fn pair_log_dir(cfg: &Config) -> Result<(), Error> {
    let Some(log_dir) = &cfg.log_dir else {
        return Ok(());
    };
    let read = |dir: &std::path::Path| -> Result<Option<String>, Error> {
        match std::fs::read_to_string(dir.join("STORE")) {
            Ok(s) => Ok(Some(s.trim().to_string())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(unavailable(e)),
        }
    };
    let (data, log) = (read(&cfg.data)?, read(log_dir)?);
    let id = match (&data, &log) {
        (Some(d), Some(l)) if d == l => return Ok(()),
        (Some(d), Some(l)) => {
            return Err(Error::InvalidArgument(format!(
                "the data directory {} belongs to store {d} and the log directory {} to store {l}: \
                 they are not one node's",
                cfg.data.display(),
                log_dir.display()
            )));
        }
        // One side marked: the other is new (check_log_dir refused state
        // without a log and a log without state).
        (Some(id), None) | (None, Some(id)) => id.clone(),
        (None, None) => {
            use std::hash::BuildHasher;
            let r = std::collections::hash_map::RandomState::new().hash_one(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos()),
            );
            format!("{r:016x}")
        }
    };
    if data.is_none() {
        write_file(&cfg.data, "STORE", &format!("{id}\n"))?;
    }
    if log.is_none() {
        write_file(log_dir, "STORE", &format!("{id}\n"))?;
    }
    Ok(())
}

/// Refuse to start on data written with another number of ranges: the
/// keyspaces would map to other ranges. The count is kept in the data
/// directory's `RANGES` file; data from before ranges has one.
fn check_ranges(cfg: &Config) -> Result<(), Error> {
    let path = cfg.data.join("RANGES");
    let existing = match std::fs::read_to_string(&path) {
        Ok(s) => Some(s.trim().parse::<u32>().map_err(|_| {
            Error::Corruption(format!("{} does not hold a range count", path.display()))
        })?),
        // Data from before ranges, if any log segment or engine file is
        // there. Anything else (`lost+found` on a fresh volume, a
        // `RANGES.tmp` from a crash during the first start) is not.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => has_data(cfg).then_some(1),
        Err(e) => return Err(unavailable(e)),
    };
    match existing {
        Some(n) if n != cfg.ranges => Err(Error::InvalidArgument(format!(
            "the data in {} has {n} ranges, not {}",
            cfg.data.display(),
            cfg.ranges
        ))),
        Some(_) if path.exists() => Ok(()),
        _ => {
            use std::io::Write;
            std::fs::create_dir_all(&cfg.data).map_err(unavailable)?;
            let tmp = cfg.data.join("RANGES.tmp");
            let mut f = std::fs::File::create(&tmp).map_err(unavailable)?;
            writeln!(f, "{}", cfg.ranges).map_err(unavailable)?;
            f.sync_all().map_err(unavailable)?;
            std::fs::rename(&tmp, &path).map_err(unavailable)?;
            std::fs::File::open(&cfg.data)
                .and_then(|d| d.sync_all())
                .map_err(unavailable)
        }
    }
}

pub use zeta_replica::membership::{SLOT_BITS, slot_of};
use zeta_replica::membership::{must_hand_off, plan_member_change};

/// How long an announcement counts: a joining node repeats it every
/// second until it is settled.
const ANNOUNCE_TTL: Duration = Duration::from_secs(5);

/// At most this many peers learned after the start (E-0114).
const MAX_LEARNED_PEERS: usize = 256;

/// What a node with empty data does after asking its peers (E-0114).
#[derive(Debug, PartialEq, Eq)]
enum Start {
    /// Found the cluster: no peer belongs to a formed one, and every peer
    /// answered, so every founder sees the same.
    Found,
    /// Join the formed cluster some peer belongs to, as a new replica.
    Join,
    /// Ask again: some peer did not answer.
    Wait,
}

/// From the peers' `replies`, and the slots this node would found the
/// cluster with.
fn decide_start(replies: &[Option<ipb::PeerProbeReply>], founders: &[u64]) -> Start {
    use ipb::peer_probe_reply::State;
    let answered = replies.iter().flatten();
    if answered.clone().any(|r| {
        // A cluster founded with other slots (its size changed before it
        // formed) is joined too: this node would not be one of its voters.
        r.state() == State::Formed || (r.state() == State::Founding && r.voters != founders)
    }) {
        Start::Join
    } else if replies.iter().all(Option::is_some) && answered.clone().all(|r| r.voters == founders)
    {
        Start::Found
    } else {
        // Some peer is not answering, or would found with other slots: its
        // arguments are still being changed.
        Start::Wait
    }
}

/// This node's replica id: read from its data, or for empty data decided
/// with its peers and recorded (E-0114). While deciding, the node answers
/// its peers' probes from `listener`.
async fn identity(cfg: &Config, listener: &TcpListener) -> Result<u64, Error> {
    let path = cfg.data.join("NODE");
    match std::fs::read_to_string(&path) {
        Ok(s) => {
            let id: u64 = s.trim().parse().map_err(|_| {
                Error::Corruption(format!("{} does not hold a replica id", path.display()))
            })?;
            if slot_of(id) != cfg.id {
                return Err(Error::InvalidArgument(format!(
                    "the data in {} is node {}'s, not node {}'s",
                    cfg.data.display(),
                    slot_of(id),
                    cfg.id
                )));
            }
            return Ok(id);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(unavailable(e)),
    }
    // Data from before replica ids keeps id = slot, and is not marked: if
    // only its log directory survived, the store refuses it, and the
    // node must not be recorded under an id.
    if has_data(cfg) {
        return Ok(cfg.id);
    }
    // A node alone, or a cluster decided with the peers.
    let id = if cfg.peers.len() <= 1 {
        cfg.id
    } else {
        match probe_until_decided(cfg, listener).await {
            Start::Found => {
                tracing::info!(node = cfg.id, "founding the cluster");
                cfg.id
            }
            _ => {
                use std::hash::BuildHasher;
                let r = std::collections::hash_map::RandomState::new().hash_one(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |d| d.as_nanos()),
                );
                // A 32-bit incarnation, never 0: ids stay readable, and a
                // slot's replicas collide with odds of one in two billion.
                let id = cfg.id | (u64::from(r as u32) | 1) << SLOT_BITS;
                tracing::info!(
                    node = cfg.id,
                    replica = id,
                    "data is empty and the cluster exists: joining as a new replica"
                );
                id
            }
        }
    };
    write_file(&cfg.data, "NODE", &format!("{id}\n"))?;
    Ok(id)
}

/// Whether the data or log directory holds data already: a log segment or
/// an engine file.
fn has_data(cfg: &Config) -> bool {
    std::iter::once(&cfg.data).chain(&cfg.log_dir).any(|dir| {
        std::fs::read_dir(dir).is_ok_and(|d| {
            d.flatten().any(|e| {
                let n = e.file_name();
                let n = n.to_string_lossy();
                n.starts_with("raft-") || n.starts_with("state-")
            })
        })
    })
}

/// In a node's data directory once the node learns it was removed from
/// the cluster (R-REPL-4b): it then refuses to start with that data. The
/// removal may not be durable in its state yet, and nothing reaches a
/// removed node to tell it again.
const REMOVED_FILE: &str = "REMOVED";

fn removed_error(slot: u64) -> Error {
    Error::InvalidArgument(format!(
        "node {slot} was removed from the cluster; to bring it back, admit it \
         and start it with empty data"
    ))
}

/// Whether this node may have lost log entries it acknowledged
/// (`Ack::Memory`, E-0189): those may have been only in the process's
/// memory, so any start that does not follow a clean stop may have lost
/// some. A clean stop leaves a `CLEAN` file in the data directory, which
/// is removed, durably, before anything else is acknowledged. A node on
/// new data has nothing to forget.
///
/// The returned [`Recovery`] counts the replicas still recovering; a
/// clean stop before they all have leaves no `CLEAN` file, so the next
/// start is still treated as forgetful.
fn forgetful(cfg: &Config) -> Result<(bool, Arc<Recovery>), Error> {
    let clean = cfg.data.join("CLEAN");
    let was_clean = match std::fs::remove_file(&clean) {
        Ok(()) => {
            std::fs::File::open(&cfg.data)
                .and_then(|d| d.sync_all())
                .map_err(unavailable)?;
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(unavailable(e)),
    };
    let forgetful = has_data(cfg) && !was_clean;
    let recovering = if forgetful { u64::from(cfg.ranges) } else { 0 };
    Ok((
        forgetful,
        Arc::new(Recovery {
            recovering: AtomicU64::new(recovering),
        }),
    ))
}

/// How many of the node's replicas are still recovering from a start
/// that did not follow a clean stop.
struct Recovery {
    recovering: AtomicU64,
}

impl Recovery {
    /// Whether a range is still recovering.
    fn any(&self) -> bool {
        self.recovering.load(Ordering::Acquire) > 0
    }

    fn recovered(&self) {
        let _ = self
            .recovering
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
    }
}

impl CleanStop {
    /// After the replica threads have stopped: wait for the log to be
    /// durable, then record the clean stop, unless a replica was still
    /// recovering. Bounded: a disk that does not answer leaves no record,
    /// and the next start is treated as forgetful, which is safe.
    async fn finish(&self) {
        if self.recovery.any() {
            return;
        }
        let log = self.log.clone();
        let synced = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || zeta_replica::log::LogWriter::wait_all(&*log)),
        )
        .await;
        if !matches!(synced, Ok(Ok(Ok(())))) {
            tracing::warn!("the log did not become durable in time; the next start will recover");
            return;
        }
        if let Err(e) = write_file(&self.dir, "CLEAN", "") {
            tracing::warn!(error = %e, "cannot record the clean stop");
        }
    }
}

/// Write `name` in `dir` durably, replacing it at once.
fn write_file(dir: &std::path::Path, name: &str, contents: &str) -> Result<(), Error> {
    use std::io::Write;
    std::fs::create_dir_all(dir).map_err(unavailable)?;
    let tmp = dir.join(format!("{name}.tmp"));
    let mut f = std::fs::File::create(&tmp).map_err(unavailable)?;
    f.write_all(contents.as_bytes()).map_err(unavailable)?;
    f.sync_all().map_err(unavailable)?;
    std::fs::rename(&tmp, dir.join(name)).map_err(unavailable)?;
    std::fs::File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(unavailable)
}

/// Ask every peer until they agree this node should found the cluster or
/// join it, answering their own probes meanwhile: this node is empty and
/// undecided.
async fn probe_until_decided(cfg: &Config, listener: &TcpListener) -> Start {
    let ask = ipb::PeerProbe {
        slot: cfg.id,
        id: 0,
        joining: false,
        ranges: cfg.ranges,
        addr: String::new(),
    };
    let addrs: Vec<String> = cfg
        .peers
        .iter()
        .filter(|(slot, _)| **slot != cfg.id)
        .map(|(_, a)| a.clone())
        .collect();
    let founders: Vec<u64> = cfg.peers.keys().copied().collect();
    let decided = async {
        let mut said = Instant::now();
        // Short at first: nodes starting together decide within moments
        // of each other, before any of them can hold an election.
        let mut pause = Duration::from_millis(20);
        loop {
            let replies = probe_all(&addrs, &ask).await;
            match decide_start(&replies, &founders) {
                Start::Wait => {
                    if said.elapsed() >= Duration::from_secs(10) {
                        let n = replies.iter().flatten().count();
                        tracing::info!(
                            node = cfg.id,
                            answered = n,
                            peers = replies.len(),
                            "waiting for every peer before founding the cluster"
                        );
                        said = Instant::now();
                    }
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_secs(1));
                }
                d => return d,
            }
        }
    };
    tokio::pin!(decided);
    // Each answer is a task of its own, at most 64 at once.
    let answering = Arc::new(tokio::sync::Semaphore::new(64));
    loop {
        tokio::select! {
            d = &mut decided => return d,
            a = listener.accept() => {
                if let (Ok((stream, _)), Ok(permit)) = (a, answering.clone().try_acquire_owned()) {
                    let voters = founders.clone();
                    tokio::spawn(async move {
                        answer_probe(stream, |_| ipb::PeerProbeReply {
                            state: ipb::peer_probe_reply::State::Empty as i32,
                            id: 0,
                            voters,
                            removed: false,
                        })
                        .await;
                        drop(permit);
                    });
                }
            }
        }
    }
}

/// Ask every address at once; the replies in the addresses' order.
async fn probe_all(addrs: &[String], ask: &ipb::PeerProbe) -> Vec<Option<ipb::PeerProbeReply>> {
    let mut set = tokio::task::JoinSet::new();
    for (i, a) in addrs.iter().enumerate() {
        let (a, ask) = (a.clone(), ask.clone());
        set.spawn(async move { (i, probe_peer(&a, &ask).await) });
    }
    let mut out = vec![None; addrs.len()];
    while let Some(r) = set.join_next().await {
        if let Ok((i, reply)) = r {
            out[i] = reply;
        }
    }
    out
}

/// Ask one peer; `None` if it does not answer within two seconds.
async fn probe_peer(addr: &str, ask: &ipb::PeerProbe) -> Option<ipb::PeerProbeReply> {
    let exchange = async {
        let mut s = dial_peer(addr).await.ok()?;
        let mut buf = BytesMut::new();
        wire::encode_frame(&mut buf, &node_frame(Body::Probe(ask.clone())));
        s.write_all(&buf).await.ok()?;
        let body = read_frame(&mut s, |_| MAX_PROBE_FRAME).await?;
        match decode_node_frame(body)? {
            Body::ProbeReply(r) => Some(r),
            _ => None,
        }
    };
    tokio::time::timeout(Duration::from_secs(2), exchange)
        .await
        .ok()
        .flatten()
}

/// Answer one probe on `stream` with `reply`, then close. Anything else
/// on the connection closes it.
async fn answer_probe(
    mut stream: TcpStream,
    reply: impl FnOnce(&ipb::PeerProbe) -> ipb::PeerProbeReply,
) {
    let read = read_frame(&mut stream, |_| MAX_PROBE_FRAME);
    let Ok(Some(body)) = tokio::time::timeout(Duration::from_secs(2), read).await else {
        return;
    };
    if let Some(Body::Probe(ask)) = decode_node_frame(body) {
        let _ = send_probe_reply(&mut stream, reply(&ask)).await;
    }
}

async fn send_probe_reply(stream: &mut TcpStream, reply: ipb::PeerProbeReply) -> Option<()> {
    let mut buf = BytesMut::new();
    wire::encode_frame(&mut buf, &node_frame(Body::ProbeReply(reply)));
    stream.write_all(&buf).await.ok()
}

/// The largest hello, probe or probe reply accepted.
const MAX_PROBE_FRAME: usize = 1024;

fn node_frame(body: Body) -> ipb::NodeFrame {
    ipb::NodeFrame { body: Some(body) }
}

/// A frame's body as a node reads it; `None` if it does not decode or is
/// empty.
fn decode_node_frame(body: Bytes) -> Option<Body> {
    <ipb::NodeFrame as prost::Message>::decode(body).ok()?.body
}

/// Read the next frame on a connection (R-WIRE-1): its encoded `Frame`.
/// `limit` gives the largest accepted for the frame's first byte, the tag
/// of the field its `oneof` holds, so each kind of frame has its own limit
/// before its body is read. `None` once the connection ends, or if it
/// breaks the protocol.
pub(crate) async fn read_frame(
    rd: &mut (impl tokio::io::AsyncRead + Unpin),
    limit: impl Fn(u8) -> usize,
) -> Option<Bytes> {
    let mut prefix = wire::FramePrefix::default();
    let len = loop {
        if let Some(n) = prefix.push(rd.read_u8().await.ok()?).ok()? {
            break n;
        }
    };
    if len == 0 {
        // An empty frame holds nothing, which the caller refuses.
        return Some(Bytes::new());
    }
    let tag = rd.read_u8().await.ok()?;
    if len > limit(tag) as u64 {
        return None;
    }
    // Grow the buffer as bytes arrive, rather than trusting the length
    // for the allocation.
    let mut body = Vec::with_capacity((len as usize).min(1 << 20));
    body.push(tag);
    match rd.take(len - 1).read_to_end(&mut body).await {
        Ok(n) if n as u64 == len - 1 => Some(Bytes::from(body)),
        _ => None,
    }
}

/// The largest frame a node accepts by its first byte (the `NodeFrame`
/// field tag): requests up to `MAX_FRAME_BODY`, replica messages up to
/// `MAX_PEER_FRAME` and only after a hello, hellos and probes up to
/// `MAX_PROBE_FRAME`, anything else not at all.
fn node_frame_limit(tag: u8, hello_ok: bool) -> usize {
    match tag {
        0x0A => MAX_FRAME_BODY,
        0x1A if hello_ok => MAX_PEER_FRAME,
        0x22 | 0x2A | 0x32 => MAX_PROBE_FRAME,
        _ => 0,
    }
}

/// A node that joined tells its peers it is there, and where: once a second
/// until it is a voter in every range and the only member of its slot,
/// then every ten seconds (E-0114).
async fn announce(ctx: Arc<Ctx>) {
    let ask = ipb::PeerProbe {
        slot: ctx.cfg.id,
        id: ctx.id,
        joining: true,
        ranges: ctx.cfg.ranges,
        addr: ctx.cfg.peers.get(&ctx.cfg.id).cloned().unwrap_or_default(),
    };
    let addrs: Vec<String> = ctx
        .cfg
        .peers
        .iter()
        .filter(|(slot, _)| **slot != ctx.cfg.id)
        .map(|(_, a)| a.clone())
        .collect();
    loop {
        probe_all(&addrs, &ask).await;
        // This node's own leaders learn of it too.
        ctx.probe_reply(&ask);
        // Once settled, still now and then: a peer that restarts with the
        // arguments it had before the cluster grew learns the address again.
        let pause = if ctx.settled() { 10 } else { 1 };
        tokio::time::sleep(Duration::from_secs(pause)).await;
    }
}

/// The change feed retention, in milliseconds, for `--cdc-retention`; 0
/// for the default day (R-CDC-5).
fn retention_ms(r: Option<Duration>) -> u64 {
    r.map_or(0, |d| d.as_millis().clamp(1, u64::MAX as u128) as u64)
}

/// Below this share of free space on the data volume, change feeds keep
/// delete markers for at most [`CDC_SHORT_RETENTION`] (R-CDC-5).
const CDC_DISK_LOW: f64 = 0.10;
const CDC_SHORT_RETENTION: Duration = Duration::from_secs(3600);

/// Parse a duration such as `90m`, `24h`, `7d` or `3600s`.
pub fn parse_duration(s: &str) -> Option<Duration> {
    let split = s.find(|c: char| !c.is_ascii_digit())?;
    let (n, unit) = s.split_at(split);
    let n: u64 = n.parse().ok()?;
    let secs = match unit {
        "s" => n,
        "m" => n.checked_mul(60)?,
        "h" => n.checked_mul(3600)?,
        "d" => n.checked_mul(86_400)?,
        _ => return None,
    };
    Some(Duration::from_secs(secs))
}

/// The share of the data volume that is free, if it can be read.
fn free_share(dir: &std::path::Path) -> Option<f64> {
    let s = rustix::fs::statvfs(dir).ok()?;
    (s.f_blocks > 0).then(|| s.f_bavail as f64 / s.f_blocks as f64)
}

/// Keep change feeds' delete markers within the disk (R-CDC-5): every ten
/// seconds, while less than [`CDC_DISK_LOW`] of the data volume is free,
/// this node's leaders propose a retention of at most an hour, so every
/// replica purges older markers; the configured one otherwise.
async fn cdc_disk_budget(ctx: Arc<Ctx>) {
    let configured = retention_ms(ctx.cfg.cdc_retention);
    let short = CDC_SHORT_RETENTION.as_millis() as u64;
    let mut low = false;
    loop {
        let now_low = free_share(&ctx.cfg.data).is_some_and(|f| f < CDC_DISK_LOW);
        if now_low != low {
            low = now_low;
            if low {
                tracing::warn!(
                    "the data volume is nearly full: change feeds keep deletions for an hour"
                );
            } else {
                tracing::info!("the data volume has room again: change feed retention restored");
            }
        }
        let ms = if low {
            match configured {
                0 => short,
                c => c.min(short),
            }
        } else {
            configured
        };
        ctx.cdc_retention.store(ms, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
}

/// How long a range is advanced more often after its leader last served a
/// `session` or `bounded` read as a strong one (E-0154).
const FRESH_WANTED_FOR_MS: u64 = 10_000;

/// How often a node asks its peers whether it was removed.
const REMOVAL_CHECK_EVERY: Duration = Duration::from_secs(10);

/// Ask every peer, now and then, whether this node was removed from the
/// cluster (R-REPL-4b). Only the meta range's leader says so. Told it was,
/// the node marks its data, as it does when it applies its removal
/// itself, and stops being ready.
async fn check_removed(ctx: Arc<Ctx>) {
    let ask = ipb::PeerProbe {
        slot: ctx.cfg.id,
        id: ctx.id,
        joining: false,
        ranges: ctx.cfg.ranges,
        addr: String::new(),
    };
    let addrs: Vec<String> = ctx
        .cfg
        .peers
        .iter()
        .filter(|(slot, _)| **slot != ctx.cfg.id)
        .map(|(_, a)| a.clone())
        .collect();
    loop {
        let told = probe_all(&addrs, &ask)
            .await
            .into_iter()
            .flatten()
            .any(|r| r.removed);
        if told && !ctx.removed.load(Ordering::Acquire) {
            tracing::warn!("the meta range's leader says this node was removed from the cluster");
            // The data first: once readiness says so, the node may be
            // stopped, and it must not start on this data again.
            if let Err(e) = write_file(&ctx.cfg.data, REMOVED_FILE, "removed from the cluster\n") {
                tracing::error!(error = %e, "cannot mark the data as removed");
            }
            ctx.removed.store(true, Ordering::Release);
            return;
        }
        tokio::time::sleep(REMOVAL_CHECK_EVERY).await;
    }
}

/// How long dialing a peer may take. Each attempt resolves the peer's
/// name again: a peer that moved (a pod rescheduled under the same name)
/// is found once DNS has its new address, instead of after the kernel
/// gives up on the old one, about two minutes later.
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// How long data sent to a peer may stay unacknowledged before the
/// connection is dropped and dialed again (Linux). Without it, a peer that
/// vanished without closing the connection (power loss, a partition, a
/// pod whose address went away) keeps taking writes until the socket
/// buffer fills, and is noticed only many minutes later.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) const PEER_USER_TIMEOUT: Duration = Duration::from_secs(5);

/// Dial `addr`, giving up after [`PEER_CONNECT_TIMEOUT`].
pub(crate) async fn dial_peer(addr: &str) -> std::io::Result<TcpStream> {
    let s = tokio::time::timeout(PEER_CONNECT_TIMEOUT, TcpStream::connect(addr))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timed out"))??;
    let _ = s.set_nodelay(true);
    #[cfg(target_os = "linux")]
    {
        let _ = socket2::SockRef::from(&s).set_tcp_user_timeout(Some(PEER_USER_TIMEOUT));
    }
    Ok(s)
}

/// An outgoing connection to one peer, reconnecting as needed. Each
/// connection starts with a hello naming this node's range count.
fn spawn_peer(addr: String, ranges: u32, hlc: Arc<Hlc>) -> mpsc::Sender<PeerMsg> {
    let (tx, mut rx) = mpsc::channel::<PeerMsg>(4096);
    tokio::spawn(async move {
        let mut backoff = Duration::from_millis(20);
        let mut buf = BytesMut::with_capacity(256 << 10);
        loop {
            let mut stream = match dial_peer(&addr).await {
                // The backoff resets only once a write succeeds: a peer
                // that accepts and closes at once (one refusing this node's
                // hello, say) must not be redialed in a tight loop.
                Ok(s) => s,
                Err(_) => {
                    // Drop what queued up while unreachable: it is stale.
                    while rx.try_recv().is_ok() {}
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                    continue;
                }
            };
            wire::encode_frame(
                &mut buf,
                &node_frame(Body::Hello(ipb::PeerHello { ranges })),
            );
            let (mut rd, mut wr) = stream.split();
            let mut scratch = [0u8; 64];
            loop {
                tokio::select! {
                    m = rx.recv() => {
                        let Some(m) = m else { return };
                        encode_peer(&mut buf, m, hlc.peek());
                        while buf.len() < (1 << 20) {
                            match rx.try_recv() {
                                Ok(m) => encode_peer(&mut buf, m, hlc.peek()),
                                Err(_) => break,
                            }
                        }
                        if wr.write_all(&buf).await.is_err() {
                            buf.clear();
                            break;
                        }
                        buf.clear();
                        backoff = Duration::from_millis(20);
                    }
                    // The peer never writes on this connection, so a read
                    // returns only once it closed it or it broke. A peer
                    // that restarted elsewhere (a pod with a new address)
                    // would otherwise get the next message on the old
                    // connection, where it is lost until the connection
                    // times out (E-0112): redial at once instead.
                    r = rd.read(&mut scratch) => {
                        if matches!(r, Ok(0) | Err(_)) {
                            buf.clear();
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_secs(1));
                            break;
                        }
                    }
                }
            }
        }
    });
    tx
}

/// Log a peer's timestamp refused for being `ahead` ms ahead of this
/// node's clock, at most once a second: a bad clock sends many.
fn clock_jump(ahead: u64) {
    static LAST: AtomicU64 = AtomicU64::new(0);
    if once_per_second(&LAST) {
        tracing::warn!(
            ahead_ms = ahead,
            "dropped a peer message: its clock is ahead of ours"
        );
    }
}

/// A frame between nodes, stamped with the sender's HLC (R-TXN-7).
fn encode_peer(buf: &mut BytesMut, m: PeerMsg, hlc: u64) {
    use ipb::replica_message::Kind;
    let (range, kind) = match m {
        PeerMsg::Raft(r, m) => (
            r,
            Kind::Raft(Bytes::from(
                m.write_to_bytes()
                    .expect("encoding a raft message into memory cannot fail"),
            )),
        ),
        PeerMsg::Peer(r, m) => (r, Kind::Peer(m)),
    };
    let m = ipb::ReplicaMessage {
        range,
        hlc,
        kind: Some(kind),
    };
    wire::encode_frame(buf, &node_frame(Body::Replica(m)));
}

fn error_response(e: &Error) -> pb::Response {
    pb::Response {
        result: Some(pb::response::Result::Error(wire::error_to_pb(e))),
        ..Default::default()
    }
}

async fn handle_conn(mut stream: TcpStream, ctx: Arc<Ctx>) {
    let _ = stream.set_nodelay(true);
    let Some(first) = read_frame(&mut stream, |t| node_frame_limit(t, false)).await else {
        return;
    };
    let Some(first) = decode_node_frame(first.clone()).map(|b| (b, first)) else {
        return;
    };
    // A probe comes alone on a connection of its own (E-0114).
    if let Body::Probe(ask) = &first.0 {
        let _ = send_probe_reply(&mut stream, ctx.probe_reply(ask)).await;
        return;
    }
    // A connection that opens with a request is a client's. Peers are never
    // refused: the cluster needs them.
    let _client = match &first.0 {
        Body::Request(req) => match ctx.client_conns.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                let mut buf = BytesMut::new();
                let e = Error::Overloaded {
                    retry_after_ms: None,
                };
                wire::response_frame(&mut buf, req.id, error_response(&e));
                let _ = stream.write_all(&buf).await;
                return;
            }
        },
        _ => None,
    };
    let mut first = Some(first);
    let (rd, mut wr) = stream.into_split();
    let mut rd = BufReader::with_capacity(256 << 10, rd);
    let (resp_tx, mut resp_rx) =
        mpsc::channel::<(u64, pb::Response)>(ctx.cfg.max_inflight_per_conn);
    let writer = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(64 << 10);
        while let Some((id, resp)) = resp_rx.recv().await {
            wire::response_frame(&mut buf, id, resp);
            // Coalesce whatever else is ready into the same write.
            while buf.len() < (256 << 10) {
                match resp_rx.try_recv() {
                    Ok((id, resp)) => wire::response_frame(&mut buf, id, resp),
                    Err(_) => break,
                }
            }
            if wr.write_all(&buf).await.is_err() {
                return;
            }
            buf.clear();
        }
    });
    let inflight = Arc::new(Semaphore::new(ctx.cfg.max_inflight_per_conn));
    // Whether the peer on this connection said hello with our range count.
    let mut hello_ok = false;
    loop {
        let (frame, raw) = match first.take() {
            Some(f) => f,
            None => {
                let limit = |t| node_frame_limit(t, hello_ok);
                let Some(raw) = read_frame(&mut rd, limit).await else {
                    break;
                };
                // A frame that does not decode breaks the protocol.
                let Some(frame) = decode_node_frame(raw.clone()) else {
                    break;
                };
                (frame, raw)
            }
        };
        let req = match frame {
            Body::Request(req) => req,
            Body::Hello(hello) => {
                if hello.ranges != ctx.cfg.ranges {
                    // A configuration error, which no retry repairs: refuse
                    // the peer rather than let the two place keyspaces
                    // differently.
                    tracing::error!(
                        peer_ranges = hello.ranges,
                        ranges = ctx.cfg.ranges,
                        "a peer has another range count: every node of a cluster needs the same --ranges"
                    );
                    break;
                }
                hello_ok = true;
                continue;
            }
            Body::Replica(m) => {
                let range = m.range;
                // Only after a matching hello, so every range number is ours.
                if !hello_ok || range >= ctx.cfg.ranges {
                    break;
                }
                // One whose clock is too far ahead is dropped, as a lost
                // message (R-TXN-7).
                if let Err(ahead) = ctx.hlc.receive(m.hlc) {
                    clock_jump(ahead);
                    continue;
                }
                use ipb::replica_message::Kind;
                let input = match m.kind {
                    Some(Kind::Raft(b)) => RaftMessage::parse_from_bytes(&b)
                        .map(|m| Input::Raft(range, m))
                        .ok(),
                    Some(Kind::Peer(p)) => Some(Input::Peer(range, p)),
                    None => None,
                };
                match input {
                    Some(i) => match ctx.input.try_send(i) {
                        // A full queue drops the message; Raft retransmits.
                        Ok(()) | Err(smpsc::TrySendError::Full(_)) => {}
                        // This node stopped: close, so the peer reconnects
                        // to whatever replaces it.
                        Err(smpsc::TrySendError::Disconnected(_)) => break,
                    },
                    None => break,
                }
                continue;
            }
            // Anything else here breaks the protocol: drop the connection.
            _ => break,
        };
        let Ok(permit) = inflight.clone().acquire_owned().await else {
            break;
        };
        // Past the node's limit, refuse at once rather than queue behind
        // the requests already in hand (R-LAT-2). The connection's own
        // limit only stops it reading; across many connections, requests
        // would otherwise wait without bound, as latency.
        let Some(working) = Working::take(&ctx) else {
            let op = metrics::op_index(req.op.as_ref());
            let e = wire::error_to_pb(&Error::Overloaded {
                retry_after_ms: None,
            });
            ctx.metrics.record(op, Duration::ZERO, Some(e.code));
            let resp = pb::Response {
                id: 0,
                result: Some(pb::response::Result::Error(e)),
                ..Default::default()
            };
            if resp_tx.send((req.id, resp)).await.is_err() {
                break;
            }
            drop(permit);
            continue;
        };
        let ctx = ctx.clone();
        let resp_tx = resp_tx.clone();
        tokio::spawn(async move {
            let _working = working;
            let start = Instant::now();
            let mut op = metrics::INVALID;
            let id = req.id;
            let resp = execute(&ctx, req, raw, &mut op)
                .await
                .unwrap_or_else(|e| error_response(&e));
            let code = match &resp.result {
                Some(pb::response::Result::Error(e)) => Some(e.code),
                _ => None,
            };
            ctx.metrics.record(op, start.elapsed(), code);
            let _ = resp_tx.send((id, resp)).await;
            drop(permit);
        });
    }
    drop(resp_tx);
    let _ = writer.await;
}

/// Wait until storage can take a write of `bytes` (R-LAT-4). A write may
/// wait at most half the time left before its deadline, leaving the other
/// half for its commit; one that would have to wait longer is rejected at
/// once with `Overloaded`, unexecuted, and takes no share of the rate.
/// Only the leader paces: a follower forwards nothing and answers
/// `NotLeader` without delay.
async fn pace(ctx: &Ctx, range: u32, bytes: usize, deadline: Instant) -> Result<(), Error> {
    if ctx.leaders[range as usize].load(Ordering::Relaxed) != ctx.id {
        return Ok(());
    }
    // A commit waits for a quorum, so writes go no faster than the slower
    // of this node's storage and the quorum's (T-022). The ranges share
    // the node's engine, and so one pacer, fed one debt for the node.
    let mut debt = ctx.dbs[range as usize].storage_debt();
    let (lag, max) = zeta_replica::log::LogWriter::lag(&*ctx.log);
    debt.log_unsynced = lag as usize;
    debt.max_log_unsynced = max as usize;
    // Invariant: no code panics while holding this lock.
    for slot in ctx.quorum_debt.iter() {
        if let Some(q) = *slot.lock().expect("debt lock poisoned")
            && q.pressure() > debt.pressure()
        {
            debt = q;
        }
    }
    let now = Instant::now();
    let left = deadline.saturating_duration_since(now).as_nanos() as u64;
    let (wait, backlog) = {
        let since = now.duration_since(ctx.epoch).as_nanos() as u64;
        // Invariant: no code panics while holding this lock.
        let mut pacer = ctx.pacer.lock().expect("pacer lock poisoned");
        let wait = pacer.admit(since, bytes as u64, debt, left / 2);
        (wait, pacer.backlog(since))
    };
    match wait {
        // The hint: when the writes admitted so far will have gone.
        None => Err(Error::Overloaded {
            retry_after_ms: Some(backlog.div_ceil(1_000_000).clamp(1, u32::MAX as u64) as u32),
        }),
        Some(0) => Ok(()),
        Some(w) => {
            ctx.gauges.paced.fetch_add(1, Ordering::Relaxed);
            ctx.gauges.paced_ns.fetch_add(w, Ordering::Relaxed);
            tokio::time::sleep_until((now + Duration::from_nanos(w)).into()).await;
            Ok(())
        }
    }
}

/// Whether a write waits its turn in the pacer (R-LAT-4). Of a
/// transaction across ranges only the prepare does, which carries its
/// data and holds no lock in this range yet: the steps after it release
/// locks, so holding them back would only make others wait longer.
fn is_paced(op: &BatchOp) -> bool {
    match op {
        BatchOp::Write(_) | BatchOp::Txn(_) => true,
        BatchOp::Cross(c) => matches!(c, CrossOp::Prepare { .. }),
    }
}

/// Queue a write of `bytes` for the replica of `range`, once storage can
/// take it. Its bytes count against the node's budget while it waits.
async fn submit_write(
    ctx: &Ctx,
    range: u32,
    op: BatchOp,
    origin: Option<zeta_core::Origin>,
    bytes: usize,
    deadline: Instant,
    reply: ReplyTx,
) -> Result<(), Error> {
    let held = Reserved::new(&ctx.admission, bytes)?;
    if is_paced(&op) {
        pace(ctx, range, bytes, deadline).await?;
    }
    // Encoded here, on this task, not on the replica thread.
    let op = Prepared::new(op, origin);
    let write = Input::Write {
        range,
        op,
        bytes,
        deadline,
        reply,
    };
    submit_reserved(ctx, write, held)
}

/// Queue a client request for the replica thread, if admission allows.
fn submit(ctx: &Ctx, i: Input) -> Result<(), Error> {
    let bytes = i
        .admitted_bytes()
        .expect("only client requests are submitted");
    if !ctx.admission.admit(ctx.cfg.input_queue, bytes) {
        return Err(Error::Overloaded {
            retry_after_ms: None,
        });
    }
    send_admitted(ctx, i, bytes)
}

/// Queue a paced write whose bytes `r` holds already.
fn submit_reserved(ctx: &Ctx, i: Input, r: Reserved<'_>) -> Result<(), Error> {
    debug_assert_eq!(i.admitted_bytes(), Some(r.bytes));
    if !ctx.admission.admit_reserved(ctx.cfg.input_queue) {
        return Err(Error::Overloaded {
            retry_after_ms: None,
        });
    }
    // Queued or not, `send_admitted` owns the bytes now.
    std::mem::forget(r);
    let bytes = i
        .admitted_bytes()
        .expect("only client requests are submitted");
    send_admitted(ctx, i, bytes)
}

/// Send an admitted request to the replica thread, which releases its
/// admission once it takes it; released here if it cannot be sent.
fn send_admitted(ctx: &Ctx, i: Input, bytes: usize) -> Result<(), Error> {
    ctx.input.try_send(i).map_err(|e| {
        ctx.admission.release(bytes);
        match e {
            // Cannot happen while admission holds (Raft has its own room),
            // but overload is the honest answer if it does.
            smpsc::TrySendError::Full(_) => Error::Overloaded {
                retry_after_ms: None,
            },
            // The node is stopping: nothing was executed, so retrying
            // elsewhere is safe.
            smpsc::TrySendError::Disconnected(_) => Error::NotLeader { leader: None },
        }
    })
}

/// Run a strong read (R-HA-2). Under the leader's lease it runs on this
/// task, with no hop to the replica thread (E-0104), and its result counts
/// only if the lease held from before the read to after it; otherwise it
/// runs after a permit from the replica thread.
async fn strong_read<T>(
    ctx: &Ctx,
    range: u32,
    deadline: Instant,
    f: impl Fn() -> Result<T, Error>,
) -> Result<T, Error> {
    let gate = &ctx.gates[range as usize];
    let now = || Instant::now().duration_since(ctx.epoch).as_nanos() as u64;
    if let Some(ticket) = gate.open(now()) {
        let r = f();
        if gate.held(ticket, now()) {
            return r;
        }
    }
    read_permit(ctx, range, deadline).await?;
    f()
}

/// Change feed pages a node reads at once, at most (R-CDC-6): each reads
/// up to a thousand entries and their records, and a feed is never
/// urgent. Others are refused as overloaded, to retry shortly.
const MAX_FEED_READS: u64 = 4;

/// A place among the feed pages being read, given back when dropped.
struct FeedPermit<'a>(&'a AtomicU64);

impl FeedPermit<'_> {
    fn take(reads: &AtomicU64) -> Result<FeedPermit<'_>, Error> {
        if reads.fetch_add(1, Ordering::AcqRel) >= MAX_FEED_READS {
            reads.fetch_sub(1, Ordering::AcqRel);
            return Err(Error::Overloaded {
                retry_after_ms: Some(5),
            });
        }
        Ok(FeedPermit(reads))
    }
}

impl Drop for FeedPermit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A read mode other than strong (R-CONS-3).
#[derive(Clone, Copy)]
enum Mode {
    /// At or after this timestamp.
    Session(u64),
    /// No older than this many milliseconds.
    Bounded(u32),
    /// At exactly this timestamp.
    AsOf(u64),
}

/// The request's read mode; `None` for strong.
fn read_mode(req: &pb::Request) -> Result<Option<Mode>, Error> {
    use pb::read_mode::Mode as M;
    use pb::request::Op;
    let Some(m) = req.read.as_ref() else {
        return Ok(None);
    };
    if !matches!(
        req.op,
        Some(Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) | Op::Scan(_))
    ) {
        return Err(Error::InvalidArgument("only reads take a read mode".into()));
    }
    Ok(match m.mode {
        None => None,
        Some(M::Session(t)) => Some(Mode::Session(t)),
        Some(M::BoundedMs(ms)) => Some(Mode::Bounded(ms)),
        Some(M::AsOf(t)) => Some(Mode::AsOf(t)),
    })
}

/// Where a read is served.
enum Fresh<'a> {
    /// Here, at this snapshot.
    At(zeta_core::db::At<'a>),
    /// Here, as a strong read.
    Strong,
    /// At the range's leader.
    Elsewhere,
}

/// Where to serve a read in `mode` (`None`: strong) of range `range`,
/// whose scan cursor, if any, reads at `at_cursor` (R-CONS-3..5). Any
/// replica serves it from a snapshot it has resolved; one that has not
/// sends it to the leader, which serves a `session` or `bounded` read as
/// a strong one, always fresh enough, and makes an exact timestamp wait
/// until resolved.
fn fresh<'a>(
    ctx: &Ctx,
    db: &'a Db,
    range: u32,
    mode: Option<Mode>,
    at_cursor: Option<u64>,
) -> Result<Fresh<'a>, Error> {
    let Some(mode) = mode else {
        return Ok(Fresh::Strong);
    };
    let leader = ctx.leaders[range as usize].load(Ordering::Relaxed) == ctx.id;
    let exact = at_cursor.or(match mode {
        Mode::AsOf(t) => Some(t),
        _ => None,
    });
    // No node gives out a timestamp this far ahead of its clock (R-TXN-7):
    // a request carrying one made it up, and no wait would resolve it.
    let asked = match mode {
        Mode::Session(t) | Mode::AsOf(t) => t,
        Mode::Bounded(_) => 0,
    };
    let limit = zeta_core::hlc::from_millis(now_ms() + 2 * zeta_core::hlc::MAX_CLOCK_JUMP_MS);
    if asked > limit {
        return Err(Error::InvalidArgument(
            "a read timestamp ahead of every node's clock".into(),
        ));
    }
    let stale = |exact: bool, e: Error| match (leader, exact) {
        (false, _) => Ok(Fresh::Elsewhere),
        (true, false) => {
            // Followers would have served it, were the range resolved
            // closer to the clock: have it advanced more often (E-0154).
            ctx.status[range as usize]
                .stale_reads_at
                .store(now_ms(), Ordering::Relaxed);
            Ok(Fresh::Strong)
        }
        (true, true) => Err(e),
    };
    let ts = match exact {
        Some(t) => t,
        None => {
            let resolved = db.resolved_ts()?;
            let fresh_enough = match mode {
                Mode::Session(t) => resolved >= t,
                Mode::Bounded(ms) => {
                    resolved >= zeta_core::hlc::from_millis(now_ms().saturating_sub(ms as u64))
                }
                Mode::AsOf(_) => unreachable!("an exact timestamp is handled above"),
            };
            if !fresh_enough {
                return stale(false, Error::NotResolved { resolved });
            }
            resolved
        }
    };
    match db.at(ts) {
        Ok(at) => Ok(Fresh::At(at)),
        // A `session` or `bounded` read never fails for freshness: the
        // leader serves it as a strong read, even when a pending
        // cross-range part holds its resolved timestamp below its history
        // (R-CONS-5).
        Err(e @ (Error::NotResolved { .. } | Error::Locked { .. } | Error::SnapshotExpired)) => {
            stale(exact.is_some(), e)
        }
        Err(e) => Err(e),
    }
}

/// Send a read this replica cannot serve to the range's leader: forward
/// it, or, if asked not to, answer `NotLeader` naming the leader.
async fn redirect(
    ctx: &Ctx,
    range: u32,
    req: Option<pb::Request>,
    no_forward: bool,
    deadline: Instant,
) -> Result<pb::Response, Error> {
    let leader = ctx.leaders[range as usize].load(Ordering::Relaxed);
    let addr = ctx.peer_addr(slot_of(leader)).filter(|_| leader != ctx.id);
    match (addr, req) {
        (Some(addr), Some(req)) if !no_forward => ctx.forwarder.forward(&addr, req, deadline).await,
        (addr, _) => Err(Error::NotLeader { leader: addr }),
    }
}

/// Wait for a strong-read permit from the leader (R-HA-2).
async fn read_permit(ctx: &Ctx, range: u32, deadline: Instant) -> Result<(), Error> {
    let (tx, rx) = oneshot::channel();
    submit(ctx, Input::Read(range, tx))?;
    match tokio::time::timeout_at(deadline.into(), rx).await {
        Ok(Ok(r)) => r,
        Ok(Err(_)) => Err(unavailable("replica dropped the request")),
        Err(_) => Err(Error::DeadlineExceeded),
    }
}

/// Execute one request; `op` is set to its operation's index in
/// [`metrics::OPS`] once it is decoded.
///
/// `raw` is the frame `req` came in: a request run again is decoded from
/// it once more, rather than cloned up front for a retry that is rare.
async fn execute(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    raw: Bytes,
    op_kind: &mut usize,
) -> Result<pb::Response, Error> {
    let no_forward = req.no_forward;
    let decode = move || match decode_node_frame(raw.clone()) {
        Some(Body::Request(r)) => Ok(r),
        _ => Err(Error::InvalidArgument("undecodable request".into())),
    };
    *op_kind = metrics::op_index(req.op.as_ref());
    let timeout = if req.timeout_ms == 0 {
        ctx.cfg.default_timeout
    } else {
        Duration::from_millis(req.timeout_ms as u64)
    };
    let deadline = Instant::now() + timeout;
    run_waiting(ctx, req, no_forward, deadline, decode).await
}

/// Run a request; one that meets a cross-range transaction's lock did
/// nothing: wait for the lock and run it again, from `again` (R-TXN-6).
/// A read at a timestamp this replica has not resolved yet waits for it
/// the same way (R-CONS-5), and so does a request for a keyspace its
/// range has not installed yet (R-PART-6).
async fn run_waiting(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    no_forward: bool,
    deadline: Instant,
    again: impl Fn() -> Result<pb::Request, Error>,
) -> Result<pb::Response, Error> {
    let range = req
        .op
        .as_ref()
        .and_then(|op| wire::request_range(op, ctx.cfg.ranges, |k| ctx.locate(k)).ok())
        .unwrap_or(0);
    let mut req = Some(req);
    let mut waiting = None;
    let mut unresolved = Duration::from_millis(1);
    let mut confirmed = false;
    loop {
        let req = match req.take() {
            Some(r) => r,
            None => again()?,
        };
        match run(ctx, req, no_forward, deadline).await {
            Err(Error::Locked { anchor, id, age }) => {
                wait_for_lock(ctx, &mut waiting, (anchor, id), Some(age), range, deadline).await?;
            }
            Err(Error::NotResolved { .. }) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(Error::DeadlineExceeded);
                }
                tokio::time::sleep(unresolved.min(deadline - now)).await;
                unresolved = (unresolved * 2).min(MAX_LOCK_PAUSE);
            }
            Err(Error::KeyspaceNotFound(k)) if !confirmed && !ctx.installing(&k) => {
                // Not in this node's directory. As the meta range's
                // leader, make sure the directory here has every change
                // committed before answering so (R-PART-6); elsewhere, the
                // request reached this node without asking to be
                // forwarded, and the answer stands.
                // A node that cannot check says why, not that the keyspace
                // does not exist.
                confirmed = true;
                let meta = layout::META_RANGE;
                let leads = ctx.leaders[meta as usize].load(Ordering::Relaxed) == ctx.id;
                if leads {
                    read_permit(ctx, meta, deadline).await?;
                }
                if !leads || ctx.locate(&k).is_none() {
                    return Err(Error::KeyspaceNotFound(k));
                }
            }
            Err(Error::KeyspaceNotFound(k)) if ctx.installing(&k) => {
                // Created, but its range has not installed it yet: that
                // range's leader is about to (R-PART-6).
                let now = Instant::now();
                if now >= deadline {
                    return Err(unavailable(format!(
                        "keyspace {k} is not yet installed in its range"
                    )));
                }
                tokio::time::sleep(INSTALL_PAUSE.min(deadline - now)).await;
            }
            r => return r,
        }
    }
}

/// How long a range's leader waits for an install it proposed before it
/// proposes another.
const INSTALL_RETRY: Duration = Duration::from_millis(500);

/// Keyspaces one topology request may ask the ranges of.
const MAX_PLACEMENTS: usize = 64;

/// The pause between two looks at whether a range has installed a
/// keyspace definition.
const INSTALL_PAUSE: Duration = Duration::from_millis(2);

/// Wait until the range holding keyspace `name` has installed the
/// directory's definition of it (R-PART-6). A schema change's reply waits
/// for this, so that a request after it finds the change in place.
async fn wait_installed(ctx: &Ctx, name: &str, deadline: Instant) -> Result<(), Error> {
    loop {
        if !ctx.installing(name) {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(unavailable(format!(
                "keyspace {name} is defined, but not yet installed in its range"
            )));
        }
        tokio::time::sleep(INSTALL_PAUSE.min(deadline - now)).await;
    }
}

/// How long a request waits on one transaction's locks before it
/// recovers that transaction, whose coordinator may be gone. A recovery
/// of a live transaction aborts it if it has not prepared everywhere, so
/// this is well above how long one normally holds its locks.
const RECOVER_AFTER: Duration = Duration::from_millis(200);

/// How old (by its start, a lock's `age`) a cross-range transaction is
/// once taken for abandoned: its coordinator stops trying 2 s before
/// (`STALE_MARGIN`), whatever the client's deadline. A recovery of one still running only aborts it if it has not prepared
/// everywhere, so taking a live one for abandoned costs a retry, never
/// correctness.
const STALE_AFTER: Duration = Duration::from_secs(10);

/// How long before `STALE_AFTER` a coordinator stops trying: room for the
/// clocks of the nodes that judge its age to run ahead of its own.
const STALE_MARGIN: Duration = Duration::from_secs(2);

/// Whether a transaction that began at `age` (ms) is taken for abandoned.
fn stale(age: u64) -> bool {
    now_ms().saturating_sub(age) >= STALE_AFTER.as_millis() as u64
}

/// How often a node looks for abandoned transactions in the ranges it
/// leads, and how many intents it visits in each per round: a budget, as
/// for any background work (R-LAT-3).
const SWEEP_EVERY: Duration = Duration::from_secs(1);
const SWEEP_VISIT: usize = 1024;

/// Recover the abandoned cross-range transactions whose parts the ranges
/// this node leads hold prepared (R-TXN-6). A coordinator that gave up
/// while overloaded may never have resolved them; until something met
/// their locks and waited on them, they blocked every read and write of
/// those keys. Each round visits a bounded slice of each range's intents,
/// resuming where the last left off, and starts at most as many
/// recoveries as `spawn_recovery` allows.
async fn sweep_stale(ctx: Arc<Ctx>) {
    let mut cursors: Vec<Option<u128>> = vec![None; ctx.dbs.len()];
    loop {
        tokio::time::sleep(SWEEP_EVERY).await;
        let older_than = now_ms().saturating_sub(STALE_AFTER.as_millis() as u64);
        for (range, cursor) in cursors.iter_mut().enumerate() {
            if ctx.leaders[range].load(Ordering::Relaxed) != ctx.id {
                *cursor = None;
                continue;
            }
            match ctx.dbs[range].stale_transactions(older_than, *cursor, SWEEP_VISIT) {
                Ok((stale, next)) => {
                    // Intents are keyed by transaction id, so the slice
                    // comes in id order: past the recoveries' limit, the
                    // next round resumes at the first one not started.
                    let mut resume = next;
                    let mut last = *cursor;
                    for holder in stale {
                        if !spawn_recovery(&ctx, holder, range as u32) {
                            resume = last;
                            break;
                        }
                        last = Some(holder.1);
                    }
                    *cursor = resume;
                }
                Err(e) => {
                    tracing::warn!(range, error = %e, "cannot look for abandoned transactions");
                    *cursor = None;
                }
            }
        }
    }
}

/// The longest pause between two tries of a request that meets a lock.
const MAX_LOCK_PAUSE: Duration = Duration::from_millis(8);

/// A request's wait for locks: which transaction it waits on, since when,
/// and its next pause, which doubles from 1 ms: a write that meets a lock
/// costs a log entry each try.
struct LockWait {
    holder: u128,
    since: Instant,
    pause: Duration,
}

/// Note a wait on transaction `holder` (anchor, id), met at `range`, and
/// recover it once waited on for too long. Returns the pause to take.
fn note_wait(
    ctx: &Arc<Ctx>,
    waiting: &mut Option<LockWait>,
    holder: (u32, u128),
    age: Option<u64>,
    range: u32,
) -> Duration {
    let now = Instant::now();
    // A transaction that began this long ago has almost surely lost its
    // coordinator: recover it at once rather than wait on it first.
    if age.is_some_and(stale) && waiting.as_ref().is_none_or(|w| w.holder != holder.1) {
        spawn_recovery(ctx, holder, range);
    }
    match waiting {
        Some(w) if w.holder == holder.1 => {
            if now - w.since >= RECOVER_AFTER {
                w.since = now;
                spawn_recovery(ctx, holder, range);
            }
            w.pause = (w.pause * 2).min(MAX_LOCK_PAUSE);
            w.pause
        }
        _ => {
            let pause = waiting
                .as_ref()
                .map_or(Duration::from_millis(1), |w| w.pause);
            *waiting = Some(LockWait {
                holder: holder.1,
                since: now,
                pause,
            });
            pause
        }
    }
}

/// Wait a little for a lock held by transaction `holder`, met at `range`.
/// A request that met a lock did nothing, so a deadline reached here is a
/// plain `DeadlineExceeded`.
async fn wait_for_lock(
    ctx: &Arc<Ctx>,
    waiting: &mut Option<LockWait>,
    holder: (u32, u128),
    age: Option<u64>,
    range: u32,
    deadline: Instant,
) -> Result<(), Error> {
    let pause = note_wait(ctx, waiting, holder, age, range);
    let now = Instant::now();
    if now >= deadline {
        return Err(Error::DeadlineExceeded);
    }
    tokio::time::sleep(pause.min(deadline - now)).await;
    Ok(())
}

async fn run(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    no_forward: bool,
    deadline: Instant,
) -> Result<pb::Response, Error> {
    use pb::request::Op;
    use pb::response::Result as R;
    let mode = read_mode(&req)?;
    // A range another node leads: forward the request there, unless it
    // asks for a redirect (R-WIRE-2). With no leader known, it runs here
    // and is answered `NotLeader`. A read that need not be strong runs
    // here first (R-CONS-3).
    let feed = matches!(req.op, Some(Op::Changes(_)));
    if !no_forward
        && mode.is_none()
        && !feed
        && let Some(op) = req.op.as_ref().filter(|op| !matches!(op, Op::Topology(_)))
    {
        let range = wire::request_range(op, ctx.cfg.ranges, |k| ctx.locate(k))?;
        let leader = ctx.leaders[range as usize].load(Ordering::Relaxed);
        if leader != ctx.id {
            if let Some(addr) = ctx.cfg.peers.get(&slot_of(leader)) {
                return ctx.forwarder.forward(addr, req, deadline).await;
            }
            if let Some(addr) = ctx.book.addr(slot_of(leader)) {
                return ctx.forwarder.forward(&addr, req, deadline).await;
            }
        }
    }
    // Only the meta range's leader knows which nodes are live.
    let lists =
        matches!(&req.op, Some(Op::Nodes(n)) if n.action() == pb::nodes_request::Action::List);
    // Kept to forward a read this replica is not fresh enough for, or a
    // listing of nodes to the meta range's leader.
    let original = (mode.is_some() || feed || lists).then(|| req.clone());
    let origin = wire::origin_from_pb(req.origin)?;
    let op = req
        .op
        .ok_or_else(|| Error::InvalidArgument("request without an operation".into()))?;
    // Only writes run in a session (R-API-6); an origin anywhere else would
    // promise a deduplication that does not happen.
    if origin.is_some()
        && !matches!(
            op,
            Op::Put(_)
                | Op::AddKeys(_)
                | Op::RemoveKeys(_)
                | Op::Delete(_)
                | Op::Add(_)
                | Op::Txn(_)
        )
    {
        return Err(Error::InvalidArgument(
            "only writes and transactions carry an origin".into(),
        ));
    }
    let range = wire::request_range(&op, ctx.cfg.ranges, |k| ctx.locate(k))?;
    // A schema change's keyspace: the reply waits until its range has
    // installed the change (R-PART-6).
    // A change to the table of nodes answers with the table.
    let lists = matches!(&op, Op::Nodes(_));
    let installs = match &op {
        Op::CreateKeyspace(c) => Some(c.name.clone()),
        Op::CreateIndex(c) => Some(c.keyspace.clone()),
        _ => None,
    };
    let db = &ctx.dbs[range as usize];
    let (tx, rx) = oneshot::channel();
    match op {
        Op::Topology(_) => {
            let leaders: Vec<String> = ctx
                .leaders
                .iter()
                // Unknown, or a single node (which has no peer addresses):
                // empty.
                .map(|l| {
                    let id = l.load(Ordering::Relaxed);
                    ctx.peer_addr(slot_of(id)).unwrap_or_default()
                })
                .collect();
            let Op::Topology(t) = op else {
                unreachable!("matched above")
            };
            if t.keyspaces.len() > MAX_PLACEMENTS {
                return Err(Error::LimitExceeded("keyspaces in a topology request"));
            }
            let placements = t
                .keyspaces
                .into_iter()
                .map(|k| pb::Placement {
                    range: ctx.locate(&k),
                    keyspace: k,
                })
                .collect();
            return Ok(pb::Response {
                id: 0,
                ts: 0,
                result: Some(R::Topology(pb::TopologyResponse {
                    ranges: ctx.cfg.ranges,
                    leaders,
                    placements,
                })),
            });
        }
        Op::Get(g) => {
            let pk = wire::tuple_from_pb(g.pk)?;
            let strong = || db.get_ts(&g.keyspace, &pk);
            let (rec, ts) = match fresh(ctx, db, range, mode, None)? {
                Fresh::At(at) => (at.get(&g.keyspace, &pk)?, at.ts()),
                Fresh::Strong => strong_read(ctx, range, deadline, strong).await?,
                Fresh::Elsewhere => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
            };
            return Ok(pb::Response {
                id: 0,
                ts,
                result: Some(R::Get(pb::GetResponse {
                    record: rec.map(wire::record_to_pb),
                })),
            });
        }
        Op::GetMany(g) => {
            let pks = g
                .pks
                .into_iter()
                .map(|t| wire::tuple_from_pb(Some(t)))
                .collect::<Result<Vec<_>, _>>()?;
            // A few frames' worth of values at most: the client asks for
            // the rest at the same timestamp (R-API-8).
            let budget = zeta_core::limits::MAX_SCAN_BYTES;
            let strong = || db.get_many_ts(&g.keyspace, &pks, budget);
            let (recs, ts) = match fresh(ctx, db, range, mode, None)? {
                Fresh::At(at) => (at.get_many(&g.keyspace, &pks, budget)?, at.ts()),
                Fresh::Strong => strong_read(ctx, range, deadline, strong).await?,
                Fresh::Elsewhere => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
            };
            return Ok(pb::Response {
                id: 0,
                ts,
                result: Some(R::GetMany(pb::GetManyResponse {
                    records: recs
                        .into_iter()
                        .map(|r| pb::GetResponse {
                            record: r.map(wire::record_to_pb),
                        })
                        .collect(),
                })),
            });
        }
        Op::WriteMany(w) => {
            let results = write_many(ctx, w.ops, no_forward, deadline).await?;
            return Ok(pb::Response {
                id: 0,
                ts: results.iter().map(|r| r.ts).max().unwrap_or(0),
                result: Some(R::WriteMany(pb::WriteManyResponse { results })),
            });
        }
        Op::DeleteRange(d) => {
            // The leader picks the records: a follower's state may lag.
            if ctx.leaders[range as usize].load(Ordering::Relaxed) != ctx.id {
                return redirect(ctx, range, None, no_forward, deadline).await;
            }
            let start = wire::bound_from_pb(d.start)?;
            let end = wire::bound_from_pb(d.end)?;
            let req = zeta_core::ScanRequest {
                keyspace: d.keyspace.clone(),
                index: None,
                start,
                end,
                reverse: false,
                limit: zeta_core::limits::MAX_BATCH_OPS as u32,
                cursor: None,
            };
            // As a strong read: a new leader that has not yet applied
            // every acknowledged write must not miss its records.
            let page = strong_read(ctx, range, deadline, || db.scan(&req)).await?;
            // The next step starts at the last key, not after it: under a
            // scan's prefix bounds, "after (1)" would skip (1, x) too. The
            // key itself is deleted by then.
            let next = page
                .cursor
                .and(page.items.last())
                .map(|i| std::ops::Bound::Included(i.record.pk.clone()));
            let ops = page
                .items
                .iter()
                .map(|i| pb::Request {
                    id: 0,
                    no_forward: false,
                    op: Some(Op::Delete(pb::DeleteRequest {
                        keyspace: d.keyspace.clone(),
                        pk: Some(wire::tuple_to_pb(&i.record.pk)),
                        cond: None,
                    })),
                    ..Default::default()
                })
                .collect();
            let results = write_many(ctx, ops, no_forward, deadline).await?;
            let mut deleted = 0;
            let mut ts = 0;
            for r in results {
                ts = ts.max(r.ts);
                match r.result {
                    Some(R::Write(w)) => deleted += u32::from(w.existed),
                    Some(R::Error(e)) => return Err(wire::error_from_pb(e)),
                    _ => return Err(Error::Unavailable("unexpected response type".into())),
                }
            }
            return Ok(pb::Response {
                id: 0,
                ts,
                result: Some(R::DeleteRange(pb::DeleteRangeResponse {
                    deleted,
                    next: next.as_ref().map(wire::bound_to_pb),
                })),
            });
        }
        Op::GetBy(g) => {
            let key = wire::tuple_from_pb(g.key)?;
            let strong = || db.get_by_ts(&g.keyspace, &g.index, &key);
            let (rec, ts) = match fresh(ctx, db, range, mode, None)? {
                Fresh::At(at) => (at.get_by(&g.keyspace, &g.index, &key)?, at.ts()),
                Fresh::Strong => strong_read(ctx, range, deadline, strong).await?,
                Fresh::Elsewhere => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
            };
            return Ok(pb::Response {
                id: 0,
                ts,
                result: Some(R::Get(pb::GetResponse {
                    record: rec.map(wire::record_to_pb),
                })),
            });
        }
        Op::Scan(s) => {
            let req = ScanRequest {
                keyspace: s.keyspace,
                index: if s.index.is_empty() {
                    None
                } else {
                    Some(s.index)
                },
                start: wire::bound_from_pb(s.start)?,
                end: wire::bound_from_pb(s.end)?,
                reverse: s.reverse,
                limit: s.limit,
                cursor: if s.cursor.is_empty() {
                    None
                } else {
                    Some(s.cursor.to_vec())
                },
            };
            let at_cursor = req.cursor.as_deref().map(Db::scan_cursor_ts).transpose()?;
            // Each page holds the scan's snapshot on this node for a while
            // longer (E-0152); the client sends the pages after the first
            // to one node.
            if let Some(ts) = at_cursor {
                db.hold_snapshot(ts, ctx.hlc.now());
            }
            let page = match fresh(ctx, db, range, mode, at_cursor)? {
                Fresh::At(at) => at.scan(&req)?,
                Fresh::Strong => strong_read(ctx, range, deadline, || db.scan(&req)).await?,
                Fresh::Elsewhere => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
            };
            if page.cursor.is_some() && at_cursor.is_none() {
                db.hold_snapshot(page.ts, ctx.hlc.now());
            }
            let items = page
                .items
                .into_iter()
                .map(|i| pb::ScanItem {
                    key: Some(wire::tuple_to_pb(&i.key)),
                    record: Some(wire::record_to_pb(i.record)),
                })
                .collect();
            return Ok(pb::Response {
                id: 0,
                ts: page.ts,
                result: Some(R::Scan(pb::ScanResponse {
                    items,
                    cursor: page.cursor.map(Bytes::from).unwrap_or_default(),
                })),
            });
        }
        Op::Changes(c) => {
            let req = wire::changes_request_from_pb(c)?;
            // On a budget, so that feeds never crowd out foreground
            // requests (R-CDC-6).
            // The permit covers the read only, not a forward.
            let read = {
                let _permit = FeedPermit::take(&ctx.feed_reads)?;
                db.changes(&req)
            };
            let page = match read {
                Ok(p) => p,
                // Behind the cursor or the round's end: the leader waits
                // for it; any other replica sends it there.
                Err(e @ (Error::NotResolved { .. } | Error::Locked { .. }))
                    if ctx.leaders[range as usize].load(Ordering::Relaxed) == ctx.id =>
                {
                    return Err(e);
                }
                Err(Error::NotResolved { .. } | Error::Locked { .. }) => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
                Err(e) => return Err(e),
            };
            return Ok(pb::Response {
                id: 0,
                // A page reports its watermark instead.
                ts: 0,
                result: Some(R::Changes(wire::changes_page_to_pb(page))),
            });
        }
        Op::CreateKeyspace(c) => submit(
            ctx,
            Input::CreateKeyspace(
                range,
                c.name,
                c.indexes.into_iter().map(wire::index_def_from_pb).collect(),
                // The node's default, resolved here so that the log entry
                // says for every replica (R-CDC-5).
                c.changes.unwrap_or(ctx.cfg.changes),
                tx,
            ),
        )?,
        Op::CreateIndex(c) => submit(
            ctx,
            Input::CreateIndex(
                range,
                c.keyspace,
                wire::index_def_from_pb(
                    c.index
                        .ok_or_else(|| Error::InvalidArgument("missing index".into()))?,
                ),
                tx,
            ),
        )?,
        Op::RegisterSession(r) => submit(
            ctx,
            Input::RegisterSession(range, wire::session_from_pb(&r.session)?, tx),
        )?,
        Op::Nodes(n) => {
            if n.action() == pb::nodes_request::Action::List {
                if ctx.leaders[range as usize].load(Ordering::Relaxed) != ctx.id {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
                return Ok(pb::Response {
                    id: 0,
                    ts: 0,
                    result: Some(R::Nodes(node_list(ctx))),
                });
            }
            submit(ctx, Input::Nodes(range, n, tx))?;
        }
        Op::Txn(t) => {
            let bytes = t.encoded_len() + 64;
            let txn = wire::txn_from_pb(t)?;
            zeta_core::model::check_txn(&txn)?;
            let parts = coord::split(&txn, |k| ctx.locate(k).unwrap_or(layout::META_RANGE));
            if parts.len() > 1 {
                // Across ranges: this node coordinates (R-TXN-6). The
                // origin is not used: such a transaction is not yet
                // deduplicated by its session (T-059).
                let (o, ts) = coordinate(ctx, parts, deadline).await?;
                return Ok(pb::Response {
                    id: 0,
                    ts,
                    result: Some(R::Txn(wire::txn_outcome_to_pb(o))),
                });
            }
            submit_write(ctx, range, BatchOp::Txn(txn), origin, bytes, deadline, tx).await?;
        }
        Op::Cross(c) => {
            let bytes = c.encoded_len() + 64;
            let (_, op) = wire::cross_from_pb(c)?;
            submit_write(ctx, range, BatchOp::Cross(op), None, bytes, deadline, tx).await?;
        }
        write => {
            // What the write carries (value, keys, names), plus a fixed
            // cost per write.
            let bytes = write.encoded_len() + 64;
            let op = wire::write_op_from_pb(write)?;
            submit_write(ctx, range, BatchOp::Write(op), origin, bytes, deadline, tx).await?;
        }
    }
    // A write: wait for its result, but not past the deadline. Once it was
    // queued it may be proposed and applied at any time, so giving up on it
    // means its outcome is unknown (R-API-5): never `DeadlineExceeded`,
    // which promises it was not executed.
    let r = match tokio::time::timeout_at(deadline.into(), rx).await {
        Ok(Ok(r)) => r?,
        Ok(Err(_)) => return Err(unknown_outcome()),
        Err(_) => return Err(unknown_outcome()),
    };
    if let Some(name) = installs {
        wait_installed(ctx, &name, deadline).await?;
    }
    if lists {
        return Ok(pb::Response {
            id: 0,
            ts: 0,
            result: Some(R::Nodes(node_list(ctx))),
        });
    }
    // The write's commit timestamp, or a later one: enough for a session
    // to read its writes (R-CONS-6).
    // The write is in: a failure to read the timestamp only leaves the
    // session's as it was.
    let ts = db.applied_ts().unwrap_or(0);
    Ok(pb::Response {
        id: 0,
        ts,
        result: Some(match r {
            Reply::Write(w) => R::Write(wire::write_outcome_to_pb(w)),
            Reply::Ok => R::Ok(pb::Empty {}),
            Reply::Txn(o) => R::Txn(wire::txn_outcome_to_pb(o)),
            Reply::Cross(o) => R::Cross(wire::cross_outcome_to_pb(o)),
        }),
    })
}

/// Run single writes of one range at once, each as a request of its own
/// with its own origin, and give each one's response in order: a write
/// result or an error (R-API-8). The replica's batching proposes them
/// together.
///
/// Boxed, as a `Send` future: it runs requests through [`run`], which
/// runs it, and the compiler cannot see through that cycle otherwise.
fn write_many(
    ctx: &Arc<Ctx>,
    ops: Vec<pb::Request>,
    no_forward: bool,
    deadline: Instant,
) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<pb::Response>, Error>> + Send + '_>> {
    Box::pin(write_many_inner(ctx, ops, no_forward, deadline))
}

async fn write_many_inner(
    ctx: &Arc<Ctx>,
    ops: Vec<pb::Request>,
    no_forward: bool,
    deadline: Instant,
) -> Result<Vec<pb::Response>, Error> {
    use pb::request::Op;
    if ops.len() > zeta_core::limits::MAX_BATCH_OPS {
        return Err(Error::LimitExceeded("batch size"));
    }
    if ops.iter().any(|r| {
        !matches!(
            r.op,
            Some(Op::Put(_) | Op::AddKeys(_) | Op::RemoveKeys(_) | Op::Delete(_) | Op::Add(_))
        ) || r.read.is_some()
    }) {
        return Err(Error::InvalidArgument(
            "a batch holds only puts, add_keys, remove_keys, deletes and adds".into(),
        ));
    }
    let mut set = tokio::task::JoinSet::new();
    let n = ops.len();
    for (i, op) in ops.into_iter().enumerate() {
        let ctx = ctx.clone();
        // As a request of its own: it waits for locks and installs too.
        set.spawn(async move {
            let again = op.clone();
            let r = Box::pin(run_waiting(&ctx, op, no_forward, deadline, move || {
                Ok(again.clone())
            }))
            .await;
            (i, r)
        });
    }
    let mut out: Vec<Option<pb::Response>> = vec![None; n];
    while let Some(r) = set.join_next().await {
        let (i, r) = r.map_err(|e| Error::Unavailable(format!("a batched write failed: {e}")))?;
        out[i] = Some(r.unwrap_or_else(|e| error_response(&e)));
    }
    // Invariant: every task above sent its index once.
    Ok(out
        .into_iter()
        .map(|r| r.expect("every write answered"))
        .collect())
}

/// The cluster's nodes as this node knows them (R-REPL-4b): those of the
/// table of nodes, its peers, and the meta range's members, with what
/// this node's replica of the meta range says of each.
fn node_list(ctx: &Ctx) -> pb::NodesResponse {
    let meta = layout::META_RANGE as usize;
    let table = ctx.dbs[meta].nodes();
    let s = &ctx.status[meta];
    // Invariant: no code panics while holding these locks.
    let voters = s.members.lock().expect("members lock poisoned").0.clone();
    let live = s.live.lock().expect("live lock poisoned").clone();
    let mut slots: BTreeSet<u64> = table.keys().copied().collect();
    slots.extend(ctx.cfg.peers.keys());
    slots.extend(ctx.book.snapshot().into_keys());
    slots.extend(voters.iter().map(|&v| slot_of(v)));
    slots.insert(ctx.cfg.id);
    let nodes = slots
        .into_iter()
        .map(|slot| {
            let info = table.get(&slot);
            pb::Node {
                slot,
                addr: ctx.peer_addr(slot).unwrap_or_default(),
                zone: info.map(|n| n.zone.clone()).unwrap_or_default(),
                removed: info.is_some_and(|n| n.removed),
                member: voters.iter().any(|&v| slot_of(v) == slot),
                // This node is live: it is answering.
                live: slot == ctx.cfg.id || live.iter().any(|&v| slot_of(v) == slot),
            }
        })
        .collect();
    pb::NodesResponse { nodes }
}

/// How often a node checks that the table of nodes has its zone.
const ZONE_REPORT_EVERY: Duration = Duration::from_secs(10);

/// Report this node's zone to the table of nodes (R-K8S-3, R-HA-5)
/// whenever the table does not have it, so that a zone's nodes are known
/// even once they are down.
async fn report_zone(ctx: Arc<Ctx>, zone: String) {
    let mut pause = Duration::from_secs(1);
    loop {
        let held = ctx.dbs[layout::META_RANGE as usize]
            .nodes()
            .get(&ctx.cfg.id)
            .map(|n| n.zone.clone());
        if held.as_deref() == Some(zone.as_str()) {
            pause = ZONE_REPORT_EVERY;
        } else {
            let req = pb::Request {
                id: 0,
                no_forward: false,
                op: Some(pb::request::Op::Nodes(pb::NodesRequest {
                    action: pb::nodes_request::Action::Zone as i32,
                    slots: vec![ctx.cfg.id],
                    zone: zone.clone(),
                })),
                ..Default::default()
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            // Until the cluster has formed, this fails: try again soon.
            if run(&ctx, req, false, deadline).await.is_ok() {
                pause = ZONE_REPORT_EVERY;
            }
        }
        tokio::time::sleep(pause).await;
    }
}

/// A fresh id for one attempt at a cross-range transaction: this node's
/// replica id, then a counter that starts from the time the process
/// started, so ids stay unique across restarts.
fn new_txn_id(ctx: &Ctx) -> u128 {
    static START: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let start = *START.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64)
    });
    ((ctx.id as u128) << 64) | start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) as u128
}

/// Milliseconds of wall-clock time, for transaction ages and markers.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Send one step of a cross-range transaction to range `range`, here or
/// at its leader. An error means its outcome is unknown.
async fn send_cross(
    ctx: Arc<Ctx>,
    range: u32,
    op: CrossOp,
    deadline: Instant,
) -> (u32, Result<CrossOutcome, Error>) {
    (range, cross_retrying(&ctx, range, op, deadline).await)
}

/// The longest pause between two tries of a step refused as overloaded.
const MAX_OVERLOAD_PAUSE: Duration = Duration::from_millis(50);

/// Run a step, trying again while it is refused as overloaded and the
/// deadline allows. A refusal means it did not run (R-LAT-2), so it is
/// not an unknown outcome: taken as one, a prepare would be recovered
/// and its attempt aborted, and a recovery would give up, leaving the
/// locks it came to clear (E-0199).
async fn cross_retrying(
    ctx: &Ctx,
    range: u32,
    op: CrossOp,
    deadline: Instant,
) -> Result<CrossOutcome, Error> {
    let mut pause = Duration::from_millis(1);
    loop {
        match cross_at(ctx, range, &op, deadline).await {
            Err(Error::Overloaded { retry_after_ms }) => {
                let wait = retry_after_ms
                    .map_or(pause, |ms| Duration::from_millis(ms.into()))
                    .min(MAX_OVERLOAD_PAUSE);
                if Instant::now() + wait >= deadline {
                    return Err(Error::Overloaded { retry_after_ms });
                }
                tokio::time::sleep(wait).await;
                pause = (pause * 2).min(MAX_OVERLOAD_PAUSE);
            }
            r => return r,
        }
    }
}

async fn cross_at(
    ctx: &Ctx,
    range: u32,
    op: &CrossOp,
    deadline: Instant,
) -> Result<CrossOutcome, Error> {
    use pb::response::Result as R;
    let leader = ctx.leaders[range as usize].load(Ordering::Relaxed);
    if leader != ctx.id {
        // The leader if known, then every other node: one that does not
        // lead the range names the leader if it knows it. A node may not
        // know the leader of a range that has been quiet since it started.
        let own = slot_of(ctx.id);
        let addr = |slot| {
            ctx.cfg
                .peers
                .get(&slot)
                .cloned()
                .or_else(|| ctx.book.addr(slot))
        };
        let mut tries: Vec<String> = addr(slot_of(leader)).into_iter().collect();
        for (slot, a) in &ctx.cfg.peers {
            if *slot != own && !tries.contains(a) {
                tries.push(a.clone());
            }
        }
        let mut hinted = false;
        let mut last = None;
        let mut i = 0;
        while i < tries.len() && Instant::now() < deadline {
            let req = pb::Request {
                id: 0,
                no_forward: false,
                timeout_ms: deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .max(1) as u32,
                origin: None,
                read: None,
                op: Some(pb::request::Op::Cross(wire::cross_to_pb(op, range))),
            };
            let r = match ctx.forwarder.forward(&tries[i], req, deadline).await {
                Ok(pb::Response {
                    result: Some(R::Cross(c)),
                    ..
                }) => return wire::cross_outcome_from_pb(c),
                Ok(pb::Response {
                    result: Some(R::Error(e)),
                    ..
                }) => wire::error_from_pb(e),
                Ok(other) => Error::Unavailable(format!("unexpected reply {other:?}")),
                Err(e) => e,
            };
            match &r {
                // Not run there: try the leader it names, once, or the next.
                Error::NotLeader { leader: Some(l) } if !hinted && !tries[..=i].contains(l) => {
                    hinted = true;
                    tries.insert(i + 1, l.clone());
                }
                Error::NotLeader { .. } => {}
                // Anything else may have run: its outcome is the answer.
                _ => return Err(r),
            }
            last = Some(r);
            i += 1;
        }
        if let Some(e) = last {
            return Err(e);
        }
    }
    // Led here, or no leader known: run it here (answered `NotLeader`
    // if this node does not lead the range).
    let bytes = wire::cross_to_pb(op, range).encoded_len() + 64;
    let (tx, rx) = oneshot::channel();
    // A copy: one refused as overloaded is tried again.
    let op = BatchOp::Cross(op.clone());
    submit_write(ctx, range, op, None, bytes, deadline, tx).await?;
    match tokio::time::timeout_at(deadline.into(), rx).await {
        Ok(Ok(r)) => match r? {
            Reply::Cross(o) => Ok(o),
            other => Err(Error::Unavailable(format!("unexpected reply {other:?}"))),
        },
        _ => Err(unknown_outcome()),
    }
}

/// How long background steps (resolves, recoveries, an attempt finished
/// after its client's deadline) have to complete.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Background tasks of cross-range transactions running at once, at most
/// [`MAX_BACKGROUND`]. Past that, work is dropped: locks left behind are
/// recovered by whoever meets them.
static BACKGROUND: AtomicU64 = AtomicU64::new(0);
const MAX_BACKGROUND: u64 = 4096;

/// Run `f` in the background, unless too much already runs.
fn spawn_background(f: impl Future<Output = ()> + Send + 'static) -> bool {
    if BACKGROUND.fetch_add(1, Ordering::AcqRel) >= MAX_BACKGROUND {
        BACKGROUND.fetch_sub(1, Ordering::AcqRel);
        return false;
    }
    tokio::spawn(async move {
        f.await;
        BACKGROUND.fetch_sub(1, Ordering::AcqRel);
    });
    true
}

/// Hand out resolves in the background, each tried until it lands (a
/// resolve is idempotent) or its time is up; one never delivered leaves
/// locks for whoever meets them to recover.
fn send_in_background(ctx: &Arc<Ctx>, steps: Vec<(u32, CrossOp)>) {
    let deadline = Instant::now() + RESOLVE_TIMEOUT;
    for (range, op) in steps {
        let ctx = ctx.clone();
        spawn_background(async move {
            let mut pause = Duration::from_millis(1);
            while send_cross(ctx.clone(), range, op.clone(), deadline)
                .await
                .1
                .is_err()
                && Instant::now() + pause < deadline
            {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(RECOVER_AFTER);
            }
        });
    }
}

/// What an attempt's step was, to feed its reply back.
#[derive(Clone, Copy)]
enum Step {
    Prepare,
    Recover,
}

type Steps = tokio::task::JoinSet<(Step, u32, Result<CrossOutcome, Error>)>;

/// Send a step after `delay`.
fn spawn_step(
    set: &mut Steps,
    ctx: &Arc<Ctx>,
    step: Step,
    (range, op): (u32, CrossOp),
    delay: Duration,
    deadline: Instant,
) {
    let ctx = ctx.clone();
    set.spawn(async move {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let (range, r) = send_cross(ctx, range, op, deadline).await;
        (step, range, r)
    });
}

/// Drive attempt `a` until it decides, or until `deadline` (`None`).
async fn decide(
    ctx: &Arc<Ctx>,
    a: &mut coord::Attempt,
    set: &mut Steps,
    waiting: &mut Option<LockWait>,
    deadline: Instant,
) -> Option<(Result<TxnOutcome, Error>, bool)> {
    let mut recover_pause = Duration::ZERO;
    loop {
        let joined = tokio::select! {
            j = set.join_next() => j,
            _ = tokio::time::sleep_until(deadline.into()) => return None,
        };
        // Every step answers, and an undecided attempt always has one
        // out: none left, or one that panicked, leaves it undecided.
        let Some(Ok((step, range, out))) = joined else {
            return None;
        };
        let next = match step {
            Step::Prepare => a.on_prepare(range, out),
            Step::Recover => a.on_recover(range, out),
        };
        match next {
            coord::Next::Wait => {}
            coord::Next::Retry { range, holder } => {
                let pause = note_wait(ctx, waiting, holder, None, range);
                let p = a.prepare_for(range);
                spawn_step(set, ctx, Step::Prepare, p, pause, deadline);
            }
            coord::Next::Recover { range, holder } => {
                // Giving way to the same transaction across attempts
                // counts as waiting on it: it may have lost its
                // coordinator, and blocks every younger one until
                // recovered.
                if let Some(h) = holder {
                    note_wait(ctx, waiting, h, None, range);
                }
                // Asked again after an error: back off, as the range may
                // be electing a leader.
                let r = a.recover_for(range, now_ms());
                ctx.cross_recoveries.fetch_add(1, Ordering::Relaxed);
                spawn_step(set, ctx, Step::Recover, r, recover_pause, deadline);
                recover_pause = (recover_pause * 2).clamp(Duration::from_millis(1), RECOVER_AFTER);
            }
            coord::Next::Done { reply, retry } => return Some((reply, retry)),
        }
    }
}

/// Coordinate a transaction across ranges (R-TXN-6): prepare every part at
/// once, answer once decided, and resolve in the background. An attempt
/// that gives way to an older transaction is retried as a new one with the
/// same age, while the deadline allows. An attempt still undecided at the
/// deadline has an unknown outcome (R-API-5): it is finished in the
/// background, so that its locks do not wait for a recovery.
/// Returns the outcome and the commit timestamp (0 if not committed).
async fn coordinate(
    ctx: &Arc<Ctx>,
    parts: Vec<coord::Part>,
    deadline: Instant,
) -> Result<(TxnOutcome, u64), Error> {
    // Wall-clock milliseconds: across nodes, skew only shifts which of
    // two conflicting transactions counts as older.
    let age = now_ms();
    // Done before others could take it for abandoned (`STALE_AFTER`),
    // allowing for their clocks to differ from this one: past that, its
    // attempts would be recovered, aborted, as soon as they prepared.
    let deadline = deadline.min(Instant::now() + STALE_AFTER - STALE_MARGIN);
    let mut pause = Duration::from_millis(1);
    let mut waiting = None;
    loop {
        let mut a = coord::Attempt::new(parts.clone(), new_txn_id(ctx), age);
        let mut set = Steps::new();
        for p in a.prepares() {
            spawn_step(&mut set, ctx, Step::Prepare, p, Duration::ZERO, deadline);
        }
        let Some((reply, retry)) = decide(ctx, &mut a, &mut set, &mut waiting, deadline).await
        else {
            let ctx2 = ctx.clone();
            spawn_background(async move {
                let late = Instant::now() + RESOLVE_TIMEOUT;
                // The steps in flight end at the old deadline: ask again.
                set.abort_all();
                for r in a.unsure(now_ms()) {
                    spawn_step(&mut set, &ctx2, Step::Recover, r, Duration::ZERO, late);
                }
                if decide(&ctx2, &mut a, &mut set, &mut None, late)
                    .await
                    .is_some()
                {
                    send_in_background(&ctx2, a.resolves(now_ms()));
                }
            });
            return Err(unknown_outcome());
        };
        send_in_background(ctx, a.resolves(now_ms()));
        if !retry || Instant::now() + pause >= deadline {
            return reply.map(|o| (o, a.commit_ts().unwrap_or(0)));
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_millis(50));
    }
}

const MAX_RECOVERIES: u64 = 64;

/// The transactions being recovered, at most [`MAX_RECOVERIES`]: one is
/// not recovered twice at once.
static RECOVERING: std::sync::Mutex<Vec<u128>> = std::sync::Mutex::new(Vec::new());

/// Recover transaction `holder` (anchor, id), whose lock was met at range
/// `met`, in the background (R-TXN-6). False if the recoveries running are
/// at their limit; true if it started, or one was already running.
fn spawn_recovery(ctx: &Arc<Ctx>, holder: (u32, u128), met: u32) -> bool {
    {
        let mut r = RECOVERING
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if r.contains(&holder.1) {
            return true;
        }
        if r.len() as u64 >= MAX_RECOVERIES {
            return false;
        }
        r.push(holder.1);
    }
    ctx.cross_recoveries.fetch_add(1, Ordering::Relaxed);
    let ctx = ctx.clone();
    tokio::spawn(async move {
        // Released however the recovery ends, a panic included.
        struct Done(u128);
        impl Drop for Done {
            fn drop(&mut self) {
                let mut r = RECOVERING
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                r.retain(|id| *id != self.0);
            }
        }
        let _done = Done(holder.1);
        recover(&ctx, holder, met).await;
    });
    true
}

async fn recover(ctx: &Arc<Ctx>, (anchor, id): (u32, u128), met: u32) {
    let deadline = Instant::now() + RESOLVE_TIMEOUT;
    let mut r = coord::Recovery::new(anchor, id, met);
    let mut next = r.start(now_ms());
    let mut set = tokio::task::JoinSet::new();
    loop {
        match next {
            coord::RecoveryNext::Send(steps) => {
                if steps
                    .iter()
                    .any(|(_, op)| matches!(op, CrossOp::Resolve { .. }))
                {
                    send_in_background(ctx, steps);
                    return;
                }
                for (range, op) in steps {
                    set.spawn(send_cross(ctx.clone(), range, op, deadline));
                }
            }
            coord::RecoveryNext::Done => return,
            coord::RecoveryNext::Wait => {}
        }
        let Some(Ok((range, out))) = set.join_next().await else {
            return;
        };
        next = r.on_recover(range, out, now_ms());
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

#[cfg(test)]
mod tests {
    /// A peer that closes its end, as a restarting one does, is redialed
    /// at once, before anything is sent to it (E-0112).
    // spec: R-HA-4
    #[tokio::test]
    async fn a_peer_that_closed_its_end_is_redialed_without_traffic() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _tx = super::spawn_peer(
            l.local_addr().unwrap().to_string(),
            1,
            Arc::new(zeta_core::hlc::Hlc::logical()),
        );
        let (first, _) = l.accept().await.unwrap();
        drop(first);
        let again = tokio::time::timeout(Duration::from_secs(2), l.accept()).await;
        assert!(again.is_ok(), "the closed connection was not redialed");
    }

    /// A peer that accepts and closes every connection at once is redialed
    /// with a growing pause, not in a tight loop.
    // spec: R-LAT-3
    #[tokio::test]
    async fn a_peer_that_keeps_closing_is_redialed_with_backoff() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _tx = super::spawn_peer(
            l.local_addr().unwrap().to_string(),
            1,
            Arc::new(zeta_core::hlc::Hlc::logical()),
        );
        let mut accepted = 0;
        let end = tokio::time::Instant::now() + Duration::from_millis(1000);
        while let Ok(Ok((c, _))) = tokio::time::timeout_at(end, l.accept()).await {
            drop(c);
            accepted += 1;
        }
        // 20, 40, 80, 160, 320 ms pauses: about 6 dials in a second.
        assert!((2..=10).contains(&accepted), "{accepted} dials in a second");
    }

    /// Dialing an address that never answers gives up within the connect
    /// timeout, so the next attempt resolves the peer's name again
    /// (E-0111). 192.0.2.1 is reserved for documentation (RFC 5737) and
    /// routed nowhere; a host may also refuse it at once.
    // spec: R-HA-3
    #[tokio::test]
    async fn dialing_a_vanished_peer_gives_up_quickly() {
        let start = std::time::Instant::now();
        assert!(super::dial_peer("192.0.2.1:7400").await.is_err());
        assert!(start.elapsed() < super::PEER_CONNECT_TIMEOUT * 2);
    }

    /// A node with empty data founds the cluster only when every peer
    /// answered and none belongs to a formed cluster; it joins as soon as
    /// any peer does.
    // spec: R-REPL-4a, R-K8S-6
    #[test]
    fn empty_data_founds_only_with_every_peer() {
        use ipb::peer_probe_reply::State;
        let mine = [1, 2, 3];
        let r = |s: State, voters: &[u64]| {
            Some(ipb::PeerProbeReply {
                state: s as i32,
                id: 0,
                voters: voters.to_vec(),
                removed: false,
            })
        };
        let d = |replies: &[Option<ipb::PeerProbeReply>]| decide_start(replies, &mine);
        assert_eq!(
            d(&[r(State::Empty, &mine), r(State::Founding, &mine)]),
            Start::Found
        );
        assert_eq!(d(&[r(State::Empty, &mine), None]), Start::Wait);
        assert_eq!(d(&[None, r(State::Formed, &[])]), Start::Join);
        assert_eq!(
            d(&[r(State::Founding, &mine), r(State::Formed, &[])]),
            Start::Join
        );
        // The size changed before the cluster formed: a founder with other
        // slots is joined; a peer still empty with other slots is awaited.
        assert_eq!(
            d(&[r(State::Founding, &[1, 2]), r(State::Empty, &mine)]),
            Start::Join
        );
        assert_eq!(
            d(&[r(State::Empty, &[1, 2, 3, 4]), r(State::Empty, &mine)]),
            Start::Wait
        );
    }

    // spec: R-K8S-2
    #[test]
    fn stateful_set_members_derive_the_same_voters() {
        let (id, peers) = super::stateful_set_peers("zeta-2", "zeta-peers", 3, 7400).unwrap();
        assert_eq!(id, 3);
        assert_eq!(
            peers.into_iter().collect::<Vec<_>>(),
            vec![
                (1, "zeta-0.zeta-peers:7400".to_string()),
                (2, "zeta-1.zeta-peers:7400".to_string()),
                (3, "zeta-2.zeta-peers:7400".to_string()),
            ]
        );
        // A set name with dashes keeps them.
        let (id, peers) = super::stateful_set_peers("my-db-0", "svc", 1, 1).unwrap();
        assert_eq!((id, peers[&1].as_str()), (1, "my-db-0.svc:1"));
        // A pod beyond the size the cluster was created with is refused.
        assert!(super::stateful_set_peers("zeta-3", "zeta-peers", 3, 7400).is_err());
        assert!(super::stateful_set_peers("zeta", "zeta-peers", 3, 7400).is_err());
        assert!(super::stateful_set_peers("zeta-x", "zeta-peers", 3, 7400).is_err());
        assert!(super::stateful_set_peers("zeta-0", "zeta-peers", 0, 7400).is_err());
    }

    use super::*;

    /// Writes waiting in the pacer hold their bytes of the budget but no
    /// place in the queue; the bytes come back whether the write is queued
    /// and then taken, or given up.
    // spec: R-LAT-2, R-LAT-4
    #[test]
    fn paced_writes_count_against_the_queued_bytes() {
        let a = Admission {
            count: Default::default(),
            bytes: Default::default(),
        };
        let half = MAX_QUEUED_BYTES / 2;
        let one = Reserved::new(&a, half).unwrap();
        let two = Reserved::new(&a, half).unwrap();
        assert!(Reserved::new(&a, 1).is_err(), "the budget is full");
        assert!(!a.admit(10, 1), "nor can a read get in");
        assert_eq!(a.count.load(Ordering::Relaxed), 0, "no queue places held");
        drop(one);
        // The other is queued, and the replica thread takes it.
        assert!(a.admit_reserved(10));
        std::mem::forget(two);
        a.release(half);
        assert_eq!(a.bytes.load(Ordering::Relaxed), 0);
        assert_eq!(a.count.load(Ordering::Relaxed), 0);
    }
}

#[cfg(test)]
mod duration_tests {
    use super::*;

    #[test]
    fn parses_durations() {
        assert_eq!(parse_duration("90m"), Some(Duration::from_secs(5400)));
        assert_eq!(parse_duration("24h"), Some(Duration::from_secs(86_400)));
        assert_eq!(parse_duration("7d"), Some(Duration::from_secs(604_800)));
        assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
        for bad in ["", "h", "10", "10x", "1.5h", "-1h"] {
            assert_eq!(parse_duration(bad), None, "{bad}");
        }
        assert_eq!(retention_ms(None), 0);
        assert_eq!(retention_ms(Some(Duration::from_secs(60))), 60_000);
    }
}
