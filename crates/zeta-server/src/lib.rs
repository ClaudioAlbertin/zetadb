//! The Zeta server: one node of a Raft group (stage 2: one range).
//!
//! Structure (ARCHITECTURE §3):
//! - The **replica thread** owns the [`Replica`]. It drains a bounded input
//!   queue (client writes, read requests, Raft messages), proposes waiting
//!   writes as one log entry (group commit), ticks Raft, and routes the
//!   output: Raft messages to peers, results to waiting requests.
//! - **Reads** ask the replica thread for permission (the leader's lease,
//!   R-HA-2), then run on the request's own task against a snapshot,
//!   concurrently with everything else.
//! - **Peers** use the same port as clients: frames of type `MSG_RAFT` carry
//!   Raft messages, and `MSG_PEER` frames the chunks of a snapshot
//!   being fetched. Each peer has one outgoing connection with a bounded
//!   queue; when it is full, messages are dropped (Raft tolerates loss).
//! - Every queue is bounded. Client requests are admitted into the input
//!   queue only up to a count and a byte budget, and are otherwise rejected
//!   with `Overloaded` immediately (R-LAT-2). Raft messages have reserved
//!   room, so client overload cannot starve heartbeats and cause elections.
//!   Writes are paced first to what storage absorbs (R-LAT-4): a write
//!   waits on its own task, never on the replica thread. Each request
//!   carries a deadline;
//!   writes whose deadline has passed are dropped, not proposed (R-API-3).
//! - A node that is not the leader answers `NotLeader` with the leader's
//!   address, and the client retries there.

mod logwriter;
pub mod vfs;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc as smpsc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use prost::Message;
use protobuf::Message as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use zeta_core::lsm::pace::{Debt, Pacer};
use zeta_core::{Db, DbOptions, Error, IndexDef, Origin, ScanRequest, Txn, WriteOp};
use zeta_proto::{
    self as wire, HEADER_LEN, Header, MAX_FRAME_BODY, MSG_PEER, MSG_RAFT, MSG_REQUEST,
    MSG_RESPONSE, ipb, pb,
};
pub use zeta_replica::Tuning;
use zeta_replica::raft::prelude::Message as RaftMessage;
use zeta_replica::{Proposal, Replica, ReplicaConfig, Reply, Token};

/// Largest frame between nodes. An append carries up to `max_msg_bytes`
/// (4 MiB) of entries plus at least one entry, itself at most one batch
/// (`max_batch_bytes`, 4 MiB) plus one client request (`MAX_FRAME_BODY`);
/// a snapshot chunk carries about 1 MiB plus at least one record.
/// `Server::start` refuses settings that would exceed it.
const MAX_PEER_FRAME: usize = 4 * MAX_FRAME_BODY;

/// A message to another node.
enum PeerMsg {
    Raft(RaftMessage),
    Peer(ipb::PeerMessage),
}
/// Room in the input queue that only Raft messages can use.
const RAFT_HEADROOM: usize = 4096;
/// Most bytes of client requests waiting in the input queue.
const MAX_QUEUED_BYTES: usize = 256 << 20;
/// Charge for a request whose size is not tracked.
const SMALL_REQUEST: usize = 64;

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
    pub db: DbOptions,
    /// Capacity of the replica thread's input queue.
    pub input_queue: usize,
    /// Most write operations, and bytes, proposed in one log entry.
    pub max_batch: usize,
    pub max_batch_bytes: usize,
    pub max_inflight_per_conn: usize,
    /// Deadline for requests that do not set one.
    pub default_timeout: Duration,
    /// Raft tick. Elections take 10 to 20 ticks.
    pub tick: Duration,
    /// Internal sizes (not configuration, R-K8S-4): tests shrink them to
    /// exercise checkpoints and snapshots.
    pub tuning: Tuning,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            id: 1,
            listen: "127.0.0.1:7400".parse().expect("valid address"),
            peers: BTreeMap::new(),
            data: PathBuf::from("zeta-data"),
            db: DbOptions::default(),
            input_queue: 16384,
            max_batch: 1024,
            max_batch_bytes: 4 << 20,
            max_inflight_per_conn: 1024,
            default_timeout: Duration::from_secs(5),
            tick: Duration::from_millis(100),
            tuning: Tuning::default(),
        }
    }
}

enum Input {
    Raft(RaftMessage),
    Peer(ipb::PeerMessage),
    Write {
        op: WriteOp,
        origin: Option<Origin>,
        bytes: usize,
        deadline: Instant,
        reply: oneshot::Sender<Result<Reply, Error>>,
    },
    /// A transaction, proposed in its own log entry (R-TXN-3).
    Txn {
        txn: Txn,
        origin: Option<Origin>,
        bytes: usize,
        deadline: Instant,
        reply: oneshot::Sender<Result<Reply, Error>>,
    },
    CreateKeyspace(String, Vec<IndexDef>, oneshot::Sender<Result<Reply, Error>>),
    CreateIndex(String, IndexDef, oneshot::Sender<Result<Reply, Error>>),
    /// Register a client session (R-API-6).
    RegisterSession(u128, oneshot::Sender<Result<Reply, Error>>),
    Read(oneshot::Sender<Result<(), Error>>),
    /// Hand off leadership (R-HA-4), then stop; acknowledged when done.
    Shutdown(smpsc::Sender<()>),
    /// Stop at once, as in a crash.
    Kill,
    /// Log writes became durable.
    Persisted,
}

impl Input {
    /// What a client request was charged on admission; None for the rest.
    fn admitted_bytes(&self) -> Option<usize> {
        match self {
            Input::Write { bytes, .. } | Input::Txn { bytes, .. } => Some(*bytes),
            Input::CreateKeyspace(..)
            | Input::CreateIndex(..)
            | Input::RegisterSession(..)
            | Input::Read(_) => Some(SMALL_REQUEST),
            Input::Raft(_)
            | Input::Peer(_)
            | Input::Shutdown(_)
            | Input::Kill
            | Input::Persisted => None,
        }
    }
}

struct Ctx {
    db: Arc<Db>,
    input: smpsc::SyncSender<Input>,
    admission: Arc<Admission>,
    /// Paces writes to what storage absorbs (R-LAT-4), from `epoch`.
    pacer: std::sync::Mutex<Pacer>,
    epoch: Instant,
    /// The leader this node knows of, so that only the leader paces.
    leader: Arc<AtomicU64>,
    /// As leader, the storage debt of the followers a commit waits for.
    quorum_debt: Arc<std::sync::Mutex<Option<Debt>>>,
    cfg: Config,
}

/// A running server.
pub struct Server {
    pub addr: SocketAddr,
    accept: tokio::task::JoinHandle<()>,
    input: smpsc::SyncSender<Input>,
    /// The log writer's way to wake the replica thread; it lives as long
    /// as the server.
    _wake: Arc<smpsc::SyncSender<Input>>,
    leader: Arc<AtomicU64>,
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
        let vfs = Arc::new(vfs::DirVfs::open(&cfg.data).map_err(unavailable)?);
        let voters: Vec<u64> = if cfg.peers.is_empty() {
            vec![cfg.id]
        } else {
            cfg.peers.keys().copied().collect()
        };
        if !voters.contains(&cfg.id) {
            return Err(Error::InvalidArgument(format!(
                "node id {} is not among the peers",
                cfg.id
            )));
        }
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let (input, input_rx) = smpsc::sync_channel(cfg.input_queue + RAFT_HEADROOM);
        // The writer wakes the replica thread through the input queue, at
        // most one wake-up queued at a time. It holds the sender weakly, so
        // the queue still disconnects once the server is gone.
        let wake_tx = Arc::new(input.clone());
        let wake = Arc::downgrade(&wake_tx);
        let wake_queued = Arc::new(AtomicBool::new(false));
        let queued = wake_queued.clone();
        let writer = logwriter::ThreadWriter::spawn(move || {
            if !queued.swap(true, Ordering::AcqRel)
                && let Some(tx) = wake.upgrade()
                // A full queue means the replica thread runs anyway.
                && tx.try_send(Input::Persisted).is_err()
            {
                queued.store(false, Ordering::Release);
            }
        })
        .map_err(unavailable)?;
        let replica = Replica::open_with_writer(
            ReplicaConfig {
                id: cfg.id,
                voters: voters.clone(),
                db: cfg.db.clone(),
                tuning: cfg.tuning.clone(),
                seed,
                record_applied: false,
            },
            vfs,
            writer,
        )
        .map_err(|e| Error::Storage(e.to_string()))?;
        let db = replica.db().clone();
        let listener = TcpListener::bind(cfg.listen).await.map_err(unavailable)?;
        let addr = listener.local_addr().map_err(unavailable)?;
        let mut peer_tx = BTreeMap::new();
        for (&id, a) in &cfg.peers {
            if id != cfg.id {
                peer_tx.insert(id, spawn_peer(a.clone()));
            }
        }
        let admission = Arc::new(Admission::default());
        let rt = tokio::runtime::Handle::current();
        let leader = Arc::new(AtomicU64::new(0));
        let quorum_debt = Arc::new(std::sync::Mutex::new(None));
        let driver = Driver {
            leader: leader.clone(),
            quorum_debt: quorum_debt.clone(),
            wake_queued,
            admission: admission.clone(),
            next_tick: Instant::now() + cfg.tick,
            replica,
            peers: peer_tx,
            addrs: cfg.peers.clone(),
            single: voters.len() == 1,
            cfg: cfg.clone(),
            waiting: HashMap::new(),
            next_token: 1,
            batch: Vec::new(),
            batch_bytes: 0,
        };
        std::thread::Builder::new()
            .name("zeta-replica".into())
            .spawn(move || {
                let _rt = rt.enter();
                driver.run(input_rx);
            })
            .map_err(unavailable)?;
        let ctx = Arc::new(Ctx {
            db,
            input: input.clone(),
            admission,
            pacer: std::sync::Mutex::new(Pacer::new()),
            epoch: Instant::now(),
            leader: leader.clone(),
            quorum_debt,
            cfg,
        });
        let accept = tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        tokio::spawn(handle_conn(stream, ctx.clone()));
                    }
                    Err(e) => {
                        eprintln!("accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        });
        Ok(Server {
            addr,
            accept,
            input,
            leader,
            _wake: wake_tx,
        })
    }

    /// The id of the leader this node knows of, 0 if none.
    pub fn leader_id(&self) -> u64 {
        self.leader.load(Ordering::Relaxed)
    }

    /// Stop gracefully: hand leadership to a follower first (R-HA-4).
    pub async fn stop(self) {
        let (tx, rx) = smpsc::channel();
        if self.input.send(Input::Shutdown(tx)).is_ok() {
            let _ =
                tokio::task::spawn_blocking(move || rx.recv_timeout(Duration::from_secs(5))).await;
        }
        self.accept.abort();
    }

    /// Stop abruptly, as in a crash: no hand-off.
    pub fn kill(self) {
        self.accept.abort();
        let _ = self.input.send(Input::Kill);
    }
}

/// Owns the replica; runs on its own thread.
struct Driver {
    leader: Arc<AtomicU64>,
    quorum_debt: Arc<std::sync::Mutex<Option<Debt>>>,
    /// A wake-up from the log writer is queued.
    wake_queued: Arc<AtomicBool>,
    admission: Arc<Admission>,
    /// When the next tick period ends.
    next_tick: Instant,
    replica: Replica,
    peers: BTreeMap<u64, mpsc::Sender<PeerMsg>>,
    addrs: BTreeMap<u64, String>,
    single: bool,
    cfg: Config,
    waiting: HashMap<Token, Waiter>,
    next_token: Token,
    batch: Vec<(Token, Option<Origin>, WriteOp)>,
    batch_bytes: usize,
}

enum Waiter {
    Write(oneshot::Sender<Result<Reply, Error>>),
    Read(oneshot::Sender<Result<(), Error>>),
}

/// Threads running the storage engine's background work: two can flush
/// while the third compacts (E-0059).
const STORAGE_WORKERS: usize = 3;

/// Runs the storage engine's background work (flushes, merges) until
/// `stop`, off the replica thread so it never delays apply (E-0042).
fn storage_loop(db: &Db, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        match db.background_work() {
            Ok(true) => {}
            Ok(false) => std::thread::sleep(Duration::from_millis(5)),
            Err(e) => {
                eprintln!("storage background work failed: {e}");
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
                let db = self.replica.db().clone();
                let stop = stop.clone();
                std::thread::Builder::new()
                    .name(format!("zeta-storage-{i}"))
                    .spawn(move || {
                        let run = std::panic::AssertUnwindSafe(|| storage_loop(&db, &stop));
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
                Err(e) => eprintln!("could not start a storage thread: {e}"),
            }
        }
    }

    fn run_loop(mut self, rx: smpsc::Receiver<Input>) {
        if self.single {
            self.replica.campaign();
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
                    while let Ok(i) = rx.try_recv() {
                        if matches!(i, Input::Kill) {
                            return;
                        }
                        if let Some(ack) = self.input(i) {
                            shutdown = Some((ack, Instant::now() + Duration::from_secs(3)));
                        }
                    }
                }
                Err(smpsc::RecvTimeoutError::Timeout) => {}
                Err(smpsc::RecvTimeoutError::Disconnected) => return,
            }
            self.flush_batch();
            self.catch_up_clock();
            self.ready();
            if let Some((ack, until)) = &shutdown
                && (self.single || !self.replica.is_leader() || Instant::now() >= *until)
            {
                let _ = ack.send(());
                return;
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
        self.replica.tick_elapsed(periods);
        self.next_tick += tick * periods as u32;
    }

    /// Handle one input. Returns the acknowledgement channel on shutdown.
    fn input(&mut self, i: Input) -> Option<smpsc::Sender<()>> {
        if let Some(bytes) = i.admitted_bytes() {
            self.admission.release(bytes);
        }
        match i {
            Input::Raft(m) => self.replica.step(m),
            Input::Peer(m) => self.replica.step_peer(m),
            Input::Write {
                op,
                origin,
                bytes,
                deadline,
                reply,
            } => {
                if deadline <= Instant::now() {
                    let _ = reply.send(Err(Error::DeadlineExceeded));
                    return None;
                }
                if self.batch.len() >= self.cfg.max_batch
                    || self.batch_bytes + bytes > self.cfg.max_batch_bytes
                {
                    self.flush_batch();
                }
                let t = self.token(Waiter::Write(reply));
                self.batch.push((t, origin, op));
                self.batch_bytes += bytes;
            }
            Input::Txn {
                txn,
                origin,
                deadline,
                reply,
                ..
            } => {
                if deadline <= Instant::now() {
                    let _ = reply.send(Err(Error::DeadlineExceeded));
                    return None;
                }
                // Writes queued before it go first.
                self.flush_batch();
                let t = self.token(Waiter::Write(reply));
                self.replica.propose(Proposal::Txn(t, origin, txn));
            }
            Input::CreateKeyspace(name, idx, reply) => {
                self.flush_batch();
                let t = self.token(Waiter::Write(reply));
                self.replica.propose(Proposal::CreateKeyspace(t, name, idx));
            }
            Input::CreateIndex(ks, idx, reply) => {
                self.flush_batch();
                let t = self.token(Waiter::Write(reply));
                self.replica.propose(Proposal::CreateIndex(t, ks, idx));
            }
            Input::RegisterSession(id, reply) => {
                self.flush_batch();
                let t = self.token(Waiter::Write(reply));
                self.replica.propose(Proposal::RegisterSession(t, id));
            }
            Input::Read(reply) => {
                // Draining a long queue takes time: the lease check must see
                // the current time.
                self.catch_up_clock();
                let t = self.token(Waiter::Read(reply));
                self.replica.read(t);
            }
            Input::Kill => unreachable!("handled by the loop"),
            // Handled by the ready that follows every input.
            Input::Persisted => self.wake_queued.store(false, Ordering::Release),
            Input::Shutdown(ack) => {
                if self.replica.is_leader() && !self.single {
                    // Hand off to the most caught-up live follower; Raft
                    // completes the transfer once it has everything.
                    if let Some(to) = self.replica.transfer_target() {
                        self.replica.transfer_leader(to);
                    }
                }
                return Some(ack);
            }
        }
        None
    }

    fn token(&mut self, w: Waiter) -> Token {
        let t = self.next_token;
        self.next_token += 1;
        self.waiting.insert(t, w);
        t
    }

    fn flush_batch(&mut self) {
        if !self.batch.is_empty() {
            self.batch_bytes = 0;
            self.replica
                .propose(Proposal::Write(std::mem::take(&mut self.batch)));
        }
    }

    fn leader_hint(&self) -> Option<String> {
        self.addrs.get(&self.replica.leader_id()).cloned()
    }

    fn fix(&self, e: Error) -> Error {
        match e {
            Error::NotLeader { leader: None } => Error::NotLeader {
                leader: self.leader_hint(),
            },
            e => e,
        }
    }

    fn ready(&mut self) {
        let peers = &self.peers;
        let mut send = |msgs: Vec<RaftMessage>| {
            for m in msgs {
                if let Some(tx) = peers.get(&m.to) {
                    let _ = tx.try_send(PeerMsg::Raft(m));
                }
            }
        };
        if let Err(e) = self.replica.handle_ready_with(Some(&mut send)) {
            // Invariant: a replica whose storage failed must not continue
            // (it may have lost data it acknowledged to its peers).
            eprintln!("fatal storage error: {e}");
            std::process::abort();
        }
        self.leader
            .store(self.replica.leader_id(), Ordering::Relaxed);
        // Invariant: no code panics while holding this lock.
        *self.quorum_debt.lock().expect("debt lock poisoned") = self.replica.quorum_debt();
        let out = self.replica.take_output();
        for m in out.messages {
            if let Some(tx) = self.peers.get(&m.to) {
                let _ = tx.try_send(PeerMsg::Raft(m));
            }
        }
        for m in out.peer_messages {
            if let Some(tx) = self.peers.get(&m.to) {
                let _ = tx.try_send(PeerMsg::Peer(m));
            }
        }
        for (t, _, r) in out.replies {
            if let Some(Waiter::Write(tx)) = self.waiting.remove(&t) {
                let _ = tx.send(r.map_err(|e| self.fix(e)));
            }
        }
        for (t, r) in out.reads {
            if let Some(Waiter::Read(tx)) = self.waiting.remove(&t) {
                let _ = tx.send(r.map_err(|e| self.fix(e)));
            }
        }
    }
}

/// An outgoing connection to one peer, reconnecting as needed.
fn spawn_peer(addr: String) -> mpsc::Sender<PeerMsg> {
    let (tx, mut rx) = mpsc::channel::<PeerMsg>(4096);
    tokio::spawn(async move {
        let mut backoff = Duration::from_millis(20);
        let mut buf = BytesMut::with_capacity(256 << 10);
        loop {
            let mut stream = match TcpStream::connect(&addr).await {
                Ok(s) => {
                    let _ = s.set_nodelay(true);
                    backoff = Duration::from_millis(20);
                    s
                }
                Err(_) => {
                    // Drop what queued up while unreachable: it is stale.
                    while rx.try_recv().is_ok() {}
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                    continue;
                }
            };
            loop {
                let Some(m) = rx.recv().await else { return };
                encode_peer(&mut buf, &m);
                while buf.len() < (1 << 20) {
                    match rx.try_recv() {
                        Ok(m) => encode_peer(&mut buf, &m),
                        Err(_) => break,
                    }
                }
                if stream.write_all(&buf).await.is_err() {
                    buf.clear();
                    break;
                }
                buf.clear();
            }
        }
    });
    tx
}

fn encode_peer(buf: &mut BytesMut, m: &PeerMsg) {
    use bytes::BufMut;
    let (kind, body) = match m {
        PeerMsg::Raft(m) => (
            MSG_RAFT,
            m.write_to_bytes()
                .expect("encoding a raft message into memory cannot fail"),
        ),
        PeerMsg::Peer(m) => (MSG_PEER, prost::Message::encode_to_vec(m)),
    };
    buf.put_u32(body.len() as u32);
    buf.put_u64(0);
    buf.put_u16(kind);
    buf.put_u16(0);
    buf.extend_from_slice(&body);
}

async fn handle_conn(stream: TcpStream, ctx: Arc<Ctx>) {
    let _ = stream.set_nodelay(true);
    let (rd, mut wr) = stream.into_split();
    let mut rd = BufReader::with_capacity(256 << 10, rd);
    let (resp_tx, mut resp_rx) =
        mpsc::channel::<(u64, pb::Response)>(ctx.cfg.max_inflight_per_conn);
    let writer = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(64 << 10);
        while let Some((id, resp)) = resp_rx.recv().await {
            wire::encode_frame(&mut buf, id, MSG_RESPONSE, &resp);
            // Coalesce whatever else is ready into the same write.
            while buf.len() < (256 << 10) {
                match resp_rx.try_recv() {
                    Ok((id, resp)) => wire::encode_frame(&mut buf, id, MSG_RESPONSE, &resp),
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
    let mut hdr = [0u8; HEADER_LEN];
    loop {
        if rd.read_exact(&mut hdr).await.is_err() {
            break;
        }
        let h = Header::decode(&hdr);
        let limit = match h.msg_type {
            MSG_REQUEST => MAX_FRAME_BODY,
            MSG_RAFT | MSG_PEER => MAX_PEER_FRAME,
            _ => break, // protocol violation: drop the connection
        };
        if h.len as usize > limit {
            break;
        }
        // Grow the buffer as bytes arrive, rather than trusting the
        // header's length for the allocation.
        let mut body = Vec::with_capacity((h.len as usize).min(1 << 20));
        match (&mut rd).take(h.len as u64).read_to_end(&mut body).await {
            Ok(n) if n == h.len as usize => {}
            _ => break,
        }
        if h.msg_type == MSG_RAFT || h.msg_type == MSG_PEER {
            let input = if h.msg_type == MSG_RAFT {
                RaftMessage::parse_from_bytes(&body).map(Input::Raft).ok()
            } else {
                <ipb::PeerMessage as prost::Message>::decode(body.as_slice())
                    .map(Input::Peer)
                    .ok()
            };
            match input {
                Some(i) => match ctx.input.try_send(i) {
                    // A full queue drops the message; Raft retransmits.
                    Ok(()) | Err(smpsc::TrySendError::Full(_)) => {}
                    // This node stopped: close, so the peer reconnects to
                    // whatever replaces it.
                    Err(smpsc::TrySendError::Disconnected(_)) => break,
                },
                None => break,
            }
            continue;
        }
        let Ok(permit) = inflight.clone().acquire_owned().await else {
            break;
        };
        let ctx = ctx.clone();
        let resp_tx = resp_tx.clone();
        tokio::spawn(async move {
            let resp = match execute(&ctx, Bytes::from(body)).await {
                Ok(r) => r,
                Err(e) => pb::Response {
                    result: Some(pb::response::Result::Error(wire::error_to_pb(&e))),
                },
            };
            let _ = resp_tx.send((h.request_id, resp)).await;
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
async fn pace(ctx: &Ctx, bytes: usize, deadline: Instant) -> Result<(), Error> {
    if ctx.leader.load(Ordering::Relaxed) != ctx.cfg.id {
        return Ok(());
    }
    // A commit waits for a quorum, so writes go no faster than the slower
    // of this node's storage and the quorum's (T-022).
    let mut debt = ctx.db.storage_debt();
    // Invariant: no code panics while holding this lock.
    if let Some(q) = *ctx.quorum_debt.lock().expect("debt lock poisoned")
        && q.pressure() > debt.pressure()
    {
        debt = q;
    }
    let now = Instant::now();
    let left = deadline.saturating_duration_since(now).as_nanos() as u64;
    let wait = {
        let since = now.duration_since(ctx.epoch).as_nanos() as u64;
        // Invariant: no code panics while holding this lock.
        let mut pacer = ctx.pacer.lock().expect("pacer lock poisoned");
        pacer.admit(since, bytes as u64, debt, left / 2)
    };
    match wait {
        None => Err(Error::Overloaded),
        Some(0) => Ok(()),
        Some(w) => {
            tokio::time::sleep_until((now + Duration::from_nanos(w)).into()).await;
            Ok(())
        }
    }
}

/// Queue a client request for the replica thread, if admission allows.
fn submit(ctx: &Ctx, i: Input) -> Result<(), Error> {
    let bytes = i
        .admitted_bytes()
        .expect("only client requests are submitted");
    if !ctx.admission.admit(ctx.cfg.input_queue, bytes) {
        return Err(Error::Overloaded);
    }
    ctx.input.try_send(i).map_err(|e| {
        ctx.admission.release(bytes);
        match e {
            // Cannot happen while admission holds (Raft has its own room),
            // but overload is the honest answer if it does.
            smpsc::TrySendError::Full(_) => Error::Overloaded,
            // The node is stopping: nothing was executed, so retrying
            // elsewhere is safe.
            smpsc::TrySendError::Disconnected(_) => Error::NotLeader { leader: None },
        }
    })
}

/// Wait for a strong-read permit from the leader (R-HA-2).
async fn read_permit(ctx: &Ctx, deadline: Instant) -> Result<(), Error> {
    let (tx, rx) = oneshot::channel();
    submit(ctx, Input::Read(tx))?;
    match tokio::time::timeout_at(deadline.into(), rx).await {
        Ok(Ok(r)) => r,
        Ok(Err(_)) => Err(unavailable("replica dropped the request")),
        Err(_) => Err(Error::DeadlineExceeded),
    }
}

async fn execute(ctx: &Ctx, body: Bytes) -> Result<pb::Response, Error> {
    use pb::request::Op;
    use pb::response::Result as R;
    let req = pb::Request::decode(body)
        .map_err(|e| Error::InvalidArgument(format!("undecodable request: {e}")))?;
    let timeout = if req.timeout_ms == 0 {
        ctx.cfg.default_timeout
    } else {
        Duration::from_millis(req.timeout_ms as u64)
    };
    let deadline = Instant::now() + timeout;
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
    let (tx, rx) = oneshot::channel();
    match op {
        Op::Get(g) => {
            let pk = wire::tuple_from_pb(g.pk)?;
            read_permit(ctx, deadline).await?;
            let rec = ctx.db.get(&g.keyspace, &pk)?;
            return Ok(pb::Response {
                result: Some(R::Get(pb::GetResponse {
                    record: rec.map(wire::record_to_pb),
                })),
            });
        }
        Op::GetBy(g) => {
            let key = wire::tuple_from_pb(g.key)?;
            read_permit(ctx, deadline).await?;
            let rec = ctx.db.get_by(&g.keyspace, &g.index, &key)?;
            return Ok(pb::Response {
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
            read_permit(ctx, deadline).await?;
            let page = ctx.db.scan(&req)?;
            let items = page
                .items
                .into_iter()
                .map(|i| pb::ScanItem {
                    key: Some(wire::tuple_to_pb(&i.key)),
                    record: Some(wire::record_to_pb(i.record)),
                })
                .collect();
            return Ok(pb::Response {
                result: Some(R::Scan(pb::ScanResponse {
                    items,
                    cursor: page.cursor.map(Bytes::from).unwrap_or_default(),
                })),
            });
        }
        Op::CreateKeyspace(c) => submit(
            ctx,
            Input::CreateKeyspace(
                c.name,
                c.indexes.into_iter().map(wire::index_def_from_pb).collect(),
                tx,
            ),
        )?,
        Op::CreateIndex(c) => submit(
            ctx,
            Input::CreateIndex(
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
            Input::RegisterSession(wire::session_from_pb(&r.session)?, tx),
        )?,
        Op::Txn(t) => {
            let bytes = t.encoded_len() + 64;
            let txn = wire::txn_from_pb(t)?;
            zeta_core::model::check_txn(&txn)?;
            pace(ctx, bytes, deadline).await?;
            submit(
                ctx,
                Input::Txn {
                    txn,
                    origin,
                    bytes,
                    deadline,
                    reply: tx,
                },
            )?;
        }
        write => {
            // What the write carries (value, keys, names), plus a fixed
            // cost per write.
            let bytes = write.encoded_len() + 64;
            let op = wire::write_op_from_pb(write)?;
            pace(ctx, bytes, deadline).await?;
            submit(
                ctx,
                Input::Write {
                    op,
                    origin,
                    bytes,
                    deadline,
                    reply: tx,
                },
            )?;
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
    Ok(pb::Response {
        result: Some(match r {
            Reply::Write(w) => R::Write(wire::write_outcome_to_pb(w)),
            Reply::Ok => R::Ok(pb::Empty {}),
            Reply::Txn(o) => R::Txn(wire::txn_outcome_to_pb(o)),
        }),
    })
}
