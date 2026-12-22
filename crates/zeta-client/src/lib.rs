//! Rust client for Zeta's native protocol (SPEC R-WIRE-1).
//!
//! A [`Client`] holds one multiplexed TCP connection to each node it talks
//! to. The cluster is split into ranges, each led by some node; the client
//! learns how many on connecting, and sends each request to the leader of
//! the range holding its keyspace (`zeta_proto::request_range`). It is
//! cheap to clone, and any number of tasks can issue requests concurrently;
//! responses are matched to requests by id and may complete out of order.

use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use prost::Message;
use std::collections::VecDeque;
use std::ops::Bound;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot};
use zeta_core::limits::SESSION_WINDOW;
use zeta_core::{
    ChangesFrom, ChangesPage, ChangesRequest, Error, IndexDef, Origin, Record, ScanPage,
    ScanRequest, Tuple, Txn, TxnOutcome, WriteOp, WriteOutcome,
};
use zeta_proto::{self as wire, MAX_FRAME_BODY, pb};

/// Read the next frame on a connection, which must hold a response; `None`
/// once the connection ends or breaks the protocol (R-WIRE-1).
async fn read_response(rd: &mut (impl tokio::io::AsyncRead + Unpin)) -> Option<pb::Response> {
    let mut prefix = wire::FramePrefix::default();
    let len = loop {
        if let Some(n) = prefix.push(rd.read_u8().await.ok()?).ok()? {
            break n;
        }
    };
    if len > MAX_FRAME_BODY as u64 {
        return None;
    }
    let mut body = vec![0u8; len as usize];
    rd.read_exact(&mut body).await.ok()?;
    match pb::Frame::decode(bytes::Bytes::from(body)).ok()?.body? {
        pb::frame::Body::Response(r) => Some(r),
        pb::frame::Body::Request(_) => None,
    }
}

pub use zeta_core::{
    Component, Condition, IndexKey, ScanItem, decode_number, encode_number, tuple,
};

/// Keyspace placements a client remembers at most.
const MAX_PLACEMENTS: usize = 1 << 16;

/// Pause before retrying when no leader is known or a node is unreachable.
const RETRY_PAUSE: Duration = Duration::from_millis(20);
/// The longest pause a server's retry hint makes the client take.
const MAX_RETRY_WAIT: Duration = Duration::from_secs(1);
/// Longest wait for a connection, so a node that drops packets costs a
/// retry elsewhere rather than the whole deadline.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<pb::Response>>>>>;

/// One node of the cluster, as the meta range's leader knows it
/// (R-REPL-4b).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// Its place among its peers.
    pub slot: u64,
    /// Where peers reach it; empty if unknown.
    pub addr: String,
    /// The zone it reported; empty if none.
    pub zone: String,
    /// Removed from the cluster.
    pub removed: bool,
    /// A voter of the meta range.
    pub member: bool,
    /// The meta range's leader heard from it recently.
    pub live: bool,
}

/// A handle to a Zeta cluster. Cheap to clone; any number of tasks can issue
/// requests concurrently over one multiplexed connection per node.
///
/// Requests follow `NotLeader` redirects and survive failover within their
/// deadline (R-HA-3). Reads are retried freely. Writes and transactions are
/// sent in a client session (R-API-6), one per range, registered on the
/// range's first write, so a
/// write whose outcome is unknown is retried too, and takes effect exactly
/// once. Only if no answer comes before the deadline, or the session
/// expires after a send, does a write fail with `Unavailable`: it may or
/// may not have been applied.
#[derive(Clone)]
pub struct Client {
    shared: Arc<Shared>,
    timeout: Duration,
    read_mode: ReadMode,
}

/// How fresh a read must be (R-CONS-3). Every mode but `Strong` may be
/// served by any replica fresh enough for it, and otherwise by the leader:
/// a read never fails for freshness (R-CONS-5).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum ReadMode {
    /// Serializable, and sees every write acknowledged before it began.
    #[default]
    Strong,
    /// Sees this client's own writes and never goes back in time from
    /// what it has read: at or after [`Client::session_ts`] (R-CONS-6).
    Session,
    /// A consistent snapshot no older than this.
    Bounded(Duration),
    /// A consistent snapshot at exactly this timestamp.
    AsOf(u64),
}

struct Shared {
    seeds: Vec<String>,
    /// The latest timestamp any request of this client was served at
    /// (R-CONS-6).
    session_ts: AtomicU64,
    next_seed: AtomicUsize,
    /// Live nodes in the client's zone, to which reads in every mode but
    /// `Strong` go ([`Client::prefer_zone`]); empty for any node.
    near: Mutex<Vec<String>>,
    /// The cluster's ranges, learned on connecting.
    ranges: AtomicU32,
    /// Open connections, by node address.
    conns: Mutex<HashMap<String, Conn>>,
    /// Each range's leader, as last heard.
    leaders: Mutex<Vec<Option<String>>>,
    /// Each keyspace's range, as a node reported it. A keyspace never
    /// moves until ranges split, so an entry never goes stale. At most
    /// [`MAX_PLACEMENTS`] entries.
    placements: Mutex<HashMap<String, u32>>,
    /// The client session in each range, once registered.
    sessions: Mutex<HashMap<u32, Session>>,
    /// One registration at a time.
    registering: Mutex<HashMap<u32, Arc<tokio::sync::Mutex<()>>>>,
    /// A sequence number was released.
    seq_freed: Notify,
}

/// A client session (R-API-6) and the sequence numbers in flight in it.
struct Session {
    id: u128,
    next_seq: u64,
    /// Requests that may still be retried. A new sequence number is never
    /// `SESSION_WINDOW` or more past the oldest of them, so its reply slot
    /// is never reused while it may be retried.
    in_flight: BTreeSet<u64>,
}

impl Session {
    fn take_seq(&mut self) -> Option<u64> {
        if let Some(&oldest) = self.in_flight.first()
            && self.next_seq >= oldest + SESSION_WINDOW
        {
            return None;
        }
        let s = self.next_seq;
        self.next_seq += 1;
        self.in_flight.insert(s);
        Some(s)
    }
}

/// A write of a [`Client::write_many`] that has no answer yet.
struct BatchedWrite<'a> {
    /// The write, and its place in the caller's list.
    op: &'a (usize, pb::request::Op),
    session: u128,
    request: pb::Request,
    /// Whether an earlier send may have applied it.
    maybe_executed: bool,
}

/// Batches of a [`Client::load`] in flight at once.
const LOAD_IN_FLIGHT: usize = 4;

/// A sequence number in flight, released when dropped.
struct HeldSeq<'a> {
    shared: &'a Shared,
    range: u32,
    session: u128,
    seq: u64,
}

impl Drop for HeldSeq<'_> {
    fn drop(&mut self) {
        if let Some(s) = self
            .shared
            .sessions
            .lock()
            .expect("session lock")
            .get_mut(&self.range)
            && s.id == self.session
        {
            s.in_flight.remove(&self.seq);
        }
        self.shared.seq_freed.notify_waiters();
    }
}

/// A session id drawn at random: 128 bits from the standard library's
/// randomly keyed hasher, so two clients never share one in practice.
fn random_session_id() -> u128 {
    use std::hash::{BuildHasher, Hasher};
    let mut id = 0u128;
    for i in 0..2u64 {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(i);
        h.write_u128(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos()),
        );
        id = (id << 64) | h.finish() as u128;
    }
    id
}

/// One multiplexed connection to one server.
#[derive(Clone)]
struct Conn {
    addr: String,
    frames: mpsc::Sender<BytesMut>,
    pending: Pending,
    next_id: Arc<AtomicU64>,
}

struct CallError {
    /// Whether the request may have reached the server.
    sent: bool,
    /// Whether the server itself answered with the error, so the
    /// connection is healthy.
    answered: bool,
    err: Error,
}

/// The error of a write that may have been applied, once its deadline is
/// past.
fn unanswered() -> Error {
    unavailable("no answer within the deadline; the write may or may not have been applied")
}

/// The error of a write that may have been applied, and can no longer be
/// asked about.
fn expired_unanswered() -> Error {
    unavailable(
        "the session expired before an answer came; the write may or may not have been applied",
    )
}

fn unavailable(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(e.to_string())
}

impl Conn {
    async fn open(addr: &str) -> Result<Conn, Error> {
        let stream = TcpStream::connect(addr).await.map_err(unavailable)?;
        stream.set_nodelay(true).map_err(unavailable)?;
        let (rd, mut wr) = stream.into_split();
        let pending: Pending = Arc::new(Mutex::new(Some(HashMap::new())));
        let (frames, mut frames_rx) = mpsc::channel::<BytesMut>(4096);
        tokio::spawn(async move {
            let mut buf = BytesMut::with_capacity(64 << 10);
            while let Some(f) = frames_rx.recv().await {
                buf.extend_from_slice(&f);
                while buf.len() < (256 << 10) {
                    match frames_rx.try_recv() {
                        Ok(f) => buf.extend_from_slice(&f),
                        Err(_) => break,
                    }
                }
                if wr.write_all(&buf).await.is_err() {
                    return;
                }
                buf.clear();
            }
        });
        let p = pending.clone();
        tokio::spawn(async move {
            let mut rd = BufReader::with_capacity(64 << 10, rd);
            loop {
                let Some(resp) = read_response(&mut rd).await else {
                    break;
                };
                let tx = p
                    .lock()
                    .expect("pending lock")
                    .as_mut()
                    .and_then(|m| m.remove(&resp.id));
                if let Some(tx) = tx {
                    let _ = tx.send(resp);
                }
            }
            // Connection gone: fail everything still waiting.
            p.lock().expect("pending lock").take();
        });
        Ok(Conn {
            addr: addr.to_string(),
            frames,
            pending,
            next_id: Arc::new(AtomicU64::new(1)),
        })
    }

    fn is_same(&self, other: &Conn) -> bool {
        Arc::ptr_eq(&self.pending, &other.pending)
    }

    fn is_closed(&self) -> bool {
        self.pending.lock().expect("pending lock").is_none() || self.frames.is_closed()
    }

    /// The response, and the timestamp it was served at.
    async fn call(
        &self,
        op: pb::request::Op,
        origin: Option<Origin>,
        read: Option<pb::ReadMode>,
        timeout: Duration,
    ) -> Result<(pb::response::Result, u64), CallError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let not_sent = |e| CallError {
            sent: false,
            answered: false,
            err: unavailable(e),
        };
        match self.pending.lock().expect("pending lock").as_mut() {
            Some(m) => m.insert(id, tx),
            None => return Err(not_sent("connection closed")),
        };
        let req = pb::Request {
            timeout_ms: timeout.as_millis().clamp(1, u32::MAX as u128) as u32,
            origin: origin.map(wire::origin_to_pb),
            read,
            op: Some(op),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        // This client follows leaders itself: redirect it, never forward.
        wire::request_frame(&mut frame, id, true, req);
        if self.frames.send(frame).await.is_err() {
            return Err(not_sent("connection closed"));
        }
        let sent = |err| CallError {
            sent: true,
            answered: false,
            err,
        };
        // Allow a little slack beyond the server-side deadline for the trip back.
        match tokio::time::timeout(timeout + Duration::from_millis(250), rx).await {
            Ok(Ok(resp)) => match resp.result {
                Some(pb::response::Result::Error(e)) => Err(CallError {
                    sent: true,
                    answered: true,
                    err: wire::error_from_pb(e),
                }),
                Some(r) => Ok((r, resp.ts)),
                None => Err(sent(unavailable("empty response"))),
            },
            Ok(Err(_)) => Err(sent(unavailable("connection closed"))),
            Err(_) => {
                if let Some(m) = self.pending.lock().expect("pending lock").as_mut() {
                    m.remove(&id);
                }
                // We stopped waiting, but the server may still execute it:
                // the outcome is unknown, never "not executed" (R-API-5).
                Err(sent(unavailable("no response within the deadline")))
            }
        }
    }
}

impl Client {
    /// Connect to a single server (or a cluster through one seed address).
    pub async fn connect(addr: SocketAddr) -> Result<Client, Error> {
        Self::connect_cluster(&[addr.to_string()]).await
    }

    /// Connect to a cluster. `seeds` are any of its nodes' client
    /// addresses; the client finds the leader by itself.
    pub async fn connect_cluster(seeds: &[String]) -> Result<Client, Error> {
        if seeds.is_empty() {
            return Err(Error::InvalidArgument("no seed addresses".into()));
        }
        let client = Client {
            shared: Arc::new(Shared {
                seeds: seeds.to_vec(),
                next_seed: AtomicUsize::new(0),
                near: Mutex::new(Vec::new()),
                session_ts: AtomicU64::new(0),
                ranges: AtomicU32::new(1),
                conns: Mutex::new(HashMap::new()),
                leaders: Mutex::new(vec![None]),
                placements: Mutex::new(HashMap::new()),
                sessions: Mutex::new(HashMap::new()),
                registering: Mutex::new(HashMap::new()),
                seq_freed: Notify::new(),
            }),
            timeout: Duration::from_secs(5),
            read_mode: ReadMode::Strong,
        };
        // Learn the ranges, and fail fast if no seed is reachable at all.
        let mut last = None;
        for _ in 0..seeds.len() {
            match client.topology().await {
                Ok(()) => return Ok(client),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one seed was tried"))
    }

    /// Ask the next seed how many ranges the cluster has, and who leads
    /// them.
    async fn topology(&self) -> Result<(), Error> {
        let c = self.conn(0, None).await?;
        let op = pb::request::Op::Topology(pb::TopologyRequest { keyspaces: vec![] });
        let t = match c.call(op, None, None, self.timeout).await {
            Ok((pb::response::Result::Topology(t), _)) => t,
            Ok(_) => return Err(unavailable("unexpected response to a topology request")),
            Err(e) => {
                if !e.answered {
                    self.forget(&c);
                }
                return Err(e.err);
            }
        };
        if t.ranges == 0 || t.ranges > zeta_core::layout::MAX_RANGES {
            return Err(unavailable(format!(
                "a topology of {} ranges cannot be right",
                t.ranges
            )));
        }
        let leaders = (0..t.ranges as usize)
            .map(|r| t.leaders.get(r).filter(|a| !a.is_empty()).cloned())
            .collect();
        *self.shared.leaders.lock().expect("client lock") = leaders;
        self.shared.ranges.store(t.ranges, Ordering::Relaxed);
        Ok(())
    }

    /// The range a request goes to. A keyspace this client has not met
    /// yet is looked up first; one no node knows goes to the meta range,
    /// which answers for it (R-PART-6).
    async fn range(&self, op: &pb::request::Op) -> Result<u32, Error> {
        if let Some(ks) = wire::request_keyspace(op)
            && self.placement(ks).is_none()
        {
            self.look_up(ks).await?;
        }
        wire::request_range(op, self.shared.ranges.load(Ordering::Relaxed), |k| {
            self.placement(k)
        })
    }

    fn placement(&self, keyspace: &str) -> Option<u32> {
        self.shared
            .placements
            .lock()
            .expect("client lock")
            .get(keyspace)
            .copied()
    }

    /// Ask a node which range holds `keyspace`. If the node does not
    /// know, the request goes to the meta range, which knows it if any node
    /// does. A node that cannot be asked is an error, so that the request
    /// is not answered `KEYSPACE_NOT_FOUND` for a keyspace that exists.
    async fn look_up(&self, keyspace: &str) -> Result<(), Error> {
        // Each node at most once, as a failed connection moves on to the
        // next seed.
        let mut last = None;
        let mut found = None;
        for _ in 0..=self.shared.seeds.len() {
            let c = match self.conn(zeta_core::layout::META_RANGE, None).await {
                Ok(c) => c,
                Err(e) => {
                    last = Some(e);
                    continue;
                }
            };
            let op = pb::request::Op::Topology(pb::TopologyRequest {
                keyspaces: vec![keyspace.to_string()],
            });
            match c.call(op, None, None, self.timeout).await {
                Ok((pb::response::Result::Topology(t), _)) => {
                    found = Some(t);
                    break;
                }
                Ok(_) => last = Some(unavailable("unexpected response to a topology request")),
                Err(e) => {
                    if !e.answered {
                        self.forget(&c);
                    }
                    last = Some(e.err);
                }
            }
        }
        let Some(t) = found else {
            return Err(last.unwrap_or_else(|| unavailable("no node to ask")));
        };
        let ranges = self.shared.ranges.load(Ordering::Relaxed);
        let mut p = self.shared.placements.lock().expect("client lock");
        for pl in t.placements {
            if let Some(r) = pl.range.filter(|r| *r < ranges) {
                if p.len() >= MAX_PLACEMENTS {
                    p.clear();
                }
                p.insert(pl.keyspace, r);
            }
        }
        Ok(())
    }

    /// A handle with a different request deadline (R-API-3).
    pub fn with_timeout(&self, timeout: Duration) -> Client {
        Client {
            timeout,
            ..self.clone()
        }
    }

    /// A handle whose reads use `mode` (R-CONS-3). It shares this one's
    /// session: what either writes or reads, the other's `Session` reads
    /// see.
    pub fn with_read_mode(&self, mode: ReadMode) -> Client {
        Client {
            read_mode: mode,
            ..self.clone()
        }
    }

    /// The latest timestamp any request of this client, or of a handle
    /// cloned from it, was served at: a write's commit, or a read's
    /// snapshot (R-CONS-4, R-CONS-6). It spans every range, so a range
    /// idle for a while may need to catch up before it can serve a read
    /// at it.
    pub fn session_ts(&self) -> u64 {
        self.shared.session_ts.load(Ordering::Acquire)
    }

    /// A connection for `range`: to `to` (a leader hint), else to the
    /// range's known leader, else to any node already connected, else to
    /// the next seed.
    async fn conn(&self, range: u32, to: Option<String>) -> Result<Conn, Error> {
        let addr = to.or_else(|| {
            self.shared
                .leaders
                .lock()
                .expect("client lock")
                .get(range as usize)
                .cloned()
                .flatten()
        });
        {
            let conns = self.shared.conns.lock().expect("client lock");
            let open = match &addr {
                Some(a) => conns.get(a).filter(|c| !c.is_closed()),
                None => conns.values().find(|c| !c.is_closed()),
            };
            if let Some(c) = open {
                return Ok(c.clone());
            }
        }
        let addr = addr.unwrap_or_else(|| {
            let i = self.shared.next_seed.fetch_add(1, Ordering::Relaxed);
            self.shared.seeds[i % self.shared.seeds.len()].clone()
        });
        let opened = tokio::time::timeout(CONNECT_TIMEOUT, Conn::open(&addr))
            .await
            .unwrap_or_else(|_| Err(unavailable(format!("connecting to {addr} timed out"))));
        let c = match opened {
            Ok(c) => c,
            Err(e) => {
                self.forget_leader(&addr);
                return Err(e);
            }
        };
        let mut conns = self.shared.conns.lock().expect("client lock");
        // Another task may have connected meanwhile: keep one.
        let c = match conns.get(&addr) {
            Some(x) if !x.is_closed() => x.clone(),
            _ => {
                conns.insert(addr, c.clone());
                c
            }
        };
        Ok(c)
    }

    /// Drop a connection that failed, and forget it led anything.
    fn forget(&self, c: &Conn) {
        self.drop_conn(c);
        self.forget_leader(&c.addr);
    }

    /// Close a connection: the next request to its node opens another.
    fn drop_conn(&self, c: &Conn) {
        let mut conns = self.shared.conns.lock().expect("client lock");
        if conns.get(&c.addr).is_some_and(|x| x.is_same(c)) {
            conns.remove(&c.addr);
        }
    }

    /// Forget that the node at `addr` leads anything.
    fn forget_leader(&self, addr: &str) {
        for l in self.shared.leaders.lock().expect("client lock").iter_mut() {
            if l.as_deref() == Some(addr) {
                *l = None;
            }
        }
    }

    /// Note a range's leader as a node reported it.
    fn set_leader(&self, range: u32, leader: Option<String>) {
        if let Some(l) = self
            .shared
            .leaders
            .lock()
            .expect("client lock")
            .get_mut(range as usize)
        {
            *l = leader;
        }
    }

    async fn call(&self, op: pb::request::Op) -> Result<pb::response::Result, Error> {
        Ok(self.call_ts(op).await?.0)
    }

    /// The response, and the timestamp it was served at (R-CONS-4).
    async fn call_ts(&self, op: pb::request::Op) -> Result<(pb::response::Result, u64), Error> {
        use pb::request::Op;
        let deadline = Instant::now() + self.timeout;
        let range = self.range(&op).await?;
        match op {
            Op::Put(_)
            | Op::AddKeys(_)
            | Op::RemoveKeys(_)
            | Op::Delete(_)
            | Op::Add(_)
            | Op::Txn(_) => self.call_in_session(op, range, deadline).await,
            Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) | Op::Scan(_) => {
                use pb::read_mode::Mode;
                let mode = match self.read_mode {
                    ReadMode::Strong => None,
                    ReadMode::Session => Some(Mode::Session(self.session_ts())),
                    ReadMode::Bounded(d) => {
                        Some(Mode::BoundedMs(d.as_millis().min(u32::MAX as u128) as u32))
                    }
                    ReadMode::AsOf(t) => Some(Mode::AsOf(t)),
                };
                let read = mode.map(|m| pb::ReadMode { mode: Some(m) });
                let spread = read.is_some();
                self.send_read(op, range, read, spread, deadline).await
            }
            // Any replica serves a change feed (R-CDC-6).
            Op::Changes(_) => self.send_read(op, range, None, true, deadline).await,
            // The idempotent admin requests (SPEC §3.1).
            _ => self.send(op, range, None, deadline, &mut false).await,
        }
    }

    /// Send a write in the client session (R-API-6): retried until it is
    /// answered or the deadline passes, and executed at most once.
    async fn call_in_session(
        &self,
        op: pb::request::Op,
        range: u32,
        deadline: Instant,
    ) -> Result<(pb::response::Result, u64), Error> {
        loop {
            let (session, seq) = self.take_seq(range, deadline).await?;
            // Released however this ends, the caller dropping the future
            // included, so the window never fills with abandoned numbers.
            let _held = HeldSeq {
                shared: &self.shared,
                range,
                session,
                seq,
            };
            let mut maybe_executed = false;
            let r = self
                .send(
                    op.clone(),
                    range,
                    Some(Origin { session, seq }),
                    deadline,
                    &mut maybe_executed,
                )
                .await;
            match r {
                Err(Error::SessionExpired) => {
                    self.expire(range, session);
                    if maybe_executed {
                        return Err(expired_unanswered());
                    }
                    // Never executed: send it again in a new session.
                }
                r => return r,
            }
        }
    }

    /// Another sequence number in the range's session, if one is free
    /// now: never waits.
    fn try_take_seq(&self, range: u32) -> Option<(u128, u64)> {
        let mut s = self.shared.sessions.lock().expect("session lock");
        let s = s.get_mut(&range)?;
        s.take_seq().map(|seq| (s.id, seq))
    }

    /// Send `ops`, all of range `range`, as batches in its session: each
    /// batch takes as many sequence numbers as are free, at least one, so
    /// concurrent batches never wait on each other's (R-API-6, R-API-8).
    /// Each write is retried, and fails, as one sent alone would be
    /// ([`Client::call_in_session`]).
    async fn write_many_in(
        &self,
        range: u32,
        ops: &[(usize, pb::request::Op)],
        out: &mut [Option<Result<WriteOutcome, Error>>],
        deadline: Instant,
    ) -> Result<(), Error> {
        let mut rest: Vec<&(usize, pb::request::Op)> = ops.iter().collect();
        while !rest.is_empty() {
            let mut held = vec![self.take_seq(range, deadline).await?];
            while held.len() < rest.len()
                && let Some(s) = self.try_take_seq(range)
            {
                held.push(s);
            }
            let _held: Vec<HeldSeq> = held
                .iter()
                .map(|&(session, seq)| HeldSeq {
                    shared: &self.shared,
                    range,
                    session,
                    seq,
                })
                .collect();
            let later = rest.split_off(held.len());
            let mut batch: Vec<BatchedWrite> = rest
                .into_iter()
                .zip(held)
                .map(|(op, (session, seq))| BatchedWrite {
                    op,
                    session,
                    request: pb::Request {
                        origin: Some(wire::origin_to_pb(Origin { session, seq })),
                        op: Some(op.1.clone()),
                        ..Default::default()
                    },
                    maybe_executed: false,
                })
                .collect();
            rest = later;
            // Writes without an answer yet go again, with the same
            // origins, after a growing pause (R-LAT-4).
            let mut pause = Duration::from_millis(5);
            while !batch.is_empty() {
                let op = pb::request::Op::WriteMany(pb::WriteManyRequest {
                    ops: batch.iter().map(|w| w.request.clone()).collect(),
                });
                let mut maybe_executed = false;
                let (r, _) = self
                    .send(op, range, None, deadline, &mut maybe_executed)
                    .await?;
                let pb::response::Result::WriteMany(answer) = r else {
                    return Err(unavailable("unexpected response type"));
                };
                if answer.results.len() != batch.len() {
                    return Err(unavailable("a batch answered with the wrong count"));
                }
                let late = Instant::now() + pause >= deadline;
                let mut again = Vec::new();
                for (mut w, r) in batch.into_iter().zip(answer.results) {
                    w.maybe_executed |= maybe_executed;
                    let e = match r.result {
                        Some(pb::response::Result::Write(o)) => {
                            out[w.op.0] = Some(wire::write_outcome_from_pb(o));
                            continue;
                        }
                        Some(pb::response::Result::Error(e)) => wire::error_from_pb(e),
                        _ => return Err(unavailable("unexpected response type")),
                    };
                    out[w.op.0] = Some(Err(match e {
                        Error::SessionExpired => {
                            self.expire(range, w.session);
                            if !w.maybe_executed {
                                rest.push(w.op);
                                continue;
                            }
                            expired_unanswered()
                        }
                        Error::Overloaded { .. }
                        | Error::NotLeader { .. }
                        | Error::Unavailable(_)
                            if !late =>
                        {
                            w.maybe_executed |= matches!(e, Error::Unavailable(_));
                            if let Error::NotLeader { leader } = e {
                                self.set_leader(range, leader);
                            }
                            again.push(w);
                            continue;
                        }
                        // This attempt never ran, but an earlier one may have.
                        Error::Overloaded { .. }
                        | Error::NotLeader { .. }
                        | Error::DeadlineExceeded
                            if w.maybe_executed =>
                        {
                            unanswered()
                        }
                        Error::NotLeader { .. } => Error::DeadlineExceeded,
                        e => e,
                    }));
                }
                batch = again;
                if !batch.is_empty() {
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_millis(200));
                }
            }
        }
        Ok(())
    }

    /// A sequence number in the range's session, registering one first if
    /// there is none.
    async fn take_seq(&self, range: u32, deadline: Instant) -> Result<(u128, u64), Error> {
        loop {
            let freed = self.shared.seq_freed.notified();
            tokio::pin!(freed);
            // Listen before looking, so a release in between is not missed.
            freed.as_mut().enable();
            let registered = {
                let mut s = self.shared.sessions.lock().expect("session lock");
                match s.get_mut(&range) {
                    Some(s) => match s.take_seq() {
                        Some(seq) => return Ok((s.id, seq)),
                        None => true,
                    },
                    None => false,
                }
            };
            if registered {
                // The window is full: wait for the oldest request to finish.
                tokio::time::timeout_at(deadline.into(), freed)
                    .await
                    .map_err(|_| Error::DeadlineExceeded)?;
            } else {
                self.register(range, deadline).await?;
            }
        }
    }

    async fn register(&self, range: u32, deadline: Instant) -> Result<(), Error> {
        // One registration at a time per range; a range that elects a
        // leader holds up no other range's.
        let one = self
            .shared
            .registering
            .lock()
            .expect("client lock")
            .entry(range)
            .or_default()
            .clone();
        let _one = tokio::time::timeout_at(deadline.into(), one.lock())
            .await
            .map_err(|_| Error::DeadlineExceeded)?;
        if self
            .shared
            .sessions
            .lock()
            .expect("session lock")
            .contains_key(&range)
        {
            return Ok(());
        }
        let id = random_session_id();
        let op = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
            session: wire::session_to_pb(id),
            range,
        });
        // Registering is idempotent, so it is retried freely.
        self.send(op, range, None, deadline, &mut false).await?;
        self.shared.sessions.lock().expect("session lock").insert(
            range,
            Session {
                id,
                next_seq: 0,
                in_flight: BTreeSet::new(),
            },
        );
        Ok(())
    }

    /// Forget an expired session; the next write registers a new one.
    fn expire(&self, range: u32, session: u128) {
        let mut s = self.shared.sessions.lock().expect("session lock");
        if s.get(&range).is_some_and(|s| s.id == session) {
            s.remove(&range);
        }
        drop(s);
        self.shared.seq_freed.notify_waiters();
    }

    /// Send one request, following redirects and retrying until the
    /// deadline. A read, a registration or a write with an `origin` is
    /// retried even after a send whose outcome is unknown, and
    /// `maybe_executed` notes that one was. Any other write is not: its
    /// unknown outcome is returned (R-API-5).
    async fn send(
        &self,
        op: pb::request::Op,
        range: u32,
        origin: Option<Origin>,
        deadline: Instant,
        maybe_executed: &mut bool,
    ) -> Result<(pb::response::Result, u64), Error> {
        self.send_to(op, range, origin, None, None, deadline, maybe_executed)
            .await
    }

    /// Send a read in `read` mode (`None`: strong). One that need not be
    /// strong, `spread`, goes to the next node in turn, spreading reads
    /// over the replicas; one that is not fresh enough redirects it to the
    /// leader (R-CONS-3, R-CONS-5).
    async fn send_read(
        &self,
        op: pb::request::Op,
        range: u32,
        read: Option<pb::ReadMode>,
        spread: bool,
        deadline: Instant,
    ) -> Result<(pb::response::Result, u64), Error> {
        // All pages of one scan go to one node, picked from what the scan
        // asks for, its first page included: the node that served the
        // first page holds the snapshot's history while the scan runs
        // (E-0152).
        let at = match &op {
            pb::request::Op::Scan(s) => {
                let mut fields = s.clone();
                fields.cursor = Default::default();
                fields.limit = 0;
                // FNV-1a: the same scan picks the same node.
                Some(
                    fields
                        .encode_to_vec()
                        .iter()
                        .fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
                            (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3)
                        }),
                )
            }
            _ => None,
        };
        let to = spread.then(|| {
            let i = match at {
                Some(h) => (h >> 32) as usize,
                None => self.shared.next_seed.fetch_add(1, Ordering::Relaxed),
            };
            // The nearest nodes, if known (R-CONS-3); else any seed.
            let near = self.shared.near.lock().expect("client lock");
            match near.len() {
                0 => self.shared.seeds[i % self.shared.seeds.len()].clone(),
                n => near[i % n].clone(),
            }
        });
        self.send_to(op, range, None, read, to, deadline, &mut false)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_to(
        &self,
        op: pb::request::Op,
        range: u32,
        origin: Option<Origin>,
        mode: Option<pb::ReadMode>,
        to: Option<String>,
        deadline: Instant,
        maybe_executed: &mut bool,
    ) -> Result<(pb::response::Result, u64), Error> {
        use pb::request::Op;
        let read = matches!(
            op,
            Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) | Op::Scan(_) | Op::Changes(_)
        );
        // A batch's writes each carry an origin, and a range delete's step
        // only deletes what is there: safe to send again (R-API-8).
        let retry_after_send = read
            || origin.is_some()
            || matches!(
                op,
                Op::RegisterSession(_) | Op::WriteMany(_) | Op::DeleteRange(_)
            );
        let mut hint: Option<String> = to;
        let gave_up = |maybe_executed: bool| {
            if maybe_executed && !read {
                unanswered()
            } else {
                Error::DeadlineExceeded
            }
        };
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(gave_up(*maybe_executed));
            }
            let c = match self.conn(range, hint.take()).await {
                Ok(c) => c,
                Err(e) => {
                    if Instant::now() + RETRY_PAUSE >= deadline {
                        return Err(if *maybe_executed { gave_up(true) } else { e });
                    }
                    tokio::time::sleep(RETRY_PAUSE).await;
                    continue;
                }
            };
            match c.call(op.clone(), origin, mode, left).await {
                Ok((r, ts)) => {
                    self.shared.session_ts.fetch_max(ts, Ordering::AcqRel);
                    return Ok((r, ts));
                }
                Err(CallError {
                    err: Error::NotLeader { leader },
                    ..
                }) => {
                    hint = leader.filter(|l| *l != c.addr);
                    // The node is healthy; it just does not lead this range.
                    self.set_leader(range, hint.clone());
                    if hint.is_none() {
                        // An election or a leadership hand-off is in
                        // progress, or this node is cut off or stopping:
                        // give it a moment, then ask the next seed. A
                        // stopping node keeps answering this way, so its
                        // connection is closed; the other ranges it leads
                        // keep their hints, and only reconnect.
                        self.drop_conn(&c);
                        tokio::time::sleep(RETRY_PAUSE).await;
                        let i = self.shared.next_seed.fetch_add(1, Ordering::Relaxed);
                        hint = Some(self.shared.seeds[i % self.shared.seeds.len()].clone());
                    }
                }
                Err(CallError {
                    sent,
                    answered,
                    err: Error::Unavailable(m),
                }) => {
                    if !answered {
                        self.forget(&c);
                    }
                    if sent {
                        if !retry_after_send {
                            return Err(Error::Unavailable(if answered {
                                m
                            } else {
                                format!("{m}; the write may or may not have been applied")
                            }));
                        }
                        *maybe_executed = true;
                    }
                    tokio::time::sleep(RETRY_PAUSE).await;
                }
                // Overloaded: this attempt never ran, but an earlier one may
                // have, and only a retry can tell.
                Err(CallError {
                    err: Error::Overloaded { retry_after_ms },
                    ..
                }) if *maybe_executed => {
                    // As long as the server asks, within reason: the
                    // deadline still bounds the whole call.
                    let hint = retry_after_ms.map(|ms| Duration::from_millis(u64::from(ms)));
                    tokio::time::sleep(hint.unwrap_or(RETRY_PAUSE).min(MAX_RETRY_WAIT)).await;
                }
                // A server that refused it for its deadline never ran this
                // attempt, but an earlier one may have.
                Err(CallError {
                    err: Error::DeadlineExceeded,
                    ..
                }) => return Err(gave_up(*maybe_executed)),
                Err(CallError { err, .. }) => return Err(err),
            }
        }
    }

    /// Create a keyspace; whether it keeps a change feed is the cluster's
    /// default (R-CDC-5).
    pub async fn create_keyspace(&self, name: &str, indexes: &[IndexDef]) -> Result<(), Error> {
        self.create_keyspace_with(name, indexes, None).await
    }

    /// Create a keyspace that keeps a change feed or not, as `changes` says,
    /// or as the cluster's default if `None` (R-CDC-5).
    pub async fn create_keyspace_with(
        &self,
        name: &str,
        indexes: &[IndexDef],
        changes: Option<bool>,
    ) -> Result<(), Error> {
        self.call(pb::request::Op::CreateKeyspace(pb::CreateKeyspaceRequest {
            name: name.into(),
            indexes: wire::index_defs_to_pb(indexes),
            changes,
        }))
        .await
        .map(|_| ())
    }

    pub async fn create_index(&self, keyspace: &str, index: &IndexDef) -> Result<(), Error> {
        self.call(pb::request::Op::CreateIndex(pb::CreateIndexRequest {
            keyspace: keyspace.into(),
            index: Some(pb::IndexDef {
                name: index.name.clone(),
                unique: index.unique,
            }),
        }))
        .await
        .map(|_| ())
    }

    /// Send reads in every mode but `Strong` to the live nodes in `zone`,
    /// the zone this client runs in, rather than to any node: they are
    /// nearest (R-CONS-3). A replica there that is not fresh enough still
    /// sends the read on to the leader. The nodes are listed once, now:
    /// call again to see nodes that joined or left since. With no live
    /// node in `zone`, or an empty one, reads go to any node. Returns how
    /// many nodes are near. It applies to every clone of this client.
    pub async fn prefer_zone(&self, zone: &str) -> Result<usize, Error> {
        let near: Vec<String> = if zone.is_empty() {
            Vec::new()
        } else {
            self.nodes()
                .await?
                .into_iter()
                .filter(|n| n.zone == zone && n.live && !n.removed && !n.addr.is_empty())
                .map(|n| n.addr)
                .collect()
        };
        let n = near.len();
        *self.shared.near.lock().expect("client lock") = near;
        Ok(n)
    }

    /// The cluster's nodes, as the meta range's leader knows them
    /// (R-REPL-4b).
    pub async fn nodes(&self) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::List, vec![], "")
            .await
    }

    /// Remove nodes from the cluster for good: every range takes their
    /// replicas out and never adds them back, until they are admitted
    /// again (R-REPL-4b). Refused if the nodes left would not hold a live
    /// majority. Returns the nodes after the change; their replicas leave
    /// soon after, one change at a time.
    pub async fn remove_nodes(&self, slots: &[u64]) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::Remove, slots.to_vec(), "")
            .await
    }

    /// Admit removed nodes again. A node comes back with empty data, as a
    /// new replica (R-REPL-4b).
    pub async fn admit_nodes(&self, slots: &[u64]) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::Admit, slots.to_vec(), "")
            .await
    }

    /// Remove every node that reported zone `zone` (R-HA-5), as
    /// [`Client::remove_nodes`] does.
    pub async fn evacuate_zone(&self, zone: &str) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::Evacuate, vec![], zone)
            .await
    }

    async fn nodes_call(
        &self,
        action: pb::nodes_request::Action,
        slots: Vec<u64>,
        zone: &str,
    ) -> Result<Vec<Node>, Error> {
        let op = pb::request::Op::Nodes(pb::NodesRequest {
            action: action as i32,
            slots,
            zone: zone.into(),
        });
        match self.call(op).await? {
            pb::response::Result::Nodes(n) => Ok(n
                .nodes
                .into_iter()
                .map(|n| Node {
                    slot: n.slot,
                    addr: n.addr,
                    zone: n.zone,
                    removed: n.removed,
                    member: n.member,
                    live: n.live,
                })
                .collect()),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// Any single write operation.
    pub async fn write(&self, op: &WriteOp) -> Result<WriteOutcome, Error> {
        match self.call(wire::write_op_to_pb(op)).await? {
            pb::response::Result::Write(w) => wire::write_outcome_from_pb(w),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// Many records of one keyspace in this handle's read mode, all at one
    /// snapshot, in the order of `pks`: each the record or `None`
    /// (R-API-8). At most [`MAX_BATCH_OPS`](zeta_core::limits::MAX_BATCH_OPS).
    pub async fn get_many(
        &self,
        keyspace: &str,
        pks: &[Tuple],
    ) -> Result<Vec<Option<Record>>, Error> {
        if pks.len() > zeta_core::limits::MAX_BATCH_OPS {
            return Err(Error::LimitExceeded("batch size"));
        }
        let mut out = Vec::with_capacity(pks.len());
        let mut at = self.clone();
        while out.len() < pks.len() {
            let op = pb::request::Op::GetMany(pb::GetManyRequest {
                keyspace: keyspace.into(),
                pks: pks[out.len()..].iter().map(wire::tuple_to_pb).collect(),
            });
            let (r, ts) = at.call_ts(op).await?;
            let pb::response::Result::GetMany(g) = r else {
                return Err(unavailable("unexpected response type"));
            };
            if g.records.is_empty() {
                return Err(unavailable("a batched read answered nothing"));
            }
            for r in g.records {
                out.push(r.record.map(wire::record_from_pb).transpose()?);
            }
            // The rest, once values filled a response, at the same snapshot.
            at = self.with_read_mode(ReadMode::AsOf(ts));
        }
        Ok(out)
    }

    /// Many single writes, in any keyspaces, each with its own result in
    /// the order of `ops` (R-API-8). Not atomic as a group: use
    /// [`Client::txn`] for that. Each is executed at most once (R-API-6).
    /// The writes of each range go in one request. At most
    /// [`MAX_BATCH_OPS`](zeta_core::limits::MAX_BATCH_OPS).
    ///
    /// An error in place of the list, such as a missed deadline, says
    /// nothing about the single writes: some may have been applied.
    pub async fn write_many(
        &self,
        ops: &[WriteOp],
    ) -> Result<Vec<Result<WriteOutcome, Error>>, Error> {
        if ops.len() > zeta_core::limits::MAX_BATCH_OPS {
            return Err(Error::LimitExceeded("batch size"));
        }
        let deadline = Instant::now() + self.timeout;
        let mut by_range: std::collections::BTreeMap<u32, Vec<(usize, pb::request::Op)>> =
            std::collections::BTreeMap::new();
        for (i, op) in ops.iter().enumerate() {
            let op = wire::write_op_to_pb(op);
            let range = self.range(&op).await?;
            by_range.entry(range).or_default().push((i, op));
        }
        let mut out: Vec<Option<Result<WriteOutcome, Error>>> = Vec::new();
        out.resize_with(ops.len(), || None);
        for (range, ops) in by_range {
            self.write_many_in(range, &ops, &mut out, deadline).await?;
        }
        // Invariant: `write_many_in` answers every operation it was given.
        Ok(out
            .into_iter()
            .map(|r| r.expect("every write answered"))
            .collect())
    }

    /// Load many writes: batches of
    /// [`MAX_BATCH_OPS`](zeta_core::limits::MAX_BATCH_OPS), a few in flight
    /// at once, through the log like any write (R-API-8). Stops at the
    /// first write that fails, and returns its error; the writes before
    /// it, and some after, may have been applied. Returns how many were
    /// written.
    pub async fn load(&self, ops: impl IntoIterator<Item = WriteOp>) -> Result<u64, Error> {
        let mut ops = ops.into_iter();
        let mut flight = tokio::task::JoinSet::new();
        let mut written = 0u64;
        loop {
            while flight.len() < LOAD_IN_FLIGHT {
                let batch: Vec<WriteOp> = ops
                    .by_ref()
                    .take(zeta_core::limits::MAX_BATCH_OPS)
                    .collect();
                if batch.is_empty() {
                    break;
                }
                let c = self.clone();
                flight.spawn(async move { c.write_many(&batch).await });
            }
            let Some(done) = flight.join_next().await else {
                return Ok(written);
            };
            let results = done.map_err(|e| unavailable(format!("a load batch failed: {e}")))??;
            for r in results {
                r?;
                written += 1;
            }
        }
    }

    /// Delete every record of `keyspace` whose primary key falls within
    /// `start` and `end`, with the prefix semantics of a scan, in steps of
    /// at most [`MAX_BATCH_OPS`](zeta_core::limits::MAX_BATCH_OPS) records
    /// (R-API-8). Not atomic: a record written into the range behind the
    /// steps survives. Returns how many it deleted.
    pub async fn delete_range(
        &self,
        keyspace: &str,
        start: Bound<Tuple>,
        end: Bound<Tuple>,
    ) -> Result<u64, Error> {
        let end = wire::bound_to_pb(&end);
        let mut start = start;
        let mut deleted = 0u64;
        loop {
            let op = pb::request::Op::DeleteRange(pb::DeleteRangeRequest {
                keyspace: keyspace.into(),
                start: Some(wire::bound_to_pb(&start)),
                end: Some(end.clone()),
            });
            let pb::response::Result::DeleteRange(d) = self.call(op).await? else {
                return Err(unavailable("unexpected response type"));
            };
            deleted += u64::from(d.deleted);
            match d.next {
                Some(next) => start = wire::bound_from_pb(Some(next))?,
                None => return Ok(deleted),
            }
        }
    }

    /// Delete every record of `keyspace` whose primary key starts with
    /// `prefix` ([`Client::delete_range`]).
    pub async fn delete_prefix(&self, keyspace: &str, prefix: &Tuple) -> Result<u64, Error> {
        self.delete_range(
            keyspace,
            Bound::Included(prefix.clone()),
            Bound::Included(prefix.clone()),
        )
        .await
    }

    /// A transaction (R-TXN-1): if every condition holds, its operations
    /// are applied in order, all or nothing. An aborted transaction is an
    /// `Ok` outcome that says which parts failed (R-TXN-4).
    pub async fn txn(&self, txn: &Txn) -> Result<TxnOutcome, Error> {
        match self
            .call(pb::request::Op::Txn(wire::txn_to_pb(txn)))
            .await?
        {
            pb::response::Result::Txn(t) => wire::txn_outcome_from_pb(t),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// Insert or replace a value, leaving its keys unchanged. Returns the new version.
    pub async fn put(
        &self,
        keyspace: &str,
        pk: Tuple,
        value: impl Into<Vec<u8>>,
    ) -> Result<u64, Error> {
        let op = WriteOp::Put {
            keyspace: keyspace.into(),
            pk,
            value: value.into(),
            keys: None,
            cond: None,
        };
        match self.write(&op).await? {
            WriteOutcome::Written { version } => Ok(version),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// Add `delta` to a record whose value is a 64-bit integer (see
    /// [`encode_number`]), keeping the sum within `[min, max]`; a missing
    /// record counts as zero (R-API-7). Returns the record's new version and
    /// value.
    pub async fn add(
        &self,
        keyspace: &str,
        pk: Tuple,
        delta: i64,
        min: Option<i64>,
        max: Option<i64>,
    ) -> Result<(u64, i64), Error> {
        let op = WriteOp::Add {
            keyspace: keyspace.into(),
            pk,
            delta,
            min,
            max,
            cond: None,
        };
        match self.write(&op).await? {
            WriteOutcome::Added { version, value } => Ok((version, value)),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    pub async fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>, Error> {
        let op = pb::request::Op::Get(pb::GetRequest {
            keyspace: keyspace.into(),
            pk: Some(wire::tuple_to_pb(pk)),
        });
        self.record(op).await
    }

    pub async fn get_by(
        &self,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<Option<Record>, Error> {
        let op = pb::request::Op::GetBy(pb::GetByRequest {
            keyspace: keyspace.into(),
            index: index.into(),
            key: Some(wire::tuple_to_pb(key)),
        });
        self.record(op).await
    }

    async fn record(&self, op: pb::request::Op) -> Result<Option<Record>, Error> {
        match self.call(op).await? {
            pb::response::Result::Get(g) => g.record.map(wire::record_from_pb).transpose(),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    pub async fn scan(&self, req: &ScanRequest) -> Result<ScanPage, Error> {
        let op = pb::request::Op::Scan(pb::ScanRequest {
            keyspace: req.keyspace.clone(),
            index: req.index.clone().unwrap_or_default(),
            start: Some(wire::bound_to_pb(&req.start)),
            end: Some(wire::bound_to_pb(&req.end)),
            reverse: req.reverse,
            limit: req.limit,
            cursor: req
                .cursor
                .clone()
                .map(bytes::Bytes::from)
                .unwrap_or_default(),
        });
        match self.call_ts(op).await? {
            (pb::response::Result::Scan(s), ts) => Ok(ScanPage {
                ts,
                items: s
                    .items
                    .into_iter()
                    .map(wire::scan_item_from_pb)
                    .collect::<Result<_, _>>()?,
                cursor: if s.cursor.is_empty() {
                    None
                } else {
                    Some(s.cursor.to_vec())
                },
            }),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// One page of a keyspace's change feed (R-CDC-1), from any replica.
    pub async fn changes(&self, req: &ChangesRequest) -> Result<ChangesPage, Error> {
        let op = pb::request::Op::Changes(wire::changes_request_to_pb(req));
        match self.call(op).await? {
            pb::response::Result::Changes(p) => wire::changes_page_from_pb(p),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// Subscribe to the change feeds of `keyspaces`, within primary-key
    /// bounds `start` and `end` (R-CDC-1). See [`Subscription`]. A cursor
    /// resumes the same keyspaces with the same bounds: it does not record
    /// them, and other bounds would miss what the first left out.
    /// `Now` starts with a watermark at once, which only marks the
    /// position: the consumer holds nothing yet.
    pub async fn subscribe(
        &self,
        keyspaces: &[&str],
        start: Bound<Tuple>,
        end: Bound<Tuple>,
        from: SubscribeFrom,
    ) -> Result<Subscription, Error> {
        let mut names: Vec<String> = keyspaces.iter().map(|k| k.to_string()).collect();
        names.sort();
        names.dedup();
        if names.is_empty() || names.len() != keyspaces.len() || names.len() > u16::MAX as usize {
            return Err(Error::InvalidArgument(
                "subscribe to one or more distinct keyspaces".into(),
            ));
        }
        let froms = match from {
            SubscribeFrom::Beginning => vec![ChangesFrom::Beginning; names.len()],
            SubscribeFrom::Timestamp(t) => vec![ChangesFrom::Timestamp(t); names.len()],
            SubscribeFrom::Now => vec![ChangesFrom::Now; names.len()],
            SubscribeFrom::Cursor(c) => decode_subscription(&c, &names)?,
        };
        let mut sub = Subscription {
            client: self.clone(),
            start,
            end,
            feeds: names
                .into_iter()
                .zip(froms)
                .map(|(keyspace, from)| Feed {
                    keyspace,
                    from,
                    watermark: None,
                    resolved: 0,
                    done: true,
                })
                .collect(),
            events: VecDeque::new(),
            target: None,
            emitted: 0,
            next: 0,
            idle: Duration::ZERO,
        };
        // Fix `now` before any event, so that every cursor handed out
        // names a point in time, not "now" again.
        for i in 0..sub.feeds.len() {
            if sub.feeds[i].from == ChangesFrom::Now {
                let page = sub.page(i, None).await?;
                sub.feeds[i].from = ChangesFrom::Cursor(page.cursor);
                sub.feeds[i].watermark = page.watermark;
                sub.feeds[i].resolved = page.resolved;
            }
        }
        Ok(sub)
    }
}

/// Where a subscription starts (R-CDC-1).
#[derive(Clone, Debug, PartialEq)]
pub enum SubscribeFrom {
    /// Every live record, then every change after them.
    Beginning,
    /// Changes from now on.
    Now,
    /// Every record that changed after this commit timestamp.
    Timestamp(u64),
    /// Just after the event or watermark that gave this cursor, for the
    /// same keyspaces (R-CDC-4).
    Cursor(Vec<u8>),
}

/// What a subscription delivers.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// A record's latest state, committed at `ts`; `record` is `None`
    /// once deleted (R-CDC-2).
    Change {
        keyspace: String,
        pk: Tuple,
        ts: u64,
        record: Option<Record>,
        cursor: Vec<u8>,
    },
    /// Once every event before it is applied, the subscribed keyspaces
    /// within the bounds are exactly as the database was at `ts`
    /// (R-CDC-3).
    Watermark { ts: u64, cursor: Vec<u8> },
}

impl Event {
    /// Where to resume from just after this event (R-CDC-4).
    pub fn cursor(&self) -> &[u8] {
        match self {
            Event::Change { cursor, .. } | Event::Watermark { cursor, .. } => cursor,
        }
    }
}

/// Feed entries a page visits at most.
const FEED_PAGE: u32 = 256;
/// The longest pause between polls of a feed with nothing new.
const MAX_FEED_POLL: Duration = Duration::from_millis(200);
/// The format of a subscription's cursor.
const SUBSCRIPTION_CURSOR: u8 = 1;

/// A stream of change events and watermarks over one or more keyspaces
/// (R-CDC-1..4), read a page at a time from any replica, one keyspace
/// after another. The server keeps no state for it (R-CDC-7): its
/// position is the cursor of the last event taken.
///
/// Each keyspace's feed advances in rounds. With several keyspaces, every
/// round ends at one timestamp for all of them, so that a watermark holds
/// across them all; a watermark is delivered only when all have reached
/// it.
pub struct Subscription {
    client: Client,
    start: Bound<Tuple>,
    end: Bound<Tuple>,
    feeds: Vec<Feed>,
    events: VecDeque<Event>,
    /// Where the current round ends, for every keyspace.
    target: Option<u64>,
    /// The last watermark delivered.
    emitted: u64,
    /// The next keyspace to read a page of.
    next: usize,
    /// The pause before the next poll, while nothing new comes.
    idle: Duration,
}

struct Feed {
    keyspace: String,
    from: ChangesFrom,
    /// The watermark of its last round.
    watermark: Option<u64>,
    /// The resolved timestamp last reported for its range.
    resolved: u64,
    /// Whether it finished the current round.
    done: bool,
}

impl Subscription {
    /// The next event; waits for one, polling the feeds. After an error
    /// it can be called again: the subscription is where it was.
    pub async fn next(&mut self) -> Result<Event, Error> {
        loop {
            if let Some(e) = self.events.pop_front() {
                return Ok(e);
            }
            if !self.idle.is_zero() {
                tokio::time::sleep(self.idle).await;
            }
            let found = self.step().await?;
            self.idle = if found {
                Duration::ZERO
            } else {
                (self.idle * 2).clamp(Duration::from_millis(5), MAX_FEED_POLL)
            };
        }
    }

    /// Read one page; whether it brought anything to deliver.
    async fn step(&mut self) -> Result<bool, Error> {
        if self.feeds.iter().all(|f| f.done) {
            self.start_round();
        }
        let n = self.feeds.len();
        let i = (0..n)
            .map(|k| (self.next + k) % n)
            .find(|&k| !self.feeds[k].done)
            .expect("a round has a keyspace left to read");
        self.next = (i + 1) % n;
        let target = self.target;
        let page = self.page(i, target).await?;
        // Idle only when a round ends where the last one did: a page that
        // moved through entries, even ones the bounds left out, is
        // progress.
        let mut found = page
            .watermark
            .is_none_or(|w| self.feeds[i].watermark != Some(w));
        for c in page.changes {
            let cursor = self.cursor_with(i, &ChangesFrom::Cursor(c.cursor));
            self.events.push_back(Event::Change {
                keyspace: self.feeds[i].keyspace.clone(),
                pk: c.pk,
                ts: c.ts,
                record: c.record,
                cursor,
            });
            found = true;
        }
        let f = &mut self.feeds[i];
        f.from = ChangesFrom::Cursor(page.cursor);
        f.resolved = page.resolved;
        if let Some(w) = page.watermark {
            f.watermark = Some(w);
            f.done = true;
        }
        // A watermark once every keyspace stands at the same one.
        if let Some(w) = self.feeds[0].watermark
            && w > self.emitted
            && self.feeds.iter().all(|f| f.done && f.watermark == Some(w))
        {
            self.emitted = w;
            let cursor = self.cursor_with(0, &self.feeds[0].from.clone());
            self.events.push_back(Event::Watermark { ts: w, cursor });
            found = true;
        }
        Ok(found)
    }

    /// Start a round in every keyspace. Alone, a keyspace's round ends
    /// where its replica has resolved. Together, at one timestamp: at
    /// least every keyspace's last watermark (a round that outlived the
    /// history may have ended later than asked), and otherwise as far as
    /// all their ranges have resolved.
    fn start_round(&mut self) {
        for f in &mut self.feeds {
            f.done = false;
        }
        self.target = if self.feeds.len() == 1 {
            None
        } else {
            let resolved = self.feeds.iter().map(|f| f.resolved).min().unwrap_or(0);
            let ahead = self.feeds.iter().filter_map(|f| f.watermark).max();
            match ahead {
                // Before any round, each keyspace ends its first where it
                // can; the next brings them together.
                None if resolved == 0 => None,
                a => Some(resolved.max(a.unwrap_or(0))),
            }
        };
    }

    /// One page of keyspace `i`, retried while the servers are busy, for
    /// as long as the client lets a request take.
    async fn page(&self, i: usize, upto: Option<u64>) -> Result<ChangesPage, Error> {
        let req = ChangesRequest {
            keyspace: self.feeds[i].keyspace.clone(),
            start: self.start.clone(),
            end: self.end.clone(),
            from: self.feeds[i].from.clone(),
            limit: FEED_PAGE,
            upto,
        };
        let deadline = Instant::now() + self.client.timeout;
        loop {
            let r = self.client.changes(&req).await;
            let wait = match &r {
                // The history moved on as the round continued: again.
                Err(Error::SnapshotExpired) => RETRY_PAUSE,
                Err(Error::Overloaded { retry_after_ms }) => retry_after_ms
                    .map_or(RETRY_PAUSE, |ms| Duration::from_millis(ms.into()))
                    .min(MAX_RETRY_WAIT),
                _ => return r,
            };
            if Instant::now() + wait >= deadline {
                return r;
            }
            tokio::time::sleep(wait).await;
        }
    }

    /// The subscription's cursor, with keyspace `i` at `at`.
    fn cursor_with(&self, i: usize, at: &ChangesFrom) -> Vec<u8> {
        let mut v = vec![SUBSCRIPTION_CURSOR];
        v.extend_from_slice(&(self.feeds.len() as u16).to_be_bytes());
        for (k, f) in self.feeds.iter().enumerate() {
            let from = if k == i { at } else { &f.from };
            v.extend_from_slice(&(f.keyspace.len() as u16).to_be_bytes());
            v.extend_from_slice(f.keyspace.as_bytes());
            match from {
                ChangesFrom::Beginning => v.push(0),
                // Invariant: `subscribe` replaces `now` before any event.
                ChangesFrom::Now => unreachable!("no cursor is taken at now"),
                ChangesFrom::Timestamp(t) => {
                    v.push(2);
                    v.extend_from_slice(&t.to_be_bytes());
                }
                ChangesFrom::Cursor(c) => {
                    v.push(3);
                    v.extend_from_slice(&(c.len() as u32).to_be_bytes());
                    v.extend_from_slice(c);
                }
            }
        }
        v
    }
}

/// Each keyspace's position in a subscription cursor, in the order of
/// `names` (sorted), which must be the keyspaces it was taken for.
fn decode_subscription(c: &[u8], names: &[String]) -> Result<Vec<ChangesFrom>, Error> {
    let bad = || Error::InvalidArgument("bad subscription cursor".into());
    let mut r = c;
    let mut take = |n: usize| -> Result<&[u8], Error> {
        if r.len() < n {
            return Err(bad());
        }
        let (a, b) = r.split_at(n);
        r = b;
        Ok(a)
    };
    if take(1)? != [SUBSCRIPTION_CURSOR] {
        return Err(bad());
    }
    let count = u16::from_be_bytes(take(2)?.try_into().expect("2 bytes")) as usize;
    if count != names.len() {
        return Err(Error::InvalidArgument(
            "a subscription cursor for other keyspaces".into(),
        ));
    }
    let mut froms = Vec::with_capacity(count);
    for name in names {
        let len = u16::from_be_bytes(take(2)?.try_into().expect("2 bytes")) as usize;
        if take(len)? != name.as_bytes() {
            return Err(Error::InvalidArgument(
                "a subscription cursor for other keyspaces".into(),
            ));
        }
        froms.push(match take(1)?[0] {
            0 => ChangesFrom::Beginning,
            2 => ChangesFrom::Timestamp(u64::from_be_bytes(take(8)?.try_into().expect("8 bytes"))),
            3 => {
                let len = u32::from_be_bytes(take(4)?.try_into().expect("4 bytes")) as usize;
                ChangesFrom::Cursor(take(len)?.to_vec())
            }
            _ => return Err(bad()),
        });
    }
    if !r.is_empty() {
        return Err(bad());
    }
    Ok(froms)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A subscription cursor names its keyspaces and their positions; a
    /// cursor for others, or a damaged one, is refused, never misread.
    #[test]
    fn a_subscription_cursor_is_checked() {
        let names = vec!["a".to_string(), "b".to_string()];
        let mut good = vec![SUBSCRIPTION_CURSOR, 0, 2];
        for (n, tail) in [("a", vec![0u8]), ("b", vec![2, 0, 0, 0, 0, 0, 0, 0, 7])] {
            good.extend_from_slice(&(n.len() as u16).to_be_bytes());
            good.extend_from_slice(n.as_bytes());
            good.extend_from_slice(&tail);
        }
        assert_eq!(
            decode_subscription(&good, &names).unwrap(),
            vec![ChangesFrom::Beginning, ChangesFrom::Timestamp(7)]
        );
        let other = vec!["a".to_string(), "c".to_string()];
        assert!(decode_subscription(&good, &other).is_err());
        assert!(decode_subscription(&good, &names[..1]).is_err());
        for cut in 0..good.len() {
            assert!(
                decode_subscription(&good[..cut], &names).is_err(),
                "cut at {cut}"
            );
        }
        let mut longer = good.clone();
        longer.push(0);
        assert!(decode_subscription(&longer, &names).is_err());
        // `now` (1) and unknown tags.
        for tag in [1u8, 4] {
            let mut bad = good.clone();
            bad[6] = tag;
            assert!(decode_subscription(&bad, &names).is_err());
        }
    }

    /// A server of one range that answers every other request with what
    /// `answer` returns.
    async fn fake_server(
        mut answer: impl FnMut(pb::request::Op) -> pb::response::Result + Send + 'static,
    ) -> std::net::SocketAddr {
        use pb::request::Op;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            // One connection at a time: the client keeps one per node.
            while let Ok((mut s, _)) = listener.accept().await {
                loop {
                    let mut prefix = wire::FramePrefix::default();
                    let len = loop {
                        let Ok(b) = s.read_u8().await else { break 0 };
                        if let Some(n) = prefix.push(b).unwrap() {
                            break n;
                        }
                    };
                    if len == 0 {
                        break;
                    }
                    let mut body = vec![0u8; len as usize];
                    s.read_exact(&mut body).await.unwrap();
                    let frame = pb::Frame::decode(&body[..]).unwrap();
                    let Some(pb::frame::Body::Request(req)) = frame.body else {
                        panic!("not a request: {frame:?}");
                    };
                    let result = match req.op.unwrap() {
                        Op::Topology(t) => pb::response::Result::Topology(pb::TopologyResponse {
                            ranges: 1,
                            leaders: vec![addr.to_string()],
                            placements: t
                                .keyspaces
                                .into_iter()
                                .map(|keyspace| pb::Placement {
                                    keyspace,
                                    range: Some(0),
                                })
                                .collect(),
                        }),
                        Op::RegisterSession(_) => pb::response::Result::Ok(pb::Empty {}),
                        op => answer(op),
                    };
                    let mut buf = BytesMut::new();
                    let resp = pb::Response {
                        result: Some(result),
                        ..Default::default()
                    };
                    wire::response_frame(&mut buf, req.id, resp);
                    s.write_all(&buf).await.unwrap();
                }
            }
        });
        addr
    }

    /// Each write of a batch ends as one sent alone would: one refused
    /// before it ran goes again, in a new session once the old one has
    /// expired; one that may have run when the session expired has an
    /// unknown outcome, and is never reported as if it had not run.
    // spec: R-API-5, R-API-6, R-API-8
    #[tokio::test]
    async fn a_batched_write_ends_as_a_single_one_would() {
        let refused = |e: Error| pb::response::Result::Error(wire::error_to_pb(&e));
        let written = |version| {
            pb::response::Result::Write(wire::write_outcome_to_pb(WriteOutcome::Written {
                version,
            }))
        };
        let mut calls = 0;
        let addr = fake_server(move |op| {
            let pb::request::Op::WriteMany(w) = op else {
                panic!("unexpected {op:?}");
            };
            calls += 1;
            let results = match (calls, w.ops.len()) {
                (1, 4) => vec![
                    written(1),
                    refused(Error::Unavailable("no answer".into())),
                    refused(Error::NotLeader { leader: None }),
                    refused(Error::SessionExpired),
                ],
                (2, 2) => vec![
                    refused(Error::SessionExpired),
                    refused(Error::SessionExpired),
                ],
                (3, 2) => vec![written(2), written(3)],
                other => panic!("unexpected batch {other:?}"),
            };
            pb::response::Result::WriteMany(pb::WriteManyResponse {
                results: results
                    .into_iter()
                    .map(|r| pb::Response {
                        result: Some(r),
                        ..Default::default()
                    })
                    .collect(),
            })
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let ops: Vec<WriteOp> = (0..4u64)
            .map(|i| WriteOp::Delete {
                keyspace: "k".into(),
                pk: tuple![i],
                cond: None,
            })
            .collect();
        let out = c.write_many(&ops).await.unwrap();
        assert!(out[0].is_ok(), "{out:?}");
        assert!(matches!(out[1], Err(Error::Unavailable(_))), "{out:?}");
        assert!(out[2].is_ok(), "{out:?}");
        assert!(out[3].is_ok(), "{out:?}");
    }

    /// A subscription whose servers stay busy says so once the client's
    /// timeout is past, rather than waiting on them for ever.
    // spec: R-LAT-2, R-CDC-1
    #[tokio::test]
    async fn a_subscription_gives_up_on_busy_servers() {
        let addr = fake_server(|_| {
            pb::response::Result::Error(wire::error_to_pb(&Error::Overloaded {
                retry_after_ms: None,
            }))
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let c = c.with_timeout(Duration::from_millis(200));
        let all = (Bound::Unbounded, Bound::Unbounded);
        let mut sub = c
            .subscribe(&["k"], all.0, all.1, SubscribeFrom::Beginning)
            .await
            .unwrap();
        let r = tokio::time::timeout(Duration::from_secs(10), sub.next()).await;
        assert!(matches!(r, Ok(Err(Error::Overloaded { .. }))), "{r:?}");
    }
}
