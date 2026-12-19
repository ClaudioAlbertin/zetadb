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
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot};
use zeta_core::limits::SESSION_WINDOW;
use zeta_core::{
    CounterChange, Counters, Error, IndexDef, Origin, Record, ScanPage, ScanRequest, Tuple, Txn,
    TxnOutcome, WriteOp, WriteOutcome,
};
use zeta_proto::{self as wire, HEADER_LEN, Header, MAX_FRAME_BODY, MSG_REQUEST, MSG_RESPONSE, pb};

pub use zeta_core::{Component, Condition, IndexKey, ScanItem, tuple};

/// Pause before retrying when no leader is known or a node is unreachable.
const RETRY_PAUSE: Duration = Duration::from_millis(20);
/// The longest pause a server's retry hint makes the client take.
const MAX_RETRY_WAIT: Duration = Duration::from_secs(1);
/// Longest wait for a connection, so a node that drops packets costs a
/// retry elsewhere rather than the whole deadline.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<pb::Response>>>>>;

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
    /// The cluster's ranges, learned on connecting.
    ranges: AtomicU32,
    /// Open connections, by node address.
    conns: Mutex<HashMap<String, Conn>>,
    /// Each range's leader, as last heard.
    leaders: Mutex<Vec<Option<String>>>,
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
            let mut hdr = [0u8; HEADER_LEN];
            loop {
                if rd.read_exact(&mut hdr).await.is_err() {
                    break;
                }
                let h = Header::decode(&hdr);
                if h.msg_type != MSG_RESPONSE || h.len as usize > MAX_FRAME_BODY {
                    break;
                }
                let mut body = vec![0u8; h.len as usize];
                if rd.read_exact(&mut body).await.is_err() {
                    break;
                }
                let Ok(resp) = pb::Response::decode(bytes::Bytes::from(body)) else {
                    break;
                };
                let tx = p
                    .lock()
                    .expect("pending lock")
                    .as_mut()
                    .and_then(|m| m.remove(&h.request_id));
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
        };
        let mut frame = BytesMut::new();
        // This client follows leaders itself: redirect it, never forward.
        wire::encode_frame_with(&mut frame, id, MSG_REQUEST, wire::FLAG_NO_FORWARD, &req);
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
                session_ts: AtomicU64::new(0),
                ranges: AtomicU32::new(1),
                conns: Mutex::new(HashMap::new()),
                leaders: Mutex::new(vec![None]),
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
        let op = pb::request::Op::Topology(pb::TopologyRequest {});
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

    /// The range a request goes to.
    fn range(&self, op: &pb::request::Op) -> Result<u32, Error> {
        wire::request_range(op, self.shared.ranges.load(Ordering::Relaxed))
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
        let range = self.range(&op)?;
        match op {
            Op::Put(_)
            | Op::AddKeys(_)
            | Op::RemoveKeys(_)
            | Op::Delete(_)
            | Op::Add(_)
            | Op::Txn(_) => self.call_in_session(op, range, deadline).await,
            Op::Get(_) | Op::GetBy(_) | Op::Scan(_) => {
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
                self.send_read(op, range, read, deadline).await
            }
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
                        return Err(Error::Unavailable(
                            "the session expired before an answer came; the write may or \
                             may not have been applied"
                                .into(),
                        ));
                    }
                    // Never executed: send it again in a new session.
                }
                r => return r,
            }
        }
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
    /// strong goes to the next node in turn, spreading reads over the
    /// replicas; one that is not fresh enough redirects it to the leader
    /// (R-CONS-3, R-CONS-5).
    async fn send_read(
        &self,
        op: pb::request::Op,
        range: u32,
        read: Option<pb::ReadMode>,
        deadline: Instant,
    ) -> Result<(pb::response::Result, u64), Error> {
        let to = read.as_ref().map(|_| {
            let i = self.shared.next_seed.fetch_add(1, Ordering::Relaxed);
            self.shared.seeds[i % self.shared.seeds.len()].clone()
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
        let read = matches!(op, Op::Get(_) | Op::GetBy(_) | Op::Scan(_));
        let retry_after_send = read || origin.is_some() || matches!(op, Op::RegisterSession(_));
        let mut hint: Option<String> = to;
        let gave_up = |maybe_executed: bool| {
            if maybe_executed && !read {
                Error::Unavailable(
                    "no answer within the deadline; the write may or may not have been applied"
                        .into(),
                )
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

    /// Any single write operation.
    pub async fn write(&self, op: &WriteOp) -> Result<WriteOutcome, Error> {
        match self.call(wire::write_op_to_pb(op)).await? {
            pb::response::Result::Write(w) => wire::write_outcome_from_pb(w),
            _ => Err(unavailable("unexpected response type")),
        }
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

    /// Add to an existing record's counters, each change within its bounds
    /// (R-API-7). Returns the record's new version and all its counters.
    pub async fn add(
        &self,
        keyspace: &str,
        pk: Tuple,
        changes: &[CounterChange],
    ) -> Result<(u64, Counters), Error> {
        let op = WriteOp::Add {
            keyspace: keyspace.into(),
            pk,
            changes: changes.to_vec(),
            cond: None,
        };
        match self.write(&op).await? {
            WriteOutcome::Added { version, counters } => Ok((version, counters)),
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
}
