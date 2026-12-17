//! Rust client for Zeta's native protocol (SPEC R-WIRE-1).
//!
//! A [`Client`] holds one multiplexed TCP connection to the cluster's
//! leader. It is cheap to clone, and any number of tasks can issue requests
//! concurrently; responses are matched to requests by id and may complete
//! out of order.

use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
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

type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<pb::Response>>>>>;

/// A handle to a Zeta cluster. Cheap to clone; any number of tasks can issue
/// requests concurrently over one multiplexed connection to the current
/// leader.
///
/// Requests follow `NotLeader` redirects and survive failover within their
/// deadline (R-HA-3). Reads are retried freely. Writes and transactions are
/// sent in a client session (R-API-6), registered on the first write, so a
/// write whose outcome is unknown is retried too, and takes effect exactly
/// once. Only if no answer comes before the deadline, or the session
/// expires after a send, does a write fail with `Unavailable`: it may or
/// may not have been applied.
#[derive(Clone)]
pub struct Client {
    shared: Arc<Shared>,
    timeout: Duration,
}

struct Shared {
    seeds: Vec<String>,
    next_seed: AtomicUsize,
    current: Mutex<Option<Conn>>,
    /// The client session, once registered.
    session: Mutex<Option<Session>>,
    /// One registration at a time.
    registering: tokio::sync::Mutex<()>,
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
    session: u128,
    seq: u64,
}

impl Drop for HeldSeq<'_> {
    fn drop(&mut self) {
        if let Some(s) = self.shared.session.lock().expect("session lock").as_mut()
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

    fn is_closed(&self) -> bool {
        self.pending.lock().expect("pending lock").is_none() || self.frames.is_closed()
    }

    async fn call(
        &self,
        op: pb::request::Op,
        origin: Option<Origin>,
        timeout: Duration,
    ) -> Result<pb::response::Result, CallError> {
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
            op: Some(op),
        };
        let mut frame = BytesMut::new();
        wire::encode_frame(&mut frame, id, MSG_REQUEST, &req);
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
                Some(r) => Ok(r),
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
                current: Mutex::new(None),
                session: Mutex::new(None),
                registering: tokio::sync::Mutex::new(()),
                seq_freed: Notify::new(),
            }),
            timeout: Duration::from_secs(5),
        };
        // Fail fast if no seed is reachable at all.
        let mut last = None;
        for _ in 0..seeds.len() {
            match client.conn(None).await {
                Ok(_) => return Ok(client),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one seed was tried"))
    }

    /// A handle with a different request deadline (R-API-3).
    pub fn with_timeout(&self, timeout: Duration) -> Client {
        Client {
            timeout,
            ..self.clone()
        }
    }

    /// The current connection, or a new one to `to` (a leader hint) or to
    /// the next seed.
    async fn conn(&self, to: Option<String>) -> Result<Conn, Error> {
        if to.is_none()
            && let Some(c) = self.shared.current.lock().expect("client lock").as_ref()
            && !c.is_closed()
        {
            return Ok(c.clone());
        }
        let addr = to.unwrap_or_else(|| {
            let i = self.shared.next_seed.fetch_add(1, Ordering::Relaxed);
            self.shared.seeds[i % self.shared.seeds.len()].clone()
        });
        let c = Conn::open(&addr).await?;
        *self.shared.current.lock().expect("client lock") = Some(c.clone());
        Ok(c)
    }

    fn forget(&self, c: &Conn) {
        let mut cur = self.shared.current.lock().expect("client lock");
        if cur.as_ref().is_some_and(|x| x.addr == c.addr) {
            *cur = None;
        }
    }

    async fn call(&self, op: pb::request::Op) -> Result<pb::response::Result, Error> {
        use pb::request::Op;
        let deadline = Instant::now() + self.timeout;
        match op {
            Op::Put(_)
            | Op::AddKeys(_)
            | Op::RemoveKeys(_)
            | Op::Delete(_)
            | Op::Add(_)
            | Op::Txn(_) => self.call_in_session(op, deadline).await,
            // Reads, and the idempotent admin requests (SPEC §3.1).
            _ => self.send(op, None, deadline, &mut false).await,
        }
    }

    /// Send a write in the client session (R-API-6): retried until it is
    /// answered or the deadline passes, and executed at most once.
    async fn call_in_session(
        &self,
        op: pb::request::Op,
        deadline: Instant,
    ) -> Result<pb::response::Result, Error> {
        loop {
            let (session, seq) = self.take_seq(deadline).await?;
            // Released however this ends, the caller dropping the future
            // included, so the window never fills with abandoned numbers.
            let _held = HeldSeq {
                shared: &self.shared,
                session,
                seq,
            };
            let mut maybe_executed = false;
            let r = self
                .send(
                    op.clone(),
                    Some(Origin { session, seq }),
                    deadline,
                    &mut maybe_executed,
                )
                .await;
            match r {
                Err(Error::SessionExpired) => {
                    self.expire(session);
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

    /// A sequence number in the current session, registering one first if
    /// there is none.
    async fn take_seq(&self, deadline: Instant) -> Result<(u128, u64), Error> {
        loop {
            let freed = self.shared.seq_freed.notified();
            tokio::pin!(freed);
            // Listen before looking, so a release in between is not missed.
            freed.as_mut().enable();
            let registered = {
                let mut s = self.shared.session.lock().expect("session lock");
                match s.as_mut() {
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
                self.register(deadline).await?;
            }
        }
    }

    async fn register(&self, deadline: Instant) -> Result<(), Error> {
        let _one = self.shared.registering.lock().await;
        if self.shared.session.lock().expect("session lock").is_some() {
            return Ok(());
        }
        let id = random_session_id();
        let op = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
            range: 0,
            session: wire::session_to_pb(id),
        });
        // Registering is idempotent, so it is retried freely.
        self.send(op, None, deadline, &mut false).await?;
        *self.shared.session.lock().expect("session lock") = Some(Session {
            id,
            next_seq: 0,
            in_flight: BTreeSet::new(),
        });
        Ok(())
    }

    /// Forget an expired session; the next write registers a new one.
    fn expire(&self, session: u128) {
        let mut s = self.shared.session.lock().expect("session lock");
        if s.as_ref().is_some_and(|s| s.id == session) {
            *s = None;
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
        origin: Option<Origin>,
        deadline: Instant,
        maybe_executed: &mut bool,
    ) -> Result<pb::response::Result, Error> {
        use pb::request::Op;
        let read = matches!(op, Op::Get(_) | Op::GetBy(_) | Op::Scan(_));
        let retry_after_send = read || origin.is_some() || matches!(op, Op::RegisterSession(_));
        let mut hint: Option<String> = None;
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
            let c = match self.conn(hint.take()).await {
                Ok(c) => c,
                Err(e) => {
                    if Instant::now() + RETRY_PAUSE >= deadline {
                        return Err(if *maybe_executed { gave_up(true) } else { e });
                    }
                    tokio::time::sleep(RETRY_PAUSE).await;
                    continue;
                }
            };
            match c.call(op.clone(), origin, left).await {
                Ok(r) => return Ok(r),
                Err(CallError {
                    err: Error::NotLeader { leader },
                    ..
                }) => {
                    self.forget(&c);
                    hint = leader.filter(|l| *l != c.addr);
                    if hint.is_none() {
                        // An election or a leadership hand-off is in
                        // progress: give it a moment instead of spinning.
                        tokio::time::sleep(RETRY_PAUSE).await;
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
                    err: Error::Overloaded,
                    ..
                }) if *maybe_executed => tokio::time::sleep(RETRY_PAUSE).await,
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

    pub async fn create_keyspace(&self, name: &str, indexes: &[IndexDef]) -> Result<(), Error> {
        self.call(pb::request::Op::CreateKeyspace(pb::CreateKeyspaceRequest {
            name: name.into(),
            indexes: wire::index_defs_to_pb(indexes),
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
        match self.call(op).await? {
            pb::response::Result::Scan(s) => Ok(ScanPage {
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
