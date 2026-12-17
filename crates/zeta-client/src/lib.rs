//! Rust client for Zeta's native protocol (SPEC R-WIRE-1).
//!
//! A [`Client`] holds one multiplexed TCP connection to the cluster's
//! leader. It is cheap to clone, and any number of tasks can issue requests
//! concurrently; responses are matched to requests by id and may complete
//! out of order.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use zeta_core::{
    Error, IndexDef, Record, ScanPage, ScanRequest, Tuple, Txn, TxnOutcome, WriteOp, WriteOutcome,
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
/// deadline (R-HA-3): reads are retried freely, and writes only when the
/// server certainly did not execute them (`NotLeader`, or the request was
/// never sent). A write whose connection died after it was sent fails with
/// `Unavailable`: it may or may not have been applied.
#[derive(Clone)]
pub struct Client {
    shared: Arc<Shared>,
    timeout: Duration,
}

struct Shared {
    seeds: Vec<String>,
    next_seed: AtomicUsize,
    current: Mutex<Option<Conn>>,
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
        timeout: Duration,
    ) -> Result<pb::response::Result, CallError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let not_sent = |e| CallError {
            sent: false,
            err: unavailable(e),
        };
        match self.pending.lock().expect("pending lock").as_mut() {
            Some(m) => m.insert(id, tx),
            None => return Err(not_sent("connection closed")),
        };
        let req = pb::Request {
            timeout_ms: timeout.as_millis().clamp(1, u32::MAX as u128) as u32,
            origin: None,
            op: Some(op),
        };
        let mut frame = BytesMut::new();
        wire::encode_frame(&mut frame, id, MSG_REQUEST, &req);
        if self.frames.send(frame).await.is_err() {
            return Err(not_sent("connection closed"));
        }
        let sent = |err| CallError { sent: true, err };
        // Allow a little slack beyond the server-side deadline for the trip back.
        match tokio::time::timeout(timeout + Duration::from_millis(250), rx).await {
            Ok(Ok(resp)) => match resp.result {
                Some(pb::response::Result::Error(e)) => Err(sent(wire::error_from_pb(e))),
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
        let idempotent = matches!(op, Op::Get(_) | Op::GetBy(_) | Op::Scan(_));
        let deadline = Instant::now() + self.timeout;
        let mut hint: Option<String> = None;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Error::DeadlineExceeded);
            }
            let c = match self.conn(hint.take()).await {
                Ok(c) => c,
                Err(e) => {
                    if Instant::now() + RETRY_PAUSE >= deadline {
                        return Err(e);
                    }
                    tokio::time::sleep(RETRY_PAUSE).await;
                    continue;
                }
            };
            match c.call(op.clone(), left).await {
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
                    err: Error::Unavailable(m),
                }) => {
                    self.forget(&c);
                    if sent && !idempotent {
                        return Err(Error::Unavailable(format!(
                            "{m}; the write may or may not have been applied"
                        )));
                    }
                    tokio::time::sleep(RETRY_PAUSE).await;
                }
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
            pb::response::Result::Write(w) => Ok(wire::write_outcome_from_pb(w)),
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
            pb::response::Result::Txn(t) => Ok(wire::txn_outcome_from_pb(t)),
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
            WriteOutcome::Deleted { .. } => Err(unavailable("unexpected response type")),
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
