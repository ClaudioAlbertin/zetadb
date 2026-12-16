//! Rust client for Zeta's native protocol (SPEC R-WIRE-1).
//!
//! One [`Client`] is one multiplexed TCP connection. It is cheap to clone,
//! and any number of tasks can issue requests concurrently; responses are
//! matched to requests by id and may complete out of order.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::BytesMut;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use zeta_core::{Error, IndexDef, Record, ScanPage, ScanRequest, Tuple, WriteOp, WriteOutcome};
use zeta_proto::{self as wire, HEADER_LEN, Header, MAX_FRAME_BODY, MSG_REQUEST, MSG_RESPONSE, pb};

pub use zeta_core::{Component, Condition, IndexKey, ScanItem, tuple};

type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<pb::Response>>>>>;

#[derive(Clone)]
pub struct Client {
    frames: mpsc::Sender<BytesMut>,
    pending: Pending,
    next_id: Arc<AtomicU64>,
    timeout: Duration,
}

fn unavailable(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(e.to_string())
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> Result<Client, Error> {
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
        Ok(Client {
            frames,
            pending,
            next_id: Arc::new(AtomicU64::new(1)),
            timeout: Duration::from_secs(5),
        })
    }

    /// A handle with a different request deadline (R-API-3).
    pub fn with_timeout(&self, timeout: Duration) -> Client {
        Client {
            timeout,
            ..self.clone()
        }
    }

    async fn call(&self, op: pb::request::Op) -> Result<pb::response::Result, Error> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        match self.pending.lock().expect("pending lock").as_mut() {
            Some(m) => m.insert(id, tx),
            None => return Err(unavailable("connection closed")),
        };
        let req = pb::Request {
            timeout_ms: self.timeout.as_millis().min(u32::MAX as u128) as u32,
            op: Some(op),
        };
        let mut frame = BytesMut::new();
        wire::encode_frame(&mut frame, id, MSG_REQUEST, &req);
        if self.frames.send(frame).await.is_err() {
            return Err(unavailable("connection closed"));
        }
        // Allow a little slack beyond the server-side deadline for the trip back.
        match tokio::time::timeout(self.timeout + Duration::from_millis(250), rx).await {
            Ok(Ok(resp)) => match resp.result {
                Some(pb::response::Result::Error(e)) => Err(wire::error_from_pb(e)),
                Some(r) => Ok(r),
                None => Err(unavailable("empty response")),
            },
            Ok(Err(_)) => Err(unavailable("connection closed")),
            Err(_) => {
                if let Some(m) = self.pending.lock().expect("pending lock").as_mut() {
                    m.remove(&id);
                }
                Err(Error::DeadlineExceeded)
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
