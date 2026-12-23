//! One connection: requests go out as they come and answers are matched to
//! them by id.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::BytesMut;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use zeta_core::{Error, Origin};
use zeta_proto::{self as wire, MAX_MESSAGE_BYTES, pb};

use super::route::unavailable;

/// Read the next frame on a connection, which must hold a response; `None`
/// once the connection ends or breaks the protocol (R-WIRE-1).
async fn read_response(rd: &mut (impl tokio::io::AsyncRead + Unpin)) -> Option<pb::Response> {
    let mut prefix = wire::FramePrefix::default();
    let len = loop {
        if let Some(n) = prefix.push(rd.read_u8().await.ok()?).ok()? {
            break n;
        }
    };
    if len > MAX_MESSAGE_BYTES as u64 {
        return None;
    }
    // Grow the buffer as bytes arrive, rather than trusting the length for
    // the allocation.
    let mut body = Vec::with_capacity((len as usize).min(1 << 20));
    let n = rd.take(len).read_to_end(&mut body).await.ok()?;
    if n as u64 != len {
        return None;
    }
    match pb::Frame::decode(bytes::Bytes::from(body)).ok()?.body? {
        pb::frame::Body::Response(r) => Some(r),
        pb::frame::Body::Request(_) => None,
    }
}

/// Longest wait for a connection, so a node that drops packets costs a
/// retry elsewhere rather than the whole deadline.
pub(super) const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<pb::Response>>>>>;

/// One multiplexed connection to one server.
#[derive(Clone)]
pub(super) struct Conn {
    pub(super) addr: String,
    frames: mpsc::Sender<BytesMut>,
    pending: Pending,
    next_id: Arc<AtomicU64>,
    /// The largest request the node takes, once asked. It is a setting, so
    /// it changes only with a restart, which ends the connection.
    max_request: Arc<tokio::sync::OnceCell<usize>>,
}

pub(super) struct CallError {
    /// Whether the request may have reached the server.
    pub(super) sent: bool,
    /// Whether the server itself answered with the error, so the
    /// connection is healthy.
    pub(super) answered: bool,
    pub(super) err: Error,
}

impl Conn {
    pub(super) async fn open(addr: &str) -> Result<Conn, Error> {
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
                wire::clear_buffer(&mut buf);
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
            max_request: Arc::default(),
        })
    }

    pub(super) fn is_same(&self, other: &Conn) -> bool {
        Arc::ptr_eq(&self.pending, &other.pending)
    }

    pub(super) fn is_closed(&self) -> bool {
        self.pending.lock().expect("pending lock").is_none() || self.frames.is_closed()
    }

    /// Whether the node takes a request of `size` bytes. It would close the
    /// connection on a larger one (R-WIRE-1), failing whatever else waits
    /// there. Every node takes [`wire::DEFAULT_REQUEST_BYTES`]; for more,
    /// it is asked once.
    pub(super) async fn takes(&self, size: usize, timeout: Duration) -> Result<bool, CallError> {
        if size <= wire::DEFAULT_REQUEST_BYTES {
            return Ok(true);
        }
        let ask = || async {
            let op = pb::request::Op::Topology(pb::TopologyRequest { keyspaces: vec![] });
            match self.call(op, None, None, timeout).await? {
                (pb::response::Result::Topology(t), _) => Ok(t.max_request_bytes as usize),
                _ => Err(CallError {
                    sent: false,
                    answered: true,
                    err: unavailable("unexpected response to a topology request"),
                }),
            }
        };
        Ok(size <= *self.max_request.get_or_try_init(ask).await?)
    }

    /// The response, and the timestamp it was served at.
    pub(super) async fn call(
        &self,
        op: pb::request::Op,
        origin: Option<Origin>,
        read: Option<pb::ReadMode>,
        timeout: Duration,
    ) -> Result<(pb::response::Result, u64), CallError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let not_sent = |e| CallError {
            sent: false,
            answered: false,
            err: unavailable(e),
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
        match self.pending.lock().expect("pending lock").as_mut() {
            Some(m) => m.insert(id, tx),
            None => return Err(not_sent("connection closed")),
        };
        // A node that stopped reading fills the queue.
        match tokio::time::timeout_at(deadline, self.frames.send(frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return Err(not_sent("connection closed")),
            Err(_) => {
                if let Some(m) = self.pending.lock().expect("pending lock").as_mut() {
                    m.remove(&id);
                }
                return Err(not_sent("the connection is stalled"));
            }
        }
        let sent = |err| CallError {
            sent: true,
            answered: false,
            err,
        };
        // Allow a little slack beyond the server-side deadline for the trip back.
        match tokio::time::timeout_at(deadline + Duration::from_millis(250), rx).await {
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
