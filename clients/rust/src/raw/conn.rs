//! One connection: requests go out as they come and answers are matched to
//! them by id.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use zeta_core::Error;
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

/// How long a connection with requests on it may bring no answer to anything
/// before a call that its caller ends early counts against it.
const MAX_SILENCE: Duration = Duration::from_secs(1);

type Pending = Arc<Mutex<Option<Waiting>>>;

/// The calls that wait for an answer on a connection.
#[derive(Default)]
struct Waiting {
    calls: HashMap<u64, oneshot::Sender<pb::Response>>,
    /// When the first request was sent since the last answer.
    silent_since: Option<Instant>,
}

/// A call that waits. Once it stops, by its answer, its deadline or because
/// its caller dropped it, its entry goes, and the connection is given up on
/// if it has been silent for too long.
struct Entry<'a> {
    conn: &'a Conn,
    id: u64,
}

impl Drop for Entry<'_> {
    fn drop(&mut self) {
        // Not a panic within one: a poisoned lock leaves the entry.
        let Ok(mut pending) = self.conn.pending.lock() else {
            return;
        };
        if let Some(w) = pending.as_mut()
            && w.calls.remove(&self.id).is_some()
            && w.silent_since.is_some_and(|t| t.elapsed() >= MAX_SILENCE)
        {
            self.conn.silent.store(true, Ordering::Relaxed);
        }
    }
}

/// One multiplexed connection to one server.
#[derive(Clone)]
pub(super) struct Conn {
    pub(super) addr: String,
    frames: mpsc::Sender<BytesMut>,
    pending: Pending,
    next_id: Arc<AtomicU64>,
    /// The largest request the node takes; 0 until asked. It is a setting,
    /// so it changes only with a restart, which ends the connection.
    max_request: Arc<AtomicU64>,
    /// It has brought no answer for so long that it is probably broken. Calls
    /// that wait on it still may; new ones go elsewhere.
    silent: Arc<AtomicBool>,
}

pub(super) struct CallError {
    /// Whether the request may have reached the server.
    pub(super) sent: bool,
    /// Whether the server itself answered with the error, so the
    /// connection is healthy.
    pub(super) answered: bool,
    /// The group that the request is for, if it was sent to another one.
    pub(super) group: Option<u32>,
    pub(super) err: Error,
}

impl Conn {
    pub(super) async fn open(addr: &str) -> Result<Conn, Error> {
        let stream = TcpStream::connect(addr).await.map_err(unavailable)?;
        stream.set_nodelay(true).map_err(unavailable)?;
        let (rd, mut wr) = stream.into_split();
        let pending: Pending = Arc::new(Mutex::new(Some(Waiting::default())));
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
                wire::clear_buffer(&mut buf, 1 << 20);
            }
        });
        let p = pending.clone();
        let silent = Arc::new(AtomicBool::new(false));
        let spoke = silent.clone();
        tokio::spawn(async move {
            let mut rd = BufReader::with_capacity(64 << 10, rd);
            loop {
                let Some(resp) = read_response(&mut rd).await else {
                    break;
                };
                let tx = p.lock().expect("pending lock").as_mut().and_then(|w| {
                    w.silent_since = None;
                    spoke.store(false, Ordering::Relaxed); // It was only slow.
                    w.calls.remove(&resp.id)
                });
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
            silent,
        })
    }

    pub(super) fn is_same(&self, other: &Conn) -> bool {
        Arc::ptr_eq(&self.pending, &other.pending)
    }

    pub(super) fn is_closed(&self) -> bool {
        self.pending.lock().expect("pending lock").is_none() || self.frames.is_closed()
    }

    pub(super) fn is_silent(&self) -> bool {
        self.silent.load(Ordering::Relaxed)
    }

    /// Check that the node takes a request of `size` bytes. It would close
    /// the connection on a larger one (R-WIRE-1), failing whatever else
    /// waits there. Every node takes [`wire::DEFAULT_REQUEST_BYTES`]; for
    /// more, it is asked. Its settings may differ from the other nodes', so
    /// only the leader of the request's group refuses for good: another
    /// node redirects to it, as it would have with a smaller request.
    pub(super) async fn takes(
        &self,
        size: usize,
        group: u32,
        timeout: Duration,
    ) -> Result<(), CallError> {
        let size = size as u64;
        if size <= wire::DEFAULT_REQUEST_BYTES as u64
            || size <= self.max_request.load(Ordering::Relaxed)
        {
            return Ok(());
        }
        let op = pb::request::Op::Topology(pb::TopologyRequest { keyspaces: vec![] });
        let refused = |err| CallError {
            sent: false,
            answered: true,
            group: None,
            err,
        };
        // Asking is not sending the request itself.
        let answer = self.call(op, None, None, Bytes::new(), timeout).await;
        let t = match answer.map_err(|e| CallError { sent: false, ..e })? {
            (pb::response::Result::Topology(t), _) => t,
            _ => {
                let e = unavailable("unexpected response to a topology request");
                return Err(refused(e));
            }
        };
        self.max_request
            .store(t.max_request_bytes, Ordering::Relaxed);
        if size <= t.max_request_bytes {
            return Ok(());
        }
        let group = group as usize;
        Err(refused(if t.leads.get(group) == Some(&true) {
            Error::LimitExceeded("request size")
        } else {
            let leader = t.leaders.get(group).filter(|l| !l.is_empty());
            Error::NotLeader {
                leader: leader.cloned(),
            }
        }))
    }

    /// The response, and the timestamp it was served at.
    pub(super) async fn call(
        &self,
        op: pb::request::Op,
        origin: Option<pb::Origin>,
        read: Option<pb::ReadMode>,
        trace: Bytes,
        timeout: Duration,
    ) -> Result<(pb::response::Result, u64), CallError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let not_sent = |e| CallError {
            sent: false,
            answered: false,
            group: None,
            err: unavailable(e),
        };
        let req = pb::Request {
            timeout_ms: timeout.as_millis().clamp(1, u32::MAX as u128) as u32,
            origin,
            read,
            trace,
            op: Some(op),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        // This client follows leaders itself: redirect it, never forward.
        wire::request_frame(&mut frame, id, true, req);
        match self.pending.lock().expect("pending lock").as_mut() {
            Some(w) => {
                w.silent_since.get_or_insert_with(Instant::now);
                w.calls.insert(id, tx);
            }
            None => return Err(not_sent("connection closed")),
        }
        let _entry = Entry { conn: self, id };
        // A node that stopped reading fills the queue.
        match tokio::time::timeout_at(deadline, self.frames.send(frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return Err(not_sent("connection closed")),
            Err(_) => return Err(not_sent("the connection is stalled")),
        }
        let sent = |err| CallError {
            sent: true,
            answered: false,
            group: None,
            err,
        };
        // Allow a little slack beyond the server-side deadline for the trip back.
        match tokio::time::timeout_at(deadline + Duration::from_millis(250), rx).await {
            Ok(Ok(resp)) => match resp.result {
                Some(pb::response::Result::Error(e)) => Err(CallError {
                    sent: true,
                    answered: true,
                    group: e.group,
                    err: wire::error_from_pb(e),
                }),
                Some(r) => Ok((r, resp.ts)),
                None => Err(sent(unavailable("empty response"))),
            },
            Ok(Err(_)) => Err(sent(unavailable("connection closed"))),
            // We stopped waiting, but the server may still execute it: the
            // outcome is unknown, never "not executed" (R-API-5).
            Err(_) => Err(sent(unavailable("no response within the deadline"))),
        }
    }
}
