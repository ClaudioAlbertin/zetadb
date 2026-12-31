//! One connection: requests go out as they come and answers are matched to
//! them by id.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use prost::Message;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::AbortHandle;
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

/// How long a connection with requests on it may bring nothing before it counts as
/// broken: a machine that vanishes does not close it. After half of that, the
/// node is asked something that it answers at once, as a request may well take
/// longer.
const MAX_SILENCE: Duration = Duration::from_secs(1);

/// What this machine sends may wait in its buffers behind up to about so many
/// bytes, and get away as slowly as this many in a second.
const BUFFERED: usize = 4 << 20;
const SLOWEST: usize = 1 << 20;

/// The most that is written at once, so that a slow write shows that it goes on.
const CHUNK: usize = 64 << 10;

type Pending = Arc<Mutex<Option<Waiting>>>;

/// The calls that wait for an answer on a connection, and its signs of life.
#[derive(Default)]
struct Waiting {
    calls: HashMap<u64, oneshot::Sender<pb::Response>>,
    /// Since when the node owes an answer without having sent anything.
    silent_since: Option<Instant>,
    /// When the node was asked for a sign of life, and, once that is on its way, by
    /// when there has to be one.
    asked: Option<Instant>,
    answer_by: Option<Instant>,
    /// When some of a write that goes on was last taken.
    wrote: Option<Instant>,
    /// How many bytes were sent since the node was last heard.
    unheard: usize,
}

impl Waiting {
    /// Something came from the node.
    fn heard(&mut self) {
        self.silent_since = (!self.calls.is_empty()).then(Instant::now);
        (self.asked, self.answer_by, self.unheard) = (None, None, 0);
    }

    /// The request for a sign of life was sent, behind all else.
    fn asked_out(&mut self) {
        let ahead = self.unheard.min(BUFFERED) as u32;
        let slow = Duration::from_secs(1) * ahead / SLOWEST as u32;
        self.answer_by = self.asked.map(|_| Instant::now() + MAX_SILENCE / 2 + slow);
    }

    /// When the connection is to be looked at next: when to ask the node, or
    /// when to give it up. None while it owes nothing.
    fn next(&self) -> Option<Instant> {
        let since = self.silent_since?;
        let Some(asked) = self.asked else {
            return Some(since + MAX_SILENCE / 2);
        };
        // Behind a write that takes long, that has to go on.
        let wrote = self.wrote.unwrap_or(asked).max(asked);
        let end = self.answer_by.unwrap_or(wrote + MAX_SILENCE);
        Some(end.max(since + MAX_SILENCE))
    }
}

/// A call that waits. Once it stops, by its answer, its deadline or because
/// its caller dropped it, its entry goes.
struct Entry<'a> {
    conn: &'a Conn,
    id: u64,
}

impl Drop for Entry<'_> {
    fn drop(&mut self) {
        // Not a panic within one: a poisoned lock leaves the entry.
        if let Ok(mut pending) = self.conn.pending.lock()
            && let Some(w) = pending.as_mut()
        {
            w.calls.remove(&self.id);
        }
    }
}

/// What a connection reads from, which notes that something came: an answer
/// may be long, and take its time.
struct Heard<R> {
    rd: R,
    pending: Pending,
}

impl<R: AsyncRead + Unpin> AsyncRead for Heard<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.rd).poll_read(cx, buf);
        if buf.filled().len() > before
            && let Some(w) = self.pending.lock().expect("pending lock").as_mut()
        {
            w.heard();
        }
        read
    }
}

/// Watch over a connection: ask the node for a sign of life if it owes an
/// answer and is silent, and give it up if there is none. Its calls then end as on
/// one that was closed.
async fn watch(
    pending: Pending,
    owes: Arc<Notify>,
    frames: mpsc::WeakSender<Frame>,
    tasks: [AbortHandle; 2],
) {
    let mut due = None;
    loop {
        let now = Instant::now();
        // This process did not run, so it may have an answer it has yet to see.
        let late = due.is_some_and(|t| now > t + MAX_SILENCE / 4);
        let next = {
            let mut p = pending.lock().expect("pending lock");
            let Some(w) = p.as_mut() else { return };
            match w.next() {
                Some(at) if at > now => Some(at),
                Some(_) if w.asked.is_none() => {
                    let Some(frames) = frames.upgrade() else {
                        // Nobody uses it any more.
                        tasks.iter().for_each(AbortHandle::abort);
                        return;
                    };
                    let op = pb::request::Op::Topology(pb::TopologyRequest { keyspaces: vec![] });
                    let req = pb::Request {
                        timeout_ms: MAX_SILENCE.as_millis() as u32,
                        op: Some(op),
                        ..Default::default()
                    };
                    let mut bytes = BytesMut::new();
                    // No call has this id, so nobody gets the answer.
                    wire::request_frame(&mut bytes, 0, true, req);
                    // If so many wait to be sent, what is written now tells.
                    let _ = frames.try_send(Frame { bytes, asks: true });
                    w.asked = Some(now);
                    continue;
                }
                Some(_) if late => Some(now + MAX_SILENCE / 4),
                Some(_) => {
                    p.take();
                    tasks.iter().for_each(AbortHandle::abort);
                    return;
                }
                None => None,
            }
        };
        due = next;
        match next {
            Some(at) => tokio::time::sleep_until(at.into()).await,
            None => owes.notified().await,
        }
    }
}

/// A request on its way to the writer. `asks` is one for a sign of life.
struct Frame {
    bytes: BytesMut,
    asks: bool,
}

/// One multiplexed connection to one server.
#[derive(Clone)]
pub(super) struct Conn {
    pub(super) addr: String,
    frames: mpsc::Sender<Frame>,
    pending: Pending,
    next_id: Arc<AtomicU64>,
    /// The largest request the node takes; 0 until asked. It is a setting,
    /// so it changes only with a restart, which ends the connection.
    max_request: Arc<AtomicU64>,
    /// The node owes an answer from now on ([`watch`]).
    owes: Arc<Notify>,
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
        let (frames, mut frames_rx) = mpsc::channel::<Frame>(4096);
        let p = pending.clone();
        let writer = tokio::spawn(async move {
            let mut buf = BytesMut::with_capacity(64 << 10);
            while let Some(f) = frames_rx.recv().await {
                let mut asks = f.asks;
                buf.extend_from_slice(&f.bytes);
                while buf.len() < (256 << 10) {
                    match frames_rx.try_recv() {
                        Ok(f) => {
                            asks |= f.asks;
                            buf.extend_from_slice(&f.bytes);
                        }
                        Err(_) => break,
                    }
                }
                for chunk in buf.chunks(CHUNK) {
                    if wr.write_all(chunk).await.is_err() {
                        return;
                    }
                    if let Some(w) = p.lock().expect("pending lock").as_mut() {
                        w.unheard += chunk.len();
                        if buf.len() > CHUNK {
                            w.wrote = Some(Instant::now());
                        }
                    }
                }
                if asks && let Some(w) = p.lock().expect("pending lock").as_mut() {
                    w.asked_out();
                }
                wire::clear_buffer(&mut buf, 1 << 20);
            }
        });
        let p = pending.clone();
        let owes = Arc::new(Notify::new());
        let ended = owes.clone();
        let reader = tokio::spawn(async move {
            let pending = p.clone();
            let mut rd = BufReader::with_capacity(64 << 10, Heard { rd, pending });
            loop {
                let Some(resp) = read_response(&mut rd).await else {
                    break;
                };
                let tx = p.lock().expect("pending lock").as_mut().and_then(|w| {
                    let tx = w.calls.remove(&resp.id);
                    w.heard();
                    tx
                });
                if let Some(tx) = tx {
                    let _ = tx.send(resp);
                }
            }
            // Connection gone: fail everything still waiting.
            p.lock().expect("pending lock").take();
            ended.notify_one();
        });
        let tasks = [writer.abort_handle(), reader.abort_handle()];
        let watched = watch(pending.clone(), owes.clone(), frames.downgrade(), tasks);
        tokio::spawn(watched);
        Ok(Conn {
            addr: addr.to_string(),
            frames,
            pending,
            next_id: Arc::new(AtomicU64::new(1)),
            max_request: Arc::default(),
            owes,
        })
    }

    pub(super) fn is_same(&self, other: &Conn) -> bool {
        Arc::ptr_eq(&self.pending, &other.pending)
    }

    pub(super) fn is_closed(&self) -> bool {
        self.pending.lock().expect("pending lock").is_none() || self.frames.is_closed()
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
        let answer = self
            .call(op, None, None, Bytes::new(), String::new(), timeout)
            .await;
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
        region: String,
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
            region,
            op: Some(op),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        // This client follows leaders itself: redirect it, never forward.
        wire::request_frame(&mut frame, id, true, req);
        match self.pending.lock().expect("pending lock").as_mut() {
            Some(w) => {
                w.calls.insert(id, tx);
                if w.silent_since.is_none() {
                    w.silent_since = Some(Instant::now());
                    self.owes.notify_one();
                }
            }
            None => return Err(not_sent("connection closed")),
        }
        let _entry = Entry { conn: self, id };
        // A node that stopped reading fills the queue.
        match tokio::time::timeout_at(
            deadline,
            self.frames.send(Frame {
                bytes: frame,
                asks: false,
            }),
        )
        .await
        {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A sign of life that has to wait behind a large write gets the time that takes
    /// over a slow link, and one behind a write that is stuck does not wait forever.
    // spec: R-HA-3
    #[test]
    fn a_large_write_gives_the_node_longer() {
        let start = Instant::now();
        let asked = |unheard| Waiting {
            silent_since: Some(start),
            asked: Some(start + MAX_SILENCE / 2),
            unheard,
            ..Waiting::default()
        };
        let end = |mut w: Waiting| {
            w.asked_out();
            (w.next().unwrap() - start).as_secs()
        };
        assert_eq!(end(asked(200)), 1);
        assert_eq!(end(asked(3 * SLOWEST + SLOWEST / 2)), 4);
        assert_eq!(end(asked(1 << 30)), 4, "what cannot be buffered counts");

        let mut w = asked(1 << 30);
        assert_eq!(w.next(), Some(start + MAX_SILENCE * 3 / 2));
        w.wrote = Some(start + MAX_SILENCE * 5);
        assert_eq!(w.next(), Some(start + MAX_SILENCE * 6));
        w.heard();
        assert_eq!((w.next(), w.unheard), (None, 0));
    }
}
