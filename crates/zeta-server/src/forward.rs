//! Forwarding client requests to the leader of their range (R-WIRE-2), so
//! a client that does not follow leaders itself is served by any node.
//!
//! One multiplexed connection per peer, opened when first needed, carries
//! the forwarded requests; each keeps its deadline and its origin, and is
//! sent with `no_forward` set, so the leader answers it or redirects, but
//! never forwards it again.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use prost::Message;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use zeta_core::Error;
use zeta_proto::ipb::{self, node_frame::Body};
use zeta_proto::{self as wire, MAX_MESSAGE_BYTES, pb};

use crate::metrics::{Gauges, Link, Refused};
use crate::net::node_frame;
use crate::trace;

type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<pb::Response>>>>>;

/// Frames waiting to be written on one forwarding connection. A request
/// that finds it full is shed as `Overloaded` (R-LAT-2); each is also
/// bounded by its client connection's in-flight limit on the way in.
const QUEUE: usize = 4096;

#[derive(Clone)]
struct Conn {
    frames: mpsc::Sender<BytesMut>,
    pending: Pending,
    next_id: Arc<AtomicU64>,
    /// Answers received: a request that times out while this stands still
    /// found the peer silent (a half-open connection), not merely slow.
    answers: Arc<AtomicU64>,
    /// The tasks writing requests and reading answers, stopped when the
    /// connection is dropped.
    tasks: Arc<[tokio::task::AbortHandle; 2]>,
}

impl Conn {
    fn is_closed(&self) -> bool {
        // Invariant: no code panics while holding this lock.
        self.pending.lock().expect("pending lock").is_none() || self.frames.is_closed()
    }

    fn is_same(&self, other: &Conn) -> bool {
        Arc::ptr_eq(&self.pending, &other.pending)
    }

    async fn open(addr: &str, ranges: u32, gauges: Arc<Gauges>) -> Result<Conn, Error> {
        // A connect timeout, and on Linux a dead-peer timeout (E-0111).
        let stream = crate::net::dial_peer(addr)
            .await
            .map_err(|e| Error::Unavailable(format!("connecting to {addr}: {e}")))?;
        let (rd, mut wr) = stream.into_split();
        let pending: Pending = Arc::new(Mutex::new(Some(HashMap::new())));
        let (frames, mut rx) = mpsc::channel::<BytesMut>(QUEUE);
        let sent = gauges.clone();
        let writer = tokio::spawn(async move {
            let mut buf = BytesMut::with_capacity(64 << 10);
            // As a peer: a connection that opens with a request counts as
            // a client's, and may be refused (R-LAT-2).
            wire::encode_frame(
                &mut buf,
                &node_frame(Body::Hello(ipb::PeerHello { ranges })),
            );
            while let Some(f) = rx.recv().await {
                buf.extend_from_slice(&f);
                while buf.len() < (256 << 10) {
                    match rx.try_recv() {
                        Ok(f) => buf.extend_from_slice(&f),
                        Err(_) => break,
                    }
                }
                if wr.write_all(&buf).await.is_err() {
                    return;
                }
                sent.traffic.sent(Link::Nodes, buf.len());
                wire::clear_buffer(&mut buf, 1 << 20);
            }
        })
        .abort_handle();
        let p = pending.clone();
        let answers = Arc::new(AtomicU64::new(0));
        let counted = answers.clone();
        let reader = tokio::spawn(async move {
            let mut rd = BufReader::with_capacity(64 << 10, rd);
            loop {
                let Some(body) = crate::net::read_frame(&mut rd, |_| MAX_MESSAGE_BYTES).await
                else {
                    break;
                };
                gauges.traffic.received(Link::Nodes, body.len());
                let Ok(pb::Frame {
                    body: Some(pb::frame::Body::Response(resp)),
                }) = pb::Frame::decode(body)
                else {
                    break;
                };
                counted.fetch_add(1, Ordering::Relaxed);
                // Invariant: no code panics while holding this lock.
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
        })
        .abort_handle();
        Ok(Conn {
            frames,
            pending,
            next_id: Arc::new(AtomicU64::new(1)),
            answers,
            tasks: Arc::new([writer, reader]),
        })
    }
}

/// The node's forwarding connections, one per peer address.
pub struct Forwarder {
    /// This node's range count, which a hello names.
    ranges: u32,
    gauges: Arc<Gauges>,
    conns: Mutex<HashMap<String, Conn>>,
}

impl Forwarder {
    pub fn new(ranges: u32, gauges: Arc<Gauges>) -> Forwarder {
        Forwarder {
            ranges,
            gauges,
            conns: Mutex::default(),
        }
    }

    async fn conn(&self, addr: &str) -> Result<Conn, Error> {
        if let Some(c) = self
            .conns
            .lock()
            .expect("forward lock")
            .get(addr)
            .filter(|c| !c.is_closed())
        {
            return Ok(c.clone());
        }
        let c = Conn::open(addr, self.ranges, self.gauges.clone()).await?;
        let mut conns = self.conns.lock().expect("forward lock");
        // Another request may have connected meanwhile: keep one.
        Ok(match conns.get(addr) {
            Some(x) if !x.is_closed() => x.clone(),
            _ => {
                conns.insert(addr.to_string(), c.clone());
                c
            }
        })
    }

    /// Close `c` and forget it, so the next request reconnects. Requests
    /// still waiting on it end with an unknown outcome.
    fn drop_conn(&self, addr: &str, c: &Conn) {
        {
            let mut conns = self.conns.lock().expect("forward lock");
            if conns.get(addr).is_some_and(|x| x.is_same(c)) {
                conns.remove(addr);
            }
        }
        for t in c.tasks.iter() {
            t.abort();
        }
        c.pending.lock().expect("pending lock").take();
    }

    /// Send `req` to the node at `addr` and return its answer. The request
    /// keeps what is left of its deadline. Until it is sent, a failure
    /// means it was not executed, so the caller is redirected to the
    /// leader; after, its outcome is unknown.
    pub async fn forward(
        &self,
        addr: &str,
        mut req: pb::Request,
        deadline: Instant,
    ) -> Result<pb::Response, Error> {
        let not_sent = || Error::NotLeader {
            leader: Some(addr.to_string()),
        };
        let start = Instant::now();
        let left = deadline.saturating_duration_since(start);
        if left.is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        let c = match tokio::time::timeout(left, self.conn(addr)).await {
            Ok(Ok(c)) => c,
            Ok(Err(_)) | Err(_) => return Err(not_sent()),
        };
        // The leader gets what is left now, after the connect: it must not
        // execute the request after the client gave up on it (R-API-3).
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        req.timeout_ms = left.as_millis().clamp(1, u32::MAX as u128) as u32;
        // So that the logs of both nodes name it alike (R-OBS-5).
        req.trace = trace::id_to_wire(trace::id());
        let id = c.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        match c.pending.lock().expect("pending lock").as_mut() {
            Some(m) => m.insert(id, tx),
            None => return Err(not_sent()),
        };
        let mut frame = BytesMut::new();
        wire::request_frame(&mut frame, id, true, req);
        let answers = c.answers.load(Ordering::Relaxed);
        // Never wait for room: time queued here would count against the
        // deadline the leader was just given.
        if let Err(e) = c.frames.try_send(frame) {
            if let Some(m) = c.pending.lock().expect("pending lock").as_mut() {
                m.remove(&id);
            }
            return Err(match e {
                mpsc::error::TrySendError::Full(_) => self.gauges.refuse(Refused::Forwarding, None),
                mpsc::error::TrySendError::Closed(_) => {
                    self.drop_conn(addr, &c);
                    not_sent()
                }
            });
        }
        self.gauges.forwarded.fetch_add(1, Ordering::Relaxed);
        let unknown = || {
            Error::Unavailable(
                "lost the leader after forwarding; the request may or may not have been executed"
                    .into(),
            )
        };
        // A little slack past the deadline for the answer's trip back.
        match tokio::time::timeout(left + Duration::from_millis(250), rx).await {
            Ok(Ok(mut resp)) => {
                // Between nodes only: not for the client.
                let timing = resp.timing.take();
                trace::answered_by(addr, start.elapsed(), timing.as_ref());
                Ok(resp)
            }
            Ok(Err(_)) => {
                trace::answered_by(addr, start.elapsed(), None);
                self.drop_conn(addr, &c);
                Err(unknown())
            }
            Err(_) => {
                trace::answered_by(addr, start.elapsed(), None);
                if let Some(m) = c.pending.lock().expect("pending lock").as_mut() {
                    m.remove(&id);
                }
                if c.answers.load(Ordering::Relaxed) == answers {
                    // Nothing came back at all: reconnect for the next one.
                    self.drop_conn(addr, &c);
                }
                Err(unknown())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn get() -> pb::Request {
        pb::Request {
            timeout_ms: 60_000,
            op: Some(pb::request::Op::Get(pb::GetRequest {
                keyspace: "k".into(),
                pk: None,
            })),
            ..Default::default()
        }
    }

    /// A peer that accepts but never answers (a half-open connection):
    /// the request's outcome is unknown, and the connection is dropped so
    /// the next request reconnects.
    // spec: R-WIRE-2, R-API-5
    #[tokio::test]
    async fn a_silent_peer_is_dropped() {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let held = tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
            drop(s);
        });
        let f = Forwarder::new(1, Arc::new(Gauges::new(1)));
        let deadline = Instant::now() + Duration::from_millis(100);
        let r = f.forward(&addr, get(), deadline).await;
        assert!(matches!(r, Err(Error::Unavailable(_))), "{r:?}");
        assert!(f.conns.lock().unwrap().is_empty());
        held.abort();
    }

    /// The leader is given what is left of the deadline, never more.
    // spec: R-WIRE-2, R-API-3
    #[tokio::test]
    async fn the_leader_gets_what_is_left_of_the_deadline() {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let (rd, mut wr) = s.into_split();
            let mut rd = BufReader::new(rd);
            // Its hello, which tells it from a client, then the request.
            let mut next = async || {
                crate::net::read_frame(&mut rd, |_| MAX_MESSAGE_BYTES)
                    .await
                    .unwrap()
            };
            let hello = crate::net::decode_node_frame(next().await);
            assert!(matches!(hello, Some(Body::Hello(h)) if h.ranges == 1));
            let body = next().await;
            let Some(pb::frame::Body::Request(req)) = pb::Frame::decode(body).unwrap().body else {
                panic!("not a request");
            };
            assert!(req.no_forward);
            // Answer with the timeout received, as an error message.
            let resp = pb::Response {
                result: Some(pb::response::Result::Error(pb::Error {
                    message: req.timeout_ms.to_string(),
                    ..Default::default()
                })),
                ..Default::default()
            };
            let mut out = BytesMut::new();
            wire::response_frame(&mut out, req.id, resp);
            wr.write_all(&out).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        let f = Forwarder::new(1, Arc::new(Gauges::new(1)));
        let deadline = Instant::now() + Duration::from_millis(500);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let r = f.forward(&addr, get(), deadline).await.unwrap();
        let Some(pb::response::Result::Error(e)) = r.result else {
            panic!("{r:?}");
        };
        let ms: u64 = e.message.parse().unwrap();
        assert!(ms <= 300 && ms > 0, "{ms} ms");
    }
}
