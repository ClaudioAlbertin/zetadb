//! Forwarding client requests to the leader of their range (R-WIRE-2), so
//! a client that does not follow leaders itself is served by any node.
//!
//! One multiplexed connection per peer, opened when first needed, carries
//! the forwarded requests; each keeps its deadline and its origin, and is
//! sent with `FLAG_NO_FORWARD`, so the leader answers it or redirects, but
//! never forwards it again.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use zeta_core::Error;
use zeta_proto::{
    self as wire, FLAG_NO_FORWARD, HEADER_LEN, Header, MAX_FRAME_BODY, MSG_REQUEST, MSG_RESPONSE,
    pb,
};

type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<pb::Response>>>>>;

/// Longest wait for a connection to a peer.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// Frames waiting to be written on one forwarding connection. Senders wait
/// when it is full; each request is also bounded by its connection's
/// in-flight limit on the way in.
const QUEUE: usize = 4096;

#[derive(Clone)]
struct Conn {
    frames: mpsc::Sender<BytesMut>,
    pending: Pending,
    next_id: Arc<AtomicU64>,
}

impl Conn {
    fn is_closed(&self) -> bool {
        // Invariant: no code panics while holding this lock.
        self.pending.lock().expect("pending lock").is_none() || self.frames.is_closed()
    }

    fn is_same(&self, other: &Conn) -> bool {
        Arc::ptr_eq(&self.pending, &other.pending)
    }

    async fn open(addr: &str) -> Result<Conn, Error> {
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| Error::Unavailable(format!("connecting to {addr} timed out")))?
            .map_err(|e| Error::Unavailable(e.to_string()))?;
        let _ = stream.set_nodelay(true);
        let (rd, mut wr) = stream.into_split();
        let pending: Pending = Arc::new(Mutex::new(Some(HashMap::new())));
        let (frames, mut rx) = mpsc::channel::<BytesMut>(QUEUE);
        tokio::spawn(async move {
            let mut buf = BytesMut::with_capacity(64 << 10);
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
                // Invariant: no code panics while holding this lock.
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
            frames,
            pending,
            next_id: Arc::new(AtomicU64::new(1)),
        })
    }
}

/// The node's forwarding connections, one per peer address.
#[derive(Default)]
pub struct Forwarder {
    conns: Mutex<HashMap<String, Conn>>,
}

impl Forwarder {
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
        let c = Conn::open(addr).await?;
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

    fn drop_conn(&self, addr: &str, c: &Conn) {
        let mut conns = self.conns.lock().expect("forward lock");
        if conns.get(addr).is_some_and(|x| x.is_same(c)) {
            conns.remove(addr);
        }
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
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        let c = match tokio::time::timeout(left, self.conn(addr)).await {
            Ok(Ok(c)) => c,
            Ok(Err(_)) | Err(_) => return Err(not_sent()),
        };
        req.timeout_ms = left.as_millis().clamp(1, u32::MAX as u128) as u32;
        let id = c.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        match c.pending.lock().expect("pending lock").as_mut() {
            Some(m) => m.insert(id, tx),
            None => return Err(not_sent()),
        };
        let mut frame = BytesMut::new();
        wire::encode_frame_with(&mut frame, id, MSG_REQUEST, FLAG_NO_FORWARD, &req);
        if c.frames.send(frame).await.is_err() {
            self.drop_conn(addr, &c);
            return Err(not_sent());
        }
        let unknown = || {
            Error::Unavailable(
                "lost the leader after forwarding; the request may or may not have been executed"
                    .into(),
            )
        };
        // A little slack past the deadline for the answer's trip back.
        match tokio::time::timeout(left + Duration::from_millis(250), rx).await {
            Ok(Ok(resp)) => Ok(resp),
            Ok(Err(_)) => {
                self.drop_conn(addr, &c);
                Err(unknown())
            }
            Err(_) => {
                if let Some(m) = c.pending.lock().expect("pending lock").as_mut() {
                    m.remove(&id);
                }
                Err(unknown())
            }
        }
    }
}
