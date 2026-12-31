//! Connections: frames, the links to the other nodes, and a connection's
//! task on the serving side.

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, mpsc as smpsc};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use prost::Message as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::sync::mpsc::{self, error::TrySendError};
use zeta_core::Error;
use zeta_core::hlc::Hlc;
use zeta_core::limits::MAX_VALUE_BYTES;
use zeta_proto::ipb::node_frame::Body;
use zeta_proto::{self as wire, MAX_MESSAGE_BYTES, ipb, pb};
use zeta_replica::raft::prelude::Message as RaftMessage;

use crate::ctx::Ctx;
use crate::join::{MAX_PROBE_FRAME, send_probe_reply};
use crate::leads::Announced;
use crate::logs::{Limiter, LinkLog};
use crate::metrics::{Dropped, Gauges, Link, Refused};
use crate::queue::{Input, Turn, Working};
use crate::request::execute;
use crate::trace::{Finished, Trace};
use crate::usage;
use crate::{direct, metrics, trace};
use zeta_replica::order::{MAX_GROUPS, Message, message_from_pb, message_to_pb};

/// The longest deadline taken from another node: a day, so that no number is too
/// large to count with.
const MAX_LEFT_MS: u64 = 86_400_000;

/// A message to another node, for one group.
pub(crate) enum PeerMsg {
    Raft(u32, RaftMessage),
    Peer(u32, ipb::PeerMessage),
    Leads(ipb::Leads),
    /// How far behind this node's storage is.
    Debt(ipb::NodeDebt),
    /// For an ordered group, or else for requests of that node.
    Order(Option<u32>, Vec<Message>),
    /// A part of a transaction for an ordered group, which drops it if it
    /// comes to it only after the deadline.
    Part(u32, Message, std::time::Instant),
}

impl PeerMsg {
    /// Whether it is a part of a snapshot.
    fn is_chunk(&self) -> bool {
        use ipb::peer_message::Kind::Chunk;
        matches!(self, PeerMsg::Peer(_, m) if matches!(m.kind, Some(Chunk(_))))
    }
}

pub(crate) fn node_frame(body: Body) -> ipb::NodeFrame {
    ipb::NodeFrame { body: Some(body) }
}

/// A frame's body as a node reads it; `None` if it does not decode or is
/// empty.
pub(crate) fn decode_node_frame(body: Bytes) -> Option<Body> {
    <ipb::NodeFrame as prost::Message>::decode(body).ok()?.body
}

/// Read the next frame on a connection (R-WIRE-1): its encoded `Frame`.
/// `limit` gives the largest accepted for the frame's first byte, the tag
/// of the field its `oneof` holds, so each kind of frame has its own limit
/// before its body is read. `None` once the connection ends, or if it
/// breaks the protocol.
pub(crate) async fn read_frame(
    rd: &mut (impl tokio::io::AsyncRead + Unpin),
    limit: impl Fn(u8) -> usize,
) -> Option<Bytes> {
    let mut prefix = wire::FramePrefix::default();
    let len = loop {
        if let Some(n) = prefix.push(rd.read_u8().await.ok()?).ok()? {
            break n;
        }
    };
    if len == 0 {
        // An empty frame holds nothing, which the caller refuses.
        return Some(Bytes::new());
    }
    let tag = rd.read_u8().await.ok()?;
    if len > limit(tag) as u64 {
        return None;
    }
    // Grow the buffer as bytes arrive, rather than trusting the length
    // for the allocation.
    let mut body = Vec::with_capacity((len as usize).min(1 << 20));
    body.push(tag);
    match rd.take(len - 1).read_to_end(&mut body).await {
        Ok(n) if n as u64 == len - 1 => Some(Bytes::from(body)),
        _ => None,
    }
}

/// The largest frame a node accepts by its first byte (the `NodeFrame`
/// field tag): a client's requests up to `max_request`, which its settings
/// give, hellos and probes up to `MAX_PROBE_FRAME`. After a hello, replica
/// messages of any size a message can have, and requests of any size a
/// node may take from a client: the other node's settings may differ while
/// they are being changed, and it must still get through. Anything else is
/// not accepted at all.
fn node_frame_limit(tag: u8, hello_ok: bool, max_request: usize) -> usize {
    match tag {
        0x1A if hello_ok => MAX_MESSAGE_BYTES,
        // With room for what passing a request on adds to it.
        0x0A if hello_ok => wire::max_request_bytes(MAX_VALUE_BYTES) + (1 << 10),
        0x0A => max_request,
        0x22 | 0x2A | 0x32 => MAX_PROBE_FRAME,
        _ => 0,
    }
}

/// How long dialing a peer may take. Each attempt resolves the peer's
/// name again: a peer that moved (a pod rescheduled under the same name)
/// is found once DNS has its new address, instead of after the kernel
/// gives up on the old one, about two minutes later.
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// How long data sent to a peer may stay unacknowledged before the
/// connection is dropped and dialed again (Linux). Without it, a peer that
/// vanished without closing the connection (power loss, a partition, a
/// pod whose address went away) keeps taking writes until the socket
/// buffer fills, and is noticed only many minutes later.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) const PEER_USER_TIMEOUT: Duration = Duration::from_secs(5);

/// Dial `addr`, giving up after [`PEER_CONNECT_TIMEOUT`].
pub(crate) async fn dial_peer(addr: &str) -> std::io::Result<TcpStream> {
    let s = tokio::time::timeout(PEER_CONNECT_TIMEOUT, TcpStream::connect(addr))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timed out"))??;
    let _ = s.set_nodelay(true);
    #[cfg(target_os = "linux")]
    {
        let _ = socket2::SockRef::from(&s).set_tcp_user_timeout(Some(PEER_USER_TIMEOUT));
    }
    Ok(s)
}

/// Dial `addr` and send `hello` at once, not with the first message. A peer
/// that is still starting closes the link when it gets one: at once, and not
/// when the link has stood for a while and its loss counts as an outage (#93).
async fn open_link(addr: &str, hello: &[u8]) -> std::io::Result<TcpStream> {
    let mut s = dial_peer(addr).await?;
    s.write_all(hello).await?;
    Ok(s)
}

/// The sending end of the link to another node.
#[derive(Clone)]
pub(crate) struct Peer {
    tx: mpsc::Sender<PeerMsg>,
    /// Chunks of snapshots, which nothing else that is queued waits for. The replicas
    /// see to it that few are on their way.
    chunks: mpsc::Sender<PeerMsg>,
    gauges: Arc<Gauges>,
    /// Whether it is connected.
    pub(crate) up: Arc<AtomicBool>,
}

impl Peer {
    /// Queue a message, or drop it if too many wait: Raft sends again what
    /// it still needs.
    pub(crate) fn send(&self, m: PeerMsg) {
        let to = if m.is_chunk() { &self.chunks } else { &self.tx };
        if to.try_send(m).is_err() {
            self.gauges.dropped(Dropped::SendQueue);
        }
    }
}

/// The write buffer an outgoing peer connection keeps: enough for what a
/// busy one gathers for a write, and for an append.
const PEER_BUFFER: usize = 16 << 20;

/// An outgoing connection to one peer, `node`, reconnecting as needed. Each
/// connection starts with a hello, which tells it from a client's.
pub(crate) fn spawn_peer(
    node: u64,
    addr: String,
    hlc: Arc<Hlc>,
    gauges: Arc<Gauges>,
    announced: Arc<Announced>,
) -> Peer {
    let (tx, mut rx) = mpsc::channel::<PeerMsg>(4096);
    let (chunks, mut chunks_rx) = mpsc::channel::<PeerMsg>(4096);
    let up = Arc::new(AtomicBool::new(false));
    let peer = Peer {
        tx,
        chunks,
        gauges: gauges.clone(),
        up: up.clone(),
    };
    tokio::spawn(async move {
        let mut log = LinkLog::new(node, &addr);
        let mut backoff = Duration::from_millis(20);
        let mut buf = BytesMut::with_capacity(256 << 10);
        let mut hello = BytesMut::new();
        wire::encode_frame(&mut hello, &node_frame(Body::Hello(ipb::PeerHello {})));
        loop {
            let mut stream = match open_link(&addr, &hello).await {
                // The backoff resets only once a message is written: a peer
                // that accepts and closes at once (one refusing this node's
                // hello, say) must not be redialed in a tight loop.
                Ok(s) => s,
                Err(e) => {
                    log.failed(&e);
                    // Drop what queued up while unreachable: it is stale.
                    while rx.try_recv().or_else(|_| chunks_rx.try_recv()).is_ok() {
                        gauges.dropped(Dropped::Unreachable);
                    }
                    // The node has another address by now.
                    if rx.is_closed() {
                        return;
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                    continue;
                }
            };
            gauges.traffic.sent(Link::Nodes, hello.len());
            let (mut rd, mut wr) = stream.split();
            let mut scratch = [0u8; 64];
            up.store(true, Relaxed);
            // The peer may just have started, and know no leader.
            announced.changed.notify_one();
            let settled = tokio::time::sleep(LinkLog::SETTLED);
            tokio::pin!(settled);
            loop {
                tokio::select! {
                    m = next_to_send(&mut rx, &mut chunks_rx) => {
                        let Some(m) = m else { return };
                        let chunk = m.is_chunk();
                        encode_peer(&mut buf, m, hlc.peek());
                        while buf.len() < (1 << 20) {
                            match rx.try_recv() {
                                Ok(m) => encode_peer(&mut buf, m, hlc.peek()),
                                Err(_) => break,
                            }
                        }
                        // One at a time, for heartbeats not to wait behind many, but one
                        // each time, however busy the link is.
                        if !chunk && let Ok(m) = chunks_rx.try_recv() {
                            encode_peer(&mut buf, m, hlc.peek());
                        }
                        if wr.write_all(&buf).await.is_err() {
                            wire::clear_buffer(&mut buf, PEER_BUFFER);
                            up.store(false, Relaxed);
                            log.lost();
                            break;
                        }
                        gauges.traffic.sent(Link::Nodes, buf.len());
                        wire::clear_buffer(&mut buf, PEER_BUFFER);
                        backoff = Duration::from_millis(20);
                    }
                    _ = &mut settled, if log.unsettled() => log.settled(),
                    // The peer never writes on this connection, so a read
                    // returns only once it closed it or it broke. A peer
                    // that restarted elsewhere (a pod with a new address)
                    // would otherwise get the next message on the old
                    // connection, where it is lost until the connection
                    // times out (E-0112): redial at once instead.
                    r = rd.read(&mut scratch) => {
                        if matches!(r, Ok(0) | Err(_)) {
                            wire::clear_buffer(&mut buf, PEER_BUFFER);
                            up.store(false, Relaxed);
                            log.lost();
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_secs(1));
                            break;
                        }
                    }
                }
            }
        }
    });
    peer
}

/// A chunk of a snapshot only if nothing else waits. `None` once nothing more comes.
async fn next_to_send(
    rx: &mut mpsc::Receiver<PeerMsg>,
    chunks: &mut mpsc::Receiver<PeerMsg>,
) -> Option<PeerMsg> {
    tokio::select! {
        biased;
        m = rx.recv() => m,
        m = chunks.recv() => m,
    }
}

/// Log a peer's timestamp refused for being `ahead` ms ahead of this
/// node's clock, at most once a second: a bad clock sends many.
fn clock_jump(ahead: u64) {
    static LOG: Limiter = Limiter::every(1);
    if let Some(skipped) = LOG.allow() {
        tracing::warn!(
            ahead_ms = ahead,
            skipped,
            "dropped a peer message: its clock is ahead of ours"
        );
    }
}

/// A frame between nodes, stamped with the sender's HLC (R-TXN-7).
fn encode_peer(buf: &mut BytesMut, m: PeerMsg, hlc: u64) {
    use ipb::replica_message::Kind;
    let (group, kind) = match m {
        PeerMsg::Raft(r, m) => (r, Kind::Raft(Bytes::from(m.encode_to_vec()))),
        PeerMsg::Peer(r, m) => (r, Kind::Peer(m)),
        PeerMsg::Leads(l) => (0, Kind::Leads(l)),
        PeerMsg::Debt(d) => (0, Kind::Debt(d)),
        PeerMsg::Order(to, all) => {
            let order = ipb::OrderMessages {
                messages: all.iter().map(message_to_pb).collect(),
                to_client: to.is_none(),
                left_ms: None,
            };
            (to.unwrap_or(0), Kind::Order(order))
        }
        PeerMsg::Part(to, part, deadline) => {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            let order = ipb::OrderMessages {
                messages: vec![message_to_pb(&part)],
                to_client: false,
                left_ms: Some(left.as_millis() as u64),
            };
            (to, Kind::Order(order))
        }
    };
    let m = ipb::ReplicaMessage {
        group,
        hlc,
        kind: Some(kind),
    };
    wire::encode_frame(buf, &node_frame(Body::Replica(m)));
}

pub(crate) fn error_response(e: &Error) -> pb::Response {
    pb::Response {
        result: Some(pb::response::Result::Error(wire::error_to_pb(e))),
        ..Default::default()
    }
}

static ACCEPT_FAILED: Limiter = Limiter::every(1);

/// Accept connections and serve each on a task of its own. They belong to
/// this task: stopping it (a stop or a kill) closes them, as the end of the
/// process would. Otherwise a stopped node's connections would keep
/// answering for it.
pub(crate) async fn accept_connections(listener: TcpListener, ctx: Arc<Ctx>) {
    let mut conns = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            r = listener.accept() => match r {
                Ok((stream, from)) => {
                    conns.spawn(handle_conn(stream, from, ctx.clone()));
                }
                Err(e) => {
                    if let Some(skipped) = ACCEPT_FAILED.allow() {
                        tracing::warn!(error = %e, skipped, "accepting a connection failed");
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
        }
    }
}

/// How long an accepted connection may be silent before the kernel asks
/// whether the other end is still there, and how often it asks again. One
/// that vanished without closing would otherwise count against the
/// connection limit until this node restarts.
const KEEPALIVE: Duration = Duration::from_secs(60);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

/// The most bytes that reads of one connection may have waiting to be sent.
/// What would come on top is dropped and refused, so that a client that asks for
/// much and takes nothing cannot fill the memory.
const MAX_UNSENT: usize = 128 << 20;

/// How often a node says that it is still there on a connection that it reads no
/// further. A client gives it up after a second of silence (R-HA-3).
const STILL_HERE: Duration = Duration::from_millis(250);

/// The size of the answer to a read; 0 for any other, which is small.
fn read_bytes(resp: &pb::Response) -> usize {
    use pb::response::Result as R;
    match &resp.result {
        Some(R::Get(_) | R::GetMany(_) | R::Scan(_) | R::Changes(_)) => resp.encoded_len(),
        _ => 0,
    }
}

/// An answer on its way to the socket.
struct Reply {
    id: u64,
    resp: pb::Response,
    /// What of it counts towards [`MAX_UNSENT`].
    bytes: usize,
}

async fn handle_conn(mut stream: TcpStream, from: SocketAddr, ctx: Arc<Ctx>) {
    let _ = stream.set_nodelay(true);
    let _ = socket2::SockRef::from(&stream).set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(KEEPALIVE)
            .with_interval(KEEPALIVE_INTERVAL),
    );
    let max_request = ctx.cfg.max_request_bytes();
    let limit = |t| node_frame_limit(t, false, max_request);
    let Some(first) = read_frame(&mut stream, limit).await else {
        return;
    };
    let Some(first) = decode_node_frame(first.clone()).map(|b| (b, first)) else {
        return;
    };
    // A probe comes alone on a connection of its own (E-0114).
    if let Body::Probe(ask) = &first.0 {
        let removed = ctx.is_gone(ask).await;
        let _ = send_probe_reply(&mut stream, ctx.probe_reply(ask, removed)).await;
        return;
    }
    // A connection that opens with a request is a client's. Peers are never
    // refused: the cluster needs them.
    let _client = match &first.0 {
        Body::Request(req) => match ctx.client_conns.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                let mut buf = BytesMut::new();
                let e = ctx.gauges.refuse(Refused::Connections, None);
                let op = metrics::op_index(req.op.as_ref());
                ctx.metrics
                    .record(op, Duration::ZERO, Some(wire::error_to_pb(&e).code));
                wire::response_frame(&mut buf, req.id, error_response(&e));
                let _ = stream.write_all(&buf).await;
                return;
            }
        },
        _ => None,
    };
    let link = match _client {
        Some(_) => Link::Clients,
        None => Link::Nodes,
    };
    let mut first = Some(first);
    let (rd, mut wr) = stream.into_split();
    let mut rd = BufReader::with_capacity(256 << 10, rd);
    let (resp_tx, mut resp_rx) = mpsc::channel::<Reply>(ctx.cfg.max_inflight_per_conn);
    let unsent = Arc::new(AtomicUsize::new(0));
    let sent = unsent.clone();
    let gauges = ctx.gauges.clone();
    let here = Arc::new(Notify::new());
    let still_here = here.clone();
    let writer = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(64 << 10);
        loop {
            let r = tokio::select! {
                biased;
                r = resp_rx.recv() => match r {
                    Some(r) => r,
                    None => break,
                },
                // The answer to no request.
                _ = still_here.notified() => Reply {
                    id: 0,
                    resp: pb::Response::default(),
                    bytes: 0,
                },
            };
            // A log entry answers many requests at once: let the others that
            // it woke add theirs, so that one write takes them all.
            tokio::task::yield_now().await;
            let mut bytes = r.bytes;
            wire::response_frame(&mut buf, r.id, r.resp);
            // Coalesce whatever else is ready into the same write.
            while buf.len() < (256 << 10) {
                match resp_rx.try_recv() {
                    Ok(r) => {
                        bytes += r.bytes;
                        wire::response_frame(&mut buf, r.id, r.resp);
                    }
                    Err(_) => break,
                }
            }
            if wr.write_all(&buf).await.is_err() {
                return;
            }
            gauges.traffic.sent(link, buf.len());
            wire::clear_buffer(&mut buf, 1 << 20);
            sent.fetch_sub(bytes, Relaxed);
        }
    });
    // Whether this is a peer's connection: it said hello.
    let mut hello_ok = false;
    loop {
        let (frame, raw) = match first.take() {
            Some(f) => f,
            None => {
                let limit = |t| node_frame_limit(t, hello_ok, max_request);
                let Some(raw) = read_frame(&mut rd, limit).await else {
                    break;
                };
                // A frame that does not decode breaks the protocol.
                let Some(frame) = decode_node_frame(raw.clone()) else {
                    break;
                };
                (frame, raw)
            }
        };
        ctx.gauges.traffic.received(link, raw.len());
        let req = match frame {
            Body::Request(req) => req,
            Body::Hello(_) => {
                hello_ok = true;
                continue;
            }
            Body::Replica(m) => {
                let group = m.group;
                if !hello_ok || group >= MAX_GROUPS {
                    break;
                }
                // One whose clock is too far ahead is dropped, as a lost
                // message (R-TXN-7).
                if let Err(ahead) = ctx.hlc.receive(m.hlc) {
                    ctx.gauges.dropped(Dropped::ClockAhead);
                    clock_jump(ahead);
                    continue;
                }
                use ipb::replica_message::Kind;
                let input = match m.kind {
                    Some(Kind::Raft(b)) => RaftMessage::decode(&b[..])
                        .map(|m| Input::Raft(group, m))
                        .ok(),
                    Some(Kind::Peer(p)) => Some(Input::Peer(group, p)),
                    Some(Kind::Leads(l)) => {
                        ctx.announced.hear(l);
                        continue;
                    }
                    Some(Kind::Order(o)) => {
                        let all = o.messages.into_iter().map(message_from_pb);
                        let Ok(all) = all.collect::<Result<Vec<_>, _>>() else {
                            break;
                        };
                        if o.to_client {
                            ctx.order.tell(all);
                            continue;
                        }
                        match o.left_ms {
                            None => Some(Input::Order(group, all)),
                            Some(ms) => {
                                let left = Duration::from_millis(ms.min(MAX_LEFT_MS));
                                let turn = Turn::new(std::time::Instant::now() + left);
                                // It has just one.
                                all.into_iter().next().map(|m| Input::Part(group, m, turn))
                            }
                        }
                    }
                    Some(Kind::Debt(d)) => {
                        ctx.debts.hear(&d, std::time::Instant::now());
                        continue;
                    }
                    None => None,
                };
                match input {
                    Some(i) => match ctx.input.try_send(i) {
                        // A full queue drops the message; Raft retransmits.
                        Ok(()) => {}
                        Err(smpsc::TrySendError::Full(_)) => {
                            ctx.gauges.dropped(Dropped::ReceiveQueue);
                        }
                        // This node stopped: close, so the peer reconnects
                        // to whatever replaces it.
                        Err(smpsc::TrySendError::Disconnected(_)) => break,
                    },
                    None => break,
                }
                continue;
            }
            // Anything else here breaks the protocol: drop the connection.
            _ => break,
        };
        // From here on, and not once there is a place: the sender counts that
        // time too (R-API-3).
        let began = Instant::now();
        // A place for its answer. So the connection has no more requests in
        // hand, answers it has yet to send included.
        let slot = match resp_tx.clone().try_reserve_owned() {
            Ok(slot) => slot,
            Err(TrySendError::Closed(_)) => break,
            Err(TrySendError::Full(tx)) => {
                ctx.gauges.conn_waits.fetch_add(1, Relaxed);
                // Meanwhile, nobody hears the sender ask whether this node
                // is still there (R-HA-3).
                let mut slot = pin!(tx.reserve_owned());
                let slot = loop {
                    match tokio::time::timeout(STILL_HERE, &mut slot).await {
                        Ok(slot) => break slot,
                        Err(_) => here.notify_one(),
                    }
                };
                let Ok(slot) = slot else { break };
                slot
            }
        };
        // Past the node's limit, refuse at once rather than queue behind
        // the requests already in hand (R-LAT-2). The connection's own
        // limit only stops it reading; across many connections, requests
        // would otherwise wait without bound, as latency.
        let Some(working) = Working::take(&ctx) else {
            let op = metrics::op_index(req.op.as_ref());
            let e = wire::error_to_pb(&ctx.gauges.refuse(Refused::Requests, None));
            ctx.metrics.record(op, Duration::ZERO, Some(e.code));
            let resp = pb::Response {
                id: 0,
                result: Some(pb::response::Result::Error(e)),
                ..Default::default()
            };
            slot.send(Reply {
                id: req.id,
                resp,
                bytes: 0,
            });
            continue;
        };
        // The node that passed one on counts it.
        let from_region = match link {
            Link::Clients => usage::FromRegion::of(&req),
            Link::Nodes => None,
        };
        let asked = Asked {
            from_region,
            op: metrics::op_index(req.op.as_ref()),
            trace: Trace::of(&req, ctx.exporter.is_some(), matches!(link, Link::Nodes)),
            id: req.id,
            began,
            raw,
            from,
            link,
            slot,
            unsent: unsent.clone(),
            working,
        };
        if let Some((asked, req)) = direct::start(asked, req) {
            asked.run(req);
        }
    }
    drop(resp_tx);
    let _ = writer.await;
}

/// A request in hand: where it came from, and where its answer goes.
pub(crate) struct Asked {
    pub(crate) began: Instant,
    pub(crate) trace: Trace,
    pub(crate) working: Working,
    id: u64,
    op: usize,
    /// If it says from which region it came, what to count for that.
    from_region: Option<usage::FromRegion>,
    /// The frame it came in.
    raw: Bytes,
    from: SocketAddr,
    link: Link,
    slot: mpsc::OwnedPermit<Reply>,
    /// The bytes that its connection has waiting ([`MAX_UNSENT`]).
    unsent: Arc<AtomicUsize>,
}

impl Asked {
    pub(crate) fn ctx(&self) -> &Arc<Ctx> {
        self.working.ctx()
    }

    /// Run it in a task of its own.
    fn run(self, req: pb::Request) {
        // In a box, as the runtime moves a task's future several times, and
        // this one has room for every kind of request.
        tokio::spawn(Box::pin(async move {
            let ctx = self.ctx().clone();
            let run = pin!(execute(&ctx, req, self.raw.clone(), self.began));
            let (r, done) = trace::follow_from(self.began, &ctx.metrics, self.trace, run).await;
            self.finish(r, &done);
        }));
    }

    /// The same from the beginning, for one that did nothing yet.
    pub(crate) fn again(mut self) {
        self.working.let_go();
        match self.decode() {
            Some(req) => self.run(req),
            None => {
                let done = Finished::of(self.trace, self.began, Instant::now(), []);
                self.finish(Err(undecodable()), &done);
            }
        }
    }

    /// Run it from the beginning, in the task at hand.
    pub(crate) async fn execute(&mut self) -> Result<pb::Response, Error> {
        self.working.let_go();
        let req = self.decode().ok_or_else(undecodable)?;
        execute(self.ctx(), req, self.raw.clone(), self.began).await
    }

    fn decode(&self) -> Option<pb::Request> {
        match decode_node_frame(self.raw.clone()) {
            Some(Body::Request(req)) => Some(req),
            _ => None,
        }
    }

    /// Answer it, and account for it.
    pub(crate) fn finish(self, r: Result<pb::Response, Error>, done: &Finished) {
        let ctx = self.working.ctx();
        let mut resp = r.unwrap_or_else(|e| error_response(&e));
        let mut bytes = read_bytes(&resp);
        if bytes > 0 && self.unsent.fetch_add(bytes, Relaxed) > MAX_UNSENT {
            self.unsent.fetch_sub(bytes, Relaxed);
            bytes = 0;
            resp = error_response(&ctx.gauges.refuse(Refused::Unsent, None));
        }
        let code = match &resp.result {
            Some(pb::response::Result::Error(e)) => Some(e.code),
            _ => None,
        };
        ctx.metrics.record(self.op, done.busy(), code);
        if let Some(from) = self.from_region {
            ctx.usage.count_from(from, &resp);
        }
        if let Link::Nodes = self.link {
            resp.timing = Some(done.timing(ctx.cfg.id));
        }
        self.slot.send(Reply {
            id: self.id,
            resp,
            bytes,
        });
        trace::log_if_slow(ctx, self.from, self.op, &self.raw, code, done);
        // Another node that sent it here exports it.
        if let (Link::Clients, Some(e)) = (self.link, &ctx.exporter) {
            e.offer(ctx, self.from, self.op, &self.raw, code, done);
        }
    }
}

fn undecodable() -> Error {
    Error::InvalidArgument("undecodable request".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_client::raw::Client;
    use zeta_core::tuple;

    /// A node with 4 MiB of records in keyspace `k`, and a connection to it.
    async fn node_with_large_records(cfg: crate::Config) -> (crate::Server, Client, TcpStream) {
        let server = crate::Server::start(crate::Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            tick: Duration::from_millis(10),
            groups: 1,
            ..cfg
        })
        .await
        .unwrap();
        let c = Client::connect(server.addr).await.unwrap();
        c.create_keyspace("k", &[]).await.unwrap();
        for i in 0..4u64 {
            c.put("k", tuple![i], vec![7; 1 << 20]).await.unwrap();
        }
        let conn = TcpStream::connect(server.addr).await.unwrap();
        (server, c, conn)
    }

    fn temp_dir(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("zeta-{name}-{}", std::process::id()))
    }

    /// Requests for all of those records, one for each id.
    fn scans(ids: std::ops::Range<u64>) -> BytesMut {
        let all = std::ops::Bound::Unbounded;
        let mut buf = BytesMut::new();
        for id in ids {
            let scan = pb::ScanRequest {
                keyspace: "k".into(),
                start: Some(wire::bound_to_pb(&all)),
                end: Some(wire::bound_to_pb(&all)),
                limit: 1000,
                ..Default::default()
            };
            let req = pb::Request {
                timeout_ms: 60_000,
                op: Some(pb::request::Op::Scan(scan)),
                ..Default::default()
            };
            wire::request_frame(&mut buf, id, true, req);
        }
        buf
    }

    async fn answer(conn: &mut TcpStream) -> (u64, pb::response::Result) {
        loop {
            let frame = read_frame(conn, |_| 8 << 20).await.unwrap();
            let r = match pb::Frame::decode(frame).unwrap().body {
                Some(pb::frame::Body::Response(r)) => r,
                other => panic!("not a response: {other:?}"),
            };
            match r.result {
                // It only says that it is there.
                None => assert_eq!(r.id, 0),
                Some(result) => return (r.id, result),
            }
        }
    }

    /// A client asks for many large pages at once and reads none. The node keeps
    /// only so many for it and refuses the others, and serves it again once it
    /// has taken those.
    // spec: R-LAT-2, R-LAT-3
    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_that_takes_no_answers_is_refused_more() {
        const ASKED: u64 = 200;
        let data = temp_dir("unsent");
        let cfg = crate::Config {
            data: data.clone(),
            ..crate::Config::default()
        };
        let (server, _c, mut conn) = node_with_large_records(cfg).await;
        let ctx = server.ctx.clone();
        conn.write_all(&scans(0..ASKED)).await.unwrap();
        // All run although it takes nothing.
        let refused = || {
            let mut all = ctx.gauges.refusals();
            all.find(|(why, _)| *why == "unsent").unwrap().1
        };
        let mut before = 0;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let now = refused();
            if now > 0 && now == before && ctx.requests.load(Relaxed) == 0 {
                break;
            }
            before = now;
        }
        assert_eq!(ctx.requests.load(Relaxed), 0);

        let mut ids = Vec::new();
        let mut pages = 0;
        for i in 0..=ASKED {
            if i == ASKED {
                conn.write_all(&scans(ASKED..ASKED + 1)).await.unwrap();
            }
            let (id, result) = answer(&mut conn).await;
            ids.push(id);
            match result {
                pb::response::Result::Scan(_) => pages += 1,
                pb::response::Result::Error(e) => {
                    assert!(i < ASKED && e.code() == pb::ErrorCode::Overloaded, "{e:?}");
                }
                r => panic!("{r:?}"),
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, (0..=ASKED).collect::<Vec<_>>());
        // Some more than fit went into the sockets' buffers.
        let fit = MAX_UNSENT / (4 << 20);
        assert!((fit..fit + 32).contains(&pages), "{pages} pages");
        assert_eq!(refused(), ASKED + 1 - pages as u64);
        server.stop().await;
        let _ = std::fs::remove_dir_all(data);
    }

    /// A write that waits for the connection's other requests is not run once
    /// its deadline has passed: that time counts.
    // spec: R-API-3
    #[tokio::test(flavor = "multi_thread")]
    async fn a_request_that_waits_for_its_connection_can_be_too_late() {
        const SCANS: u64 = 12;
        let data = temp_dir("late");
        let cfg = crate::Config {
            data: data.clone(),
            max_inflight_per_conn: 1,
            ..crate::Config::default()
        };
        let (server, c, mut conn) = node_with_large_records(cfg).await;
        // Two writes after each scan. The sockets do not have room for all the
        // answers: while one of a scan's is sent, that of the first write takes
        // the only place, and the second write waits.
        let mut buf = BytesMut::new();
        for i in 0..3 * SCANS {
            if i % 3 == 0 {
                buf.extend_from_slice(&scans(i..i + 1));
                continue;
            }
            let put = zeta_core::WriteOp::Put {
                keyspace: "k".into(),
                pk: tuple![100 + i],
                value: vec![1],
                keys: None,
                cond: None,
                ttl_ms: None,
            };
            let put = pb::Request {
                timeout_ms: 500,
                op: Some(wire::write_op_to_pb(&put)),
                ..Default::default()
            };
            wire::request_frame(&mut buf, 100 + i, true, put);
        }
        conn.write_all(&buf).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let mut late = 0;
        for _ in 0..3 * SCANS {
            let (id, result) = answer(&mut conn).await;
            let ran = match result {
                pb::response::Result::Scan(_) => continue,
                pb::response::Result::Write(_) => true,
                pb::response::Result::Error(e) => {
                    assert_eq!(e.code(), pb::ErrorCode::DeadlineExceeded);
                    late += 1;
                    false
                }
                r => panic!("{r:?}"),
            };
            assert_eq!(c.get("k", &tuple![id]).await.unwrap().is_some(), ran);
        }
        assert_eq!(late, 1);
        server.stop().await;
        let _ = std::fs::remove_dir_all(data);
    }

    /// A peer that closes its end, as a restarting one does, is redialed
    /// at once, before anything is sent to it (E-0112).
    // spec: R-HA-4
    #[tokio::test]
    async fn a_peer_that_closed_its_end_is_redialed_without_traffic() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tx = super::spawn_peer(
            2,
            l.local_addr().unwrap().to_string(),
            Arc::new(zeta_core::hlc::Hlc::logical()),
            Arc::new(Gauges::new(1)),
            Arc::new(Announced::new()),
        );
        let (first, _) = l.accept().await.unwrap();
        // It says so while it is connected (R-OBS-1).
        for _ in 0..200 {
            if tx.up.load(Relaxed) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(tx.up.load(Relaxed));
        drop(first);
        let again = tokio::time::timeout(Duration::from_secs(2), l.accept()).await;
        assert!(again.is_ok(), "the closed connection was not redialed");
    }

    /// A link says hello at once, before there is a message for the peer: one
    /// that is still starting then closes it before it counts as standing (#93).
    // spec: R-WIRE-1
    #[tokio::test]
    async fn a_link_says_hello_without_traffic() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _tx = super::spawn_peer(
            2,
            l.local_addr().unwrap().to_string(),
            Arc::new(zeta_core::hlc::Hlc::logical()),
            Arc::new(Gauges::new(1)),
            Arc::new(Announced::new()),
        );
        let (mut s, _) = l.accept().await.unwrap();
        let first = read_frame(&mut s, |_| MAX_PROBE_FRAME);
        let first = tokio::time::timeout(Duration::from_secs(2), first).await;
        let first = first.expect("silent").and_then(decode_node_frame);
        assert!(matches!(first, Some(Body::Hello(_))));
    }

    /// A peer that accepts and closes every connection at once is redialed
    /// with a growing pause, not in a tight loop.
    // spec: R-LAT-3
    #[tokio::test]
    async fn a_peer_that_keeps_closing_is_redialed_with_backoff() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _tx = super::spawn_peer(
            2,
            l.local_addr().unwrap().to_string(),
            Arc::new(zeta_core::hlc::Hlc::logical()),
            Arc::new(Gauges::new(1)),
            Arc::new(Announced::new()),
        );
        let mut accepted = 0;
        let end = tokio::time::Instant::now() + Duration::from_millis(1000);
        while let Ok(Ok((c, _))) = tokio::time::timeout_at(end, l.accept()).await {
            drop(c);
            accepted += 1;
        }
        // 20, 40, 80, 160, 320 ms pauses: about 6 dials in a second.
        assert!((2..=10).contains(&accepted), "{accepted} dials in a second");
    }

    /// Dialing an address that never answers gives up within the connect
    /// timeout, so the next attempt resolves the peer's name again
    /// (E-0111). 192.0.2.1 is reserved for documentation (RFC 5737) and
    /// routed nowhere; a host may also refuse it at once.
    // spec: R-HA-3
    #[tokio::test]
    async fn dialing_a_vanished_peer_gives_up_quickly() {
        let start = std::time::Instant::now();
        assert!(super::dial_peer("192.0.2.1:7400").await.is_err());
        assert!(start.elapsed() < super::PEER_CONNECT_TIMEOUT * 2);
    }
}
