//! Where a request goes: the range that holds its keyspace, the node that
//! leads it, and trying again elsewhere.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use prost::Message;
use zeta_core::{Error, Origin};
use zeta_proto::{self as wire, pb};

use super::conn::{CONNECT_TIMEOUT, CallError, Conn};
use super::{Client, ReadMode};

impl Client {
    /// Ask the next seed how many ranges the cluster has, and who leads
    /// them.
    pub(super) async fn topology(&self) -> Result<(), Error> {
        let c = self.conn(0, None).await?;
        let op = pb::request::Op::Topology(pb::TopologyRequest { keyspaces: vec![] });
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

    /// The range a request goes to. A keyspace this client has not met
    /// yet is looked up first; one no node knows goes to the meta range,
    /// which answers for it (R-PART-6).
    pub(super) async fn range(&self, op: &pb::request::Op) -> Result<u32, Error> {
        if let Some(ks) = wire::request_keyspace(op)
            && self.placement(ks).is_none()
        {
            self.look_up(ks).await?;
        }
        wire::request_range(op, self.shared.ranges.load(Ordering::Relaxed), |k| {
            self.placement(k)
        })
    }

    fn placement(&self, keyspace: &str) -> Option<u32> {
        self.shared
            .placements
            .lock()
            .expect("client lock")
            .get(keyspace)
            .copied()
    }

    /// Ask a node which range holds `keyspace`. If the node does not
    /// know, the request goes to the meta range, which knows it if any node
    /// does. A node that cannot be asked is an error, so that the request
    /// is not answered `KEYSPACE_NOT_FOUND` for a keyspace that exists.
    async fn look_up(&self, keyspace: &str) -> Result<(), Error> {
        // Each node at most once, as a failed connection moves on to the
        // next seed.
        let mut last = None;
        let mut found = None;
        for _ in 0..=self.shared.seeds.len() {
            let c = match self.conn(zeta_core::layout::META_RANGE, None).await {
                Ok(c) => c,
                Err(e) => {
                    last = Some(e);
                    continue;
                }
            };
            let op = pb::request::Op::Topology(pb::TopologyRequest {
                keyspaces: vec![keyspace.to_string()],
            });
            match c.call(op, None, None, self.timeout).await {
                Ok((pb::response::Result::Topology(t), _)) => {
                    found = Some(t);
                    break;
                }
                Ok(_) => last = Some(unavailable("unexpected response to a topology request")),
                Err(e) => {
                    if !e.answered {
                        self.forget(&c);
                    }
                    last = Some(e.err);
                }
            }
        }
        let Some(t) = found else {
            return Err(last.unwrap_or_else(|| unavailable("no node to ask")));
        };
        let ranges = self.shared.ranges.load(Ordering::Relaxed);
        let mut p = self.shared.placements.lock().expect("client lock");
        for pl in t.placements {
            if let Some(r) = pl.range.filter(|r| *r < ranges) {
                if p.len() >= MAX_PLACEMENTS {
                    p.clear();
                }
                p.insert(pl.keyspace, r);
            }
        }
        Ok(())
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
    pub(super) fn set_leader(&self, range: u32, leader: Option<String>) {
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

    pub(super) async fn call(&self, op: pb::request::Op) -> Result<pb::response::Result, Error> {
        Ok(self.call_ts(op).await?.0)
    }

    /// The response, and the timestamp it was served at (R-CONS-4).
    pub(super) async fn call_ts(
        &self,
        op: pb::request::Op,
    ) -> Result<(pb::response::Result, u64), Error> {
        use pb::request::Op;
        let deadline = Instant::now() + self.timeout;
        let range = self.range(&op).await?;
        match op {
            Op::Put(_)
            | Op::AddKeys(_)
            | Op::RemoveKeys(_)
            | Op::Delete(_)
            | Op::Add(_)
            | Op::SetTtl(_)
            | Op::Txn(_) => self.call_in_session(op, range, deadline).await,
            Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) | Op::Scan(_) => {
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
                let spread = read.is_some();
                self.send_read(op, range, read, spread, deadline).await
            }
            // Any replica serves a change feed (R-CDC-6).
            Op::Changes(_) => self.send_read(op, range, None, true, deadline).await,
            // The idempotent admin requests (SPEC §3.1).
            _ => self.send(op, range, None, deadline, &mut false).await,
        }
    }

    /// Send one request, following redirects and retrying until the
    /// deadline. A read, a registration or a write with an `origin` is
    /// retried even after a send whose outcome is unknown, and
    /// `maybe_executed` notes that one was. Any other write is not: its
    /// unknown outcome is returned (R-API-5).
    pub(super) async fn send(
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
    /// strong, `spread`, goes to the next node in turn, spreading reads
    /// over the replicas; one that is not fresh enough redirects it to the
    /// leader (R-CONS-3, R-CONS-5).
    async fn send_read(
        &self,
        op: pb::request::Op,
        range: u32,
        read: Option<pb::ReadMode>,
        spread: bool,
        deadline: Instant,
    ) -> Result<(pb::response::Result, u64), Error> {
        // All pages of one scan go to one node, picked from what the scan
        // asks for, its first page included: the node that served the
        // first page holds the snapshot's history while the scan runs
        // (E-0152).
        let at = match &op {
            pb::request::Op::Scan(s) => {
                let mut fields = s.clone();
                fields.cursor = Default::default();
                fields.limit = 0;
                // FNV-1a: the same scan picks the same node.
                Some(
                    fields
                        .encode_to_vec()
                        .iter()
                        .fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
                            (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3)
                        }),
                )
            }
            _ => None,
        };
        let to = spread.then(|| {
            let i = match at {
                Some(h) => (h >> 32) as usize,
                None => self.shared.next_seed.fetch_add(1, Ordering::Relaxed),
            };
            // The nearest nodes, if known (R-CONS-3); else any seed.
            let near = self.shared.near.lock().expect("client lock");
            match near.len() {
                0 => self.shared.seeds[i % self.shared.seeds.len()].clone(),
                n => near[i % n].clone(),
            }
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
        let read = matches!(
            op,
            Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) | Op::Scan(_) | Op::Changes(_)
        );
        // A batch's writes each carry an origin, and a range delete's step
        // only deletes what is there: safe to send again (R-API-8).
        let retry_after_send = read
            || origin.is_some()
            || matches!(
                op,
                Op::RegisterSession(_) | Op::WriteMany(_) | Op::DeleteRange(_)
            );
        // With room for what a request holds besides its operation.
        let size = op.encoded_len() + 128;
        let mut hint: Option<String> = to;
        let gave_up = |maybe_executed: bool| {
            if maybe_executed && !read {
                unanswered()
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
            let called = match c.takes(size, left).await {
                Ok(true) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    c.call(op.clone(), origin, mode, left).await
                }
                Ok(false) if *maybe_executed && !read => {
                    return Err(refused_unanswered("request size"));
                }
                Ok(false) => return Err(Error::LimitExceeded("request size")),
                // Asking the node failed; `op` itself was not sent.
                Err(e) => Err(CallError { sent: false, ..e }),
            };
            match called {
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
                // As over a limit lower than the node had that may have run
                // an earlier attempt (R-DATA-8).
                Err(CallError {
                    err: Error::LimitExceeded(limit),
                    ..
                }) if *maybe_executed && !read => return Err(refused_unanswered(limit)),
                Err(CallError { err, .. }) => return Err(err),
            }
        }
    }
}

/// Keyspace placements a client remembers at most.
const MAX_PLACEMENTS: usize = 1 << 16;

/// Pause before retrying when no leader is known or a node is unreachable.
pub(super) const RETRY_PAUSE: Duration = Duration::from_millis(20);

/// The longest pause a server's retry hint makes the client take.
pub(super) const MAX_RETRY_WAIT: Duration = Duration::from_secs(1);

/// The error of a write that may have been applied, once its deadline is
/// past.
pub(super) fn unanswered() -> Error {
    unavailable("no answer within the deadline; the write may or may not have been applied")
}

/// The error of a write that may have been applied, and is over a limit of
/// the node now asked about it.
pub(super) fn refused_unanswered(limit: &str) -> Error {
    unavailable(format!(
        "a retry was over the {limit} limit; the write may or may not have been applied"
    ))
}

/// The error of a write that may have been applied, and can no longer be
/// asked about.
pub(super) fn expired_unanswered() -> Error {
    unavailable(
        "the session expired before an answer came; the write may or may not have been applied",
    )
}

pub(super) fn unavailable(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(e.to_string())
}
