//! Sessions (R-API-6): numbering writes so that a retry is never executed
//! twice.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use zeta_core::limits::SESSION_WINDOW;
use zeta_core::{Error, WriteOutcome};
use zeta_proto::{self as wire, pb};

use super::route::{expired_unanswered, refused_unanswered, unanswered, unexpected};
use super::{BATCH_BYTES, Client, Shared};

/// The most writes of a batch in one request: as many as a server takes, which
/// is what one session may have in flight.
const BATCH_OPS: usize = SESSION_WINDOW as usize;

/// The first pause before writes that were refused go again, and the
/// longest: it doubles.
const FIRST_PAUSE: Duration = Duration::from_millis(5);
const MAX_PAUSE: Duration = Duration::from_millis(200);

impl Client {
    /// Send a write in the client session (R-API-6): retried until it is
    /// answered or the deadline passes, and executed at most once.
    pub(super) async fn call_in_session(
        &self,
        op: pb::request::Op,
        mut group: u32,
        deadline: Instant,
    ) -> Result<(pb::response::Result, u64), Error> {
        let mut pause = FIRST_PAUSE;
        let near = self.near_leader(&op);
        loop {
            // Every write names one.
            let empty = || Error::InvalidArgument("an empty transaction".into());
            let keyspace = wire::request_keyspace(&op).ok_or_else(empty)?;
            // Released however this ends, the caller dropping the future
            // included, so the window never fills with abandoned numbers.
            let held = self.take_seq(keyspace, group, deadline).await?;
            let mut maybe_executed = false;
            let r = self
                .send_to(
                    op.clone(),
                    group,
                    Some(held.origin()),
                    None,
                    near.clone(),
                    deadline,
                    &mut maybe_executed,
                )
                .await;
            match r {
                Err(Error::SessionExpired) => {
                    self.expire(&held);
                    if maybe_executed {
                        return Err(expired_unanswered());
                    }
                    // Never executed: send it again in a new session.
                    group = self.group_again(&op, &mut pause, deadline).await?;
                }
                r => {
                    use Error::{DeadlineExceeded, Unavailable, UnknownOutcome};
                    let failed = matches!(
                        r,
                        Err(DeadlineExceeded | Unavailable(_) | UnknownOutcome(_))
                    );
                    if failed && near.is_some() {
                        self.near_leader_failed();
                    }
                    return r;
                }
            }
        }
    }

    /// The group of a write that a session was refused for, after a growing
    /// pause (R-LAT-4). If no node knew its keyspace, it is looked up again
    /// (R-PART-6).
    async fn group_again(
        &self,
        op: &pb::request::Op,
        pause: &mut Duration,
        deadline: Instant,
    ) -> Result<u32, Error> {
        let left = deadline.saturating_duration_since(Instant::now());
        tokio::time::sleep((*pause).min(left)).await;
        *pause = (*pause * 2).min(MAX_PAUSE);
        self.group(op, deadline).await
    }

    /// A sequence number in the keyspace's session, if one is free now: never
    /// waits. `Err` says whether there is a session.
    fn try_take_seq(&self, keyspace: &str) -> Result<HeldSeq<'_>, bool> {
        let mut s = self.shared.sessions.lock().expect("session lock");
        let s = s.get_mut(keyspace).ok_or(false)?;
        let seq = s.take_seq().ok_or(true)?;
        Ok(HeldSeq {
            shared: &self.shared,
            keyspace: s.keyspace.clone(),
            session: s.id,
            seq,
        })
    }

    /// Send `ops`, all of group `group`, or all of one keyspace whose group
    /// is not known yet, as batches, each in its keyspace's session: a
    /// batch takes as many writes as there are free numbers for, at least one,
    /// so concurrent batches never wait on each other's (R-API-6, R-API-8),
    /// and [`BATCH_OPS`] and about [`BATCH_BYTES`] at most. A write too large for any request
    /// fails alone.
    /// Each write is retried, and fails, as one sent alone would be
    /// ([`Client::call_in_session`]). After an error, the writes without a
    /// result in `out` never ran.
    pub(super) async fn batch_in<'a>(
        &'a self,
        mut group: u32,
        ops: &'a [(usize, pb::request::Op)],
        out: &mut [Option<Result<WriteOutcome, Error>>],
        deadline: Instant,
    ) -> Result<(), Error> {
        // With room for what a request holds besides its operation.
        let size = |op: &(usize, pb::request::Op)| op.1.encoded_len() + 128;
        // Invariant: every write names a keyspace.
        let of = |op: &'a (usize, pb::request::Op)| -> &'a str {
            wire::request_keyspace(&op.1).unwrap_or_default()
        };
        let mut rest: Vec<&(usize, pb::request::Op)> = ops.iter().collect();
        let mut new_session = FIRST_PAUSE;
        while !rest.is_empty() {
            let first = self.take_seq(of(rest[0]), group, deadline).await?;
            let mut held = vec![first];
            let mut bytes = size(rest[0]);
            while let Some(next) = rest.get(held.len())
                && held.len() < BATCH_OPS
                && bytes + size(next) <= BATCH_BYTES
                && let Ok(s) = self.try_take_seq(of(next))
            {
                bytes += size(next);
                held.push(s);
            }
            let later = rest.split_off(held.len());
            let mut batch: Vec<BatchedWrite> = rest
                .into_iter()
                .zip(held)
                .map(|(op, held)| BatchedWrite {
                    op,
                    request: pb::Request {
                        origin: Some(held.origin()),
                        op: Some(op.1.clone()),
                        ..Default::default()
                    },
                    held,
                    maybe_executed: false,
                })
                .collect();
            rest = later;
            // Writes without an answer yet go again, with the same
            // origins, after a growing pause (R-LAT-4).
            let mut pause = FIRST_PAUSE;
            let mut expired = false;
            // Whether some are for another group than the others, as a shard
            // moved.
            let mut moved = false;
            while !batch.is_empty() {
                let mut next = Vec::new();
                if moved {
                    // What is in another group than the first goes next.
                    let known = group;
                    let at = |w: &BatchedWrite<'a>| self.placement(of(w.op)).unwrap_or(known);
                    group = at(&batch[0]);
                    (batch, next) = batch.into_iter().partition(|w| at(w) == group);
                }
                let op = pb::request::Op::Batch(pb::BatchRequest {
                    ops: batch.iter().map(|w| w.request.clone()).collect(),
                });
                let mut maybe_executed = false;
                let r = self
                    .send(op, group, None, deadline, &mut maybe_executed)
                    .await;
                let results = match r {
                    Ok((pb::response::Result::Batch(a), _)) if a.results.len() == batch.len() => {
                        a.results
                    }
                    // The later batches have not been sent, and go on: this
                    // one may be too large, for example.
                    r => {
                        let e = r.err().unwrap_or_else(unexpected);
                        for w in &batch {
                            let unknown = maybe_executed || w.maybe_executed;
                            let known = !matches!(e, Error::UnknownOutcome(_));
                            let e = if unknown && known {
                                unanswered()
                            } else {
                                e.clone()
                            };
                            out[w.op.0] = Some(Err(e));
                        }
                        batch = next;
                        continue;
                    }
                };
                let late = Instant::now() + pause >= deadline;
                let mut again = Vec::new();
                for (mut w, r) in batch.into_iter().zip(results) {
                    w.maybe_executed |= maybe_executed;
                    let e = match r.result {
                        Some(pb::response::Result::Write(o)) => {
                            out[w.op.0] =
                                Some(wire::write_outcome_from_pb(o).map_err(|_| unexpected()));
                            continue;
                        }
                        Some(pb::response::Result::Error(e)) => e,
                        _ => {
                            out[w.op.0] = Some(Err(unexpected()));
                            continue;
                        }
                    };
                    let its = e.group;
                    let e = wire::error_from_pb(e);
                    out[w.op.0] = Some(Err(match e {
                        Error::SessionExpired => {
                            self.expire(&w.held);
                            if !w.maybe_executed {
                                rest.push(w.op);
                                expired = true;
                                continue;
                            }
                            expired_unanswered()
                        }
                        Error::Overloaded { .. }
                        | Error::NotLeader { .. }
                        | Error::Unavailable(_)
                            if !late =>
                        {
                            w.maybe_executed |= matches!(e, Error::Unavailable(_));
                            if let Error::NotLeader { leader } = e {
                                if let Some(its) = its {
                                    moved |= its != group;
                                    self.place(of(w.op), its);
                                }
                                self.set_leader(its.unwrap_or(group), leader);
                            }
                            again.push(w);
                            continue;
                        }
                        // This attempt never ran, but an earlier one may have.
                        Error::Overloaded { .. }
                        | Error::NotLeader { .. }
                        | Error::DeadlineExceeded
                            if w.maybe_executed =>
                        {
                            unanswered()
                        }
                        Error::LimitExceeded(limit) if w.maybe_executed => {
                            refused_unanswered(limit)
                        }
                        Error::NotLeader { .. } => Error::DeadlineExceeded,
                        Error::Unavailable(m) => Error::UnknownOutcome(m),
                        e => e,
                    }));
                }
                if !again.is_empty() {
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(MAX_PAUSE);
                }
                next.extend(again);
                batch = next;
            }
            if expired {
                // Invariant: a write that met the expired session is in
                // `rest`.
                group = self
                    .group_again(&rest[0].1, &mut new_session, deadline)
                    .await?;
            }
        }
        Ok(())
    }

    /// A sequence number in the keyspace's session, registering one with its
    /// group first if there is none.
    async fn take_seq(
        &self,
        keyspace: &str,
        group: u32,
        deadline: Instant,
    ) -> Result<HeldSeq<'_>, Error> {
        loop {
            let freed = self.shared.seq_freed.notified();
            tokio::pin!(freed);
            // Listen before looking, so a release in between is not missed.
            freed.as_mut().enable();
            match self.try_take_seq(keyspace) {
                Ok(held) => return Ok(held),
                // The window is full: wait for the oldest request to finish.
                Err(true) => tokio::time::timeout_at(deadline.into(), freed)
                    .await
                    .map_err(|_| Error::DeadlineExceeded)?,
                Err(false) => self.register(keyspace, group, deadline).await?,
            }
        }
    }

    async fn register(&self, keyspace: &str, group: u32, deadline: Instant) -> Result<(), Error> {
        // One registration at a time per keyspace; a group that elects a
        // leader holds up no other group's.
        let keyspace: Arc<str> = keyspace.into();
        let one = self
            .shared
            .registering
            .lock()
            .expect("client lock")
            .entry(keyspace.clone())
            .or_default()
            .clone();
        let _one = tokio::time::timeout_at(deadline.into(), one.lock())
            .await
            .map_err(|_| Error::DeadlineExceeded)?;
        if self
            .shared
            .sessions
            .lock()
            .expect("session lock")
            .contains_key(&keyspace)
        {
            return Ok(());
        }
        let id = random_session_id();
        let op = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
            session: wire::session_to_pb(id),
            keyspace: keyspace.to_string(),
        });
        // Registering is idempotent, so it is retried freely. Whether it
        // happened or not, the caller's write did not.
        let registered = self.send(op, group, None, deadline, &mut false).await;
        if registered.is_ok() {
            let session = Session {
                keyspace: keyspace.clone(),
                id,
                next_seq: 0,
                in_flight: BTreeSet::new(),
            };
            let mut sessions = self.shared.sessions.lock().expect("session lock");
            sessions.insert(keyspace.clone(), session);
        }
        // Whoever waits for this registration has the lock too.
        let mut registering = self.shared.registering.lock().expect("client lock");
        registering.remove(&keyspace);
        match registered {
            Err(Error::UnknownOutcome(_)) => Err(Error::DeadlineExceeded),
            r => r.map(|_| ()),
        }
    }

    /// Forget an expired session; the next write registers a new one.
    fn expire(&self, held: &HeldSeq) {
        let mut s = self.shared.sessions.lock().expect("session lock");
        if s.get(&held.keyspace).is_some_and(|s| s.id == held.session) {
            s.remove(&held.keyspace);
        }
        drop(s);
        self.shared.seq_freed.notify_waiters();
    }
}

/// A client session of a keyspace (R-API-6) and the sequence numbers in flight
/// in it.
pub(super) struct Session {
    keyspace: Arc<str>,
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

/// A write of a [`Client::batch`] that has no answer yet.
struct BatchedWrite<'a> {
    /// The write, and its place in the caller's list.
    op: &'a (usize, pb::request::Op),
    held: HeldSeq<'a>,
    request: pb::Request,
    /// Whether an earlier send may have applied it.
    maybe_executed: bool,
}

/// A sequence number in flight, released when dropped.
struct HeldSeq<'a> {
    shared: &'a Shared,
    keyspace: Arc<str>,
    session: u128,
    seq: u64,
}

impl HeldSeq<'_> {
    fn origin(&self) -> pb::Origin {
        pb::Origin {
            session: wire::session_to_pb(self.session),
            seq: self.seq,
        }
    }
}

impl Drop for HeldSeq<'_> {
    fn drop(&mut self) {
        if let Some(s) = self
            .shared
            .sessions
            .lock()
            .expect("session lock")
            .get_mut(&self.keyspace)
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use zeta_core::tuple;

    use super::*;
    use crate::raw::tests::{fake_node_seeing, fake_server, registered, written};

    /// Each keyspace has a session of its own, with its own numbers, and one
    /// that expires is replaced without touching the others.
    // spec: R-API-6, R-PART-5
    #[tokio::test]
    async fn each_keyspace_has_its_own_session() {
        let sessions = Arc::new(Mutex::new(Vec::new()));
        let origins = Arc::new(Mutex::new(Vec::new()));
        let (registers, writes) = (sessions.clone(), origins.clone());
        let answer = move |req: pb::Request| {
            if let Some(pb::request::Op::RegisterSession(r)) = req.op {
                registers.lock().unwrap().push((r.keyspace, r.session));
                return Some(registered());
            }
            let o = req.origin.expect("a write in a session");
            let mut writes = writes.lock().unwrap();
            writes.push((o.session, o.seq));
            // The fifth write finds its session expired.
            Some(match writes.len() {
                5 => pb::response::Result::Error(wire::error_to_pb(&Error::SessionExpired)),
                _ => written(),
            })
        };
        let addr = fake_node_seeing(answer, |_| true).await;
        let c = Client::connect(addr).await.unwrap();
        for ks in ["k", "far", "far", "k", "k", "far", "k"] {
            c.put(ks, tuple![1], "").await.unwrap();
        }
        let sessions = sessions.lock().unwrap();
        let [(k, near), (f, far), (again, renewed)] = &sessions[..] else {
            panic!("{sessions:?}");
        };
        assert_eq!([k, f, again], ["k", "far", "k"]);
        assert!(near != far && near != renewed && far != renewed);
        let want = [
            (near, 0),
            (far, 0),
            (far, 1),
            (near, 1),
            (near, 2),
            (renewed, 0),
            (far, 2),
            (renewed, 1),
        ];
        assert_eq!(
            origins.lock().unwrap()[..],
            want.map(|(s, n)| (s.clone(), n))
        );
    }

    /// A new number is never 1024 or more past one of its keyspace that may
    /// still be sent again, whatever is in flight for others.
    // spec: R-API-6
    #[tokio::test]
    async fn a_session_window_is_its_keyspaces_own() {
        let addr = fake_server(|_| written()).await;
        let c = Client::connect(addr).await.unwrap();
        let put = async |c: &Client, ks: &str| c.put(ks, tuple![1], "").await;
        put(&c, "k").await.unwrap();
        let mut held: Vec<HeldSeq> = (0..SESSION_WINDOW)
            .map(|_| {
                c.try_take_seq("k")
                    .unwrap_or_else(|_| panic!("no free number"))
            })
            .collect();
        assert!(matches!(c.try_take_seq("k"), Err(true)));
        put(&c, "far").await.unwrap();
        let hasty = c.with_timeout(Duration::from_millis(100));
        assert_eq!(put(&hasty, "k").await, Err(Error::DeadlineExceeded));
        held.truncate(1);
        assert!(c.try_take_seq("k").is_err(), "the oldest is still out");
        // One that waits goes on once the window moves.
        let waiting = c.with_timeout(Duration::from_secs(60));
        let waiting = tokio::spawn(async move { waiting.put("k", tuple![1], "").await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished());
        held.clear();
        waiting.await.unwrap().unwrap();
    }

    /// Several writes may learn that one session expired: the last to do so
    /// leaves the session that has replaced it alone.
    // spec: R-API-6
    #[tokio::test]
    async fn a_session_expires_once() {
        let addr = fake_server(|_| written()).await;
        let c = Client::connect(addr).await.unwrap();
        let put = async || c.put("k", tuple![1], "").await.unwrap();
        put().await;
        let take = || c.try_take_seq("k").ok();
        let old = take().unwrap();
        c.expire(&old);
        assert!(take().is_none(), "no session");
        put().await;
        let renewed = take().unwrap();
        assert_ne!(renewed.session, old.session);
        c.expire(&old);
        let next = take().unwrap();
        assert_eq!((next.session, next.seq), (renewed.session, renewed.seq + 1));
    }

    /// A write that may have run is sent again under the same number; one
    /// refused for its session, under a new session's.
    // spec: R-API-5, R-API-6
    #[tokio::test]
    async fn a_write_is_retried_in_its_session() {
        let origins = Arc::new(Mutex::new(Vec::new()));
        let seen = origins.clone();
        let answer = move |req: pb::Request| {
            let Some(origin) = req.origin else {
                return Some(registered());
            };
            let mut seen = seen.lock().unwrap();
            seen.push(origin);
            let e = match seen.len() {
                1 => Error::SessionExpired,
                2 => Error::Unavailable("no answer".into()),
                // Only a retry can tell.
                3 => Error::Overloaded {
                    retry_after_ms: None,
                },
                _ => return Some(written()),
            };
            Some(pb::response::Result::Error(wire::error_to_pb(&e)))
        };
        let addr = fake_node_seeing(answer, |_| true).await;
        let c = Client::connect(addr).await.unwrap();
        c.put("k", tuple![1], "").await.unwrap();
        let o = origins.lock().unwrap();
        assert_eq!(o.len(), 4);
        assert_ne!(o[0].session, o[1].session);
        assert!(o[1..].iter().all(|x| *x == o[1]), "{o:?}");
    }

    /// First writes to a keyspace at once register one session between them,
    /// and one that cannot register yet holds up no other.
    // spec: R-API-6
    #[tokio::test]
    async fn a_keyspace_registers_once_and_holds_up_no_other() {
        let electing = Arc::new(AtomicBool::new(true));
        let sessions = Arc::new(Mutex::new(BTreeSet::new()));
        let origins = Arc::new(Mutex::new(BTreeSet::new()));
        let (busy, registers, writes) = (electing.clone(), sessions.clone(), origins.clone());
        let answer = move |req: pb::Request| {
            if let Some(pb::request::Op::RegisterSession(r)) = req.op {
                if r.keyspace == "k" {
                    registers.lock().unwrap().insert(r.session);
                    if busy.load(Ordering::Relaxed) {
                        let e = Error::Unavailable("no leader".into());
                        return Some(pb::response::Result::Error(wire::error_to_pb(&e)));
                    }
                }
                return Some(registered());
            }
            let o = req.origin.expect("a write in a session");
            writes.lock().unwrap().insert((o.session, o.seq));
            Some(written())
        };
        let addr = fake_node_seeing(answer, |_| true).await;
        let c = Client::connect(addr).await.unwrap();
        let mut waiting = tokio::task::JoinSet::new();
        for _ in 0..10 {
            let c = c.with_timeout(Duration::from_secs(60));
            waiting.spawn(async move { c.put("k", tuple![1], "").await });
        }
        while sessions.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        c.put("far", tuple![1], "").await.unwrap();
        assert_eq!(
            origins.lock().unwrap().len(),
            1,
            "only the other keyspace's"
        );
        electing.store(false, Ordering::Relaxed);
        while let Some(done) = waiting.join_next().await {
            done.unwrap().unwrap();
        }
        assert_eq!(sessions.lock().unwrap().len(), 1);
        assert_eq!(origins.lock().unwrap().len(), 11, "each its own number");
    }
}
