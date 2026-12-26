//! Sessions (R-API-6): numbering writes so that a retry is never executed
//! twice.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use zeta_core::limits::SESSION_WINDOW;
use zeta_core::{Error, Origin, WriteOutcome};
use zeta_proto::{self as wire, pb};

use super::route::{expired_unanswered, refused_unanswered, unanswered, unexpected};
use super::{BATCH_BYTES, Client, Shared};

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
        mut range: u32,
        deadline: Instant,
    ) -> Result<(pb::response::Result, u64), Error> {
        let mut pause = FIRST_PAUSE;
        loop {
            let (session, seq) = self.take_seq(range, deadline).await?;
            // Released however this ends, the caller dropping the future
            // included, so the window never fills with abandoned numbers.
            let _held = HeldSeq {
                shared: &self.shared,
                range,
                session,
                seq,
            };
            let mut maybe_executed = false;
            let r = self
                .send(
                    op.clone(),
                    range,
                    Some(Origin { session, seq }),
                    deadline,
                    &mut maybe_executed,
                )
                .await;
            match r {
                Err(Error::SessionExpired) => {
                    self.expire(range, session);
                    if maybe_executed {
                        return Err(expired_unanswered());
                    }
                    // Never executed: send it again in a new session.
                    range = self.range_again(&op, &mut pause, deadline).await?;
                }
                r => return r,
            }
        }
    }

    /// The range of a write that a session was refused for, after a growing
    /// pause (R-LAT-4). If no node knew its keyspace, the write went to the
    /// meta range, and was refused where the keyspace is, which has no such
    /// session: look it up again, or every new session would be refused too
    /// (R-PART-6).
    async fn range_again(
        &self,
        op: &pb::request::Op,
        pause: &mut Duration,
        deadline: Instant,
    ) -> Result<u32, Error> {
        let left = deadline.saturating_duration_since(Instant::now());
        tokio::time::sleep((*pause).min(left)).await;
        *pause = (*pause * 2).min(MAX_PAUSE);
        self.range(op, deadline).await
    }

    /// Another sequence number in the range's session, if one is free
    /// now: never waits.
    fn try_take_seq(&self, range: u32) -> Option<(u128, u64)> {
        let mut s = self.shared.sessions.lock().expect("session lock");
        let s = s.get_mut(&range)?;
        s.take_seq().map(|seq| (s.id, seq))
    }

    /// Send `ops`, all of range `range`, or all of one keyspace whose range
    /// is not known yet, as batches in its session: each
    /// batch takes as many sequence numbers as are free, at least one, so
    /// concurrent batches never wait on each other's (R-API-6, R-API-8),
    /// and about [`BATCH_BYTES`] at most. A write too large for any request
    /// fails alone.
    /// Each write is retried, and fails, as one sent alone would be
    /// ([`Client::call_in_session`]). After an error, the writes without a
    /// result in `out` never ran.
    pub(super) async fn batch_in(
        &self,
        mut range: u32,
        ops: &[(usize, pb::request::Op)],
        out: &mut [Option<Result<WriteOutcome, Error>>],
        deadline: Instant,
    ) -> Result<(), Error> {
        // With room for what a request holds besides its operation.
        let size = |op: &(usize, pb::request::Op)| op.1.encoded_len() + 128;
        let mut rest: Vec<&(usize, pb::request::Op)> = ops.iter().collect();
        let mut new_session = FIRST_PAUSE;
        while !rest.is_empty() {
            let mut held = vec![self.take_seq(range, deadline).await?];
            let mut bytes = size(rest[0]);
            while let Some(next) = rest.get(held.len())
                && bytes + size(next) <= BATCH_BYTES
                && let Some(s) = self.try_take_seq(range)
            {
                bytes += size(next);
                held.push(s);
            }
            let _held: Vec<HeldSeq> = held
                .iter()
                .map(|&(session, seq)| HeldSeq {
                    shared: &self.shared,
                    range,
                    session,
                    seq,
                })
                .collect();
            let later = rest.split_off(held.len());
            let mut batch: Vec<BatchedWrite> = rest
                .into_iter()
                .zip(held)
                .map(|(op, (session, seq))| BatchedWrite {
                    op,
                    session,
                    request: pb::Request {
                        origin: Some(wire::origin_to_pb(Origin { session, seq })),
                        op: Some(op.1.clone()),
                        ..Default::default()
                    },
                    maybe_executed: false,
                })
                .collect();
            rest = later;
            // Writes without an answer yet go again, with the same
            // origins, after a growing pause (R-LAT-4).
            let mut pause = FIRST_PAUSE;
            let mut expired = false;
            while !batch.is_empty() {
                let op = pb::request::Op::Batch(pb::BatchRequest {
                    ops: batch.iter().map(|w| w.request.clone()).collect(),
                });
                let mut maybe_executed = false;
                let r = self
                    .send(op, range, None, deadline, &mut maybe_executed)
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
                        break;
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
                        Some(pb::response::Result::Error(e)) => wire::error_from_pb(e),
                        _ => {
                            out[w.op.0] = Some(Err(unexpected()));
                            continue;
                        }
                    };
                    out[w.op.0] = Some(Err(match e {
                        Error::SessionExpired => {
                            self.expire(range, w.session);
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
                                self.set_leader(range, leader);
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
                batch = again;
                if !batch.is_empty() {
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(MAX_PAUSE);
                }
            }
            if expired {
                // Invariant: a write that met the expired session is in
                // `rest`.
                range = self
                    .range_again(&rest[0].1, &mut new_session, deadline)
                    .await?;
            }
        }
        Ok(())
    }

    /// A sequence number in the range's session, registering one first if
    /// there is none.
    async fn take_seq(&self, range: u32, deadline: Instant) -> Result<(u128, u64), Error> {
        loop {
            let freed = self.shared.seq_freed.notified();
            tokio::pin!(freed);
            // Listen before looking, so a release in between is not missed.
            freed.as_mut().enable();
            let registered = {
                let mut s = self.shared.sessions.lock().expect("session lock");
                match s.get_mut(&range) {
                    Some(s) => match s.take_seq() {
                        Some(seq) => return Ok((s.id, seq)),
                        None => true,
                    },
                    None => false,
                }
            };
            if registered {
                // The window is full: wait for the oldest request to finish.
                tokio::time::timeout_at(deadline.into(), freed)
                    .await
                    .map_err(|_| Error::DeadlineExceeded)?;
            } else {
                self.register(range, deadline).await?;
            }
        }
    }

    async fn register(&self, range: u32, deadline: Instant) -> Result<(), Error> {
        // One registration at a time per range; a range that elects a
        // leader holds up no other range's.
        let one = self
            .shared
            .registering
            .lock()
            .expect("client lock")
            .entry(range)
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
            .contains_key(&range)
        {
            return Ok(());
        }
        let id = random_session_id();
        let op = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
            session: wire::session_to_pb(id),
            range,
        });
        // Registering is idempotent, so it is retried freely. Whether it
        // happened or not, the caller's write did not.
        self.send(op, range, None, deadline, &mut false)
            .await
            .map_err(|e| match e {
                Error::UnknownOutcome(_) => Error::DeadlineExceeded,
                e => e,
            })?;
        self.shared.sessions.lock().expect("session lock").insert(
            range,
            Session {
                id,
                next_seq: 0,
                in_flight: BTreeSet::new(),
            },
        );
        Ok(())
    }

    /// Forget an expired session; the next write registers a new one.
    fn expire(&self, range: u32, session: u128) {
        let mut s = self.shared.sessions.lock().expect("session lock");
        if s.get(&range).is_some_and(|s| s.id == session) {
            s.remove(&range);
        }
        drop(s);
        self.shared.seq_freed.notify_waiters();
    }
}

/// A client session (R-API-6) and the sequence numbers in flight in it.
pub(super) struct Session {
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
    session: u128,
    request: pb::Request,
    /// Whether an earlier send may have applied it.
    maybe_executed: bool,
}

/// A sequence number in flight, released when dropped.
struct HeldSeq<'a> {
    shared: &'a Shared,
    range: u32,
    session: u128,
    seq: u64,
}

impl Drop for HeldSeq<'_> {
    fn drop(&mut self) {
        if let Some(s) = self
            .shared
            .sessions
            .lock()
            .expect("session lock")
            .get_mut(&self.range)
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
