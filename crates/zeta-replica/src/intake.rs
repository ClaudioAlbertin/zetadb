//! How a write enters a replica thread's queue, and how its result comes
//! back: admission (R-LAT-2), pacing (R-LAT-4) and the deadline (R-API-3,
//! R-API-5).
//!
//! The server runs this on each request's task. The clock, the timers and the
//! queue are its [`Shell`]'s, so the simulator runs the same code with its own
//! (R-EXEC-3, E-0304). Nothing here needs an async runtime: a simulator polls the
//! futures itself.
//!
//! Times are nanoseconds from any fixed origin, one for each node.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use zeta_core::lsm::pace::{Debt, PERIOD_NS, Pacer, Turn};
use zeta_core::{BatchOp, Error, Origin};

use crate::replica::{Prepared, Reply};

/// The node around a write.
pub trait Shell: Sync {
    /// The result of a write that was sent; `None` if the replica thread
    /// dropped the write without one.
    type Answer: Future<Output = Option<Result<Reply, Error>>> + Send;

    fn now(&self) -> u64;

    /// Wait until `at`. It may take longer, as with any timer.
    fn sleep_until(&self, at: u64) -> impl Future<Output = ()> + Send;

    /// Run `f`, a write's wait for its turn in the pacer, which may be accounted
    /// for.
    fn pacing<T>(&self, f: impl Future<Output = T> + Send) -> impl Future<Output = T> + Send {
        f
    }

    /// Whether this node leads `group`, as far as it knows.
    fn leads(&self, group: u32) -> bool;

    /// How far storage is behind: this node's, or that of the quorum its
    /// commits wait for, whichever presses harder.
    fn debt(&self) -> Debt;

    fn pacer(&self) -> &Pacer;

    fn admission(&self) -> &Admission;

    /// The error for a request over `limit`, which is counted.
    fn refuse(&self, limit: Limit, retry_after_ms: Option<u32>) -> Error;
}

/// One whose replica thread takes writes that nothing orders.
pub trait Unordered: Shell {
    /// Hand a write to the replica thread, without waiting.
    fn send(&self, w: Write) -> Result<Self::Answer, NotSent>;
}

/// The limit for which a request is refused as `Overloaded`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Limit {
    /// The replica threads' queues are full.
    Queue,
    /// Writes waiting take their most memory.
    WaitingBytes,
    /// Storage is so far behind that the write would wait too long.
    Pacing,
    /// Too much is in the log that a majority does not hold yet.
    Replication,
}

/// Why a request could not be sent to its replica thread.
#[derive(Clone, Copy, Debug)]
pub enum NotSent {
    Full,
    /// The node is stopping.
    Stopped,
}

/// A write or a transaction on its way to a replica thread, encoded for the
/// log already by the task that received it.
pub struct Write {
    pub group: u32,
    pub op: Prepared,
    /// What it holds of the budget for bytes until the thread takes it.
    pub bytes: usize,
    pub deadline: u64,
}

impl Write {
    /// Whether the replica thread, which took it from the queue at `now`, may
    /// still propose it: past its deadline it is not executed (R-API-3).
    pub fn in_time(&self, now: u64) -> Result<(), Error> {
        if self.deadline <= now {
            return Err(Error::DeadlineExceeded);
        }
        Ok(())
    }
}

/// Admission control for client requests into the input queue.
pub struct Admission {
    max_count: usize,
    max_bytes: usize,
    count: AtomicUsize,
    bytes: AtomicUsize,
}

impl Admission {
    /// At most `max_count` requests queued, and `max_bytes` of them and of
    /// the writes waiting in the pacer.
    pub fn new(max_count: usize, max_bytes: usize) -> Admission {
        Admission {
            max_count,
            max_bytes,
            count: Default::default(),
            bytes: Default::default(),
        }
    }

    /// Requests in the queue.
    pub fn count(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    /// Bytes of the budget taken.
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    fn admit(&self, bytes: usize) -> Result<(), Limit> {
        let c = self.count.fetch_add(1, Ordering::AcqRel);
        let b = self.bytes.fetch_add(bytes, Ordering::AcqRel);
        let full = if c >= self.max_count {
            Limit::Queue
        } else if b + bytes > self.max_bytes {
            Limit::WaitingBytes
        } else {
            return Ok(());
        };
        self.release(bytes);
        Err(full)
    }

    /// The replica thread took a request of `bytes` from the queue.
    pub fn release(&self, bytes: usize) {
        self.count.fetch_sub(1, Ordering::AcqRel);
        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
    }

    /// A write that held `bytes` of the budget is over ([`Reserved::keep`]).
    pub fn give_back(&self, bytes: usize) {
        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
    }

    /// Hold `bytes` of the budget for a write still waiting in the pacer,
    /// whose body counts against memory before it is queued (T-023).
    fn reserve(&self, bytes: usize) -> bool {
        let b = self.bytes.fetch_add(bytes, Ordering::AcqRel);
        if b + bytes > self.max_bytes {
            self.bytes.fetch_sub(bytes, Ordering::AcqRel);
            return false;
        }
        true
    }

    /// Queue a write whose bytes are reserved: take a place in the queue.
    fn admit_reserved(&self) -> bool {
        if self.count.fetch_add(1, Ordering::AcqRel) >= self.max_count {
            self.count.fetch_sub(1, Ordering::AcqRel);
            return false;
        }
        true
    }
}

/// Bytes a write holds of the admission budget while it waits in the
/// pacer; given back on drop unless the write was queued.
pub struct Reserved<'a> {
    admission: &'a Admission,
    bytes: usize,
}

impl<'a> Reserved<'a> {
    fn new(admission: &'a Admission, bytes: usize) -> Option<Reserved<'a>> {
        // Built only if reserved: dropping one gives its bytes back.
        admission
            .reserve(bytes)
            .then(|| Reserved { admission, bytes })
    }
}

impl Reserved<'_> {
    /// How many they are. Whoever asks gives them back with
    /// [`Admission::give_back`].
    pub fn keep(self) -> usize {
        std::mem::ManuallyDrop::new(self).bytes
    }
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        self.admission.give_back(self.bytes);
    }
}

/// Wait until storage can take a transaction of `bytes` in ordered groups,
/// the first of which this node leads. It holds its bytes of the budget until
/// it is over, as the groups keep it until then.
pub async fn admit<S: Shell>(
    s: &S,
    group: u32,
    bytes: usize,
    deadline: u64,
) -> Result<Reserved<'_>, Error> {
    let (held, wait) = admit_after(s, s.now(), group, bytes, deadline)?;
    if let Some(paced) = wait {
        turn(s, paced).await?;
    }
    Ok(held)
}

/// The same for whoever cannot wait here, `now`: also returns what to wait for
/// with [`turn`], if storage cannot take it yet.
pub fn admit_after<S: Shell>(
    s: &S,
    now: u64,
    group: u32,
    bytes: usize,
    deadline: u64,
) -> Result<(Reserved<'_>, Option<Paced>), Error> {
    let held = Reserved::new(s.admission(), bytes);
    let held = held.ok_or_else(|| s.refuse(Limit::WaitingBytes, None))?;
    let wait = pace(s, now, group, bytes, deadline)?;
    Ok((held, wait))
}

/// Queue a write of `bytes` for this node's replica of `group`, once storage
/// can take it. Its bytes count against the node's budget while it waits.
/// Its result is the [`outcome`] of what this returns.
pub async fn enqueue<S: Unordered>(
    s: &S,
    group: u32,
    op: BatchOp,
    origin: Option<Origin>,
    bytes: usize,
    deadline: u64,
) -> Result<S::Answer, Error> {
    let held =
        Reserved::new(s.admission(), bytes).ok_or_else(|| s.refuse(Limit::WaitingBytes, None))?;
    if let Some(paced) = pace(s, s.now(), group, bytes, deadline)? {
        turn(s, paced).await?;
    }
    let w = Write {
        group,
        // Encoded here, on this task, not on the replica thread.
        op: Prepared::new(op, origin),
        bytes,
        deadline,
    };
    if !s.admission().admit_reserved() {
        return Err(s.refuse(Limit::Queue, None));
    }
    // Queued or not, `send_admitted` owns the bytes now.
    std::mem::forget(held);
    send_admitted(s, bytes, || s.send(w))
}

/// A write in line in the pacer, and until when it waits there.
#[derive(Debug)]
pub struct Paced {
    turn: Turn,
    until: u64,
}

/// Admit a write of `bytes` to storage (R-LAT-4), with its place in line if it
/// has to wait. A write may wait at most half the time left before its
/// deadline, leaving the other half for its commit; one that would have to
/// wait longer is rejected at once with `Overloaded`, unexecuted, and takes no
/// share of the rate. Only the leader paces: a follower forwards nothing and
/// answers `NotLeader` without delay.
fn pace<S: Shell>(
    s: &S,
    now: u64,
    group: u32,
    bytes: usize,
    deadline: u64,
) -> Result<Option<Paced>, Error> {
    if !s.leads(group) {
        return Ok(None);
    }
    // A commit waits for a quorum, so writes go no faster than the slower
    // of this node's storage and the quorum's (T-022). The groups share
    // the node's engine, and so one pacer, fed one debt for the node.
    let most = deadline.saturating_sub(now) / 2;
    match s.pacer().admit(now, bytes as u64, s.debt(), most) {
        Ok(turn) => Ok(turn.map(|turn| Paced {
            turn,
            until: now + most,
        })),
        Err(wait) => Err(behind(s, wait)),
    }
}

/// Wait for a write's turn. It asks again and again, as the turn moves with how
/// far storage is behind. If it has not come when half of the write's time is
/// over, the write is rejected with `Overloaded` after all, unexecuted.
pub async fn turn<S: Shell>(s: &S, paced: Paced) -> Result<(), Error> {
    let Paced { turn, until } = paced;
    let wait = async {
        loop {
            let now = s.now();
            let wait = s.pacer().wait(now, &turn, s.debt());
            if wait == 0 || until <= now {
                return wait;
            }
            s.sleep_until((now + wait.min(PERIOD_NS)).min(until)).await;
        }
    };
    match s.pacing(wait).await {
        0 => Ok(()),
        wait => {
            s.pacer().give_up(turn);
            Err(behind(s, wait))
        }
    }
}

/// The error for a write that storage could not take for another `wait`: the
/// hint when to try again.
fn behind<S: Shell>(s: &S, wait: u64) -> Error {
    let ms = wait.div_ceil(1_000_000).clamp(1, u32::MAX as u64);
    s.refuse(Limit::Pacing, Some(ms as u32))
}

/// Queue a client request of `bytes` for its replica thread with `send`, if
/// admission allows. The thread releases its admission once it takes it.
pub fn submit<S: Shell, T>(
    s: &S,
    bytes: usize,
    send: impl FnOnce() -> Result<T, NotSent>,
) -> Result<T, Error> {
    let admitted = s.admission().admit(bytes);
    admitted.map_err(|full| s.refuse(full, None))?;
    send_admitted(s, bytes, send)
}

/// Send an admitted request; its admission is released here if it cannot be
/// sent.
fn send_admitted<S: Shell, T>(
    s: &S,
    bytes: usize,
    send: impl FnOnce() -> Result<T, NotSent>,
) -> Result<T, Error> {
    send().map_err(|e| {
        s.admission().release(bytes);
        match e {
            // Cannot happen while admission holds (Raft has its own room),
            // but overload is the honest answer if it does.
            NotSent::Full => s.refuse(Limit::Queue, None),
            // Nothing was executed, so retrying elsewhere is safe.
            NotSent::Stopped => Error::NotLeader { leader: None },
        }
    })
}

/// Wait for a queued write's result, but not past the deadline. Once it
/// was queued it may be proposed and applied at any time, so giving up on
/// it means its outcome is unknown (R-API-5): never `DeadlineExceeded`,
/// which promises it was not executed.
pub async fn outcome<S: Shell>(s: &S, answer: S::Answer, deadline: u64) -> Result<Reply, Error> {
    let result = before(s, answer, deadline).await.flatten();
    match result.ok_or_else(unknown_outcome)? {
        // The replica refuses what it cannot add to the log.
        Err(Error::Overloaded { retry_after_ms }) => {
            Err(s.refuse(Limit::Replication, retry_after_ms))
        }
        r => r,
    }
}

/// What `f` returns, unless the deadline passes first. A result that is there
/// counts, however late this task runs.
async fn before<S: Shell, F: Future>(s: &S, f: F, deadline: u64) -> Option<F::Output> {
    let mut f = pin!(f);
    let mut passed = pin!(s.sleep_until(deadline));
    poll_fn(|cx| match f.as_mut().poll(cx) {
        Poll::Ready(r) => Poll::Ready(Some(r)),
        Poll::Pending => passed.as_mut().poll(cx).map(|()| None),
    })
    .await
}

/// The error for a write that was queued and not answered in time.
pub fn unknown_outcome() -> Error {
    let why = "deadline passed; the write may or may not have been applied";
    Error::Unavailable(why.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes waiting in the pacer hold their bytes of the budget but no
    /// place in the queue; the bytes come back whether the write is queued
    /// and then taken, or given up.
    // spec: R-LAT-2, R-LAT-4
    #[test]
    fn paced_writes_count_against_the_queued_bytes() {
        let a = Admission::new(1, 256 << 20);
        let half = 128 << 20;
        let one = Reserved::new(&a, half).unwrap();
        let two = Reserved::new(&a, half).unwrap();
        assert!(Reserved::new(&a, 1).is_none(), "the budget is full");
        assert_eq!(a.admit(1), Err(Limit::WaitingBytes), "nor a read");
        assert_eq!(a.count(), 0, "no queue places held");
        drop(one);
        // The other is queued, and the replica thread takes it.
        assert!(a.admit_reserved());
        std::mem::forget(two);
        assert_eq!(a.admit(1), Err(Limit::Queue), "no place left");
        assert!(!a.admit_reserved(), "nor for a write");
        a.release(half);
        assert_eq!((a.count(), a.bytes()), (0, 0));
    }
}
