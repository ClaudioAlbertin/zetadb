//! The replica threads' input queues, and what a request goes through to
//! enter one: admission (R-LAT-2) and, for writes, pacing (R-LAT-4).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak, mpsc as smpsc};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use zeta_core::{BatchOp, CrossOp, CrossOutcome, Error, IndexDef, TxnOutcome, WriteOutcome};
use zeta_proto::{ipb, pb};
use zeta_replica::raft::prelude::Message as RaftMessage;
use zeta_replica::{Prepared, Reply};

use crate::ctx::Ctx;
use crate::logwriter::Awaited;
use crate::metrics::Refused;
use crate::trace::{self, Stage};
use crate::unknown_outcome;

/// Room in the input queue that only Raft messages can use.
pub(crate) const RAFT_HEADROOM: usize = 4096;

/// What a write is charged against the budget for bytes besides what it
/// carries.
pub(crate) const WRITE_COST: usize = 64;

/// Charge for a request whose size is not tracked.
const SMALL_REQUEST: usize = 64;

/// A client request counted against the node's limit (`Ctx::requests`),
/// released when the request ends, even by a panic.
pub(crate) struct Working(Arc<Ctx>);

impl Working {
    pub(crate) fn take(ctx: &Arc<Ctx>) -> Option<Working> {
        if ctx.requests.fetch_add(1, Ordering::AcqRel) >= ctx.cfg.input_queue {
            ctx.requests.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Working(ctx.clone()))
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        self.0.requests.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Admission control for client requests into the input queue.
pub(crate) struct Admission {
    pub(crate) max_bytes: usize,
    pub(crate) count: std::sync::atomic::AtomicUsize,
    pub(crate) bytes: std::sync::atomic::AtomicUsize,
}

impl Admission {
    pub(crate) fn new(max_bytes: usize) -> Admission {
        Admission {
            max_bytes,
            count: Default::default(),
            bytes: Default::default(),
        }
    }

    fn admit(&self, max_count: usize, bytes: usize) -> Result<(), Refused> {
        let c = self.count.fetch_add(1, Ordering::AcqRel);
        let b = self.bytes.fetch_add(bytes, Ordering::AcqRel);
        let full = if c >= max_count {
            Refused::Queue
        } else if b + bytes > self.max_bytes {
            Refused::WaitingBytes
        } else {
            return Ok(());
        };
        self.release(bytes);
        Err(full)
    }

    pub(crate) fn release(&self, bytes: usize) {
        self.count.fetch_sub(1, Ordering::AcqRel);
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
    fn admit_reserved(&self, max_count: usize) -> bool {
        if self.count.fetch_add(1, Ordering::AcqRel) >= max_count {
            self.count.fetch_sub(1, Ordering::AcqRel);
            return false;
        }
        true
    }
}

/// Bytes a write holds of the admission budget while it waits in the
/// pacer; given back on drop unless the write was queued.
struct Reserved<'a> {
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

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        self.admission.bytes.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Where a request's result goes.
pub(crate) type ReplyTx = oneshot::Sender<Answer>;

/// A replica thread's answer to a request.
pub(crate) struct Answer {
    result: Result<Reply, Error>,
    times: Times,
    /// The request's room for outcomes, if they did not need it: its task
    /// frees it.
    _room: Vec<WriteOutcome>,
}

/// How far a request had come with its replica thread, and when.
#[derive(Clone, Copy)]
pub(crate) struct Times {
    /// The thread took it from the queue.
    pub(crate) taken: Instant,
    /// The thread began the pass that found it committed, or refused it.
    pub(crate) committed: Instant,
    /// Its entry was applied.
    pub(crate) applied: Instant,
}

impl Answer {
    /// A transaction's outcomes move into the `room` its task made for them
    /// (`outcome_room`), so that the replica thread frees what it allocated
    /// itself (E-0283).
    pub(crate) fn new(
        mut result: Result<Reply, Error>,
        times: Times,
        mut room: Vec<WriteOutcome>,
    ) -> Answer {
        let outcomes = match &mut result {
            Ok(Reply::Txn(TxnOutcome::Committed(o))) => Some(o),
            Ok(Reply::Cross(
                CrossOutcome::Prepared { outcomes, .. } | CrossOutcome::Decided { outcomes, .. },
            )) => Some(outcomes),
            _ => None,
        };
        // They do not fit if the request made no room, as a recovery does not,
        // or if the reply is one remembered for another transaction.
        if let Some(o) = outcomes.filter(|o| o.len() <= room.capacity()) {
            room.append(o);
            *o = std::mem::take(&mut room);
        }
        Answer {
            result,
            times,
            _room: room,
        }
    }

    /// To a request refused as soon as the thread took it.
    pub(crate) fn refused(e: Error, taken: Instant, room: Vec<WriteOutcome>) -> Answer {
        let times = Times {
            taken,
            committed: taken,
            applied: taken,
        };
        Answer::new(Err(e), times, room)
    }
}

/// The task's end of a request to a replica thread. It is made before the
/// request is queued, so that its wait counts from then: the thread can take
/// the request before the task runs again.
struct Waiting {
    rx: oneshot::Receiver<Answer>,
    queued: Instant,
}

impl Waiting {
    fn new() -> (ReplyTx, Waiting) {
        let (reply, rx) = oneshot::channel();
        let queued = Instant::now();
        (reply, Waiting { rx, queued })
    }

    /// The answer, and what the request waited for until then; None if there
    /// is none by the deadline.
    async fn answer(self, deadline: Instant) -> Option<Result<Reply, Error>> {
        let queued = self.queued;
        match tokio::time::timeout_at(deadline.into(), self.rx).await {
            Ok(Ok(Answer {
                result, times: t, ..
            })) => {
                let took = |from: Instant, to: Instant| to.saturating_duration_since(from);
                trace::spent(Stage::Queue, queued, took(queued, t.taken));
                trace::spent(Stage::Commit, t.taken, took(t.taken, t.committed));
                let committed = t.committed.max(t.taken);
                trace::spent(Stage::Apply, committed, took(committed, t.applied));
                Some(result)
            }
            // What it still waited for is not known: a majority, most likely.
            Ok(Err(_)) | Err(_) => {
                trace::spent(Stage::Commit, queued, queued.elapsed());
                None
            }
        }
    }
}

/// Input for the replica thread. Everything but the node-wide ones names
/// its range.
pub(crate) enum Input {
    Raft(u32, RaftMessage),
    Peer(u32, ipb::PeerMessage),
    /// A write or a transaction, encoded for the log already by the task
    /// that received it, which keeps a clone of it to free it (E-0283).
    Write {
        range: u32,
        op: Prepared,
        /// Where a transaction's outcomes go: see [`outcome_room`].
        room: Vec<WriteOutcome>,
        bytes: usize,
        deadline: Instant,
        reply: ReplyTx,
    },
    CreateKeyspace(u32, String, Vec<IndexDef>, bool, ReplyTx),
    CreateIndex(u32, String, IndexDef, ReplyTx),
    /// Register a client session (R-API-6).
    RegisterSession(u32, u128, ReplyTx),
    /// Change the meta range's table of nodes (R-REPL-4b).
    Nodes(u32, pb::NodesRequest, ReplyTx),
    Read(u32, oneshot::Sender<Result<(), Error>>),
    /// Hand off leadership (R-HA-4), then stop; acknowledged when done.
    Shutdown(smpsc::Sender<()>),
    /// Stop at once, as in a crash.
    Kill,
    /// A wake-up ([`Wakers`]): log writes became durable, or there is a schema
    /// change to install.
    Persisted,
}

/// The replica threads' input queues; range `r` is driven by thread
/// `r % len` (R-PERF-4).
#[derive(Clone)]
pub(crate) struct Router(pub(crate) Vec<smpsc::SyncSender<Input>>);

impl Router {
    // The channel's own error, which hands the input back; boxing it
    // would allocate on every refused send.
    #[allow(clippy::result_large_err)]
    pub(crate) fn try_send(&self, i: Input) -> Result<(), smpsc::TrySendError<Input>> {
        let n = self.0.len() as u32;
        match i.range() {
            Some(r) => self.0[(r % n) as usize].try_send(i),
            None => {
                // Node-wide inputs go to every thread.
                for tx in &self.0[1..] {
                    let copy = match &i {
                        Input::Shutdown(ack) => Input::Shutdown(ack.clone()),
                        Input::Kill => Input::Kill,
                        _ => Input::Persisted,
                    };
                    let _ = tx.try_send(copy);
                }
                self.0[0].try_send(i)
            }
        }
    }

    // The channel's own error, which hands the input back; boxing it
    // would allocate on every refused send.
    #[allow(clippy::result_large_err)]
    pub(crate) fn send(&self, i: Input) -> Result<(), smpsc::SendError<Input>> {
        // Only node-wide inputs are sent blocking (stop and kill).
        for tx in &self.0[1..] {
            let copy = match &i {
                Input::Shutdown(ack) => Input::Shutdown(ack.clone()),
                _ => Input::Kill,
            };
            let _ = tx.send(copy);
        }
        self.0[0].send(i)
    }
}

/// Wakes the replica threads through their input queues, with at most one
/// wake-up queued at a time each. Holds the queues weakly, so that they still
/// disconnect once the server is gone.
pub(crate) struct Wakers {
    queues: Weak<Vec<smpsc::SyncSender<Input>>>,
    /// For each thread, whether a wake-up is queued, and the log write it
    /// waits for.
    threads: Vec<(AtomicBool, Awaited)>,
}

impl Wakers {
    pub(crate) fn new(queues: &Arc<Vec<smpsc::SyncSender<Input>>>) -> Wakers {
        Wakers {
            queues: Arc::downgrade(queues),
            threads: queues.iter().map(|_| Default::default()).collect(),
        }
    }

    /// Log writes up to `done` are durable: wake the threads that wait for one
    /// of them (E-0279), and thread 0, since maintaining the store waits for
    /// every range's log.
    pub(crate) fn durable(&self, done: u64) {
        self.wake(|i, awaited| i == 0 || awaited.reached(done));
    }

    pub(crate) fn wake_all(&self) {
        self.wake(|_, _| true);
    }

    fn wake(&self, which: impl Fn(usize, &Awaited) -> bool) {
        let Some(queues) = self.queues.upgrade() else {
            return;
        };
        for (i, (tx, (queued, awaited))) in queues.iter().zip(&self.threads).enumerate() {
            // A full queue means the thread runs anyway.
            if which(i, awaited)
                && !queued.swap(true, Ordering::AcqRel)
                && tx.try_send(Input::Persisted).is_err()
            {
                queued.store(false, Ordering::Release);
            }
        }
    }

    /// The thread took its wake-up from the queue.
    pub(crate) fn woken(&self, thread: usize) {
        self.threads[thread].0.store(false, Ordering::Release);
    }

    /// The first log write the thread waits for, if any. It must ask after
    /// this whether that is durable already ([`Awaited`]).
    pub(crate) fn wait_for(&self, thread: usize, job: Option<u64>) {
        self.threads[thread].1.set(job);
    }
}

impl Input {
    fn range(&self) -> Option<u32> {
        match self {
            Input::Raft(r, _) | Input::Peer(r, _) => Some(*r),
            Input::Write { range, .. } => Some(*range),
            Input::CreateKeyspace(r, ..)
            | Input::CreateIndex(r, ..)
            | Input::RegisterSession(r, ..)
            | Input::Nodes(r, ..)
            | Input::Read(r, _) => Some(*r),
            Input::Shutdown(_) | Input::Kill | Input::Persisted => None,
        }
    }

    /// What a client request was charged on admission; None for the rest.
    pub(crate) fn admitted_bytes(&self) -> Option<usize> {
        match self {
            Input::Write { bytes, .. } => Some(*bytes),
            Input::CreateKeyspace(..)
            | Input::CreateIndex(..)
            | Input::RegisterSession(..)
            | Input::Nodes(..)
            | Input::Read(..) => Some(SMALL_REQUEST),
            Input::Raft(..)
            | Input::Peer(..)
            | Input::Shutdown(_)
            | Input::Kill
            | Input::Persisted => None,
        }
    }
}

/// Wait until storage can take a write of `bytes` (R-LAT-4). A write may
/// wait at most half the time left before its deadline, leaving the other
/// half for its commit; one that would have to wait longer is rejected at
/// once with `Overloaded`, unexecuted, and takes no share of the rate.
/// Only the leader paces: a follower forwards nothing and answers
/// `NotLeader` without delay.
async fn pace(ctx: &Ctx, range: u32, bytes: usize, deadline: Instant) -> Result<(), Error> {
    if !ctx.leads(range) {
        return Ok(());
    }
    // A commit waits for a quorum, so writes go no faster than the slower
    // of this node's storage and the quorum's (T-022). The ranges share
    // the node's engine, and so one pacer, fed one debt for the node.
    let mut debt = ctx.storage_debt();
    // Invariant: no code panics while holding this lock.
    for slot in ctx.quorum_debt.iter() {
        if let Some(q) = *slot.lock().expect("debt lock poisoned")
            && q.pressure() > debt.pressure()
        {
            debt = q;
        }
    }
    let now = Instant::now();
    let left = deadline.saturating_duration_since(now).as_nanos() as u64;
    let (wait, backlog) = {
        let since = now.duration_since(ctx.epoch).as_nanos() as u64;
        // Invariant: no code panics while holding this lock.
        let mut pacer = ctx.pacer.lock().expect("pacer lock poisoned");
        let wait = pacer.admit(since, bytes as u64, debt, left / 2);
        (wait, pacer.backlog(since))
    };
    match wait {
        // The hint: when the writes admitted so far will have gone.
        None => {
            let ms = backlog.div_ceil(1_000_000).clamp(1, u32::MAX as u64) as u32;
            Err(ctx.gauges.refuse(Refused::Pacing, Some(ms)))
        }
        Some(0) => Ok(()),
        Some(w) => {
            let turn = tokio::time::sleep_until((now + Duration::from_nanos(w)).into());
            trace::wait(Stage::Pacing, turn).await;
            Ok(())
        }
    }
}

/// Whether a write waits its turn in the pacer (R-LAT-4). Of a
/// transaction across ranges only the prepare does, which carries its
/// data and holds no lock in this range yet: the steps after it release
/// locks, so holding them back would only make others wait longer.
fn is_paced(op: &BatchOp) -> bool {
    match op {
        BatchOp::Write(_) | BatchOp::Txn(_) => true,
        BatchOp::Cross(c) => matches!(c, CrossOp::Prepare { .. }),
    }
}

/// Run a write of `bytes` on this node's replica of `range`, once storage
/// can take it. Its bytes count against the node's budget while it waits.
pub(crate) async fn write(
    ctx: &Ctx,
    range: u32,
    op: BatchOp,
    origin: Option<zeta_core::Origin>,
    bytes: usize,
    deadline: Instant,
) -> Result<Reply, Error> {
    let held = Reserved::new(&ctx.admission, bytes)
        .ok_or_else(|| ctx.gauges.refuse(Refused::WaitingBytes, None))?;
    if is_paced(&op) {
        pace(ctx, range, bytes, deadline).await?;
    }
    let room = outcome_room(&op);
    // Encoded here, on this task, not on the replica thread, and freed here
    // too: the replica lets go of its clone before it answers (E-0283).
    let op = Prepared::new(op, origin);
    let (reply, waiting) = Waiting::new();
    let write = Input::Write {
        range,
        op: op.clone(),
        room,
        bytes,
        deadline,
        reply,
    };
    submit_reserved(ctx, write, held)?;
    let result = outcome(ctx, waiting, deadline).await;
    // Invariant: the replica lets go of a write before it answers. The errors
    // left out may mean that no answer came.
    assert!(
        op.is_last() || !matches!(result, Ok(_) | Err(Error::DeadlineExceeded)),
        "an answered write is still held"
    );
    result
}

/// Room for the outcomes of a transaction's operations, allocated by the task
/// that frees them with the reply. A single write's outcome needs none.
fn outcome_room(op: &BatchOp) -> Vec<WriteOutcome> {
    match op {
        BatchOp::Txn(t) | BatchOp::Cross(CrossOp::Prepare { part: t, .. }) => {
            Vec::with_capacity(t.ops.len())
        }
        BatchOp::Write(_) | BatchOp::Cross(_) => Vec::new(),
    }
}

/// Have the replica thread run anything else that changes the state.
pub(crate) async fn ask(
    ctx: &Ctx,
    deadline: Instant,
    input: impl FnOnce(ReplyTx) -> Input,
) -> Result<Reply, Error> {
    let (reply, waiting) = Waiting::new();
    submit(ctx, input(reply))?;
    outcome(ctx, waiting, deadline).await
}

/// Wait for a queued write's result, but not past the deadline. Once it
/// was queued it may be proposed and applied at any time, so giving up on
/// it means its outcome is unknown (R-API-5): never `DeadlineExceeded`,
/// which promises it was not executed.
async fn outcome(ctx: &Ctx, waiting: Waiting, deadline: Instant) -> Result<Reply, Error> {
    let answer = waiting.answer(deadline).await;
    let result = answer.ok_or_else(unknown_outcome)?;
    match result {
        // The replica refuses what it cannot add to the log.
        Err(Error::Overloaded { retry_after_ms }) => {
            Err(ctx.gauges.refuse(Refused::Replication, retry_after_ms))
        }
        r => r,
    }
}

/// Queue a client request for the replica thread, if admission allows.
pub(crate) fn submit(ctx: &Ctx, i: Input) -> Result<(), Error> {
    let bytes = i
        .admitted_bytes()
        .expect("only client requests are submitted");
    ctx.admission
        .admit(ctx.cfg.input_queue, bytes)
        .map_err(|full| ctx.gauges.refuse(full, None))?;
    send_admitted(ctx, i, bytes)
}

/// Queue a paced write whose bytes `r` holds already.
fn submit_reserved(ctx: &Ctx, i: Input, r: Reserved<'_>) -> Result<(), Error> {
    debug_assert_eq!(i.admitted_bytes(), Some(r.bytes));
    if !ctx.admission.admit_reserved(ctx.cfg.input_queue) {
        return Err(ctx.gauges.refuse(Refused::Queue, None));
    }
    // Queued or not, `send_admitted` owns the bytes now.
    std::mem::forget(r);
    let bytes = i
        .admitted_bytes()
        .expect("only client requests are submitted");
    send_admitted(ctx, i, bytes)
}

/// Send an admitted request to the replica thread, which releases its
/// admission once it takes it; released here if it cannot be sent.
fn send_admitted(ctx: &Ctx, i: Input, bytes: usize) -> Result<(), Error> {
    ctx.input.try_send(i).map_err(|e| {
        ctx.admission.release(bytes);
        match e {
            // Cannot happen while admission holds (Raft has its own room),
            // but overload is the honest answer if it does.
            smpsc::TrySendError::Full(_) => ctx.gauges.refuse(Refused::Queue, None),
            // The node is stopping: nothing was executed, so retrying
            // elsewhere is safe.
            smpsc::TrySendError::Disconnected(_) => Error::NotLeader { leader: None },
        }
    })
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
        let a = Admission::new(256 << 20);
        let half = 128 << 20;
        let one = Reserved::new(&a, half).unwrap();
        let two = Reserved::new(&a, half).unwrap();
        assert!(Reserved::new(&a, 1).is_none(), "the budget is full");
        let read = a.admit(10, 1);
        assert!(matches!(read, Err(Refused::WaitingBytes)), "nor a read");
        let full = a.admit(0, 1);
        assert!(matches!(full, Err(Refused::Queue)), "no place at all");
        assert_eq!(a.count.load(Ordering::Relaxed), 0, "no queue places held");
        drop(one);
        // The other is queued, and the replica thread takes it.
        assert!(a.admit_reserved(10));
        std::mem::forget(two);
        a.release(half);
        assert_eq!(a.bytes.load(Ordering::Relaxed), 0);
        assert_eq!(a.count.load(Ordering::Relaxed), 0);
    }

    /// A log write that became durable wakes the threads that wait for it and
    /// the one that maintains the store; a schema change wakes them all; and
    /// none has more than one wake-up queued.
    #[test]
    fn only_the_threads_concerned_are_woken() {
        let (txs, rxs): (Vec<_>, Vec<_>) = (0..4).map(|_| smpsc::sync_channel(9)).unzip();
        let txs = Arc::new(txs);
        let w = Wakers::new(&txs);
        let woken = || -> Vec<usize> {
            let mut got = Vec::new();
            for (i, rx) in rxs.iter().enumerate() {
                for _ in rx.try_iter() {
                    w.woken(i);
                    got.push(i);
                }
            }
            got
        };
        w.wait_for(1, Some(7));
        w.wait_for(2, Some(8));
        w.durable(6);
        assert_eq!(woken(), [0]);
        w.durable(7);
        w.durable(7);
        assert_eq!(woken(), [0, 1]);
        w.wait_for(1, None);
        w.durable(8);
        assert_eq!(woken(), [0, 2]);
        w.wake_all();
        w.wake_all();
        assert_eq!(woken(), [0, 1, 2, 3]);
        // The log failed: no thread may miss it.
        w.durable(u64::MAX);
        assert_eq!(woken(), [0, 1, 2, 3]);
        // They do not keep the queues of a server that is gone open.
        drop(txs);
        w.wake_all();
        assert!(matches!(
            rxs[0].try_recv(),
            Err(smpsc::TryRecvError::Disconnected)
        ));
    }

    /// A transaction's outcomes reach its task in the memory it made for
    /// them, unless they do not fit.
    // spec: R-EXEC-2
    #[test]
    fn outcomes_come_back_in_the_tasks_own_memory() {
        let outcomes = vec![
            WriteOutcome::Written { version: 3 },
            WriteOutcome::Deleted { existed: true },
        ];
        let del = zeta_core::WriteOp::Delete {
            keyspace: "k".into(),
            pk: zeta_core::tuple![1u64],
            cond: None,
        };
        let part = zeta_core::Txn {
            conditions: vec![],
            ops: vec![del; 2],
        };
        let txn = BatchOp::Txn(part.clone());
        let prepare = BatchOp::Cross(CrossOp::Prepare {
            id: 1,
            anchor: 0,
            age: 0,
            part,
            participants: vec![],
        });
        let committed = Reply::Txn(TxnOutcome::Committed(outcomes.clone()));
        let prepared = Reply::Cross(CrossOutcome::Prepared {
            outcomes: outcomes.clone(),
            participants: vec![],
            ts: 1,
            until_ms: 2,
        });
        let at = |r: &Result<Reply, Error>| match r {
            Ok(Reply::Txn(TxnOutcome::Committed(o))) => o.as_ptr(),
            Ok(Reply::Cross(CrossOutcome::Prepared { outcomes, .. })) => outcomes.as_ptr(),
            r => panic!("{r:?}"),
        };
        let now = Instant::now();
        let times = Times {
            taken: now,
            committed: now,
            applied: now,
        };
        for (op, reply) in [(txn, committed), (prepare, prepared)] {
            let room = outcome_room(&op);
            let own = room.as_ptr();
            let got = Answer::new(Ok(reply.clone()), times, room);
            assert_eq!(got.result, Ok(reply.clone()));
            assert_eq!(at(&got.result), own);

            let result = Ok(reply.clone());
            let as_was = at(&result);
            let got = Answer::new(result, times, Vec::new());
            assert_eq!(got.result, Ok(reply));
            assert_eq!(at(&got.result), as_was);

            // Not needed, it goes back as it is.
            let room = outcome_room(&op);
            let own = room.as_ptr();
            let got = Answer::refused(Error::DeadlineExceeded, now, room);
            assert_eq!(got._room.as_ptr(), own);
        }
    }

    /// A request went through the queue also if the replica thread took it, or
    /// even answered it, before the task that sent it ran again.
    // spec: R-OBS-4
    #[tokio::test]
    async fn a_request_taken_at_once_counts_as_queued() {
        const MS: Duration = Duration::from_millis(1);
        let (reply, waiting) = Waiting::new();
        std::thread::sleep(MS);
        let taken = Instant::now();
        let answer = Answer {
            result: Err(Error::DeadlineExceeded),
            times: Times {
                taken,
                committed: taken + MS,
                applied: taken + 2 * MS,
            },
            _room: Vec::new(),
        };
        assert!(reply.send(answer).is_ok());
        let metrics = crate::metrics::Metrics::default();
        let wait = waiting.answer(Instant::now() + 1000 * MS);
        let (r, done) = trace::follow(&metrics, trace::Trace::default(), wait).await;
        assert_eq!(r.unwrap().err(), Some(Error::DeadlineExceeded));
        let stages: Vec<_> = done.spent.stages().collect();
        let [(queue, waited), rest @ ..] = &stages[..] else {
            panic!("no stages")
        };
        assert_eq!(*queue, Stage::Queue as usize);
        assert!(*waited >= MS, "{waited:?}");
        assert_eq!(
            rest,
            [(Stage::Commit as usize, MS), (Stage::Apply as usize, MS)]
        );
    }
}
