//! The replica threads' input queues, and what a request goes through to
//! enter one: admission (R-LAT-2) and, for writes, pacing (R-LAT-4).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak, mpsc as smpsc};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use zeta_core::{BatchOp, CrossOp, Error, IndexDef};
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
    pub(crate) result: Result<Reply, Error>,
    pub(crate) times: Times,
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
    /// To a request refused as soon as the thread took it.
    pub(crate) fn refused(e: Error, taken: Instant) -> Answer {
        Answer {
            result: Err(e),
            times: Times {
                taken,
                committed: taken,
                applied: taken,
            },
        }
    }
}

/// The task's end of a request to a replica thread. It is made before the
/// request is queued, so that its wait counts from then: the thread can take
/// the request before the task runs again.
pub(crate) struct Waiting {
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
            Ok(Ok(Answer { result, times: t })) => {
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
    /// that received it.
    Write {
        range: u32,
        op: Prepared,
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
    /// of them (E-0279), and thread 0, which maintains the store: other
    /// threads' writes may have filled the memtable, and it would not look
    /// before its next tick.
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
    let since = now.duration_since(ctx.epoch).as_nanos() as u64;
    match ctx.pacer.admit(since, bytes as u64, debt, left / 2) {
        // The hint: when the writes admitted so far will have gone.
        None => {
            let ms = ctx
                .pacer
                .backlog(since)
                .div_ceil(1_000_000)
                .clamp(1, u32::MAX as u64) as u32;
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
    let queued = enqueue(ctx, range, op, origin, bytes, deadline).await?;
    outcome(ctx, queued, deadline).await
}

/// The first half of [`write`]: whatever is queued for `range` after this
/// lands behind it in the log. The second is [`outcome`].
pub(crate) async fn enqueue(
    ctx: &Ctx,
    range: u32,
    op: BatchOp,
    origin: Option<zeta_core::Origin>,
    bytes: usize,
    deadline: Instant,
) -> Result<Waiting, Error> {
    let held = Reserved::new(&ctx.admission, bytes)
        .ok_or_else(|| ctx.gauges.refuse(Refused::WaitingBytes, None))?;
    if is_paced(&op) {
        pace(ctx, range, bytes, deadline).await?;
    }
    // Encoded here, on this task, not on the replica thread.
    let op = Prepared::new(op, origin);
    let (reply, waiting) = Waiting::new();
    let write = Input::Write {
        range,
        op,
        bytes,
        deadline,
        reply,
    };
    submit_reserved(ctx, write, held)?;
    Ok(waiting)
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
pub(crate) async fn outcome(
    ctx: &Ctx,
    waiting: Waiting,
    deadline: Instant,
) -> Result<Reply, Error> {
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

    /// While storage is behind, a write that could not commit by its deadline
    /// is refused well before it, told when to come back, and never executed;
    /// those already waiting their turn are still committed.
    ///
    /// Storage is behind because the test starts a compaction and holds it.
    /// Only one runs in the background, so runs pile up in level 0. Tiny memtables under full load would
    /// do as well, but not every time.
    // spec: R-LAT-4, R-LAT-2, R-API-5
    #[tokio::test(flavor = "multi_thread")]
    async fn a_write_paced_past_its_deadline_is_refused_early_and_never_executed() {
        use zeta_client::raw::Client;
        use zeta_core::tuple;
        const TIMEOUT: Duration = Duration::from_secs(1);
        const WRITERS: u64 = 256;
        const ENOUGH: u64 = 200;
        let name = format!("zeta-paced-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let mut cfg = crate::Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            data: dir.clone(),
            tick: Duration::from_millis(10),
            ranges: 1,
            ..crate::Config::default()
        };
        // A run for each 256 KiB written.
        cfg.tuning.checkpoint_bytes = 256 << 10;
        let server = crate::Server::start(cfg).await.unwrap();
        let ctx = server.ctx.clone();
        let c = Client::connect(server.addr).await.unwrap();
        c.create_keyspace("k", &[]).await.unwrap();

        // The storage threads compact as well, so be there first; if not,
        // the next compaction will do.
        let engine = ctx.dbs[0].engine().clone();
        let (release, released) = smpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            while released.try_recv() == Err(smpsc::TryRecvError::Empty) {
                if let Some(_held) = engine.start_compaction().unwrap() {
                    let _ = released.recv();
                    return;
                }
                std::thread::yield_now();
            }
        });

        // Every writer goes on, whatever became of its last write.
        let refused = |ctx: &Ctx| {
            let mut all = ctx.gauges.refusals();
            all.find(|(why, _)| *why == "pacing").unwrap().1
        };
        let ends = Instant::now() + Duration::from_secs(60);
        let mut writers = tokio::task::JoinSet::new();
        for w in 0..WRITERS {
            let (c, ctx) = (c.with_timeout(TIMEOUT), ctx.clone());
            writers.spawn(async move {
                let mut done = Vec::new();
                while refused(&ctx) < ENOUGH && Instant::now() < ends {
                    let pk = tuple![w, done.len() as u64];
                    let began = Instant::now();
                    let r = c.put("k", pk.clone(), vec![1; 16 << 10]).await;
                    done.push((pk, r, began, Instant::now()));
                }
                done
            });
        }
        let done = writers.join_all().await.concat();
        let runs = ctx.storage_debt().l0_runs;
        assert!(refused(&ctx) >= ENOUGH, "too few refused with {runs} runs");
        drop(release);
        holder.join().unwrap();

        // Once every write is over, so that none can still be executed.
        let is_refusal = |r: &Result<_, Error>| matches!(r, Err(Error::Overloaded { .. }));
        let refusals = done.iter().filter(|(_, r, ..)| is_refusal(r));
        let first = refusals.map(|(.., end)| *end).min();
        let first = first.expect("no client heard of a refusal");
        let mut written_after = 0;
        for (pk, r, began, end) in done {
            let stored = c.get("k", &pk).await.unwrap().is_some();
            match r {
                Ok(_) => {
                    assert!(stored, "{pk:?} is lost");
                    written_after += (end > first) as u32;
                }
                Err(Error::Overloaded { retry_after_ms }) => {
                    assert!(!stored, "{pk:?} was refused and executed");
                    let took = end - began;
                    assert!(took < TIMEOUT / 2, "{pk:?} was refused after {took:?}");
                    assert!(retry_after_ms.is_some(), "no hint when to retry");
                }
                Err(Error::DeadlineExceeded) => assert!(!stored, "{pk:?}"),
                Err(Error::UnknownOutcome(_)) => {}
                Err(e) => panic!("{e}"),
            }
        }
        assert!(
            written_after > 0,
            "nothing was written once writes were refused"
        );
        drop(server);
        let _ = std::fs::remove_dir_all(dir);
    }
}
