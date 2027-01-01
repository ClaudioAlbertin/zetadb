//! The replica threads' input queues, and what a request goes through to
//! enter one. The way of a write, admission (R-LAT-2) and pacing (R-LAT-4)
//! are in [`zeta_replica::intake`], which the simulator runs too; here are its
//! clock, timers and queue in a server.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak, mpsc as smpsc};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use zeta_core::lsm::pace::{Debt, Pacer};
use zeta_core::{Error, IndexDef};
use zeta_proto::{ipb, pb};
use zeta_replica::Reply;
use zeta_replica::intake::{self, Admission, Limit, NotSent, Reserved, Shell};
use zeta_replica::order::{Message, Names};
use zeta_replica::raft::prelude::Message as RaftMessage;

use crate::ctx::Ctx;
use crate::logwriter::Awaited;
use crate::metrics::Refused;
use crate::trace::{self, Stage};

/// Room in the input queue that only Raft messages can use.
pub(crate) const RAFT_HEADROOM: usize = 4096;

/// What a write is charged against the budget for bytes besides what it
/// carries.
pub(crate) const WRITE_COST: usize = 64;

/// Charge for a request whose size is not tracked.
const SMALL_REQUEST: usize = 64;

/// A client request counted against the node's limit (`Ctx::requests`),
/// released when the request ends, even by a panic.
pub(crate) struct Working {
    ctx: Arc<Ctx>,
    /// What it holds of the budget for the bytes of writes.
    bytes: usize,
}

impl Working {
    pub(crate) fn take(ctx: &Arc<Ctx>) -> Option<Working> {
        if ctx.requests.fetch_add(1, Ordering::AcqRel) >= ctx.cfg.input_queue {
            ctx.requests.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        let ctx = ctx.clone();
        Some(Working { ctx, bytes: 0 })
    }

    pub(crate) fn ctx(&self) -> &Arc<Ctx> {
        &self.ctx
    }

    /// Hold this until the request ends.
    pub(crate) fn hold(&mut self, bytes: Reserved<'_>) {
        self.bytes += bytes.keep();
    }

    /// Give back what it held of the budget, before it is admitted again.
    pub(crate) fn let_go(&mut self) {
        let bytes = std::mem::take(&mut self.bytes);
        if bytes > 0 {
            self.ctx.admission.give_back(bytes);
        }
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        self.ctx.requests.fetch_sub(1, Ordering::AcqRel);
        self.let_go();
    }
}

/// Where a request's result goes.
pub(crate) type ReplyTx = oneshot::Sender<Answer>;

/// How many requests a thread outside the runtime wakes itself.
const WAKE_HERE: usize = 2;

/// Answer waiting requests from a thread outside the runtime. To wake one from
/// there takes a lock that all of the runtime's threads share, so more than a
/// few are left to a task: it wakes them from inside, mostly without that lock.
/// `all` is what one log entry or one pass over a group has answers to.
pub(crate) fn answer_all<T: Send + 'static>(all: Vec<T>, answer: impl Fn(T) + Send + 'static) {
    if all.len() <= WAKE_HERE {
        all.into_iter().for_each(answer);
    } else {
        tokio::spawn(async move { all.into_iter().for_each(answer) });
    }
}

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

/// The task's end of a request that a replica thread was sent: a future of
/// its result, `None` if the thread dropped the request. What the request
/// waited for is added to its stages once it is answered, or given up.
pub(crate) struct Waiting {
    rx: oneshot::Receiver<Answer>,
    queued: Instant,
    answered: bool,
}

impl Waiting {
    /// Send a request with `send`. Its wait counts from before that: the
    /// thread can take the request before the task runs again.
    fn after(send: impl FnOnce(ReplyTx) -> Result<(), NotSent>) -> Result<Waiting, NotSent> {
        let (reply, rx) = oneshot::channel();
        let queued = Instant::now();
        send(reply)?;
        Ok(Waiting {
            rx,
            queued,
            answered: false,
        })
    }
}

impl Future for Waiting {
    type Output = Option<Result<Reply, Error>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Ok(Answer { result, times: t }) = ready!(Pin::new(&mut self.rx).poll(cx)) else {
            return Poll::Ready(None);
        };
        self.answered = true;
        let queued = self.queued;
        let took = |from: Instant, to: Instant| to.saturating_duration_since(from);
        trace::spent(Stage::Queue, queued, took(queued, t.taken));
        trace::spent(Stage::Commit, t.taken, took(t.taken, t.committed));
        let committed = t.committed.max(t.taken);
        trace::spent(Stage::Apply, committed, took(committed, t.applied));
        Poll::Ready(Some(result))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if !self.answered {
            // What it still waited for is not known: a majority, most likely.
            trace::spent(Stage::Commit, self.queued, self.queued.elapsed());
        }
    }
}

/// Whether a transaction is still to be run once a replica thread gets to it.
pub(crate) struct Turn {
    deadline: Instant,
    /// When a thread took a part of it; `None` if it was given up before.
    taken: OnceLock<Option<Instant>>,
    /// Whether a part went to another node, which does not say whether it took it.
    away: AtomicBool,
}

impl Turn {
    pub(crate) fn new(deadline: Instant) -> Arc<Turn> {
        Arc::new(Turn {
            deadline,
            taken: OnceLock::new(),
            away: AtomicBool::new(false),
        })
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the thread that has it now may run it: past its deadline it is
    /// dropped (R-API-3).
    pub(crate) fn take(&self) -> bool {
        let now = Instant::now();
        let now = (now < self.deadline).then_some(now);
        now.is_some() && self.taken.get_or_init(|| now).is_some()
    }

    /// A part goes to another node.
    pub(crate) fn sent_away(&self) {
        self.away.store(true, Ordering::SeqCst);
    }

    /// Nobody waits for it any more. Whether no thread took any of it, nor will,
    /// here or elsewhere.
    pub(crate) fn give_up(&self) -> bool {
        self.taken.get_or_init(|| None).is_none() && !self.away.load(Ordering::SeqCst)
    }

    pub(crate) fn taken(&self) -> Option<Instant> {
        self.taken.get().copied().flatten()
    }
}

/// Input for the replica thread. Everything but the node-wide ones names
/// its group.
pub(crate) enum Input {
    Raft(u32, RaftMessage),
    Peer(u32, ipb::PeerMessage),
    CreateKeyspace(u32, String, Vec<IndexDef>, bool, String, ReplyTx),
    CreateIndex(u32, String, IndexDef, ReplyTx),
    /// Register a client session of a shard (R-API-6).
    RegisterSession(u32, u32, u128, ReplyTx),
    /// Change the meta group's table of nodes (R-REPL-4b).
    Nodes(u32, pb::NodesRequest, ReplyTx),
    /// Have the shard of a keyspace go to this other group.
    SendShard(u32, String, u32, ReplyTx),
    Read(u32, oneshot::Sender<Result<(), Error>>),
    /// For the ordered group.
    Order(u32, Vec<Message>),
    /// The same of a part of a transaction, from where a client sent it.
    Part(u32, Message, Arc<Turn>),
    /// When a strong read of an ordered group may read, of these records or,
    /// with none given, of all: as of which timestamp.
    OrderRead(
        u32,
        Option<Names>,
        Option<u64>,
        oneshot::Sender<Result<u64, Error>>,
    ),
    /// Answered once this node's replica of a group has all that a strong read
    /// at this timestamp may see, for which it has to have applied the log up
    /// to this index ([`zeta_replica::replica::Replica::caught_up`]).
    CatchUp(u32, u64, u64, oneshot::Sender<()>),
    /// Log what other replicas wait for ([`zeta_replica::order::Group::tell`]).
    Tell(u32),
    /// Hand off leadership (R-HA-4), then stop; acknowledged when done.
    Shutdown(smpsc::Sender<()>),
    /// Stop at once, as in a crash.
    Kill,
    /// A wake-up ([`Wakers`]): log writes became durable, or there is a schema
    /// change to install, or a group gave another one a shard.
    Persisted,
}

/// The replica threads' input queues; group `r` is driven by thread
/// `r % len` (R-PERF-4).
#[derive(Clone)]
pub(crate) struct Router(pub(crate) Vec<smpsc::SyncSender<Input>>);

impl Router {
    // The channel's own error, which hands the input back; boxing it
    // would allocate on every refused send.
    #[allow(clippy::result_large_err)]
    pub(crate) fn try_send(&self, i: Input) -> Result<(), smpsc::TrySendError<Input>> {
        let n = self.0.len() as u32;
        match i.group() {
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

    /// Send it to the thread of its group. Dropped if that is full.
    pub(crate) fn send(&self, i: Input) {
        if let Some(q) = self.queues.upgrade()
            && let Some(r) = i.group()
        {
            let _ = q[r as usize % q.len()].try_send(i);
        }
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
    fn group(&self) -> Option<u32> {
        match self {
            Input::Raft(r, _) | Input::Peer(r, _) => Some(*r),
            Input::Order(r, _) | Input::Part(r, ..) | Input::OrderRead(r, ..) => Some(*r),
            Input::CatchUp(r, ..) | Input::Tell(r) => Some(*r),
            Input::CreateKeyspace(r, ..)
            | Input::CreateIndex(r, ..)
            | Input::RegisterSession(r, ..)
            | Input::Nodes(r, ..)
            | Input::SendShard(r, ..)
            | Input::Read(r, _) => Some(*r),
            Input::Shutdown(_) | Input::Kill | Input::Persisted => None,
        }
    }

    /// What a client request was charged on admission; None for the rest.
    pub(crate) fn admitted_bytes(&self) -> Option<usize> {
        match self {
            Input::CreateKeyspace(..)
            | Input::CreateIndex(..)
            | Input::RegisterSession(..)
            | Input::Nodes(..)
            | Input::SendShard(..)
            | Input::OrderRead(..)
            | Input::CatchUp(..)
            | Input::Tell(_)
            | Input::Read(..) => Some(SMALL_REQUEST),
            Input::Raft(..)
            | Input::Order(..)
            | Input::Part(..)
            | Input::Peer(..)
            | Input::Shutdown(_)
            | Input::Kill
            | Input::Persisted => None,
        }
    }
}

impl Shell for Ctx {
    type Answer = Waiting;

    fn now(&self) -> u64 {
        self.started_ns()
    }

    fn sleep_until(&self, at: u64) -> impl Future<Output = ()> + Send {
        tokio::time::sleep_until((self.epoch + Duration::from_nanos(at)).into())
    }

    fn pacing<T>(&self, f: impl Future<Output = T> + Send) -> impl Future<Output = T> + Send {
        trace::wait(Stage::Pacing, f)
    }

    fn leads(&self, group: u32) -> bool {
        Ctx::leads(self, group)
    }

    fn debt(&self) -> Debt {
        let mut debt = self.storage_debt();
        // Invariant: no code panics while holding this lock.
        for slot in self.quorum_debt.iter() {
            if let Some(q) = *slot.lock().expect("debt lock poisoned")
                && q.pressure() > debt.pressure()
            {
                debt = q;
            }
        }
        debt
    }

    fn pacer(&self) -> &Pacer {
        &self.pacer
    }

    fn admission(&self) -> &Admission {
        &self.admission
    }

    fn refuse(&self, limit: Limit, retry_after_ms: Option<u32>) -> Error {
        let why = match limit {
            Limit::Queue => Refused::Queue,
            Limit::WaitingBytes => Refused::WaitingBytes,
            Limit::Pacing => Refused::Pacing,
            Limit::Replication => Refused::Replication,
        };
        self.gauges.refuse(why, retry_after_ms)
    }
}

/// Wait for the result of what was queued ([`intake::outcome`]).
pub(crate) async fn outcome(
    ctx: &Ctx,
    waiting: Waiting,
    deadline: Instant,
) -> Result<Reply, Error> {
    intake::outcome(ctx, waiting, ctx.since_epoch(deadline)).await
}

/// Have the replica thread run anything else that changes the state.
pub(crate) async fn ask(
    ctx: &Ctx,
    deadline: Instant,
    input: impl FnOnce(ReplyTx) -> Input,
) -> Result<Reply, Error> {
    let answer = intake::submit(ctx, SMALL_REQUEST, || {
        Waiting::after(|reply| send_small(ctx, input(reply)))
    })?;
    outcome(ctx, answer, deadline).await
}

/// Queue a client request for the replica thread, if admission allows.
pub(crate) fn submit(ctx: &Ctx, i: Input) -> Result<(), Error> {
    intake::submit(ctx, SMALL_REQUEST, || send_small(ctx, i))
}

/// Send a request that was charged [`SMALL_REQUEST`].
fn send_small(ctx: &Ctx, i: Input) -> Result<(), NotSent> {
    // Invariant: the replica thread releases exactly what was charged.
    assert_eq!(i.admitted_bytes(), Some(SMALL_REQUEST));
    send(ctx, i)
}

/// Send an admitted request to the replica thread.
fn send(ctx: &Ctx, i: Input) -> Result<(), NotSent> {
    ctx.input.try_send(i).map_err(|e| match e {
        smpsc::TrySendError::Full(_) => NotSent::Full,
        smpsc::TrySendError::Disconnected(_) => NotSent::Stopped,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A transaction that waited for a thread until its deadline is not run,
    /// and whoever sent it learns that for sure, unless a thread has it.
    // spec: R-API-3, R-API-5
    #[test]
    fn nothing_is_run_past_its_deadline() {
        let late = Turn::new(Instant::now());
        assert!(!late.take());
        assert!(late.give_up() && late.taken().is_none());
        let soon = || Turn::new(Instant::now() + Duration::from_secs(60));
        let turn = soon();
        assert!(turn.take() && turn.take());
        assert!(!turn.give_up() && turn.taken().is_some());
        let turn = soon();
        assert!(turn.give_up());
        assert!(!turn.take());
        // Another node may have run it.
        let turn = soon();
        turn.sent_away();
        assert!(!turn.give_up() && turn.taken().is_none());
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
        let waiting = Waiting::after(|reply| {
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
            Ok(())
        });
        let metrics = crate::metrics::Metrics::default();
        let (r, done) = trace::follow(&metrics, trace::Trace::default(), waiting.unwrap()).await;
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

    /// A request that is given up, or dropped by its replica thread, spent its
    /// time waiting for its commit, as far as anyone knows.
    // spec: R-OBS-4
    #[tokio::test]
    async fn a_request_never_answered_waited_for_its_commit() {
        const MS: Duration = Duration::from_millis(1);
        for dropped in [false, true] {
            let mut held = None;
            let waiting = Waiting::after(|reply| {
                held = Some(reply);
                Ok(())
            });
            let waiting = waiting.unwrap();
            let run = async {
                tokio::time::sleep(2 * MS).await;
                if dropped {
                    held = None;
                }
                tokio::time::timeout(MS, waiting).await.ok().flatten()
            };
            let metrics = crate::metrics::Metrics::default();
            let (r, done) = trace::follow(&metrics, trace::Trace::default(), run).await;
            assert_eq!(r, None);
            let stages: Vec<_> = done.spent.stages().collect();
            let [(stage, waited)] = stages[..] else {
                panic!("{stages:?}")
            };
            assert_eq!(stage, Stage::Commit as usize);
            assert!(waited >= 2 * MS, "{waited:?}");
            assert_eq!(held.is_none(), dropped);
        }
    }

    /// While storage is behind, a write that could not commit by its deadline
    /// is refused well before it, told when to come back, and never executed: at
    /// once, or when its turn has not come after half of its time. Others whose turn
    /// comes are still committed.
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
            groups: 1,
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
                    let most = TIMEOUT * 3 / 4;
                    assert!(took < most, "{pk:?} was refused after {took:?}");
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
