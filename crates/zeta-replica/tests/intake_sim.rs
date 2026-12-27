//! Deterministic simulation of a write's way into a cluster and back: the
//! server's own code for admission, pacing, the queue and the deadline
//! ([`zeta_replica::intake`]), between clients in a hurry and three real
//! replicas over the real storage engine.
//!
//! Every write is a task that the simulation polls by hand, some time after
//! it is woken, as on a busy runtime. Storage falls behind for spells, so
//! that writes are paced; replica threads stall, so that writes grow old in
//! the queue; leaders are cut off or hand over, and in some runs a node stops
//! for good. Clients give up at any point.
//!
//! What is checked:
//! - a write answered `Ok` is in every replica in the end, and one refused, by
//!   whatever error but an unknown outcome, is in none (R-API-5);
//! - no task gives up before its deadline or, once it runs, waits past it, and
//!   a result that is there by then is not thrown away;
//! - a write waits in the pacer for at most half its time, and one that
//!   pacing refuses is refused at once, with a hint (R-LAT-4, R-LAT-2);
//! - at every moment the admission budget is exactly what is queued or waits
//!   in the pacer (R-LAT-2).
//!
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many
//! seeds.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use tokio::sync::oneshot;
use zeta_core::hlc::Hlc;
use zeta_core::lsm::pace::{Debt, Pacer};
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;
use zeta_proto::ipb;
use zeta_replica::intake::{self, Admission, Limit, NotSent, Shell, Unordered};
use zeta_replica::log::{LogJob, LogWriter};
use zeta_replica::membership::founding_members;
use zeta_replica::raft::prelude::Message;
use zeta_replica::store::Store;
use zeta_replica::*;

const NODES: u64 = 3;
const RANGE: u32 = 0;
const KS: &str = "k";
const MS: u64 = 1_000_000;
const TICK: u64 = 10 * MS;
/// What a node takes at once: little, so that every limit is met.
const MAX_QUEUED: usize = 12;
const MAX_BYTES: usize = 48 << 10;
const MAX_VALUE: u64 = 6 << 10;

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|s| s.parse().ok())
}

fn seeds(n: u64) -> Vec<u64> {
    let base = env("ZETA_SEED_BASE").unwrap_or(0);
    let count = n * env("ZETA_TEST_SCALE").unwrap_or(1);
    env("ZETA_SEED").map_or_else(|| (base..base + count).collect(), |s| vec![s])
}

/// Log writes completed at moments the simulation picks.
#[derive(Default)]
struct QueueWriter {
    jobs: Mutex<VecDeque<LogJob>>,
    done: AtomicU64,
}

impl QueueWriter {
    fn run_one(&self) -> bool {
        let Some(job) = self.jobs.lock().unwrap().pop_front() else {
            return false;
        };
        job.write().unwrap();
        job.file.sync_data().unwrap();
        self.done.store(job.number, Ordering::Release);
        true
    }
}

impl LogWriter for QueueWriter {
    fn submit(&self, job: LogJob) -> std::io::Result<()> {
        self.jobs.lock().unwrap().push_back(job);
        Ok(())
    }
    fn wait_all(&self) -> std::io::Result<()> {
        while self.run_one() {}
        Ok(())
    }
    fn wait_for(&self, job: u64) -> std::io::Result<()> {
        while self.completed()? < job {
            assert!(self.run_one(), "log job {job} was never submitted");
        }
        Ok(())
    }
    fn completed(&self) -> std::io::Result<u64> {
        Ok(self.done.load(Ordering::Acquire))
    }
}

/// The simulated time, in nanoseconds, and who waits for it.
#[derive(Default)]
struct Clock {
    now: AtomicU64,
    timers: Mutex<Vec<(u64, Waker)>>,
}

impl Clock {
    fn now(&self) -> u64 {
        self.now.load(Ordering::Relaxed)
    }

    fn advance(&self, by: u64) {
        let now = self.now.fetch_add(by, Ordering::Relaxed) + by;
        self.timers.lock().unwrap().retain(|(at, waker)| {
            if *at <= now {
                waker.wake_by_ref();
            }
            *at > now
        });
    }
}

struct Sleep<'a>(&'a Clock, u64);

impl Future for Sleep<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.1 <= self.0.now() {
            return Poll::Ready(());
        }
        let timer = (self.1, cx.waker().clone());
        self.0.timers.lock().unwrap().push(timer);
        Poll::Pending
    }
}

type Outcome = Result<Reply, Error>;
type Stats = BTreeMap<&'static str, u64>;
type Queue = VecDeque<(intake::Write, oneshot::Sender<Outcome>)>;

fn count(stats: &Mutex<Stats>, what: &'static str) {
    *stats.lock().unwrap().entry(what).or_default() += 1;
}

/// What a node's tasks share, as the server's `Ctx`.
struct Host {
    clock: Arc<Clock>,
    leads: AtomicBool,
    debt: Mutex<Debt>,
    pacer: Pacer,
    admission: Admission,
    /// `None` once the node has stopped.
    queue: Mutex<Option<Queue>>,
    /// The turn in the pacer that the task being polled began to wait for.
    turn: Mutex<Option<u64>>,
    stats: Mutex<Stats>,
}

/// What a task was told of its write.
#[derive(Default)]
struct Told {
    /// Something, if only that the node stopped.
    any: AtomicBool,
    /// How it ended, though its deadline had passed when the task looked.
    late: AtomicBool,
}

struct Answer {
    rx: oneshot::Receiver<Outcome>,
    clock: Arc<Clock>,
    deadline: u64,
    told: Arc<Told>,
}

impl Future for Answer {
    type Output = Option<Outcome>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let r = Pin::new(&mut self.rx).poll(cx);
        // A replica that lost sight of a write says itself that its outcome
        // is unknown.
        let ended = matches!(&r, Poll::Ready(Ok(r)) if !matches!(r, Err(Error::Unavailable(_))));
        let late = ended && self.deadline <= self.clock.now();
        self.told.late.fetch_or(late, Ordering::Relaxed);
        self.told.any.fetch_or(r.is_ready(), Ordering::Relaxed);
        r.map(Result::ok)
    }
}

/// A host as one task sees it.
struct Seen {
    host: Arc<Host>,
    deadline: u64,
    told: Arc<Told>,
}

impl Shell for Seen {
    type Answer = Answer;

    fn now(&self) -> u64 {
        self.host.clock.now()
    }

    fn sleep_until(&self, at: u64) -> impl Future<Output = ()> + Send {
        Sleep(&self.host.clock, at)
    }

    fn wait_turn(&self, at: u64) -> impl Future<Output = ()> + Send {
        *self.host.turn.lock().unwrap() = Some(at);
        self.sleep_until(at)
    }

    fn leads(&self, range: u32) -> bool {
        assert_eq!(range, RANGE);
        self.host.leads.load(Ordering::Relaxed)
    }

    fn debt(&self) -> Debt {
        *self.host.debt.lock().unwrap()
    }

    fn pacer(&self) -> &Pacer {
        &self.host.pacer
    }

    fn admission(&self) -> &Admission {
        &self.host.admission
    }

    fn refuse(&self, limit: Limit, retry_after_ms: Option<u32>) -> Error {
        let what = match limit {
            Limit::Queue => "refused: queue",
            Limit::WaitingBytes => "refused: bytes",
            Limit::Pacing => "refused: pacing",
            Limit::Replication => "refused: replication",
        };
        count(&self.host.stats, what);
        assert_eq!(retry_after_ms.is_some(), limit == Limit::Pacing);
        Error::Overloaded { retry_after_ms }
    }
}

impl Unordered for Seen {
    fn send(&self, w: intake::Write) -> Result<Answer, NotSent> {
        assert_eq!(w.deadline, self.deadline, "not its client's deadline");
        let mut queue = self.host.queue.lock().unwrap();
        let queue = queue.as_mut().ok_or(NotSent::Stopped)?;
        if w.deadline <= self.now() {
            count(&self.host.stats, "queued past the deadline");
        }
        let (tx, rx) = oneshot::channel();
        let answer = Answer {
            rx,
            clock: self.host.clock.clone(),
            deadline: w.deadline,
            told: self.told.clone(),
        };
        queue.push_back((w, tx));
        Ok(answer)
    }
}

struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// A client's write under way.
struct Task {
    key: u64,
    node: usize,
    bytes: usize,
    deadline: u64,
    /// It carries no data, and pacing lets it pass.
    unpaced: bool,
    run: Pin<Box<dyn Future<Output = Outcome> + Send>>,
    woken: Arc<Woken>,
    told: Arc<Told>,
    polled: bool,
    /// It waits in the pacer, until then.
    turn: Option<u64>,
}

/// What may be in the replicas in the end.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fate {
    Stored,
    Absent,
    Unknown,
}

#[derive(Clone)]
enum NetMsg {
    Raft(Message),
    Peer(ipb::PeerMessage),
}

struct Node {
    host: Arc<Host>,
    /// `None` once it has stopped.
    store: Option<Store>,
    writer: Arc<QueueWriter>,
    waiting: BTreeMap<Token, oneshot::Sender<Outcome>>,
    /// Its replica thread is held up until then.
    stalled: u64,
}

struct Sim {
    seed: u64,
    rng: SimRng,
    clock: Arc<Clock>,
    wall: Arc<AtomicU64>,
    nodes: Vec<Node>,
    net: Vec<(u64, u64, NetMsg)>,
    sent: u64,
    next_tick: u64,
    /// A node nobody hears, until then.
    cut: (usize, u64),
    /// Until when storage gets little done, and clients send much.
    slow: u64,
    burst: u64,
    tasks: Vec<Task>,
    fates: Vec<Fate>,
    next_token: Token,
    faults: bool,
    stats: Stats,
}

fn config(id: u64, seed: u64, wall: &Arc<AtomicU64>) -> ReplicaConfig {
    let wall = wall.clone();
    ReplicaConfig {
        id,
        members: Default::default(), // The range's own.
        db: DbOptions {
            memtable_bytes: 32 << 10,
            max_frozen: 2,
            cache_bytes: 64 << 10,
            ..DbOptions::default()
        },
        tuning: Tuning {
            checkpoint_bytes: 16 << 10,
            max_log_bytes: 256 << 10,
            segment_bytes: 16 << 10,
            max_msg_bytes: 8 << 10,
            max_uncommitted_bytes: 64 << 10,
            ..Tuning::default()
        },
        seed,
        record_applied: false,
        hlc: Arc::new(Hlc::new(Arc::new(move || wall.load(Ordering::Relaxed)))),
        ack: Ack::Disk,
    }
}

impl Sim {
    fn new(seed: u64) -> Sim {
        let clock = Arc::new(Clock::default());
        let wall = Arc::new(AtomicU64::new(1_000_000));
        let slots = (1..=NODES).collect();
        let ranges = [(RANGE, founding_members(RANGE, &slots, NODES as usize))];
        let nodes = (1..=NODES).map(|id| {
            let vfs = Arc::new(SimVfs::new());
            let writer = Arc::new(QueueWriter::default());
            let cfg = config(id, seed, &wall);
            let store = Store::open(&cfg, &ranges, vfs.clone(), vfs, writer.clone());
            Node {
                host: Arc::new(Host {
                    clock: clock.clone(),
                    leads: AtomicBool::new(false),
                    debt: Mutex::default(),
                    pacer: Pacer::new(),
                    admission: Admission::new(MAX_QUEUED, MAX_BYTES),
                    queue: Mutex::new(Some(VecDeque::new())),
                    turn: Mutex::default(),
                    stats: Mutex::default(),
                }),
                store: Some(store.unwrap()),
                writer,
                waiting: BTreeMap::new(),
                stalled: 0,
            }
        });
        Sim {
            seed,
            rng: SimRng::new(seed),
            nodes: nodes.collect(),
            clock,
            wall,
            net: Vec::new(),
            sent: 0,
            next_tick: TICK,
            cut: (0, 0),
            slow: 0,
            burst: 0,
            tasks: Vec::new(),
            fates: Vec::new(),
            next_token: 1,
            faults: false,
            stats: Stats::new(),
        }
    }

    fn stat(&mut self, what: &'static str) {
        *self.stats.entry(what).or_default() += 1;
    }

    fn leader(&self) -> Option<usize> {
        let leads = |n: &Node| n.host.leads.load(Ordering::Relaxed);
        self.nodes.iter().position(leads)
    }

    fn create_keyspace(&mut self) {
        for i in 0..5_000 {
            self.step();
            let ready = |n: &Node| {
                let x = n.store.as_ref().unwrap().replica(RANGE).unwrap();
                x.db().catalog().by_name.contains_key(KS)
            };
            if self.nodes.iter().all(ready) {
                return;
            }
            if i % 100 == 0
                && let Some(n) = self.leader()
            {
                let store = self.nodes[n].store.as_ref().unwrap();
                let p = Proposal::CreateKeyspace(0, KS.into(), Vec::new(), false, 1);
                store.replica(RANGE).unwrap().propose(p);
            }
        }
        panic!("seed {}: no keyspace", self.seed);
    }

    fn inject_faults(&mut self) {
        let now = self.clock.now();
        if self.rng.chance(1, 400) {
            self.slow = now + self.rng.range(50, 400) * MS;
        }
        if self.rng.chance(1, 100) {
            self.burst = now + self.rng.range(5, 80) * MS;
        }
        if self.rng.chance(1, 600) {
            let who = self.leader().unwrap_or(0);
            self.cut = (who, now + self.rng.range(20, 400) * MS);
        }
        if self.rng.chance(1, 150) {
            let i = self.rng.below(self.nodes.len());
            self.nodes[i].stalled = now + self.rng.range(2, 60) * MS;
        }
        if self.rng.chance(1, 600)
            && let Some(n) = self.leader()
            && let Some(store) = &self.nodes[n].store
        {
            let mut x = store.replica(RANGE).unwrap();
            if let Some(to) = x.transfer_target() {
                x.transfer_leader(to);
            }
        }
        // One node at most: the others are still a majority.
        let whole = self.nodes.iter().all(|n| n.store.is_some());
        if whole && self.seed.is_multiple_of(3) && self.rng.chance(1, 2_000) {
            let i = self.rng.below(self.nodes.len());
            let n = &mut self.nodes[i];
            n.store = None;
            n.waiting.clear();
            n.host.leads.store(false, Ordering::Relaxed);
            // What was queued is dropped unanswered. Nobody counts on the
            // budget any more, but the check of it goes on.
            for (w, _) in n.host.queue.lock().unwrap().take().unwrap() {
                n.host.admission.release(w.bytes);
            }
            self.stat("stopped");
        }
    }

    /// A client sends a write, mostly to the leader.
    fn new_task(&mut self) {
        let node = match self.leader() {
            Some(n) if self.rng.chance(19, 20) => n,
            _ => self.rng.below(self.nodes.len()),
        };
        let key = self.fates.len() as u64;
        self.fates.push(Fate::Absent);
        let unpaced = self.rng.chance(1, 20);
        let value = vec![7; self.rng.range(0, MAX_VALUE) as usize];
        let (op, bytes) = if unpaced {
            let nothing = CrossOp::Forget { ids: Vec::new() };
            (BatchOp::Cross(nothing), 64)
        } else {
            let bytes = 64 + value.len();
            let put = WriteOp::Put {
                keyspace: KS.into(),
                pk: tuple![key],
                value,
                keys: None,
                cond: None,
                ttl_ms: None,
            };
            (BatchOp::Write(put), bytes)
        };
        let longest = *self.rng.choose(&[10, 60, 400]);
        let deadline = self.clock.now() + self.rng.range(MS, longest * MS);
        let told = Arc::new(Told::default());
        let shell = Seen {
            host: self.nodes[node].host.clone(),
            deadline,
            told: told.clone(),
        };
        self.tasks.push(Task {
            key,
            node,
            bytes,
            deadline,
            unpaced,
            run: Box::pin(async move {
                let queued = intake::enqueue(&shell, RANGE, op, None, bytes, deadline).await?;
                intake::outcome(&shell, queued, deadline).await
            }),
            woken: Arc::new(Woken(AtomicBool::new(true))),
            told,
            polled: false,
            turn: None,
        });
    }

    /// Run some of the tasks that were woken, in any order.
    fn run_tasks(&mut self) {
        let start = self.rng.below(self.tasks.len().max(1));
        let mut i = 0;
        let mut left = self.tasks.len();
        while left > 0 {
            left -= 1;
            let at = (start + i) % self.tasks.len();
            i += 1;
            if self.faults && self.rng.chance(1, 1_500) {
                // Its client went away: whatever it held must come back.
                let t = self.tasks.remove(at);
                // Before it was queued, nothing can have carried it out.
                if t.polled && t.turn.is_none() && !t.unpaced {
                    self.fates[t.key as usize] = Fate::Unknown;
                }
                let what = match (t.polled, t.turn) {
                    (false, _) => "gave up before it ran",
                    (_, Some(_)) => "gave up in the pacer",
                    (_, None) => "gave up once queued",
                };
                self.stat(what);
                continue;
            }
            if !self.tasks[at].woken.0.load(Ordering::Relaxed) || self.rng.chance(1, 3) {
                continue;
            }
            if let Some(result) = self.poll(at) {
                let t = self.tasks.remove(at);
                self.finished(t, result);
            }
        }
    }

    fn poll(&mut self, at: usize) -> Option<Outcome> {
        let (now, seed) = (self.clock.now(), self.seed);
        let t = &mut self.tasks[at];
        let host = &self.nodes[t.node].host;
        t.woken.0.store(false, Ordering::Relaxed);
        let waker = Waker::from(t.woken.clone());
        let polled = t.run.as_mut().poll(&mut Context::from_waker(&waker));
        let first = !std::mem::replace(&mut t.polled, true);
        let was_paced = t.turn.is_some();
        if let Some(turn) = host.turn.lock().unwrap().take() {
            assert!(first && !t.unpaced, "seed {seed}: {} waits a turn", t.key);
            let leads = host.leads.load(Ordering::Relaxed);
            assert!(leads, "seed {seed}: a follower paces {}", t.key);
            let (wait, left) = (turn - now, t.deadline.saturating_sub(now));
            assert!(wait <= left / 2, "seed {seed}: {wait} of {left} ns to wait");
            t.turn = Some(turn);
            count(&host.stats, "paced");
        } else if t.turn.is_some_and(|turn| turn <= now) {
            t.turn = None;
        }
        match polled {
            Poll::Ready(r) => {
                let by_pacing = Error::Overloaded {
                    retry_after_ms: None,
                };
                if let Err(e @ Error::Overloaded { .. }) = &r
                    && *e != by_pacing
                {
                    assert!(first && !was_paced, "seed {seed}: refused late: {e}");
                }
                Some(r)
            }
            Poll::Pending => {
                assert!(now < t.deadline, "seed {seed}: {} waits on", t.key);
                None
            }
        }
    }

    fn finished(&mut self, t: Task, result: Outcome) {
        let late = t.told.late.load(Ordering::Relaxed);
        if late {
            self.stat("answered as the deadline passed");
        }
        let (fate, what) = match result {
            Ok(_) => (Fate::Stored, "committed"),
            Err(Error::Unavailable(_)) => (Fate::Unknown, "unknown"),
            Err(Error::Overloaded { .. }) => (Fate::Absent, "overloaded"),
            Err(Error::DeadlineExceeded) => (Fate::Absent, "expired"),
            Err(Error::NotLeader { .. }) => (Fate::Absent, "not the leader"),
            Err(e) => panic!("seed {}: {}: {e}", self.seed, t.key),
        };
        self.stat(what);
        if fate == Fate::Unknown {
            let ctx = format!("seed {}: {}", self.seed, t.key);
            assert!(!late, "{ctx}: an answer is lost");
            let any = t.told.any.load(Ordering::Relaxed);
            assert!(
                any || self.clock.now() >= t.deadline,
                "{ctx}: gave up early"
            );
        }
        if !t.unpaced {
            self.fates[t.key as usize] = fate;
        }
    }

    /// A pass of node `i`'s replica thread, as the server's.
    fn process(&mut self, i: usize) {
        let (now, seed) = (self.clock.now(), self.seed);
        let n = &mut self.nodes[i];
        let Some(store) = &mut n.store else { return };
        if now < n.stalled {
            return;
        }
        let mut batch = Vec::new();
        let queue = n.host.queue.lock().unwrap().take().unwrap();
        for (w, reply) in queue {
            n.host.admission.release(w.bytes);
            if let Err(e) = w.in_time(now) {
                let _ = reply.send(Err(e));
                count(&n.host.stats, "expired in the queue");
                continue;
            }
            assert!(now < w.deadline, "seed {seed}: proposed too late");
            n.waiting.insert(self.next_token, reply);
            batch.push((self.next_token, w.op));
            self.next_token += 1;
        }
        *n.host.queue.lock().unwrap() = Some(VecDeque::new());
        let mut x = store.replica_mut(RANGE).unwrap();
        if !batch.is_empty() {
            x.propose(Proposal::Write(batch));
        }
        x.handle_ready()
            .unwrap_or_else(|e| panic!("seed {seed}: node {i}: {e}"));
        let out = x.take_output();
        n.host.leads.store(x.is_leader(), Ordering::Relaxed);
        drop(x);
        store.maintain().unwrap();
        for (t, _, r) in out.replies {
            if let Some(reply) = n.waiting.remove(&t) {
                let _ = reply.send(r);
            }
        }
        let raft = out.messages.into_iter().map(NetMsg::Raft);
        let peer = out.peer_messages.into_iter().map(NetMsg::Peer);
        for m in raft.chain(peer) {
            self.sent += 1;
            let at = now + self.rng.range(MS / 5, 4 * MS);
            self.net.push((at, self.sent, m));
        }
    }

    fn deliver(&mut self) {
        let now = self.clock.now();
        let mut due: Vec<_> = self.net.extract_if(.., |m| m.0 <= now).collect();
        due.sort_by_key(|m| (m.0, m.1));
        for (_, _, m) in due {
            let (from, to) = match &m {
                NetMsg::Raft(m) => (m.from, m.to),
                NetMsg::Peer(m) => (m.from, m.to),
            };
            let (from, to) = (from as usize - 1, to as usize - 1);
            if now < self.cut.1 && (from == self.cut.0 || to == self.cut.0) {
                continue;
            }
            let Some(store) = &self.nodes[to].store else {
                continue;
            };
            let mut x = store.replica(RANGE).unwrap();
            match m {
                NetMsg::Raft(m) => x.step(m),
                NetMsg::Peer(m) => x.step_peer(m),
            }
        }
    }

    /// Tick, and tell each host the debt it paces by: its own or its
    /// quorum's.
    fn tick(&mut self) {
        let debt = |n: &Node| n.store.as_ref().map(|s| s.engine().debt());
        let debts: Vec<_> = self.nodes.iter().map(debt).collect();
        for (n, own) in self.nodes.iter().zip(&debts) {
            let (Some(store), Some(own)) = (&n.store, own) else {
                continue;
            };
            let mut x = store.replica(RANGE).unwrap();
            x.tick();
            let quorum = x.quorum_debt(|id| debts[id as usize - 1]);
            let worst = quorum.filter(|q| q.pressure() > own.pressure());
            *n.host.debt.lock().unwrap() = worst.unwrap_or(*own);
        }
    }

    fn step(&mut self) {
        self.clock.advance(self.rng.range(MS / 10, 3 * MS / 2));
        let now = self.clock.now();
        self.wall.store(1_000_000 + now / MS, Ordering::Relaxed);
        if self.faults {
            self.inject_faults();
            let most = if now < self.burst { 8 } else { 2 };
            for _ in 0..self.rng.range(0, most) {
                self.new_task();
            }
        }
        self.deliver();
        if now >= self.next_tick {
            self.next_tick += TICK;
            self.tick();
        }
        for i in 0..self.nodes.len() {
            let slow = now < self.slow;
            if self.rng.chance(1, 2) {
                self.nodes[i].writer.run_one();
            }
            if let Some(store) = &self.nodes[i].store
                && self.rng.chance(1, if slow { 60 } else { 3 })
            {
                store.background_work().unwrap();
            }
        }
        // Tasks and replica threads run side by side: either may be first.
        let tasks_first = self.rng.chance(1, 2);
        if tasks_first {
            self.run_tasks();
        }
        for i in 0..self.nodes.len() {
            self.process(i);
        }
        if !tasks_first {
            self.run_tasks();
        }
        self.check_budget();
    }

    /// What the nodes' budgets say is taken is what is queued or waits in the
    /// pacer, no more and no less.
    fn check_budget(&self) {
        for (i, n) in self.nodes.iter().enumerate() {
            let queue = n.host.queue.lock().unwrap();
            let queued = queue.iter().flatten().map(|(w, _)| w.bytes);
            let count = queued.clone().count();
            let paced = self.tasks.iter().filter(|t| t.node == i);
            let paced = paced.filter(|t| t.turn.is_some()).map(|t| t.bytes);
            let taken: usize = queued.chain(paced).sum();
            let a = &n.host.admission;
            let ctx = format!("seed {}: node {i}", self.seed);
            assert_eq!((a.count(), a.bytes()), (count, taken), "{ctx}");
            assert!(count <= MAX_QUEUED && taken <= MAX_BYTES, "{ctx}");
        }
    }

    /// Every write ended as its client was told.
    fn check_fates(&mut self) {
        let seed = self.seed;
        let mut unknown = [0; 2];
        let live = self.nodes.iter().enumerate();
        for (i, store) in live.filter_map(|(i, n)| Some((i, n.store.as_ref()?))) {
            let x = store.replica(RANGE).unwrap();
            for (key, fate) in self.fates.iter().enumerate() {
                let stored = x.db().get(KS, &tuple![key as u64]).unwrap().is_some();
                match fate {
                    Fate::Stored => assert!(stored, "seed {seed}: node {i} lost {key}"),
                    Fate::Absent => assert!(!stored, "seed {seed}: node {i} has {key}"),
                    Fate::Unknown => unknown[stored as usize] += 1,
                }
            }
        }
        *self.stats.entry("unknown, not stored").or_default() += unknown[0];
        *self.stats.entry("unknown, stored").or_default() += unknown[1];
    }
}

/// What the run met, and how each write ended.
fn run(seed: u64) -> (Stats, Vec<Fate>) {
    let mut sim = Sim::new(seed);
    sim.create_keyspace();
    sim.faults = true;
    for _ in 0..4_000 {
        sim.step();
    }
    sim.faults = false;
    (sim.slow, sim.cut.1) = (0, 0);
    for _ in 0..3_000 {
        sim.step();
    }
    assert!(sim.tasks.is_empty(), "seed {seed}: writes never end");
    sim.check_fates();
    let mut stats = sim.stats;
    for n in &sim.nodes {
        for (what, n) in &*n.host.stats.lock().unwrap() {
            *stats.entry(what).or_default() += n;
        }
    }
    // Any difference in what happened shows in these sooner or later.
    stats.insert("messages", sim.sent);
    stats.insert("nanoseconds", sim.clock.now());
    (stats, sim.fates)
}

/// Every write ends as its client was told, by its deadline, whatever it met
/// on the way in; and the runs meet every way it can end.
// spec: R-LAT-2, R-LAT-4, R-API-3, R-API-5, R-VER-2
#[test]
fn writes_end_as_their_clients_are_told() {
    let seeds = seeds(12);
    let next = AtomicU64::new(0);
    let total = Mutex::new(Stats::new());
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|s| {
        for _ in 0..cores.min(seeds.len()) {
            s.spawn(|| {
                while let Some(seed) = seeds.get(next.fetch_add(1, Ordering::Relaxed) as usize) {
                    for (what, n) in run(*seed).0 {
                        *total.lock().unwrap().entry(what).or_default() += n;
                    }
                }
            });
        }
    });
    let total = total.into_inner().unwrap();
    println!("{total:#?}");
    if seeds.len() < 12 {
        return;
    }
    for what in [
        "answered as the deadline passed",
        "committed",
        "expired",
        "expired in the queue",
        "gave up before it ran",
        "gave up in the pacer",
        "gave up once queued",
        "not the leader",
        "paced",
        "queued past the deadline",
        "refused: bytes",
        "refused: pacing",
        "refused: queue",
        "refused: replication",
        "stopped",
        "unknown, not stored",
        "unknown, stored",
    ] {
        assert!(total.contains_key(what), "never met: {what}: {total:#?}");
    }
}

/// A run depends on its seed alone.
// spec: R-VER-2, R-EXEC-3
#[test]
fn a_seed_replays_exactly() {
    // One in which a node may stop.
    assert_eq!(run(3), run(3));
}
