//! A replica thread: it owns the replicas of some of the node's groups,
//! takes inputs from its queue, and routes what the replicas put out.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, mpsc as smpsc};
use std::thread::{JoinHandle, Thread};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use zeta_core::db::Nodes;
use zeta_core::lsm::pace::Debt;
use zeta_core::lsm::{Lsm, Work};
use zeta_core::map::Map;
use zeta_core::{Db, Error, NodeChange, Placement, PlacementChange, layout};
use zeta_proto::pb::{self, nodes_request::Action};
use zeta_replica::intake::Admission;
use zeta_replica::membership::{must_hand_off, plan_member_change, slot_of};
use zeta_replica::order::{Limits, MAX_GROUPS, Message, Names, To};
use zeta_replica::placement::{
    self, Node, ShardSteps, Step, first_placement, plan_placement, plan_shards,
};
use zeta_replica::raft::prelude::Message as RaftMessage;
use zeta_replica::sites::Sites;
use zeta_replica::store::Store;
use zeta_replica::{MemberChange, Proposal, Replica, Reply, Token};

use crate::config::Config;
use crate::ctx::{Ctx, Members, PeerBook};
use crate::datadir::Recovery;
use crate::debts::Debts;
use crate::groups::{Groups, last_group};
use crate::join::{ANNOUNCE_TTL, Founding};
use crate::leads::Announced;
use crate::logs::Limiter;
use crate::net::{Peer, PeerMsg};
use crate::order::LIMITS;
use crate::queue::{Answer, Input, ReplyTx, Times, Wakers, answer_all};
use crate::read::FRESH_WANTED_FOR_MS;
use crate::request::INSTALL_RETRY;
use crate::{fatal, metrics, now_ms, unavailable};

/// Owns the node's groups; runs on its own thread.
struct Driver {
    /// With `Ack::Memory`: told as each replica recovers from a start that
    /// did not follow a clean stop.
    recovery: Option<Arc<Recovery>>,
    /// The groups this node knows of, and how many there were when this thread
    /// last looked for its own.
    groups: Arc<Groups>,
    known: u32,
    leaders: Arc<Vec<AtomicU64>>,
    announced: Arc<Announced>,
    /// Each group's replication state, published for the admin endpoint.
    status: Arc<Vec<metrics::GroupStatus>>,
    gauges: Arc<metrics::Gauges>,
    quorum_debt: Arc<Vec<std::sync::Mutex<Option<Debt>>>>,
    debts: Arc<Debts>,
    /// This thread's number, its slot in `quorum_debt`.
    thread: usize,
    wakers: Arc<Wakers>,
    /// The first log write one of this thread's groups waits for, as of the
    /// last pass.
    first_job: Option<u64>,
    /// The version of the directory of schemas last seen by thread 0, which
    /// applies it.
    directory_seen: u64,
    admission: Arc<Admission>,
    /// When the next tick period ends.
    next_tick: Instant,
    store: Store,
    /// Connections and addresses by slot ([`slot_of`]): every replica of a
    /// slot is reached at its address.
    peers: BTreeMap<u64, Peer>,
    addrs: BTreeMap<u64, String>,
    members: Members,
    /// Peers learned after the start, and the book's generation last
    /// copied into `peers` and `addrs`.
    book: Arc<PeerBook>,
    book_seen: u64,
    next_reconcile: Instant,
    /// When this node, leading a group, last heard from each member
    /// (R-REPL-4b). Raft's own flag of it is cleared every election
    /// timeout, so on its own it flickers.
    heard: Map<u64, Instant>,
    /// Since when this node leads the meta group, if it does.
    led_since: Instant,
    /// The change feed retention this node's leaders write into their
    /// entries, in milliseconds; 0 for the default (R-CDC-5).
    cdc_retention: Arc<AtomicU64>,
    /// Whether this thread marked the data directory as removed.
    /// Told that this node is out of the cluster for good: it says nothing to
    /// the others any more, so none counts on it again (R-REPL-4b).
    removed: Arc<AtomicBool>,
    /// This node's replica of the meta group, whose directory the groups
    /// this thread leads install from (R-PART-6).
    meta: Arc<Db>,
    /// The cluster's nodes, the meta group's members, by slot.
    nodes: Vec<u64>,
    /// This node's own id, the one of its replica of the meta group.
    id: u64,
    hlc: Arc<zeta_core::hlc::Hlc>,
    /// What this node founded the cluster with, if it did.
    founding: Founding,
    /// While this node leads the meta group: what it needs to place replicas.
    placing: Option<Placing>,
    /// The last removal of nodes proposed; done once it is not `waiting`.
    removing: Option<Token>,
    /// Each group's last install proposed: after how many installs, and
    /// when.
    installs: Map<u32, (u64, Instant)>,
    single: bool,
    cfg: Config,
    waiting: Map<Token, Waiter>,
    next_token: Token,
    /// Messages for this thread's ordered groups, by group.
    orders: BTreeMap<u32, Vec<Message>>,
    /// Strong reads of them that wait.
    order_reads: Vec<OrderRead>,
    /// Reads that wait until a replica has caught up ([`Input::CatchUp`]).
    behind: Vec<(u32, u64, u64, oneshot::Sender<()>)>,
    /// Those that may be given a timestamp now.
    permitted: Vec<AskedRead>,
    /// When it last proposed to begin to order a group.
    begun: Map<u32, Instant>,
    order_clients: Arc<crate::order::Clients>,
    limits: Limits,
    /// A group has entries that the next pass has to send.
    unsent: bool,
    /// Whether this thread maintains the store (freezes and checkpoints),
    /// and when next: it looks at every group, so not on every pass. One
    /// thread does, thread 0.
    maintains: bool,
    maintain_every: Duration,
    next_maintain: Instant,
    /// The clock of the read gates and of writes' deadlines.
    epoch: Instant,
    /// For the log line of a pass that took long.
    held_up: Limiter,
    /// The threads that flush and compact, to wake after a freeze. Last, so
    /// that dropping the rest, which fails the requests still waiting, does
    /// not wait for them to end.
    storage: Arc<StorageThreads>,
}

/// What the meta group's leader remembers to place replicas (R-PART-7).
struct Placing {
    /// When it began to lead.
    since: Instant,
    /// When it last heard from each node, by slot; at first, when it first
    /// looked.
    heard: BTreeMap<u64, Instant>,
    /// What the change last proposed was planned against, and when that was.
    proposed: Option<(Versions, Instant)>,
}

/// Those of the table of placements and of the directory.
type Versions = (u64, u64);

impl Placing {
    /// Whether to propose a change to what has these versions: one at a time,
    /// and another for one that was lost.
    fn may_propose(&self, of: Versions, now: Instant) -> bool {
        self.proposed
            .is_none_or(|(v, at)| v != of || now.duration_since(at) >= INSTALL_RETRY)
    }

    /// The nodes that can hold replicas, by slot: those of the meta group's
    /// `members`, with what the table of nodes says of them.
    fn nodes(
        &mut self,
        members: impl Iterator<Item = u64>,
        live: impl Fn(u64) -> bool,
        table: &Nodes,
        now: Instant,
    ) -> BTreeMap<u64, Node> {
        let mut nodes = BTreeMap::new();
        let mut heard = BTreeMap::new();
        // A slot with two members is being replaced: which it will be is not
        // certain yet, unless the node is to go anyway.
        let mut twice = BTreeSet::new();
        for id in members {
            let slot = slot_of(id);
            let live = live(id);
            let last = self.heard.get(&slot).filter(|_| !live);
            let last = *last.unwrap_or(&now);
            let latest = heard.entry(slot).or_insert(last);
            *latest = last.max(*latest);
            let known = table.get(&slot);
            let node = Node {
                id,
                zone: known.map(|n| n.zone.clone()).unwrap_or_default(),
                region: known.map(|n| n.region.clone()).unwrap_or_default(),
                removed: known.is_some_and(|n| n.removed),
                live,
                lost: now.duration_since(last) >= LOST_AFTER,
            };
            let removed = node.removed;
            if nodes.insert(slot, node).is_some() && !removed {
                twice.insert(slot);
            }
        }
        self.heard = heard;
        nodes.retain(|slot, _| !twice.contains(slot));
        nodes
    }
}

/// Have a replica take part in its group's order, and answer whoever waits on
/// this node.
fn begin_order(x: &mut Replica, group: u32, limits: Limits, clients: &Arc<crate::order::Clients>) {
    if group == layout::META_GROUP {
        return;
    }
    if let Err(e) = x.order_as(group, limits) {
        // Invariant: as for any failed storage, the node must not go on.
        fatal(&e);
        std::process::abort();
    }
    let clients = clients.clone();
    x.answer_orders(Arc::new(move |all| {
        let here = |m: &Message| crate::order::node_of(m) == Some(clients.node);
        let (here, rest) = all.into_iter().partition(here);
        clients.tell_from_outside(here);
        rest
    }));
}

/// How long a node is not heard from before a replica that was only just placed
/// there goes elsewhere: longer than a node takes to restart. It never had the
/// group, so nothing is lost by not waiting.
const LOST_AFTER: Duration = Duration::from_secs(60);

/// Bring this node's replica of a group, and the group if it leads it, a step
/// closer to the table of placements (R-PART-7).
fn follow_table(
    x: &mut Replica,
    group: u32,
    table: &Placement,
    node: u64,
    reachable: impl Fn(u64) -> bool,
    matched: impl Fn(&Replica, u64) -> Option<u64>,
) {
    match placement::follow(x, group, table, node, reachable, matched) {
        Ok(None) => {}
        // The last step of every move.
        Ok(Some(Step::Proposed(MemberChange::Record))) => {}
        Ok(Some(step)) => tracing::info!(group, ?step, "moving a replica"),
        // Invariant: as for any failed log, the replica must not continue.
        Err(e) => {
            fatal(&e);
            std::process::abort();
        }
    }
}

/// The same before it has one: of these records, or all, and as of which
/// timestamp, if an earlier read says that.
type AskedRead = (
    u32,
    Option<Names>,
    Option<u64>,
    oneshot::Sender<Result<u64, Error>>,
);

/// A strong read that has a timestamp, and what [`Replica::may_read`] needs.
struct OrderRead {
    group: u32,
    ts: u64,
    came: Option<u64>,
    names: Option<Names>,
    reply: oneshot::Sender<Result<u64, Error>>,
}

/// Send what ordered groups say to where it goes, each destination's in one.
fn send_order(
    wakers: &Wakers,
    peers: &BTreeMap<u64, Peer>,
    clients: &crate::order::Clients,
    leader: impl Fn(u32) -> Option<u64>,
    all: Vec<(To, Message)>,
) {
    let mut by: BTreeMap<(u64, Option<u32>), Vec<Message>> = BTreeMap::new();
    for (to, m) in all {
        let to = match to {
            To::Group(g) => leader(g).map(|n| (n, Some(g))),
            To::Client => crate::order::node_of(&m).map(|n| (n, None)),
        };
        // To a group without a leader: it is asked again.
        if let Some(to) = to {
            by.entry(to).or_default().push(m);
        }
    }
    for ((node, group), all) in by {
        match (node == clients.node, group) {
            (true, Some(g)) => wakers.send(Input::Order(g, all)),
            (true, None) => clients.tell_from_outside(all),
            (false, _) => {
                if let Some(p) = peers.get(&node) {
                    p.send(PeerMsg::Order(group, all));
                }
            }
        }
    }
}

enum Waiter {
    /// Taken from the queue at this time.
    Write(ReplyTx, Instant),
    Read(oneshot::Sender<Result<(), Error>>),
    OrderRead(AskedRead),
}

/// Threads running the storage engine's background work: two can flush
/// while the third compacts (E-0059).
pub(crate) const STORAGE_WORKERS: usize = 3;
/// How long a storage thread without work sleeps unless woken. A freeze wakes
/// it, and so does another one's flush or merge; only what the last reader of
/// a replaced run leaves behind waits this long.
const STORAGE_IDLE: Duration = Duration::from_millis(100);

/// Runs the storage engine's background work (flushes, merges) until
/// `stop`, off the replica thread so it never delays apply (E-0042).
fn storage_loop(
    engine: &Lsm,
    stop: &AtomicBool,
    gauges: &metrics::Gauges,
    all: &OnceLock<Vec<Thread>>,
) {
    while !stop.load(Ordering::Acquire) {
        let began = Instant::now();
        match engine.background_step() {
            Ok(Some(work)) => {
                let spent = match work {
                    Work::Flush => &gauges.flush_ns,
                    Work::Compaction => &gauges.compaction_ns,
                };
                let ns = began.elapsed().as_nanos() as u64;
                spent.fetch_add(ns, Ordering::Relaxed);
                // It may have made work for the others.
                all.get().into_iter().flatten().for_each(Thread::unpark);
            }
            Ok(None) => std::thread::park_timeout(STORAGE_IDLE),
            Err(e) => {
                static LOG: Limiter = Limiter::every(10);
                if let Some(skipped) = LOG.allow() {
                    tracing::error!(error = %e, skipped, "storage background work failed");
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
}

/// The threads that flush and compact. Every replica thread holds on to
/// them, and the last one to end stops them: while any still hands its
/// groups off, writes go on.
struct StorageThreads {
    stop: Arc<AtomicBool>,
    workers: Vec<JoinHandle<()>>,
}

impl StorageThreads {
    fn start(engine: &Arc<Lsm>, gauges: &Arc<metrics::Gauges>) -> StorageThreads {
        let stop = Arc::new(AtomicBool::new(false));
        // Several workers, so a flush never waits behind a long compaction
        // (E-0054, E-0059).
        let all: Arc<OnceLock<Vec<Thread>>> = Arc::default();
        let workers: Vec<_> = (0..STORAGE_WORKERS)
            .filter_map(|i| {
                let engine = engine.clone();
                let stop = stop.clone();
                let gauges = gauges.clone();
                let all = all.clone();
                std::thread::Builder::new()
                    .name(format!("zeta-storage-{i}"))
                    .spawn(move || {
                        let run = std::panic::AssertUnwindSafe(|| {
                            storage_loop(&engine, &stop, &gauges, &all)
                        });
                        if std::panic::catch_unwind(run).is_err() {
                            // A failed assertion in the storage engine is
                            // fatal to the node (R-IMPL-3); the message is
                            // printed.
                            std::process::abort();
                        }
                    })
                    .inspect_err(
                        |e| tracing::error!(error = %e, "could not start a storage thread"),
                    )
                    .ok()
            })
            .collect();
        let _ = all.set(workers.iter().map(|w| w.thread().clone()).collect());
        StorageThreads { stop, workers }
    }

    fn wake(&self) {
        self.workers.iter().for_each(|w| w.thread().unpark());
    }
}

impl Drop for StorageThreads {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.wake();
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
    }
}

/// Start the replica threads, one per queue in `inputs`, each with its
/// share of the groups. They keep nothing of `ctx` that would hold their
/// own queues open: a queue whose server is gone must disconnect.
pub(crate) fn spawn_threads(
    ctx: &Ctx,
    store: Store,
    inputs: Vec<smpsc::Receiver<Input>>,
    wakers: &Arc<Wakers>,
    peers: &BTreeMap<u64, Peer>,
    single: bool,
) -> Result<(), Error> {
    let threads = inputs.len();
    let storage = Arc::new(StorageThreads::start(store.engine(), &ctx.gauges));
    if let Some(cores) = crate::cores::Cores::start() {
        store.engine().set_workers(Arc::new(cores));
    }
    let stores = store.split(threads as u32);
    for (i, (store, input)) in stores.into_iter().zip(inputs).enumerate() {
        let driver = Driver::new(
            ctx,
            store,
            storage.clone(),
            wakers.clone(),
            peers.clone(),
            single,
            (i, threads),
        );
        let rt = tokio::runtime::Handle::current();
        std::thread::Builder::new()
            .name(format!("zeta-replica-{i}"))
            .spawn(move || {
                let _rt = rt.enter();
                driver.run(input);
            })
            .map_err(unavailable)?;
    }
    Ok(())
}

impl Driver {
    /// Replica thread `thread` of `threads`, driving the groups of `store`.
    fn new(
        ctx: &Ctx,
        store: Store,
        storage: Arc<StorageThreads>,
        wakers: Arc<Wakers>,
        peers: BTreeMap<u64, Peer>,
        single: bool,
        (thread, threads): (usize, usize),
    ) -> Driver {
        let cfg = ctx.cfg.clone();
        let mut store = store;
        let election = cfg.tick * cfg.tuning.election_ticks as u32;
        let limits = Limits {
            reserve_ms: LIMITS.reserve_ms.min(election.as_millis() as u64),
            ..LIMITS
        };
        for (r, mut x) in store.replicas_mut() {
            begin_order(&mut x, r, limits, &ctx.order);
        }
        Driver {
            // Another thread may have opened more since `store` was split off.
            known: 0,
            groups: ctx.dbs.clone(),
            limits,
            recovery: ctx.recovery.clone(),
            leaders: ctx.leaders.clone(),
            announced: ctx.announced.clone(),
            status: ctx.status.clone(),
            gauges: ctx.gauges.clone(),
            quorum_debt: ctx.quorum_debt.clone(),
            debts: ctx.debts.clone(),
            wakers,
            first_job: None,
            directory_seen: 0,
            storage,
            admission: ctx.admission.clone(),
            hlc: ctx.hlc.clone(),
            next_tick: Instant::now() + cfg.tick,
            store,
            peers,
            addrs: cfg.peers.clone(),
            members: ctx.members.clone(),
            book: ctx.book.clone(),
            book_seen: 0,
            next_reconcile: Instant::now(),
            cdc_retention: ctx.cdc_retention.clone(),
            heard: Map::default(),
            led_since: Instant::now(),
            removed: ctx.removed.clone(),
            meta: ctx.dbs[layout::META_GROUP as usize].clone(),
            nodes: Vec::new(),
            id: ctx.id,
            placing: None,
            founding: ctx.founding.clone(),
            removing: None,
            installs: Map::default(),
            single,
            waiting: Map::default(),
            next_token: 1,
            orders: BTreeMap::new(),
            order_reads: Vec::new(),
            behind: Vec::new(),
            permitted: Vec::new(),
            begun: Map::default(),
            order_clients: ctx.order.clone(),
            unsent: false,
            thread,
            maintains: thread == 0,
            // Maintaining looks at every group, and a freeze stops every
            // thread, so with several it waits for the memtable to fill or
            // 5 ms; alone it runs on every pass.
            maintain_every: if threads == 1 {
                Duration::ZERO
            } else {
                Duration::from_millis(5)
            },
            next_maintain: Instant::now(),
            epoch: ctx.epoch,
            held_up: Limiter::every(10),
            cfg,
        }
    }

    pub(crate) fn run(self, rx: smpsc::Receiver<Input>) {
        let clients = self.order_clients.clone();
        self.run_until_stopped(rx);
        // Its thread answers nobody any more.
        clients.stop();
    }

    fn run_until_stopped(mut self, rx: smpsc::Receiver<Input>) {
        if self.single {
            for (_, mut x) in self.store.replicas_mut() {
                x.campaign();
            }
            self.ready();
        }
        let mut shutdown: Option<(smpsc::Sender<()>, Instant)> = None;
        loop {
            let wait = if self.log_is_ready() || self.unsent || !self.permitted.is_empty() {
                Duration::ZERO
            } else {
                self.next_tick.saturating_duration_since(Instant::now())
            };
            let got = rx.recv_timeout(wait);
            let began = Instant::now();
            // Account for all the time that passed (including any stall in
            // the last round) before the replica sees any input: the lease
            // depends on it (E-0036).
            self.catch_up_clock();
            self.find_groups();
            match got {
                Ok(Input::Kill) => return,
                Ok(i) => {
                    if let Some(ack) = self.input(i) {
                        shutdown = Some((ack, Instant::now() + Duration::from_secs(3)));
                    }
                    // Drain whatever else is waiting, so it shares one
                    // proposal and one fsync.
                    while let Ok(i) = rx.try_recv() {
                        if matches!(i, Input::Kill) {
                            return;
                        }
                        if let Some(ack) = self.input(i) {
                            shutdown = Some((ack, Instant::now() + Duration::from_secs(3)));
                        }
                    }
                }
                Err(smpsc::RecvTimeoutError::Timeout) => {}
                Err(smpsc::RecvTimeoutError::Disconnected) => return,
            }
            self.step_orders();
            if shutdown.is_some() {
                self.hand_off();
            } else {
                // Groups are led where they are to be (R-PART-3, R-PART-9).
                let table = self.meta.placement();
                let newer = |slot| self.announced.table_of(slot) > table.version;
                self.store
                    .balance(&self.nodes, &table, &self.meta.nodes(), newer);
                self.reconcile();
                self.install_catalogs();
            }
            self.ready();
            self.open_groups();
            self.spread_directory();
            let took = began.elapsed();
            self.gauges.replica_busy_ns[self.thread]
                .fetch_add(took.as_nanos() as u64, Ordering::Relaxed);
            // As long again, and followers would elect another leader.
            if took >= self.cfg.tick * self.cfg.tuning.election_ticks as u32 / 2
                && let Some(skipped) = self.held_up.allow()
            {
                tracing::warn!(
                    thread = self.thread,
                    ms = took.as_millis() as u64,
                    skipped,
                    "a replica thread was held up: its groups stood still meanwhile"
                );
            }
            if let Some((ack, until)) = &shutdown
                && (self.single || !self.leads_any() || Instant::now() >= *until)
            {
                let _ = ack.send(());
                return;
            }
        }
    }

    /// Once a tick: publish whether this node's replica of each group has
    /// settled, and bring each group a step closer to where it is to be: the
    /// meta group to the replicas the nodes announced (R-REPL-4), and the
    /// others to the table of placements (R-PART-7).
    fn reconcile(&mut self) {
        let now = Instant::now();
        if now < self.next_reconcile {
            return;
        }
        self.next_reconcile = now + self.cfg.tick;
        let generation = self.book.generation.load(Ordering::Acquire);
        if generation != self.book_seen {
            self.book_seen = generation;
            for (slot, (addr, tx)) in self.book.snapshot() {
                // None of those this node started with is in the book. One that
                // is may have come back under another address.
                self.addrs.insert(slot, addr);
                self.peers.insert(slot, tx);
            }
        }
        // Invariant: no code panics while holding this lock.
        let announced_ids: BTreeMap<u64, u64> = self
            .members
            .lock()
            .expect("members lock poisoned")
            .iter()
            .filter(|(_, (_, at))| now.duration_since(*at) < ANNOUNCE_TTL)
            .map(|(slot, (id, _))| (*slot, *id))
            .collect();
        // Only once no group needs them.
        let removed = self.meta.nodes_out();
        let table = self.meta.placement();
        {
            let meta = &self.status[layout::META_GROUP as usize].members;
            // Invariant: no code panics while holding this lock.
            let meta = meta.lock().expect("members lock poisoned");
            self.nodes.clear();
            self.nodes
                .extend(meta.0.iter().chain(&meta.1).map(|&v| slot_of(v)));
        }
        self.nodes.sort_unstable();
        self.nodes.dedup();
        let retention = self.cdc_retention.load(Ordering::Relaxed);
        let window = self.live_window();
        // Older entries count for nothing: dropping them keeps the map to
        // the members heard from lately.
        self.heard.retain(|_, t| now.duration_since(*t) < window);
        for (group, mut x) in self.store.replicas_mut() {
            // This node's replica of the group, 0 for none.
            let me = x.id();
            x.set_cdc_retention(retention);
            let (voters, learners) = x.conf();
            // Not every node votes in the meta group.
            let learns = group == layout::META_GROUP && learners.contains(&me);
            let settled = (voters.contains(&me) || learns)
                && !voters
                    .iter()
                    .chain(&learners)
                    .any(|&v| v != me && slot_of(v) == slot_of(me));
            let s = &self.status[group as usize];
            {
                // Invariant: no code panics while holding this lock.
                let mut m = s.members.lock().expect("members lock poisoned");
                if m.0 != voters || m.1 != learners {
                    *m = (voters.clone(), learners.clone());
                }
            }
            s.member.store(u64::from(settled), Ordering::Relaxed);
            s.log_bytes.store(x.log_bytes(), Ordering::Relaxed);
            let installed = x.snapshots_installed();
            if s.snapshots_installed.swap(installed, Ordering::Relaxed) < installed {
                tracing::info!(
                    group,
                    "installed a copy of the group: its log no longer had what this node lacked"
                );
            }
            if !x.is_leader() {
                // Only a leader knows whom it hears from.
                // Invariant: no code panics while holding this lock.
                let mut live = s.live.lock().expect("live lock poisoned");
                if !live.is_empty() {
                    live.clear();
                }
                drop(live);
                if group == layout::META_GROUP {
                    self.placing = None;
                } else {
                    follow_table(&mut x, group, &table, self.id, |_| false, |_, _| None);
                }
                continue;
            }
            if let Some(p) = table.groups.get(&group) {
                let done =
                    placement::carried(p, x.conf_placed(), &voters, &learners, x.conf_settled());
                if s.placed.fetch_max(done, Ordering::Relaxed) < done {
                    self.announced.changed.notify_one();
                }
            }
            {
                for &v in voters.iter().chain(&learners) {
                    if v == me || x.matched(v).is_some() {
                        self.heard.insert(v, now);
                    }
                }
                let heard = &self.heard;
                let live: Vec<u64> = voters
                    .iter()
                    .chain(&learners)
                    .copied()
                    .filter(|v| {
                        heard
                            .get(v)
                            .is_some_and(|t| now.duration_since(*t) < window)
                    })
                    .collect();
                // Invariant: no code panics while holding this lock.
                *s.live.lock().expect("live lock poisoned") = live;
            }
            // How much of the log a member holds, if it is live: heard from
            // within the window, not only since raft-rs last cleared its
            // flag (R-REPL-4b).
            let heard = &self.heard;
            let live = |id: u64| {
                heard
                    .get(&id)
                    .is_some_and(|t| now.duration_since(*t) < window)
            };
            let matched = |x: &Replica, id: u64| live(id).then(|| x.progress(id)).flatten();
            let addrs = &self.addrs;
            let reachable = |slot: u64| addrs.contains_key(&slot);
            if group != layout::META_GROUP {
                follow_table(&mut x, group, &table, self.id, reachable, matched);
                continue;
            }
            // A leader on a removed node hands its leadership on first: it
            // never removes itself.
            if must_hand_off(me, &removed) {
                let order = |v: &[u64]| {
                    let known = self.meta.nodes();
                    let mut all = placement::leaders(group, v, &self.nodes, &table, &known);
                    all.retain(|v| !removed.contains(&slot_of(*v)));
                    all
                };
                if !x.transferring()
                    && !x.rests()
                    && let Some(to) = x.transfer_target(order)
                {
                    x.transfer_leader(to);
                    tracing::info!(group, to, "handing leadership away from a removed node");
                }
                continue;
            }
            let placing = self.placing.get_or_insert_with(|| Placing {
                since: now,
                heard: BTreeMap::new(),
                proposed: None,
            });
            // The first table says what the founders made, so it comes before
            // any other node joins them.
            if table.version == 0 {
                if placing.may_propose((0, 0), now) {
                    let Founding {
                        slots,
                        factor,
                        groups,
                    } = &self.founding;
                    x.propose_placement(&first_placement(1..*groups, slots, *factor));
                    placing.proposed = Some(((0, 0), now));
                }
                continue;
            }
            // By then it heard from every node that is up.
            if now.duration_since(placing.since) >= window {
                let live = |id: u64| id == me || live(id);
                let members = voters.iter().chain(&learners).copied();
                let nodes = placing.nodes(members, live, &self.meta.nodes(), now);
                let dir = self.meta.directory();
                let of = (table.version, dir.version);
                if placing.may_propose(of, now) {
                    let placed = |r| self.announced.placed(r);
                    // Replicas first: shards move between groups that rest.
                    let steps = match plan_placement(&table, &nodes, &dir.busy(), placed) {
                        Some(c) => ShardSteps {
                            place: Some(c),
                            ..Default::default()
                        },
                        None => plan_shards(&table, &dir, &nodes),
                    };
                    if steps != ShardSteps::default() {
                        placing.proposed = Some((of, now));
                    }
                    if let Some(c) = steps.place {
                        tracing::info!(change = ?c.groups, "proposed where replicas go");
                        x.propose_placement(&c);
                    }
                    for s in steps.shards {
                        tracing::info!(step = ?s, "proposed where a shard goes");
                        x.propose_shard_step(s);
                    }
                }
            }
            let last = x.last_index();
            let known = self.meta.nodes();
            let sites = Sites::of(&known, voters.iter().copied());
            if let Some(c) = plan_member_change(
                table.factor as usize,
                &sites,
                table.home_of(group),
                &voters,
                &learners,
                &announced_ids,
                &removed,
                me,
                reachable,
                |id| matched(&x, id),
                last,
            ) && x.propose_conf_change(c, 0)
            {
                tracing::info!(group, change = ?c, "proposed a membership change");
            }
        }
    }

    /// In each group this node leads, begin to order it, then install what
    /// the meta group's directory holds for it and its catalog lacks
    /// (R-PART-6). One of these in flight per group: another follows once it
    /// applied, or after [`INSTALL_RETRY`] if it was lost.
    fn install_catalogs(&mut self) {
        let dir = self.meta.directory();
        let now = Instant::now();
        for (group, mut x) in self.store.replicas_mut() {
            if !x.is_leader() {
                continue;
            }
            // Ordered before it has any keyspace, and so any request.
            if group != layout::META_GROUP && !x.is_ordered() {
                let last = self.begun.get(&group);
                if last.is_none_or(|at| now.duration_since(*at) >= INSTALL_RETRY)
                    && x.propose_order()
                {
                    self.begun.insert(group, now);
                }
                continue;
            }
            x.tell_moves(&dir);
            if dir.version <= x.db().catalog_version() {
                continue;
            }
            let after = x.db().catalog_installs();
            if self
                .installs
                .get(&group)
                .is_some_and(|(a, at)| *a == after && now.duration_since(*at) < INSTALL_RETRY)
            {
                continue;
            }
            match x.db().catalog_behind(&dir) {
                Ok(Some(i)) => {
                    if x.propose_install(&i) {
                        self.installs.insert(group, (after, now));
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    static LOG: Limiter = Limiter::every(10);
                    if let Some(skipped) = LOG.allow() {
                        tracing::warn!(group, error = %e, skipped, "cannot compare a group's catalog");
                    }
                }
            }
        }
    }

    /// Thread 0, which applies the table of placements: open the groups that it
    /// names and this node does not know yet, for the others to find.
    fn open_groups(&mut self) {
        if self.thread != 0 {
            return;
        }
        let last = last_group(&self.meta.placement());
        if last < self.groups.count() {
            return;
        }
        match (self.groups).open(&self.store, last, self.recovery.as_deref()) {
            Ok(_) => self.wakers.wake_all(),
            // Invariant: as for any failed storage, the node must not go on.
            Err(e) => {
                fatal(&e);
                std::process::abort();
            }
        }
    }

    /// Drive those that were opened since, if they are this thread's.
    fn find_groups(&mut self) {
        let known = self.groups.count();
        if known == self.known {
            return;
        }
        self.known = known;
        for group in self.store.find_own() {
            // Invariant: the store just named it.
            let mut x = self.store.replica(group).expect("the group is open");
            begin_order(&mut x, group, self.limits, &self.order_clients);
            tracing::info!(group, "a group began");
        }
    }

    /// Once this thread has applied a schema change to the directory, wake the
    /// others, which install it in the groups they lead.
    fn spread_directory(&mut self) {
        if self.thread != 0 {
            return;
        }
        let version = self.meta.directory().version;
        if version != self.directory_seen {
            self.directory_seen = version;
            self.wakers.wake_all();
        }
    }

    /// Tell the log writer which write this thread waits for, and return
    /// whether that is durable already: the writer may have looked just before.
    fn log_is_ready(&self) -> bool {
        let first = self.first_job;
        self.wakers.wait_for(self.thread, first);
        match self.store.log_writer().completed() {
            Ok(done) => first.is_some_and(|job| job <= done),
            Err(e) => {
                // Invariant: nothing continues on a log that failed, whether or
                // not one of this thread's groups waits for it.
                fatal(&e);
                std::process::abort();
            }
        }
    }

    /// Tell the replica about every tick period that has ended.
    fn catch_up_clock(&mut self) {
        let now = Instant::now();
        if now < self.next_tick {
            return;
        }
        let tick = self.cfg.tick;
        let periods = 1 + ((now - self.next_tick).as_nanos() / tick.as_nanos()) as u64;
        let nodes = self.debts.lately(now);
        let mut debt: Option<Debt> = None;
        for (group, mut x) in self.store.replicas_mut() {
            x.tick_elapsed(periods);
            if let Some(q) = x.quorum_debt(|id| nodes.get(&slot_of(id)).copied())
                && debt.is_none_or(|d| q.pressure() > d.pressure())
            {
                debt = Some(q);
            }
            // With the meta group, the groups that its table names have to
            // recover too: they open first.
            let opened = group != layout::META_GROUP
                || x.applied() >= x.committed()
                    && last_group(&self.meta.placement()) < self.groups.count();
            if opened
                && x.take_recovered()
                && let Some(b) = &self.recovery
            {
                b.recovered();
            }
        }
        // Invariant: no code panics while holding this lock.
        *self.quorum_debt[self.thread]
            .lock()
            .expect("debt lock poisoned") = debt;
        self.next_tick += tick * periods as u32;
    }

    /// Handle one input. Returns the acknowledgement channel on shutdown.
    fn input(&mut self, i: Input) -> Option<smpsc::Sender<()>> {
        if let Some(bytes) = i.admitted_bytes() {
            self.admission.release(bytes);
        }
        match i {
            Input::Raft(group, m) => {
                use zeta_replica::raft::prelude::MessageType;
                let mut x = self.store.replica_mut(group)?;
                if m.to != x.id() {
                    // For a replica of this slot that no longer exists: it
                    // left, or its data was lost and another replaced it
                    // (E-0114).
                    return None;
                }
                // Appends carry the leader's commit index (heartbeats the
                // part of it this node holds): readiness waits until this
                // node has applied it (R-K8S-5).
                // A snapshot's index is committed too.
                let t = m.get_msg_type();
                let commit = match t {
                    MessageType::MsgAppend | MessageType::MsgHeartbeat => Some(m.commit),
                    MessageType::MsgSnapshot => Some(m.get_snapshot().get_metadata().index),
                    _ => None,
                };
                if let Some(commit) = commit {
                    let s = &self.status[group as usize];
                    s.leader_commit.fetch_max(commit, Ordering::Relaxed);
                    if s.contact_since.load(Ordering::Relaxed) == 0 {
                        let now = Instant::now().duration_since(self.epoch).as_nanos() as u64;
                        s.contact_since.store(now.max(1), Ordering::Relaxed);
                    }
                }
                x.step(m);
            }
            Input::Peer(group, m) => {
                if let Some(mut x) = self.store.replica_mut(group) {
                    x.step_peer(m);
                }
            }
            Input::CreateKeyspace(group, name, idx, changes, home, reply) => {
                let t = self.token(Waiter::Write(reply, Instant::now()));
                let groups = self.groups.count();
                self.propose(
                    group,
                    Proposal::CreateKeyspace(t, name, idx, changes, home, groups),
                );
            }
            Input::CreateIndex(group, ks, idx, reply) => {
                let t = self.token(Waiter::Write(reply, Instant::now()));
                self.propose(group, Proposal::CreateIndex(t, ks, idx));
            }
            Input::RegisterSession(group, shard, id, reply) => {
                let t = self.token(Waiter::Write(reply, Instant::now()));
                self.propose(group, Proposal::RegisterSession(t, shard, id));
            }
            Input::Nodes(group, req, reply)
                if matches!(
                    req.action(),
                    Action::Replicate | Action::Groups | Action::Home
                ) =>
            {
                match self.new_table(req) {
                    Ok(c) => {
                        let t = self.token(Waiter::Write(reply, Instant::now()));
                        self.propose(group, Proposal::Placement(t, c));
                    }
                    Err(e) => {
                        let _ = reply.send(Answer::refused(e, Instant::now()));
                    }
                }
            }
            Input::Nodes(group, req, reply) => match self.node_change(group, req) {
                Ok(c) => {
                    let t = self.token(Waiter::Write(reply, Instant::now()));
                    if matches!(c, NodeChange::Remove(_)) {
                        self.removing = Some(t);
                    }
                    self.propose(group, Proposal::Nodes(t, c));
                }
                Err(e) => {
                    let _ = reply.send(Answer::refused(e, Instant::now()));
                }
            },
            // As for the replication factor: ask again once there is a table.
            Input::SendShard(_, _, _, reply) if self.meta.placement().version == 0 => {
                let e = Error::NotLeader { leader: None };
                let _ = reply.send(Answer::refused(e, Instant::now()));
            }
            Input::SendShard(group, keyspace, to, reply) => {
                let t = self.token(Waiter::Write(reply, Instant::now()));
                self.propose(group, Proposal::SendShard(t, keyspace, to));
            }
            Input::Read(group, reply) => {
                // Draining a long queue takes time: the lease check must see
                // the current time.
                self.catch_up_clock();
                let t = self.token(Waiter::Read(reply));
                self.replica(group).read(t);
            }
            Input::Order(group, all) => self.orders.entry(group).or_default().extend(all),
            Input::Part(group, part, turn) => {
                if turn.take() {
                    self.orders.entry(group).or_default().push(part);
                }
            }
            Input::OrderRead(group, names, at, reply) => {
                // Only a leader that surely still leads knows of everything
                // that was answered before now. Without a lease it asks the
                // others first (R-HA-2).
                self.catch_up_clock();
                let x = self.replica(group);
                if x.is_leader() && x.lease_ticks_left() == 0 {
                    drop(x);
                    let t = self.token(Waiter::OrderRead((group, names, at, reply)));
                    self.replica(group).read(t);
                } else {
                    drop(x);
                    self.order_read((group, names, at, reply));
                }
            }
            // Looked at by the ready that follows every input.
            Input::CatchUp(group, ts, index, reply) => self.behind.push((group, ts, index, reply)),
            Input::Tell(group) => {
                if let Some(o) = self.replica(group).ordered() {
                    o.tell();
                }
            }
            Input::Kill => unreachable!("handled by the loop"),
            // Handled by the ready that follows every input.
            Input::Persisted => self.wakers.woken(self.thread),
            Input::Shutdown(ack) => {
                self.hand_off();
                return Some(ack);
            }
        }
        None
    }

    /// A strong read of an ordered group, which this replica surely led after
    /// it came: take the timestamp to read at.
    fn order_read(&mut self, (group, names, at, reply): AskedRead) {
        let now = zeta_core::hlc::millis(self.hlc.wall());
        let mut x = self.replica(group);
        let ts = match x.orders() {
            true => {
                let clock = x.order_reads().clock();
                if at.is_some_and(|at| at > clock.max(zeta_core::hlc::from_millis(now))) {
                    // Nothing was read there, and a request must not move the
                    // clock.
                    let resolved = x.db().commit_ts();
                    Err(Error::NotResolved { resolved })
                } else {
                    let ts = x.ordered().and_then(|o| o.read_at(now, at));
                    ts.ok_or(Error::NotLeader { leader: None })
                }
            }
            false => Err(Error::NotLeader { leader: None }),
        };
        let came = at.is_none().then(|| x.committed());
        drop(x);
        match ts {
            Ok(ts) => self.order_reads.push(OrderRead {
                group,
                ts,
                came,
                names,
                reply,
            }),
            Err(e) => {
                let _ = reply.send(Err(e));
            }
        }
    }

    /// Hand the ordered groups what came for them.
    fn step_orders(&mut self) {
        for r in std::mem::take(&mut self.permitted) {
            self.order_read(r);
        }
        for (group, all) in &mut self.orders {
            if all.is_empty() {
                continue;
            }
            // With room for as many again.
            let room = Vec::with_capacity(all.len());
            let (group, all) = (*group, std::mem::replace(all, room));
            let Some(mut x) = self.store.replica_mut(group) else {
                continue;
            };
            // The meta group only hears which shards moved.
            if x.orders() || group == layout::META_GROUP {
                if let Err(e) = x.step_orders(all).and_then(|()| x.run_order()) {
                    fatal(&e);
                    std::process::abort();
                }
                continue;
            }
            drop(x);
            for m in all {
                if let Message::Part { id, .. } = m {
                    let m = Message::NotYet { id, from: group };
                    send_order(
                        &self.wakers,
                        &self.peers,
                        &self.order_clients,
                        |_| None,
                        vec![(To::Client, m)],
                    );
                }
            }
        }
    }

    /// Hand each group this node leads to the first that is to lead it of those
    /// that can at once, or else to its most caught-up live follower
    /// (R-PART-9); Raft completes a transfer once the follower has everything. Called on every pass while stopping, so a transfer Raft
    /// dropped (it gives up after an election timeout) is tried again.
    fn hand_off(&mut self) {
        if self.single {
            return;
        }
        let (table, known) = (self.meta.placement(), self.meta.nodes());
        for (group, mut x) in self.store.replicas_mut() {
            let order = |v: &[u64]| placement::leaders(group, v, &self.nodes, &table, &known);
            if x.is_leader()
                && !x.transferring()
                && let Some(to) = x.transfer_target(order)
            {
                x.transfer_leader(to);
            }
        }
    }

    /// The change that a request for another replication factor, another
    /// number of groups or another home asks for.
    fn new_table(&self, req: pb::NodesRequest) -> Result<PlacementChange, Error> {
        let (mut factor, mut in_use, mut home) = (None, None, None);
        match req.action() {
            Action::Groups => in_use = Some(req.groups),
            Action::Home => home = Some((req.group, req.home)),
            _ => factor = Some(req.replication_factor),
        }
        if factor == Some(0) {
            return Err(Error::InvalidArgument(
                "every group needs at least one replica".into(),
            ));
        }
        if in_use.is_some_and(|n| n == 0 || n >= MAX_GROUPS) {
            return Err(Error::InvalidArgument(format!(
                "a cluster has 1 to {} groups",
                MAX_GROUPS - 1
            )));
        }
        let table = self.meta.placement();
        if table.version == 0 {
            // The cluster is still forming. Nothing has run: the client asks
            // again until it has.
            return Err(Error::NotLeader { leader: None });
        }
        Ok(PlacementChange {
            after: table.version,
            factor,
            in_use,
            home,
            groups: Vec::new(),
        })
    }

    /// The change a node request asks of the table of nodes, checked against
    /// it. A removal must leave the cluster working (R-REPL-4b): most of the
    /// nodes left must be live, and most of those that vote in the meta group.
    /// The other groups take care of themselves: each moves its replicas away
    /// before a node is out. A follower checks nothing: its proposal fails
    /// anyway.
    fn node_change(&mut self, group: u32, req: pb::NodesRequest) -> Result<NodeChange, Error> {
        if req.slots.len() > zeta_core::db::MAX_NODE_CHANGE {
            return Err(Error::LimitExceeded("nodes in a request"));
        }
        let table = self.meta.nodes();
        let now = Instant::now();
        let window = self.live_window();
        let heard = self.heard.clone();
        let me = self.id;
        // Elected just now, it may not have been noted yet.
        let noted = self.leaders[group as usize].load(Ordering::Acquire) == me;
        let new = !noted || now.duration_since(self.led_since) < window;
        let removing = self.removing.is_some_and(|t| self.waiting.contains_key(&t));
        let x = self.replica(group);
        let me = x.id();
        let action = req.action();
        let remove = match action {
            Action::List | Action::Replicate | Action::Groups | Action::Home => {
                return Err(Error::InvalidArgument("that changes no node".into()));
            }
            Action::Located => {
                let longest = req.zone.len().max(req.region.len());
                let told = (1..=zeta_core::db::MAX_ZONE_BYTES).contains(&longest);
                return match req.slots.as_slice() {
                    [slot] if told => Ok(NodeChange::Located {
                        slot: *slot,
                        zone: req.zone,
                        region: req.region,
                    }),
                    _ => Err(Error::InvalidArgument(format!(
                        "say of one node in which zone or region it runs, in at most {} bytes each",
                        zeta_core::db::MAX_ZONE_BYTES
                    ))),
                };
            }
            Action::Admit => {
                if req.slots.is_empty() {
                    return Err(Error::InvalidArgument("name the nodes to admit".into()));
                }
                if let Some(s) = req
                    .slots
                    .iter()
                    .find(|s| !table.get(s).is_some_and(|n| n.removed))
                {
                    return Err(Error::InvalidArgument(format!("node {s} is not removed")));
                }
                return Ok(NodeChange::Admit(req.slots));
            }
            Action::Remove => req.slots,
            Action::Evacuate => {
                let slots: Vec<u64> = table
                    .iter()
                    .filter(|(_, n)| match (&*req.zone, &*req.region) {
                        (zone, "") => n.zone == zone,
                        ("", region) => n.region == region,
                        _ => false,
                    })
                    .filter(|(_, n)| !n.removed)
                    .map(|(&s, _)| s)
                    .collect();
                if req.zone.is_empty() == req.region.is_empty() {
                    return Err(Error::InvalidArgument(
                        "name the zone or the region to remove the nodes of".into(),
                    ));
                }
                if slots.is_empty() {
                    let (what, name) = match &*req.region {
                        "" => ("zone", req.zone),
                        r => ("region", r.into()),
                    };
                    return Err(Error::InvalidArgument(format!(
                        "no node that is not removed reported {what} {name:?}"
                    )));
                }
                slots
            }
        };
        if remove.is_empty() {
            return Err(Error::InvalidArgument("name the nodes to remove".into()));
        }
        if !x.is_leader() {
            return Ok(NodeChange::Remove(remove));
        }
        let (voters, learners) = x.conf();
        if let Some(s) = remove.iter().find(|&&s| {
            !voters.iter().chain(&learners).any(|&v| slot_of(v) == s) && !table.contains_key(&s)
        }) {
            return Err(Error::InvalidArgument(format!("there is no node {s}")));
        }
        // Its nodes are not in the table yet, so the checks would miss them.
        if removing {
            return Err(Error::InvalidArgument(
                "other nodes are being removed just now; try again".into(),
            ));
        }
        let gone = |v: u64| {
            let s = slot_of(v);
            remove.contains(&s) || table.get(&s).is_some_and(|n| n.removed)
        };
        let live = |v: u64| {
            v == me
                || heard
                    .get(&v)
                    .is_some_and(|t| now.duration_since(*t) < window)
        };
        // Of the nodes these replicas are on, those left and those live.
        let left = |ids: &[u64]| -> (usize, usize) {
            let mut nodes = BTreeMap::<u64, bool>::new();
            for &v in ids.iter().filter(|&&v| !gone(v)) {
                *nodes.entry(slot_of(v)).or_default() |= live(v);
            }
            (nodes.len(), nodes.values().filter(|l| **l).count())
        };
        // Every node is a member of the meta group, whose leader this is.
        let everyone = [voters.clone(), learners].concat();
        for (ids, of) in [
            (everyone, "nodes"),
            (voters, "nodes that vote in the meta group"),
        ] {
            let (left, live) = left(&ids);
            if left == 0 {
                return Err(Error::InvalidArgument(format!(
                    "that would remove all {of} of the cluster"
                )));
            }
            if live * 2 <= left {
                // A new leader has yet to hear from the others: ask again.
                if new {
                    return Err(Error::NotLeader { leader: None });
                }
                return Err(Error::InvalidArgument(format!(
                    "that would leave {live} live of {left} {of}, not a majority"
                )));
            }
        }
        Ok(NodeChange::Remove(remove))
    }

    /// How recently a member must have been heard from to count as live:
    /// two election timeouts.
    fn live_window(&self) -> Duration {
        self.cfg.tick * 2 * self.cfg.tuning.election_ticks as u32
    }

    fn token(&mut self, w: Waiter) -> Token {
        let t = self.next_token;
        self.next_token += 1;
        self.waiting.insert(t, w);
        t
    }

    fn propose(&mut self, group: u32, p: Proposal) {
        self.replica(group).propose(p);
    }

    /// A group of a client request, which goes only to one that is open
    /// (`Ctx::locate`).
    fn replica(&mut self, group: u32) -> zeta_replica::store::Guard<'_> {
        // Invariant: as said above.
        self.store
            .replica_mut(group)
            .expect("requests name groups the store holds")
    }

    fn leads_any(&self) -> bool {
        self.store
            .groups()
            .any(|r| self.store.replica(r).is_some_and(|x| x.is_leader()))
    }

    fn ready(&mut self) {
        let Driver {
            store,
            peers,
            removed,
            led_since,
            waiting,
            leaders,
            announced,
            status,
            storage,
            first_job,
            maintains,
            maintain_every,
            next_maintain,
            next_tick,
            epoch,
            cfg,
            wakers,
            order_reads,
            hlc,
            behind,
            order_clients,
            unsent,
            permitted,
            ..
        } = self;
        *first_job = None;
        *unsent = false;
        let mut gave = false;
        let began = Instant::now();
        for (group, mut x) in store.replicas_mut() {
            let mut send = |msgs: Vec<RaftMessage>| {
                for m in msgs {
                    if let Some(p) = peers.get(&slot_of(m.to)) {
                        p.send(PeerMsg::Raft(group, m));
                    }
                }
            };
            // Each entry's replies leave as soon as it is applied.
            // What is found committed below is known to be from here on. No
            // clock is read for each group while nobody waits for an answer.
            let committed = if waiting.is_empty() {
                began
            } else {
                Instant::now()
            };
            let answer = |result, taken| Answer {
                result,
                times: Times {
                    taken,
                    committed,
                    applied: Instant::now(),
                },
            };
            let mut reply = |all: &mut Vec<(Token, u64, Result<Reply, Error>)>| {
                let all = all.drain(..).filter_map(|(t, _, r)| {
                    let Some(Waiter::Write(tx, taken)) = waiting.remove(&t) else {
                        return None;
                    };
                    Some((tx, answer(r, taken)))
                });
                answer_all(all.collect(), |(tx, a): (ReplyTx, Answer)| {
                    let _ = tx.send(a);
                });
            };
            if let Err(e) = x.handle_ready_with(Some(&mut send), Some(&mut reply)) {
                // Invariant: a replica whose storage failed must not continue
                // (it may have lost data it acknowledged to its peers).
                fatal(&e);
                std::process::abort();
            }
            // The status first, then the leader with Release: a reader
            // that sees the leader sees a status at least this new.
            let s = &status[group as usize];
            s.commit.store(x.committed(), Ordering::Relaxed);
            s.applied.store(x.applied(), Ordering::Relaxed);
            s.last_index.store(x.last_index(), Ordering::Relaxed);
            let mark = x.db().write_mark();
            if s.write_mark.swap(mark, Ordering::Relaxed) != mark {
                s.written.notify_waiters();
            }
            s.lease.store(x.lease_ticks_left(), Ordering::Relaxed);
            let leader = x.leader_id();
            // The leader before the term: whoever finds this node leading
            // both before and after reading the term has its own term, not
            // a successor's.
            let was = leaders[group as usize].swap(leader, Ordering::AcqRel);
            s.term.store(x.term(), Ordering::Release);
            let me = x.id();
            let catalog = x.db().catalog_version();
            let changed = s.catalog.swap(catalog, Ordering::Relaxed) != catalog;
            if leader != 0 && leader == me && (leader != was || changed) {
                announced.changed.notify_one();
            }
            if leader != was && leader != 0 && leader == me {
                tracing::info!(group, term = x.term(), "leading a group");
                if group == layout::META_GROUP {
                    *led_since = Instant::now();
                }
            } else if leader != was && was != 0 && was == me {
                let next = (leader != 0).then_some(leader);
                tracing::info!(group, term = x.term(), next, "no longer leading a group");
            }
            let stale = s.stale_reads_at.load(Ordering::Relaxed);
            x.want_fresh(stale != 0 && now_ms().saturating_sub(stale) < FRESH_WANTED_FOR_MS);
            x.publish_read_gate(zeta_replica::lease_until(
                x.lease_ticks_left(),
                next_tick.saturating_duration_since(*epoch).as_nanos() as u64,
                cfg.tick.as_nanos() as u64,
            ));
            *first_job = (*first_job).into_iter().chain(x.awaited_job()).min();
            let mut out = x.take_output();
            if removed.load(Ordering::Acquire) {
                out.messages.clear();
                out.peer_messages.clear();
            }
            for m in out.messages {
                if let Some(p) = peers.get(&slot_of(m.to)) {
                    p.send(PeerMsg::Raft(group, m));
                }
            }
            for m in out.peer_messages {
                if let Some(p) = peers.get(&slot_of(m.to)) {
                    p.send(PeerMsg::Peer(group, m));
                }
            }
            if !out.order.is_empty() {
                let leader = |g: u32| {
                    let id = leaders[g as usize].load(Ordering::Acquire);
                    (id != 0)
                        .then(|| slot_of(id))
                        .or_else(|| Some(announced.leader(g, Instant::now())).filter(|n| *n != 0))
                };
                send_order(wakers, peers, order_clients, leader, out.order);
            }
            // The group that gets it may wait for this one's replica here.
            gave |= out.gave;
            *unsent |= x.order_unsent();
            if x.is_ordered() && s.order_reads.get().is_none() {
                let _ = s.order_reads.set(x.order_reads().clone());
            }
            if order_reads.iter().any(|r| r.group == group) {
                let leads = x.orders();
                let now = zeta_core::hlc::millis(hlc.wall());
                order_reads.retain_mut(|r| {
                    if r.group != group || r.reply.is_closed() {
                        return r.group != group;
                    }
                    let done = match leads {
                        false => Err(Error::NotLeader { leader: None }),
                        true if x.may_read(now, &mut r.ts, &mut r.came, r.names.as_ref()) => {
                            Ok(r.ts)
                        }
                        true => return true,
                    };
                    let (tx, _) = oneshot::channel();
                    let _ = std::mem::replace(&mut r.reply, tx).send(done);
                    false
                });
            }
            if !behind.is_empty() {
                behind.retain_mut(|(r, ts, index, reply)| {
                    if *r != group || reply.is_closed() {
                        return *r != group;
                    }
                    if !x.caught_up(*ts, *index) {
                        return true;
                    }
                    let (tx, _) = oneshot::channel();
                    let _ = std::mem::replace(reply, tx).send(());
                    false
                });
            }
            for (t, _, r) in out.replies {
                if let Some(Waiter::Write(tx, taken)) = waiting.remove(&t) {
                    let _ = tx.send(answer(r, taken));
                }
            }
            for (t, r) in out.reads {
                match (waiting.remove(&t), r) {
                    (Some(Waiter::Read(tx)), r) => drop(tx.send(r)),
                    (Some(Waiter::OrderRead(read)), Ok(())) => permitted.push(read),
                    (Some(Waiter::OrderRead((.., tx))), Err(e)) => drop(tx.send(Err(e))),
                    _ => {}
                }
            }
        }
        if gave {
            wakers.wake_all();
        }
        let now = Instant::now();
        let due = *maintains
            && (now >= *next_maintain
                || store.engine().active_bytes() >= store.engine().memtable_bytes());
        if !due {
            return;
        }
        *next_maintain = now + *maintain_every;
        if let Err(e) = store.maintain() {
            // Invariant: as above, a failed log or engine is fatal.
            fatal(&e);
            std::process::abort();
        }
        if store.engine().frozen() > 0 {
            storage.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::lsm::LsmOptions;
    use zeta_core::vfs::SimVfs;

    /// The storage threads work on while any replica thread still hands its
    /// groups off, and end with the last one.
    // spec: R-HA-4
    #[test]
    fn storage_threads_outlive_all_but_the_last_replica_thread() {
        let vfs = Arc::new(SimVfs::new());
        let engine = Arc::new(Lsm::open(vfs, "s", LsmOptions::default()).unwrap());
        let gauges = Arc::new(metrics::Gauges::new(2));
        let first = Arc::new(StorageThreads::start(&engine, &gauges));
        let last = first.clone();
        drop(first);
        engine.write(|w| w.insert(b"a", b"1")).unwrap();
        engine.freeze(1);
        last.wake();
        let until = Instant::now() + Duration::from_secs(10);
        while engine.frozen() > 0 {
            assert!(Instant::now() < until, "nothing flushes any more");
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(last);
        // They were joined, so nothing else holds the engine.
        assert_eq!(Arc::strong_count(&engine), 1);
    }
}
