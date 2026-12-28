//! Simulation of ordered groups (`zeta_replica::order`, step 3 of
//! proposals/ordered-groups.md) on real Raft logs and the real engine.
//!
//! Nodes hold three ordered groups and the meta group on one engine and one log
//! each, as in a server: three nodes all of them, or five nodes three replicas
//! of each group, or six nodes whose replicas move and which lose their disks
//! (R-PART-7). An index is created on the way. Transactions, sessions' requests that are
//! sent again, strong reads, reads at any replica's timestamp and change
//! feeds run while messages are lost, repeated and late, clocks are off,
//! disks are slow, nodes crash or are cut off, and leaders hand over. In the
//! end the agreed logs, one transaction after another in the order of places,
//! are run on the reference model, and everything anybody was told or read
//! must be what the model says.
//!
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message as _;
use zeta_core::coord::Share;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::workers::{Piece, Workers};
use zeta_core::*;
use zeta_proto::{self as wire, ipb};
use zeta_replica::log::{LogJob, LogWriter};
use zeta_replica::membership::{Members, founding_members, slot_of};
use zeta_replica::order::{Answer, Body, Id, Limits, Message, Name, Names, Sent, To};
use zeta_replica::store::{Guard, Store};
use zeta_replica::{Ack, Prepared, Proposal, ReplicaConfig, Tuning, raft};

mod moving;
mod orders;
use moving::{Carried, FACTOR, Mover, TICK_MS};
use orders::{dump, env, indexes, keyspace, part, seeds};

const GROUPS: u32 = 3;
/// The meta group. The numbers used here are one lower than the store's, whose
/// 0 is the meta group.
const META: u32 = GROUPS;
const ALL: u32 = GROUPS + 1;
const START_MS: u64 = 1_000_000;
/// How long requests and faults go on, and how long all has to settle after.
const LOAD_MS: u64 = 3_000;
const CALM_MS: u64 = 10_000;
const REQUESTS: usize = 240;
/// Two of them share each client session.
const SENDERS: usize = 4;

/// Several cores, whose work gets done in any order.
struct Cores {
    rng: Mutex<SimRng>,
    width: usize,
}

impl Workers for Cores {
    fn width(&self) -> usize {
        self.width
    }

    fn least(&self) -> usize {
        1
    }

    fn run(&self, mut all: Vec<Piece>) {
        let mut rng = self.rng.lock().unwrap();
        while !all.is_empty() {
            let i = rng.range(0, all.len() as u64) as usize;
            all.swap_remove(i)();
        }
    }
}

/// Log writes completed when the simulation says so; lost in a crash.
#[derive(Default)]
struct Writer {
    jobs: Mutex<VecDeque<LogJob>>,
    done: AtomicU64,
    slow: AtomicBool,
}

impl Writer {
    fn run_one(&self) -> bool {
        let Some(job) = self.jobs.lock().unwrap().pop_front() else {
            return false;
        };
        job.write().unwrap();
        job.file.sync_data().unwrap();
        self.done.store(job.number, Ordering::Release);
        true
    }

    /// Some of what was queued got to the file, in order and unsynced.
    fn crash(&self, rng: &mut SimRng) {
        for job in self.jobs.lock().unwrap().drain(..) {
            if !rng.chance(1, 2) {
                break;
            }
            job.write().unwrap();
        }
    }
}

impl LogWriter for Writer {
    fn submit(&self, job: LogJob) -> std::io::Result<()> {
        self.jobs.lock().unwrap().push_back(job);
        Ok(())
    }
    fn wait_all(&self) -> std::io::Result<()> {
        while self.run_one() {}
        Ok(())
    }
    fn wait_for(&self, job: u64) -> std::io::Result<()> {
        while self.completed()? < job && self.run_one() {}
        Ok(())
    }
    fn completed(&self) -> std::io::Result<u64> {
        Ok(self.done.load(Ordering::Acquire))
    }
}

struct Node {
    /// Its slot, and an incarnation once it lost its disk.
    id: u64,
    wall: Arc<AtomicU64>,
    /// How far its clock is ahead.
    skew: u64,
    vfs: SimVfs,
    writer: Arc<Writer>,
    store: Option<Store>,
    /// Snapshots each group has installed since the node was opened.
    installs: Vec<u64>,
    /// While down.
    restart_at: Option<u64>,
}

struct Tx {
    /// In the order that it names them.
    groups: Vec<u32>,
    parts: BTreeMap<u32, Arc<Body>>,
    origin: Option<Origin>,
    started: u64,
    answers: BTreeMap<u32, Answer>,
    replied: Option<TxnOutcome>,
    /// What the client knows, and since when.
    known: Option<(bool, u64)>,
    /// It came to nothing, though not for its conditions: a session sends it
    /// again.
    nothing: bool,
}

/// Sends one request after another in a session, each until it has a reply.
/// They name the group that has the session first, and others or not. The
/// session's other sender has the other sequence numbers.
struct Sender {
    id: u128,
    group: u32,
    registered: bool,
    seq: u64,
    /// By group, that of the session first.
    part: Option<Vec<(u32, Arc<Body>)>>,
    attempt: Option<Id>,
    /// When to try again, or to send the next.
    at: u64,
}

struct Read {
    ts: u64,
    group: u32,
    node: usize,
    term: u64,
    name: Name,
    started: u64,
    /// It scans the group too.
    all: bool,
}

/// A consumer of a group's change feed, and the records it has.
#[derive(Default)]
struct Consumer {
    cursor: Option<Vec<u8>>,
    records: BTreeMap<Tuple, Record>,
}

enum Event {
    Start,
    /// With the sender's clock, as every message between nodes.
    Raft(usize, u32, raft::prelude::Message, u64),
    Peer(usize, u32, ipb::PeerMessage),
    Carried(Carried),
    Order(u32, Message),
    Client(Message),
    Reads(Vec<Read>),
}

type Stats = BTreeMap<&'static str, usize>;

struct Sim {
    rng: SimRng,
    seed: u64,
    now: u64,
    events: BTreeMap<(u64, u64), Event>,
    count: u64,
    nodes: Vec<Node>,
    /// The number of each group's keyspace.
    shards: Vec<u32>,
    /// If replicas move.
    mover: Option<Mover>,
    limits: Limits,
    /// The node that nobody hears, until when.
    cut: Option<(usize, u64)>,
    calm: bool,
    /// When an index may be created.
    late_at: u64,
    /// Each group's agreed log.
    logs: Vec<BTreeMap<u64, Vec<u8>>>,
    txns: BTreeMap<Id, Tx>,
    sessions: Vec<Sender>,
    waiting_reads: Vec<Read>,
    reads: Vec<(Read, Option<Record>)>,
    /// What a group's records are said to be at a timestamp, and by whom.
    states: Vec<(u32, u64, Vec<Record>, &'static str)>,
    consumers: Vec<Consumer>,
    /// Each group's records when it began to order.
    first: Vec<Option<(u64, Vec<Record>)>>,
    stats: Stats,
    /// Answers that replicas gave before they were done with a pass.
    early: Arc<Mutex<Vec<Message>>>,
}

fn config(id: u64, seed: u64, wall: &Arc<AtomicU64>) -> ReplicaConfig {
    let wall = wall.clone();
    ReplicaConfig {
        id,
        members: Members::default(),
        // Small, so that flushes, merges and snapshots happen all the time.
        db: DbOptions {
            memtable_bytes: 8 << 10,
            max_frozen: 2,
            size_ratio: 3,
            cache_bytes: 64 << 10,
            ..DbOptions::default()
        },
        tuning: Tuning {
            checkpoint_bytes: 2 << 10,
            max_log_bytes: 6 << 10,
            segment_bytes: 4 << 10,
            max_msg_bytes: 2 << 10,
            max_uncommitted_bytes: if seed.is_multiple_of(5) {
                2 << 10
            } else {
                1 << 20
            },
            snapshot_chunk_bytes: 1 << 10,
            ..Tuning::default()
        },
        seed,
        record_applied: true,
        hlc: Arc::new(hlc::Hlc::new(Arc::new(move || {
            wall.load(Ordering::Relaxed)
        }))),
        ack: Ack::Disk,
    }
}

impl Sim {
    fn new(seed: u64, nodes: usize, moves: bool) -> Sim {
        let mut rng = SimRng::new(seed);
        let skew = if rng.chance(1, 2) { 20 } else { 180 };
        let limits = Limits {
            waiting: if rng.chance(1, 4) { 5 } else { 100 },
            early: if rng.chance(1, 4) { 2 } else { 100 },
            remembered: 200,
            batch: if rng.chance(1, 4) { 2 } else { 100 },
            // About two small transactions, or all.
            kept: [2_000, 16 << 20][usize::from(!seed.is_multiple_of(4))],
            unstored: [2, 2048][usize::from(rng.chance(3, 4))],
            ask_ms: 40,
            refuse_ms: 200,
            close_ms: 20,
            reserve_ms: [60, 200, 800][rng.below(3)],
            remember_ms: if rng.chance(1, 2) { 600 } else { 1_500 },
        };
        let mover = moves.then(|| Mover::new(seed, nodes, (1..ALL).collect()));
        let nodes = (1..=nodes as u64).map(|id| Node {
            id,
            wall: Arc::new(AtomicU64::new(START_MS)),
            skew: rng.range(0, skew),
            vfs: SimVfs::new(),
            writer: Arc::default(),
            store: None,
            installs: vec![0; ALL as usize],
            restart_at: Some(0),
        });
        let nodes = nodes.collect();
        let ids = (0..SENDERS / 2).map(|i| {
            let id = (u128::from(rng.next_u64()) << 64) | i as u128;
            (id, rng.range(0, GROUPS.into()) as u32)
        });
        let ids: Vec<_> = ids.collect();
        let sessions = (0..SENDERS).map(|i| Sender {
            id: ids[i / 2].0,
            group: ids[i / 2].1,
            registered: false,
            seq: 1 + i as u64 % 2,
            part: None,
            attempt: None,
            at: 0,
        });
        let sessions = sessions.collect();
        let late_at = START_MS + rng.range(0, 2 * LOAD_MS);
        Sim {
            rng,
            seed,
            now: START_MS,
            events: BTreeMap::new(),
            count: 0,
            nodes,
            shards: vec![0; GROUPS as usize],
            mover,
            limits,
            cut: None,
            calm: true,
            late_at,
            logs: vec![BTreeMap::new(); ALL as usize],
            txns: BTreeMap::new(),
            sessions,
            waiting_reads: Vec::new(),
            reads: Vec::new(),
            states: Vec::new(),
            consumers: (0..GROUPS).map(|_| Consumer::default()).collect(),
            first: vec![None; GROUPS as usize],
            stats: Stats::new(),
            early: Arc::default(),
        }
    }

    fn stat(&mut self, what: &'static str) {
        *self.stats.entry(what).or_default() += 1;
    }

    fn after(&mut self, ms: u64, e: Event) {
        self.count += 1;
        self.events.insert((self.now + ms, self.count), e);
    }

    fn replica(&self, node: usize, g: u32) -> Option<Guard<'_>> {
        self.nodes[node].store.as_ref()?.replica((g + 1) % ALL)
    }

    /// The node that leads group `g`, as far as anybody can tell.
    fn leader(&self, g: u32) -> Option<usize> {
        let term = |i| {
            let r = self.replica(i, g)?;
            r.is_leader().then(|| r.term())
        };
        let leads = (0..self.nodes.len()).filter_map(|i| Some((term(i)?, i)));
        leads.max().map(|(_, i)| i)
    }

    /// Whether the node has the group, all of it, and not just the beginning of
    /// a new replica or the rest of an old one.
    fn holds(&self, node: usize, g: u32) -> bool {
        let r = self.replica(node, g);
        r.is_some_and(|r| r.active() && r.applied() > 0)
    }

    fn held(&self) -> Vec<(u64, Option<&Store>)> {
        let all = self.nodes.iter().map(|n| (n.id, n.store.as_ref()));
        all.collect()
    }

    fn open(&mut self, node: usize) {
        let slots = (1..=self.nodes.len() as u64).collect();
        let (seed, limits) = (self.rng.next_u64(), self.limits);
        let n = &mut self.nodes[node];
        n.wall.store(self.now + n.skew, Ordering::Relaxed);
        let vfs = Arc::new(n.vfs.clone());
        let cfg = config(n.id, seed / 5 * 5 + self.seed % 5, &n.wall);
        n.writer = Arc::default();
        let founds = |r| (r, founding_members(r, &slots, FACTOR));
        let mut groups: Vec<_> = (0..ALL).map(founds).collect();
        if n.id != node as u64 + 1 {
            // It is to join the meta group, and has no other yet.
            groups[0].1 = Members::default();
        }
        let store = Store::open(&cfg, &groups, vfs.clone(), vfs, n.writer.clone());
        let store = store.unwrap_or_else(|e| panic!("node {node}: {e}"));
        store.engine().set_workers(Arc::new(Cores {
            rng: Mutex::new(SimRng::new(seed)),
            width: 1 + (seed >> 16) as usize % 4,
        }));
        for g in 0..GROUPS {
            let mut r = store.replica(g + 1).unwrap();
            r.order_as(g, limits).unwrap();
            // Some answer as the server does, the others with the rest.
            if (seed >> 32 >> g).is_multiple_of(2) {
                let early = self.early.clone();
                r.answer_orders(Arc::new(move |all| {
                    early.lock().unwrap().extend(all);
                    Vec::new()
                }));
            }
        }
        n.store = Some(store);
        n.installs.fill(0);
        n.restart_at = None;
    }

    fn crash(&mut self, node: usize) {
        self.stat("crashes");
        let power = self.rng.chance(1, 2);
        let slot = node as u64 + 1;
        let (mut lost, mut away) = (None, 0);
        if let Some(mut m) = self.mover.take() {
            lost = m.loses_disk(slot, &self.held());
            if m.crashed(slot) {
                away = 2_500;
                self.stat("away for long");
            }
            self.mover = Some(m);
        }
        let n = &mut self.nodes[node];
        n.store = None;
        n.writer.crash(&mut self.rng);
        if power {
            n.vfs = n.vfs.crash(&mut self.rng);
        }
        if let Some(id) = lost {
            n.vfs = SimVfs::new();
            n.id = id;
        }
        n.restart_at = Some(self.now + away + self.rng.range(10, 900));
    }

    /// How late a message is, if it arrives.
    fn delay(&mut self) -> Option<u64> {
        if !self.calm && self.rng.chance(1, 50) {
            return None;
        }
        let long = !self.calm && self.rng.chance(1, 50);
        Some(self.rng.range(1, if long { 300 } else { 6 }))
    }

    fn send(&mut self, to: To, m: Message) {
        let event = |m| match to {
            To::Group(g) => Event::Order(g, m),
            To::Client => Event::Client(m),
        };
        if !self.calm && self.rng.chance(1, 20) {
            let ms = self.rng.range(1, 400);
            self.after(ms, event(m.clone()));
        }
        if let Some(ms) = self.delay() {
            self.after(ms, event(m));
        }
    }

    /// Whether a node hears others.
    fn cut(&self, node: usize) -> bool {
        self.cut.is_some_and(|(n, _)| n == node)
    }

    fn ready(&mut self, node: usize, g: u32) {
        let cut = self.cut(node);
        let Some(mut r) = self.replica(node, g) else {
            return;
        };
        r.handle_ready()
            .unwrap_or_else(|e| panic!("node {node}, group {g}: {e}"));
        // No transaction has a place yet.
        let begins = g != META && self.first[g as usize].is_none() && r.db().ordered();
        let first = begins.then(|| {
            let ts = r.db().commit_ts();
            (ts, records(r.db(), g, ts).unwrap())
        });
        let clock = r.clock();
        let installs = r.snapshots_installed();
        let ordered = r.is_ordered();
        let undecided = r.ordered().is_some_and(|o| o.queue.sizes() != (0, 0));
        let out = r.take_output();
        drop(r);
        if begins {
            self.first[g as usize] = first;
        }
        let n = &mut self.nodes[node];
        let new = installs - std::mem::replace(&mut n.installs[g as usize], installs);
        let new = if ordered { new } else { 0 };
        *self.stats.entry("installs").or_default() += new as usize;
        if new > 0 && undecided {
            self.stat("installs with undecided transactions");
        }
        // They are gone even if the node stops here.
        let early = std::mem::take(&mut *self.early.lock().unwrap());
        for m in early {
            self.stat("early answers");
            self.send(To::Client, m);
        }
        for a in out.applied {
            let log = &mut self.logs[g as usize];
            let was = log.entry(a.index).or_insert_with(|| a.data.clone());
            assert_eq!(*was, a.data, "group {g} has two entries at {}", a.index);
        }
        for (token, _, reply) in out.replies {
            // Only sessions wait for one.
            if let (Ok(_), Some(s)) = (reply, self.sessions.get_mut(token as usize)) {
                s.registered = true;
            }
        }
        if cut {
            return;
        }
        for m in out.messages {
            if let Some(ms) = self.delay() {
                self.after(ms, Event::Raft(node, g, m, clock));
            }
        }
        for m in out.peer_messages {
            if let Some(ms) = self.delay() {
                self.after(ms, Event::Peer(node, g, m));
            }
        }
        for (to, m) in out.order {
            self.send(to, m);
        }
    }

    /// Run one millisecond.
    fn step(&mut self) {
        self.now += 1;
        for i in 0..self.nodes.len() {
            if self.nodes[i].restart_at.is_some_and(|at| at <= self.now) {
                self.open(i);
            }
            let n = &self.nodes[i];
            n.wall.store(self.now + n.skew, Ordering::Relaxed);
        }
        if !self.calm {
            self.faults();
        }
        if self.cut.is_some_and(|(_, until)| until <= self.now) {
            self.cut = None;
        }
        while let Some(e) = self.events.first_entry() {
            if e.key().0 > self.now {
                break;
            }
            let e = e.remove();
            self.event(e);
        }
        let tick = self.now.is_multiple_of(TICK_MS);
        for i in 0..self.nodes.len() {
            let slow = self.rng.chance(1, 10);
            let n = &mut self.nodes[i];
            let Some(store) = &mut n.store else { continue };
            if slow {
                store.background_work().unwrap();
            }
            let wrote = !n.writer.slow.load(Ordering::Relaxed)
                && self.rng.chance(1, 2)
                && n.writer.run_one();
            if !tick && !wrote {
                continue;
            }
            for g in 0..ALL {
                if tick {
                    self.replica(i, g).unwrap().tick();
                }
                self.ready(i, g);
            }
            if tick {
                self.install_catalogs(i);
            }
            let store = self.nodes[i].store.as_mut();
            store.unwrap().maintain().unwrap();
        }
        self.try_reads();
        if tick {
            self.move_replicas();
        }
    }

    fn move_replicas(&mut self) {
        let Some(mut m) = self.mover.take() else {
            return;
        };
        for c in m.step(self.now, !self.calm, &self.held()) {
            if let Some(ms) = self.delay() {
                self.after(ms, Event::Carried(c));
            }
        }
        for what in std::mem::take(&mut m.stats) {
            self.stat(what);
        }
        self.mover = Some(m);
    }

    /// As a server's leaders do with what the meta group has.
    fn install_catalogs(&mut self, node: usize) {
        let dir = self.replica(node, META).unwrap().db().directory();
        for g in 0..GROUPS {
            let mut r = self.replica(node, g).unwrap();
            if let Some(i) = r.db().catalog_behind(&dir).unwrap()
                && r.is_leader()
                && r.propose_install(&i)
            {
                drop(r);
                self.ready(node, g);
            }
        }
    }

    fn faults(&mut self) {
        let down = self.nodes.iter().filter(|n| n.restart_at.is_some());
        let one_in = [500, 2_000][down.count().min(1)];
        if self.rng.chance(1, one_in) {
            let i = self.rng.below(self.nodes.len());
            if self.nodes[i].restart_at.is_none() {
                self.crash(i);
            }
        }
        if self.rng.chance(1, 100) {
            // Another client's session, or an index that comes too late.
            let g = self.rng.range(0, GROUPS.into()) as u32;
            if self.rng.chance(1, 3) {
                // One whose session was never registered, or is forgotten.
                let origin = Origin {
                    shard: self.shards[g as usize],
                    session: self.rng.next_u64().into(),
                    seq: 1,
                };
                let parts = self.from(g);
                self.request(parts, Some(origin));
            }
            // An index that comes while others already name it.
            let late = self.now > self.late_at && self.rng.chance(1, 2);
            let (g, p) = if late {
                let index = IndexDef::new("late", self.seed.is_multiple_of(2));
                (META, Proposal::CreateIndex(u64::MAX, keyspace(g), index))
            } else {
                let id = self.rng.next_u64().into();
                let shard = self.shards[g as usize];
                (g, Proposal::RegisterSession(u64::MAX, shard, id))
            };
            if let Some(i) = self.leader(g) {
                self.replica(i, g).unwrap().propose(p);
                self.ready(i, g);
            }
        }
        if self.cut.is_none() && self.rng.chance(1, 700) {
            let i = self.rng.below(self.nodes.len());
            self.cut = Some((i, self.now + self.rng.range(20, 700)));
            self.stat("cuts");
        }
        if self.rng.chance(1, 100) {
            let i = self.rng.below(self.nodes.len());
            let slow = self.rng.chance(1, 3);
            self.nodes[i].writer.slow.store(slow, Ordering::Relaxed);
        }
        if self.rng.chance(1, 400) {
            let g = self.rng.range(0, GROUPS.into()) as u32;
            let Some(i) = self.leader(g) else { return };
            let mut r = self.replica(i, g).unwrap();
            if let Some(to) = r.transfer_target() {
                r.transfer_leader(to);
                drop(r);
                self.stat("transfers");
                self.ready(i, g);
            }
        }
    }

    fn event(&mut self, e: Event) {
        match e {
            Event::Start => self.start(),
            Event::Raft(from, g, m, clock) => {
                let to = slot_of(m.to) as usize - 1;
                // Else the server would drop it (R-TXN-7), and with it all
                // that a leader sends.
                let wall = self.now + self.nodes[to].skew;
                let latest = hlc::from_millis(wall + hlc::MAX_CLOCK_JUMP_MS);
                assert!(clock <= latest, "node {from}'s clock ran off");
                if self.cut(to) || self.cut(from) {
                    return;
                }
                let Some(mut r) = self.replica(to, g) else {
                    return;
                };
                r.step(m);
                drop(r);
                self.ready(to, g);
            }
            Event::Peer(from, g, m) => {
                let to = slot_of(m.to) as usize - 1;
                if self.cut(to) || self.cut(from) {
                    return;
                }
                let Some(mut r) = self.replica(to, g) else {
                    return;
                };
                r.step_peer(m);
                drop(r);
                self.ready(to, g);
            }
            Event::Carried(c) => {
                let node = |slot: u64| slot as usize - 1;
                if !self.cut(node(c.from)) && !self.cut(node(c.to)) {
                    self.mover.as_mut().unwrap().hear(c);
                }
            }
            Event::Order(g, m) => {
                // Mostly to the leader. The others may take it for theirs.
                let any = self
                    .rng
                    .chance(1, 10)
                    .then(|| self.rng.below(self.nodes.len()));
                let Some(to) = any.or_else(|| self.leader(g)) else {
                    return;
                };
                if self.cut(to) {
                    return;
                }
                let Some(mut r) = self.replica(to, g) else {
                    return;
                };
                r.step_order(m).unwrap();
                drop(r);
                if self.rng.chance(1, 2) {
                    self.ready(to, g);
                }
            }
            Event::Client(m) => self.client(m),
            Event::Reads(reads) => {
                for r in reads {
                    let now = self.now + self.nodes[r.node].skew;
                    let Some(mut l) = self.replica(r.node, r.group) else {
                        continue;
                    };
                    let at = l.ordered().and_then(|o| o.read_at(now, Some(r.ts)));
                    let same = l.term() == r.term && at == Some(r.ts);
                    drop(l);
                    if same {
                        self.waiting_reads.push(r);
                    }
                }
            }
        }
    }

    fn start(&mut self) {
        match self.rng.below(10) {
            0..=1 => return self.start_read(),
            2 => return self.read_state(),
            3..=4 => return self.consume(),
            _ => {}
        }
        let all = if self.rng.chance(1, 3) {
            1
        } else {
            self.rng.range(2, u64::from(GROUPS) + 1)
        };
        let mut groups = BTreeSet::new();
        while (groups.len() as u64) < all {
            groups.insert(self.rng.range(0, GROUPS.into()) as u32);
        }
        let parts = groups
            .iter()
            .map(|g| (*g, Arc::new(self.part(*g).into())))
            .collect();
        self.request(parts, None);
    }

    /// The parts of one that names `g` first, and others or not.
    fn from(&mut self, g: u32) -> Vec<(u32, Arc<Body>)> {
        let mut others: Vec<u32> = (0..GROUPS).filter(|o| *o != g).collect();
        if self.rng.chance(1, 2) {
            others.reverse();
        }
        others.truncate(self.rng.below(others.len() + 1));
        let all = std::iter::once(g).chain(others);
        all.map(|g| (g, Arc::new(self.part(g).into()))).collect()
    }

    /// One that may name the index that comes late.
    fn part(&mut self, g: u32) -> Txn {
        let mut txn = part(&mut self.rng, g);
        if self.rng.chance(1, 10)
            && let Some(WriteOp::Put { keys, .. }) = txn.ops.first_mut()
        {
            let key = IndexKey::new("late", tuple![self.rng.range(0, 3)]);
            keys.get_or_insert_default().push(key);
            // Something else may fail before that.
            let other = part(&mut self.rng, g);
            if self.rng.chance(1, 2) {
                txn.conditions = other.conditions;
            }
            if self.rng.chance(1, 2) {
                txn.ops.splice(0..0, other.ops);
            }
        }
        txn
    }

    fn request(&mut self, parts: Vec<(u32, Arc<Body>)>, origin: Option<Origin>) -> Id {
        let skew = self.rng.range(0, 30);
        let id = Id {
            birth: hlc::from_millis(self.now + skew),
            nonce: self.rng.next_u64(),
        };
        let groups: Vec<u32> = parts.iter().map(|(g, _)| *g).collect();
        // One part after another is the whole.
        let (mut conds, mut ops) = (0.., 0..);
        let shares = parts.iter().map(|(_, p)| Share {
            conds: conds.by_ref().take(p.conditions.len()).collect(),
            ops: ops.by_ref().take(p.ops.len()).collect(),
        });
        let shares: Arc<[Share]> = shares.collect();
        let sent = origin.map(|origin| Sent { origin, shares });
        for (g, part) in &parts {
            let m = Message::Part {
                id,
                groups: groups.clone(),
                part: part.clone(),
                origin: sent.clone().filter(|_| *g == groups[0]),
            };
            if groups.len() == 1 {
                // Sent once: a refusal for too much work is not logged.
                if let Some(ms) = self.delay() {
                    self.after(ms, Event::Order(*g, m));
                }
                continue;
            }
            self.send(To::Group(*g), m.clone());
            for _ in 0..self.rng.below(3) {
                let ms = self.rng.range(5, 300);
                self.after(ms, Event::Order(*g, m.clone()));
            }
        }
        let tx = Tx {
            groups,
            parts: parts.into_iter().collect(),
            origin,
            started: self.now,
            answers: BTreeMap::new(),
            replied: None,
            known: None,
            nothing: false,
        };
        self.txns.insert(id, tx);
        id
    }

    /// Let each session go on.
    fn run_sessions(&mut self) {
        for i in 0..self.sessions.len() {
            let s = &self.sessions[i];
            let (group, id, seq) = (s.group, s.id, s.seq);
            if !s.registered {
                if self.now.is_multiple_of(100)
                    && let Some(l) = self.leader(group)
                {
                    let mut r = self.replica(l, group).unwrap();
                    let shard = self.shards[group as usize];
                    r.propose(Proposal::RegisterSession(i as u64, shard, id));
                    drop(r);
                    self.ready(l, group);
                }
                continue;
            }
            let shard = self.shards[group as usize];
            let o = Origin {
                shard,
                session: id,
                seq,
            };
            let done = |t: &Tx| t.known.is_some() && !t.nothing;
            let answered = s.attempt.is_some_and(|a| done(&self.txns[&a]));
            if answered {
                // A copy of an old request must not run again either.
                let again = self.rng.chance(1, 8);
                if again && let Some(part) = self.sessions[i].part.clone() {
                    self.request(part, Some(o));
                }
                let at = self.now + self.rng.range(0, 60);
                let s = &mut self.sessions[i];
                (s.attempt, s.part, s.at) = (None, None, at);
                s.seq += 2;
                continue;
            }
            if self.now < s.at || s.part.is_none() && self.calm {
                continue;
            }
            let part = match &s.part {
                Some(p) => {
                    let p = p.clone();
                    self.stat("retries");
                    p
                }
                None => self.from(group),
            };
            let attempt = self.request(part.clone(), Some(o));
            let at = self.now + self.rng.range(5, 250);
            let s = &mut self.sessions[i];
            (s.attempt, s.part, s.at) = (Some(attempt), Some(part), at);
        }
    }

    fn client(&mut self, m: Message) {
        let now = self.now;
        let (id, from, answer) = match m {
            Message::Answer { id, from, answer } => (id, from, answer),
            Message::NotYet { id, .. } => {
                self.stat("lost before the log");
                let tx = self.txns.get_mut(&id).unwrap();
                if tx.parts.len() == 1 && tx.origin.is_none() {
                    // It was sent once, so nothing ever comes of it.
                    assert!(tx.answers.is_empty(), "{id:?} was logged, then lost");
                    tx.known.get_or_insert((false, now));
                }
                return;
            }
            Message::Overloaded { id } => {
                self.stat("overloaded");
                let tx = self.txns.get_mut(&id).unwrap();
                assert!(tx.answers.is_empty(), "{id:?} was logged, then refused");
                // A session tries again.
                if tx.origin.is_none() {
                    tx.known.get_or_insert((false, now));
                }
                return;
            }
            Message::Replied { id, reply, .. } => {
                self.stat("deduplicated");
                let tx = self.txns.get_mut(&id).unwrap();
                let o = tx.origin.expect("sent in a session");
                if self.sessions.iter().all(|s| s.id != o.session) {
                    assert_eq!(reply, Err(Error::SessionExpired));
                    self.stat("unknown sessions");
                    return;
                }
                let reply = reply.unwrap_or_else(|e| panic!("{id:?}, sent again: {e}"));
                let yes = matches!(reply, TxnOutcome::Committed(_));
                assert!(tx.replied.is_none_or_same(&reply), "{id:?}: two replies");
                if tx.parts.len() > 1 {
                    *self.stats.entry("deduplicated across groups").or_default() += 1;
                }
                tx.replied = Some(reply);
                if tx.known.is_none() || std::mem::take(&mut tx.nothing) {
                    tx.known = Some((yes, now));
                }
                return;
            }
            m => panic!("sent to a client: {m:?}"),
        };
        let tx = self.txns.get_mut(&id).unwrap();
        let yes = |a: &Answer| matches!(a, Answer::Yes { .. });
        if let Some(before) = tx.answers.insert(from, answer.clone()) {
            let settled = |a: &Answer| matches!(a, Answer::Never);
            assert!(
                before == answer || settled(&before) || settled(&answer),
                "{id:?} in group {from}: {before:?}, then {answer:?}"
            );
        }
        if tx.replied.is_some() {
            // It did not run again.
            assert!(!yes(&answer), "{id:?} was told before, and ran");
            return;
        }
        if let Some((happened, _)) = tx.known {
            assert!(!happened || yes(&answer), "{id:?} happened, then not");
            return;
        }
        let place = |a: &Answer| match a {
            Answer::Yes { place, .. } => Some(*place),
            _ => None,
        };
        let places: BTreeSet<_> = tx.answers.values().map(place).collect();
        if tx.origin.is_some() {
            // As a server does: it says what the session keeps.
            let at = |a: &Answer| match a {
                Answer::Yes { place, .. } | Answer::No { place, .. } => Some(*place),
                Answer::Never => None,
            };
            if tx.answers.len() == tx.parts.len() {
                let all: BTreeSet<_> = tx.answers.values().map(at).collect();
                tx.nothing = all.len() > 1 || all.contains(&None);
                tx.known = Some((!places.contains(&None) && !tx.nothing, now));
            }
            return;
        }
        if places.contains(&None) || places.len() > 1 {
            tx.known = Some((false, now));
        } else if tx.answers.len() == tx.parts.len() {
            tx.known = Some((true, now));
        }
    }

    /// A strong read of a record or a unique key, of one group or of two at
    /// one timestamp, from leaders that hold a lease.
    fn start_read(&mut self) {
        self.read_aside();
        let mut groups: Vec<u32> = (0..GROUPS).collect();
        groups.remove(self.rng.below(groups.len()));
        groups.truncate(self.rng.range(1, 3) as usize);
        let mut ts = 0;
        let mut reads = Vec::new();
        for group in groups {
            let Some(node) = self.leader(group) else {
                return;
            };
            let now = self.now + self.nodes[node].skew;
            let key = tuple![self.rng.range(0, 3)];
            let index = self.rng.chance(1, 2).then(|| "u".to_string());
            let started = self.now;
            let Some(mut r) = self.replica(node, group) else {
                return;
            };
            let term = r.term();
            let Some(at) = r.ordered().and_then(|o| o.read_at(now, None)) else {
                return;
            };
            ts = ts.max(at);
            reads.push(Read {
                ts: 0,
                group,
                node,
                term,
                name: Name {
                    keyspace: keyspace(group),
                    index,
                    key,
                },
                started,
                all: false,
            });
        }
        for r in &mut reads {
            r.ts = ts;
            r.all = self.rng.chance(1, 3);
        }
        let ms = self.rng.range(1, 9);
        self.after(ms, Event::Reads(reads));
    }

    /// A strong read of a record that does not go through its group, if it can.
    fn read_aside(&mut self) {
        let group = self.rng.range(0, GROUPS.into()) as u32;
        let Some(node) = self.leader(group) else {
            return;
        };
        let now = self.now + self.nodes[node].skew;
        let started = self.now;
        let name = Name {
            keyspace: keyspace(group),
            index: None,
            key: tuple![self.rng.range(0, 3)],
        };
        let Some(mut l) = self.replica(node, group) else {
            return;
        };
        if !l.has_lease() {
            return;
        }
        let term = l.term();
        let names = Names::from([name.clone()]);
        let Some(o) = l.ordered() else { return };
        let Some(ts) = o.reads().read_at(now, &names) else {
            return;
        };
        assert!(o.readable(ts, Some(&names)), "it overlooked a transaction");
        let saw = l.db().as_of(ts).unwrap();
        let saw = saw.get(&name.keyspace, &name.key).unwrap();
        drop(l);
        let r = Read {
            ts,
            group,
            node,
            term,
            name,
            started,
            all: false,
        };
        self.stat("aside");
        self.reads.push((r, saw));
    }

    fn try_reads(&mut self) {
        let now = self.now;
        for r in std::mem::take(&mut self.waiting_reads) {
            let Some(mut l) = self.replica(r.node, r.group) else {
                continue;
            };
            if l.term() != r.term || !l.is_leader() {
                continue;
            }
            let names = Names::from([r.name.clone()]);
            let lease = l.has_lease();
            let Some(o) = l.ordered() else { continue };
            if !o.leads() {
                continue;
            }
            if !lease && r.started + 1_000 < now {
                // A leader that began to hand over gets none in this term.
                continue;
            }
            if !lease || !o.readable(r.ts, (!r.all).then_some(&names)) {
                drop(l);
                self.waiting_reads.push(r);
                continue;
            }
            let db = l.db().clone();
            drop(l);
            if r.all {
                let all = scan(&db.as_of(r.ts).unwrap(), r.group);
                self.states.push((r.group, r.ts, all, "scans"));
            }
            let at = db.as_of(r.ts).unwrap();
            let saw = match &r.name.index {
                None => at.get(&r.name.keyspace, &r.name.key),
                Some(i) => at.get_by(&r.name.keyspace, i, &r.name.key),
            };
            self.reads.push((r, saw.unwrap()));
        }
    }

    /// All of a group's records at a timestamp that any replica has resolved.
    fn read_state(&mut self) {
        let (i, g) = (
            self.rng.below(self.nodes.len()),
            self.rng.range(0, GROUPS.into()) as u32,
        );
        let back = hlc::from_millis(self.rng.range(0, 300));
        if !self.holds(i, g) {
            return;
        }
        let db = self.replica(i, g).unwrap().db().clone();
        if !db.ordered() {
            return;
        }
        db.check_changes().unwrap();
        db.check_expiries().unwrap();
        let ts = db.commit_ts() - back;
        let (first, _) = self.first[g as usize].as_ref().unwrap();
        if let Some(seen) = records(&db, g, ts).filter(|_| ts >= *first) {
            self.states.push((g, ts, seen, "a read at a replica"));
        }
    }

    /// A page of a group's change feed from any replica.
    fn consume(&mut self) {
        let (i, g) = (
            self.rng.below(self.nodes.len()),
            self.rng.range(0, GROUPS.into()) as u32,
        );
        let limit = self.rng.range(1, 6) as u32;
        let c = &self.consumers[g as usize];
        let from = c.cursor.clone();
        let from = from.map_or(ChangesFrom::Beginning, ChangesFrom::Cursor);
        if !self.holds(i, g) {
            return;
        }
        let db = self.replica(i, g).unwrap().db().clone();
        if !db.ordered() {
            return;
        }
        let page = db.changes(&ChangesRequest {
            keyspace: keyspace(g),
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            from,
            limit,
            upto: None,
        });
        let page = match page {
            Ok(p) => p,
            // Another replica was ahead of this one, or this one has less
            // history. The next one may do.
            Err(Error::NotResolved { .. } | Error::SnapshotExpired) => return,
            Err(e) => panic!("group {g}'s feed: {e}"),
        };
        let c = &mut self.consumers[g as usize];
        c.cursor = Some(page.cursor);
        for change in page.changes {
            match change.record {
                Some(r) => c.records.insert(change.pk, r),
                None => c.records.remove(&change.pk),
            };
        }
        if let Some(ts) = page.watermark {
            let has = c.records.values().cloned().collect();
            self.states.push((g, ts, has, "a change feed"));
        }
    }

    /// Give every group its keyspace and some records, and begin to order
    /// while more are written.
    fn begin(&mut self) {
        let from = self.now + self.rng.range(100, 600);
        for i in 0..8_000 {
            self.step();
            let mut all = true;
            for g in 0..GROUPS {
                let ready = |i| {
                    let r = self.replica(i, g).unwrap();
                    let db = r.db();
                    (
                        db.catalog().by_name.contains_key(&keyspace(g)),
                        db.ordered(),
                    )
                };
                let on: Vec<usize> = (0..self.nodes.len())
                    .filter(|i| self.holds(*i, g))
                    .collect();
                let created = on.len() >= FACTOR && on.iter().all(|i| ready(*i).0);
                let ordered = created && on.iter().all(|i| ready(*i).1);
                all &= created && ordered;
                let write = created && self.rng.chance(1, 20);
                let txn = part(&mut self.rng, g);
                if i % 50 == 0
                    && !created
                    && let Some(l) = self.leader(META)
                {
                    // In this order, so that each group's is in its group.
                    let mut r = self.replica(l, META).unwrap();
                    let p = (u64::MAX, keyspace(g), indexes().to_vec(), true, ALL);
                    r.propose(Proposal::CreateKeyspace(p.0, p.1, p.2, p.3, p.4));
                    drop(r);
                    self.ready(l, META);
                }
                let Some(l) = self.leader(g) else { continue };
                if ordered || i % 50 != 0 && !write {
                    continue;
                }
                if i % 50 == 0 && created && self.now >= from {
                    self.replica(l, g).unwrap().propose_order();
                    self.stat("begun or refused");
                }
                if write {
                    let p = Prepared::new(BatchOp::Txn(txn), None);
                    let mut r = self.replica(l, g).unwrap();
                    r.propose(Proposal::Write(vec![(u64::MAX, p)]));
                }
                self.ready(l, g);
            }
            if all {
                for g in 0..GROUPS {
                    let i = (0..self.nodes.len()).find(|i| self.holds(*i, g));
                    let r = self.replica(i.unwrap(), g).unwrap();
                    let id = r.db().catalog().by_name[&keyspace(g)].id;
                    drop(r);
                    self.shards[g as usize] = id;
                }
                return;
            }
        }
        panic!("no ordered groups");
    }

    fn settled(&mut self) -> bool {
        let last = self.logs.iter().map(|l| l.keys().next_back().copied());
        let last: Vec<Option<u64>> = last.collect();
        let mut top = 0;
        for tx in self.txns.values() {
            for a in tx.answers.values() {
                if let Answer::Yes { place, .. } | Answer::No { place, .. } = a {
                    top = top.max(place.ts);
                }
            }
        }
        let idle = self.sessions.iter().all(|s| s.part.is_none());
        let there = (self.mover.as_ref()).is_none_or(|m| m.settled(&self.held()));
        there
            && idle
            && self.waiting_reads.is_empty()
            && (0..self.nodes.len()).all(|i| {
                (0..GROUPS).all(|g| {
                    if self.replica(i, g).is_some_and(|r| !r.active()) {
                        return true;
                    }
                    let Some(mut r) = self.replica(i, g) else {
                        return false;
                    };
                    let ts = r.db().commit_ts();
                    let applied = last[g as usize].is_none_or(|l| r.applied() + 3 >= l);
                    let sizes = r.ordered().map(|o| o.queue.sizes());
                    applied && ts > top && sizes == Some((0, 0))
                })
            })
    }

    fn run(mut self) -> Stats {
        self.begin();
        self.calm = false;
        for _ in 0..REQUESTS {
            let ms = self.rng.range(0, LOAD_MS);
            self.after(ms, Event::Start);
        }
        for _ in 0..LOAD_MS {
            self.step();
            self.run_sessions();
        }
        self.calm = true;
        for n in &self.nodes {
            n.writer.slow.store(false, Ordering::Relaxed);
        }
        for i in 0..CALM_MS {
            self.step();
            self.run_sessions();
            if i > 1_000 && i % 50 == 0 && self.settled() {
                break;
            }
        }
        assert!(self.settled(), "not settled: {}", self.standing());
        self.check();
        self.stats
    }

    fn standing(&mut self) -> String {
        let mut s = format!("{} reads wait", self.waiting_reads.len());
        for s_ in self.sessions.iter().filter(|s| s.part.is_some()) {
            let tries = self.txns.iter().filter(|(_, t)| {
                t.origin
                    .is_some_and(|o| (o.session, o.seq) == (s_.id, s_.seq))
            });
            let tries: Vec<_> = tries.map(|(id, t)| (id, t.started, &t.answers)).collect();
            s += &format!(
                "\ngroup {} seq {} is not answered: {:?} .. {:?}",
                s_.group,
                s_.seq,
                &tries[..3.min(tries.len())],
                tries.last()
            );
        }
        for r in &self.waiting_reads {
            let (since, on) = (self.now - r.started, r.node);
            s += &format!(
                "\none at {} on node {on}, group {} for {since} ms",
                r.ts, r.group
            );
        }
        if let Some(m) = &self.mover {
            let all: Vec<u32> = (0..ALL).collect();
            s += &m.standing(&self.held(), &all);
        }
        for i in 0..self.nodes.len() {
            for g in 0..GROUPS {
                let Some(mut r) = self.replica(i, g) else {
                    continue;
                };
                let (leads, applied, ts) = (r.is_leader(), r.applied(), r.db().commit_ts());
                let (last, held) = (
                    r.last_index(),
                    r.conf()
                        .0
                        .into_iter()
                        .map(|id| r.matched(id))
                        .collect::<Vec<_>>(),
                );
                let transfer = r.transferring();
                let o = r.ordered().map(|o| (o.leads(), o.queue.sizes()));
                s += &format!(
                    "\nnode {i}, group {g}: {leads} {transfer} {applied}/{last} {held:?} {ts} {o:?}"
                );
            }
        }
        s
    }

    fn check(&mut self) {
        for g in 0..GROUPS {
            let all = 0..self.nodes.len();
            let on = all.filter(|i| self.holds(*i, g)).count();
            match &self.mover {
                None => assert_eq!(on, FACTOR, "group {g}"),
                // An operator may have changed the factor.
                Some(_) => assert!((2..=4).contains(&on), "group {g} on {on} nodes"),
            }
        }
        // Each part's place as the logs have it: the first of a part and a
        // refusal counts.
        let mut logged: BTreeMap<Id, BTreeMap<u32, Option<u64>>> = BTreeMap::new();
        // The parts logged before the index was there that they name.
        let mut unfit: BTreeSet<(Id, u32)> = BTreeSet::new();
        let mut sent: Vec<(Origin, Id)> = Vec::new();
        for (g, log) in (0..).zip(&self.logs) {
            let indexes: Vec<u64> = log.keys().copied().collect();
            assert!(indexes.windows(2).all(|w| w[0] + 1 == w[1]), "a hole");
            let (mut installs, mut late) = (0, false);
            for data in log.values().filter(|d| !d.is_empty()) {
                let o = match ipb::Command::decode(&data[..]).unwrap().cmd {
                    Some(ipb::command::Cmd::Order(o)) => o,
                    Some(ipb::command::Cmd::InstallCatalog(c)) if c.after == installs => {
                        installs += 1;
                        let defs = c.defs.iter();
                        let mut defs = defs.map(|d| catalog::KeyspaceDef::decode(d).unwrap());
                        late |= defs.any(|d| d.index("late").is_ok());
                        continue;
                    }
                    _ => continue,
                };
                for e in o.entries {
                    use ipb::order_entry::Entry as E;
                    let (id, place) = match e.entry.unwrap() {
                        E::Part(p) => {
                            let id = p.id.unwrap();
                            if let Some(o) = wire::origin_from_pb(p.origin).unwrap() {
                                let id = Id {
                                    birth: id.birth,
                                    nonce: id.nonce,
                                };
                                sent.push((o, id));
                            }
                            (id, Some(p.place.unwrap().ts))
                        }
                        E::Refused(id) => (id, None),
                        _ => continue,
                    };
                    let id = Id {
                        birth: id.birth,
                        nonce: id.nonce,
                    };
                    let of = logged.entry(id).or_default();
                    if !of.contains_key(&g)
                        && self.txns.get(&id).is_some_and(|t| names_late(&t.parts[&g]))
                    {
                        let what = ["named an index too early", "named a late index"];
                        *self.stats.entry(what[usize::from(late)]).or_default() += 1;
                        if !late {
                            unfit.insert((id, g));
                        }
                    }
                    of.entry(g).or_insert(place);
                }
            }
        }
        let mut order: Vec<(u64, Id)> = Vec::new();
        for (id, tx) in &self.txns {
            let places = logged.get(id).cloned().unwrap_or_default();
            let all: BTreeSet<Option<u64>> = places.values().copied().collect();
            if places.len() == tx.parts.len()
                && all.len() == 1
                && let Some(Some(ts)) = all.first()
            {
                order.push((*ts, *id));
            }
        }
        order.sort();
        assert!(order.windows(2).all(|w| w[0].0 < w[1].0), "one place twice");
        // One that came to nothing may be there again.
        let mut ran: BTreeMap<Origin, Id> = BTreeMap::new();
        let came: BTreeSet<Id> = order.iter().map(|(_, id)| *id).collect();
        for (o, id) in sent.iter().filter(|(_, id)| came.contains(id)) {
            if let Some(other) = ran.insert(*o, *id) {
                assert_eq!(other, *id, "{o:?} ran twice");
            }
        }
        // One after another, each with versions of its own.
        let places: Vec<u64> = order.iter().map(|(ts, _)| *ts).collect();
        let first = self.first.iter().map(|f| f.as_ref().unwrap());
        let late = IndexDef::new("late", self.seed.is_multiple_of(2));
        let mut now: Vec<Model> = (0..)
            .zip(first)
            .map(|(g, (ts, all))| begun(g, *ts, all, late.clone()))
            .collect();
        let mut history: Vec<BTreeMap<u64, Model>> = now
            .iter()
            .map(|m| BTreeMap::from([(0, m.clone())]))
            .collect();
        let mut happened: BTreeMap<Id, u64> = BTreeMap::new();
        let mut outcomes: BTreeMap<Id, TxnOutcome> = BTreeMap::new();
        for (i, (ts, id)) in order.iter().enumerate() {
            let tx = &self.txns[id];
            let mut after = Vec::new();
            let mut said = Vec::new();
            for g in &tx.groups {
                let part = &tx.parts[g];
                let mut m = now[*g as usize].clone();
                m.begin_entry(*ts);
                let o = if unfit.contains(&(*id, *g)) {
                    let mut txn = (**part).clone();
                    let late = txn.ops.iter().position(op_names_late).unwrap();
                    txn.ops.truncate(late);
                    let before = match txn == Txn::default() {
                        true => TxnOutcome::Committed(Vec::new()),
                        false => m.apply_txn_after((i as u64 + 1) * STEP, *ts, &txn).unwrap(),
                    };
                    if matches!(before, TxnOutcome::Aborted(_)) {
                        *self.stats.entry("failed before a late index").or_default() += 1;
                        before
                    } else {
                        let e = Error::IndexNotFound("late".into());
                        TxnOutcome::Aborted(vec![(TxnPart::Op(late), e)])
                    }
                } else {
                    m.apply_txn_after((i as u64 + 1) * STEP, *ts, part).unwrap()
                };
                let o = placed_outcome(o, &places);
                match (tx.answers.get(g), &o) {
                    (Some(Answer::Yes { outcomes, .. }), _) => {
                        let told = TxnOutcome::Committed(outcomes.clone());
                        assert_eq!(told, o, "{id:?} in group {g}");
                    }
                    (Some(Answer::No { failed, .. }), _) => {
                        let told = TxnOutcome::Aborted(failed.clone());
                        assert_eq!(told, o, "{id:?} in group {g}");
                    }
                    (Some(Answer::Never) | None, _) => {}
                }
                if matches!(o, TxnOutcome::Committed(_)) {
                    after.push((*g, m));
                }
                said.push((part.conditions.len(), part.ops.len(), o));
            }
            outcomes.insert(*id, whole(said));
            if after.len() < tx.parts.len() {
                *self.stats.entry("refused by conditions").or_default() += 1;
                continue;
            }
            *self.stats.entry("happened").or_default() += 1;
            if tx.parts.len() > 1 {
                *self.stats.entry("happened in several groups").or_default() += 1;
            }
            happened.insert(*id, *ts);
            for (g, m) in after {
                history[g as usize].insert(*ts, m.clone());
                now[g as usize] = m;
            }
        }
        let at = |g: u32, ts: u64| {
            let (_, m) = history[g as usize].range(..=ts).next_back().unwrap();
            let mut m = m.clone();
            m.begin_entry(ts);
            m
        };
        let model = |g: u32, ts: u64| -> Vec<Record> {
            let all = dump(&at(g, ts), g).into_iter();
            all.map(|r| placed_record(r, &places)).collect()
        };
        for (g, ts, seen, who) in &self.states {
            *self.stats.entry(who).or_default() += 1;
            assert_eq!(*seen, model(*g, *ts), "group {g} at {ts}, by {who}");
        }
        for (r, saw) in &self.reads {
            *self.stats.entry("strong reads").or_default() += 1;
            let m = at(r.group, r.ts);
            let is = match &r.name.index {
                None => m.get(&r.name.keyspace, &r.name.key).unwrap(),
                Some(i) => m.get_by(&r.name.keyspace, i, &r.name.key).unwrap(),
            };
            let is = is.map(|r| placed_record(r, &places));
            assert_eq!(*saw, is, "read at {} of {:?}", r.ts, r.name);
        }
        for i in 0..self.nodes.len() {
            for g in (0..GROUPS)
                .filter(|g| self.holds(i, *g))
                .collect::<Vec<_>>()
            {
                let db = self.replica(i, g).unwrap().db().clone();
                db.check_changes().unwrap();
                db.check_expiries().unwrap();
                let ts = db.commit_ts();
                let has = records(&db, g, ts).unwrap();
                assert_eq!(has, model(g, ts), "node {i}, group {g} in the end");
                let here = sent.iter().filter(|(_, id)| self.txns[id].groups[0] == g);
                let used = here.count() + db.sessions();
                assert!(
                    db.session_clock() >= used as u64,
                    "a session's use was not noted"
                );
            }
        }
        self.check_clients(&ran, &happened, &outcomes);
    }

    /// What clients were told is so, and whatever began after that comes
    /// after it.
    fn check_clients(
        &mut self,
        sent: &BTreeMap<Origin, Id>,
        happened: &BTreeMap<Id, u64>,
        outcomes: &BTreeMap<Id, TxnOutcome>,
    ) {
        for o in sent.keys() {
            let known = self.sessions.iter().any(|s| s.id == o.session);
            assert!(known, "{o:?} is of no session");
        }
        for (id, tx) in &self.txns {
            let Some((yes, since)) = tx.known else {
                *self.stats.entry("unanswered").or_default() += 1;
                continue;
            };
            if tx.nothing {
                assert!(!outcomes.contains_key(id), "{id:?} came to something");
                *self.stats.entry("came to nothing").or_default() += 1;
                continue;
            }
            // The one of a session's attempts that ran.
            let ran = tx.origin.map_or(Some(id), |o| sent.get(&o));
            let ran = ran.unwrap_or_else(|| panic!("{id:?} was told {yes} and never ran"));
            assert_eq!(yes, happened.contains_key(ran), "{id:?} was told {yes}");
            if let Some(reply) = &tx.replied {
                assert_eq!(*reply, outcomes[ran], "{id:?} was told again");
            }
            let Some(place) = happened.get(ran) else {
                continue;
            };
            for (other, p) in happened {
                let o = &self.txns[other];
                let shares = o.parts.keys().any(|g| tx.parts.contains_key(g));
                assert!(
                    o.started <= since || !shares || p > place || other == ran,
                    "{other:?} began after {id:?} was answered, but is before it"
                );
            }
            for (r, _) in &self.reads {
                assert!(
                    r.started <= since || !tx.parts.contains_key(&r.group) || r.ts >= *place,
                    "a read missed {id:?}"
                );
            }
        }
    }
}

/// What its parts, with so many conditions and operations each, came to as one
/// after another.
fn whole(parts: Vec<(usize, usize, TxnOutcome)>) -> TxnOutcome {
    let (mut done, mut conds, mut ops) = (Vec::new(), Vec::new(), Vec::new());
    let (mut c0, mut o0) = (0, 0);
    for (c, o, said) in parts {
        match said {
            TxnOutcome::Committed(all) => done.extend(all),
            TxnOutcome::Aborted(why) => {
                for (part, e) in why {
                    match part {
                        TxnPart::Condition(i) => conds.push((TxnPart::Condition(c0 + i), e)),
                        TxnPart::Op(i) => ops.push((TxnPart::Op(o0 + i), e)),
                    }
                }
            }
        }
        (c0, o0) = (c0 + c, o0 + o);
    }
    ops.truncate(1);
    match (conds.is_empty(), ops.is_empty()) {
        (true, true) => TxnOutcome::Committed(done),
        (true, false) => TxnOutcome::Aborted(ops),
        _ => TxnOutcome::Aborted(conds),
    }
}

fn names_late(part: &Txn) -> bool {
    part.ops.iter().any(op_names_late)
}

fn op_names_late(op: &WriteOp) -> bool {
    match op {
        WriteOp::Put { keys, .. } => keys.iter().flatten().any(|k| k.index == "late"),
        _ => false,
    }
}

/// Versions that the model gives one transaction.
const STEP: u64 = 1_000;

/// The version the engine gives what has this one in the model. The first
/// ones are from before the group was ordered.
fn placed_version(v: u64, places: &[u64]) -> u64 {
    match (v - 1) / STEP {
        0 => v,
        i => places[i as usize - 1],
    }
}

/// The model of a group that has these records at `ts`.
fn begun(g: u32, ts: u64, all: &[Record], late: IndexDef) -> Model {
    let mut m = Model::new();
    let [u, n] = indexes();
    m.create_keyspace(&keyspace(g), &[u, n, late]).unwrap();
    m.reserve_versions(1 << 40);
    m.begin_entry(ts);
    for r in all {
        assert!(r.version < STEP, "too many writes before ordering");
        let put = Txn {
            conditions: Vec::new(),
            ops: vec![WriteOp::Put {
                keyspace: keyspace(g),
                pk: r.pk.clone(),
                value: r.value.clone(),
                keys: Some(r.keys.clone()),
                cond: None,
                ttl_ms: r.expires_at_ms.map(|t| t - hlc::millis(ts)),
            }],
        };
        let o = m.apply_txn_after(r.version - 1, ts, &put).unwrap();
        assert!(matches!(o, TxnOutcome::Committed(_)), "{o:?}");
    }
    m
}

fn placed_record(mut r: Record, places: &[u64]) -> Record {
    r.version = placed_version(r.version, places);
    r
}

fn placed_outcome(o: TxnOutcome, places: &[u64]) -> TxnOutcome {
    let v = |v: u64| placed_version(v, places);
    match o {
        TxnOutcome::Committed(all) => {
            let all = all.into_iter().map(|o| match o {
                WriteOutcome::Written { version } => WriteOutcome::Written {
                    version: v(version),
                },
                WriteOutcome::Added { version, value } => WriteOutcome::Added {
                    version: v(version),
                    value,
                },
                o => o,
            });
            TxnOutcome::Committed(all.collect())
        }
        TxnOutcome::Aborted(why) => {
            let why = why.into_iter().map(|(part, e)| {
                let e = match e {
                    Error::ConditionFailed { current_version } => Error::ConditionFailed {
                        current_version: current_version.map(v),
                    },
                    e => e,
                };
                (part, e)
            });
            TxnOutcome::Aborted(why.collect())
        }
    }
}

/// A group's records in `db` at `ts`, if it has them.
fn records(db: &Db, g: u32, ts: u64) -> Option<Vec<Record>> {
    let at = match db.at(ts) {
        Ok(at) => at,
        Err(Error::SnapshotExpired) => return None,
        Err(e) => panic!("group {g} at {ts}: {e}"),
    };
    Some(scan(&at, g))
}

fn scan(at: &At<'_>, g: u32) -> Vec<Record> {
    let req = ScanRequest::prefix(keyspace(g), None, Tuple::default(), 1_000);
    let page = at.scan(&req).unwrap();
    page.items.into_iter().map(|i| i.record).collect()
}

trait NoneOrSame<T> {
    fn is_none_or_same(&self, with: &T) -> bool;
}

impl<T: PartialEq> NoneOrSame<T> for Option<T> {
    fn is_none_or_same(&self, with: &T) -> bool {
        self.as_ref().is_none_or(|t| t == with)
    }
}

// spec: R-TXN-1, R-TXN-6, R-CONS-1, R-CONS-7, R-API-6, R-CDC-1, R-CDC-3, R-VER-2, R-VER-3
#[test]
fn ordered_groups_run_on_raft_and_the_engine() {
    let stats = run(80, 3, false);
    met(
        &stats,
        &[
            ("happened", 1_000),
            ("happened in several groups", 80),
            ("refused by conditions", 100),
            ("crashes", 50),
            ("cuts", 50),
            ("transfers", 50),
            ("installs", 10),
            ("named an index too early", 20),
            ("named a late index", 20),
            ("failed before a late index", 5),
            ("strong reads", 200),
            ("scans", 50),
            ("aside", 100),
            ("early answers", 200),
            ("a read at a replica", 100),
            ("a change feed", 100),
            ("retries", 100),
            ("deduplicated", 20),
            ("deduplicated across groups", 10),
            ("came to nothing", 10),
            ("unknown sessions", 20),
        ],
    );
}

/// The same with more nodes than each group has replicas.
// spec: R-TXN-6, R-CONS-1, R-HA-1, R-VER-2, R-VER-3
#[test]
fn ordered_groups_on_some_of_the_nodes() {
    let stats = run(40, 5, false);
    met(
        &stats,
        &[
            ("happened", 500),
            ("happened in several groups", 40),
            ("crashes", 25),
            ("strong reads", 100),
        ],
    );
}

/// The same while replicas move, with what their groups have not decided yet,
/// and nodes lose their disks.
// spec: R-TXN-6, R-CONS-1, R-PART-7, R-REPL-4, R-VER-2, R-VER-3
#[test]
fn ordered_groups_that_move() {
    let stats = run(40, 6, true);
    met(
        &stats,
        &[
            ("happened", 500),
            ("happened in several groups", 40),
            ("crashes", 25),
            ("strong reads", 100),
            ("installs", 10),
            ("replicas taken up", 40),
            ("replicas deleted", 40),
            ("swaps proposed", 20),
            ("factor changed", 20),
            ("disks lost", 3),
            ("disks lost during a move", 1),
            ("away for long", 5),
            ("installs with undecided transactions", 5),
        ],
    );
}

fn run(count: u64, nodes: usize, moves: bool) -> Stats {
    let mut stats = Stats::new();
    for seed in seeds(count) {
        let run = std::panic::catch_unwind(|| Sim::new(seed, nodes, moves).run());
        match run {
            Ok(s) => {
                for (k, n) in s {
                    *stats.entry(k).or_default() += n;
                }
            }
            Err(e) => {
                eprintln!("failed with ZETA_SEED={seed}");
                std::panic::resume_unwind(e);
            }
        }
    }
    println!("{stats:?}");
    stats
}

/// The runs met what they are for.
fn met(stats: &Stats, all: &[(&str, usize)]) {
    if env("ZETA_SEED").is_some() {
        return;
    }
    for (what, least) in all {
        let n = stats.get(what).copied().unwrap_or(0);
        assert!(n >= *least, "only {n}: {what}");
    }
}
