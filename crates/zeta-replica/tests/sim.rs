//! Deterministic simulation of one Raft group of three replicas
//! (SPEC R-VER-2), with a consistency checker (R-VER-3, single range).
//!
//! Everything (network delays, loss, duplication, partitions, crashes with
//! torn writes, stalled nodes, leadership transfers, client behaviour) comes
//! from one seed. `ZETA_SEED=n`
//! reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many seeds.
//!
//! What the checker proves, for every run:
//! - **Agreement.** No two replicas ever apply different entries at one index.
//! - **Results.** Replaying the agreed log through the reference model gives
//!   exactly the result every client was told (R-VER-1).
//! - **Durability (RPO 0).** Every acknowledged write is in the final log of
//!   every replica, despite crashes (R-HA-1, R-STOR-3).
//! - **No stale reads.** A strong read returns the record as of some log
//!   index that includes every write acknowledged before the read began and
//!   was already applied somewhere when the read returned (R-CONS-1).
//! - **`NotLeader` means not executed** (R-API-5). Every put attempt carries
//!   a unique tag; an attempt answered `NotLeader` never appears in the log.
//! - **Convergence.** After faults stop, all replicas hold the model's state.

use std::collections::BTreeMap;
use std::mem::discriminant;
use std::sync::Arc;

use prost::Message as _;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;
use zeta_proto::{self as wire, ipb};
use zeta_replica::raft::prelude::Message;
use zeta_replica::*;

const NODES: u64 = 3;
const TICK_MS: u64 = 10;
const CLIENTS: usize = 4;
const KS: &str = "k";
const UNIQ: &str = "u";
/// Every put's value ends with `TAG` then a unique attempt number.
const TAG: u64 = 0x7a65_7461_7461_6721;
const TAG_LEN: usize = 16;

fn put_tag(op: &WriteOp) -> Option<u64> {
    let WriteOp::Put { value, .. } = op else {
        return None;
    };
    let n = value.len();
    (n >= TAG_LEN && value[n - TAG_LEN..n - 8] == TAG.to_be_bytes())
        .then(|| u64::from_be_bytes(value[n - 8..].try_into().expect("8 bytes")))
}

fn scale() -> u64 {
    std::env::var("ZETA_TEST_SCALE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1)
}

fn seeds(n: u64) -> Vec<u64> {
    match std::env::var("ZETA_SEED").ok().and_then(|s| s.parse().ok()) {
        Some(s) => vec![s],
        None => (0..n * scale()).collect(),
    }
}

fn tuning() -> Tuning {
    Tuning {
        election_ticks: 10,
        heartbeat_ticks: 2,
        // Tiny sizes, so checkpoints, compaction and segment rotation happen
        // all the time.
        checkpoint_bytes: 2 << 10,
        max_log_bytes: 1 << 20,
        segment_bytes: 4 << 10,
        max_msg_bytes: 2 << 10,
    }
}

fn config(id: u64, seed: u64) -> ReplicaConfig {
    ReplicaConfig {
        id,
        voters: (1..=NODES).collect(),
        // Tiny memtables and cache, so flushes, merges and evictions happen
        // all the time.
        db: DbOptions {
            memtable_bytes: 8 << 10,
            max_frozen: 2,
            size_ratio: 3,
            cache_bytes: 64 << 10,
        },
        tuning: tuning(),
        seed,
        record_applied: true,
    }
}

/// Log writes completed at moments the simulation picks, like the server's
/// log-writer thread (E-0048); lost if the node crashes first.
#[derive(Default)]
struct QueueWriter {
    jobs: std::sync::Mutex<std::collections::VecDeque<zeta_replica::log::LogJob>>,
    done: std::sync::atomic::AtomicU64,
}

impl QueueWriter {
    /// Complete the oldest job. Returns false if there was none.
    fn run_one(&self) -> bool {
        let Some(job) = self.jobs.lock().unwrap().pop_front() else {
            return false;
        };
        job.write().unwrap();
        job.file.sync_data().unwrap();
        self.done
            .store(job.number, std::sync::atomic::Ordering::Release);
        true
    }

    /// A crash: some queued writes reached the file (in order), unsynced.
    fn crash(&self, rng: &mut SimRng) {
        for job in self.jobs.lock().unwrap().drain(..) {
            if !rng.chance(1, 2) {
                break;
            }
            job.write().unwrap();
        }
    }
}

impl zeta_replica::log::LogWriter for QueueWriter {
    fn submit(&self, job: zeta_replica::log::LogJob) -> std::io::Result<()> {
        self.jobs.lock().unwrap().push_back(job);
        Ok(())
    }

    fn wait_all(&self) -> std::io::Result<()> {
        while self.run_one() {}
        Ok(())
    }

    fn completed(&self) -> std::io::Result<u64> {
        Ok(self.done.load(std::sync::atomic::Ordering::Acquire))
    }
}

/// Every third seed writes the log inline (as tests and tools do); the rest
/// complete log writes in the background.
fn open_replica(
    id: u64,
    seed: u64,
    cfg_seed: u64,
    vfs: &SimVfs,
) -> (Replica, Option<Arc<QueueWriter>>) {
    let cfg = config(id, cfg_seed);
    if seed.is_multiple_of(3) {
        let r = Replica::open(cfg, Arc::new(vfs.clone()));
        (
            r.unwrap_or_else(|e| panic!("seed {seed}: open of {id} failed: {e}")),
            None,
        )
    } else {
        let w = Arc::new(QueueWriter::default());
        let r = Replica::open_with_writer(cfg, Arc::new(vfs.clone()), w.clone());
        (
            r.unwrap_or_else(|e| panic!("seed {seed}: open of {id} failed: {e}")),
            Some(w),
        )
    }
}

struct Node {
    vfs: SimVfs,
    writer: Option<Arc<QueueWriter>>,
    /// The replica's `applied_ahead` when last read.
    ahead_seen: u64,
    /// A slow disk: until then, no log write completes.
    disk_slow_until: u64,
    replica: Option<Replica>,
    /// While down: when it comes back.
    restart_at: u64,
    /// Client writes waiting to be proposed as one batch.
    batch: Vec<(Token, WriteOp)>,
    /// While stalled (its thread blocked, say on a slow fsync): until when.
    /// A stalled node gets no ticks, messages or requests; they wait.
    stalled_until: u64,
    /// Tick periods that ended during the stall.
    missed_ticks: u64,
    /// Reads that arrived during the stall.
    deferred_reads: Vec<Token>,
}

impl Node {
    fn stalled(&self, now: u64) -> bool {
        now < self.stalled_until
    }
}

#[derive(Clone, Debug)]
enum Req {
    Write(WriteOp),
    Read(Tuple),
}

enum ClientState {
    Idle {
        at: u64,
    },
    Waiting {
        token: Token,
        node: u64,
        deadline: u64,
    },
}

struct Client {
    state: ClientState,
    req: Option<Req>,
    invoked: u64,
    /// The node this client believes leads.
    guess: u64,
}

/// A write the cluster acknowledged.
struct Ack {
    at: u64,
    index: u64,
    pos: usize,
    result: Result<Reply, Error>,
    op: WriteOp,
}

/// A strong read the cluster answered.
struct Read {
    invoked: u64,
    pk: Tuple,
    /// Highest index applied anywhere when the read returned.
    hi: u64,
    version: Option<u64>,
}

struct Sim {
    rng: SimRng,
    seed: u64,
    now: u64,
    nodes: Vec<Node>,
    /// In flight: (delivery time, sequence, message).
    net: Vec<(u64, u64, Message)>,
    seq: u64,
    /// Pairs that cannot talk, and when the partition heals.
    isolated: Option<(u64, u64)>,
    clients: Vec<Client>,
    next_token: Token,
    /// Token -> (client, position in its batch).
    tokens: BTreeMap<Token, (usize, usize)>,
    /// Agreed log: index -> (term, data).
    log: BTreeMap<u64, (u64, Vec<u8>)>,
    max_applied: u64,
    acks: Vec<Ack>,
    reads: Vec<Read>,
    /// Tags of put attempts answered `NotLeader`.
    rejected: Vec<u64>,
    next_tag: u64,
    faults: bool,
    /// Whether clients start new requests.
    clients_on: bool,
    stats: Stats,
}

#[derive(Default, Debug)]
struct Stats {
    crashes: u64,
    partitions: u64,
    writes_acked: u64,
    reads_ok: u64,
    not_leader: u64,
    timeouts: u64,
    snapshots: u64,
    stalls: u64,
    transfers: u64,
    /// Entries applied before the node's own copy was durable.
    applied_ahead: u64,
    slow_disks: u64,
    process_crashes: u64,
}

impl Sim {
    fn new(seed: u64) -> Sim {
        let nodes = (1..=NODES)
            .map(|id| {
                let vfs = SimVfs::new();
                let (replica, writer) = open_replica(id, seed, seed, &vfs);
                Node {
                    vfs,
                    writer,
                    ahead_seen: 0,
                    disk_slow_until: 0,
                    replica: Some(replica),
                    restart_at: 0,
                    batch: Vec::new(),
                    stalled_until: 0,
                    missed_ticks: 0,
                    deferred_reads: Vec::new(),
                }
            })
            .collect();
        Sim {
            rng: SimRng::new(seed),
            seed,
            now: 0,
            nodes,
            net: Vec::new(),
            seq: 0,
            isolated: None,
            clients: (0..CLIENTS)
                .map(|i| Client {
                    state: ClientState::Idle { at: 50 + i as u64 },
                    req: None,
                    invoked: 0,
                    guess: 1,
                })
                .collect(),
            next_token: 1,
            tokens: BTreeMap::new(),
            log: BTreeMap::new(),
            max_applied: 0,
            acks: Vec::new(),
            reads: Vec::new(),
            rejected: Vec::new(),
            next_tag: 1,
            faults: true,
            clients_on: true,
            stats: Stats::default(),
        }
    }

    fn ctx(&self) -> String {
        format!("seed {} at {} ms", self.seed, self.now)
    }

    fn connected(&self, a: u64, b: u64) -> bool {
        match self.isolated {
            Some((n, _)) => a != n && b != n,
            None => true,
        }
    }

    /// Run one millisecond.
    fn step(&mut self) {
        self.now += 1;
        if self.faults {
            self.inject_faults();
        }
        self.restart_nodes();
        self.resume_nodes();
        // The storage engine's background work runs on its own thread, so
        // even while the replica thread is stalled.
        for id in 1..=NODES {
            if self.rng.chance(1, 8)
                && let Some(r) = self.nodes[(id - 1) as usize].replica.as_ref()
            {
                r.db().background_work().unwrap_or_else(|e| {
                    panic!("seed {}: node {id} background work: {e}", self.seed)
                });
            }
        }
        self.run_log_writers();
        // Deliver due messages, in (time, sequence) order. A stalled node's
        // messages wait for it.
        self.net.sort_by_key(|(t, s, _)| (*t, *s));
        let mut waiting = Vec::new();
        while self.net.first().is_some_and(|(t, _, _)| *t <= self.now) {
            let (at, seq, m) = self.net.remove(0);
            let to = m.to;
            if !self.connected(m.from, to) {
                continue;
            }
            if self.nodes[(to - 1) as usize].stalled(self.now) {
                waiting.push((at.max(self.nodes[(to - 1) as usize].stalled_until), seq, m));
                continue;
            }
            if m.get_msg_type() == zeta_replica::raft::prelude::MessageType::MsgSnapshot {
                self.stats.snapshots += 1;
            }
            if let Some(r) = self.nodes[(to - 1) as usize].replica.as_mut() {
                r.step(m);
                self.ready(to);
            }
        }
        self.net.extend(waiting);
        if self.now.is_multiple_of(TICK_MS) {
            for id in 1..=NODES {
                let now = self.now;
                let n = &mut self.nodes[(id - 1) as usize];
                if n.stalled(now) {
                    n.missed_ticks += 1;
                    continue;
                }
                if let Some(r) = n.replica.as_mut() {
                    r.tick();
                    self.ready(id);
                }
            }
        }
        self.drive_clients();
        for id in 1..=NODES {
            let now = self.now;
            let n = &mut self.nodes[(id - 1) as usize];
            let stalled = n.stalled(now);
            if let Some(r) = n.replica.as_mut()
                && !n.batch.is_empty()
                && !stalled
            {
                r.propose(Proposal::Write(std::mem::take(&mut n.batch)));
                self.ready(id);
            }
        }
    }

    /// A node whose stall ended first learns how much time passed, then
    /// gets what arrived meanwhile, like the server's replica thread.
    fn resume_nodes(&mut self) {
        for id in 1..=NODES {
            let now = self.now;
            let n = &mut self.nodes[(id - 1) as usize];
            if n.stalled(now) || n.replica.is_none() {
                continue;
            }
            let reads = std::mem::take(&mut n.deferred_reads);
            let missed = std::mem::take(&mut n.missed_ticks);
            if missed == 0 && reads.is_empty() {
                continue;
            }
            let r = n.replica.as_mut().expect("checked above");
            if missed > 0 {
                r.tick_elapsed(missed);
            }
            for t in reads {
                r.read(t);
            }
            self.ready(id);
        }
    }

    fn crash(&mut self, id: u64) {
        let n = &mut self.nodes[(id - 1) as usize];
        n.replica = None;
        if let Some(w) = n.writer.take() {
            w.crash(&mut self.rng);
        }
        n.batch.clear();
        n.stalled_until = 0;
        n.missed_ticks = 0;
        n.deferred_reads.clear();
        n.disk_slow_until = 0;
        // Half the crashes are the process's alone: the operating system
        // keeps what was written but not synced, until a later power loss.
        if self.rng.chance(1, 2) {
            n.vfs = n.vfs.crash(&mut self.rng);
        } else {
            self.stats.process_crashes += 1;
        }
        n.restart_at = self.now + self.rng.range(10, 1500);
        self.stats.crashes += 1;
    }

    fn inject_faults(&mut self) {
        // A slow disk, often the leader's: the others commit without it,
        // and it applies ahead of its own log. A crash meanwhile must not
        // leave its state machine ahead of its log.
        if self.rng.chance(1, 400) {
            let id = (1..=NODES)
                .find(|id| {
                    let n = &self.nodes[(*id - 1) as usize];
                    n.replica.as_ref().is_some_and(|r| r.is_leader())
                })
                .filter(|_| self.rng.chance(2, 3))
                .unwrap_or_else(|| self.rng.range(1, NODES + 1));
            let until = self.now + self.rng.range(10, 400);
            self.nodes[(id - 1) as usize].disk_slow_until = until;
            self.stats.slow_disks += 1;
        }
        if self.rng.chance(1, 300)
            && self.nodes.iter().all(|n| n.replica.is_some())
            && let Some(id) = (1..=NODES).find(|id| {
                let n = &self.nodes[(*id - 1) as usize];
                n.replica.is_some() && self.now < n.disk_slow_until
            })
        {
            self.crash(id);
        }
        if self.nodes.iter().all(|n| !n.stalled(self.now)) && self.rng.chance(1, 1000) {
            let id = self.rng.range(1, NODES + 1);
            let until = self.now + self.rng.range(10, 400);
            self.nodes[(id - 1) as usize].stalled_until = until;
            self.stats.stalls += 1;
        }
        if self.rng.chance(1, 3000)
            && let Some(id) = (1..=NODES).find(|id| {
                let n = &self.nodes[(*id - 1) as usize];
                !n.stalled(self.now) && n.replica.as_ref().is_some_and(|r| r.is_leader())
            })
        {
            let to = id % NODES + 1 + self.rng.below(2) as u64;
            let to = if to > NODES { to - NODES } else { to };
            if to != id {
                self.nodes[(id - 1) as usize]
                    .replica
                    .as_mut()
                    .expect("found above")
                    .transfer_leader(to);
                self.stats.transfers += 1;
                self.ready(id);
            }
        }
        let down = self.nodes.iter().filter(|n| n.replica.is_none()).count();
        if down == 0 && self.rng.chance(1, 1500) {
            let id = self.rng.range(1, NODES + 1);
            self.crash(id);
        }
        match self.isolated {
            Some((_, until)) if self.now >= until => self.isolated = None,
            None if self.rng.chance(1, 2000) => {
                let id = self.rng.range(1, NODES + 1);
                let until = self.now + self.rng.range(50, 2000);
                self.isolated = Some((id, until));
                self.stats.partitions += 1;
            }
            _ => {}
        }
    }

    fn restart_nodes(&mut self) {
        for id in 1..=NODES {
            let n = &mut self.nodes[(id - 1) as usize];
            if n.replica.is_none() && self.now >= n.restart_at {
                let (r, w) = open_replica(id, self.seed, self.seed + self.now, &n.vfs);
                n.replica = Some(r);
                n.writer = w;
                n.ahead_seen = 0;
            }
        }
    }

    /// The log writers run on their own threads, so even while the replica
    /// thread is stalled. The replica learns of what they completed when it
    /// next runs (here at once, unless it is stalled).
    fn run_log_writers(&mut self) {
        for id in 1..=NODES {
            let n = &self.nodes[(id - 1) as usize];
            if self.now < n.disk_slow_until {
                continue;
            }
            let Some(w) = n.writer.clone() else { continue };
            let mut ran = false;
            for _ in 0..self.rng.below(3) {
                ran |= w.run_one();
            }
            if ran && n.replica.is_some() && !n.stalled(self.now) {
                self.ready(id);
            }
        }
    }

    /// Process a replica's work and route its output.
    fn ready(&mut self, id: u64) {
        let r = self.nodes[(id - 1) as usize]
            .replica
            .as_mut()
            .expect("ready on a live node");
        // As the server does: the leader's appends leave before its fsync.
        let mut early = Vec::new();
        r.handle_ready_with(Some(&mut |m| early.extend(m)))
            .unwrap_or_else(|e| panic!("seed {}: node {id} storage error: {e}", self.seed));
        let mut out = r.take_output();
        early.append(&mut out.messages);
        out.messages = early;
        let db = r.db().clone();
        let applied_here = r.applied();
        let ahead = r.applied_ahead();
        let n = &mut self.nodes[(id - 1) as usize];
        self.stats.applied_ahead += ahead - n.ahead_seen;
        n.ahead_seen = ahead;
        for e in out.applied {
            match self.log.get(&e.index) {
                Some((t, d)) => assert!(
                    *t == e.term && *d == e.data,
                    "{}: node {id} applied a different entry at {}",
                    self.ctx(),
                    e.index
                ),
                None => {
                    self.log.insert(e.index, (e.term, e.data));
                }
            }
        }
        self.max_applied = self.max_applied.max(applied_here);
        for m in out.messages {
            if self.rng.chance(1, 100) {
                continue; // lost
            }
            let copies = if self.rng.chance(1, 100) { 2 } else { 1 };
            for _ in 0..copies {
                let at = self.now + self.rng.range(1, 6);
                self.seq += 1;
                self.net.push((at, self.seq, m.clone()));
            }
        }
        for (token, index, result) in out.replies {
            let Some((c, pos)) = self.tokens.remove(&token) else {
                continue;
            };
            let client = &mut self.clients[c];
            match result {
                Err(Error::NotLeader { .. }) => {
                    self.stats.not_leader += 1;
                    if let Some(Req::Write(op)) = &client.req
                        && let Some(tag) = put_tag(op)
                    {
                        self.rejected.push(tag);
                    }
                    client.guess = client.guess % NODES + 1;
                    client.state = ClientState::Idle { at: self.now + 1 };
                }
                // Outcome unknown, or rejected before execution under load:
                // the checker relies on the log, so drop the request.
                Err(Error::Unavailable(_) | Error::Overloaded) => {
                    self.stats.timeouts += 1;
                    client.req = None;
                    client.guess = client.guess % NODES + 1;
                    client.state = ClientState::Idle { at: self.now + 1 };
                }
                result => {
                    let Some(Req::Write(op)) = client.req.take() else {
                        panic!("a write reply for a client not writing");
                    };
                    self.stats.writes_acked += 1;
                    self.acks.push(Ack {
                        at: self.now,
                        index,
                        pos,
                        result,
                        op,
                    });
                    client.state = ClientState::Idle {
                        at: self.now + self.rng.range(0, 20),
                    };
                }
            }
        }
        for (token, result) in out.reads {
            let Some((c, _)) = self.tokens.remove(&token) else {
                continue;
            };
            let client = &mut self.clients[c];
            match result {
                Ok(()) => {
                    let Some(Req::Read(pk)) = client.req.take() else {
                        panic!("a read permit for a client not reading");
                    };
                    let rec = db.get(KS, &pk).expect("strong read");
                    self.stats.reads_ok += 1;
                    self.reads.push(Read {
                        invoked: client.invoked,
                        pk,
                        hi: self.max_applied,
                        version: rec.map(|r| r.version),
                    });
                    client.state = ClientState::Idle {
                        at: self.now + self.rng.range(0, 20),
                    };
                }
                Err(_) => {
                    self.stats.not_leader += 1;
                    client.guess = client.guess % NODES + 1;
                    client.state = ClientState::Idle { at: self.now + 1 };
                }
            }
        }
    }

    fn new_request(&mut self) -> Req {
        let rng = &mut self.rng;
        let pk = Tuple(vec![Component::U64(rng.range(0, 5))]);
        if rng.chance(2, 5) {
            return Req::Read(pk);
        }
        let cond = match rng.below(4) {
            0 => Some(Condition::NotExists),
            1 => Some(Condition::VersionIs(rng.range(1, 40))),
            _ => None,
        };
        // Room for the attempt tag, added when the request is sent.
        let vlen = rng.below(40);
        let mut value = rng.bytes(vlen);
        value.extend_from_slice(&[0; TAG_LEN]);
        Req::Write(if rng.chance(1, 5) {
            WriteOp::Delete {
                keyspace: KS.into(),
                pk,
                cond,
            }
        } else {
            WriteOp::Put {
                keyspace: KS.into(),
                pk,
                value,
                keys: rng.chance(1, 2).then(|| {
                    vec![IndexKey {
                        index: UNIQ.into(),
                        key: Tuple(vec![Component::U64(rng.range(0, 4))]),
                    }]
                }),
                cond,
            }
        })
    }

    fn drive_clients(&mut self) {
        for c in 0..CLIENTS {
            let ready = match self.clients[c].state {
                ClientState::Idle { at } => at <= self.now,
                ClientState::Waiting {
                    deadline,
                    token,
                    node,
                } => {
                    let node_down = self.nodes[(node - 1) as usize].replica.is_none();
                    if deadline <= self.now || node_down {
                        // Outcome unknown: the request may still be applied.
                        // The checker uses the log, not this client's view.
                        self.tokens.remove(&token);
                        self.clients[c].req = None;
                        self.stats.timeouts += 1;
                        self.clients[c].guess = self.clients[c].guess % NODES + 1;
                        true
                    } else {
                        false
                    }
                }
            };
            if !ready || (!self.clients_on && self.clients[c].req.is_none()) {
                continue;
            }
            let mut req = match self.clients[c].req.clone() {
                Some(r) => r, // retry after NotLeader
                None => {
                    let r = self.new_request();
                    self.clients[c].invoked = self.now;
                    r
                }
            };
            // Every attempt gets a fresh tag, so the checker can tell
            // attempts apart in the log.
            if let Req::Write(WriteOp::Put { value, .. }) = &mut req {
                value.truncate(value.len().saturating_sub(TAG_LEN));
                value.extend_from_slice(&TAG.to_be_bytes());
                value.extend_from_slice(&self.next_tag.to_be_bytes());
                self.next_tag += 1;
            }
            let node = self.clients[c].guess;
            let token = self.next_token;
            self.next_token += 1;
            self.clients[c].req = Some(req.clone());
            self.clients[c].state = ClientState::Waiting {
                token,
                node,
                deadline: self.now + 500,
            };
            let n = &mut self.nodes[(node - 1) as usize];
            let stalled = n.stalled(self.now);
            let Some(r) = n.replica.as_mut() else {
                continue; // times out next step
            };
            match req {
                Req::Write(op) => {
                    self.tokens.insert(token, (c, n.batch.len()));
                    n.batch.push((token, op));
                }
                Req::Read(_) => {
                    self.tokens.insert(token, (c, 0));
                    if stalled {
                        n.deferred_reads.push(token);
                    } else {
                        r.read(token);
                        self.ready(node);
                    }
                }
            }
        }
    }

    /// Propose the schema and run until it is applied.
    fn create_schema(&mut self) {
        for _ in 0..20_000 {
            if self.log.values().any(|(_, d)| {
                matches!(
                    ipb::Command::decode(&d[..]).ok().and_then(|c| c.cmd),
                    Some(ipb::command::Cmd::CreateKeyspace(_))
                )
            }) {
                return;
            }
            self.now += 1;
            self.net.sort_by_key(|(t, s, _)| (*t, *s));
            while self.net.first().is_some_and(|(t, _, _)| *t <= self.now) {
                let (_, _, m) = self.net.remove(0);
                let to = m.to;
                if let Some(r) = self.nodes[(to - 1) as usize].replica.as_mut() {
                    r.step(m);
                    self.ready(to);
                }
            }
            self.run_log_writers();
            if self.now.is_multiple_of(TICK_MS) {
                for id in 1..=NODES {
                    self.nodes[(id - 1) as usize]
                        .replica
                        .as_mut()
                        .unwrap()
                        .tick();
                    self.ready(id);
                }
            }
            if self.now.is_multiple_of(50) {
                for id in 1..=NODES {
                    let r = self.nodes[(id - 1) as usize].replica.as_mut().unwrap();
                    if r.is_leader() {
                        r.propose(Proposal::CreateKeyspace(
                            0,
                            KS.into(),
                            vec![IndexDef::new(UNIQ, true)],
                        ));
                        self.ready(id);
                    }
                }
            }
        }
        panic!("seed {}: no leader created the schema", self.seed);
    }
}

/// Replay the agreed log through the model. Returns each op's result by
/// (index, position) and each key's version history.
#[allow(clippy::type_complexity)]
fn replay(
    log: &BTreeMap<u64, (u64, Vec<u8>)>,
    upto: u64,
) -> (
    Model,
    BTreeMap<(u64, usize), Result<WriteOutcome, Error>>,
    BTreeMap<Tuple, Vec<(u64, Option<u64>)>>,
    std::collections::BTreeSet<u64>,
) {
    let mut tags = std::collections::BTreeSet::new();
    let mut model = Model::new();
    let mut results = BTreeMap::new();
    let mut history: BTreeMap<Tuple, Vec<(u64, Option<u64>)>> = BTreeMap::new();
    for i in 1..=upto {
        let (_, data) = log
            .get(&i)
            .unwrap_or_else(|| panic!("index {i} was never applied"));
        if data.is_empty() {
            continue;
        }
        match ipb::Command::decode(&data[..]).unwrap().cmd.unwrap() {
            ipb::command::Cmd::Write(b) => {
                for (pos, op) in b.ops.into_iter().enumerate() {
                    let op = wire::log_op_from_pb(op).unwrap();
                    if let Some(t) = put_tag(&op) {
                        tags.insert(t);
                    }
                    let r = model.apply(&op);
                    let (WriteOp::Put { pk, .. } | WriteOp::Delete { pk, .. }) = &op else {
                        unreachable!("the simulation only puts and deletes");
                    };
                    let v = model.get(KS, pk).unwrap().map(|r| r.version);
                    let h = history.entry(pk.clone()).or_default();
                    if h.last().map(|(_, v)| *v) != Some(v) {
                        h.push((i, v));
                    }
                    results.insert((i, pos), r);
                }
            }
            ipb::command::Cmd::CreateKeyspace(c) => {
                let idx: Vec<_> = c.indexes.into_iter().map(wire::index_def_from_pb).collect();
                let _ = model.create_keyspace(&c.name, &idx);
            }
            ipb::command::Cmd::CreateIndex(_) | ipb::command::Cmd::Txn(_) => {
                unreachable!("not used here")
            }
        }
    }
    (model, results, history, tags)
}

fn version_at(h: &[(u64, Option<u64>)], index: u64) -> Option<u64> {
    h.iter()
        .take_while(|(i, _)| *i <= index)
        .last()
        .and_then(|(_, v)| *v)
}

fn same(a: &Result<Reply, Error>, b: &Result<WriteOutcome, Error>) -> bool {
    match (a, b) {
        (Ok(Reply::Write(x)), Ok(y)) => x == y,
        (Err(x), Err(y)) => discriminant(x) == discriminant(y),
        _ => false,
    }
}

fn run(seed: u64, ms: u64) -> Stats {
    let mut sim = Sim::new(seed);
    sim.create_schema();
    let end = sim.now + ms;
    while sim.now < end {
        sim.step();
    }
    // Heal everything and let the group converge.
    sim.faults = false;
    sim.isolated = None;
    for n in &mut sim.nodes {
        n.restart_at = 0;
        n.stalled_until = n.stalled_until.min(sim.now + 1);
    }
    let quiesce = sim.now + 3000;
    while sim.now < quiesce {
        if sim.now + 1500 >= quiesce {
            sim.clients_on = false;
        }
        sim.step();
    }
    let ctx = sim.ctx();
    let applied: Vec<u64> = sim
        .nodes
        .iter()
        .map(|n| n.replica.as_ref().unwrap().applied())
        .collect();
    let upto = sim.max_applied;
    let (model, results, history, tags) = replay(&sim.log, upto);
    for t in &sim.rejected {
        assert!(
            !tags.contains(t),
            "{ctx}: a put answered NotLeader was executed (attempt {t})"
        );
    }
    for a in &sim.acks {
        assert!(
            a.index <= upto && a.index > 0,
            "{ctx}: write acked at index {} is not in the final log (applied {applied:?})",
            a.index
        );
        let want = &results[&(a.index, a.pos)];
        assert!(
            same(&a.result, want),
            "{ctx}: {:?} acked {:?}, model says {want:?}",
            a.op,
            a.result
        );
    }
    for r in &sim.reads {
        let lo = sim
            .acks
            .iter()
            .filter(|a| a.at < r.invoked)
            .map(|a| a.index)
            .max()
            .unwrap_or(0);
        let h = history.get(&r.pk).map(|v| v.as_slice()).unwrap_or(&[]);
        let ok = (lo..=r.hi).any(|p| version_at(h, p) == r.version);
        assert!(
            ok,
            "{ctx}: stale or impossible read of {:?}: got version {:?}, valid range of indexes {lo}..={} (history {h:?})",
            r.pk, r.version, r.hi
        );
    }
    // Convergence: every replica holds the model's state.
    for (i, n) in sim.nodes.iter().enumerate() {
        let r = n.replica.as_ref().unwrap();
        assert_eq!(r.applied(), upto, "{ctx}: node {} did not catch up", i + 1);
        for k in 0..5u64 {
            let pk = Tuple(vec![Component::U64(k)]);
            assert_eq!(
                r.db().get(KS, &pk).unwrap(),
                model.get(KS, &pk).unwrap(),
                "{ctx}: node {} differs from the model at {pk:?}",
                i + 1
            );
        }
    }
    sim.stats
}

// spec: R-VER-2, R-VER-3, R-HA-1, R-HA-2, R-HA-3, R-CONS-1, R-STOR-3
#[test]
fn replicated_group_is_consistent_under_faults() {
    let mut total = Stats::default();
    for seed in seeds(16) {
        let s = run(seed, 20_000);
        total.crashes += s.crashes;
        total.partitions += s.partitions;
        total.writes_acked += s.writes_acked;
        total.reads_ok += s.reads_ok;
        total.not_leader += s.not_leader;
        total.timeouts += s.timeouts;
        total.snapshots += s.snapshots;
        total.stalls += s.stalls;
        total.transfers += s.transfers;
        total.applied_ahead += s.applied_ahead;
        total.slow_disks += s.slow_disks;
        total.process_crashes += s.process_crashes;
    }
    eprintln!("simulation: {total:?}");
    assert!(total.writes_acked > 0 && total.reads_ok > 0);
    assert!(
        total.applied_ahead > 0,
        "no entry was applied ahead of its own fsync"
    );
}

/// Regression (E-0036): a partitioned leader must not serve a strong read
/// that misses a write the new leader already acknowledged. raft-rs's
/// `LeaseBased` reads did, for up to an election timeout. The second variant
/// also stalls the old leader's thread through the election: a lease counted
/// in delivered ticks rather than elapsed time outlived the stall.
// spec: R-CONS-1, R-HA-2, R-HA-2a, R-VER-6
#[test]
fn isolated_leader_never_serves_stale_reads() {
    let mut served = 0;
    for (seed, stall) in seeds(200).into_iter().flat_map(|s| [(s, 0), (s, 300)]) {
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.clients_on = false;
        sim.create_schema();
        for _ in 0..sim.rng.range(0, 30) {
            sim.step();
        }
        let leader = |sim: &Sim, not: u64| {
            (1..=NODES).find(|id| {
                *id != not
                    && sim.nodes[(*id - 1) as usize]
                        .replica
                        .as_ref()
                        .unwrap()
                        .is_leader()
            })
        };
        let old = leader(&sim, 0).unwrap();
        // The scenario only means something if the old leader holds a lease.
        for _ in 0..1000 {
            if sim.nodes[(old - 1) as usize]
                .replica
                .as_ref()
                .unwrap()
                .has_lease()
            {
                break;
            }
            sim.step();
        }
        let o = sim.nodes[(old - 1) as usize].replica.as_ref().unwrap();
        assert!(
            o.is_leader() && o.has_lease(),
            "seed {seed}: no lease to test"
        );
        sim.isolated = Some((old, u64::MAX));
        sim.nodes[(old - 1) as usize].stalled_until = sim.now + stall;
        let pk = Tuple(vec![Component::U64(0)]);
        let mut acked = None;
        for _ in 0..2000 {
            sim.step();
            let Some(new) = leader(&sim, old) else {
                continue;
            };
            let r = sim.nodes[(new - 1) as usize].replica.as_mut().unwrap();
            if acked.is_none() {
                if let Some(rec) = r.db().get(KS, &pk).ok().flatten() {
                    acked = Some(rec.version);
                } else if sim.now.is_multiple_of(5) {
                    r.propose(Proposal::Write(vec![(
                        u64::MAX,
                        WriteOp::Put {
                            keyspace: KS.into(),
                            pk: pk.clone(),
                            value: vec![1],
                            keys: None,
                            cond: None,
                        },
                    )]));
                    sim.ready(new);
                }
                continue;
            }
            // A write is acknowledged on the new leader. Read on the old one,
            // once its thread runs again.
            if sim.nodes[(old - 1) as usize].stalled(sim.now) {
                continue;
            }
            let o = sim.nodes[(old - 1) as usize].replica.as_mut().unwrap();
            if !o.is_leader() {
                break;
            }
            o.read(u64::MAX - 1);
            o.handle_ready().unwrap();
            let out = o.take_output();
            for (_, res) in out.reads {
                if res.is_ok() {
                    served += 1;
                    let got = o.db().get(KS, &pk).unwrap().map(|r| r.version);
                    assert_eq!(
                        got, acked,
                        "seed {seed} (stall {stall} ms): stale read on the old leader"
                    );
                }
            }
        }
    }
    eprintln!("reads served by the isolated leader: {served}");
}

/// Measures how long a partitioned leader still believes it leads after a
/// new leader exists. With lease reads that overlap is a stale-read window.
#[test]
#[ignore]
fn lease_overlap_experiment() {
    let mut worst = 0u64;
    for seed in seeds(200) {
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.clients_on = false;
        sim.create_schema();
        for _ in 0..(sim.rng.range(0, 30)) {
            sim.step();
        }
        let old = (1..=NODES)
            .find(|id| {
                sim.nodes[(*id - 1) as usize]
                    .replica
                    .as_ref()
                    .unwrap()
                    .is_leader()
            })
            .unwrap();
        sim.isolated = Some((old, u64::MAX));
        let mut new_since = None;
        for _ in 0..2000 {
            sim.step();
            let old_leads = sim.nodes[(old - 1) as usize]
                .replica
                .as_ref()
                .unwrap()
                .is_leader();
            let other = (1..=NODES).filter(|i| *i != old).any(|i| {
                sim.nodes[(i - 1) as usize]
                    .replica
                    .as_ref()
                    .unwrap()
                    .is_leader()
            });
            if other && new_since.is_none() {
                new_since = Some(sim.now);
            }
            if !old_leads {
                if let Some(t) = new_since {
                    worst = worst.max(sim.now - t);
                }
                break;
            }
        }
    }
    eprintln!("worst overlap: {worst} ms (tick {TICK_MS} ms)");
}
