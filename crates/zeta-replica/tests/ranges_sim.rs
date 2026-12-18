//! Deterministic simulation of several ranges, each its own Raft group,
//! sharing each node's engine and log ([`zeta_replica::store::Store`],
//! R-STOR-5, step M2 of research/proposal-multi-raft.md).
//!
//! Three nodes hold three ranges each. Every range has a keyspace of the
//! same name, so the same name has a different id in each. Clients read
//! and overwrite a few keys per range while the network delays, drops,
//! duplicates and partitions messages, and nodes crash with torn and lost
//! writes, then restart. Logs are compacted often, so lagging replicas
//! catch up from snapshots of their range alone.
//!
//! What the checker proves, for every run:
//! - **Linearizability per key** (R-VER-3): what clients saw of each key,
//!   plus a final read, has a valid order under a register model. Writes
//!   whose outcome a client never learned may or may not have happened.
//! - **Convergence and isolation**: after faults stop, every replica of a
//!   range holds the same values and applied index, whatever the other
//!   ranges on its node did.
//!
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many
//! seeds.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use zeta_core::linearize::{self, Op, Verdict};
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;
use zeta_proto::ipb;
use zeta_replica::log::{LogJob, LogWriter};
use zeta_replica::raft::prelude::Message;
use zeta_replica::store::Store;
use zeta_replica::*;

const NODES: u64 = 3;
const RANGES: [u32; 3] = [0, 1, 5];
/// A range with no clients: its few entries (each new leader's) must not
/// keep the shared log's segments on disk (T-028).
const QUIET: u32 = 9;
const ALL_RANGES: [u32; 4] = [0, 1, 5, QUIET];
const KEYS: u64 = 3;
const CLIENTS_PER_RANGE: usize = 2;
const TICK_MS: u64 = 10;
const KS: &str = "k";

fn seeds(n: u64) -> Vec<u64> {
    let scale = std::env::var("ZETA_TEST_SCALE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    match std::env::var("ZETA_SEED").ok().and_then(|s| s.parse().ok()) {
        Some(s) => vec![s],
        None => (0..n * scale).collect(),
    }
}

fn config(id: u64, seed: u64) -> ReplicaConfig {
    ReplicaConfig {
        id,
        voters: (1..=NODES).collect(),
        // Tiny memtables, so freezes and flushes happen all the time.
        db: DbOptions {
            memtable_bytes: 4 << 10,
            max_frozen: 2,
            size_ratio: 3,
            cache_bytes: 64 << 10,
        },
        tuning: Tuning {
            election_ticks: 10,
            heartbeat_ticks: 2,
            checkpoint_bytes: 1 << 10,
            // A small log, so lagging replicas need snapshots.
            max_log_bytes: 3 << 10,
            segment_bytes: 1 << 10,
            max_msg_bytes: 2 << 10,
            snapshot_chunk_bytes: 1 << 10,
        },
        seed,
        record_applied: false,
    }
}

/// Log writes completed at moments the simulation picks (E-0048); lost or
/// torn if the node crashes first.
#[derive(Default)]
struct QueueWriter {
    jobs: std::sync::Mutex<VecDeque<LogJob>>,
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

    fn crash(&self, rng: &mut SimRng) {
        for job in self.jobs.lock().unwrap().drain(..) {
            if !rng.chance(1, 2) {
                break;
            }
            job.write().unwrap();
        }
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
    fn completed(&self) -> std::io::Result<u64> {
        Ok(self.done.load(Ordering::Acquire))
    }
}

#[derive(Clone)]
enum NetMsg {
    Raft(Message),
    Peer(ipb::PeerMessage),
}

impl NetMsg {
    fn ends(&self) -> (u64, u64) {
        match self {
            NetMsg::Raft(m) => (m.from, m.to),
            NetMsg::Peer(m) => (m.from, m.to),
        }
    }
}

struct Node {
    vfs: SimVfs,
    /// The log's disk: `vfs` itself, or on even seeds a disk of its own
    /// (the server's `log_dir`).
    log_vfs: SimVfs,
    writer: Arc<QueueWriter>,
    store: Option<Store>,
    restart_at: u64,
    boots: u64,
}

/// A register per key (R-VER-3).
struct Register;

#[derive(Clone, Debug)]
enum RegOp {
    Put(u64),
    Get,
}

impl linearize::Model for Register {
    type State = Option<u64>;
    type Input = RegOp;
    type Output = Option<u64>;

    fn step(&self, s: &Option<u64>, i: &RegOp, o: Option<&Option<u64>>) -> Option<Option<u64>> {
        match i {
            RegOp::Put(v) => Some(Some(*v)),
            RegOp::Get => match o {
                Some(seen) if seen != s => None,
                _ => Some(*s),
            },
        }
    }
}

/// One operation on a register, as its client saw it.
type RegHistOp = Op<RegOp, Option<u64>>;

struct Client {
    range: u32,
    guess: u64,
    /// The request in flight: its token, node, deadline, history entry and
    /// key.
    waiting: Option<(Token, u64, u64, usize, u64)>,
    next_at: u64,
}

struct Sim {
    rng: SimRng,
    seed: u64,
    now: u64,
    nodes: Vec<Node>,
    net: Vec<(u64, u64, u32, NetMsg)>,
    seq: u64,
    isolated: Option<(u64, u64)>,
    clients: Vec<Client>,
    next_token: Token,
    next_value: u64,
    /// Per (range, key): what clients saw.
    history: BTreeMap<(u32, u64), Vec<RegHistOp>>,
    /// Each history entry's place: (range, key, position).
    places: Vec<(u32, u64, usize)>,
    /// History entries to leave out (failed reads).
    dropped: Vec<bool>,
    faults: bool,
    clients_on: bool,
    crashes: u64,
    /// Leadership transfers started to spread leaders (R-PART-3).
    transfers: u64,
}

impl Sim {
    fn new(seed: u64) -> Sim {
        let nodes = (1..=NODES)
            .map(|id| {
                let vfs = SimVfs::new();
                let log_vfs = if seed.is_multiple_of(2) {
                    SimVfs::new()
                } else {
                    vfs.clone()
                };
                let writer = Arc::new(QueueWriter::default());
                let store = Store::open(
                    &config(id, seed),
                    &ALL_RANGES,
                    Arc::new(vfs.clone()),
                    Arc::new(log_vfs.clone()),
                    writer.clone(),
                )
                .unwrap();
                Node {
                    vfs,
                    log_vfs,
                    writer,
                    store: Some(store),
                    restart_at: 0,
                    boots: 0,
                }
            })
            .collect();
        let mut rng = SimRng::new(seed);
        let clients = RANGES
            .iter()
            .flat_map(|r| std::iter::repeat_n(*r, CLIENTS_PER_RANGE))
            .map(|range| Client {
                range,
                guess: rng.range(1, NODES + 1),
                waiting: None,
                next_at: 0,
            })
            .collect();
        Sim {
            rng,
            seed,
            now: 0,
            nodes,
            net: Vec::new(),
            seq: 0,
            isolated: None,
            clients,
            next_token: 1,
            next_value: 1,
            history: BTreeMap::new(),
            places: Vec::new(),
            dropped: Vec::new(),
            faults: true,
            clients_on: false,
            crashes: 0,
            transfers: 0,
        }
    }

    fn cut(&self, a: u64, b: u64) -> bool {
        matches!(self.isolated, Some((n, until)) if self.now < until && (a == n || b == n))
    }

    fn send(&mut self, range: u32, m: NetMsg) {
        let (from, to) = m.ends();
        if self.cut(from, to) || (self.faults && self.rng.chance(1, 30)) {
            return;
        }
        let copies = if self.faults && self.rng.chance(1, 50) {
            2
        } else {
            1
        };
        for _ in 0..copies {
            let at = self.now + self.rng.range(1, 15);
            self.seq += 1;
            self.net.push((at, self.seq, range, m.clone()));
        }
    }

    fn store(&mut self, id: u64) -> Option<&mut Store> {
        self.nodes[(id - 1) as usize].store.as_mut()
    }

    /// Let node `id` do all pending work and route what it produced.
    fn process(&mut self, id: u64) {
        let seed = self.seed;
        let Some(store) = self.store(id) else { return };
        let mut outs = Vec::new();
        for (r, mut x) in store.replicas_mut() {
            x.handle_ready()
                .unwrap_or_else(|e| panic!("seed {seed}: node {id} range {r}: {e}"));
            outs.push((r, x.take_output()));
        }
        store
            .maintain()
            .unwrap_or_else(|e| panic!("seed {seed}: node {id}: {e}"));
        let transfers = store.balance() as u64;
        // The freeze rule must not let the shared memtable grow without
        // bound (one pass's writes past twice its size, at most).
        let e = store.engine();
        assert!(
            e.active_bytes() <= 4 * e.memtable_bytes(),
            "seed {seed}: node {id}: memtable at {} bytes",
            e.active_bytes()
        );
        self.transfers += transfers;
        for (r, out) in outs {
            for m in out.messages {
                self.send(r, NetMsg::Raft(m));
            }
            for m in out.peer_messages {
                self.send(r, NetMsg::Peer(m));
            }
            for (t, _, res) in out.replies {
                self.answered(t, res.map(|_| None));
            }
            for (t, res) in out.reads {
                let res = res.map(|()| self.read_value(id, r, t));
                self.answered(t, res);
            }
        }
    }

    fn read_value(&mut self, id: u64, range: u32, t: Token) -> Option<u64> {
        let key = self
            .clients
            .iter()
            .find_map(|c| c.waiting.filter(|w| w.0 == t).map(|w| w.4))
            .unwrap_or(0);
        let x = self.store(id).unwrap().replica(range).unwrap();
        x.db()
            .get(KS, &tuple![key])
            .unwrap()
            .map(|r| u64::from_be_bytes(r.value[..8].try_into().unwrap()))
    }

    fn answered(&mut self, t: Token, res: Result<Option<u64>, Error>) {
        let now = self.now;
        let Some(c) = self
            .clients
            .iter_mut()
            .find(|c| c.waiting.is_some_and(|w| w.0 == t))
        else {
            return; // a client that gave up
        };
        let (_, node, _, h, _) = c.waiting.take().unwrap();
        c.next_at = now + 1;
        let (r, k, i) = self.places[h];
        let op = &mut self.history.get_mut(&(r, k)).unwrap()[i];
        match res {
            Ok(v) => {
                op.ret = Some(now);
                op.output = Some(match op.input {
                    RegOp::Get => v,
                    RegOp::Put(_) => None,
                });
            }
            Err(e) => {
                if matches!(e, Error::NotLeader { .. }) {
                    c.guess = node % NODES + 1;
                }
                // A failed read is left out; a failed write may have
                // happened, unless the replica refused it outright.
                if matches!(op.input, RegOp::Get) || matches!(e, Error::NotLeader { .. }) {
                    self.dropped[h] = true;
                }
            }
        }
    }

    fn start_requests(&mut self) {
        for c in 0..self.clients.len() {
            let now = self.now;
            let cl = &mut self.clients[c];
            if let Some((_, _, deadline, _, _)) = cl.waiting {
                if now >= deadline {
                    // Unknown outcome: a write stays in the history with no
                    // return; a read is left out.
                    let (_, node, _, h, _) = cl.waiting.take().unwrap();
                    cl.guess = node % NODES + 1;
                    if matches!(
                        self.history[&(self.places[h].0, self.places[h].1)][self.places[h].2].input,
                        RegOp::Get
                    ) {
                        self.dropped[h] = true;
                    }
                }
                continue;
            }
            if !self.clients_on || now < cl.next_at {
                continue;
            }
            let (range, node) = (cl.range, cl.guess);
            let key = self.rng.below(KEYS as usize) as u64;
            let t = self.next_token;
            self.next_token += 1;
            let put = self.rng.chance(1, 2);
            let input = if put {
                self.next_value += 1;
                RegOp::Put(self.next_value)
            } else {
                RegOp::Get
            };
            let h = self.places.len();
            let list = self.history.entry((range, key)).or_default();
            self.places.push((range, key, list.len()));
            self.dropped.push(false);
            list.push(Op {
                call: now,
                ret: None,
                input: input.clone(),
                output: None,
            });
            self.clients[c].waiting = Some((t, node, now + 400, h, key));
            {
                let Some(mut x) = self.store(node).and_then(|s| s.replica_mut(range)) else {
                    continue; // down: the request times out
                };
                match input {
                    RegOp::Put(v) => x.propose(Proposal::Write(vec![(
                        t,
                        Prepared::new(
                            BatchOp::Write(WriteOp::Put {
                                keyspace: KS.into(),
                                pk: tuple![key],
                                value: v.to_be_bytes().to_vec(),
                                keys: None,
                                cond: None,
                            }),
                            None,
                        ),
                    )])),
                    RegOp::Get => x.read(t),
                }
            }
            self.process(node);
        }
    }

    fn faults_step(&mut self) {
        if !self.faults {
            return;
        }
        if self.isolated.is_none_or(|(_, until)| self.now >= until) && self.rng.chance(1, 1500) {
            let n = self.rng.range(1, NODES + 1);
            self.isolated = Some((n, self.now + self.rng.range(100, 800)));
        }
        if self.rng.chance(1, 1200) {
            let i = self.rng.below(NODES as usize);
            let up = self.nodes.iter().filter(|n| n.store.is_some()).count();
            if self.nodes[i].store.is_some() && up == NODES as usize {
                self.crashes += 1;
                let rng = &mut self.rng;
                let n = &mut self.nodes[i];
                n.store = None;
                n.writer.crash(rng);
                if n.log_vfs.same(&n.vfs) {
                    n.vfs = n.vfs.crash(rng);
                    n.log_vfs = n.vfs.clone();
                } else {
                    // Volumes of their own: a power loss takes both, a
                    // lost device cache either one alone.
                    let (state, log) = match rng.range(0, 3) {
                        0 => (true, false),
                        1 => (false, true),
                        _ => (true, true),
                    };
                    if state {
                        n.vfs = n.vfs.crash(rng);
                    }
                    if log {
                        n.log_vfs = n.log_vfs.crash(rng);
                    }
                }
                n.restart_at = self.now + rng.range(50, 1500);
            }
        }
    }

    fn restart_due(&mut self) {
        for i in 0..self.nodes.len() {
            let n = &mut self.nodes[i];
            if n.store.is_none() && (self.now >= n.restart_at || !self.faults) {
                n.boots += 1;
                n.writer = Arc::new(QueueWriter::default());
                let cfg = config(i as u64 + 1, self.seed ^ (n.boots << 48));
                n.store = Some(
                    Store::open(
                        &cfg,
                        &ALL_RANGES,
                        Arc::new(n.vfs.clone()),
                        Arc::new(n.log_vfs.clone()),
                        n.writer.clone(),
                    )
                    .unwrap_or_else(|e| panic!("seed {}: reopen of {}: {e}", self.seed, i + 1)),
                );
            }
        }
    }

    fn step(&mut self) {
        self.now += 1;
        self.restart_due();
        self.faults_step();
        if self.now.is_multiple_of(TICK_MS) {
            for id in 1..=NODES {
                if let Some(s) = self.store(id) {
                    for (_, mut x) in s.replicas_mut() {
                        x.tick();
                    }
                }
            }
        }
        let now = self.now;
        let mut due: Vec<(u64, u64, u32, NetMsg)> = Vec::new();
        self.net.retain(|m| {
            if m.0 <= now {
                due.push(m.clone());
                false
            } else {
                true
            }
        });
        due.sort_by_key(|m| (m.0, m.1));
        for (_, _, range, m) in due {
            let (from, to) = m.ends();
            if self.cut(from, to) {
                continue;
            }
            let Some(mut x) = self.store(to).and_then(|s| s.replica_mut(range)) else {
                continue;
            };
            match m {
                NetMsg::Raft(m) => x.step(m),
                NetMsg::Peer(m) => x.step_peer(m),
            }
        }
        for id in 1..=NODES {
            let i = (id - 1) as usize;
            let Some(store) = self.nodes[i].store.as_ref() else {
                continue;
            };
            if self.rng.chance(1, 2) {
                self.nodes[i].writer.run_one();
            }
            if self.rng.chance(1, 3) {
                store.background_work().unwrap();
            }
            self.process(id);
        }
        self.start_requests();
    }

    /// Create the keyspace in every range, through each range's leader.
    fn create_schema(&mut self) {
        let mut done = [false; RANGES.len()];
        for _ in 0..20_000 {
            if done.iter().all(|d| *d) {
                return;
            }
            self.step();
            for (i, r) in RANGES.iter().enumerate() {
                if done[i] {
                    continue;
                }
                let propose = self.now.is_multiple_of(50);
                for id in 1..=NODES {
                    let Some(mut x) = self.store(id).and_then(|s| s.replica_mut(*r)) else {
                        continue;
                    };
                    if x.db().catalog().by_name.contains_key(KS) {
                        done[i] = true;
                    } else if x.is_leader() && propose {
                        x.propose(Proposal::CreateKeyspace(0, KS.into(), vec![]));
                    }
                }
            }
        }
        panic!("seed {}: schema not created", self.seed);
    }
}

fn run(seed: u64) -> (u64, u64, usize, u64) {
    let mut sim = Sim::new(seed);
    sim.create_schema();
    sim.clients_on = true;
    for _ in 0..3_000 {
        sim.step();
    }
    // Stop faults and clients; let everything settle.
    sim.faults = false;
    sim.isolated = None;
    sim.clients_on = false;
    for _ in 0..3_000 {
        sim.step();
    }
    let ctx = format!("seed {seed}");
    // Settled, every range is led by its preferred node: voter r mod 3 in
    // id order (R-PART-3).
    for r in ALL_RANGES {
        let want = 1 + u64::from(r) % NODES;
        let led = sim.store(want).unwrap().replica(r).unwrap().is_leader();
        assert!(led, "{ctx}: range {r} is not led by node {want}");
    }
    // The shared log stays bounded, the quiet range included: the ranges
    // keep at most their limits' worth of entries (twice, for snapshot
    // fetches and lagging followers), in a few segments.
    for id in 1..=NODES {
        use zeta_core::vfs::Vfs;
        let segments = sim.nodes[(id - 1) as usize]
            .log_vfs
            .list()
            .unwrap()
            .iter()
            .filter(|n| n.starts_with("raft-"))
            .count();
        let n = &sim.nodes[(id - 1) as usize];
        if !n.log_vfs.same(&n.vfs) {
            // With the log on a disk of its own, each kind of file stays
            // on its disk.
            let names = n.vfs.list().unwrap();
            assert!(
                !names.iter().any(|f| f.starts_with("raft-")),
                "{ctx}: log on the state disk"
            );
            let names = n.log_vfs.list().unwrap();
            assert!(
                !names.iter().any(|f| f.starts_with("state")),
                "{ctx}: state on the log disk"
            );
        }
        eprintln!("{ctx}: node {id}: {segments} log segments");
        assert!(segments <= 12, "{ctx}: node {id}: {segments} log segments");
    }
    let mut installs = 0;
    for r in RANGES {
        let mut first: Option<(u64, Vec<Option<u64>>)> = None;
        for id in 1..=NODES {
            let x = sim.store(id).unwrap().replica(r).unwrap();
            installs += x.snapshots_installed();
            let vals: Vec<Option<u64>> = (0..KEYS)
                .map(|k| {
                    x.db()
                        .get(KS, &tuple![k])
                        .unwrap()
                        .map(|r| u64::from_be_bytes(r.value[..8].try_into().unwrap()))
                })
                .collect();
            let state = (x.applied(), vals);
            match &first {
                None => first = Some(state),
                Some(f) => assert_eq!(f, &state, "{ctx}: range {r} diverged on node {id}"),
            }
        }
        // A final read of every key.
        let (_, vals) = first.unwrap();
        for (k, v) in vals.into_iter().enumerate() {
            let now = sim.now;
            sim.history.entry((r, k as u64)).or_default().push(Op {
                call: now,
                ret: Some(now),
                input: RegOp::Get,
                output: Some(v),
            });
        }
    }
    let mut ops = 0;
    for ((r, k), h) in &sim.history {
        let kept: Vec<RegHistOp> = h
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                !sim.places
                    .iter()
                    .position(|p| *p == (*r, *k, *i))
                    .is_some_and(|p| sim.dropped[p])
            })
            .map(|(_, o)| o.clone())
            .collect();
        ops += kept.len();
        let v = linearize::check(&Register, None, &kept, 10_000_000);
        assert!(
            !matches!(v, Verdict::Violation { .. }),
            "{ctx}: range {r} key {k} is not linearizable: {v:?}"
        );
    }
    (installs, sim.crashes, ops, sim.transfers)
}

// spec: R-STOR-5, R-VER-2, R-VER-3, R-HA-1
#[test]
fn ranges_sharing_nodes_stay_consistent_under_faults() {
    let (mut installs, mut crashes, mut ops, mut transfers) = (0, 0, 0, 0);
    for seed in seeds(16) {
        let (i, c, o, t) = run(seed);
        installs += i;
        crashes += c;
        ops += o;
        transfers += t;
    }
    eprintln!(
        "operations checked: {ops}, crashes: {crashes}, snapshot installs: {installs}, \
         leader transfers: {transfers}"
    );
    if std::env::var("ZETA_SEED").is_err() {
        assert!(installs > 0, "no range caught up from a snapshot");
    }
}
