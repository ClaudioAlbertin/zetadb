//! Deterministic simulation of several groups,
//! sharing each node's engine and log ([`zeta_replica::store::Store`],
//! R-STOR-5, step M2 of proposals/multi-raft.md).
//!
//! Three nodes hold every group each, or five nodes hold three of each
//! group's replicas (R-HA-1). In a third kind of run, on six nodes, the
//! replicas move (R-PART-7): group 0 has the table of placements, nodes are
//! drained and come back, some lose their disks and return empty, and the
//! replication factor changes. Every group has a keyspace of the
//! same name, so the same name has a different id in each. Clients read
//! and overwrite a few keys per group while the network delays, drops,
//! duplicates and partitions messages, and nodes crash with torn and lost
//! writes, then restart. Logs are compacted often, so lagging replicas
//! catch up from snapshots of their group alone.
//!
//! Transactions also move amounts between the accounts of a group, each of
//! which records itself. What the groups have in common is the node: the order
//! of transactions across them has a simulation of its own
//! (`order_raft_sim.rs`).
//!
//! In a fourth kind of run, each group also has a client that sends batches
//! and range deletes (R-API-8), and sends each again until it is answered.
//!
//! In a fifth kind, the nodes are in three regions, some milliseconds apart,
//! all of whose nodes can be cut off at once, and each group has a home
//! (R-PART-9), which an operator changes.
//!
//! What the checker proves, for every run:
//! - **Linearizability per key** (R-VER-3): what clients saw of each key,
//!   plus a final read, has a valid order under a register model. Writes
//!   whose outcome a client never learned may or may not have happened.
//!   Some records expire (R-API-9), each at one point in that order and
//!   not before its time.
//! - **Convergence and isolation**: after faults stop, every replica of a
//!   group holds the same values and applied index, whatever the other
//!   groups on its node did.
//! - **Atomic transfers**: in the end each account's balance is its funds
//!   plus exactly the transfers recorded as committed, none negative; every
//!   transfer reported committed is recorded, and
//!   none reported aborted is.
//! - **Bulk operations**: each write of a batch takes effect exactly once,
//!   however often the batch was sent, and a repeated answer is the first
//!   one. A range delete leaves nothing within its bounds but what was
//!   written behind its steps, and touches nothing outside them.
//!
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many
//! seeds.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use zeta_core::catalog::KeyspaceDef;
use zeta_core::linearize::{self, Op, Verdict};
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;
use zeta_proto::ipb;
use zeta_replica::log::{LogJob, LogWriter};
use zeta_replica::membership::{Members, founding_members, slot_of};
use zeta_replica::raft::prelude::{Message, MessageType};
use zeta_replica::store::Store;
use zeta_replica::*;

mod moving;
use moving::{COPIES, Carried, FACTOR, Mover, TICK_MS, region_of};

/// Two nodes in each of two regions, and one in a third.
const REGIONS: [&str; 5] = ["a", "a", "b", "b", "c"];

/// More nodes than each group has replicas or the meta group voters. The first
/// five found it, so without the first region it would have no majority.
const MORE: [&str; 8] = ["a", "a", "a", "b", "b", "b", "c", "c"];

/// Group 0 holds keyspaces here like the others, unlike a cluster's meta
/// group (R-PART-6): to this crate it is a group like any.
const GROUPS: [u32; 3] = [0, 1, 2];
/// A group with no clients: its few entries (each new leader's) must not
/// keep the shared log's segments on disk (T-028).
const QUIET: u32 = 3;
const ALL_GROUPS: [u32; 4] = [0, 1, 2, QUIET];
const KEYS: u64 = 3;
const CLIENTS_PER_GROUP: usize = 2;
/// Where the simulated wall clock starts.
const WALL_START_MS: u64 = 1_000_000;
const KS: &str = "k";
/// Accounts per group, in keyspace `a<group>` of their group.
const ACCOUNTS: u64 = 2;
const FUNDS: i64 = 100;
/// A transfer's record, in the accounts' keyspace: this plus its id.
const LOG_PK: u64 = 1 << 32;
/// Where the records that transfers write to expire begin, and how many
/// there are: few, so that transfers write ones that are due (R-API-9).
const LEASE_PK: u64 = 1 << 33;
const LEASES: usize = 8;

/// Records that one step of a range delete deletes at most, as
/// `MAX_BATCH_OPS` in the server: few, so that deletes take many steps.
const DELETE_STEP: u32 = 3;
/// How long a bulk client waits for an answer before it sends again.
const BULK_WAIT_MS: u64 = 400;

fn bulk_ks(group: u32) -> String {
    format!("b{group}")
}

/// The keys a bulk client writes: some extend others, which a range
/// delete's steps must not skip (E-0158).
fn bulk_keys() -> Vec<Tuple> {
    (0..3u64)
        .flat_map(|g| std::iter::once(tuple![g]).chain((0..5u64).map(move |i| tuple![g, i])))
        .collect()
}

fn acct_ks(group: u32) -> String {
    format!("a{group}")
}

/// A read mode, as a follower serves it (R-CONS-3): `Bounded` by
/// milliseconds; `AsOf` milliseconds before 100 ms past the replica's
/// resolved timestamp.
#[derive(Clone, Copy)]
enum Mode {
    Session,
    Bounded(u64),
    AsOf(u64),
}

/// One transfer between two accounts of a group, and what its client was told.
struct Transfer {
    group: u32,
    from: u64,
    to: u64,
    amount: i64,
    reported: Option<bool>,
}

fn seeds(n: u64) -> Vec<u64> {
    let scale = std::env::var("ZETA_TEST_SCALE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    match std::env::var("ZETA_SEED").ok().and_then(|s| s.parse().ok()) {
        Some(s) => vec![s],
        None => (seed_base()..seed_base() + n * scale)
            .chain(REGRESSIONS.iter().copied().filter(|s| *s >= n * scale))
            .collect(),
    }
}

/// Run `f` for each of [`seeds`], on as many threads as there are cores: a
/// run depends on its seed alone. Once one fails, no other is started.
fn for_each_seed(n: u64, f: impl Fn(u64) + Sync) {
    let seeds = seeds(n);
    let (next, failed) = (AtomicUsize::new(0), AtomicBool::new(false));
    let work = || {
        while !failed.load(Ordering::Relaxed)
            && let Some(seed) = seeds.get(next.fetch_add(1, Ordering::Relaxed))
        {
            if let Err(e) = catch_unwind(AssertUnwindSafe(|| f(*seed))) {
                failed.store(true, Ordering::Relaxed);
                resume_unwind(e);
            }
        }
    };
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|s| {
        let threads: Vec<_> = (0..cores.min(seeds.len())).map(|_| s.spawn(work)).collect();
        for t in threads {
            t.join().unwrap_or_else(|e| resume_unwind(e));
        }
    });
}

/// Where the seeds start: `ZETA_SEED_BASE`, 0 by default. The extended
/// tier sets it to run seeds no other run has (SPEC §10.1, R-VER-2).
fn seed_base() -> u64 {
    std::env::var("ZETA_SEED_BASE")
        .map_or(0, |s| s.parse().expect("ZETA_SEED_BASE is a seed number"))
}

/// Seeds that once found a bug, run with every scale (R-VER-6). 89: a
/// leader kept proposals a later leader had truncated, and with them
/// never advanced its idle group's commit timestamp.
/// 65035: a replica that had paused for a snapshot was elected by members it
/// knew to be outdated, and ended a swap a second time (E-0269).
const REGRESSIONS: &[u64] = &[89, 65035];

/// The simulated wall clock, in milliseconds, before each node's skew.
type Clock = Arc<AtomicU64>;

/// How far apart nodes' clocks may be, at most: half the jump a node
/// accepts from another's timestamp (`MAX_CLOCK_JUMP_MS`).
const MAX_SKEW_MS: u64 = zeta_core::hlc::MAX_CLOCK_JUMP_MS / 2;

/// Node `id`'s view of the simulated wall clock: ahead by up to
/// [`MAX_SKEW_MS`], chosen by the run's seed and kept across restarts, as
/// real clocks are off (R-TXN-7, R-CONS-7).
fn node_hlc(clock: &Clock, seed: u64, id: u64) -> Arc<zeta_core::hlc::Hlc> {
    let base = seed & ((1 << 48) - 1);
    let skew = SimRng::new(base ^ (id << 52) ^ 0xc10c).range(0, MAX_SKEW_MS + 1);
    let clock = clock.clone();
    Arc::new(zeta_core::hlc::Hlc::new(Arc::new(move || {
        clock.load(Ordering::Relaxed) + skew
    })))
}

/// Most seeds give each node's leaders a change feed retention of a
/// second or two, a different one on each node, so that delete markers are
/// purged within a run and replicas must purge by each entry's value to
/// agree (R-CDC-5).
fn set_retention(store: &mut Store, seed: u64, id: u64) {
    let ms = if seed.is_multiple_of(3) {
        0
    } else {
        (1 + id) * 500
    };
    for (_, mut x) in store.replicas_mut() {
        x.set_cdc_retention(ms);
    }
}

fn config(id: u64, seed: u64, clock: &Clock) -> ReplicaConfig {
    ReplicaConfig {
        id,
        members: Members::default(), // Each group's own.
        // Tiny memtables, so freezes and flushes happen all the time.
        db: DbOptions {
            memtable_bytes: 4 << 10,
            max_frozen: 2,
            size_ratio: 3,
            cache_bytes: 64 << 10,
            ..DbOptions::default()
        },
        tuning: Tuning {
            election_ticks: 10,
            heartbeat_ticks: 2,
            checkpoint_bytes: 1 << 10,
            // A small log, so lagging replicas need snapshots.
            max_log_bytes: 3 << 10,
            segment_bytes: 1 << 10,
            max_msg_bytes: 2 << 10,
            max_uncommitted_bytes: 256 << 20,
            snapshot_chunk_bytes: 1 << 10,
            ..Tuning::default()
        },
        seed,
        record_applied: false,
        hlc: node_hlc(clock, seed, id),
        ack: zeta_replica::Ack::Disk,
    }
}

fn id_of(i: usize) -> u64 {
    i as u64 + 1
}

/// Each group and the members it is founded with, in a cluster of `nodes`.
fn founded(nodes: u64) -> Vec<(u32, Members)> {
    let slots = (1..=nodes).collect();
    ALL_GROUPS
        .iter()
        .map(|&r| (r, founding_members(r, &slots, FACTOR)))
        .collect()
}

/// Log writes completed at moments the simulation picks (E-0048); lost or
/// torn if the node crashes first.
#[derive(Default)]
struct QueueWriter {
    jobs: std::sync::Mutex<VecDeque<LogJob>>,
    done: AtomicU64,
    submitted: AtomicU64,
    /// For each memtable frozen and not yet flushed, oldest first: the last
    /// job submitted before the freeze.
    frozen: std::sync::Mutex<VecDeque<u64>>,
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

    /// Whatever was flushed since the last call was in the log first: every
    /// write submitted before its freeze is durable. Else a crash could
    /// leave a group's state ahead of its log (E-0295).
    fn check_flushes(&self, frozen: usize, ctx: &str) {
        let mut waiting = self.frozen.lock().unwrap();
        while waiting.len() > frozen {
            let job = waiting.pop_front().unwrap();
            let done = self.done.load(Ordering::Acquire);
            assert!(job <= done, "{ctx}: flushed ahead of log job {job}");
        }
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
        self.submitted.store(job.number, Ordering::Release);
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

#[derive(Clone)]
enum NetMsg {
    Raft(Message),
    Peer(ipb::PeerMessage),
    /// What one node tells another about a group's placement.
    Carried(Carried),
    /// How new a node's table of placements is: from, to, version.
    Table(u64, u64, u64),
    /// Any of these with its sender's clock (R-TXN-7).
    Stamped(u64, Box<NetMsg>),
}

impl NetMsg {
    fn ends(&self) -> (u64, u64) {
        match self {
            NetMsg::Raft(m) => (m.from, m.to),
            NetMsg::Peer(m) => (m.from, m.to),
            NetMsg::Carried(c) => (c.from, c.to),
            NetMsg::Table(from, to, _) => (*from, *to),
            NetMsg::Stamped(_, m) => m.ends(),
        }
    }
}

struct Node {
    /// Its clock, a new one after each restart.
    hlc: Arc<zeta_core::hlc::Hlc>,
    /// Its own id: its slot, and an incarnation once it lost its disk.
    id: u64,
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
    Delete,
    Get,
    /// The record expired, by the time to live that the put of this value,
    /// or the `SetTtl` of this number, gave it (R-API-9): nobody's request,
    /// and it need not happen, if that was replaced first.
    Expire(u64),
    /// Change the time to live (R-API-10), with a number of its own. Its
    /// output is `Some` if it found a record.
    SetTtl(Option<u64>, u64),
}

impl linearize::Model for Register {
    /// The value, and what last set when it expires: the put of that value
    /// or the `SetTtl` of that number.
    type State = Option<(u64, u64)>;
    type Input = RegOp;
    type Output = Option<u64>;

    fn step(&self, s: &Self::State, i: &RegOp, o: Option<&Option<u64>>) -> Option<Self::State> {
        match i {
            RegOp::Put(v) => Some(Some((*v, *v))),
            RegOp::Delete => Some(None),
            RegOp::Expire(by) => s.is_some_and(|(_, b)| b == *by).then_some(None),
            RegOp::SetTtl(_, by) => match o {
                Some(found) if found.is_some() != s.is_some() => None,
                _ => Some(s.map(|(v, _)| (v, *by))),
            },
            RegOp::Get => match o {
                Some(seen) if *seen != s.map(|(v, _)| v) => None,
                _ => Some(*s),
            },
        }
    }

    fn read_only(&self, i: &RegOp, _: Option<&Option<u64>>) -> bool {
        matches!(i, RegOp::Get)
    }
}

/// One operation on a register, as its client saw it.
type RegHistOp = Op<RegOp, Option<u64>>;

struct Client {
    group: u32,
    guess: u64,
    /// The request in flight: its token, node, deadline, history entry and
    /// key.
    waiting: Option<(Token, u64, u64, usize, u64)>,
    next_at: u64,
    /// The latest timestamp any of its writes committed at or its
    /// session reads were served at (R-CONS-6).
    session: u64,
    /// Per key: when its last acknowledged put was called, and when the
    /// write its last session read saw was called.
    wrote: BTreeMap<u64, u64>,
    saw: BTreeMap<u64, u64>,
}

/// Where a consumer resumes: each feed's position, and what it held.
type Saved = (Vec<ChangesFrom>, Vec<BTreeMap<Tuple, Record>>);

/// One change feed a consumer reads: a keyspace in a group.
struct Feed {
    group: u32,
    keyspace: String,
    from: ChangesFrom,
    /// Where its current round ended, once it has.
    watermark: Option<u64>,
    done: bool,
    /// The resolved timestamp its last page reported.
    resolved: u64,
}

/// A consumer of change feeds across groups (R-VER-7): it ends every
/// feed's round at one timestamp, as the client's subscription does, and
/// holds each feed's records. Now and then it loses what it read since
/// its saved place, as a consumer that crashes would, and resumes there.
struct Consumer {
    feeds: Vec<Feed>,
    state: Vec<BTreeMap<Tuple, Record>>,
    target: Option<u64>,
    emitted: u64,
    saved: Option<Saved>,
    next: usize,
    checks: u64,
}

impl Consumer {
    fn new() -> Consumer {
        let feeds: Vec<Feed> = GROUPS
            .iter()
            .flat_map(|r| [(*r, KS.to_string()), (*r, acct_ks(*r))])
            .map(|(group, keyspace)| Feed {
                group,
                keyspace,
                from: ChangesFrom::Beginning,
                watermark: None,
                done: false,
                resolved: 0,
            })
            .collect();
        Consumer {
            state: vec![BTreeMap::new(); feeds.len()],
            feeds,
            target: None,
            emitted: 0,
            saved: None,
            next: 0,
            checks: 0,
        }
    }

    /// Back to the saved place, or the beginning.
    fn resume(&mut self) {
        let (froms, state) = self.saved.clone().unwrap_or_else(|| {
            (
                vec![ChangesFrom::Beginning; self.feeds.len()],
                vec![BTreeMap::new(); self.feeds.len()],
            )
        });
        for (f, from) in self.feeds.iter_mut().zip(froms) {
            f.from = from;
            f.watermark = None;
            f.done = false;
        }
        self.state = state;
        self.target = None;
    }

    fn save(&mut self) {
        let froms = self.feeds.iter().map(|f| f.from.clone()).collect();
        self.saved = Some((froms, self.state.clone()));
    }
}

/// One write of a batch.
struct BulkWrite {
    pk: Tuple,
    op: WriteOp,
    seq: u64,
    /// The token of its latest attempt, while that is unanswered.
    sent: Option<Token>,
    result: Option<Result<WriteOutcome, Error>>,
    /// The result an earlier answer gave, which was lost on its way.
    lost: Option<Result<WriteOutcome, Error>>,
}

/// A range delete under way (R-API-8).
struct BulkDelete {
    /// Where the current step starts.
    start: Bound<Tuple>,
    end: Bound<Tuple>,
    /// Whether the current step was sent before, and may have run in part.
    again: bool,
    phase: DeletePhase,
}

enum DeletePhase {
    /// The next step is to be sent.
    Idle,
    /// Waiting to read, as a strong read does.
    Reading(Token),
    /// Deleting what it read: the deletes without an answer, how many
    /// records the others deleted, and where the next step starts.
    Deleting(Vec<Token>, u64, Option<Tuple>),
}

/// A client of one group that sends batches and range deletes, as the
/// client libraries and the server run them between them. Nobody else writes
/// to its keyspace, so it knows what every answer must be.
struct Bulk {
    group: u32,
    guess: u64,
    /// The node it asked last.
    asked: u64,
    /// Its session's registration, until it is answered (R-API-6).
    registering: Option<Token>,
    /// The number of its keyspace, once registered.
    shard: u32,
    registered: bool,
    next_seq: u64,
    /// When to send again, if no answer comes.
    deadline: u64,
    batch: Vec<BulkWrite>,
    delete: Option<BulkDelete>,
    /// What its keyspace holds, by every answer so far.
    model: BTreeMap<Tuple, i64>,
}

impl Bulk {
    fn new(group: u32) -> Bulk {
        Bulk {
            group,
            guess: 1,
            asked: 1,
            registering: None,
            shard: 0,
            registered: false,
            next_seq: 0,
            deadline: 0,
            batch: Vec::new(),
            delete: None,
            model: BTreeMap::new(),
        }
    }

    /// Its session, one for its keyspace.
    fn origin(&self, seq: u64) -> Origin {
        let session = 0xb01c_0000 + u128::from(self.group);
        Origin {
            shard: self.shard,
            session,
            seq,
        }
    }

    /// Give up on the attempt at a delete step under way, if any: some of
    /// its deletes may have run, or may yet.
    fn stop_step(&mut self) {
        if let Some(d) = &mut self.delete {
            d.again |= matches!(d.phase, DeletePhase::Deleting(..));
            d.phase = DeletePhase::Idle;
        }
    }

    fn idle(&self) -> bool {
        self.batch.is_empty() && self.delete.is_none()
    }
}

/// Whether `pk` is within a scan's bounds, which take a shorter key as a
/// prefix (R-DATA-6).
fn within(pk: &Tuple, start: &Bound<Tuple>, end: &Bound<Tuple>) -> bool {
    let from = match start {
        Bound::Included(s) => pk >= s,
        Bound::Unbounded => true,
        Bound::Excluded(_) => unreachable!("not drawn"),
    };
    from && match end {
        Bound::Included(e) => pk <= e || pk.0.starts_with(&e.0),
        Bound::Excluded(e) => pk < e,
        Bound::Unbounded => true,
    }
}

struct Sim {
    /// Clients that send batches and range deletes, and their draws.
    bulk: Vec<Bulk>,
    bulk_rng: SimRng,
    rng: SimRng,
    /// Draws the times to live of clients' puts (R-API-9).
    ttl_rng: SimRng,
    seed: u64,
    now: u64,
    clock: Clock,
    nodes: Vec<Node>,
    net: Vec<(u64, u64, u32, NetMsg)>,
    seq: u64,
    isolated: Option<(u64, u64)>,
    /// The nodes are in regions, and those of the first are cut off from the
    /// others until then.
    regions: &'static [&'static str],
    lost: Option<(&'static str, u64)>,
    /// `MsgTimeoutNow` to other nodes is lost.
    no_transfers: bool,
    /// What each node knows of the others' tables of placements, by slot.
    tables: Vec<BTreeMap<u64, u64>>,
    /// Every replica is told that followers want fresh reads (E-0154):
    /// odd seeds.
    fresh: bool,
    clients: Vec<Client>,
    next_token: Token,
    next_value: u64,
    /// Per (group, key): what clients saw.
    history: BTreeMap<(u32, u64), Vec<RegHistOp>>,
    /// Each history entry's place: (group, key, position).
    places: Vec<(u32, u64, usize)>,
    /// History entries to leave out (failed reads).
    dropped: Vec<bool>,
    faults: bool,
    clients_on: bool,
    /// Replicas move, by draws of its own, so that other seeds replay
    /// unchanged.
    moving: Option<Mover>,
    crashes: u64,
    /// Leadership transfers started to spread leaders (R-PART-3).
    transfers: u64,
    /// Puts given a time to live.
    expiring: u64,
    /// Changed times to live: those that found a record, and that did not.
    renewed: (u64, u64),
    moves: Vec<Transfer>,
    /// Transfers that nobody has answered, by their places in `moves`.
    asked: BTreeMap<Token, usize>,
    /// Per group and applied index: the commit timestamp of a replica there,
    /// and which.
    agreed: BTreeMap<(u32, u64), (u64, u64)>,
    stats: BTreeMap<&'static str, u64>,
    consumer: Option<Consumer>,
    /// Follower reads served by some replica: group, key, snapshot
    /// timestamp and value. Every replica must agree on each (R-CONS-4).
    snapshots: Vec<(u32, u64, u64, Option<u64>)>,
}

impl Sim {
    fn new(seed: u64) -> Sim {
        Sim::of(FACTOR as u64, seed, false)
    }

    /// A cluster whose nodes are in these regions.
    fn over(regions: &'static [&'static str], seed: u64) -> Sim {
        let mut sim = Sim::of(regions.len() as u64, seed, true);
        sim.regions = regions;
        sim.moving.as_mut().unwrap().regions = regions;
        sim
    }

    /// A cluster of `nodes` nodes.
    fn of(nodes: u64, seed: u64, moving: bool) -> Sim {
        let count = nodes;
        let clock: Clock = Arc::new(AtomicU64::new(WALL_START_MS));
        let nodes = (1..=count)
            .map(|id| {
                let vfs = SimVfs::new();
                let log_vfs = if seed.is_multiple_of(2) {
                    SimVfs::new()
                } else {
                    vfs.clone()
                };
                let writer = Arc::new(QueueWriter::default());
                let cfg = config(id, seed, &clock);
                let mut store = Store::open(
                    &cfg,
                    &founded(count),
                    Arc::new(vfs.clone()),
                    Arc::new(log_vfs.clone()),
                    writer.clone(),
                )
                .unwrap();
                set_retention(&mut store, seed, id);
                Node {
                    hlc: cfg.hlc,
                    id,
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
        let clients = GROUPS
            .iter()
            .flat_map(|r| std::iter::repeat_n(*r, CLIENTS_PER_GROUP))
            .map(|group| Client {
                group,
                guess: rng.range(1, count + 1),
                waiting: None,
                next_at: 0,
                session: 0,
                wrote: BTreeMap::new(),
                saw: BTreeMap::new(),
            })
            .collect();
        Sim {
            bulk: Vec::new(),
            bulk_rng: SimRng::new(seed ^ 0x6275_6c6b),
            rng,
            // Its own generator, so that seeds replay the rest unchanged.
            ttl_rng: SimRng::new(seed ^ 0x7474_6c00),
            expiring: 0,
            renewed: (0, 0),
            seed,
            now: 0,
            clock,
            nodes,
            net: Vec::new(),
            seq: 0,
            isolated: None,
            regions: &[],
            lost: None,
            no_transfers: false,
            tables: vec![BTreeMap::new(); count as usize],
            fresh: seed % 2 == 1,
            clients,
            next_token: 1,
            next_value: 1,
            history: BTreeMap::new(),
            places: Vec::new(),
            dropped: Vec::new(),
            faults: true,
            clients_on: false,
            moving: moving.then(|| Mover::new(seed, count as usize, vec![1, 2, QUIET], 0)),
            crashes: 0,
            transfers: 0,
            moves: Vec::new(),
            asked: BTreeMap::new(),
            agreed: BTreeMap::new(),
            consumer: None,
            snapshots: Vec::new(),
            stats: BTreeMap::new(),
        }
    }

    /// How many nodes there are.
    fn count(&self) -> u64 {
        self.nodes.len() as u64
    }

    /// The nodes holding a replica of `group`.
    fn holders(&self, group: u32) -> Vec<u64> {
        if let Some(placed) = self.table().groups.get(&group) {
            return placed.replicas.iter().map(|r| slot_of(r.id)).collect();
        }
        let all = founded(self.count());
        let of = all.into_iter().find(|(r, _)| *r == group);
        of.expect("a group of the cluster").1.voters
    }

    fn cut(&self, a: u64, b: u64) -> bool {
        if let Some((region, until)) = self.lost
            && self.now < until
            && (region_of(self.regions, a) == region) != (region_of(self.regions, b) == region)
        {
            return true;
        }
        matches!(self.isolated, Some((n, until)) if self.now < until && (a == n || b == n))
    }

    fn send(&mut self, group: u32, m: NetMsg) {
        let (from, to) = m.ends();
        let (from, to) = (slot_of(from), slot_of(to));
        if self.cut(from, to) || (self.faults && self.rng.chance(1, 30)) {
            return;
        }
        // As the server's messages do.
        let m = NetMsg::Stamped(self.nodes[from as usize - 1].hlc.now(), Box::new(m));
        let copies = if self.faults && self.rng.chance(1, 50) {
            2
        } else {
            1
        };
        for _ in 0..copies {
            let at = self.now
                + match !self.regions.is_empty() {
                    false => self.rng.range(1, 15),
                    true => distance(self.regions, from, to) + self.rng.range(0, 3),
                };
            self.seq += 1;
            self.net.push((at, self.seq, group, m.clone()));
        }
    }

    /// How new this node's table of placements is, for the others.
    fn tell_table(&mut self, id: u64) {
        let store = self.nodes[(id - 1) as usize].store.as_ref();
        let Some(version) = store.map(|s| moving::table_of(s).version) else {
            return;
        };
        for to in (1..=self.count()).filter(|to| *to != id) {
            self.send(0, NetMsg::Table(id, to, version));
        }
    }

    fn store(&mut self, id: u64) -> Option<&mut Store> {
        self.nodes[(id - 1) as usize].store.as_mut()
    }

    /// Let node `id` do all pending work and route what it produced.
    fn process(&mut self, id: u64) {
        let seed = self.seed;
        let nodes: Vec<u64> = (1..=self.nodes.len() as u64).collect();
        let writer = self.nodes[(id - 1) as usize].writer.clone();
        let tables = self.tables[(id - 1) as usize].clone();
        let Some(store) = self.store(id) else { return };
        let mut outs = Vec::new();
        for (r, mut x) in store.replicas_mut() {
            x.handle_ready()
                .unwrap_or_else(|e| panic!("seed {seed}: node {id} group {r}: {e}"));
            outs.push((r, x.take_output()));
        }
        let ctx = format!("seed {seed}: node {id}");
        let logged = writer.completed().unwrap();
        // A group that had to make room may have flushed.
        let frozen = store.engine().frozen();
        writer.check_flushes(frozen, &ctx);
        store
            .maintain()
            .unwrap_or_else(|e| panic!("seed {seed}: node {id}: {e}"));
        // It stops every group, so it must not wait for the disk (R-LAT-1).
        assert_eq!(
            writer.completed().unwrap(),
            logged,
            "{ctx}: maintaining waited for the log"
        );
        if store.engine().frozen() > frozen {
            let last = writer.submitted.load(Ordering::Acquire);
            writer.frozen.lock().unwrap().push_back(last);
        }
        let table = moving::table_of(store);
        let known = store.replica(0).unwrap().db().nodes();
        let newer = |slot| tables.get(&slot).is_some_and(|v| *v > table.version);
        let transfers = store.balance(&nodes, &table, &known, newer) as u64;
        // The freeze rule must not let the shared memtable grow without
        // bound (one pass's writes past its size, at most).
        let e = store.engine();
        assert!(
            e.active_bytes() <= 4 * e.memtable_bytes(),
            "seed {seed}: node {id}: memtable at {} bytes",
            e.active_bytes()
        );
        self.transfers += transfers;
        for (r, out) in outs {
            for m in out.messages {
                let transfer = m.get_msg_type() == MessageType::MsgTimeoutNow;
                if !(transfer && self.no_transfers) {
                    self.send(r, NetMsg::Raft(m));
                }
            }
            for m in out.peer_messages {
                self.send(r, NetMsg::Peer(m));
            }
            for (t, _, res) in out.replies {
                if self.bulk_answered(r, t, &res) {
                    continue;
                }
                if let Some(k) = self.asked.remove(&t) {
                    self.transferred(k, res);
                    continue;
                }
                self.answered(t, res.map(|_| None));
            }
            for (t, res) in out.reads {
                if self.bulk_read(id, r, t, &res) {
                    continue;
                }
                let res = res.map(|()| self.read_value(id, r, t));
                self.answered(t, res);
            }
        }
    }

    fn read_value(&mut self, id: u64, group: u32, t: Token) -> Option<u64> {
        let key = self
            .clients
            .iter()
            .find_map(|c| c.waiting.filter(|w| w.0 == t).map(|w| w.4))
            .unwrap_or(0);
        let x = self.store(id).unwrap().replica(group).unwrap();
        x.db()
            .get(KS, &tuple![key])
            .unwrap()
            .map(|r| u64::from_be_bytes(r.value[..8].try_into().unwrap()))
    }

    fn answered(&mut self, t: Token, res: Result<Option<u64>, Error>) {
        let (now, count) = (self.now, self.count());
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
        if res.is_ok() && !matches!(op.input, RegOp::Get) {
            // The replica that answered has applied the write: its
            // applied timestamp is at or above the write's commit.
            let applied = self.nodes[(node - 1) as usize]
                .store
                .as_ref()
                .and_then(|s| s.replica(r))
                .map_or(0, |x| x.db().applied_ts().unwrap());
            c.session = c.session.max(applied);
            if matches!(op.input, RegOp::Put(_)) {
                c.wrote.insert(k, op.call);
            }
        }
        match res {
            Ok(v) => {
                op.ret = Some(now);
                self.renewed.0 += matches!(op.input, RegOp::SetTtl(..)) as u64;
                op.output = Some(match op.input {
                    RegOp::Get => v,
                    RegOp::SetTtl(..) => Some(0),
                    RegOp::Put(_) | RegOp::Delete => None,
                    RegOp::Expire(_) => unreachable!("not a request"),
                });
            }
            Err(Error::NotFound) if matches!(op.input, RegOp::SetTtl(..)) => {
                op.ret = Some(now);
                op.output = Some(None);
                self.renewed.1 += 1;
            }
            Err(e) => {
                if matches!(e, Error::NotLeader { .. }) {
                    c.guess = node % count + 1;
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
            let (now, count) = (self.now, self.count());
            let cl = &mut self.clients[c];
            if let Some((_, _, deadline, _, _)) = cl.waiting {
                if now >= deadline {
                    // Unknown outcome: a write stays in the history with no
                    // return; a read is left out.
                    let (_, node, _, h, _) = cl.waiting.take().unwrap();
                    cl.guess = node % count + 1;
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
            let (group, node) = (cl.group, cl.guess);
            let key = self.rng.below(KEYS as usize) as u64;
            let t = self.next_token;
            self.next_token += 1;
            // Deletions now and then, which change feeds keep as markers
            // (R-CDC-1).
            let input = match self.rng.below(8) {
                0..=3 => {
                    self.next_value += 1;
                    RegOp::Put(self.next_value)
                }
                4 => RegOp::Delete,
                _ if self.ttl_rng.chance(1, 5) => {
                    self.next_value += 1;
                    let ttl = self.ttl_rng.chance(3, 4);
                    let ttl = ttl.then(|| self.ttl_rng.range(1, 1_500));
                    RegOp::SetTtl(ttl, self.next_value)
                }
                _ => RegOp::Get,
            };
            let h = self.places.len();
            let list = self.history.entry((group, key)).or_default();
            self.places.push((group, key, list.len()));
            self.dropped.push(false);
            list.push(Op {
                call: now,
                ret: None,
                input: input.clone(),
                output: None,
            });
            // A third of the puts expire while the run lasts, at the
            // earliest when the clock furthest ahead says so.
            let ttl_ms = match input {
                RegOp::Put(v) if self.ttl_rng.chance(1, 3) => {
                    let ttl = self.ttl_rng.range(1, 1_500);
                    list.push(Op {
                        call: (now + ttl).saturating_sub(MAX_SKEW_MS).max(now),
                        ret: None,
                        input: RegOp::Expire(v),
                        output: None,
                    });
                    self.expiring += 1;
                    Some(ttl)
                }
                RegOp::SetTtl(Some(ttl), by) => {
                    list.push(Op {
                        call: (now + ttl).saturating_sub(MAX_SKEW_MS).max(now),
                        ret: None,
                        input: RegOp::Expire(by),
                        output: None,
                    });
                    None
                }
                _ => None,
            };
            self.clients[c].waiting = Some((t, node, now + 400, h, key));
            {
                let Some(mut x) = self.store(node).and_then(|s| s.replica_mut(group)) else {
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
                                ttl_ms,
                            }),
                            None,
                        ),
                    )])),
                    RegOp::SetTtl(ttl_ms, _) => x.propose(Proposal::Write(vec![(
                        t,
                        Prepared::new(
                            BatchOp::Write(WriteOp::SetTtl {
                                keyspace: KS.into(),
                                pk: tuple![key],
                                ttl_ms,
                                cond: None,
                            }),
                            None,
                        ),
                    )])),
                    RegOp::Expire(_) => unreachable!("not a request"),
                    RegOp::Delete => x.propose(Proposal::Write(vec![(
                        t,
                        Prepared::new(
                            BatchOp::Write(WriteOp::Delete {
                                keyspace: KS.into(),
                                pk: tuple![key],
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

    /// Every bulk client's next move: send again what was not answered in
    /// time, or go on once all was.
    fn bulk_step(&mut self) {
        for b in 0..self.bulk.len() {
            let waiting = {
                let c = &self.bulk[b];
                let deleting = c.delete.as_ref().map(|d| &d.phase);
                c.registering.is_some()
                    || c.batch.iter().any(|w| w.sent.is_some())
                    || !matches!(deleting, None | Some(DeletePhase::Idle))
            };
            if waiting {
                if self.now < self.bulk[b].deadline {
                    continue;
                }
                // Unanswered: ask the next node. What was sent may have run.
                let count = self.count();
                let c = &mut self.bulk[b];
                c.guess = c.asked % count + 1;
                c.registering = None;
                for w in &mut c.batch {
                    w.sent = None;
                }
                c.stop_step();
                self.stat("bulk requests unanswered");
            }
            if !self.bulk_rng.chance(1, 5) {
                continue;
            }
            if !self.bulk[b].registered {
                self.bulk_register(b);
            } else if !self.bulk[b].batch.is_empty() {
                self.bulk_batch(b);
            } else if self.bulk[b].delete.is_some() {
                // Now and then a batch comes between two steps. What it
                // writes behind them stays, what it writes ahead goes.
                let between = self.bulk[b].delete.as_ref().is_some_and(|d| !d.again);
                if self.clients_on && between && self.bulk_rng.chance(1, 4) {
                    self.new_batch(b);
                    self.stat("batches between delete steps");
                    self.bulk_batch(b);
                } else {
                    self.bulk_delete(b);
                }
            } else if self.clients_on {
                if self.bulk_rng.chance(1, 5) {
                    self.new_delete(b);
                    self.bulk_delete(b);
                } else {
                    self.new_batch(b);
                    self.bulk_batch(b);
                }
            }
        }
    }

    fn token(&mut self) -> Token {
        self.next_token += 1;
        self.next_token - 1
    }

    /// Hand a request of bulk client `b` to the replica it takes for the
    /// leader. A node that is down does not answer.
    fn bulk_send(&mut self, b: usize, send: impl FnOnce(&mut Replica)) {
        let c = &mut self.bulk[b];
        c.deadline = self.now + BULK_WAIT_MS;
        c.asked = c.guess;
        let (node, group) = (c.guess, c.group);
        if let Some(mut x) = self.store(node).and_then(|s| s.replica_mut(group)) {
            send(&mut x);
        }
        self.process(node);
    }

    fn bulk_register(&mut self, b: usize) {
        let t = self.token();
        self.bulk[b].registering = Some(t);
        let ks = bulk_ks(self.bulk[b].group);
        let (guess, group) = (self.bulk[b].guess, self.bulk[b].group);
        let x = self.store(guess).and_then(|s| s.replica_mut(group));
        let shard = x.and_then(|x| Some(x.db().catalog().get(&ks).ok()?.id));
        self.bulk[b].shard = shard.unwrap_or(0);
        let Origin { shard, session, .. } = self.bulk[b].origin(0);
        self.bulk_send(b, |x| {
            x.propose(Proposal::RegisterSession(t, shard, session))
        });
    }

    /// A batch of new writes to different keys: a batch's writes run in no
    /// particular order.
    fn new_batch(&mut self, b: usize) {
        let mut keys = bulk_keys();
        let rng = &mut self.bulk_rng;
        let n = rng.range(1, keys.len() as u64 + 1);
        let c = &mut self.bulk[b];
        for _ in 0..n {
            let pk = keys.swap_remove(rng.below(keys.len()));
            let keyspace = bulk_ks(c.group);
            let key = pk.clone();
            // Each would have another result if it ran a second time.
            let op = match rng.below(8) {
                0..=4 => WriteOp::Add {
                    keyspace,
                    pk,
                    delta: 1,
                    min: None,
                    max: None,
                    cond: None,
                    ttl_ms: None,
                },
                5 | 6 => WriteOp::Put {
                    keyspace,
                    pk,
                    value: encode_number(1_000 * c.next_seq as i64).to_vec(),
                    keys: None,
                    cond: Some(Condition::NotExists),
                    ttl_ms: None,
                },
                _ => WriteOp::Delete {
                    keyspace,
                    pk,
                    cond: None,
                },
            };
            c.batch.push(BulkWrite {
                pk: key,
                op,
                seq: c.next_seq,
                sent: None,
                result: None,
                lost: None,
            });
            c.next_seq += 1;
        }
    }

    /// Send the batch's writes that have no result yet, each with the
    /// origin it always had. Now and then an earlier copy of the request
    /// arrives along with it, so that both are in one log entry.
    fn bulk_batch(&mut self, b: usize) {
        let twice = self.bulk_rng.chance(1, 8);
        let apart = self.bulk_rng.chance(1, 2);
        let mut items = Vec::new();
        for i in 0..self.bulk[b].batch.len() {
            let t = self.token();
            let c = &mut self.bulk[b];
            let origin = c.origin(c.batch[i].seq);
            let w = &mut c.batch[i];
            if w.result.is_some() {
                continue;
            }
            w.sent = Some(t);
            items.push((t, Prepared::new(BatchOp::Write(w.op.clone()), Some(origin))));
        }
        if twice {
            // Nobody waits for the copy's answers.
            let copy: Vec<_> = items.iter().map(|(_, p)| (0, p.clone())).collect();
            items.splice(0..0, copy);
            self.stat("batches sent twice at once");
        }
        // The server's tasks may reach the replica in several groups.
        let rest = items.split_off(if apart { items.len() / 2 } else { 0 });
        self.bulk_send(b, |x| {
            for part in [items, rest] {
                if !part.is_empty() {
                    x.propose(Proposal::Write(part));
                }
            }
        });
    }

    fn new_delete(&mut self, b: usize) {
        let keys = bulk_keys();
        let rng = &mut self.bulk_rng;
        let (g, h) = (rng.range(0, 3), rng.range(0, 3));
        let (start, end) = match rng.below(4) {
            0 => (Bound::Unbounded, Bound::Unbounded),
            1 | 2 => (Bound::Included(tuple![g]), Bound::Included(tuple![g])),
            _ => {
                let from = keys[rng.below(keys.len())].clone();
                (Bound::Included(from), Bound::Excluded(tuple![h + 1]))
            }
        };
        self.bulk[b].delete = Some(BulkDelete {
            start,
            end,
            again: false,
            phase: DeletePhase::Idle,
        });
    }

    /// Send one step of the range delete: as the server does, it first
    /// gets leave for a strong read.
    fn bulk_delete(&mut self, b: usize) {
        let t = self.token();
        // Invariant: only called with a delete under way.
        self.bulk[b].delete.as_mut().unwrap().phase = DeletePhase::Reading(t);
        self.bulk_send(b, |x| x.read(t));
    }

    /// Node `id` may read for a step: it picks the records and proposes to
    /// delete each, as the server does. False if `t` is no bulk client's.
    fn bulk_read(&mut self, id: u64, group: u32, t: Token, res: &Result<(), Error>) -> bool {
        let Some(b) = self.bulk.iter().position(|c| {
            let phase = c.delete.as_ref().map(|d| &d.phase);
            matches!(phase, Some(DeletePhase::Reading(w)) if *w == t)
        }) else {
            return false;
        };
        let ctx = format!("seed {}: bulk client of group {group}", self.seed);
        if let Err(e) = res {
            self.bulk_refused(b, e);
            return true;
        }
        let d = self.bulk[b].delete.as_ref().unwrap();
        let req = ScanRequest {
            keyspace: bulk_ks(group),
            index: None,
            start: d.start.clone(),
            end: d.end.clone(),
            reverse: false,
            limit: DELETE_STEP,
            cursor: None,
            filters: vec![],
        };
        let db = self.store(id).unwrap().replica(group).unwrap().db().clone();
        let page = db.scan(&req).unwrap_or_else(|e| panic!("{ctx}: {e}"));
        let next = page.cursor.map(|c| Db::scan_cursor_pk(&c).unwrap());
        let mut sent = Vec::new();
        let mut items = Vec::new();
        for i in page.items {
            let t = self.token();
            let op = WriteOp::Delete {
                keyspace: bulk_ks(group),
                pk: i.record.pk,
                cond: None,
            };
            sent.push(t);
            items.push((t, Prepared::new(BatchOp::Write(op), None)));
        }
        let none = sent.is_empty();
        let d = self.bulk[b].delete.as_mut().unwrap();
        d.phase = DeletePhase::Deleting(sent, 0, next);
        if none {
            self.bulk_deleted(b);
        } else {
            let mut x = self.store(id).and_then(|s| s.replica_mut(group)).unwrap();
            x.propose(Proposal::Write(items));
        }
        true
    }

    /// A step is done: what its bounds held is gone from the model.
    fn bulk_deleted(&mut self, b: usize) {
        let c = &mut self.bulk[b];
        let d = c.delete.as_mut().unwrap();
        let phase = std::mem::replace(&mut d.phase, DeletePhase::Idle);
        let DeletePhase::Deleting(_, deleted, next) = phase else {
            unreachable!("only a step that deletes is done");
        };
        let ctx = format!("seed {}: range delete in group {}", self.seed, c.group);
        // Up to where the next step starts, that key included.
        let upto = |k: &Tuple| next.as_ref().is_none_or(|n| k <= n);
        let gone: Vec<Tuple> = (c.model.keys())
            .filter(|k| within(k, &d.start, &d.end) && upto(k))
            .cloned()
            .collect();
        // An attempt whose answer was lost may have deleted some already.
        let had = gone.len() as u64;
        assert!(
            deleted == had || (d.again && deleted < had),
            "{ctx}: a step deleted {deleted} records of {had}, sent before: {}",
            d.again
        );
        for k in &gone {
            c.model.remove(k);
        }
        let again = std::mem::take(&mut d.again);
        match next {
            Some(n) => d.start = Bound::Included(n),
            None => {
                c.delete = None;
                self.stat("range deletes");
            }
        }
        *self.stats.entry("records deleted by group").or_default() += had;
        self.stat("delete steps");
        if again {
            self.stat("delete steps sent again");
        }
    }

    /// Bulk client `b` was refused, or cannot tell what became of what it
    /// sent: it sends that again shortly.
    fn bulk_refused(&mut self, b: usize, e: &Error) {
        let count = self.count();
        assert!(
            matches!(
                e,
                Error::NotLeader { .. } | Error::Unavailable(_) | Error::Overloaded { .. }
            ),
            "seed {}: bulk client {b}: {e}",
            self.seed
        );
        let c = &mut self.bulk[b];
        if matches!(e, Error::NotLeader { .. }) {
            c.guess = c.asked % count + 1;
        }
        c.stop_step();
    }

    /// Take the answer to a bulk client's proposal. False if `t` is none.
    fn bulk_answered(&mut self, group: u32, t: Token, res: &Result<Reply, Error>) -> bool {
        let ours = |c: &Bulk| {
            let phase = c.delete.as_ref().map(|d| &d.phase);
            c.registering == Some(t)
                || c.batch.iter().any(|w| w.sent == Some(t))
                || matches!(phase, Some(DeletePhase::Deleting(sent, ..)) if sent.contains(&t))
        };
        let Some(b) = self.bulk.iter().position(ours) else {
            return false;
        };
        let retry = matches!(
            res,
            Err(Error::NotLeader { .. } | Error::Unavailable(_) | Error::Overloaded { .. })
        );
        let c = &mut self.bulk[b];
        assert_eq!(c.group, group);
        if c.registering.is_some() {
            c.registering = None;
            match res {
                Ok(_) => c.registered = true,
                Err(e) => self.bulk_refused(b, e),
            }
            return true;
        }
        if let Some(w) = c.batch.iter_mut().find(|w| w.sent == Some(t)) {
            w.sent = None;
            match res {
                Err(e) if retry => self.bulk_refused(b, e),
                Ok(Reply::Write(o)) => w.result = Some(Ok(o.clone())),
                Ok(o) => panic!("seed {}: a write answered {o:?}", self.seed),
                Err(e) => w.result = Some(Err(e.clone())),
            }
            if self.bulk[b].batch.iter().all(|w| w.result.is_some()) {
                self.bulk_batch_done(b);
            }
            return true;
        }
        match res {
            Ok(Reply::Write(WriteOutcome::Deleted { existed })) => {
                let d = c.delete.as_mut().unwrap();
                if let DeletePhase::Deleting(sent, deleted, _) = &mut d.phase {
                    sent.retain(|s| *s != t);
                    *deleted += u64::from(*existed);
                    if sent.is_empty() {
                        self.bulk_deleted(b);
                    }
                }
            }
            Err(e) => self.bulk_refused(b, e),
            Ok(o) => panic!("seed {}: a delete answered {o:?}", self.seed),
        }
        true
    }

    /// Every write of the batch has its result. A quarter of the time the
    /// answer is lost on its way, so that the client sends all of it again.
    fn bulk_batch_done(&mut self, b: usize) {
        let lost = self.bulk_rng.chance(1, 4);
        let c = &mut self.bulk[b];
        let ctx = format!("seed {}: batch in group {}", self.seed, c.group);
        let mut repeated = 0;
        for w in &c.batch {
            if let Some(first) = &w.lost {
                assert_eq!(
                    w.result.as_ref(),
                    Some(first),
                    "{ctx}: {:?}, sent again, was answered otherwise",
                    w.op
                );
                repeated += 1;
            }
        }
        if lost {
            for w in &mut c.batch {
                w.lost = w.result.take();
            }
            *self.stats.entry("answers repeated").or_default() += repeated;
            self.stat("batches whose answer was lost");
            return;
        }
        let mut refused = 0;
        for w in std::mem::take(&mut c.batch) {
            let had = c.model.get(&w.pk).copied();
            let pk = &w.pk;
            let right = match (&w.op, w.result.as_ref().unwrap()) {
                (WriteOp::Add { .. }, Ok(WriteOutcome::Added { value, .. })) => {
                    c.model.insert(pk.clone(), *value);
                    *value == had.unwrap_or(0) + 1
                }
                (WriteOp::Put { value, .. }, Ok(WriteOutcome::Written { .. })) => {
                    c.model.insert(pk.clone(), decode_number(value).unwrap());
                    had.is_none()
                }
                (WriteOp::Put { .. }, Err(Error::ConditionFailed { .. })) => {
                    refused += 1;
                    had.is_some()
                }
                (WriteOp::Delete { .. }, Ok(WriteOutcome::Deleted { existed })) => {
                    c.model.remove(pk);
                    *existed == had.is_some()
                }
                _ => false,
            };
            assert!(
                right,
                "{ctx}: {:?} of a record holding {had:?} gave {:?}",
                w.op, w.result
            );
        }
        *self.stats.entry("answers repeated").or_default() += repeated;
        *self.stats.entry("batched writes refused").or_default() += refused;
        self.stat("batches");
    }

    /// Every replica holds what the bulk clients know to be there.
    fn check_bulk(&mut self, ctx: &str) {
        for b in 0..self.bulk.len() {
            let c = &self.bulk[b];
            assert!(c.idle(), "{ctx}: group {}'s bulk client is stuck", c.group);
            let (group, model) = (c.group, c.model.clone());
            for id in self.holders(group) {
                let x = self.store(id).unwrap().replica(group).unwrap();
                let all = ScanRequest::prefix(bulk_ks(group), None, tuple![], 1_000);
                let held = x.db().scan(&all).unwrap().items.into_iter();
                let held: BTreeMap<Tuple, i64> = held
                    .map(|i| (i.record.pk, decode_number(&i.record.value).unwrap()))
                    .collect();
                assert_eq!(held, model, "{ctx}: group {group} on node {id}");
            }
        }
    }

    fn faults_step(&mut self) {
        if !self.faults {
            return;
        }
        if self.isolated.is_none_or(|(_, until)| self.now >= until) && self.rng.chance(1, 1500) {
            let n = self.rng.range(1, self.count() + 1);
            self.isolated = Some((n, self.now + self.rng.range(100, 800)));
        }
        if !self.regions.is_empty()
            && self.lost.is_none_or(|(_, until)| self.now >= until)
            && self.rng.chance(1, 1500)
        {
            let region = self.regions[self.rng.below(self.regions.len())];
            self.lost = Some((region, self.now + self.rng.range(100, 1500)));
            self.stat("regions lost");
        }
        if self.rng.chance(1, 1200) {
            let i = self.rng.below(self.nodes.len());
            let up = self.nodes.iter().filter(|n| n.store.is_some()).count();
            if up == self.nodes.len() {
                self.crashes += 1;
                let lost = match (self.moving.take(), self.clients_on) {
                    (Some(mut m), true) => {
                        let lost = m.loses_disk(id_of(i), &self.held());
                        self.moving = Some(m);
                        lost
                    }
                    (m, _) => {
                        self.moving = m;
                        None
                    }
                };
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
                // Some are away for longer than it takes to be lost.
                if self.moving.as_mut().is_some_and(|m| m.crashed(id_of(i))) {
                    n.restart_at += 2500;
                }
                if let Some(id) = lost {
                    let shared = n.log_vfs.same(&n.vfs);
                    n.vfs = SimVfs::new();
                    n.log_vfs = if shared { n.vfs.clone() } else { SimVfs::new() };
                    n.id = id;
                }
            }
        }
    }

    fn restart_due(&mut self) {
        let founded = founded(self.count());
        for i in 0..self.nodes.len() {
            let n = &mut self.nodes[i];
            if n.store.is_none() && (self.now >= n.restart_at || !self.faults) {
                n.boots += 1;
                n.writer = Arc::new(QueueWriter::default());
                let mut cfg = config(i as u64 + 1, self.seed ^ (n.boots << 48), &self.clock);
                let mut founded = founded.clone();
                if n.id != cfg.id {
                    // It is to join the meta group, and holds no other yet.
                    cfg.id = n.id;
                    founded[0].1 = Members::default();
                }
                n.hlc = cfg.hlc.clone();
                n.store = Some(
                    Store::open(
                        &cfg,
                        &founded,
                        Arc::new(n.vfs.clone()),
                        Arc::new(n.log_vfs.clone()),
                        n.writer.clone(),
                    )
                    .unwrap_or_else(|e| panic!("seed {}: reopen of {}: {e}", self.seed, i + 1)),
                );
                if let Some(s) = n.store.as_mut() {
                    set_retention(s, self.seed, i as u64 + 1);
                }
            }
        }
    }

    fn step(&mut self) {
        self.now += 1;
        self.clock
            .store(WALL_START_MS + self.now, Ordering::Relaxed);
        self.restart_due();
        self.faults_step();
        if self.now.is_multiple_of(TICK_MS) {
            for id in 1..=self.count() {
                let fresh = self.fresh;
                if let Some(s) = self.store(id) {
                    for (_, mut x) in s.replicas_mut() {
                        x.want_fresh(fresh);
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
        for (_, _, group, m) in due {
            let (from, to) = m.ends();
            let (from, to) = (slot_of(from), slot_of(to));
            if self.cut(from, to) {
                continue;
            }
            let m = match m {
                NetMsg::Stamped(at, m) => {
                    let node = &self.nodes[(to - 1) as usize];
                    if node.hlc.receive(at).is_err() {
                        continue; // too far ahead: dropped
                    }
                    *m
                }
                m => m,
            };
            if let NetMsg::Table(from, to, version) = m {
                self.tables[(to - 1) as usize].insert(from, version);
                continue;
            }
            if let NetMsg::Carried(c) = m {
                self.moving.as_mut().unwrap().hear(c);
                continue;
            }
            let Some(mut x) = self.store(to).and_then(|s| s.replica_mut(group)) else {
                continue;
            };
            match m {
                NetMsg::Raft(m) => x.step(m),
                NetMsg::Peer(m) => x.step_peer(m),
                NetMsg::Carried(..) | NetMsg::Table(..) | NetMsg::Stamped(..) => {
                    unreachable!("handled above")
                }
            }
        }
        for id in 1..=self.count() {
            let i = (id - 1) as usize;
            let Some(store) = self.nodes[i].store.as_ref() else {
                continue;
            };
            if self.rng.chance(1, 2) {
                self.nodes[i].writer.run_one();
            }
            if self.rng.chance(1, 3) {
                let writer = &self.nodes[i].writer;
                let logged = writer.completed().unwrap();
                store.background_work().unwrap();
                let ctx = format!("seed {}: node {id}", self.seed);
                writer.check_flushes(store.engine().frozen(), &ctx);
                if writer.completed().unwrap() > logged {
                    *self.stats.entry("flushes behind the log").or_default() += 1;
                }
            }
            self.process(id);
            if !self.regions.is_empty() && self.now % (5 * TICK_MS) == id {
                self.tell_table(id);
            }
        }
        self.check_agree();
        self.place();
        self.start_requests();
        self.bulk_step();
        self.session_read();
        self.start_transfer();
        self.feed_step();
    }

    /// The nodes, and what each holds that is up.
    fn held(&self) -> Vec<(u64, Option<&Store>)> {
        let all = self.nodes.iter().map(|n| (n.id, n.store.as_ref()));
        all.collect()
    }

    /// The newest table of placements of any node: empty unless replicas
    /// move.
    fn table(&self) -> Arc<Placement> {
        moving::table(&self.held())
    }

    fn settled(&self) -> bool {
        (self.moving.as_ref()).is_some_and(|m| m.settled(&self.held()))
    }

    /// Whether nothing is left to move either, voters of the meta group included:
    /// no region has more than two of any group's five.
    fn rests(&self) -> bool {
        let idle = self.moving.as_ref().is_some_and(|m| m.idle.is_some());
        let spread = |r: u32| {
            let all = self
                .nodes
                .iter()
                .filter_map(|n| n.store.as_ref()?.replica(r));
            let voters = all.map(|x| x.conf().0).max_by_key(Vec::len);
            let of = |v: &u64| region_of(self.regions, slot_of(*v));
            let voters: Vec<_> = voters.unwrap_or_default().iter().map(of).collect();
            let many = |x: &&str| voters.iter().filter(|v| *v == x).count();
            voters.len() == COPIES as usize && self.regions.iter().all(|x| many(x) <= 2)
        };
        idle && self.settled() && ALL_GROUPS.iter().all(|r| spread(*r))
    }

    /// Replicas that applied the same entries are at the same timestamp, at
    /// every step: at the end, a difference may have resolved itself.
    fn check_agree(&mut self) {
        for n in &self.nodes {
            let Some(s) = &n.store else { continue };
            for r in GROUPS {
                let x = s.replica(r).unwrap();
                let at = x.db().applied_index();
                if at == 0 || !x.active() {
                    continue;
                }
                let ts = x.db().commit_ts();
                let (want, by) = *self.agreed.entry((r, at)).or_insert((ts, n.id));
                assert_eq!(
                    ts, want,
                    "seed {} at {}: group {r} at {at} on nodes {} and {by}",
                    self.seed, self.now, n.id
                );
            }
        }
    }

    /// Move replicas (R-PART-7).
    fn place(&mut self) {
        let Some(mut m) = self.moving.take_if(|_| self.now.is_multiple_of(TICK_MS)) else {
            return;
        };
        let told = m.step(self.now, self.faults && self.clients_on, &self.held());
        for c in told {
            self.send(c.group, NetMsg::Carried(c));
        }
        for k in std::mem::take(&mut m.stats) {
            self.stat(k);
        }
        self.moving = Some(m);
    }

    /// A client reads a key in `session` mode from a replica picked at
    /// random, as a follower read (R-CONS-3..6): at the replica's resolved
    /// timestamp, if that is at or above the client's session timestamp;
    /// else the read would go to the leader, and is left out here. It must
    /// see the client's own writes and never go back from what its
    /// earlier reads saw.
    fn session_read(&mut self) {
        if !self.clients_on || !self.rng.chance(1, 3) {
            return;
        }
        let c = self.rng.below(self.clients.len());
        let key = self.rng.below(KEYS as usize) as u64;
        let id = self.rng.range(1, self.count() + 1);
        let (group, session) = (self.clients[c].group, self.clients[c].session);
        // Mostly `session`; else `bounded` by up to 1.5 s of the clock, or
        // `as_of` a timestamp near the replica's resolved one, either side.
        let mode = match self.rng.below(4) {
            0 | 1 => Mode::Session,
            2 => Mode::Bounded(self.rng.range(1, 1_500)),
            _ => Mode::AsOf(self.rng.range(0, 2_100)),
        };
        let wall = self.clock.load(Ordering::Relaxed);
        // Served here: the snapshot timestamp and value; `None` if the
        // read would go to the leader.
        let served = {
            let Some(x) = self.nodes[(id - 1) as usize]
                .store
                .as_ref()
                .and_then(|s| s.replica(group))
            else {
                return;
            };
            let Ok(resolved) = x.db().resolved_ts() else {
                return;
            };
            // Behind the session, an expired snapshot, or a replica that has not yet installed the
            // keyspace: the leader's.
            let ts = match mode {
                Mode::Session => (resolved >= session).then_some(resolved),
                Mode::Bounded(ms) => (resolved
                    >= zeta_core::hlc::from_millis(wall.saturating_sub(ms)))
                .then_some(resolved),
                // Up to 2 s back, or up to 100 ms ahead: not resolved yet.
                Mode::AsOf(back) => {
                    let t = (resolved + zeta_core::hlc::from_millis(100))
                        .saturating_sub(zeta_core::hlc::from_millis(back));
                    (t <= resolved).then_some(t)
                }
            };
            match ts.map(|t| (t, x.db().at(t))) {
                Some((ts, Ok(at))) => match at.get(KS, &tuple![key]) {
                    Ok(r) => Some((
                        ts,
                        r.map(|r| u64::from_be_bytes(r.value[..8].try_into().unwrap())),
                    )),
                    Err(Error::KeyspaceNotFound(_)) => None,
                    Err(e) => panic!("seed {}: {e}", self.seed),
                },
                _ => None,
            }
        };
        // The same client's session, and a 500 ms bound, against the
        // group nobody writes to: whether a follower there could serve
        // them, or only its leader (E-0154).
        if let Some(q) = self.nodes[(id - 1) as usize]
            .store
            .as_ref()
            .and_then(|s| s.replica(QUIET))
            .filter(|q| !q.is_leader())
            .and_then(|q| q.db().resolved_ts().ok())
        {
            let bound = zeta_core::hlc::from_millis(wall.saturating_sub(500));
            self.stat(if q >= session {
                "quiet_session_served"
            } else {
                "quiet_session_to_leader"
            });
            self.stat(if q >= bound {
                "quiet_bounded_served"
            } else {
                "quiet_bounded_to_leader"
            });
        }
        let Some((resolved, v)) = served else {
            self.stat("follower_reads_to_leader");
            return;
        };
        if self.snapshots.len() < 5_000 {
            self.snapshots.push((group, key, resolved, v));
        }
        if !matches!(mode, Mode::Session) {
            self.stat("follower_reads_other");
            return;
        }
        self.stat("follower_reads_session");
        let ctx = format!("seed {}: client {c} group {group} key {key}", self.seed);
        let cl = &mut self.clients[c];
        cl.session = resolved;
        // The put whose value it saw: its call and return.
        let Some(v) = v else { return };
        let put = self.history[&(group, key)]
            .iter()
            .find(|o| matches!(o.input, RegOp::Put(w) if w == v))
            .unwrap_or_else(|| panic!("{ctx}: read {v}, which nobody wrote"));
        let (call, ret) = (put.call, put.ret);
        // Read-your-writes: not a value whose write had returned before
        // the client's own last write began.
        if let Some(&mine) = cl.wrote.get(&key) {
            assert!(
                ret.is_none_or(|t| t >= mine),
                "{ctx}: read {v}, older than its own write"
            );
        }
        // Monotonic: not a value whose write had returned before the write
        // it saw last began.
        if let Some(&last) = cl.saw.get(&key) {
            assert!(
                ret.is_none_or(|t| t >= last),
                "{ctx}: read {v}, older than what it read before"
            );
        }
        let e = cl.saw.entry(key).or_insert(call);
        *e = (*e).max(call);
    }

    /// The consumer reads one page of one feed, from a node picked at
    /// random (R-VER-7).
    fn feed_step(&mut self) {
        let Some(mut c) = self.consumer.take() else {
            return;
        };
        if self.rng.chance(1, 300) {
            c.resume();
            self.stat("feed_resumes");
        }
        if c.feeds.iter().all(|f| f.done) {
            let w = c.feeds[0].watermark.unwrap();
            if c.feeds.iter().all(|f| f.watermark == Some(w)) && w > c.emitted {
                self.check_feeds(&mut c, w);
                c.emitted = w;
                if self.rng.chance(1, 2) {
                    c.save();
                }
            }
            let max = c.feeds.iter().filter_map(|f| f.watermark).max().unwrap();
            let low = c.feeds.iter().map(|f| f.resolved).min().unwrap();
            c.target = Some(max.max(low));
            for f in &mut c.feeds {
                f.done = false;
            }
        }
        let n = c.feeds.len();
        let i = (0..n)
            .map(|k| (c.next + k) % n)
            .find(|&k| !c.feeds[k].done)
            .unwrap();
        c.next = i + 1;
        let node = self.rng.range(1, self.count() + 1);
        let limit = self.rng.range(1, 8) as u32;
        let f = &c.feeds[i];
        let req = ChangesRequest {
            keyspace: f.keyspace.clone(),
            start: std::ops::Bound::Unbounded,
            end: std::ops::Bound::Unbounded,
            from: f.from.clone(),
            limit,
            upto: c.target,
        };
        let res = match self.store(node).and_then(|s| s.replica(f.group)) {
            Some(x) => x.db().changes(&req),
            None => Err(Error::Unavailable("down".into())),
        };
        let page = match res {
            Ok(p) => p,
            // Elsewhere or later: a replica behind, a node down,
            // a keyspace not yet created there.
            Err(
                Error::NotResolved { .. }
                | Error::SnapshotExpired
                | Error::Unavailable(_)
                | Error::KeyspaceNotFound(_),
            ) => {
                self.consumer = Some(c);
                return;
            }
            // Away longer than the retention: start again from the
            // beginning, as a consumer must (R-CDC-5).
            Err(Error::CursorExpired) => {
                *self.stats.entry("cursors expired").or_default() += 1;
                let checks = c.checks;
                c = Consumer::new();
                c.checks = checks;
                self.consumer = Some(c);
                return;
            }
            Err(e) => panic!("seed {}: feed {i}: {e:?}", self.seed),
        };
        let stop = (!page.changes.is_empty() && self.rng.chance(1, 5))
            .then(|| self.rng.below(page.changes.len()));
        for ch in &page.changes[..stop.map_or(page.changes.len(), |j| j + 1)] {
            match &ch.record {
                Some(r) => c.state[i].insert(ch.pk.clone(), r.clone()),
                None => c.state[i].remove(&ch.pk),
            };
        }
        let f = &mut c.feeds[i];
        match stop {
            Some(j) => f.from = ChangesFrom::Cursor(page.changes[j].cursor.clone()),
            None => {
                f.from = ChangesFrom::Cursor(page.cursor);
                if let Some(w) = page.watermark {
                    f.done = true;
                    f.watermark = Some(w);
                    f.resolved = page.resolved;
                }
            }
        }
        if self.rng.chance(1, 20) {
            c.save();
        }
        self.consumer = Some(c);
    }

    /// At a watermark `w` common to all its feeds, the consumer holds
    /// each feed's records as of `w`, read from any replica that can, and
    /// the accounts' funds add up (R-VER-7, R-CDC-3).
    fn check_feeds(&mut self, c: &mut Consumer, w: u64) {
        let seed = self.seed;
        for (i, f) in c.feeds.iter().enumerate() {
            let mut want = None;
            for id in self.holders(f.group) {
                let Some(x) = self.store(id).and_then(|s| s.replica(f.group)) else {
                    continue;
                };
                let Ok(at) = x.db().at(w) else {
                    continue;
                };
                let mut m = BTreeMap::new();
                let mut cursor = None;
                loop {
                    let page = match at.scan(&ScanRequest {
                        keyspace: f.keyspace.clone(),
                        index: None,
                        start: std::ops::Bound::Unbounded,
                        end: std::ops::Bound::Unbounded,
                        reverse: false,
                        limit: 1000,
                        cursor,
                        filters: vec![],
                    }) {
                        Ok(p) => p,
                        Err(Error::KeyspaceNotFound(_)) => break,
                        Err(e) => panic!("seed {seed}: scan at {w}: {e:?}"),
                    };
                    m.extend(
                        page.items
                            .into_iter()
                            .map(|i| (i.record.pk.clone(), i.record)),
                    );
                    match page.cursor {
                        Some(next) => cursor = Some(next),
                        None => break,
                    }
                }
                want = Some(m);
                break;
            }
            // The deletion of an expired record comes later (R-CDC-3).
            let mut held = c.state[i].clone();
            held.retain(|_, r| {
                r.expires_at_ms
                    .is_none_or(|t| t > zeta_core::hlc::millis(w))
            });
            match want {
                Some(m) => assert_eq!(
                    held, m,
                    "seed {seed}: feed {} of group {} at watermark {w}",
                    f.keyspace, f.group
                ),
                None => self.stat("feed_unchecked"),
            }
        }
        // Transfers move funds between accounts: at any watermark, once every
        // account is there, they add up.
        let accounts: Vec<i64> = c
            .feeds
            .iter()
            .zip(&c.state)
            .filter(|(f, _)| f.keyspace != KS)
            .flat_map(|(_, s)| s.iter())
            .filter(|(pk, _)| **pk < tuple![LOG_PK])
            .map(|(_, r)| decode_number(&r.value).expect("an account holds a number"))
            .collect();
        if accounts.len() == GROUPS.len() * ACCOUNTS as usize {
            let total: i64 = accounts.iter().sum();
            assert_eq!(
                total,
                FUNDS * accounts.len() as i64,
                "seed {seed}: funds at watermark {w}"
            );
        }
        c.checks += 1;
        self.stat("feed_checks");
    }

    fn stat(&mut self, k: &'static str) {
        *self.stats.entry(k).or_default() += 1;
    }

    /// The node leading `group`, if one is up and leads it.
    fn leader(&mut self, group: u32) -> Option<u64> {
        (1..=self.count()).find(|id| {
            self.store(*id)
                .and_then(|s| s.replica(group))
                .is_some_and(|x| x.is_leader())
        })
    }

    /// Start a transfer within a group now and then.
    fn start_transfer(&mut self) {
        if !self.clients_on || !self.rng.chance(1, 20) {
            return;
        }
        let group = GROUPS[self.rng.below(GROUPS.len())];
        let Some(node) = self.leader(group) else {
            return;
        };
        let from = self.rng.range(0, ACCOUNTS);
        let m = Transfer {
            group,
            from,
            to: (from + self.rng.range(1, ACCOUNTS)) % ACCOUNTS,
            amount: self.rng.range(1, 60) as i64,
            reported: None,
        };
        let k = self.moves.len();
        let ks = acct_ks(group);
        let add = |account, delta| WriteOp::Add {
            keyspace: ks.clone(),
            pk: tuple![account],
            delta,
            min: Some(0),
            max: None,
            cond: None,
            ttl_ms: None,
        };
        let put = |pk, ttl_ms| WriteOp::Put {
            keyspace: ks.clone(),
            pk: tuple![pk],
            value: Vec::new(),
            keys: None,
            cond: None,
            ttl_ms,
        };
        let mut ops = vec![
            add(m.from, -m.amount),
            add(m.to, m.amount),
            put(LOG_PK + k as u64, None),
        ];
        if self.ttl_rng.chance(1, 2) {
            let pk = LEASE_PK + self.ttl_rng.below(LEASES) as u64;
            ops.push(put(pk, Some(self.ttl_rng.range(1, 1_500))));
        }
        let txn = Txn {
            conditions: Vec::new(),
            ops,
        };
        let t = self.next_token;
        self.next_token += 1;
        self.asked.insert(t, k);
        self.moves.push(m);
        self.stat("transfers");
        let mut x = self.store(node).unwrap().replica_mut(group).unwrap();
        x.propose(Proposal::Write(vec![(
            t,
            Prepared::new(BatchOp::Txn(txn), None),
        )]));
    }

    /// The answer to transfer `k`. After an error nobody knows its outcome.
    fn transferred(&mut self, k: usize, res: Result<Reply, Error>) {
        let done = match res {
            Ok(Reply::Txn(o)) => matches!(o, TxnOutcome::Committed(_)),
            Ok(other) => panic!("seed {}: a transfer answered {other:?}", self.seed),
            Err(_) => return self.stat("unsure"),
        };
        self.moves[k].reported = Some(done);
        self.stat(if done { "committed" } else { "aborted" });
    }

    /// Create the keyspace in every group, through each group's leader.
    fn create_schema(&mut self) {
        let bulk = !self.bulk.is_empty();
        let mut done = [false; GROUPS.len()];
        for _ in 0..20_000 {
            if done.iter().all(|d| *d) {
                return;
            }
            self.step();
            for (i, r) in GROUPS.iter().enumerate() {
                if done[i] {
                    continue;
                }
                let propose = self.now.is_multiple_of(50);
                for id in self.holders(*r) {
                    let Some(mut x) = self.store(id).and_then(|s| s.replica_mut(*r)) else {
                        continue;
                    };
                    let ks = acct_ks(*r);
                    let funded = (0..ACCOUNTS).all(|a| {
                        x.db()
                            .get(&ks, &tuple![a])
                            .ok()
                            .flatten()
                            .is_some_and(|rec| decode_number(&rec.value) == Some(FUNDS))
                    });
                    let cat = x.db().catalog();
                    if cat.by_name.contains_key(KS) && funded {
                        done[i] = true;
                    } else if x.is_leader() && propose {
                        if !cat.by_name.contains_key(KS) || !cat.by_name.contains_key(&ks) {
                            // As the meta group's directory would place
                            // them (R-PART-6), in any numbers.
                            let id = zeta_core::layout::FIRST_SHARD + 3 * *r;
                            let def = |id, name: &str| KeyspaceDef::new(id, *r, name, &[], true);
                            let after = x.db().catalog_installs();
                            let mut defs = vec![def(id, KS), def(id + 1, &ks)];
                            if bulk {
                                defs.push(def(id + 2, &bulk_ks(*r)));
                            }
                            x.propose_install(&CatalogInstall {
                                after,
                                version: 1,
                                defs,
                            });
                        } else if x.db().get(&ks, &tuple![0u64]).ok().flatten().is_none() {
                            // Each account once, with its funds: a copy
                            // proposed while the first is in flight fails
                            // its condition.
                            let ops = (0..ACCOUNTS)
                                .flat_map(|a| {
                                    [WriteOp::Put {
                                        keyspace: ks.clone(),
                                        pk: tuple![a],
                                        value: encode_number(FUNDS).to_vec(),
                                        keys: None,
                                        cond: None,
                                        ttl_ms: None,
                                    }]
                                })
                                .collect();
                            let txn = Txn {
                                conditions: vec![TxnCondition {
                                    keyspace: ks.clone(),
                                    target: Target::Pk(tuple![0u64]),
                                    cond: Condition::NotExists,
                                }],
                                ops,
                            };
                            x.propose(Proposal::Write(vec![(
                                0,
                                Prepared::new(BatchOp::Txn(txn), None),
                            )]));
                        }
                    }
                }
            }
        }
        panic!("seed {}: schema not created", self.seed);
    }
}

/// How long a message takes from one node to another in milliseconds, a tenth
/// of what it would take between regions that far apart: everything here is ten
/// times faster.
fn distance(regions: &[&'static str], from: u64, to: u64) -> u64 {
    match (region_of(regions, from), region_of(regions, to)) {
        (a, b) if a == b => 1,
        ("c", _) | (_, "c") => 7,
        _ => 3,
    }
}

fn run(
    nodes: u64,
    moving: bool,
    bulk: bool,
    seed: u64,
) -> (u64, u64, usize, u64, BTreeMap<&'static str, u64>) {
    run_in(Sim::of(nodes, seed, moving), bulk)
}

fn run_in(mut sim: Sim, bulk: bool) -> (u64, u64, usize, u64, BTreeMap<&'static str, u64>) {
    let (nodes, moving, seed) = (sim.count(), sim.moving.is_some(), sim.seed);
    if bulk {
        sim.bulk = GROUPS.iter().map(|r| Bulk::new(*r)).collect();
    }
    sim.create_schema();
    sim.clients_on = true;
    sim.consumer = Some(Consumer::new());
    for _ in 0..3_000 {
        sim.step();
    }
    // Stop faults and clients; let everything settle.
    sim.faults = false;
    sim.isolated = None;
    sim.lost = None;
    sim.clients_on = false;
    for _ in 0..3_000 {
        sim.step();
    }
    for i in 0.. {
        if !moving || sim.settled() {
            break;
        }
        if i == 19_999
            && let Some(m) = &sim.moving
        {
            eprintln!("{}", m.standing(&sim.held(), &ALL_GROUPS));
        }
        assert!(
            i < 20_000,
            "{nodes} nodes, seed {seed}: replicas never settle: {:?}",
            sim.table()
        );
        sim.step();
    }
    for _ in 0..500 {
        sim.step();
    }
    let ctx = format!("{nodes} nodes, seed {seed}");
    if bulk && moving {
        // Bulk writes make the groups' states many chunks long, so a replica
        // that moves late takes seconds to catch up, and until then its
        // leader keeps the log behind the snapshot (E-0077). Wait until
        // nothing has moved for longer than a leader keeps an idle snapshot.
        let mut steady = 0;
        for i in 0.. {
            if steady == 2_000 {
                break;
            }
            assert!(i < 20_000, "{ctx}: replicas keep moving");
            sim.step();
            steady = if sim.settled() { steady + 1 } else { 0 };
        }
    }
    check_transfers(&mut sim, &ctx);
    // The feed consumer catches up with every write, checked against the
    // database at each watermark on the way (R-VER-7).
    let goal = GROUPS
        .iter()
        .flat_map(|r| sim.holders(*r).into_iter().map(move |id| (*r, id)))
        .collect::<Vec<_>>()
        .into_iter()
        .map(|(r, id)| sim.store(id).unwrap().replica(r).unwrap().db().commit_ts())
        .max()
        .unwrap();
    for _ in 0..20_000 {
        if sim.consumer.as_ref().unwrap().emitted >= goal {
            break;
        }
        sim.step();
    }
    let c = sim.consumer.as_ref().unwrap();
    assert!(
        c.emitted >= goal,
        "{ctx}: the feed consumer reached only {} of {goal}, after {} checks",
        c.emitted,
        c.checks
    );
    // Idle for seconds, every group's resolved timestamp still keeps up
    // with the clock on every replica: its leader proposes entries that
    // only move it (R-TXN-10).
    let wall = WALL_START_MS + sim.now;
    // Within 2 s; within half a second while followers want fresh reads
    // (E-0154).
    let recent = zeta_core::hlc::from_millis(wall - if sim.fresh { 500 } else { 2_000 });
    // Replicas at the same index hold the same delete markers, whatever
    // retention their own leaders proposed with (R-CDC-5).
    for r in GROUPS {
        let mut seen: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
        for id in sim.holders(r) {
            let x = sim.store(id).unwrap().replica(r).unwrap();
            let markers: Vec<u64> = [KS.to_string(), acct_ks(r)]
                .iter()
                .map(|k| x.db().delete_markers(k).unwrap_or(0))
                .collect();
            let at = x.db().applied_index();
            if let Some(m) = seen.get(&at) {
                assert_eq!(
                    m, &markers,
                    "{ctx}: group {r}: node {id}'s delete markers differ"
                );
            }
            seen.insert(at, markers);
        }
    }
    for r in ALL_GROUPS {
        for id in sim.holders(r) {
            let x = sim.store(id).unwrap().replica(r).unwrap();
            let resolved = x.db().resolved_ts().unwrap();
            // The change feed matches the records, snapshots included
            // (R-CDC-1).
            // The same for the index of expiries, and long after the last
            // put, every record that was to expire has (R-API-9).
            let expiries = x.db().check_expiries();
            if let Err(e) = x.db().check_changes().and(expiries) {
                panic!("{ctx}: group {r} on node {id}: {e}");
            }
            assert_eq!(
                x.db().next_expiry_ms(),
                u64::MAX,
                "{ctx}: group {r} on node {id} still holds a record that expires"
            );
            assert!(
                resolved >= recent,
                "{ctx}: group {r} on node {id} resolved only up to {} ms, at {} ms",
                zeta_core::hlc::millis(resolved),
                wall
            );
        }
    }
    // Settled, every group is led by its preferred node: the first it was
    // founded on (R-PART-3), or one in the first region of its home that has
    // any (R-PART-9).
    for r in ALL_GROUPS {
        let table = sim.table();
        let mut want = match table.groups.get(&r) {
            Some(p) => slot_of(p.replicas[0].id),
            None => 1 + u64::from(r) % sim.count(),
        };
        if !sim.regions.is_empty() && r == 0 {
            let first = |s: &u64| table.rank(0, region_of(sim.regions, *s));
            let leader = sim.leader(0).unwrap();
            let at = sim.store(leader).unwrap();
            let mut voters: Vec<u64> = at.replica(0).unwrap().conf().0;
            voters.iter_mut().for_each(|v| *v = slot_of(*v));
            voters.sort_unstable();
            want = voters.into_iter().min_by_key(first).unwrap();
        } else if !sim.regions.is_empty() {
            let m = sim.moving.as_ref().unwrap();
            let stays = |h: &&String| {
                let mut all = m.drained.iter().zip(sim.regions);
                all.any(|(drained, r)| !drained && r == *h)
            };
            // With nobody left in any region of its list, it is led elsewhere.
            if let Some(home) = table.home_of(r).iter().find(stays) {
                assert_eq!(home, region_of(sim.regions, want), "{ctx}");
            }
        }
        assert!(sim.holders(r).contains(&want));
        let led = sim.store(want).unwrap().replica(r).unwrap().is_leader();
        assert!(led, "{ctx}: group {r} is not led by node {want}");
    }
    // The shared log stays bounded, the quiet group included: the groups
    // keep at most their limits' worth of entries (twice, for snapshot
    // fetches and lagging followers), in a few segments.
    let segments_of = |sim: &Sim, id: u64| {
        use zeta_core::vfs::Vfs;
        let files = sim.nodes[(id - 1) as usize].log_vfs.list().unwrap();
        files.iter().filter(|n| n.starts_with("raft-")).count()
    };
    for id in 1..=sim.count() {
        use zeta_core::vfs::Vfs;
        let segments = segments_of(&sim, id);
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
    for r in GROUPS {
        // Idle groups keep committing entries that only move their commit
        // timestamp (E-0130), so wait for a moment when every replica has
        // applied the same entries before comparing them.
        for _ in 0..1_000 {
            let applied: Vec<_> = (sim.holders(r).into_iter())
                .map(|id| sim.store(id).unwrap().replica(r).unwrap().applied())
                .collect();
            if applied.windows(2).all(|w| w[0] == w[1]) {
                break;
            }
            sim.step();
        }
        let mut first: Option<(Applied, Vec<Option<u64>>)> = None;
        for id in sim.holders(r) {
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
            // Commit timestamps match on every replica too (R-TXN-10).
            let state = ((x.applied(), x.db().commit_ts()), vals);
            match &first {
                None => first = Some(state),
                Some(f) => assert_eq!(f, &state, "{ctx}: group {r} diverged on node {id}"),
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
    sim.check_bulk(&ctx);
    // Every session read's snapshot, read again on every replica, as far
    // as the history still holds it (R-CONS-4).
    let mut rechecked = 0;
    for (r, k, ts, v) in std::mem::take(&mut sim.snapshots) {
        for id in sim.holders(r) {
            let x = sim.store(id).unwrap().replica(r).unwrap();
            let Ok(at) = x.db().at(ts) else { continue };
            let got = at
                .get(KS, &tuple![k])
                .unwrap_or_else(|e| panic!("{ctx}: group {r} at {ts} on node {id}: {e}"))
                .map(|r| u64::from_be_bytes(r.value[..8].try_into().unwrap()));
            assert_eq!(got, v, "{ctx}: group {r} key {k} at {ts} on node {id}");
            rechecked += 1;
        }
    }
    sim.stats.insert("follower_snapshots_rechecked", rechecked);
    sim.stats.insert("puts that expire", sim.expiring);
    sim.stats.insert("times to live changed", sim.renewed.0);
    sim.stats.insert("times to live not found", sim.renewed.1);
    let (mut ops, mut undecided) = (0, 0);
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
            "{ctx}: group {r} key {k} is not linearizable: {v:?}"
        );
        undecided += matches!(v, Verdict::Unknown) as u64;
    }
    sim.stats.insert("histories undecided", undecided);
    (installs, sim.crashes, ops, sim.transfers, sim.stats)
}

/// An idle group deletes the records that expire along with the entry its
/// leader proposes about once a second anyway, and a backlog of more than
/// one entry may delete soon after, on every replica.
// spec: R-API-9, R-TXN-10, R-LAT-3
#[test]
fn an_idle_group_deletes_what_has_expired() {
    const TTL_MS: u64 = 300;
    const BACKLOG: u64 = 3_500;
    for_each_seed(6, |seed| {
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.fresh = false;
        sim.create_schema();
        for _ in 0..2_000 {
            sim.step();
        }
        for (round, records) in [1, BACKLOG].into_iter().enumerate() {
            // At different points between the leader's own proposals.
            for _ in 0..round * 430 {
                sim.step();
            }
            let ctx = format!("seed {seed}, {records} records");
            let group = GROUPS[1];
            let leader = sim.leader(group).expect("a settled group has a leader");
            let put = |pk: u64| WriteOp::Put {
                keyspace: KS.into(),
                pk: tuple![1_000 + pk],
                value: 7u64.to_be_bytes().to_vec(),
                keys: None,
                cond: None,
                ttl_ms: Some(TTL_MS),
            };
            let ops: Vec<_> = (0..records)
                .map(|pk| {
                    let op = Prepared::new(BatchOp::Write(put(pk)), None);
                    ((1 << 40) + pk, op)
                })
                .collect();
            let store = sim.store(leader).unwrap();
            let mut x = store.replica_mut(group).unwrap();
            x.propose(Proposal::Write(ops));
            drop(x);
            let stored = |sim: &mut Sim, id| {
                let x = sim.store(id).unwrap().replica(group).unwrap();
                x.db().check_expiries().unwrap() as u64
            };
            let start = sim.now;
            while stored(&mut sim, leader) < records {
                sim.step();
                assert!(sim.now < start + 200, "{ctx}: the puts commit");
            }
            while stored(&mut sim, leader) > 0 {
                sim.step();
                assert!(sim.now < start + 5_000, "{ctx}: they are deleted");
            }
            let took = sim.now - start;
            // The leader's clock may jump to a node's that is ahead, before
            // the puts or after them (R-TXN-7). Then its next entry, and a
            // tick and a commit for each further thousand.
            let bounds = TTL_MS - MAX_SKEW_MS..TTL_MS + MAX_SKEW_MS + 1_000 + 20 * TICK_MS;
            assert!(bounds.contains(&took), "{ctx}: deleted after {took} ms");
            for _ in 0..100 {
                sim.step();
            }
            for id in sim.holders(group) {
                assert_eq!(stored(&mut sim, id), 0, "{ctx}: on node {id}");
            }
        }
    });
}

/// An idle group's leader goes on proposing until the delete markers past
/// the retention are purged, and then stops, on every replica alike.
// spec: R-CDC-5, R-LAT-3
#[test]
fn an_idle_group_purges_a_burst_of_deletions() {
    const BURST: u64 = 7_000;
    for_each_seed(6, |seed| {
        let ctx = format!("seed {seed}");
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.fresh = false;
        sim.create_schema();
        for _ in 0..2_000 {
            sim.step();
        }
        let group = GROUPS[1];
        let leader = sim.leader(group).expect("a settled group has a leader");
        for id in sim.holders(group) {
            let store = sim.store(id).unwrap();
            store.replica_mut(group).unwrap().set_cdc_retention(1_000);
        }
        let markers = |sim: &mut Sim, id| {
            let x = sim.store(id).unwrap().replica(group).unwrap();
            x.db().delete_markers(KS).unwrap()
        };
        for delete in [false, true] {
            let ops: Vec<_> = (0..BURST)
                .map(|i| {
                    let (keyspace, pk) = (KS.to_string(), tuple![1_000 + i]);
                    let op = if delete {
                        WriteOp::Delete {
                            keyspace,
                            pk,
                            cond: None,
                        }
                    } else {
                        WriteOp::Put {
                            keyspace,
                            pk,
                            value: vec![],
                            keys: None,
                            cond: None,
                            ttl_ms: None,
                        }
                    };
                    let token = (1 << 40) + u64::from(delete) * BURST + i;
                    (token, Prepared::new(BatchOp::Write(op), None))
                })
                .collect();
            let store = sim.store(leader).unwrap();
            store
                .replica_mut(group)
                .unwrap()
                .propose(Proposal::Write(ops));
            for _ in 0..100 {
                sim.step();
            }
        }
        let start = sim.now;
        assert!(markers(&mut sim, leader) >= BURST, "{ctx}");
        while markers(&mut sim, leader) > 0 {
            sim.step();
            assert!(sim.now < start + 3_500, "{ctx}: purged soon after");
        }
        for _ in 0..200 {
            sim.step();
        }
        let mut applied = Vec::new();
        for id in sim.holders(group) {
            assert_eq!(markers(&mut sim, id), 0, "{ctx}: on node {id}");
            let x = sim.store(id).unwrap().replica(group).unwrap();
            assert!(!x.db().purge_behind(), "{ctx}: on node {id}");
            x.db().check_changes().unwrap();
            applied.push(x.db().applied_index());
        }
        // Back to about one entry a second.
        for _ in 0..3_000 {
            sim.step();
        }
        let x = sim.store(leader).unwrap().replica(group).unwrap();
        let more = x.db().applied_index() - applied.iter().max().unwrap();
        assert!(more <= 5, "{ctx}: {more} entries while idle");
    });
}

/// A replica's applied index and commit timestamp.
type Applied = (u64, u64);

/// Every group's accounts hold their funds plus exactly the transfers
/// recorded as committed, on every replica (R-TXN-1).
fn check_transfers(sim: &mut Sim, ctx: &str) {
    let mut want: BTreeMap<(u32, u64), i64> = BTreeMap::new();
    for r in GROUPS {
        for a in 0..ACCOUNTS {
            want.insert((r, a), FUNDS);
        }
    }
    let mut recorded = 0;
    for (k, m) in sim.moves.iter().enumerate() {
        let id = sim.holders(m.group)[0];
        let store = sim.nodes[(id - 1) as usize].store.as_ref();
        let x = store.unwrap().replica(m.group).unwrap();
        let log = x
            .db()
            .get(&acct_ks(m.group), &tuple![LOG_PK + k as u64])
            .unwrap_or_else(|e| panic!("{ctx}: transfer {k}'s record: {e:?}"));
        let done = log.is_some();
        if let Some(said) = m.reported {
            assert_eq!(said, done, "{ctx}: transfer {k} reported {said}");
        }
        if done {
            *want.get_mut(&(m.group, m.from)).unwrap() -= m.amount;
            *want.get_mut(&(m.group, m.to)).unwrap() += m.amount;
            recorded += 1;
        }
    }
    for r in GROUPS {
        for id in sim.holders(r) {
            let x = sim.store(id).unwrap().replica(r).unwrap();
            for a in 0..ACCOUNTS {
                let got = x.db().get(&acct_ks(r), &tuple![a]).unwrap().unwrap();
                let bal = decode_number(&got.value).expect("an account holds a number");
                assert!(
                    bal >= 0,
                    "{ctx}: node {id} account {r}/{a} overdrawn: {bal}"
                );
                assert_eq!(bal, want[&(r, a)], "{ctx}: node {id} account {r}/{a}");
            }
        }
    }
    *sim.stats.entry("recorded").or_default() += recorded;
}

// spec: R-STOR-5, R-VER-2, R-VER-3, R-HA-1, R-TXN-1, R-API-9
#[test]
fn groups_sharing_nodes_stay_consistent_under_faults() {
    stay_consistent_under_faults(3, false, 16);
}

/// The same with more nodes than each group has replicas.
// spec: R-HA-1, R-REPL-4c, R-VER-2, R-VER-3, R-TXN-1
#[test]
fn groups_on_some_of_the_nodes_stay_consistent_under_faults() {
    stay_consistent_under_faults(5, false, 16);
}

/// The same while replicas move between the nodes, and disks are lost.
// spec: R-PART-7, R-REPL-4, R-REPL-4c, R-VER-2, R-VER-3, R-TXN-1
#[test]
fn groups_that_move_stay_consistent_under_faults() {
    stay_consistent_under_faults(6, true, 16);
}

/// The same in three regions, with a home for each group. Whole regions are
/// cut off, and disks are lost.
// spec: R-PART-9, R-PART-3, R-HA-2, R-VER-2, R-VER-3, R-TXN-1
#[test]
fn groups_with_homes_stay_consistent_under_faults() {
    let total = std::sync::Mutex::new(BTreeMap::<&'static str, u64>::new());
    for_each_seed(16, |seed| {
        // Some with more nodes than a group has replicas.
        let regions: &[_] = if seed % 4 == 3 { &MORE } else { &REGIONS };
        let (_, crashes, _, transfers, stats) = run_in(Sim::over(regions, seed), false);
        let more = [("crashes", crashes), ("hand-overs", transfers)];
        let mut total = total.lock().unwrap();
        for (k, v) in stats.into_iter().chain(more) {
            *total.entry(k).or_default() += v;
        }
    });
    let total = total.into_inner().unwrap();
    eprintln!("over regions: {total:?}");
    if std::env::var("ZETA_SEED").is_err() {
        for k in [
            "crashes",
            "hand-overs",
            "regions lost",
            "homes changed",
            "disks lost",
            "votes moved",
        ] {
            assert!(total.get(k).is_some_and(|n| *n > 0), "{k}: none");
        }
    }
}

/// A cluster over regions that has settled, and is written to in every group at
/// every millisecond from then on.
struct Busy {
    sim: Sim,
    /// Writes that were not refused at once.
    written: u64,
}

impl Busy {
    fn new(regions: &'static [&'static str], seed: u64) -> Busy {
        let mut sim = Sim::over(regions, seed);
        sim.faults = false;
        sim.create_schema();
        for i in 0.. {
            let at_home =
                |sim: &mut Sim, r| sim.leader(r).is_some_and(|l| region_of(regions, l) == "a");
            let factor = sim.table().factor == COPIES;
            if factor && sim.rests() && ALL_GROUPS.iter().all(|r| at_home(&mut sim, *r)) {
                return Busy { sim, written: 0 };
            }
            assert!(i < 20_000, "seed {seed}: never settles");
            sim.step();
        }
        unreachable!("returned or failed")
    }

    fn step(&mut self) {
        for r in GROUPS {
            let Some(leader) = self.sim.leader(r) else {
                continue;
            };
            let put = WriteOp::Put {
                keyspace: KS.into(),
                pk: tuple![1_000u64],
                value: 7u64.to_be_bytes().to_vec(),
                keys: None,
                cond: None,
                ttl_ms: None,
            };
            let store = self.sim.store(leader).unwrap();
            let mut x = store.replica_mut(r).unwrap();
            self.written += u64::from(!x.transferring());
            x.propose(Proposal::Write(vec![(
                0,
                Prepared::new(BatchOp::Write(put), None),
            )]));
        }
        self.sim.step();
    }

    /// The region that leads each group, `-` where nobody does.
    fn led_in(&mut self) -> Vec<&'static str> {
        let regions = self.sim.regions;
        let of = |r: &u32| self.sim.leader(*r).map_or("-", |l| region_of(regions, l));
        ALL_GROUPS.iter().map(of).collect()
    }
}

/// While they are written to all the time, the groups go to the second region
/// of their home when the first is cut off, and return once it is back, though
/// no node there ever has the newest entries.
// spec: R-PART-9
#[test]
fn leaders_return_home_under_constant_writes() {
    for_each_seed(16, |seed| {
        let mut busy = Busy::new(&REGIONS, seed);
        busy.sim.lost = Some(("a", u64::MAX));
        let mut gone = 0;
        // Leaders in the lost region stand down after an election timeout, and
        // whoever is elected leads for three before it hands over.
        while busy.led_in() != ["b"; 4] {
            busy.step();
            gone += 1;
            assert!(gone < 3_000, "seed {seed}: led in {:?}", busy.led_in());
        }
        busy.sim.lost = None;
        let mut back = 0;
        while busy.led_in() != ["a"; 4] {
            busy.step();
            back += 1;
            assert!(back < 3_000, "seed {seed}: led in {:?}", busy.led_in());
        }
        eprintln!("seed {seed}: led nearby after {gone} ms, at home after {back} ms");
        // One of the two nodes there may still hand over to the other.
        for _ in 0..1_000 {
            busy.step();
        }
        let transfers = busy.sim.transfers;
        for _ in 0..2_000 {
            busy.step();
        }
        assert_eq!(busy.led_in(), ["a"; 4], "seed {seed}");
        assert_eq!(busy.sim.transfers, transfers, "seed {seed}: they stay");
    });
}

/// Whichever region is lost, every group goes on without it, the meta group too,
/// though at first all that a group has may be in one.
// spec: R-PART-9, R-HA-1, R-PART-6
#[test]
fn losing_a_region_stops_no_group() {
    for_each_seed(8, |seed| {
        let mut busy = Busy::new(&MORE, seed);
        assert!(busy.sim.stats["votes moved"] > 0, "seed {seed}");
        for region in ["c", "a", "b"] {
            busy.sim.lost = Some((region, u64::MAX));
            // Old leaders there may hold on for an election timeout, and their
            // last entries may still be on the way.
            for _ in 0..500 {
                busy.step();
            }
            let commits = |busy: &mut Busy| -> Vec<Option<u64>> {
                let all = ALL_GROUPS.iter().map(|r| {
                    let leader = busy.sim.leader(*r)?;
                    let away = region_of(&MORE, leader) != region;
                    let x = busy.sim.store(leader)?.replica(*r)?.committed();
                    away.then_some(x)
                });
                all.collect()
            };
            let before = commits(&mut busy);
            let mut waited = 0;
            while !commits(&mut busy)
                .iter()
                .zip(&before)
                .all(|(now, was)| now > was)
            {
                // Nothing else is written to the meta group.
                if let Some(l) = busy.sim.leader(0) {
                    let store = busy.sim.store(l).unwrap();
                    let change = PlacementChange::default();
                    store.replica_mut(0).unwrap().propose_placement(&change);
                }
                busy.step();
                waited += 1;
                assert!(waited < 2_000, "seed {seed}: without {region}: {before:?}");
            }
            busy.sim.lost = None;
            for i in 0.. {
                if busy.sim.rests() && busy.led_in() == ["a"; 4] {
                    break;
                }
                busy.step();
                assert!(i < 20_000, "seed {seed}: never settles after {region}");
            }
        }
    });
}

/// A hand-over that fails is not tried again at once, and the leader that
/// stays gets its lease back in between, in a new term.
// spec: R-PART-9, R-HA-2
#[test]
fn a_failed_hand_over_costs_little() {
    for_each_seed(8, |seed| {
        const TOOK: u64 = 4_000;
        let mut busy = Busy::new(&REGIONS, seed);
        busy.sim.no_transfers = true;
        let home = Some((0, vec!["b".to_string(), "a".to_string()]));
        let leader = busy.sim.leader(0).unwrap();
        let store = busy.sim.store(leader).unwrap();
        let change = PlacementChange {
            home,
            ..PlacementChange::default()
        };
        store.replica_mut(0).unwrap().propose_placement(&change);
        let (before, written) = (busy.sim.transfers, busy.written);
        let mut leases = 0;
        for _ in 0..TOOK {
            busy.step();
            for r in ALL_GROUPS {
                let leader = busy.sim.leader(r);
                leases += u64::from(leader.is_some_and(|l| {
                    let store = busy.sim.store(l).unwrap();
                    store.replica(r).unwrap().has_lease()
                }));
            }
        }
        // One may just be beginning its new term.
        let stay = busy.led_in().iter().all(|r| ["a", "-"].contains(r));
        assert!(stay, "seed {seed}: led in {:?}", busy.led_in());
        let tried = busy.sim.transfers - before;
        let (all, groups) = (TOOK * ALL_GROUPS.len() as u64, ALL_GROUPS.len() as u64);
        // Each takes one election timeout, and then three more pass.
        let election = 10 * TICK_MS;
        let most = groups * (TOOK / (4 * election) + 1);
        assert!(
            (groups..=most).contains(&tried),
            "seed {seed}: {tried} tried"
        );
        let written = busy.written - written;
        let (leases, written) = (leases * 100 / all, written * 100 / (TOOK * 3));
        assert!(leases >= 60, "seed {seed}: a lease {leases} % of the time");
        assert!(written >= 60, "seed {seed}: writes {written} % of the time");
        busy.sim.no_transfers = false;
        for _ in 0..2_000 {
            busy.step();
        }
        assert_eq!(busy.led_in(), ["b"; 4], "seed {seed}");
    });
}

/// Batches and range deletes under the same faults, on nodes that keep
/// their replicas and on nodes whose replicas move. A batch goes again
/// whenever its outcome is unknown, and each of its writes must have run
/// exactly once; a range delete must miss nothing that was there before
/// it, whichever node leads when a step runs.
// spec: R-API-8, R-API-6, R-API-5, R-HA-1, R-PART-7, R-VER-2
#[test]
fn bulk_operations_stay_exact_under_faults() {
    let total = std::sync::Mutex::new(BTreeMap::<&'static str, u64>::new());
    for_each_seed(16, |seed| {
        let moving = seed % 2 == 1;
        let (_, crashes, _, _, stats) = run(if moving { 6 } else { 3 }, moving, true, seed);
        let mut total = total.lock().unwrap();
        for (k, v) in stats.into_iter().chain([("crashes", crashes)]) {
            *total.entry(k).or_default() += v;
        }
    });
    let total = total.into_inner().unwrap();
    eprintln!("bulk operations: {total:?}");
    if std::env::var("ZETA_SEED").is_err() {
        for k in [
            "crashes",
            "batches",
            "batched writes refused",
            "batches sent twice at once",
            "batches whose answer was lost",
            "answers repeated",
            "bulk requests unanswered",
            "range deletes",
            "delete steps sent again",
            "records deleted by group",
            "batches between delete steps",
        ] {
            assert!(total.get(k).is_some_and(|n| *n > 0), "{k}: none");
        }
    }
}

fn stay_consistent_under_faults(nodes: u64, moving: bool, runs: u64) {
    let (mut installs, mut crashes, mut ops, mut transfers) = (0, 0, 0, 0);
    let mut stats: BTreeMap<&'static str, u64> = BTreeMap::new();
    for seed in seeds(runs) {
        let (i, c, o, t, st) = run(nodes, moving, false, seed);
        for (k, v) in st {
            *stats.entry(k).or_default() += v;
        }
        installs += i;
        crashes += c;
        ops += o;
        transfers += t;
    }
    eprintln!(
        "operations checked: {ops}, crashes: {crashes}, snapshot installs: {installs}, \
         leader transfers: {transfers}"
    );
    eprintln!("transfers: {stats:?}");
    for k in ["times to live changed", "times to live not found"] {
        assert!(stats[k] > 0, "{k}: none");
    }
    if std::env::var("ZETA_SEED").is_err() {
        assert!(installs > 0, "no group caught up from a snapshot");
        assert!(
            stats["flushes behind the log"] > 0,
            "no flush waited for the log"
        );
        for k in ["committed", "aborted", "unsure"] {
            assert!(stats.get(k).is_some_and(|n| *n > 0), "no transfer was {k}");
        }
        for k in [
            "disks lost",
            "replicas taken up",
            "replicas deleted",
            "swaps proposed",
            "factor changed",
        ] {
            assert!(!moving || stats.get(k).is_some_and(|n| *n > 0), "{k}: none");
        }
    }
}
