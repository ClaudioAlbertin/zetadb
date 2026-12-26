//! Deterministic simulation of several ranges, each its own Raft group,
//! sharing each node's engine and log ([`zeta_replica::store::Store`],
//! R-STOR-5, step M2 of proposals/multi-raft.md).
//!
//! Three nodes hold every range each, or five nodes hold three of each
//! range's replicas (R-HA-1). In a third kind of run, on six nodes, the
//! replicas move (R-PART-7): range 0 has the table of placements, nodes are
//! drained and come back, some lose their disks and return empty, and the
//! replication factor changes. Every range has a keyspace of the
//! same name, so the same name has a different id in each. Clients read
//! and overwrite a few keys per range while the network delays, drops,
//! duplicates and partitions messages, and nodes crash with torn and lost
//! writes, then restart. Logs are compacted often, so lagging replicas
//! catch up from snapshots of their range alone.
//!
//! Coordinators also move amounts between accounts in different ranges,
//! each transfer one cross-range transaction (R-TXN-6) that also records
//! itself in its anchor's range. A coordinator dies with its node, and
//! whoever waits too long on a transaction's lock recovers it.
//!
//! In a fourth kind of run, each range also has a client that sends batches
//! and range deletes (R-API-8), and sends each again until it is answered.
//!
//! What the checker proves, for every run:
//! - **Linearizability per key** (R-VER-3): what clients saw of each key,
//!   plus a final read, has a valid order under a register model. Writes
//!   whose outcome a client never learned may or may not have happened.
//!   Some records expire (R-API-9), each at one point in that order and
//!   not before its time.
//! - **Convergence and isolation**: after faults stop, every replica of a
//!   range holds the same values and applied index, whatever the other
//!   ranges on its node did.
//! - **Atomic transfers**: once every lock is resolved, each account's
//!   balance is its funds plus exactly the transfers recorded as committed,
//!   none negative; every transfer reported committed is recorded, and
//!   none reported aborted is.
//! - **One order across ranges** (R-CONS-1), in one test: one order explains
//!   what clients saw of a few cells in every range, in reads, writes,
//!   cross-range transactions and snapshots, but for the anomaly of
//!   R-CONS-7 (`ranges_sim/cells.rs`).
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
use zeta_replica::membership::{Members, SLOT_BITS, founding_members, plan_member_change, slot_of};
use zeta_replica::placement::{self, Step, first_placement, plan_placement};
use zeta_replica::raft::prelude::Message;
use zeta_replica::store::Store;
use zeta_replica::*;

#[path = "ranges_sim/cells.rs"]
mod cells;

/// Nodes that hold a replica of each range, except range 0: all vote there.
const FACTOR: usize = 3;
/// Range 0 holds keyspaces here like the others, unlike a cluster's meta
/// range (R-PART-6): to this crate it is a range like any.
const RANGES: [u32; 3] = [0, 1, 5];
/// A range with no clients: its few entries (each new leader's) must not
/// keep the shared log's segments on disk (T-028).
const QUIET: u32 = 9;
const ALL_RANGES: [u32; 4] = [0, 1, 5, QUIET];
const KEYS: u64 = 3;
const CLIENTS_PER_RANGE: usize = 2;
const TICK_MS: u64 = 10;
/// Where the simulated wall clock starts.
const WALL_START_MS: u64 = 1_000_000;
const KS: &str = "k";
/// Accounts per range, in keyspace `a<range>` of their range.
const ACCOUNTS: u64 = 2;
const FUNDS: i64 = 100;
/// Transfers in flight at once.
const TRANSFERS: usize = 5;
/// A transfer's record, in its anchor's keyspace: this plus its id.
const LOG_PK: u64 = 1 << 32;
/// Where the records that transfers write to expire begin, and how many
/// there are: few, so that transfers lock ones that are due (R-API-9).
const LEASE_PK: u64 = 1 << 33;
const LEASES: usize = 8;
/// How long a cross-range step waits for its reply.
const STEP_MS: u64 = 300;

/// Records that one step of a range delete deletes at most, as
/// `MAX_BATCH_OPS` in the server: few, so that deletes take many steps.
const DELETE_STEP: u32 = 3;
/// How long a bulk client waits for an answer before it sends again.
const BULK_WAIT_MS: u64 = 400;

fn bulk_ks(range: u32) -> String {
    format!("b{range}")
}

/// The keys a bulk client writes: some extend others, which a range
/// delete's steps must not skip (E-0158).
fn bulk_keys() -> Vec<Tuple> {
    (0..3u64)
        .flat_map(|g| std::iter::once(tuple![g]).chain((0..5u64).map(move |i| tuple![g, i])))
        .collect()
}

fn acct_ks(range: u32) -> String {
    format!("a{range}")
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

/// A cross-range step in flight, and whose reply it is.
#[derive(Clone, Copy, Debug, PartialEq)]
enum StepFor {
    Prepare(usize),
    AttemptRecover(usize),
    Recovery(usize),
    Resolve,
    /// How a transaction on cells ended, once its coordinator died.
    Settle(usize),
}

struct CrossStep {
    of: StepFor,
    range: u32,
    op: CrossOp,
    /// Not before this time; once sent, until when to wait for the reply.
    at: u64,
    sent: bool,
}

/// One transfer: its moves (range, account, delta), its coordinator's
/// node, and what the coordinator reported.
struct Transfer {
    moves: Vec<(u32, u64, i64)>,
    id: u128,
    node: u64,
    attempt: Option<zeta_core::coord::Attempt>,
    reported: Option<bool>,
    /// A transaction on cells, which moves nothing: its client, and its
    /// access in their history.
    cells: Option<(usize, u64)>,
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
/// never advanced its idle range's commit timestamp.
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
        members: Members::default(), // Each range's own.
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

/// Each range and the members it is founded with, in a cluster of `nodes`.
fn founded(nodes: u64) -> Vec<(u32, Members)> {
    let slots = (1..=nodes).collect();
    ALL_RANGES
        .iter()
        .map(|&r| (r, founding_members(r, &slots, FACTOR)))
        .collect()
}

/// The node's copy of the table of placements, in its replica of range 0.
fn table_of(store: &Store) -> Arc<Placement> {
    store.replica(0).unwrap().db().placement()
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
    /// leave a range's state ahead of its log (E-0295).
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
    /// To this node from another: its range has carried out this version of
    /// its placement.
    Carried(u64, u64, u64),
    /// Any of these with its sender's clock (R-TXN-7).
    Stamped(u64, Box<NetMsg>),
}

impl NetMsg {
    fn ends(&self) -> (u64, u64) {
        match self {
            NetMsg::Raft(m) => (m.from, m.to),
            NetMsg::Peer(m) => (m.from, m.to),
            NetMsg::Carried(from, to, _) => (*from, *to),
            NetMsg::Stamped(_, m) => m.ends(),
        }
    }
}

struct Node {
    /// Its clock, a new one after each restart.
    hlc: Arc<zeta_core::hlc::Hlc>,
    /// Its own id: its slot, and an incarnation once it lost its disk.
    id: u64,
    /// To be emptied of its replicas.
    drained: bool,
    /// What it heard ranges have carried out, and when it, leading the meta
    /// range, last heard from each node. Both are lost in a crash.
    carried: BTreeMap<u32, u64>,
    heard: BTreeMap<u64, u64>,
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
    range: u32,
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

/// One change feed a consumer reads: a keyspace in a range.
struct Feed {
    range: u32,
    keyspace: String,
    from: ChangesFrom,
    /// Where its current round ended, once it has.
    watermark: Option<u64>,
    done: bool,
    /// The resolved timestamp its last page reported.
    resolved: u64,
}

/// A consumer of change feeds across ranges (R-VER-7): it ends every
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
        let feeds: Vec<Feed> = RANGES
            .iter()
            .flat_map(|r| [(*r, KS.to_string()), (*r, acct_ks(*r))])
            .map(|(range, keyspace)| Feed {
                range,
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

/// A client of one range that sends batches and range deletes, as the
/// client libraries and the server run them between them. Nobody else writes
/// to its keyspace, so it knows what every answer must be.
struct Bulk {
    range: u32,
    guess: u64,
    /// The node it asked last.
    asked: u64,
    /// Its session's registration, until it is answered (R-API-6).
    registering: Option<Token>,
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
    fn new(range: u32) -> Bulk {
        Bulk {
            range,
            guess: 1,
            asked: 1,
            registering: None,
            registered: false,
            next_seq: 0,
            deadline: 0,
            batch: Vec::new(),
            delete: None,
            model: BTreeMap::new(),
        }
    }

    /// Its session, one per range.
    fn origin(&self, seq: u64) -> Origin {
        let session = 0xb01c_0000 + u128::from(self.range);
        Origin { session, seq }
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
    /// Every replica is told that followers want fresh reads (E-0154):
    /// odd seeds.
    fresh: bool,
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
    /// Replicas move, by draws of its own, so that other seeds replay
    /// unchanged.
    moving: Option<SimRng>,
    crashes: u64,
    /// Leadership transfers started to spread leaders (R-PART-3).
    transfers: u64,
    /// Puts given a time to live.
    expiring: u64,
    /// Changed times to live: those that found a record, and that did not.
    renewed: (u64, u64),
    steps: BTreeMap<Token, CrossStep>,
    moves: Vec<Transfer>,
    recoveries: Vec<Option<zeta_core::coord::Recovery>>,
    /// Per lock holder: how often a transaction waited or gave way to it.
    lock_waits: BTreeMap<u128, u32>,
    /// Per range and applied index: how many locks a replica held there,
    /// and which.
    locks: BTreeMap<(u32, u64), (u64, u64)>,
    stats: BTreeMap<&'static str, u64>,
    consumer: Option<Consumer>,
    /// Follower reads served by some replica: range, key, snapshot
    /// timestamp and value. Every replica must agree on each (R-CONS-4).
    snapshots: Vec<(u32, u64, u64, Option<u64>)>,
    /// The load that checks the guarantee across ranges (R-CONS-1), where
    /// a test asks for it.
    cells: Option<cells::Cells>,
}

impl Sim {
    fn new(seed: u64) -> Sim {
        Sim::of(FACTOR as u64, seed, false)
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
                    drained: false,
                    carried: BTreeMap::new(),
                    heard: BTreeMap::new(),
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
            fresh: seed % 2 == 1,
            clients,
            next_token: 1,
            next_value: 1,
            history: BTreeMap::new(),
            places: Vec::new(),
            dropped: Vec::new(),
            faults: true,
            clients_on: false,
            moving: moving.then(|| SimRng::new(seed ^ 0x6d6f_7665)),
            crashes: 0,
            transfers: 0,
            steps: BTreeMap::new(),
            moves: Vec::new(),
            recoveries: Vec::new(),
            lock_waits: BTreeMap::new(),
            locks: BTreeMap::new(),
            consumer: None,
            snapshots: Vec::new(),
            cells: None,
            stats: BTreeMap::new(),
        }
    }

    /// How many nodes there are.
    fn count(&self) -> u64 {
        self.nodes.len() as u64
    }

    /// The nodes holding a replica of `range`.
    fn holders(&self, range: u32) -> Vec<u64> {
        if let Some(placed) = self.table().ranges.get(&range) {
            return placed.replicas.iter().map(|r| slot_of(r.id)).collect();
        }
        let all = founded(self.count());
        let of = all.into_iter().find(|(r, _)| *r == range);
        of.expect("a range of the cluster").1.voters
    }

    fn cut(&self, a: u64, b: u64) -> bool {
        matches!(self.isolated, Some((n, until)) if self.now < until && (a == n || b == n))
    }

    fn send(&mut self, range: u32, m: NetMsg) {
        let (from, to) = m.ends();
        let (from, to) = (slot_of(from), slot_of(to));
        if self.cut(from, to) || (self.faults && self.rng.chance(1, 30)) {
            return;
        }
        // As the server's messages do. Only here, so that other seeds
        // replay unchanged.
        let m = match self.cells {
            Some(_) => NetMsg::Stamped(self.nodes[from as usize - 1].hlc.now(), Box::new(m)),
            None => m,
        };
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
        let nodes: Vec<u64> = (1..=self.nodes.len() as u64).collect();
        let writer = self.nodes[(id - 1) as usize].writer.clone();
        let Some(store) = self.store(id) else { return };
        let mut outs = Vec::new();
        for (r, mut x) in store.replicas_mut() {
            x.handle_ready()
                .unwrap_or_else(|e| panic!("seed {seed}: node {id} range {r}: {e}"));
            outs.push((r, x.take_output()));
        }
        let ctx = format!("seed {seed}: node {id}");
        let logged = writer.completed().unwrap();
        // A range that had to make room may have flushed.
        let frozen = store.engine().frozen();
        writer.check_flushes(frozen, &ctx);
        store
            .maintain()
            .unwrap_or_else(|e| panic!("seed {seed}: node {id}: {e}"));
        // It stops every range, so it must not wait for the disk (R-LAT-1).
        assert_eq!(
            writer.completed().unwrap(),
            logged,
            "{ctx}: maintaining waited for the log"
        );
        if store.engine().frozen() > frozen {
            let last = writer.submitted.load(Ordering::Acquire);
            writer.frozen.lock().unwrap().push_back(last);
        }
        let table = table_of(store);
        let transfers = store.balance(&nodes, &table) as u64;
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
                self.send(r, NetMsg::Raft(m));
            }
            for m in out.peer_messages {
                self.send(r, NetMsg::Peer(m));
            }
            for (t, _, res) in out.replies {
                if self.bulk_answered(r, t, &res) {
                    continue;
                }
                if self.steps.get(&t).is_some_and(|s| s.sent) {
                    let step = self.steps.remove(&t).unwrap();
                    let res = match res {
                        Ok(Reply::Cross(o)) => Ok(o),
                        Ok(other) => panic!("seed {seed}: a cross step answered {other:?}"),
                        Err(e) => Err(e),
                    };
                    self.cross_reply(step, res);
                    continue;
                }
                if self.cells_wrote(t, &res) {
                    continue;
                }
                self.answered(t, res.map(|_| None));
            }
            for (t, res) in out.reads {
                if self.cells_read(id, t, &res) {
                    continue;
                }
                if self.bulk_read(id, r, t, &res) {
                    continue;
                }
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
            let (range, node) = (cl.range, cl.guess);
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
            let list = self.history.entry((range, key)).or_default();
            self.places.push((range, key, list.len()));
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
        let (node, range) = (c.guess, c.range);
        if let Some(mut x) = self.store(node).and_then(|s| s.replica_mut(range)) {
            send(&mut x);
        }
        self.process(node);
    }

    fn bulk_register(&mut self, b: usize) {
        let t = self.token();
        self.bulk[b].registering = Some(t);
        let session = self.bulk[b].origin(0).session;
        self.bulk_send(b, |x| x.propose(Proposal::RegisterSession(t, session)));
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
            let keyspace = bulk_ks(c.range);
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
    fn bulk_read(&mut self, id: u64, range: u32, t: Token, res: &Result<(), Error>) -> bool {
        let Some(b) = self.bulk.iter().position(|c| {
            let phase = c.delete.as_ref().map(|d| &d.phase);
            matches!(phase, Some(DeletePhase::Reading(w)) if *w == t)
        }) else {
            return false;
        };
        let ctx = format!("seed {}: bulk client of range {range}", self.seed);
        if let Err(e) = res {
            self.bulk_refused(b, e);
            return true;
        }
        let d = self.bulk[b].delete.as_ref().unwrap();
        let req = ScanRequest {
            keyspace: bulk_ks(range),
            index: None,
            start: d.start.clone(),
            end: d.end.clone(),
            reverse: false,
            limit: DELETE_STEP,
            cursor: None,
        };
        let db = self.store(id).unwrap().replica(range).unwrap().db().clone();
        let page = db.scan(&req).unwrap_or_else(|e| panic!("{ctx}: {e}"));
        let next = page.cursor.map(|c| Db::scan_cursor_pk(&c).unwrap());
        let mut sent = Vec::new();
        let mut items = Vec::new();
        for i in page.items {
            let t = self.token();
            let op = WriteOp::Delete {
                keyspace: bulk_ks(range),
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
            let mut x = self.store(id).and_then(|s| s.replica_mut(range)).unwrap();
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
        let ctx = format!("seed {}: range delete in range {}", self.seed, c.range);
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
        *self.stats.entry("records deleted by range").or_default() += had;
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
    fn bulk_answered(&mut self, range: u32, t: Token, res: &Result<Reply, Error>) -> bool {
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
        assert_eq!(c.range, range);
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
        let ctx = format!("seed {}: batch in range {}", self.seed, c.range);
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
            assert!(c.idle(), "{ctx}: range {}'s bulk client is stuck", c.range);
            let (range, model) = (c.range, c.model.clone());
            for id in self.holders(range) {
                let x = self.store(id).unwrap().replica(range).unwrap();
                let all = ScanRequest::prefix(bulk_ks(range), None, tuple![], 1_000);
                let held = x.db().scan(&all).unwrap().items.into_iter();
                let held: BTreeMap<Tuple, i64> = held
                    .map(|i| (i.record.pk, decode_number(&i.record.value).unwrap()))
                    .collect();
                assert_eq!(held, model, "{ctx}: range {range} on node {id}");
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
        if self.rng.chance(1, 1200) {
            let i = self.rng.below(self.nodes.len());
            let up = self.nodes.iter().filter(|n| n.store.is_some()).count();
            if up == self.nodes.len() {
                self.crashes += 1;
                let id = i as u64 + 1;
                for m in &mut self.moves {
                    if m.node == id && m.attempt.is_some() {
                        // The coordinator dies with its node.
                        m.attempt = None;
                        *self.stats.entry("coordinators lost").or_default() += 1;
                    }
                }
                let lose_disk = self.can_lose_a_disk(i);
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
                if self.moving.as_mut().is_some_and(|r| r.chance(1, 8)) {
                    n.restart_at += 2500;
                }
                n.carried.clear();
                n.heard.clear();
                if lose_disk {
                    self.lose_disk(i);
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
                    // It is to join the meta range, and holds no other yet.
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
        for (_, _, range, m) in due {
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
            if let NetMsg::Carried(_, _, version) = m {
                let node = &mut self.nodes[(to - 1) as usize];
                let known = node.carried.entry(range).or_default();
                *known = version.max(*known);
                continue;
            }
            let Some(mut x) = self.store(to).and_then(|s| s.replica_mut(range)) else {
                continue;
            };
            match m {
                NetMsg::Raft(m) => x.step(m),
                NetMsg::Peer(m) => x.step_peer(m),
                NetMsg::Carried(..) | NetMsg::Stamped(..) => unreachable!("handled above"),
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
        }
        self.check_agree();
        self.place();
        self.start_requests();
        self.bulk_step();
        self.session_read();
        self.start_transfer();
        self.cells_step();
        self.send_steps();
        self.feed_step();
    }

    /// The newest table of placements of any node: empty unless replicas
    /// move.
    fn table(&self) -> Arc<Placement> {
        let of = self.nodes.iter().filter_map(|n| n.store.as_ref());
        of.map(table_of)
            .max_by_key(|t| t.version)
            .unwrap_or_default()
    }

    /// Whether everything is where it is to be: every range has its replicas,
    /// nobody has others, and the meta range has every node.
    fn settled(&self) -> bool {
        let table = self.table();
        let ids: Vec<u64> = self.nodes.iter().map(|n| n.id).collect();
        let placed = |n: &Node, s: &Store| {
            table.ranges.iter().all(|(r, p)| {
                let x = s.replica(*r).unwrap();
                let mine = p.replicas.iter().find(|r| r.node == n.id);
                let mut want: Vec<u64> = p.replicas.iter().map(|r| r.id).collect();
                want.sort_unstable();
                x.id() == mine.map_or(0, |r| r.id)
                    && (mine.is_none() && x.wiped() || x.conf() == (want, vec![]))
                    && p.leaving.is_empty()
                    && p.replicas.iter().all(|r| ids.contains(&r.node))
            })
        };
        table.version > 0
            && self.nodes.iter().all(|n| {
                n.store.as_ref().is_some_and(|s| {
                    let (voters, learners) = s.replica(0).unwrap().conf();
                    let mut all: Vec<u64> = voters.into_iter().chain(learners).collect();
                    all.sort_unstable_by_key(|&id| slot_of(id));
                    all == ids && placed(n, s)
                })
            })
    }

    /// Replicas that applied the same entries hold the same locks, at every
    /// step: at the end, a difference may have resolved itself.
    fn check_agree(&mut self) {
        for n in &self.nodes {
            let Some(s) = &n.store else { continue };
            for r in RANGES {
                let x = s.replica(r).unwrap();
                let at = x.db().applied_index();
                if at == 0 || !x.active() {
                    continue;
                }
                let locks = x.db().lock_count();
                let (want, by) = *self.locks.entry((r, at)).or_insert((locks, n.id));
                assert_eq!(
                    locks, want,
                    "seed {} at {}: locks of range {r} at {at} on nodes {} and {by}",
                    self.seed, self.now, n.id
                );
            }
        }
    }

    /// Who holds what, for a run that never settles.
    fn places_now(&self) -> String {
        let mut out = String::new();
        for n in &self.nodes {
            out += &format!("node {} drained {}\n", n.id, n.drained);
            let Some(s) = &n.store else { continue };
            let version = table_of(s).version;
            for r in ALL_RANGES {
                let x = s.replica(r).unwrap();
                out += &format!(
                    "  range {r}: id {} last id {} wiped {} leads {} {:?} follows {} term {} last {:?} applied {} table {}\n",
                    x.id(),
                    x.last_id(),
                    x.wiped(),
                    x.is_leader(),
                    x.conf(),
                    x.conf_placed(),
                    x.term(),
                    x.last_entry(),
                    x.db().applied_index(),
                    version,
                );
            }
        }
        out
    }

    /// Node `i`, about to crash, may lose its disk only where no range loses its
    /// majority by it: as far as any node knows, each range has three voters or
    /// more, and all but this node's have what they acknowledged. Replicas may
    /// be on the move.
    fn can_lose_a_disk(&mut self, i: usize) -> bool {
        if !self.clients_on || self.moving.as_mut().is_none_or(|r| !r.chance(1, 2)) {
            return false;
        }
        let table = self.table();
        let slot = i as u64 + 1;
        if table.version == 0 || self.nodes.iter().any(|n| n.store.is_none()) {
            return false;
        }
        let holds = |range: u32, id: u64| {
            let n = &self.nodes[slot_of(id) as usize - 1];
            let x = n.store.as_ref().map(|s| s.replica(range).unwrap());
            x.is_some_and(|x| x.id() == id)
        };
        let whole = |range: u32| {
            self.nodes.iter().all(|n| {
                let (id, voters) = {
                    let x = n.store.as_ref().unwrap().replica(range).unwrap();
                    (x.id(), x.conf().0)
                };
                let there = |&id: &u64| slot_of(id) == slot || holds(range, id);
                id == 0 || voters.len() >= 3 && voters.iter().all(there)
            })
        };
        // The factor may be about to be lower.
        table.ranges.values().all(|p| p.replicas.len() >= 3) && ALL_RANGES.into_iter().all(whole)
    }

    fn lose_disk(&mut self, i: usize) {
        if self.table().ranges.values().any(|p| p.done != p.version) {
            self.stat("disks lost during a move");
        }
        let rng = self.moving.as_mut().unwrap();
        let n = &mut self.nodes[i];
        let shared = n.log_vfs.same(&n.vfs);
        n.vfs = SimVfs::new();
        n.log_vfs = if shared { n.vfs.clone() } else { SimVfs::new() };
        n.id = (i as u64 + 1) | rng.range(1, 1 << 40) << SLOT_BITS;
        self.stat("disks lost");
    }

    /// Move replicas (R-PART-7): each node follows its copy of the table, and
    /// the meta range's leader changes it, as the server does.
    fn place(&mut self) {
        if self.moving.is_none() || !self.now.is_multiple_of(TICK_MS) {
            return;
        }
        if self.faults && self.clients_on && self.moving.as_mut().unwrap().chance(1, 40) {
            let i = self.moving.as_mut().unwrap().below(self.nodes.len());
            let stay = self.nodes.iter().filter(|n| !n.drained).count();
            // Down to fewer than the factor.
            if self.nodes[i].drained || stay >= FACTOR {
                self.nodes[i].drained ^= true;
            }
        }
        let now = self.now;
        let slots = self.count();
        let zones = (self.seed / 2).is_multiple_of(2).then_some(["a", "b", "c"]);
        let ids: BTreeMap<u64, u64> = (self.nodes.iter()).map(|n| (slot_of(n.id), n.id)).collect();
        let drained: Vec<bool> = self.nodes.iter().map(|n| n.drained).collect();
        let mut told = Vec::new();
        let mut stats: Vec<&'static str> = Vec::new();
        for n in &mut self.nodes {
            let Some(store) = n.store.as_mut() else {
                continue;
            };
            let table = table_of(store);
            for (range, mut x) in store.replicas_mut() {
                let step =
                    placement::follow(&mut x, range, &table, n.id, |_| true, |x, id| x.matched(id));
                match step.unwrap() {
                    Some(Step::Assigned(_)) => stats.push("replicas taken up"),
                    Some(Step::Retired(_)) => stats.push("replicas deleted"),
                    Some(Step::Proposed(MemberChange::Swap(..))) => stats.push("swaps proposed"),
                    Some(Step::Proposed(_)) => stats.push("changes proposed"),
                    Some(Step::HandingOver(_)) => stats.push("handed over"),
                    None => {}
                }
                let Some(p) = table.ranges.get(&range).filter(|_| x.is_leader()) else {
                    continue;
                };
                let (voters, learners) = x.conf();
                let follows = x.conf_placed();
                let v = placement::carried(p, follows, &voters, &learners, x.conf_settled());
                if v > 0 && now.is_multiple_of(5 * TICK_MS) {
                    let to = 1..=slots;
                    told.extend(to.map(|s| (range, NetMsg::Carried(n.id, s, v))));
                }
            }
            let mut meta = store.replica_mut(0).unwrap();
            if !meta.is_leader() {
                n.heard.clear();
                continue;
            }
            if table.version == 0 {
                // Only a founder leads before there is a table.
                assert_eq!(n.id, slot_of(n.id), "a node joined before the table");
                let ranges = ALL_RANGES.iter().copied().filter(|r| *r != 0);
                let all = (1..=slots).collect();
                meta.propose_placement(&first_placement(ranges, &all, FACTOR));
                continue;
            }
            let (voters, learners) = meta.conf();
            let me = meta.id();
            let mut nodes = BTreeMap::new();
            for &id in voters.iter().chain(&learners) {
                let live = id == me || meta.matched(id).is_some();
                let slot = slot_of(id);
                let heard = n.heard.entry(slot).or_insert(now);
                if live {
                    *heard = now;
                }
                let info = placement::Node {
                    id,
                    zone: zones
                        .map(|z| z[slot as usize % 3].to_string())
                        .unwrap_or_default(),
                    removed: drained[(slot - 1) as usize],
                    live,
                    lost: now - *heard > 700,
                };
                if nodes.insert(slot, info).is_some() {
                    nodes.remove(&slot);
                }
            }
            let carried = |r: u32| n.carried.get(&r).copied().unwrap_or(0);
            // An operator changes the replication factor.
            let rng = self.moving.as_mut().unwrap();
            if self.faults && self.clients_on && rng.chance(1, 200) {
                stats.push("factor changed");
                meta.propose_placement(&PlacementChange {
                    after: 0,
                    factor: Some(2 + rng.below(3) as u32),
                    ranges: Vec::new(),
                });
            } else if let Some(c) = plan_placement(&table, &nodes, carried) {
                meta.propose_placement(&c);
            }
            // Nodes that lost their disks join the meta range again.
            let joined: BTreeMap<u64, u64> = (ids.iter())
                .filter(|(slot, id)| slot != id)
                .map(|(s, i)| (*s, *i))
                .collect();
            let change = plan_member_change(
                table.factor as usize,
                &voters,
                &learners,
                &joined,
                &Default::default(),
                me,
                |_| true,
                |id| meta.matched(id),
                meta.last_index(),
            );
            if let Some(c) = change {
                meta.propose_conf_change(c, 0);
            }
        }
        for (r, m) in told {
            self.send(r, m);
        }
        for k in stats {
            self.stat(k);
        }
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
        let (range, session) = (self.clients[c].range, self.clients[c].session);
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
                .and_then(|s| s.replica(range))
            else {
                return;
            };
            let Ok(resolved) = x.db().resolved_ts() else {
                return;
            };
            // Behind the session, a pending cross-range part, an expired
            // snapshot, or a replica that has not yet installed the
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
        // range nobody writes to: whether a follower there could serve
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
            self.snapshots.push((range, key, resolved, v));
        }
        if !matches!(mode, Mode::Session) {
            self.stat("follower_reads_other");
            return;
        }
        self.stat("follower_reads_session");
        let ctx = format!("seed {}: client {c} range {range} key {key}", self.seed);
        let cl = &mut self.clients[c];
        cl.session = resolved;
        // The put whose value it saw: its call and return.
        let Some(v) = v else { return };
        let put = self.history[&(range, key)]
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
        let res = match self.store(node).and_then(|s| s.replica(f.range)) {
            Some(x) => x.db().changes(&req),
            None => Err(Error::Unavailable("down".into())),
        };
        let page = match res {
            Ok(p) => p,
            // Elsewhere or later: a replica behind, a lock, a node down,
            // a keyspace not yet created there.
            Err(
                Error::NotResolved { .. }
                | Error::Locked { .. }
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
            for id in self.holders(f.range) {
                let Some(x) = self.store(id).and_then(|s| s.replica(f.range)) else {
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
                    "seed {seed}: feed {} of range {} at watermark {w}",
                    f.keyspace, f.range
                ),
                None => self.stat("feed_unchecked"),
            }
        }
        // Transfers move funds between ranges: at a watermark common to
        // all, once every account is there, they add up.
        let accounts: Vec<i64> = c
            .feeds
            .iter()
            .zip(&c.state)
            .filter(|(f, _)| f.keyspace != KS)
            .flat_map(|(_, s)| s.iter())
            .filter(|(pk, _)| **pk < tuple![LOG_PK])
            .map(|(_, r)| decode_number(&r.value).expect("an account holds a number"))
            .collect();
        if accounts.len() == RANGES.len() * ACCOUNTS as usize {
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

    /// The node leading `range`, if one is up and leads it.
    fn leader(&mut self, range: u32) -> Option<u64> {
        (1..=self.count()).find(|id| {
            self.store(*id)
                .and_then(|s| s.replica(range))
                .is_some_and(|x| x.is_leader())
        })
    }

    fn queue(&mut self, of: StepFor, (range, op): (u32, CrossOp), delay: u64) {
        let t = self.next_token;
        self.next_token += 1;
        let at = self.now + delay;
        self.steps.insert(
            t,
            CrossStep {
                of,
                range,
                op,
                at,
                sent: false,
            },
        );
    }

    /// Send the steps that are due to their range's leader, and fail the
    /// ones whose reply is overdue: their outcome is unknown.
    fn send_steps(&mut self) {
        let now = self.now;
        let due: Vec<Token> = self
            .steps
            .iter()
            .filter(|(_, s)| s.at <= now)
            .map(|(t, _)| *t)
            .collect();
        for t in due {
            let s = &self.steps[&t];
            if s.sent {
                let step = self.steps.remove(&t).unwrap();
                let e = Error::Unavailable("no reply".into());
                self.cross_reply(step, Err(e));
                continue;
            }
            let (range, op) = (s.range, s.op.clone());
            let Some(node) = self.leader(range) else {
                // No leader yet: try again soon.
                self.steps.get_mut(&t).unwrap().at = now + 20;
                continue;
            };
            let s = self.steps.get_mut(&t).unwrap();
            s.sent = true;
            s.at = now + STEP_MS;
            let mut x = self.store(node).unwrap().replica_mut(range).unwrap();
            x.propose(Proposal::Write(vec![(
                t,
                Prepared::new(BatchOp::Cross(op), None),
            )]));
        }
    }

    /// Start a transfer between two ranges now and then.
    fn start_transfer(&mut self) {
        let active = |m: &&Transfer| m.attempt.is_some() && m.cells.is_none();
        let active = self.moves.iter().filter(active).count();
        if !self.clients_on || active >= TRANSFERS || !self.rng.chance(1, 20) {
            return;
        }
        let node = self.rng.range(1, self.count() + 1);
        if self.store(node).is_none() {
            return;
        }
        let from = RANGES[self.rng.below(RANGES.len())];
        let to = loop {
            let r = RANGES[self.rng.below(RANGES.len())];
            if r != from {
                break r;
            }
        };
        let amount = self.rng.range(1, 60) as i64;
        let moves = vec![
            (from, self.rng.below(ACCOUNTS as usize) as u64, -amount),
            (to, self.rng.below(ACCOUNTS as usize) as u64, amount),
        ];
        let k = self.moves.len();
        let add = |(r, a, d): (u32, u64, i64)| WriteOp::Add {
            keyspace: acct_ks(r),
            pk: tuple![a],
            delta: d,
            min: Some(0),
            max: None,
            cond: None,
            ttl_ms: None,
        };
        let mut txn = Txn {
            conditions: Vec::new(),
            ops: vec![
                add(moves[0]),
                add(moves[1]),
                WriteOp::Put {
                    keyspace: acct_ks(from),
                    pk: tuple![LOG_PK + k as u64],
                    value: Vec::new(),
                    keys: None,
                    cond: None,
                    ttl_ms: None,
                },
            ],
        };
        if self.ttl_rng.chance(1, 2) {
            txn.ops.push(WriteOp::Put {
                keyspace: acct_ks(to),
                pk: tuple![LEASE_PK + self.ttl_rng.below(LEASES) as u64],
                value: Vec::new(),
                keys: None,
                cond: None,
                ttl_ms: Some(self.ttl_rng.range(1, 1_500)),
            });
        }
        self.begin(node, moves, &txn, None);
        self.stat("transfers");
    }

    /// Start a cross-range transaction, coordinated by `node`.
    fn begin(
        &mut self,
        node: u64,
        moves: Vec<(u32, u64, i64)>,
        txn: &Txn,
        cells: Option<(usize, u64)>,
    ) {
        let k = self.moves.len();
        let id = k as u128 + 1;
        let parts = zeta_core::coord::split(txn, |ks| ks[1..].parse().unwrap());
        let a = zeta_core::coord::Attempt::new(parts, id, self.now);
        for p in a.prepares() {
            self.queue(StepFor::Prepare(k), p, 0);
        }
        self.moves.push(Transfer {
            moves,
            id,
            node,
            attempt: Some(a),
            reported: None,
            cells,
        });
    }

    /// Note a wait on, or giving way to, `holder` at `range`; recover it
    /// every third time, as it may have lost its coordinator.
    fn waited(&mut self, holder: (u32, u128), range: u32) {
        let n = self.lock_waits.entry(holder.1).or_default();
        *n += 1;
        if n.is_multiple_of(3) {
            self.recover(holder, range);
        }
    }

    /// Recover transaction `holder`, met at `range`.
    fn recover(&mut self, (anchor, id): (u32, u128), met: u32) {
        let r = zeta_core::coord::Recovery::new(anchor, id, met);
        let k = self.recoveries.len();
        if let zeta_core::coord::RecoveryNext::Send(steps) = r.start(self.now) {
            for s in steps {
                self.queue(StepFor::Recovery(k), s, 0);
            }
        }
        self.recoveries.push(Some(r));
        self.stat("recoveries");
    }

    fn cross_reply(&mut self, step: CrossStep, res: Result<CrossOutcome, Error>) {
        use zeta_core::coord::{Next, RecoveryNext};
        let now = self.now;
        match step.of {
            StepFor::Resolve => {
                if res.is_err() {
                    // Lost: a later reader recovers the locks it held.
                    self.stat("resolves lost");
                }
            }
            StepFor::Settle(k) => self.cells_settled(k, step.range, res),
            StepFor::Recovery(k) => {
                let Some(r) = self.recoveries[k].as_mut() else {
                    return;
                };
                match r.on_recover(step.range, res, now) {
                    RecoveryNext::Wait => {}
                    RecoveryNext::Done => self.recoveries[k] = None,
                    RecoveryNext::Send(steps) => {
                        let resolve = steps
                            .iter()
                            .any(|(_, op)| matches!(op, CrossOp::Resolve { .. }));
                        if resolve {
                            self.recoveries[k] = None;
                        }
                        for s in steps {
                            let of = if resolve {
                                StepFor::Resolve
                            } else {
                                StepFor::Recovery(k)
                            };
                            self.queue(of, s, 0);
                        }
                    }
                }
            }
            StepFor::Prepare(k) | StepFor::AttemptRecover(k) => {
                let m = &mut self.moves[k];
                let Some(a) = m.attempt.as_mut() else {
                    return; // its coordinator died
                };
                let next = if matches!(step.of, StepFor::Prepare(_)) {
                    a.on_prepare(step.range, res)
                } else {
                    a.on_recover(step.range, res)
                };
                match next {
                    Next::Wait => {}
                    Next::Retry { range, holder } => {
                        let p = a.prepare_for(range);
                        self.queue(StepFor::Prepare(k), p, 10);
                        self.stat("waits");
                        self.waited(holder, range);
                    }
                    Next::Recover { range, holder } => {
                        let r = a.recover_for(range, now);
                        self.queue(StepFor::AttemptRecover(k), r, 10);
                        self.stat("unsure parts");
                        if let Some(h) = holder {
                            self.waited(h, range);
                        }
                    }
                    Next::Done { reply, .. } => {
                        let committed = matches!(reply, Ok(TxnOutcome::Committed(_)));
                        m.reported = Some(committed);
                        let resolves = a.resolves(now);
                        m.attempt = None;
                        if let Some((client, _)) = m.cells {
                            self.cells_decided(client, &reply);
                        }
                        // Resolves run in the background: late, or never
                        // if the coordinator dies right after replying.
                        if self.rng.chance(1, 8) {
                            self.stat("resolves dropped");
                        } else {
                            for s in resolves {
                                let delay = self.rng.range(0, 200);
                                self.queue(StepFor::Resolve, s, delay);
                            }
                        }
                        self.stat(if committed { "committed" } else { "aborted" });
                    }
                }
            }
        }
    }

    /// Recover every transaction that still holds a lock, until none does.
    fn settle_locks(&mut self) {
        for _ in 0..100 {
            let mut held = false;
            for r in RANGES {
                let Some(node) = self.leader(r) else {
                    held = true;
                    continue;
                };
                let db = self.store(node).unwrap().replica(r).unwrap().db().clone();
                if db.lock_count() == 0 {
                    continue;
                }
                held = true;
                let mut holders = Vec::new();
                for pk in (0..ACCOUNTS).map(|a| tuple![a]).chain(cells::cell_pks()) {
                    if let Err(Error::Locked(l)) = db.get(&acct_ks(r), &pk) {
                        holders.push((l.holder.anchor, l.holder.id));
                    }
                }
                for h in holders {
                    self.recover(h, r);
                }
            }
            if !held {
                return;
            }
            for _ in 0..300 {
                self.step();
            }
        }
        panic!("seed {}: locks outlived every recovery", self.seed);
    }

    /// Create the keyspace in every range, through each range's leader.
    fn create_schema(&mut self) {
        let bulk = !self.bulk.is_empty();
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
                            // As the meta range's directory would place
                            // them (R-PART-6): this range's own block.
                            let sys = zeta_core::layout::system_ks(*r);
                            let def = |id, name: &str| KeyspaceDef::new(id, name, &[], true);
                            let after = x.db().catalog_installs();
                            let mut defs = vec![def(sys + 1, KS), def(sys + 2, &ks)];
                            if bulk {
                                defs.push(def(sys + 3, &bulk_ks(*r)));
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

fn run(
    nodes: u64,
    moving: bool,
    cells: bool,
    bulk: bool,
    seed: u64,
) -> (u64, u64, usize, u64, BTreeMap<&'static str, u64>) {
    let mut sim = Sim::of(nodes, seed, moving);
    if bulk {
        sim.bulk = RANGES.iter().map(|r| Bulk::new(*r)).collect();
    }
    sim.create_schema();
    sim.cells = cells.then(|| cells::Cells::new(seed));
    sim.clients_on = true;
    sim.consumer = Some(Consumer::new());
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
    for i in 0.. {
        if !moving || sim.settled() {
            break;
        }
        if i == 19_999 {
            eprintln!("{}", sim.places_now());
        }
        assert!(
            i < 20_000,
            "{nodes} nodes, seed {seed}: replicas never settle: {:?}",
            sim.table()
        );
        sim.step();
    }
    sim.settle_locks();
    for _ in 0..500 {
        sim.step();
    }
    let ctx = format!("{nodes} nodes, seed {seed}");
    if bulk && moving {
        // Bulk writes make the ranges' states many chunks long, so a replica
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
    sim.cells_check(&ctx);
    // The feed consumer catches up with every write, checked against the
    // database at each watermark on the way (R-VER-7).
    let goal = RANGES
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
    // Idle for seconds, every range's resolved timestamp still keeps up
    // with the clock on every replica: its leader proposes entries that
    // only move it (R-TXN-10).
    let wall = WALL_START_MS + sim.now;
    // Within 2 s; within half a second while followers want fresh reads
    // (E-0154).
    let recent = zeta_core::hlc::from_millis(wall - if sim.fresh { 500 } else { 2_000 });
    // Replicas at the same index hold the same delete markers, whatever
    // retention their own leaders proposed with (R-CDC-5).
    for r in RANGES {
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
                    "{ctx}: range {r}: node {id}'s delete markers differ"
                );
            }
            seen.insert(at, markers);
        }
    }
    for r in ALL_RANGES {
        for id in sim.holders(r) {
            let x = sim.store(id).unwrap().replica(r).unwrap();
            let resolved = x.db().resolved_ts().unwrap();
            // The change feed matches the records, cross-range parts
            // and snapshots included (R-CDC-1).
            // The same for the index of expiries, and long after the last
            // put, every record that was to expire has (R-API-9).
            let expiries = x.db().check_expiries();
            if let Err(e) = x.db().check_changes().and(expiries) {
                panic!("{ctx}: range {r} on node {id}: {e}");
            }
            assert_eq!(
                x.db().next_expiry_ms(),
                u64::MAX,
                "{ctx}: range {r} on node {id} still holds a record that expires"
            );
            assert!(
                resolved >= recent,
                "{ctx}: range {r} on node {id} resolved only up to {} ms, at {} ms",
                zeta_core::hlc::millis(resolved),
                wall
            );
        }
    }
    // Settled, every range is led by its preferred node: the first it was
    // founded on (R-PART-3).
    for r in ALL_RANGES {
        let want = match sim.table().ranges.get(&r) {
            Some(p) => slot_of(p.replicas[0].id),
            None => 1 + u64::from(r) % sim.count(),
        };
        assert!(sim.holders(r).contains(&want));
        let led = sim.store(want).unwrap().replica(r).unwrap().is_leader();
        assert!(led, "{ctx}: range {r} is not led by node {want}");
    }
    // The shared log stays bounded, the quiet range included: the ranges
    // keep at most their limits' worth of entries (twice, for snapshot
    // fetches and lagging followers), in a few segments.
    let segments_of = |sim: &Sim, id: u64| {
        use zeta_core::vfs::Vfs;
        let files = sim.nodes[(id - 1) as usize].log_vfs.list().unwrap();
        files.iter().filter(|n| n.starts_with("raft-")).count()
    };
    for id in 1..=sim.count() {
        use zeta_core::vfs::Vfs;
        // The load on cells leaves more to clear away, which takes until
        // idle ranges have written a little more.
        for _ in 0..10_000 {
            if !cells || segments_of(&sim, id) <= 12 {
                break;
            }
            sim.step();
        }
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
    for r in RANGES {
        // Idle ranges keep committing entries that only move their commit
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
                .unwrap_or_else(|e| panic!("{ctx}: range {r} at {ts} on node {id}: {e}"))
                .map(|r| u64::from_be_bytes(r.value[..8].try_into().unwrap()));
            assert_eq!(got, v, "{ctx}: range {r} key {k} at {ts} on node {id}");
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
            "{ctx}: range {r} key {k} is not linearizable: {v:?}"
        );
        undecided += matches!(v, Verdict::Unknown) as u64;
    }
    sim.stats.insert("histories undecided", undecided);
    (installs, sim.crashes, ops, sim.transfers, sim.stats)
}

/// An idle range deletes the records that expire along with the entry its
/// leader proposes about once a second anyway, and a backlog of more than
/// one entry may delete soon after, on every replica.
// spec: R-API-9, R-TXN-10, R-LAT-3
#[test]
fn an_idle_range_deletes_what_has_expired() {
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
            let range = RANGES[1];
            let leader = sim.leader(range).expect("a settled range has a leader");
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
            let mut x = store.replica_mut(range).unwrap();
            x.propose(Proposal::Write(ops));
            drop(x);
            let stored = |sim: &mut Sim, id| {
                let x = sim.store(id).unwrap().replica(range).unwrap();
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
            for id in sim.holders(range) {
                assert_eq!(stored(&mut sim, id), 0, "{ctx}: on node {id}");
            }
        }
    });
}

/// An idle range's leader goes on proposing until the delete markers past
/// the retention are purged, and then stops, on every replica alike.
// spec: R-CDC-5, R-LAT-3
#[test]
fn an_idle_range_purges_a_burst_of_deletions() {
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
        let range = RANGES[1];
        let leader = sim.leader(range).expect("a settled range has a leader");
        for id in sim.holders(range) {
            let store = sim.store(id).unwrap();
            store.replica_mut(range).unwrap().set_cdc_retention(1_000);
        }
        let markers = |sim: &mut Sim, id| {
            let x = sim.store(id).unwrap().replica(range).unwrap();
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
                .replica_mut(range)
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
        for id in sim.holders(range) {
            assert_eq!(markers(&mut sim, id), 0, "{ctx}: on node {id}");
            let x = sim.store(id).unwrap().replica(range).unwrap();
            assert!(!x.db().purge_behind(), "{ctx}: on node {id}");
            x.db().check_changes().unwrap();
            applied.push(x.db().applied_index());
        }
        // Back to about one entry a second.
        for _ in 0..3_000 {
            sim.step();
        }
        let x = sim.store(leader).unwrap().replica(range).unwrap();
        let more = x.db().applied_index() - applied.iter().max().unwrap();
        assert!(more <= 5, "{ctx}: {more} entries while idle");
    });
}

/// A replica's applied index and commit timestamp.
type Applied = (u64, u64);

/// Every range's accounts hold their funds plus exactly the transfers
/// recorded as committed, on every replica (R-TXN-6, R-TXN-1).
fn check_transfers(sim: &mut Sim, ctx: &str) {
    let mut recorded = Vec::new();
    let mut want: BTreeMap<(u32, u64), i64> = BTreeMap::new();
    for r in RANGES {
        for a in 0..ACCOUNTS {
            want.insert((r, a), FUNDS);
        }
    }
    for (k, m) in sim.moves.iter().enumerate() {
        let anchor = m.moves[0].0;
        let id = sim.holders(anchor)[0];
        let store = sim.nodes[(id - 1) as usize].store.as_ref();
        let x = store.unwrap().replica(anchor).unwrap();
        let log = x
            .db()
            .get(&acct_ks(anchor), &tuple![LOG_PK + k as u64])
            .unwrap_or_else(|e| panic!("{ctx}: transfer {k}'s record: {e:?}"));
        let done = log.is_some();
        if let Some(said) = m.reported {
            assert_eq!(
                said, done,
                "{ctx}: transfer {k} (id {}) reported {said}",
                m.id
            );
        }
        if done {
            for (r, a, d) in &m.moves {
                *want.get_mut(&(*r, *a)).unwrap() += d;
            }
        }
        recorded.push(done);
    }
    for r in RANGES {
        for id in sim.holders(r) {
            let x = sim.store(id).unwrap().replica(r).unwrap();
            assert_eq!(
                x.db().lock_count(),
                0,
                "{ctx}: node {id} range {r} holds locks"
            );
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
    let committed = recorded.iter().filter(|d| **d).count() as u64;
    *sim.stats.entry("recorded").or_default() += committed;
}

// spec: R-STOR-5, R-VER-2, R-VER-3, R-HA-1, R-TXN-6, R-API-9
#[test]
fn ranges_sharing_nodes_stay_consistent_under_faults() {
    stay_consistent_under_faults(3, false, false, 16);
}

/// The same with more nodes than each range has replicas.
// spec: R-HA-1, R-REPL-4c, R-VER-2, R-VER-3, R-TXN-6
#[test]
fn ranges_on_some_of_the_nodes_stay_consistent_under_faults() {
    stay_consistent_under_faults(5, false, false, 16);
}

/// The same while replicas move between the nodes, and disks are lost.
// spec: R-PART-7, R-REPL-4, R-REPL-4c, R-VER-2, R-VER-3, R-TXN-6
#[test]
fn ranges_that_move_stay_consistent_under_faults() {
    stay_consistent_under_faults(6, true, false, 16);
}

/// What clients see across ranges has one order, but for the anomaly that
/// R-CONS-7 permits, which some runs have (E-0287).
// spec: R-CONS-1, R-CONS-4, R-CONS-7, R-TXN-7, R-VER-3
#[test]
fn what_clients_see_across_ranges_has_one_order() {
    stay_consistent_under_faults(3, false, true, 16);
}

/// The same with more nodes than each range has replicas: nodes hear less of
/// each other's clocks.
// spec: R-CONS-1, R-CONS-4, R-CONS-7, R-TXN-7, R-VER-3
#[test]
fn what_clients_see_across_ranges_on_more_nodes_has_one_order() {
    stay_consistent_under_faults(5, false, true, 16);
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
        let (_, crashes, _, _, stats) = run(if moving { 6 } else { 3 }, moving, false, true, seed);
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
            "records deleted by range",
            "batches between delete steps",
        ] {
            assert!(total.get(k).is_some_and(|n| *n > 0), "{k}: none");
        }
    }
}

fn stay_consistent_under_faults(nodes: u64, moving: bool, cells: bool, runs: u64) {
    let (mut installs, mut crashes, mut ops, mut transfers) = (0, 0, 0, 0);
    let mut stats: BTreeMap<&'static str, u64> = BTreeMap::new();
    for seed in seeds(runs) {
        let (i, c, o, t, st) = run(nodes, moving, cells, false, seed);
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
    eprintln!("cross-range transfers: {stats:?}");
    for k in ["times to live changed", "times to live not found"] {
        assert!(stats[k] > 0, "{k}: none");
    }
    if std::env::var("ZETA_SEED").is_err() {
        assert!(installs > 0, "no range caught up from a snapshot");
        assert!(
            stats["flushes behind the log"] > 0,
            "no flush waited for the log"
        );
        for k in ["committed", "aborted", "recoveries", "coordinators lost"] {
            assert!(stats.get(k).is_some_and(|n| *n > 0), "no transfer was {k}");
        }
        assert!(
            !cells || stats["cell transactions committed"] > 0,
            "no transaction on cells committed"
        );
        for k in ["cell reads that waited", "cell reads that ignored a lock"] {
            assert!(!cells || stats.get(k).is_some_and(|n| *n > 0), "{k}: none");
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
