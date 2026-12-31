//! Deterministic simulation of one Raft group of three replicas
//! (SPEC R-VER-2), with a consistency checker (R-VER-3, single group).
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
//!   every replica, despite crashes (R-HA-1, R-STOR-3). One seed in four
//!   runs with `Ack::Memory` (E-0185, E-0189): replicas acknowledge
//!   writes still only in the process's memory, and a node that stops
//!   uncleanly forgets them. Its promise is kept as long as no other node
//!   stops uncleanly while one is down or recovering, so those seeds keep
//!   to that (such a node stops cleanly instead), and must still lose
//!   nothing.
//! - **No stale reads.** A strong read returns the record as of some log
//!   index that includes every write acknowledged before the read began and
//!   was already applied somewhere when the read returned (R-CONS-1).
//! - **`NotLeader` means not executed** (R-API-5). Every put attempt carries
//!   a unique tag; an attempt answered `NotLeader` never appears in the log.
//! - **Convergence.** After faults stop, all replicas hold the model's state.
//!
//! And, from what the clients saw (call and return times and results):
//! - **Read modes** (R-CONS-3..6), in the runs that have them. Any replica
//!   serves reads in the `session`, `bounded` and `as_of` modes, as the
//!   server's do, from a snapshot it has resolved. Each is exactly the
//!   state at one log index: for `session`, one that includes all the
//!   client was told of before; for `bounded`, every write acknowledged
//!   longer ago than the bound, give or take the clocks' skew; for `as_of`,
//!   the one its timestamp was given out at.
//! - **Linearizability** (R-VER-3). Some order of every client operation
//!   respects real time and gives each client exactly its result under
//!   the reference model. The checker itself sees only the clients'
//!   history, so it can check real clusters too. Here, the outcomes
//!   clients never learned are first settled from the agreed log, as an
//!   idempotent retry would settle them. A read that need not be strong is
//!   in the history as called when the state it may return begins.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::discriminant;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message as _;
use zeta_core::linearize;
use zeta_core::lsm::pace::Debt;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;
use zeta_proto::{self as wire, ipb};
use zeta_replica::log::{INIT_INDEX, InlineWriter};
use zeta_replica::raft::prelude::Message;
use zeta_replica::*;

const NODES: u64 = 3;
/// The slot some membership seeds remove from the group for good.
const REMOVED: u64 = 3;
const TICK_MS: u64 = 10;
const CLIENTS: usize = 4;
const KS: &str = "k";
const UNIQ: &str = "u";
/// Every put's value, unless it is an eight-byte number for adds, ends
/// with `TAG` then a number unique to its request, so reads tell requests
/// apart.
const TAG: u64 = 0x7a65_7461_7461_6721;
const TAG_LEN: usize = 16;

fn scale() -> u64 {
    std::env::var("ZETA_TEST_SCALE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1)
}

fn seeds(n: u64) -> Vec<u64> {
    match std::env::var("ZETA_SEED").ok().and_then(|s| s.parse().ok()) {
        Some(s) => vec![s],
        None => (seed_base()..seed_base() + n * scale())
            .chain(REGRESSIONS.iter().copied().filter(|s| *s >= n * scale()))
            .collect(),
    }
}

/// Where the seeds start: `ZETA_SEED_BASE`, 0 by default. The extended
/// tier sets it to run seeds no other run has (SPEC §10.1, R-VER-2).
fn seed_base() -> u64 {
    std::env::var("ZETA_SEED_BASE")
        .map_or(0, |s| s.parse().expect("ZETA_SEED_BASE is a seed number"))
}

/// Seeds that once found a bug, run at every scale (R-VER-6). 61: a
/// follower whose removal was in its log, not yet applied, was elected,
/// then applied its own removal as leader, which raft-rs does not survive.
/// 157: with `Ack::Memory`, a forgetful node gave up recovering while the
/// one node that still held its committed entries was down, and was
/// elected without them: a majority failure the simulation must not
/// inject (E-0189). 390946348000669 and 849743830000141: a removal decided
/// just before the faults stopped never reached the leader, since nodes
/// learned of it only while faults ran (E-0202). 30000055: a new leader held
/// a removal it did not know to be committed, and [`Sim::check_removed`]
/// took the removed replica for one that came back.
const REGRESSIONS: &[u64] = &[
    61,
    157,
    30_000_055,
    390_946_348_000_669,
    849_743_830_000_141,
];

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
        max_uncommitted_bytes: 256 << 20,
        // Snapshots come in many chunks.
        snapshot_chunk_bytes: 4 << 10,
        ..Tuning::default()
    }
}

/// A message between nodes.
#[derive(Clone)]
enum NetMsg {
    Raft(Message),
    Peer(ipb::PeerMessage),
}

impl NetMsg {
    fn from(&self) -> u64 {
        match self {
            NetMsg::Raft(m) => m.from,
            NetMsg::Peer(m) => m.from,
        }
    }
    fn to(&self) -> u64 {
        match self {
            NetMsg::Raft(m) => m.to,
            NetMsg::Peer(m) => m.to,
        }
    }
}

// A node's Raft id: its slot (1..=NODES), plus how many times its disks
// were wiped as its incarnation ([`slot_of`]). A wiped node comes back as
// a new replica that joins the group (E-0113), as the server's nodes do.
use zeta_replica::membership::{Members, SLOT_BITS, must_hand_off, plan_member_change, slot_of};
use zeta_replica::sites::Sites;

/// Seeds that run with `Ack::Memory` (E-0185).
fn acks_memory(seed: u64) -> bool {
    seed % 4 == 1
}

fn config(id: u64, seed: u64, ack: zeta_replica::Ack, wall: &Arc<AtomicU64>) -> ReplicaConfig {
    let wall = wall.clone();
    ReplicaConfig {
        id,
        // A wiped node joins with no configuration of its own.
        members: if id == slot_of(id) {
            Members::voters((1..=NODES).collect())
        } else {
            Members::default()
        },
        // Tiny memtables and cache, so flushes, merges and evictions happen
        // all the time.
        db: DbOptions {
            memtable_bytes: 8 << 10,
            max_frozen: 2,
            size_ratio: 3,
            cache_bytes: 64 << 10,
            ..DbOptions::default()
        },
        tuning: tuning(),
        seed,
        record_applied: true,
        hlc: Arc::new(hlc::Hlc::new(Arc::new(move || {
            wall.load(Ordering::Relaxed)
        }))),
        ack,
    }
}

/// Log writes completed at moments the simulation picks, like the server's
/// log-writer thread (E-0048); lost if the node crashes first. With
/// `in_memory`, as with `Ack::Memory`, a job counts as written once it is
/// queued (E-0189).
#[derive(Default)]
struct QueueWriter {
    /// `Ack::Memory`: a job counts as written once submitted.
    in_memory: bool,
    jobs: std::sync::Mutex<std::collections::VecDeque<zeta_replica::log::LogJob>>,
    submitted: std::sync::atomic::AtomicU64,
    done: std::sync::atomic::AtomicU64,
    /// Scenario tests: submitted jobs stay queued.
    hold_writes: std::sync::atomic::AtomicBool,
}

impl QueueWriter {
    fn in_memory() -> QueueWriter {
        QueueWriter {
            in_memory: true,
            ..QueueWriter::default()
        }
    }

    /// Write and sync the oldest queued job. Returns false if there was
    /// nothing to do.
    fn run_one(&self) -> bool {
        if self.hold_writes.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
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
        self.submitted
            .store(job.number, std::sync::atomic::Ordering::Release);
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
        Ok(self.done.load(std::sync::atomic::Ordering::Acquire))
    }

    fn written(&self) -> std::io::Result<u64> {
        let n = if self.in_memory {
            &self.submitted
        } else {
            &self.done
        };
        Ok(n.load(std::sync::atomic::Ordering::Acquire))
    }
}

/// With the log on a disk of its own, each kind of file stays on its disk.
fn apart(seed: u64, vfs: &SimVfs, log_vfs: &SimVfs) {
    use zeta_core::vfs::Vfs;
    let names = |v: &SimVfs| v.list().unwrap_or_default();
    assert!(
        !names(vfs).iter().any(|n| n.starts_with("raft-")),
        "seed {seed}: log segments on the state disk"
    );
    assert!(
        !names(log_vfs).iter().any(|n| n.starts_with("state")),
        "seed {seed}: state files on the log disk"
    );
}

/// Every third seed writes the log inline (as tests and tools do); the rest
/// complete log writes in the background.
/// `forgetful`: it stopped uncleanly since it last ran.
fn open_replica(
    id: u64,
    seed: u64,
    cfg_seed: u64,
    vfs: &SimVfs,
    log_vfs: &SimVfs,
    forgetful: bool,
    wall: &Arc<AtomicU64>,
) -> (Replica, Option<Arc<QueueWriter>>) {
    let ack = if acks_memory(seed) {
        zeta_replica::Ack::Memory { forgetful }
    } else {
        zeta_replica::Ack::Disk
    };
    let cfg = config(id, cfg_seed, ack, wall);
    if !log_vfs.same(vfs) {
        apart(seed, vfs, log_vfs);
    }
    if seed.is_multiple_of(3) {
        let r = Replica::open_with_writer(
            cfg,
            Arc::new(vfs.clone()),
            Arc::new(log_vfs.clone()),
            Arc::new(InlineWriter::default()),
        );
        (
            r.unwrap_or_else(|e| panic!("seed {seed}: open of {id} failed: {e}")),
            None,
        )
    } else {
        let w = Arc::new(if acks_memory(seed) {
            QueueWriter::in_memory()
        } else {
            QueueWriter::default()
        });
        let r = Replica::open_with_writer(
            cfg,
            Arc::new(vfs.clone()),
            Arc::new(log_vfs.clone()),
            w.clone(),
        );
        (
            r.unwrap_or_else(|e| panic!("seed {seed}: open of {id} failed: {e}")),
            Some(w),
        )
    }
}

struct Node {
    /// Its Raft id now ([`slot_of`]).
    id: u64,
    vfs: SimVfs,
    /// The log's disk: `vfs` itself, or on even seeds a disk of its own
    /// (the server's `log_dir`).
    log_vfs: SimVfs,
    writer: Option<Arc<QueueWriter>>,
    /// The replica's `applied_ahead` when last read.
    ahead_seen: u64,
    installs_seen: u64,
    forgotten_seen: u64,
    /// A slow disk: until then, no log write completes.
    disk_slow_until: u64,
    /// `Ack::Memory`: it stopped uncleanly since the replica last opened,
    /// and may have forgotten what it acknowledged.
    forgetful: bool,
    replica: Option<Replica>,
    /// While down: when it comes back.
    restart_at: u64,
    /// Client writes and transactions waiting to be proposed as one
    /// entry, in arrival order.
    batch: Vec<(Token, Prepared)>,
    /// While stalled (its thread blocked, say on a slow fsync): until when.
    /// A stalled node gets no ticks, messages or requests; they wait.
    stalled_until: u64,
    /// Tick periods that ended during the stall.
    missed_ticks: u64,
    /// Reads that arrived during the stall.
    deferred_reads: Vec<Token>,
    /// This node's clock: ahead of simulated time by `phase` ms, and
    /// running `rate_ppm` millionths fast or slow (T-048). Its ticks and
    /// read gate follow it.
    phase: u64,
    rate_ppm: i64,
    /// That clock as its timestamps see it, in ms. It stays at 0 unless the
    /// run has reads in every mode ([`Sim::modes`]): timestamps then only
    /// count.
    wall: Arc<AtomicU64>,
}

/// How fast or slow a node's clock may run against simulated time: the
/// bound that the lease margin assumes (R-HA-2b).
const MAX_DRIFT_PPM: i64 = 10_000;

impl Node {
    fn stalled(&self, now: u64) -> bool {
        now < self.stalled_until
    }

    /// Simulated time `now` on this node's clock, in ms.
    fn local(&self, now: u64) -> u64 {
        let drift = (i128::from(now) * i128::from(self.rate_ppm) / 1_000_000) as i64;
        (now as i64 + drift) as u64 + self.phase
    }

    /// Whether this node's clock passed a tick in step `now`.
    fn ticks_at(&self, now: u64) -> bool {
        now > 0 && self.local(now) / TICK_MS > self.local(now - 1) / TICK_MS
    }
}

#[derive(Clone, Debug)]
enum Req {
    Write(WriteOp),
    Read(Tuple),
    Txn(Txn),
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
    /// The current write's place in this client's session (R-API-6): every
    /// attempt carries it, so the write takes effect at most once.
    origin: Option<Origin>,
    /// The current request's attempts.
    attempts: Vec<Token>,
    next_seq: u64,
    invoked: u64,
    /// The node this client believes leads.
    guess: u64,
    /// The latest state it was told of, which its `session` reads must
    /// include (R-CONS-6).
    session: Snapshot,
    /// When the last called of its operations that have returned was
    /// called: its `session` reads see at least what had returned by then.
    returned_call: u64,
}

/// A state of the group: its commit timestamp, and the last log index in it.
#[derive(Clone, Copy, Debug, Default)]
struct Snapshot {
    ts: u64,
    index: u64,
}

impl Snapshot {
    /// What replica `r` holds now.
    fn latest(r: &Replica) -> Snapshot {
        Snapshot {
            ts: r.db().commit_ts(),
            index: r.applied(),
        }
    }
}

/// A timestamp an operation's response reported, and when that operation was
/// called and returned: the state at it is one the group had in between.
struct Reported {
    at: Snapshot,
    call: u64,
    ret: u64,
}

/// A read in a mode other than strong (R-CONS-3) that a replica served.
struct ModeRead {
    pk: Tuple,
    /// The log index whose state it must have returned.
    index: u64,
    version: Option<u64>,
    mode: &'static str,
}

/// The number of the only keyspace.
const SHARD: u32 = zeta_core::layout::FIRST_SHARD;

/// Client `c`'s session id.
fn session_of(c: usize) -> u128 {
    c as u128 + 1
}

/// How long a client retries a write whose outcome is unknown before it
/// gives up and reports it unknown.
const GIVE_UP_MS: u64 = 2000;

/// A write the cluster acknowledged.
struct Ack {
    at: u64,
    index: u64,
    pos: usize,
    result: Result<Reply, Error>,
    op: WriteOp,
}

/// What a client saw: a write's result (errors by kind), or a read's
/// version and value.
#[derive(Clone, Debug)]
enum Seen {
    Write(Result<WriteOutcome, std::mem::Discriminant<Error>>),
    Read(Option<(u64, Vec<u8>)>),
    Txn(TxnSeen),
}

/// A condition on a record's version, or on its being a small number, as
/// the values that adds work on are.
fn version_or_value(rng: &mut SimRng) -> Condition {
    match rng.range(1, 40) {
        v @ ..=30 => Condition::VersionIs(v),
        v => Condition::ValueIs(encode_number(v as i64 - 35).to_vec()),
    }
}

/// A transaction's result with errors by kind.
type TxnSeen = Result<
    Result<Vec<WriteOutcome>, Vec<(TxnPart, std::mem::Discriminant<Error>)>>,
    std::mem::Discriminant<Error>,
>;

fn txn_seen(r: &Result<TxnOutcome, Error>) -> TxnSeen {
    match r {
        Ok(TxnOutcome::Committed(o)) => Ok(Ok(o.clone())),
        Ok(TxnOutcome::Aborted(f)) => {
            Ok(Err(f.iter().map(|(p, e)| (*p, discriminant(e))).collect()))
        }
        Err(e) => Err(discriminant(e)),
    }
}

/// The reference model as the linearizability checker's sequential
/// specification. A state is compared by its records and version counter.
struct Spec;

#[derive(Clone)]
struct SpecState {
    model: Model,
    key: Vec<u8>,
}

impl SpecState {
    fn new(model: Model) -> SpecState {
        use std::hash::{Hash, Hasher};
        let mut key = model.last_version().to_be_bytes().to_vec();
        for k in 0..5u64 {
            match model.get(KS, &Tuple(vec![Component::U64(k)])).unwrap() {
                None => key.push(0),
                Some(r) => {
                    // Versions alone could match on different paths that
                    // gave one version to different writes; the content
                    // tells them apart, sums of adds included: without
                    // them the search took a state for one it had already
                    // ruled out and reported a false violation (E-0107).
                    let mut h = std::collections::hash_map::DefaultHasher::new();
                    r.value.hash(&mut h);
                    format!("{:?}", r.keys).hash(&mut h);
                    key.push(1);
                    key.extend_from_slice(&r.version.to_be_bytes());
                    key.extend_from_slice(&h.finish().to_be_bytes());
                }
            }
        }
        SpecState { model, key }
    }
}

impl PartialEq for SpecState {
    fn eq(&self, o: &Self) -> bool {
        self.key == o.key
    }
}
impl Eq for SpecState {}
impl std::hash::Hash for SpecState {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.key.hash(h)
    }
}

impl linearize::Model for Spec {
    type State = SpecState;
    type Input = Req;
    type Output = Seen;
    fn read_only(&self, input: &Req, _: Option<&Seen>) -> bool {
        matches!(input, Req::Read(_))
    }
    fn step(&self, s: &SpecState, input: &Req, seen: Option<&Seen>) -> Option<SpecState> {
        match input {
            Req::Write(op) => {
                let mut m = s.model.clone();
                let r = m.apply(op).map_err(|e| discriminant(&e));
                match seen {
                    None => {}
                    Some(Seen::Write(w)) if *w == r => {}
                    Some(_) => return None,
                }
                Some(SpecState::new(m))
            }
            Req::Txn(txn) => {
                let mut m = s.model.clone();
                let r = txn_seen(&m.apply_txn(txn));
                match seen {
                    None => {}
                    Some(Seen::Txn(t)) if *t == r => {}
                    Some(_) => return None,
                }
                Some(SpecState::new(m))
            }
            Req::Read(pk) => {
                let r = s.model.get(KS, pk).unwrap().map(|r| (r.version, r.value));
                match seen {
                    Some(Seen::Read(v)) if *v != r => None,
                    _ => Some(s.clone()),
                }
            }
        }
    }
}

/// A strong read through a node's read gate, opened and read at once
/// and confirmed at `due`.
struct GateRead {
    client: usize,
    token: Token,
    node: u64,
    ticket: u64,
    pk: Tuple,
    rec: Option<zeta_core::types::Record>,
    /// The state it was read from.
    from: Snapshot,
    due: u64,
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
    net: Vec<(u64, u64, NetMsg)>,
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
    /// Whether this step's ticks were delivered yet.
    ticked: bool,
    gate_reads: Vec<GateRead>,
    /// Draws for gate reads only, apart from `rng`.
    gate_rng: SimRng,
    /// Whether clients also read in the modes other than strong, from any
    /// replica, and nodes' timestamps follow their clocks.
    modes: bool,
    /// Draws for those reads only, apart from `rng`.
    mode_rng: SimRng,
    /// Timestamps for `as_of` reads.
    reported: Vec<Reported>,
    mode_reads: Vec<ModeRead>,
    /// Attempts answered `NotLeader`.
    rejected: Vec<Token>,
    /// Every client operation as its client saw it.
    history: Vec<linearize::Op<Req, Seen>>,
    /// Transactions the cluster answered: log index and outcome.
    /// Acknowledged transactions: the index and position of their entry.
    txn_acks: Vec<((u64, usize), TxnOutcome)>,
    /// Where each request was proposed: the index and term of its entry,
    /// and its position in a batch.
    proposed: BTreeMap<Token, (u64, u64, usize)>,
    /// The attempts of each answered request that was sent more than once.
    retried: Vec<Vec<Token>>,
    /// The attempts behind each history entry whose outcome is unknown.
    unknown_attempts: BTreeMap<usize, Vec<Token>>,
    next_tag: u64,
    faults: bool,
    /// Whether nodes' disks are wiped, and the harness, as the server
    /// would, replaces them in the group with the new replicas.
    membership: bool,
    /// Each node's view of the joining replicas' announcements, by slot:
    /// they reach each node late and at different times, so leaders plan
    /// from different, stale views (E-0114).
    views: Vec<BTreeMap<u64, u64>>,
    /// Slots removed from the cluster (R-REPL-4b), as each node knows
    /// them: the removal reaches each node late, as the meta group's
    /// table does. Some membership seeds remove slot [`REMOVED`] once.
    removed: Vec<BTreeSet<u64>>,
    /// Whether this seed removes a slot, and whether its replicas have
    /// left the group: after that no replica of it may ever return.
    removes: bool,
    removed_out: bool,
    /// What the first leader seen without the removed slot had applied:
    /// the removal is at or below it.
    removed_at: u64,
    /// Whether clients start new requests.
    clients_on: bool,
    stats: Stats,
}

#[derive(Default, Debug)]
struct Stats {
    crashes: u64,
    /// Disks lost, and member changes the leader proposed.
    wipes: u64,
    conf_changes: u64,
    /// Slots removed from the group for good (R-REPL-4b).
    removals: u64,
    removals_done: u64,
    partitions: u64,
    writes_acked: u64,
    reads_ok: u64,
    /// Strong reads served through the read gate (E-0104), and those it
    /// opened for but whose lease did not hold to the end.
    gate_reads: u64,
    gate_refused: u64,
    /// Reads in each other mode served by a replica, those of them that a
    /// follower served, and reads left to the leader.
    session_reads: u64,
    bounded_reads: u64,
    as_of_reads: u64,
    follower_reads: u64,
    /// Those whose snapshot was behind the latest state applied anywhere.
    old_reads: u64,
    to_leader: u64,
    not_leader: u64,
    timeouts: u64,
    snapshots: u64,
    /// Snapshot chunks delivered, and snapshots installed.
    snapshot_chunks: u64,
    snapshot_installs: u64,
    stalls: u64,
    transfers: u64,
    /// Entries applied before the node's own copy was durable.
    applied_ahead: u64,
    slow_disks: u64,
    process_crashes: u64,
    /// `Ack::Memory`: unclean stops, and followers found lacking
    /// entries they had acknowledged.
    forgetful_crashes: u64,
    forgotten: u64,
    /// Runs the linearizability checker passed, or could not decide
    /// within its budget.
    linearized: u64,
    undecided: u64,
    txns_acked: u64,
    txns_committed: u64,
    /// Writes sent again after an unknown outcome, in the same session.
    retries: u64,
    /// Answered requests with two attempts or more in the agreed log: the
    /// later ones were answered from the remembered reply (R-API-6).
    deduplicated: u64,
}

impl Sim {
    fn new(seed: u64) -> Sim {
        // Their own generator, so that seeds replay the rest unchanged.
        let mut clocks = SimRng::new(seed ^ 0x5eed_c10c);
        let nodes = (1..=NODES)
            .map(|id| {
                let vfs = SimVfs::new();
                let log_vfs = if seed.is_multiple_of(2) {
                    SimVfs::new()
                } else {
                    vfs.clone()
                };
                let wall = Arc::new(AtomicU64::new(0));
                let (replica, writer) = open_replica(id, seed, seed, &vfs, &log_vfs, false, &wall);
                Node {
                    id,
                    vfs,
                    log_vfs,
                    writer,
                    ahead_seen: 0,
                    installs_seen: 0,
                    forgotten_seen: 0,
                    disk_slow_until: 0,
                    forgetful: false,
                    replica: Some(replica),
                    restart_at: 0,
                    batch: Vec::new(),
                    stalled_until: 0,
                    missed_ticks: 0,
                    deferred_reads: Vec::new(),
                    phase: clocks.range(0, TICK_MS),
                    rate_ppm: clocks.range(0, 2 * MAX_DRIFT_PPM as u64 + 1) as i64 - MAX_DRIFT_PPM,
                    wall,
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
                    origin: None,
                    attempts: Vec::new(),
                    next_seq: 0,
                    invoked: 0,
                    guess: 1,
                    session: Snapshot::default(),
                    returned_call: 0,
                })
                .collect(),
            next_token: 1,
            tokens: BTreeMap::new(),
            log: BTreeMap::new(),
            max_applied: 0,
            acks: Vec::new(),
            reads: Vec::new(),
            ticked: false,
            gate_reads: Vec::new(),
            gate_rng: SimRng::new(seed ^ 0x9e37_79b9_7f4a_7c15),
            modes: false,
            mode_rng: SimRng::new(seed ^ 0x4d0d_e5ea),
            reported: Vec::new(),
            mode_reads: Vec::new(),
            rejected: Vec::new(),
            history: Vec::new(),
            txn_acks: Vec::new(),
            proposed: BTreeMap::new(),
            unknown_attempts: BTreeMap::new(),
            retried: Vec::new(),
            next_tag: 1,
            faults: true,
            membership: false,
            views: vec![BTreeMap::new(); NODES as usize],
            removed: vec![BTreeSet::new(); NODES as usize],
            removes: false,
            removed_out: false,
            removed_at: 0,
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
        self.ticked = false;
        // The clocks stop with the clients, or an idle group's leader would
        // go on proposing entries that move time, up to the last step.
        if self.modes && self.clients_on {
            for n in &self.nodes {
                n.wall.store(n.local(self.now), Ordering::Relaxed);
            }
        }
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
            let to = slot_of(m.to());
            if !self.connected(slot_of(m.from()), to) {
                continue;
            }
            if self.nodes[(to - 1) as usize].id != m.to() {
                continue; // for a replica wiped since: as the server drops it
            }
            if self.nodes[(to - 1) as usize].stalled(self.now) {
                waiting.push((at.max(self.nodes[(to - 1) as usize].stalled_until), seq, m));
                continue;
            }
            match &m {
                NetMsg::Raft(m)
                    if m.get_msg_type()
                        == zeta_replica::raft::prelude::MessageType::MsgSnapshot =>
                {
                    self.stats.snapshots += 1;
                }
                NetMsg::Peer(ipb::PeerMessage {
                    kind: Some(ipb::peer_message::Kind::Chunk(_)),
                    ..
                }) => self.stats.snapshot_chunks += 1,
                _ => {}
            }
            if let Some(r) = self.nodes[(to - 1) as usize].replica.as_mut() {
                match m {
                    NetMsg::Raft(m) => r.step(m),
                    NetMsg::Peer(m) => r.step_peer(m),
                }
                self.ready(to);
            }
        }
        self.net.extend(waiting);
        {
            // Each node's ready below follows its own tick at once.
            self.ticked = true;
            for id in 1..=NODES {
                let now = self.now;
                let n = &mut self.nodes[(id - 1) as usize];
                if !n.ticks_at(now) {
                    continue;
                }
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
        if self.membership && self.now.is_multiple_of(TICK_MS) {
            self.reconcile();
            self.check_removed();
        }
        self.finish_gate_reads();
        self.drive_clients();
        if self.modes {
            self.mode_read();
        }
        for id in 1..=NODES {
            let now = self.now;
            let n = &mut self.nodes[(id - 1) as usize];
            let stalled = n.stalled(now);
            if let Some(r) = n.replica.as_mut()
                && !n.batch.is_empty()
                && !stalled
            {
                let tokens: Vec<Token> = n.batch.iter().map(|(t, _)| *t).collect();
                let before = r.last_entry();
                r.propose(Proposal::Write(std::mem::take(&mut n.batch)));
                // A refused proposal appends nothing: then the last
                // entry is someone else's.
                let (index, term) = r.last_entry();
                if (index, term) != before {
                    for (pos, t) in tokens.into_iter().enumerate() {
                        self.proposed.insert(t, (index, term, pos));
                    }
                }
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
        // With `Ack::Memory`, a node may stop uncleanly, forgetting what
        // it acknowledged but had not written, only while every other node
        // and voter holds what it acknowledged: none is down, recovering,
        // or wiped.
        // Otherwise it stops cleanly, its log made durable first, as the
        // server does on SIGTERM (E-0189).
        let memory = acks_memory(self.seed);
        let n = &self.nodes[(id - 1) as usize];
        let voters = n.replica.as_ref().map(|r| r.voters()).unwrap_or_default();
        let me = n.id;
        // Every other voter, as this node knows them: a wiped node back
        // as a new member holds nothing its old self acknowledged.
        let may_forget = !memory
            || voters.iter().filter(|&&v| v != me).all(|&v| {
                self.nodes
                    .iter()
                    .any(|o| o.id == v && o.replica.as_ref().is_some_and(|r| !r.lacking()))
            }) && self
                .nodes
                .iter()
                .filter(|o| o.id != me && !self.out(slot_of(o.id)))
                .all(|o| o.replica.as_ref().is_some_and(|r| !r.lacking()))
                && self.isolated.is_none_or(|(slot, _)| slot == id);
        let n = &mut self.nodes[(id - 1) as usize];
        // Still lacking what it forgot: it starts forgetful again, which
        // also tells the gates below. The server does so only while its
        // replicas recover: once that timed out, it records a clean stop.
        let lacking = n.replica.as_ref().is_some_and(|r| r.lacking());
        n.forgetful = lacking || (memory && may_forget);
        n.replica = None;
        if let Some(w) = n.writer.take() {
            if may_forget {
                w.crash(&mut self.rng);
            } else {
                zeta_replica::log::LogWriter::wait_all(&*w).unwrap();
            }
        }
        if memory && may_forget {
            self.stats.forgetful_crashes += 1;
        }
        n.batch.clear();
        n.stalled_until = 0;
        n.missed_ticks = 0;
        n.deferred_reads.clear();
        n.disk_slow_until = 0;
        // Half the crashes are the process's alone: the operating system
        // keeps what was written but not synced, until a later power loss.
        if self.rng.chance(1, 2) && may_forget {
            if n.log_vfs.same(&n.vfs) {
                n.vfs = n.vfs.crash(&mut self.rng);
                n.log_vfs = n.vfs.clone();
            } else {
                // Volumes of their own: a power loss takes both, a lost
                // device cache either one alone.
                let (state, log) = match self.rng.range(0, 3) {
                    0 => (true, false),
                    1 => (false, true),
                    _ => (true, true),
                };
                if state {
                    n.vfs = n.vfs.crash(&mut self.rng);
                }
                if log {
                    n.log_vfs = n.log_vfs.crash(&mut self.rng);
                }
            }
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
            && !self.recovering_besides(id)
        {
            self.crash(id);
        }
        if self.nodes.iter().all(|n| !n.stalled(self.now)) && self.rng.chance(1, 1000) {
            let id = self.rng.range(1, NODES + 1);
            let until = self.now + self.rng.range(10, 400);
            if !self.recovering_besides(id) {
                self.nodes[(id - 1) as usize].stalled_until = until;
                self.stats.stalls += 1;
            }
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
                let to = self.nodes[(to - 1) as usize].id;
                self.nodes[(id - 1) as usize]
                    .replica
                    .as_mut()
                    .expect("found above")
                    .transfer_leader(to);
                self.stats.transfers += 1;
                self.ready(id);
            }
        }
        // A lost disk: the node comes back empty, as a new replica, once
        // the group is whole again (two lost disks of three lose data). It
        // forgets more than an unclean stop, so with `Ack::Memory` it waits
        // for any forgetful node to recover, as unclean stops do (E-0189).
        if self.membership
            && self.rng.chance(1, 4000)
            && self.nodes.iter().all(|n| {
                let r = n.replica.as_ref();
                r.is_some_and(|r| !r.lacking() || self.out(slot_of(n.id)))
            })
            && self.members_settled()
        {
            // Once a slot is removed, the two left cannot lose a disk
            // without losing data; the removed one still may, and its new
            // replica must stay out.
            let id = if self.removed_any() {
                REMOVED
            } else {
                self.rng.range(1, NODES + 1)
            };
            self.wipe(id);
        }
        // Remove a slot for good, once the group is whole.
        if self.removes
            && !self.removed_any()
            && self.rng.chance(1, 6000)
            && self.nodes.iter().all(|n| n.replica.is_some())
            && self.members_settled()
        {
            self.stats.removals += 1;
        }
        if self.stats.removals > 0 {
            for i in 0..NODES as usize {
                if !self.removed[i].contains(&REMOVED) && self.rng.chance(1, 16) {
                    self.removed[i].insert(REMOVED);
                }
            }
        }
        let down = self.nodes.iter().filter(|n| n.replica.is_none()).count();
        if down == 0 && self.rng.chance(1, 1500) {
            let id = self.rng.range(1, NODES + 1);
            if !self.recovering_besides(id) {
                self.crash(id);
            }
        }
        match self.isolated {
            Some((_, until)) if self.now >= until => self.isolated = None,
            None if self.rng.chance(1, 2000) => {
                let id = self.rng.range(1, NODES + 1);
                let until = self.now + self.rng.range(50, 2000);
                let alone = self.removed_any() && self.lacking(id);
                if !self.recovering_besides(id) && !alone {
                    self.isolated = Some((id, until));
                    self.stats.partitions += 1;
                }
            }
            _ => {}
        }
    }

    /// Whether the leader's configuration is exactly the nodes' replicas
    /// now, all voters.
    fn members_settled(&self) -> bool {
        let gone = self.removed_any();
        let mut ids: Vec<u64> = self
            .nodes
            .iter()
            .map(|n| n.id)
            .filter(|&id| !(gone && slot_of(id) == REMOVED))
            .collect();
        ids.sort_unstable();
        self.nodes.iter().any(|n| {
            n.replica
                .as_ref()
                .is_some_and(|r| r.is_leader() && r.conf() == (ids.clone(), Vec::new()))
        })
    }

    /// With `Ack::Memory`: whether a node other than `slot` may lack what it
    /// forgot in an unclean stop, or is down after one. Then `slot` must not
    /// fail, stall or be cut off: a recovering node gives up waiting after a
    /// while, and if the node that held what it forgot is down then, or
    /// fails later, a majority has failed and writes may be lost (E-0189,
    /// E-0253). Unclean stops are permitted only within that promise.
    fn recovering_besides(&self, slot: u64) -> bool {
        acks_memory(self.seed)
            && self.nodes.iter().enumerate().any(|(i, n)| {
                let s = i as u64 + 1;
                s != slot && !self.out(s) && n.replica.as_ref().map_or(n.forgetful, |r| r.lacking())
            })
    }

    /// Whether `slot` was removed and every node left has applied that:
    /// nobody writes to it any more, so what it lacks no longer matters.
    fn out(&self, slot: u64) -> bool {
        let without = |r: &Replica| {
            let (voters, learners) = r.conf();
            !voters.iter().chain(&learners).any(|&v| slot_of(v) == slot)
        };
        self.removed_out
            && slot == REMOVED
            && (self.nodes.iter().filter(|n| slot_of(n.id) != slot))
                .all(|n| n.replica.as_ref().is_some_and(without))
    }

    /// With `Ack::Memory`: whether node `slot` itself may lack what it
    /// forgot. With two voters left it is not cut off then: it would give
    /// up waiting for the only other one, and could help the removed node
    /// win an election (T-117).
    fn lacking(&self, slot: u64) -> bool {
        let n = &self.nodes[(slot - 1) as usize];
        acks_memory(self.seed) && n.replica.as_ref().map_or(n.forgetful, |r| r.lacking())
    }

    /// Lose every disk of node `slot`: it comes back with an empty state
    /// and log under a new id, and joins the group.
    fn wipe(&mut self, slot: u64) {
        self.crash(slot);
        let separate = self.seed.is_multiple_of(2);
        let n = &mut self.nodes[(slot - 1) as usize];
        n.vfs = SimVfs::new();
        n.log_vfs = if separate {
            SimVfs::new()
        } else {
            n.vfs.clone()
        };
        // New data has nothing to forget.
        n.forgetful = false;
        n.id = slot | (((n.id >> SLOT_BITS) + 1) << SLOT_BITS);
        if !self.removed_any() {
            self.stats.wipes += 1;
        }
    }

    /// Whether this seed has removed slot [`REMOVED`].
    fn removed_any(&self) -> bool {
        self.stats.removals > 0
    }

    /// No leader holds a replica of a removed slot once its replicas left
    /// the group (R-REPL-4b).
    fn check_removed(&mut self) {
        if !self.removed_any() {
            return;
        }
        // Not on the removed slot, and once the removal was seen, only a
        // leader that has applied as much: a replica's members are those it
        // has applied. A deposed leader may never apply the removal, and a
        // new one holds its entry but applies it only once an entry of its
        // own term is committed (Raft §5.4.2, E-0273).
        let (out, at) = (self.removed_out, self.removed_at);
        for n in &self.nodes {
            let Some(r) = n.replica.as_ref().filter(|r| {
                r.is_leader() && slot_of(n.id) != REMOVED && (!out || r.applied() >= at)
            }) else {
                continue;
            };
            let (voters, learners) = r.conf();
            let has = voters
                .iter()
                .chain(&learners)
                .any(|&id| slot_of(id) == REMOVED);
            if out {
                assert!(
                    !has,
                    "{}: a removed node's replica came back: {voters:?} {learners:?}",
                    self.ctx()
                );
            } else if !has {
                self.removed_out = true;
                self.removed_at = r.applied();
                self.stats.removals_done += 1;
            }
        }
    }

    /// As the server's driver does (R-REPL-4): the leader moves the group
    /// one change at a time towards the nodes' replicas now. A new replica
    /// joins as a learner and, once it has caught up, takes the place of the
    /// replica it replaces.
    fn reconcile(&mut self) {
        let now = self.now;
        // Running joiners announce themselves; each node hears each
        // announcement late, and not all at once.
        for j in 0..NODES as usize {
            let id = self.nodes[j].id;
            if slot_of(id) == id || self.nodes[j].replica.is_none() {
                continue;
            }
            for i in 0..NODES as usize {
                if self.rng.chance(1, 8) {
                    self.views[i].insert(slot_of(id), id);
                }
            }
        }
        let Some(slot) = (1..=NODES).find(|s| {
            let n = &self.nodes[(s - 1) as usize];
            !n.stalled(now) && n.replica.as_ref().is_some_and(|r| r.is_leader())
        }) else {
            return;
        };
        let view = &self.views[(slot - 1) as usize];
        let r = self.nodes[(slot - 1) as usize]
            .replica
            .as_mut()
            .expect("found above");
        let removed = &self.removed[(slot - 1) as usize];
        let (voters, learners) = r.conf();
        let last = r.last_entry().0;
        let me = r.id();
        if must_hand_off(me, removed) {
            if !r.transferring()
                && let Some(&to) = voters
                    .iter()
                    .find(|&&v| v != me && !removed.contains(&slot_of(v)) && r.matched(v).is_some())
            {
                r.transfer_leader(to);
                self.ready(slot);
            }
            return;
        }
        let change = plan_member_change(
            NODES as usize,
            &Sites::default(),
            &[],
            &voters,
            &learners,
            view,
            removed,
            me,
            |_| true,
            |id| r.matched(id),
            last,
        );
        if let Some(c) = change
            && r.propose_conf_change(c, 0)
        {
            self.stats.conf_changes += 1;
            self.ready(slot);
        }
    }

    fn restart_nodes(&mut self) {
        for id in 1..=NODES {
            let n = &mut self.nodes[(id - 1) as usize];
            if n.replica.is_none() && self.now >= n.restart_at {
                let (r, w) = open_replica(
                    n.id,
                    self.seed,
                    self.seed + self.now,
                    &n.vfs,
                    &n.log_vfs,
                    n.forgetful,
                    &n.wall,
                );
                n.replica = Some(r);
                n.writer = w;
                n.ahead_seen = 0;
                n.installs_seen = 0;
                n.forgotten_seen = 0;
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

    /// The time, on node `id`'s clock, of the next tick it has not been
    /// given: every tick before now was delivered (a stalled node is
    /// caught up as it resumes), and this step's, if it has one, once
    /// `ticked`.
    fn next_tick(&self, id: u64) -> u64 {
        let n = &self.nodes[(id - 1) as usize];
        let local = n.local(self.now);
        if n.ticks_at(self.now) && !self.ticked {
            local / TICK_MS * TICK_MS
        } else {
            (local / TICK_MS + 1) * TICK_MS
        }
    }

    /// Process a replica's work and route its output.
    fn ready(&mut self, id: u64) {
        let next_tick = self.next_tick(id);
        let r = self.nodes[(id - 1) as usize]
            .replica
            .as_mut()
            .expect("ready on a live node");
        // As the server does: the leader's appends leave before its fsync.
        let mut early = Vec::new();
        // ... and replies leave as each entry is applied. Nothing else
        // happens within one call here, so handing them on afterwards is
        // the same as handing them on at once.
        let mut replies = Vec::new();
        r.handle_ready_with(
            Some(&mut |m| early.extend(m)),
            Some(&mut |all| replies.append(all)),
        )
        .unwrap_or_else(|e| panic!("seed {}: node {id} storage error: {e}", self.seed));
        // As the server's driver does after each ready (E-0104).
        r.publish_read_gate(lease_until(r.lease_ticks_left(), next_tick, TICK_MS));
        let mut out = r.take_output();
        early.append(&mut out.messages);
        out.messages = early;
        replies.append(&mut out.replies);
        out.replies = replies;
        let db = r.db().clone();
        let applied_here = r.applied();
        let latest = Snapshot::latest(r);
        let ahead = r.applied_ahead();
        let installs = r.snapshots_installed();
        let forgotten = r.forgotten();
        let n = &mut self.nodes[(id - 1) as usize];
        self.stats.forgotten += forgotten - n.forgotten_seen;
        n.forgotten_seen = forgotten;
        self.stats.applied_ahead += ahead - n.ahead_seen;
        n.ahead_seen = ahead;
        self.stats.snapshot_installs += installs - n.installs_seen;
        n.installs_seen = installs;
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
        let msgs = out
            .messages
            .into_iter()
            .map(NetMsg::Raft)
            .chain(out.peer_messages.into_iter().map(NetMsg::Peer));
        for m in msgs {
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
                    if matches!(client.req, Some(Req::Write(_) | Req::Txn(_))) {
                        self.rejected.push(token);
                    }
                    client.guess = client.guess % NODES + 1;
                    client.state = ClientState::Idle { at: self.now + 1 };
                }
                // Rejected before execution under load: this attempt never
                // happened. If an earlier one may have, the outcome is
                // still unknown, so it is retried like one.
                Err(Error::Overloaded { .. }) => {
                    self.stats.timeouts += 1;
                    if client.attempts.len() <= 1 {
                        client.req = None;
                        client.attempts.clear();
                    }
                    client.guess = client.guess % NODES + 1;
                    client.state = ClientState::Idle { at: self.now + 1 };
                }
                // Outcome unknown: it may still take effect. Retry it in
                // the session, or give up.
                Err(Error::Unavailable(_)) => {
                    self.stats.timeouts += 1;
                    let give_up = self.now >= client.invoked + GIVE_UP_MS;
                    if give_up && let Some(req @ (Req::Write(_) | Req::Txn(_))) = client.req.take()
                    {
                        self.unknown_attempts
                            .insert(self.history.len(), std::mem::take(&mut client.attempts));
                        self.history.push(linearize::Op {
                            call: client.invoked,
                            ret: None,
                            input: req,
                            output: None,
                        });
                    }
                    client.guess = client.guess % NODES + 1;
                    client.state = ClientState::Idle { at: self.now + 1 };
                }
                Ok(Reply::Txn(outcome)) => {
                    let Some(Req::Txn(txn)) = client.req.take() else {
                        panic!("a transaction reply for a client not sending one");
                    };
                    self.stats.txns_acked += 1;
                    if matches!(outcome, TxnOutcome::Committed(_)) {
                        self.stats.txns_committed += 1;
                    }
                    self.history.push(linearize::Op {
                        call: client.invoked,
                        ret: Some(self.now),
                        input: Req::Txn(txn),
                        output: Some(Seen::Txn(txn_seen(&Ok(outcome.clone())))),
                    });
                    self.txn_acks.push(((index, pos), outcome));
                    if client.attempts.len() > 1 {
                        self.retried.push(std::mem::take(&mut client.attempts));
                    }
                    client.attempts.clear();
                    self.told(c, latest);
                    let client = &mut self.clients[c];
                    client.state = ClientState::Idle {
                        at: self.now + self.rng.range(0, 20),
                    };
                }
                Err(e) if matches!(client.req, Some(Req::Txn(_))) => {
                    let Some(Req::Txn(txn)) = client.req.take() else {
                        unreachable!("matched above");
                    };
                    self.history.push(linearize::Op {
                        call: client.invoked,
                        ret: Some(self.now),
                        input: Req::Txn(txn),
                        output: Some(Seen::Txn(txn_seen(&Err(e)))),
                    });
                    if client.attempts.len() > 1 {
                        self.retried.push(std::mem::take(&mut client.attempts));
                    }
                    client.attempts.clear();
                    self.told(c, latest);
                    let client = &mut self.clients[c];
                    client.state = ClientState::Idle {
                        at: self.now + self.rng.range(0, 20),
                    };
                }
                result => {
                    let Some(Req::Write(op)) = client.req.take() else {
                        panic!("a write reply for a client not writing");
                    };
                    self.stats.writes_acked += 1;
                    let seen = match &result {
                        Ok(Reply::Write(w)) => Ok(w.clone()),
                        Ok(Reply::Ok | Reply::Txn(_)) => {
                            panic!("a write answered without an outcome")
                        }
                        Err(e) => Err(discriminant(e)),
                    };
                    self.history.push(linearize::Op {
                        call: client.invoked,
                        ret: Some(self.now),
                        input: Req::Write(op.clone()),
                        output: Some(Seen::Write(seen)),
                    });
                    self.acks.push(Ack {
                        at: self.now,
                        index,
                        pos,
                        result,
                        op,
                    });
                    if client.attempts.len() > 1 {
                        self.retried.push(std::mem::take(&mut client.attempts));
                    }
                    client.attempts.clear();
                    self.told(c, latest);
                    let client = &mut self.clients[c];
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
                    self.served_read(c, pk, rec, latest);
                }
                Err(_) => {
                    self.stats.not_leader += 1;
                    client.guess = client.guess % NODES + 1;
                    client.state = ClientState::Idle { at: self.now + 1 };
                }
            }
        }
    }

    /// Finish the gate reads that are due: served if the lease held from
    /// before the read until now, otherwise sent to the replica's thread
    /// as the server's fallback does. A read whose client gave up on it
    /// (its node went down) is dropped.
    fn finish_gate_reads(&mut self) {
        let now = self.now;
        let (due, wait): (Vec<GateRead>, Vec<GateRead>) = std::mem::take(&mut self.gate_reads)
            .into_iter()
            .partition(|g| g.due <= now);
        self.gate_reads = wait;
        for g in due {
            let waiting = matches!(
                self.clients[g.client].state,
                ClientState::Waiting { token, .. } if token == g.token
            );
            let n = &mut self.nodes[(g.node - 1) as usize];
            let stalled = n.stalled(now);
            let local = n.local(now);
            let Some(r) = n.replica.as_mut() else {
                continue;
            };
            if !waiting {
                continue;
            }
            if r.read_gate().held(g.ticket, local) {
                self.stats.gate_reads += 1;
                self.clients[g.client].req = None;
                self.served_read(g.client, g.pk, g.rec, g.from);
                continue;
            }
            self.stats.gate_refused += 1;
            self.tokens.insert(g.token, (g.client, 0));
            if stalled {
                n.deferred_reads.push(g.token);
            } else {
                r.read(g.token);
                self.ready(g.node);
            }
        }
    }

    /// Record a strong read client `c` was served, and let it go on.
    fn served_read(
        &mut self,
        c: usize,
        pk: Tuple,
        rec: Option<zeta_core::types::Record>,
        from: Snapshot,
    ) {
        self.told(c, from);
        let client = &mut self.clients[c];
        self.stats.reads_ok += 1;
        self.history.push(linearize::Op {
            call: client.invoked,
            ret: Some(self.now),
            input: Req::Read(pk.clone()),
            output: Some(Seen::Read(
                rec.as_ref().map(|r| (r.version, r.value.clone())),
            )),
        });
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

    /// Client `c`'s request was answered, and the response reported the
    /// timestamp of `at` (R-CONS-4).
    fn told(&mut self, c: usize, at: Snapshot) {
        let client = &mut self.clients[c];
        if at.ts > client.session.ts {
            client.session = at;
        }
        client.returned_call = client.returned_call.max(client.invoked);
        if self.modes {
            self.reported.push(Reported {
                at,
                call: client.invoked,
                ret: self.now,
            });
        }
    }

    /// Now and then, a client reads a key in a mode other than strong from a
    /// replica picked at random, whatever else the client waits for: its
    /// session is shared by all its handles. The replica serves it as the
    /// server's `fresh` decides, from its own state alone, even while its
    /// thread stalls or it is cut off. A read it cannot serve would go to
    /// the leader, as a strong one or to wait, and is left out.
    fn mode_read(&mut self) {
        if !self.clients_on || !self.mode_rng.chance(1, 12) {
            return;
        }
        let rng = &mut self.mode_rng;
        let c = rng.below(CLIENTS);
        let pk = Tuple(vec![Component::U64(rng.range(0, 5))]);
        let id = rng.range(1, NODES + 1);
        let what = rng.below(3);
        let bound = rng.range(1, 1_500);
        let back = rng.below(200);
        let n = &self.nodes[(id - 1) as usize];
        let local = n.local(self.now);
        let Some(r) = n.replica.as_ref() else {
            return;
        };
        let ctx = format!("seed {} at {} ms: node {id}", self.seed, self.now);
        let resolved = r.db().resolved_ts().unwrap();
        let session = self.clients[c].session;
        // The snapshot, if the replica may serve it, and the time from which
        // on the group had it: as early as the mode lets it be.
        let (mode, at, call, ret) = match what {
            0 => {
                let at = (resolved >= session.ts).then(|| Snapshot::latest(r));
                ("session", at, self.clients[c].returned_call, self.now)
            }
            1 => {
                let fresh = resolved >= hlc::from_millis(local.saturating_sub(bound));
                // Two clocks differ by at most their drifts and phases, and
                // the counter within a millisecond may run into the next.
                let skew = 2 * self.now * MAX_DRIFT_PPM as u64 / 1_000_000 + TICK_MS + 2;
                let call = self.now.saturating_sub(bound + skew);
                (
                    "bounded",
                    fresh.then(|| Snapshot::latest(r)),
                    call,
                    self.now,
                )
            }
            _ => {
                // One of the latest timestamps any client was told.
                let n = self.reported.len();
                let Some(t) = n.checked_sub(back + 1).map(|i| &self.reported[i]) else {
                    return;
                };
                (
                    "as_of",
                    (resolved >= t.at.ts).then_some(t.at),
                    t.call,
                    t.ret,
                )
            }
        };
        let read = at.map(|at| (at, r.db().at(at.ts)));
        let (at, rec) = match read {
            Some((at, Ok(snapshot))) => match snapshot.get(KS, &pk) {
                Ok(rec) => (at, rec),
                // Not applied its creation yet: the server looks elsewhere
                // or waits. No client was told of a state without it, so
                // only a read that asks for none in particular meets this.
                Err(Error::KeyspaceNotFound(_)) => {
                    assert!(
                        mode != "as_of" && (mode != "session" || session.ts == 0),
                        "{ctx}: {mode} read at {at:?} found no keyspace"
                    );
                    self.stats.to_leader += 1;
                    return;
                }
                Err(e) => panic!("{ctx}: {mode} read: {e}"),
            },
            // Too far behind, or without the history since it installed a
            // snapshot.
            None | Some((_, Err(Error::NotResolved { .. } | Error::SnapshotExpired))) => {
                self.stats.to_leader += 1;
                return;
            }
            Some((_, Err(e))) => panic!("{ctx}: {mode} read: {e}"),
        };
        if !r.is_leader() {
            self.stats.follower_reads += 1;
        }
        if at.index < self.max_applied {
            self.stats.old_reads += 1;
        }
        match mode {
            "session" => {
                self.stats.session_reads += 1;
                // Read-your-writes and monotonic reads: timestamps order
                // states as the log does. An entry without a command moves
                // the index alone.
                assert!(
                    at.index >= session.index || at.ts == session.ts,
                    "{ctx}: client {c} was told of {session:?}, and reads from {at:?}"
                );
            }
            "bounded" => {
                self.stats.bounded_reads += 1;
                let due = self.acks.iter().rev().filter(|a| a.at < call);
                if let Some(due) = due.map(|a| a.index).max() {
                    assert!(
                        at.index >= due,
                        "{ctx}: a read bounded by {bound} ms from {at:?} misses the write at {due}"
                    );
                }
            }
            _ => self.stats.as_of_reads += 1,
        }
        // Any response moves the session on, whatever the read's mode.
        if at.ts > session.ts {
            self.clients[c].session = at;
        }
        self.mode_reads.push(ModeRead {
            pk: pk.clone(),
            index: at.index,
            version: rec.as_ref().map(|r| r.version),
            mode,
        });
        self.history.push(linearize::Op {
            call,
            ret: Some(ret),
            input: Req::Read(pk),
            output: Some(Seen::Read(rec.map(|r| (r.version, r.value)))),
        });
    }

    fn new_request(&mut self) -> Req {
        let rng = &mut self.rng;
        let pk = Tuple(vec![Component::U64(rng.range(0, 5))]);
        if rng.chance(2, 5) {
            return Req::Read(pk);
        }
        if rng.chance(1, 4) {
            // A transfer between two records, guarded by conditions on
            // them or others, sometimes by unique key: all or nothing.
            let key = |rng: &mut SimRng| Tuple(vec![Component::U64(rng.range(0, 5))]);
            let conditions = (0..rng.below(3))
                .map(|_| TxnCondition {
                    keyspace: KS.into(),
                    target: if rng.chance(1, 4) {
                        Target::Unique {
                            index: UNIQ.into(),
                            key: Tuple(vec![Component::U64(rng.range(0, 4))]),
                        }
                    } else {
                        Target::Pk(key(rng))
                    },
                    cond: match rng.below(3) {
                        0 => Condition::Exists,
                        1 => Condition::NotExists,
                        _ => version_or_value(rng),
                    },
                })
                .collect();
            if rng.chance(1, 3) {
                // A transfer by atomic add (R-API-7): no read, no version
                // condition; it aborts if the debit would go below zero
                // (a missing record counts as zero) or either record holds
                // a value that is not a number, as a put leaves it.
                let amount = rng.range(1, 6) as i64;
                let (from, to) = (key(rng), key(rng));
                return Req::Txn(Txn {
                    conditions: Vec::new(),
                    ops: vec![
                        WriteOp::Add {
                            keyspace: KS.into(),
                            pk: from,
                            delta: -amount,
                            min: Some(0),
                            max: None,
                            cond: None,
                            ttl_ms: None,
                        },
                        WriteOp::Add {
                            keyspace: KS.into(),
                            pk: to,
                            delta: amount,
                            min: None,
                            max: None,
                            cond: None,
                            ttl_ms: None,
                        },
                    ],
                });
            }
            let ops = (0..rng.range(1, 4))
                .map(|_| {
                    let pk = key(rng);
                    if rng.chance(1, 5) {
                        WriteOp::Add {
                            keyspace: KS.into(),
                            pk,
                            delta: 3,
                            min: None,
                            max: None,
                            cond: None,
                            ttl_ms: None,
                        }
                    } else if rng.chance(1, 5) {
                        WriteOp::Delete {
                            keyspace: KS.into(),
                            pk,
                            cond: None,
                        }
                    } else {
                        let n = rng.below(20);
                        let mut value = rng.bytes(n);
                        value.extend_from_slice(&[0; TAG_LEN]);
                        WriteOp::Put {
                            keyspace: KS.into(),
                            pk,
                            value,
                            keys: rng.chance(1, 3).then(|| {
                                vec![IndexKey {
                                    index: UNIQ.into(),
                                    key: Tuple(vec![Component::U64(rng.range(0, 4))]),
                                }]
                            }),
                            cond: rng.chance(1, 4).then_some(Condition::Exists),
                            ttl_ms: None,
                        }
                    }
                })
                .collect();
            return Req::Txn(Txn { conditions, ops });
        }
        let cond = match rng.below(4) {
            0 => Some(Condition::NotExists),
            1 => Some(version_or_value(rng)),
            _ => None,
        };
        // Room for the attempt tag, added when the request is sent; or,
        // now and then, a number that adds can work on (R-API-7), which
        // goes untagged.
        let value = if rng.chance(1, 6) {
            encode_number(rng.range(0, 21) as i64 - 10).to_vec()
        } else {
            let vlen = rng.below(40);
            let mut value = rng.bytes(vlen);
            value.extend_from_slice(&[0; TAG_LEN]);
            value
        };
        Req::Write(if rng.chance(1, 5) {
            // Deposits and withdrawals, some bounded.
            let delta = rng.range(0, 11) as i64 - 5;
            let bounded = rng.chance(1, 2);
            WriteOp::Add {
                keyspace: KS.into(),
                pk,
                delta,
                min: bounded.then_some(0),
                max: bounded.then_some(20),
                cond,
                ttl_ms: None,
            }
        } else if rng.chance(1, 5) {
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
                ttl_ms: None,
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
                        // Retry it in the session, or give up.
                        self.tokens.remove(&token);
                        let give_up = self.now >= self.clients[c].invoked + GIVE_UP_MS;
                        if give_up
                            && let Some(req @ (Req::Write(_) | Req::Txn(_))) =
                                self.clients[c].req.take()
                        {
                            let attempts = std::mem::take(&mut self.clients[c].attempts);
                            self.unknown_attempts.insert(self.history.len(), attempts);
                            self.history.push(linearize::Op {
                                call: self.clients[c].invoked,
                                ret: None,
                                input: req,
                                output: None,
                            });
                        }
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
            let req = match self.clients[c].req.clone() {
                // A retry, after NotLeader or an unknown outcome: unchanged,
                // in the same place in the session.
                Some(r) => {
                    if matches!(r, Req::Write(_) | Req::Txn(_)) {
                        self.stats.retries += 1;
                    }
                    r
                }
                None => {
                    let mut r = self.new_request();
                    self.clients[c].invoked = self.now;
                    // Every request gets its own tag, kept by its retries.
                    let ops: Vec<&mut WriteOp> = match &mut r {
                        Req::Write(op) => vec![op],
                        Req::Txn(t) => t.ops.iter_mut().collect(),
                        Req::Read(_) => Vec::new(),
                    };
                    for op in ops {
                        if let WriteOp::Put { value, .. } = op
                            && value.len() != 8
                        {
                            value.truncate(value.len().saturating_sub(TAG_LEN));
                            value.extend_from_slice(&TAG.to_be_bytes());
                            value.extend_from_slice(&self.next_tag.to_be_bytes());
                            self.next_tag += 1;
                        }
                    }
                    let client = &mut self.clients[c];
                    client.origin = matches!(r, Req::Write(_) | Req::Txn(_)).then(|| {
                        client.next_seq += 1;
                        Origin {
                            shard: SHARD,
                            session: session_of(c),
                            seq: client.next_seq - 1,
                        }
                    });
                    r
                }
            };
            let node = self.clients[c].guess;
            let token = self.next_token;
            self.next_token += 1;
            self.clients[c].req = Some(req.clone());
            let origin = self.clients[c].origin;
            if !matches!(req, Req::Read(_)) {
                self.clients[c].attempts.push(token);
            }
            self.clients[c].state = ClientState::Waiting {
                token,
                node,
                deadline: self.now + 500,
            };
            let n = &mut self.nodes[(node - 1) as usize];
            let stalled = n.stalled(self.now);
            let local = n.local(self.now);
            let Some(r) = n.replica.as_mut() else {
                continue; // times out next step
            };
            match req {
                Req::Write(op) => {
                    self.tokens.insert(token, (c, n.batch.len()));
                    n.batch
                        .push((token, Prepared::new(BatchOp::Write(op), origin)));
                }
                Req::Txn(txn) => {
                    self.tokens.insert(token, (c, n.batch.len()));
                    n.batch
                        .push((token, Prepared::new(BatchOp::Txn(txn), origin)));
                }
                Req::Read(pk) => {
                    // Half the reads try the gate first, as the server's
                    // request tasks do. It needs nothing from the replica's
                    // thread, so it serves even while that thread stalls.
                    // Most finish on a later step, as a read the scheduler
                    // delays would, so that `held` sees time pass, ticks,
                    // step-downs and transfers. Their own generator, so
                    // that seeds replay the rest of a run unchanged.
                    if self.gate_rng.chance(1, 2) {
                        let gate = r.read_gate();
                        if let Some(ticket) = gate.open(local) {
                            let rec = r.db().get(KS, &pk).expect("strong read");
                            let from = Snapshot::latest(r);
                            let due = self.now + self.gate_rng.range(0, 3 * TICK_MS);
                            if due > self.now {
                                self.gate_reads.push(GateRead {
                                    client: c,
                                    token,
                                    node,
                                    ticket,
                                    pk,
                                    rec,
                                    from,
                                    due,
                                });
                                continue;
                            }
                            if gate.held(ticket, local) {
                                self.stats.gate_reads += 1;
                                self.clients[c].req = None;
                                self.served_read(c, pk, rec, from);
                                continue;
                            }
                            self.stats.gate_refused += 1;
                        }
                    }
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
            let mut schema = false;
            let mut sessions = std::collections::BTreeSet::new();
            for (_, d) in self.log.values() {
                match ipb::Command::decode(&d[..]).ok().and_then(|c| c.cmd) {
                    Some(ipb::command::Cmd::CreateKeyspace(_)) => schema = true,
                    Some(ipb::command::Cmd::RegisterSession(r)) => {
                        sessions.insert(r.session);
                    }
                    _ => {}
                }
            }
            if schema && sessions.len() == CLIENTS {
                return;
            }
            self.now += 1;
            self.net.sort_by_key(|(t, s, _)| (*t, *s));
            while self.net.first().is_some_and(|(t, _, _)| *t <= self.now) {
                let (_, _, m) = self.net.remove(0);
                let to = m.to();
                if let Some(r) = self.nodes[(to - 1) as usize].replica.as_mut() {
                    match m {
                        NetMsg::Raft(m) => r.step(m),
                        NetMsg::Peer(m) => r.step_peer(m),
                    }
                    self.ready(to);
                }
            }
            self.run_log_writers();
            for id in 1..=NODES {
                let n = &mut self.nodes[(id - 1) as usize];
                if n.ticks_at(self.now) {
                    n.replica.as_mut().unwrap().tick();
                    self.ready(id);
                }
            }
            if self.now.is_multiple_of(50) {
                for id in 1..=NODES {
                    let r = self.nodes[(id - 1) as usize].replica.as_mut().unwrap();
                    if r.is_leader() && r.db().catalog().get(KS).is_err() {
                        r.propose(Proposal::CreateKeyspace(
                            0,
                            KS.into(),
                            vec![IndexDef::new(UNIQ, true)],
                            true,
                            String::new(),
                            // One group, the meta group: placed there.
                            1,
                        ));
                        self.ready(id);
                    } else if r.is_leader() {
                        // Each client's session (R-API-6).
                        for c in 0..CLIENTS {
                            r.propose(Proposal::RegisterSession(0, SHARD, session_of(c)));
                        }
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
    BTreeMap<(u64, usize), Result<TxnOutcome, Error>>,
) {
    let mut txn_results = BTreeMap::new();
    let mut model = Model::new();
    let mut results = BTreeMap::new();
    let mut history: BTreeMap<Tuple, Vec<(u64, Option<u64>)>> = BTreeMap::new();
    // A founded group starts after an empty snapshot at INIT_INDEX
    // (E-0113): nothing is applied there.
    for i in INIT_INDEX + 1..=upto {
        let (_, data) = log
            .get(&i)
            .unwrap_or_else(|| panic!("index {i} was never applied"));
        if data.is_empty() {
            continue;
        }
        let cmd = ipb::Command::decode(&data[..]).unwrap();
        match cmd.cmd.unwrap() {
            ipb::command::Cmd::Write(b) => {
                for (pos, op) in b.ops.into_iter().enumerate() {
                    let origin = wire::origin_from_pb(op.origin.clone()).unwrap();
                    let op = match wire::batch_op_from_pb(op).unwrap() {
                        BatchOp::Write(op) => op,
                        BatchOp::Txn(txn) => {
                            txn_results.insert((i, pos), model.apply_txn_from(origin, &txn));
                            for op in &txn.ops {
                                let (WriteOp::Put { pk, .. }
                                | WriteOp::Delete { pk, .. }
                                | WriteOp::Add { pk, .. }) = op
                                else {
                                    unreachable!("the simulation only puts, deletes and adds");
                                };
                                let v = model.get(KS, pk).unwrap().map(|r| r.version);
                                let h = history.entry(pk.clone()).or_default();
                                if h.last().map(|(_, v)| *v) != Some(v) {
                                    h.push((i, v));
                                }
                            }
                            continue;
                        }
                    };
                    let r = model.apply_from(origin, &op);
                    let (WriteOp::Put { pk, .. }
                    | WriteOp::Delete { pk, .. }
                    | WriteOp::Add { pk, .. }) = &op
                    else {
                        unreachable!("the simulation only puts, deletes and adds");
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
            ipb::command::Cmd::Txn(t) => {
                let txn = wire::txn_from_pb(t).unwrap();
                let origin = wire::origin_from_pb(cmd.origin).unwrap();
                txn_results.insert((i, 0), model.apply_txn_from(origin, &txn));
                for op in &txn.ops {
                    let (WriteOp::Put { pk, .. }
                    | WriteOp::Delete { pk, .. }
                    | WriteOp::Add { pk, .. }) = op
                    else {
                        unreachable!("the simulation only puts, deletes and adds");
                    };
                    let v = model.get(KS, pk).unwrap().map(|r| r.version);
                    let h = history.entry(pk.clone()).or_default();
                    if h.last().map(|(_, v)| *v) != Some(v) {
                        h.push((i, v));
                    }
                }
            }
            // Moves only the commit timestamp, which the model has none of.
            ipb::command::Cmd::Advance(_)
            | ipb::command::Cmd::Nodes(_)
            | ipb::command::Cmd::Placement(_) => {}
            ipb::command::Cmd::RegisterSession(r) => {
                model.register_session(r.shard, wire::session_from_pb(&r.session).unwrap());
            }
            ipb::command::Cmd::CreateIndex(_)
            | ipb::command::Cmd::InstallCatalog(_)
            | ipb::command::Cmd::Order(_)
            | ipb::command::Cmd::Send(_)
            | ipb::command::Cmd::Give(_)
            | ipb::command::Cmd::Take(_)
            | ipb::command::Cmd::Moved(_) => {
                unreachable!("not used here")
            }
        }
    }
    (model, results, history, txn_results)
}

/// The history with each unknown outcome settled as a retry with an
/// idempotency key would settle it (TODO T-011): a request whose client
/// never learned its outcome is dropped if it never took effect, and
/// otherwise gets the result it had. The simulator noted where each request
/// was proposed; by Raft's log matching its entry is in the agreed log
/// exactly if the log holds the same term at that index, and replaying the
/// log gives its result. Its return time stays unknown, so the checker
/// still has to find where it fits. Without this, every timed-out write
/// stays a candidate for the whole run and the search cannot finish.
fn resolve_unknown(
    sim: &Sim,
    upto: u64,
    results: &BTreeMap<(u64, usize), Result<WriteOutcome, Error>>,
    txn_results: &BTreeMap<(u64, usize), Result<TxnOutcome, Error>>,
) -> Vec<linearize::Op<Req, Seen>> {
    let mut out = Vec::with_capacity(sim.history.len());
    for (i, o) in sim.history.iter().enumerate() {
        if o.ret.is_some() {
            out.push(o.clone());
            continue;
        }
        // Any attempt in the agreed log gives the request's result: a
        // later one gets the first one's reply (R-API-6).
        let Some(&(index, _, pos)) = sim.unknown_attempts[&i]
            .iter()
            .filter_map(|t| sim.proposed.get(t))
            .find(|&&(index, term, _)| {
                index <= upto && sim.log.get(&index).is_some_and(|(t, _)| *t == term)
            })
        else {
            continue;
        };
        let seen = match &o.input {
            Req::Write(_) => {
                Seen::Write(results[&(index, pos)].clone().map_err(|e| discriminant(&e)))
            }
            Req::Txn(_) => Seen::Txn(txn_seen(&txn_results[&(index, pos)])),
            Req::Read(_) => unreachable!("reads have no unknown outcomes"),
        };
        out.push(linearize::Op {
            output: Some(seen),
            ..o.clone()
        });
    }
    out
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

/// `modes`: with reads in every mode (R-CONS-3), not only strong ones.
fn run(seed: u64, ms: u64, modes: bool) -> Stats {
    let mut sim = Sim::new(seed);
    sim.modes = modes;
    sim.membership = seed % 2 == 1;
    sim.removes = seed % 6 == 1;
    sim.create_schema();
    let end = sim.now + ms;
    while sim.now < end {
        sim.step();
    }
    // Heal everything and let the group converge. A removal decided late
    // reaches every node now: nodes learn of it in `inject_faults`, which
    // no longer runs.
    sim.faults = false;
    sim.isolated = None;
    if sim.removed_any() {
        for r in &mut sim.removed {
            r.insert(REMOVED);
        }
    }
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
    let (model, results, history, txn_results) = replay(&sim.log, upto);
    // Each replica's change feed matches its records, snapshots and
    // restarts included (R-CDC-1).
    for (i, n) in sim.nodes.iter().enumerate() {
        if let Err(e) = n.replica.as_ref().unwrap().db().check_changes() {
            panic!("{ctx}: node {}: {e}", i + 1);
        }
    }
    // NotLeader promises the attempt was not executed (R-API-5): its entry,
    // if it was appended at all, is not in the agreed log.
    for t in &sim.rejected {
        if let Some(&(index, term, _)) = sim.proposed.get(t) {
            assert!(
                sim.log.get(&index).is_none_or(|(lt, _)| *lt != term),
                "{ctx}: an attempt answered NotLeader is at index {index} of the agreed log"
            );
        }
    }
    // Exactly, current versions of failed conditions included (R-TXN-8).
    for ((i, pos), outcome) in &sim.txn_acks {
        assert!(
            *i <= upto && *i > 0,
            "{ctx}: transaction acked at index {i} is not in the final log"
        );
        let want = &txn_results[&(*i, *pos)];
        assert!(
            want.as_ref() == Ok(outcome),
            "{ctx}: transaction at {i} acked {outcome:?}, model says {want:?}"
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
    // Whichever replica served it, a read in another mode is the state at
    // its snapshot's log index, exactly.
    for r in &sim.mode_reads {
        let h = history.get(&r.pk).map(|v| v.as_slice()).unwrap_or(&[]);
        assert_eq!(
            r.version,
            version_at(h, r.index),
            "{ctx}: {} read of {:?} at index {} (history {h:?})",
            r.mode,
            r.pk,
            r.index
        );
    }
    // Linearizability, from the clients' view alone (R-VER-3).
    let mut init = Model::new();
    init.create_keyspace(KS, &[IndexDef::new(UNIQ, true)])
        .expect("schema");
    let history = resolve_unknown(&sim, upto, &results, &txn_results);
    match linearize::check(&Spec, SpecState::new(init), &history, 2_000_000) {
        linearize::Verdict::Linearizable => sim.stats.linearized += 1,
        linearize::Verdict::Unknown => sim.stats.undecided += 1,
        linearize::Verdict::Violation { stuck } => {
            let ops: Vec<_> = stuck.iter().map(|&i| &history[i]).collect();
            panic!(
                "{ctx}: not linearizable ({} operations); no order can place any of these next: {ops:#?}",
                history.len()
            );
        }
    }
    let in_log = |t: &Token| {
        sim.proposed.get(t).is_some_and(|&(index, term, _)| {
            index <= upto && sim.log.get(&index).is_some_and(|(lt, _)| *lt == term)
        })
    };
    sim.stats.deduplicated = sim
        .retried
        .iter()
        .filter(|a| a.iter().filter(|t| in_log(t)).count() > 1)
        .count() as u64;
    // Convergence: every replica holds the model's state, and every node's
    // replica now, and only those, are the group's voters.
    // A removed node is in neither, and holds whatever it last had.
    let gone = |id: u64| sim.removed_any() && slot_of(id) == REMOVED;
    let mut ids: Vec<u64> = sim
        .nodes
        .iter()
        .map(|n| n.id)
        .filter(|&id| !gone(id))
        .collect();
    ids.sort_unstable();
    for (i, n) in sim.nodes.iter().enumerate() {
        if gone(n.id) {
            continue;
        }
        let r = n.replica.as_ref().unwrap();
        assert_eq!(
            r.conf(),
            (ids.clone(), Vec::new()),
            "{ctx}: node {} sees other members",
            i + 1
        );
        assert_eq!(r.applied(), upto, "{ctx}: node {} did not catch up", i + 1);
        assert_eq!(
            r.db().sessions(),
            model.session_count(),
            "{ctx}: node {} has other sessions",
            i + 1
        );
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

// spec: R-VER-2, R-VER-3, R-HA-1, R-HA-2, R-HA-3, R-CONS-1, R-STOR-3, R-TXN-1, R-TXN-3, R-API-5, R-API-6, R-REPL-4
#[test]
fn replicated_group_is_consistent_under_faults() {
    let mut total = Stats::default();
    for seed in seeds(16) {
        let s = run(seed, 20_000, false);
        total.crashes += s.crashes;
        total.wipes += s.wipes;
        total.conf_changes += s.conf_changes;
        total.removals += s.removals;
        total.removals_done += s.removals_done;
        total.partitions += s.partitions;
        total.writes_acked += s.writes_acked;
        total.reads_ok += s.reads_ok;
        total.gate_reads += s.gate_reads;
        total.gate_refused += s.gate_refused;
        total.not_leader += s.not_leader;
        total.timeouts += s.timeouts;
        total.snapshots += s.snapshots;
        total.snapshot_chunks += s.snapshot_chunks;
        total.snapshot_installs += s.snapshot_installs;
        total.stalls += s.stalls;
        total.transfers += s.transfers;
        total.applied_ahead += s.applied_ahead;
        total.slow_disks += s.slow_disks;
        total.process_crashes += s.process_crashes;
        total.forgetful_crashes += s.forgetful_crashes;
        total.forgotten += s.forgotten;
        total.linearized += s.linearized;
        total.undecided += s.undecided;
        total.txns_acked += s.txns_acked;
        total.txns_committed += s.txns_committed;
        total.retries += s.retries;
        total.deduplicated += s.deduplicated;
    }
    eprintln!("simulation: {total:?}");
    assert!(total.writes_acked > 0 && total.reads_ok > 0);
    assert!(
        total.gate_reads > 0,
        "no read was served through the read gate"
    );
    assert!(
        total.txns_committed > 0 && total.txns_committed < total.txns_acked,
        "transactions should both commit and abort"
    );
    assert!(
        total.deduplicated > 0,
        "no request had two attempts applied, so none was answered from a remembered reply"
    );
    // Every history must be decided: an undecided one checks nothing.
    assert_eq!(
        total.undecided, 0,
        "the linearizability checker ran out of budget"
    );
    assert!(
        total.applied_ahead > 0,
        "no entry was applied ahead of its own fsync"
    );
    if std::env::var("ZETA_SEED").is_err() {
        assert!(
            total.removals_done > 0,
            "no removed node left the group: {} removals",
            total.removals
        );
        assert!(
            total.wipes > 0 && total.conf_changes >= 2 * total.wipes,
            "wiped nodes should have rejoined: {} wipes, {} member changes",
            total.wipes,
            total.conf_changes
        );
        assert!(
            total.snapshot_installs > 0 && total.snapshot_chunks > 2 * total.snapshot_installs,
            "followers should catch up from snapshots fetched in several chunks"
        );
        // spec: R-STOR-3 (E-0185, E-0189)
        assert!(
            total.forgotten > 0,
            "no follower forgot entries it acknowledged: {} unclean stops with Ack::Memory",
            total.forgetful_crashes
        );
    }
}

/// The same with clients that also read in the other modes, from any replica,
/// while every node's timestamps follow its own drifting clock.
// spec: R-VER-2, R-VER-3, R-CONS-3, R-CONS-4, R-CONS-5, R-CONS-6
#[test]
fn reads_in_every_mode_are_consistent_under_faults() {
    let mut total = Stats::default();
    for seed in seeds(8) {
        let s = run(seed, 20_000, true);
        total.session_reads += s.session_reads;
        total.bounded_reads += s.bounded_reads;
        total.as_of_reads += s.as_of_reads;
        total.follower_reads += s.follower_reads;
        total.old_reads += s.old_reads;
        total.to_leader += s.to_leader;
        total.snapshot_installs += s.snapshot_installs;
        total.undecided += s.undecided;
    }
    eprintln!("read modes: {total:?}");
    assert_eq!(
        total.undecided, 0,
        "the linearizability checker ran out of budget"
    );
    assert!(
        total.session_reads > 0 && total.bounded_reads > 0 && total.as_of_reads > 0,
        "every mode should be served"
    );
    assert!(
        total.follower_reads > 0 && total.old_reads > 0 && total.to_leader > 0,
        "followers should serve reads, some of an older state, and be too far behind for others"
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
    let mut gate_served = 0;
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
                        Prepared::new(
                            BatchOp::Write(WriteOp::Put {
                                keyspace: KS.into(),
                                pk: pk.clone(),
                                value: vec![1],
                                keys: None,
                                cond: None,
                                ttl_ms: None,
                            }),
                            None,
                        ),
                    )]));
                    sim.ready(new);
                }
                continue;
            }
            // A write is acknowledged on the new leader. Its read gate
            // needs nothing from the old leader's thread, so it is tried
            // at once, stalled or not: it must refuse, or see the write.
            {
                let o = sim.nodes[(old - 1) as usize].replica.as_ref().unwrap();
                let gate = o.read_gate();
                if let Some(ticket) = gate.open(sim.now) {
                    let got = o.db().get(KS, &pk).unwrap().map(|r| r.version);
                    if gate.held(ticket, sim.now) {
                        gate_served += 1;
                        assert_eq!(
                            got, acked,
                            "seed {seed} (stall {stall} ms): stale read through the old leader's gate"
                        );
                    }
                }
            }
            // Read on the old one through its thread, once it runs again.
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
    eprintln!("reads served by the isolated leader: {served}, through its gate: {gate_served}");
}

/// `Ack::Memory` (E-0185, E-0189): a write is committed by the leader
/// and one follower, whose process stops before its log writer has
/// written it, and so forgets it.
/// - With the leader then cut off before the follower catches up, the
///   forgetful follower must not help the third replica, which never had
///   the write, elect a leader without it; once the old leader is back,
///   the write must survive. Without the recovery rule, it is lost.
/// - With the leader staying, the follower must catch up from it. Without
///   the leader's resend, it never does; without the heartbeat clamp, it
///   takes the leader's commit index for a corrupt log.
// spec: R-STOR-3, R-HA-1, R-VER-6
#[test]
fn a_forgetful_follower_neither_loses_a_write_nor_stalls() {
    for cut_leader in [true, false] {
        crash_after_a_write(cut_leader);
    }
}

fn crash_after_a_write(cut_leader: bool) {
    use zeta_replica::log::LogWriter as _;
    let (mut lost, mut ran) = (0, 0);
    let seeds = match std::env::var("ZETA_SEED") {
        Ok(_) => seeds(1),
        Err(_) => (seed_base()..seed_base() + 64 * scale())
            .filter(|&s| acks_memory(s))
            // The follower catches up from a snapshot, and no entries follow
            // (E-0257).
            .chain([20_933_737_001_017, 675_167_468_000_641])
            .collect(),
    };
    for seed in seeds {
        assert!(acks_memory(seed), "seed {seed} does not run Ack::Memory");
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.clients_on = false;
        sim.create_schema();
        let leader = |sim: &Sim| {
            (1..=NODES).find(|id| {
                sim.nodes[(*id - 1) as usize]
                    .replica
                    .as_ref()
                    .is_some_and(|r| r.is_leader())
            })
        };
        let mut l = None;
        for _ in 0..5000 {
            sim.step();
            l = leader(&sim);
            if l.is_some() {
                break;
            }
        }
        let l = l.unwrap_or_else(|| panic!("seed {seed}: no leader"));
        let (a, b) = match l {
            1 => (2, 3),
            2 => (3, 1),
            _ => (1, 2),
        };
        // Only the leader and `a` take the write, which `a` acknowledges
        // but does not write.
        sim.isolated = Some((b, u64::MAX));
        if let Some(w) = &sim.nodes[(a - 1) as usize].writer {
            w.hold_writes
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let pk = Tuple(vec![Component::U64(7)]);
        let mut index = None;
        for i in 0..5000 {
            sim.step();
            let Some(r) = sim.nodes[(l - 1) as usize].replica.as_mut() else {
                break;
            };
            if !r.is_leader() {
                break;
            }
            if r.db().get(KS, &pk).ok().flatten().is_some() {
                index = Some(r.applied());
                break;
            }
            if i % 50 == 0 {
                r.propose(Proposal::Write(vec![(
                    u64::MAX,
                    Prepared::new(
                        BatchOp::Write(WriteOp::Put {
                            keyspace: KS.into(),
                            pk: pk.clone(),
                            value: vec![1],
                            keys: None,
                            cond: None,
                            ttl_ms: None,
                        }),
                        None,
                    ),
                )]));
                sim.ready(l);
            }
        }
        let Some(index) = index else { continue };
        ran += 1;
        // The leader's own copy is on disk; `a`'s is only in its process's
        // memory when the process dies.
        if let Some(w) = &sim.nodes[(l - 1) as usize].writer {
            w.wait_all().unwrap();
        }
        {
            let n = &mut sim.nodes[(a - 1) as usize];
            n.replica = None;
            n.writer = None;
            n.batch.clear();
            n.deferred_reads.clear();
            n.stalled_until = 0;
            n.missed_ticks = 0;
            n.forgetful = true;
            n.restart_at = sim.now + 20;
        }
        // Now `b` is back and, if `cut_leader`, the leader is cut off for
        // less than the recovery fallback.
        sim.isolated = cut_leader.then_some((l, sim.now + 5 * 10 * TICK_MS));
        let mut checked = false;
        for _ in 0..20_000 {
            sim.step();
            // Faults are off, so nothing else heals the partition.
            if sim.isolated.is_some_and(|(_, until)| sim.now >= until) {
                sim.isolated = None;
            }
            if !checked && let Some(r) = sim.nodes[(a - 1) as usize].replica.as_ref() {
                checked = true;
                lost += u64::from(r.last_index() < index);
            }
            let caught_up = |id: u64| {
                sim.nodes[(id - 1) as usize]
                    .replica
                    .as_ref()
                    .is_some_and(|r| r.applied() >= index && !r.recovering())
            };
            if sim.isolated.is_none()
                && let Some(n) = leader(&sim)
                && caught_up(n)
                && (cut_leader || caught_up(a))
            {
                break;
            }
        }
        let n = leader(&sim).unwrap_or_else(|| panic!("seed {seed}: no leader at the end"));
        if !cut_leader {
            assert_eq!(n, l, "seed {seed}: the leader changed");
            let r = sim.nodes[(a - 1) as usize].replica.as_ref().unwrap();
            assert!(
                r.applied() >= index && !r.recovering(),
                "seed {seed}: the forgetful follower never caught up (applied {}, index {index})",
                r.applied()
            );
        }
        let r = sim.nodes[(n - 1) as usize].replica.as_ref().unwrap();
        assert!(
            r.db().get(KS, &pk).unwrap().is_some(),
            "seed {seed}: the committed write at index {index} was lost (leader {n})"
        );
    }
    eprintln!("leader cut off: {cut_leader}; ran {ran}, the follower forgot the write in {lost}");
    if std::env::var("ZETA_SEED").is_err() {
        assert!(lost > 0, "no forgetful follower forgot the write");
    }
}

/// `Ack::Memory`: a node back from an unclean stop hears its leader, which
/// then dies for good before it has confirmed the node's log. The two voters
/// left must elect a leader: once, the node waited for the dead one forever,
/// and neither voted nor campaigned (E-0253).
// spec: R-HA-3, R-STOR-3, R-VER-6
#[test]
fn a_recovering_node_gives_up_on_a_leader_that_died() {
    let seeds = match std::env::var("ZETA_SEED") {
        Ok(_) => seeds(1),
        Err(_) => (seed_base()..seed_base() + 64 * scale())
            .filter(|&s| acks_memory(s))
            .collect(),
    };
    let mut ran = 0;
    for seed in seeds {
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.create_schema();
        let leader = |sim: &Sim| {
            (1..=NODES).find(|id| {
                let r = sim.nodes[(*id - 1) as usize].replica.as_ref();
                r.is_some_and(|r| r.is_leader())
            })
        };
        // Clients write on, so that the leader is ahead of the node.
        for _ in 0..3000 {
            sim.step();
        }
        let l = leader(&sim).unwrap_or_else(|| panic!("seed {seed}: no leader"));
        let a = l % NODES + 1;
        {
            let n = &mut sim.nodes[(a - 1) as usize];
            n.replica = None;
            n.writer = None;
            n.batch.clear();
            n.deferred_reads.clear();
            n.stalled_until = 0;
            n.missed_ticks = 0;
            n.forgetful = true;
            n.restart_at = sim.now + 20;
        }
        let mut heard = false;
        for _ in 0..2000 {
            sim.step();
            let r = sim.nodes[(a - 1) as usize].replica.as_ref();
            if r.is_some_and(|r| r.leader_id() != 0) {
                heard = true;
                break;
            }
        }
        assert!(heard, "seed {seed}: never heard its leader");
        let r = sim.nodes[(l - 1) as usize].replica.as_ref().unwrap();
        let committed = r.committed();
        let b = 6 - a - l;
        let r = sim.nodes[(b - 1) as usize].replica.as_ref().unwrap();
        if r.last_index() < committed {
            continue; // only the leader and the node had it: it may be lost
        }
        // Nothing it sent arrives any more either.
        sim.isolated = Some((l, u64::MAX));
        let n = &mut sim.nodes[(l - 1) as usize];
        (n.replica, n.writer) = (None, None);
        n.batch.clear();
        n.deferred_reads.clear();
        n.restart_at = u64::MAX;
        // The node takes in what it heard on its next tick.
        for _ in 0..2 * TICK_MS {
            sim.step();
        }
        let r = sim.nodes[(a - 1) as usize].replica.as_ref();
        if !r.is_some_and(|r| r.recovering()) {
            continue; // confirmed by the first message
        }
        ran += 1;
        // Ten election timeouts to give up, and some elections.
        let until = sim.now + 30 * 10 * TICK_MS;
        let mut gave_up = false;
        while sim.now < until && leader(&sim).is_none() {
            sim.step();
            let r = sim.nodes[(a - 1) as usize].replica.as_ref();
            if let Some(r) = r.filter(|r| !gave_up && !r.recovering()) {
                gave_up = true;
                // It votes, but has not got back what it forgot: the fault
                // gates must go on treating it so.
                assert!(r.lacking(), "seed {seed}: taken for recovered");
            }
        }
        assert!(leader(&sim).is_some(), "seed {seed}: no leader came");
    }
    eprintln!("the leader died unheard in {ran}");
    if std::env::var("ZETA_SEED").is_err() {
        assert!(ran > 0, "every node was confirmed at once");
    }
}

/// Regression (E-0186): a voter elected with its own removal in its log,
/// not yet applied: here the leader hands over to it right after
/// proposing the removal (a crash of the leader just after committing it
/// does the same). Applying the removal as leader must not stop it
/// (raft-rs keeps it leader, then panics); it steps down, and the others
/// elect a leader of their own.
// spec: R-REPL-4, R-VER-6
#[test]
fn a_leader_that_applies_its_own_removal_steps_down() {
    let (mut led, mut ran) = (0, 0);
    let seeds = match std::env::var("ZETA_SEED") {
        Ok(_) => seeds(1),
        Err(_) => (0..48 * scale()).filter(|&s| !acks_memory(s)).collect(),
    };
    for seed in seeds {
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.clients_on = false;
        sim.create_schema();
        let leader = |sim: &Sim| {
            (1..=NODES).find(|id| {
                sim.nodes[(*id - 1) as usize]
                    .replica
                    .as_ref()
                    .is_some_and(|r| r.is_leader())
            })
        };
        let voter = |sim: &Sim, of: u64, id: u64| {
            sim.nodes[(of - 1) as usize]
                .replica
                .as_ref()
                .is_some_and(|r| r.conf().0.contains(&id))
        };
        let mut l = None;
        for _ in 0..5000 {
            sim.step();
            l = leader(&sim);
            if l.is_some() {
                break;
            }
        }
        let l = l.unwrap_or_else(|| panic!("seed {seed}: no leader"));
        let x = if l == 1 { 2 } else { 1 };
        // The leader asks the others first whether they are there.
        let asked = (0..2_000).any(|_| {
            sim.step();
            let r = sim.nodes[(l - 1) as usize].replica.as_mut();
            r.is_some_and(|r| r.propose_conf_change(MemberChange::Remove(x), 0))
        });
        assert!(asked, "seed {seed}: the removal is never proposed");
        let r = sim.nodes[(l - 1) as usize].replica.as_mut().unwrap();
        r.transfer_leader(x);
        sim.ready(l);
        ran += 1;
        let mut x_led = false;
        for _ in 0..20_000 {
            sim.step();
            if let Some(n) = leader(&sim) {
                x_led |= n == x && voter(&sim, x, x);
                if n != x && !voter(&sim, n, x) && !voter(&sim, x, x) {
                    break;
                }
            }
        }
        led += u64::from(x_led);
        let n = leader(&sim).unwrap_or_else(|| panic!("seed {seed}: no leader at the end"));
        assert_ne!(n, x, "seed {seed}: the removed voter still leads");
    }
    eprintln!("ran {ran}, the removed voter was elected in {led}");
    if std::env::var("ZETA_SEED").is_err() {
        assert!(led > 0, "no removed voter was ever elected");
    }
}

/// A leader paces writes by the storage of the followers a commit waits for:
/// with three nodes the healthier of the two. Nobody else does, and it does not
/// guess when it knows too little. A follower that does not answer counts for
/// nothing, even if its node reports: that may be its successor's (E-0114).
// spec: R-LAT-4
#[test]
fn the_leader_paces_by_its_quorums_storage_debt() {
    let debt = |l0_runs| Debt {
        l0_runs,
        ..Default::default()
    };
    for seed in seeds(8) {
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.clients_on = false;
        sim.create_schema();
        let replica = |sim: &Sim, id: u64, known: &BTreeMap<u64, Debt>| {
            let r = sim.nodes[(id - 1) as usize].replica.as_ref().unwrap();
            let paces_by = r.quorum_debt(|id| known.get(&id).copied());
            (r.is_leader(), paces_by)
        };
        let nobody = BTreeMap::new();
        let mut leader = None;
        for _ in 0..2000 {
            sim.step();
            leader = (1..=NODES).find(|id| replica(&sim, *id, &nobody).0);
            if leader.is_some() {
                break;
            }
        }
        let l = leader.unwrap_or_else(|| panic!("seed {seed}: no leader"));
        let others: Vec<u64> = (1..=NODES).filter(|id| *id != l).collect();
        // Until both have answered it.
        for _ in 0..200 {
            sim.step();
        }
        assert!(replica(&sim, l, &nobody).0, "seed {seed}: it stepped down");
        // The leader's own does not count here.
        let mut known = BTreeMap::from([(l, debt(99))]);
        assert_eq!(replica(&sim, l, &known).1, None, "seed {seed}");
        known.insert(others[0], debt(40));
        assert_eq!(replica(&sim, l, &known).1, Some(debt(40)), "seed {seed}");
        known.insert(others[1], debt(3));
        assert_eq!(replica(&sim, l, &known).1, Some(debt(3)), "seed {seed}");
        for &id in &others {
            let paces_by = replica(&sim, id, &known).1;
            assert_eq!(paces_by, None, "seed {seed}: a follower paces");
        }
        // The healthier of the two is lost, and its node still reports.
        sim.isolated = Some((others[1], u64::MAX));
        for _ in 0..2000 {
            sim.step();
            if replica(&sim, l, &known).1 != Some(debt(3)) {
                break;
            }
        }
        let paces_by = replica(&sim, l, &known);
        assert_eq!(paces_by, (true, Some(debt(40))), "seed {seed}");
        sim.isolated = None;
        // Cut off, it steps down, and then paces no more.
        sim.isolated = Some((l, u64::MAX));
        for _ in 0..2000 {
            sim.step();
            if !replica(&sim, l, &known).0 {
                break;
            }
        }
        let old = replica(&sim, l, &known);
        assert_eq!(old, (false, None), "seed {seed}: an old leader paces");
    }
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

/// The read gate (E-0104) opens only under the leader's lease and only
/// until the end given, stays closed on followers, and closes the moment a
/// leadership transfer starts, before its TimeoutNow can leave (its target
/// may win at once), whether this node or another asked for it: a ticket
/// taken before then no longer holds.
// spec: R-HA-2, R-HA-2a
#[test]
fn the_read_gate_closes_before_a_transfer() {
    for seed in seeds(20) {
        let mut sim = Sim::new(seed);
        sim.faults = false;
        sim.clients_on = false;
        sim.create_schema();
        let mut leader = None;
        for _ in 0..2000 {
            leader = (1..=NODES).find(|id| {
                let x = sim.nodes[(*id - 1) as usize].replica.as_ref().unwrap();
                x.is_leader() && x.has_lease()
            });
            if leader.is_some() {
                break;
            }
            sim.step();
        }
        let leader = leader.unwrap_or_else(|| panic!("seed {seed}: no lease"));
        let other = (1..=NODES).find(|id| *id != leader).unwrap();
        let f = sim.nodes[(other - 1) as usize].replica.as_ref().unwrap();
        f.publish_read_gate(1000);
        assert!(
            f.read_gate().open(10).is_none(),
            "seed {seed}: a follower's gate opened"
        );
        let x = sim.nodes[(leader - 1) as usize].replica.as_mut().unwrap();
        let gate = x.read_gate();
        x.publish_read_gate(1000);
        let ticket = gate
            .open(10)
            .unwrap_or_else(|| panic!("seed {seed}: closed under a lease"));
        assert!(gate.held(ticket, 999), "seed {seed}: lost within the lease");
        assert!(gate.open(1000).is_none(), "seed {seed}: open past its end");
        if seed % 2 == 1 {
            // A transfer another node asks for: the gate closes as the
            // request is stepped, before any ready sends its TimeoutNow.
            let mut m = Message::default();
            m.set_msg_type(zeta_replica::raft::prelude::MessageType::MsgTransferLeader);
            m.from = other;
            m.to = leader;
            x.step(m);
        } else {
            x.transfer_leader(other);
        }
        assert!(gate.open(10).is_none(), "seed {seed}: open in a transfer");
        assert!(
            !gate.held(ticket, 10),
            "seed {seed}: held across a transfer"
        );
        x.publish_read_gate(1000);
        assert!(
            gate.open(10).is_none(),
            "seed {seed}: reopened in the transfer's term"
        );
    }
}

/// A group of one voter and one learner, as a group has while a second
/// replica is added to its only one. The voter's own vote elects it, before
/// its new term is durable. If it sends entries of that term and then
/// crashes, it leads the same term again, puts other entries at the same
/// indexes, and the learner keeps the first ones: nothing in Raft notices
/// (raft-rs issue 613). Here the voter's disk is slow and it crashes often,
/// most of all just after an election; both must apply the same entries.
///
/// Only with [`zeta_replica::Ack::Disk`]: with `Ack::Memory`, a lone voter
/// that stops uncleanly may lose what it committed.
// spec: R-REPL-5, R-VER-6
#[test]
fn a_lone_voter_and_its_learner_apply_the_same_entries() {
    let (mut forgot, mut caught_up) = (0, 0);
    for seed in seeds(40) {
        let (f, c) = lone_voter_run(seed);
        forgot += f;
        caught_up += c;
    }
    eprintln!("{forgot} terms forgotten in crashes, {caught_up} entries applied by the learner");
    if std::env::var("ZETA_SEED").is_err() {
        assert!(forgot > 0, "no voter ever forgot a term it led");
        assert!(caught_up > 0, "the learner never applied anything");
    }
}

/// How often the voter crashed as leader of a term that its log did not
/// hold afterwards, and how many entries the learner applied.
fn lone_voter_run(seed: u64) -> (u64, u64) {
    const STEPS: u64 = 6_000;
    let mut rng = SimRng::new(seed);
    let mut disks = [SimVfs::new(), SimVfs::new()];
    // Nothing here depends on the time of day.
    let wall = Arc::new(AtomicU64::new(0));
    let open = |i: usize, disk: &SimVfs, seed: u64| {
        let mut cfg = config(i as u64 + 1, seed, zeta_replica::Ack::Disk, &wall);
        cfg.members = Members {
            voters: vec![1],
            learners: vec![2],
        };
        let w = Arc::new(QueueWriter::default());
        let vfs = Arc::new(disk.clone());
        let r = Replica::open_with_writer(cfg, vfs.clone(), vfs, w.clone())
            .unwrap_or_else(|e| panic!("seed {seed}: open failed: {e}"));
        (r, w)
    };
    let mut nodes = [open(0, &disks[0], seed), open(1, &disks[1], seed)];
    let mut net: Vec<(u64, NetMsg)> = Vec::new();
    // What either applied at each index.
    let mut log: std::collections::BTreeMap<u64, (u64, Vec<u8>)> = Default::default();
    let (mut forgot, mut learned, mut token) = (0, 0, 0u64);
    let mut led_since = None;
    for now in 0..2 * STEPS {
        // The second half has no faults, so that both can catch up.
        let faults = now < STEPS;
        for i in 0..2 {
            // Mostly the voter, and mostly within a few steps of its
            // election, while the new term is still being written.
            let fresh = led_since.is_some_and(|t| now < t + 100);
            let crash = faults
                && match i {
                    0 if fresh => rng.chance(1, 60),
                    0 => rng.chance(1, 2_000),
                    _ => rng.chance(1, 1_000),
                };
            if crash {
                let led = nodes[i].0.is_leader().then(|| nodes[i].0.term());
                nodes[i].1.crash(&mut rng);
                disks[i] = disks[i].crash(&mut rng);
                nodes[i] = open(i, &disks[i], seed + now);
                forgot += u64::from(led.is_some_and(|t| nodes[i].0.term() < t));
                if i == 0 {
                    led_since = None;
                }
            }
            let (r, w) = &mut nodes[i];
            if now % TICK_MS == 0 {
                r.tick();
            }
            // The voter's disk is the slow one: the learner's answers must
            // reach it before its term is durable, or it has nothing to send.
            if !faults || i == 1 || rng.chance(1, 100) {
                w.run_one();
            }
            let due = |m: &(u64, NetMsg)| m.0 <= now && m.1.to() == i as u64 + 1;
            for (_, m) in net.extract_if(.., |m| due(m)) {
                match m {
                    NetMsg::Raft(m) => r.step(m),
                    NetMsg::Peer(m) => r.step_peer(m),
                }
            }
            if i == 0 && r.is_leader() && faults && rng.chance(1, 3) {
                token += 1;
                if token == 1 || r.db().catalog_version() == 0 {
                    r.propose(Proposal::CreateKeyspace(
                        token,
                        KS.into(),
                        vec![],
                        true,
                        String::new(),
                        1,
                    ));
                } else {
                    // No two writes are the same.
                    let op = BatchOp::Write(WriteOp::Put {
                        keyspace: KS.into(),
                        pk: Tuple(vec![Component::U64(token % 5)]),
                        value: token.to_le_bytes().to_vec(),
                        keys: None,
                        cond: None,
                        ttl_ms: None,
                    });
                    r.propose(Proposal::Write(vec![(token, Prepared::new(op, None))]));
                }
            }
            let mut early = Vec::new();
            r.handle_ready_with(Some(&mut |m| early.extend(m)), None)
                .unwrap_or_else(|e| panic!("seed {seed}: storage error: {e}"));
            let out = r.take_output();
            for e in out.applied {
                learned += i as u64;
                let entry = (e.term, e.data);
                let first = log.entry(e.index).or_insert_with(|| entry.clone());
                assert_eq!(
                    *first,
                    entry,
                    "seed {seed}: node {} applied another entry at {}",
                    i + 1,
                    e.index
                );
            }
            let raft = early.into_iter().chain(out.messages).map(NetMsg::Raft);
            for m in raft.chain(out.peer_messages.into_iter().map(NetMsg::Peer)) {
                if !faults || !rng.chance(1, 100) {
                    net.push((now + rng.range(1, 4), m));
                }
            }
            if i == 0 && r.is_leader() {
                led_since.get_or_insert(now);
            }
        }
    }
    let [(voter, _), (learner, _)] = &nodes;
    assert!(voter.is_leader(), "seed {seed}: no leader at the end");
    assert_eq!(
        voter.applied(),
        learner.applied(),
        "seed {seed}: the learner did not catch up"
    );
    for k in 0..5 {
        let pk = Tuple(vec![Component::U64(k)]);
        let value = |r: &Replica| r.db().get(KS, &pk).ok().flatten().map(|r| r.value);
        assert_eq!(value(voter), value(learner), "seed {seed}: key {k} differs");
    }
    (forgot, learned)
}
