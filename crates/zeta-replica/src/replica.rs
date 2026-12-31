//! One replica of a Raft group, with the state machine (`Db`) on top.
//!
//! The replica does no I/O except through its [`Vfs`] and takes time only as
//! `tick()` calls, so the cluster simulator can drive it deterministically
//! (SPEC R-EXEC-3, R-VER-2). Production runs it on one thread (see
//! `zeta-server`).
//!
//! Write path (E-0034):
//! 1. The leader proposes a batch of client operations as one log entry.
//! 2. Every replica appends entries to its [`RaftLog`] and fsyncs. That is
//!    the only fsync on the write path.
//! 3. Committed entries are applied to `Db` with unsynced commits, recording
//!    the applied index in the same commit.
//! 4. Every `checkpoint_bytes` of applied entries, `Db` makes everything
//!    durable and the log is compacted behind it.
//!
//! Reads (R-HA-2): a `strong` read is served by the leader once it has
//! applied up to the commit index at the time of the read, and only while it
//! holds a **lease** (E-0036):
//! - A lease is earned by a ReadIndex round (raft-rs `Safe` mode): a quorum
//!   acknowledged this leader after tick `s`. Each of those followers then
//!   refuses votes for `election_ticks` ticks (check-quorum), so no other
//!   leader can exist before `s + election_ticks`. The lease runs to
//!   `s + election_ticks - LEASE_MARGIN_TICKS`, assuming tick rates differ by
//!   less than the margin (each within 1% of real time, R-HA-2b).
//! - A replica that just started has forgotten which leader it acknowledged,
//!   so it refuses votes for its first `election_ticks` ticks.
//! - Ticks measure **real time**. If the node's thread stalls (a slow fsync,
//!   a checkpoint), the driver reports every tick period that passed
//!   ([`Replica::tick_elapsed`]) before handing the replica any input, so a
//!   stall can never stretch a lease.
//! - No lease in a term in which a leadership transfer was started: a
//!   delayed `TimeoutNow` lets its target win an election at once, even
//!   after the transfer was abandoned. A leader that stays after all begins
//!   a new term for one ([`Replica::balance`]).
//! - Without a valid lease a read waits for its own ReadIndex round, which
//!   is correct without any clock assumption. The leader renews the lease
//!   ahead of expiry, so reads normally take the local path.
//!
//! - Under a valid lease, the replica also opens its [`ReadGate`], so that
//!   reads on other threads are served without asking the replica's
//!   thread (E-0104). A write is acknowledged only once this leader applied
//!   it, so any state at least as new as an applied index that has reached
//!   the commit index of the lease's term holds every acknowledged write.
//!
//! raft-rs's own `LeaseBased` mode is NOT safe: a partitioned leader keeps
//! serving until its next check-quorum, up to a full election timeout after
//! a new leader is elected (see the regression test in `tests/sim.rs`).

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message as _;
use raft::prelude::MessageType;
use raft::prelude::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, ConfState, Entry,
    EntryType, Message,
};
use raft::{
    Config, GetEntriesContext, RawNode, ReadOnlyOption, SnapshotStatus, StateRole, Storage,
};
use zeta_core::catalog::KeyspaceDef;
use zeta_core::lsm::pace::Debt;
use zeta_core::rng::SimRng;
use zeta_core::vfs::Vfs;
use zeta_core::{
    BatchOp, BatchResult, CatalogInstall, Db, DbOptions, Error, IndexDef, Origin, PlacementChange,
    TxnOutcome, WriteOutcome,
};
use zeta_proto::{self as wire, ipb};

use crate::log::{INIT_INDEX, INIT_TERM, InlineWriter, LogWriter, RaftLog};
use crate::membership::Members;
use crate::order::{self, Ordered};
use crate::placement::ShardStep;

/// Identifies a client request across the replica boundary.
pub type Token = u64;

/// Internal tuning. Not configuration (R-K8S-4): tests shrink the sizes to
/// exercise checkpoints and compaction.
#[derive(Clone, Debug)]
pub struct Tuning {
    /// Ticks without a leader before a follower campaigns, at least. Each
    /// timeout is drawn from `[election_ticks, 2 * election_ticks)`.
    pub election_ticks: usize,
    pub heartbeat_ticks: usize,
    /// Checkpoint the state machine after this many bytes of applied entries.
    pub checkpoint_bytes: u64,
    /// Above this much retained log, compact to the checkpoint even if a
    /// follower still needs older entries (it will then need a snapshot).
    pub max_log_bytes: u64,
    pub segment_bytes: u64,
    /// Largest append message, in entry bytes.
    pub max_msg_bytes: u64,
    /// Bytes of entries per snapshot chunk (at least one entry).
    pub snapshot_chunk_bytes: usize,
    /// Most bytes of proposals not yet committed, per group; one is always
    /// let in.
    pub max_uncommitted_bytes: u64,
    /// Keys deleted per tick of a replica that left the node, at most.
    pub wipe_keys: usize,
}

impl Default for Tuning {
    fn default() -> Self {
        Tuning {
            election_ticks: 10,
            heartbeat_ticks: 2,
            checkpoint_bytes: 64 << 20,
            max_log_bytes: 1 << 30,
            segment_bytes: crate::log::SEGMENT_BYTES,
            max_msg_bytes: 4 << 20,
            snapshot_chunk_bytes: 1 << 20,
            max_uncommitted_bytes: 256 << 20,
            wipe_keys: 16 << 10,
        }
    }
}

fn conf_state(m: &Members) -> ConfState {
    ConfState::from((m.voters.clone(), m.learners.clone()))
}

#[derive(Clone, Debug)]
pub struct ReplicaConfig {
    /// The replica's id when the group is created here, 0 if this node is
    /// to hold no replica of it. Afterwards its log says which one the node
    /// holds, or whether it was deleted, and this is ignored (E-0251).
    pub id: u64,
    /// The members, including this replica, when the group is created; none
    /// for a replica that joins it. Afterwards its log's configuration holds
    /// and this is ignored (E-0110).
    pub members: Members,
    pub db: DbOptions,
    pub tuning: Tuning,
    /// Seed for election timeouts (deterministic under simulation).
    pub seed: u64,
    /// Report every applied entry in [`Output::applied`] (for checkers).
    pub record_applied: bool,
    /// The node's clock, shared by its groups (R-TXN-7).
    pub hlc: Arc<zeta_core::hlc::Hlc>,
    pub ack: Ack,
}

/// What a write waits for before it is acknowledged: when a replica
/// counts its log entry as held (R-STOR-3, E-0185, E-0187,
/// proposals/durability-modes.md).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Ack {
    /// Once its log entry is fsynced: a majority holds every acknowledged
    /// write on stable storage (R-HA-1).
    #[default]
    Disk,
    /// Once its log entry is in this process's memory, handed to the log
    /// writer, which writes and fsyncs it as soon as it can (E-0189). A
    /// majority of processes stopping uncleanly before their writer catches
    /// up loses those writes. Raft's term and vote are still fsynced
    /// before they count.
    Memory {
        /// The log was not closed cleanly when it was last open: it may
        /// lack entries this replica acknowledged. Until it holds them
        /// again it neither votes nor campaigns, or it could help elect a
        /// leader without them.
        forgetful: bool,
    },
}

/// A change to a group's members, one at a time
/// ([`Replica::propose_conf_change`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberChange {
    AddLearner(u64),
    Promote(u64),
    Remove(u64),
    /// Make this learner a voter in the place of that voter, in one step.
    Swap(u64, u64),
    /// The same, but the voter stays as a learner: they change places.
    Exchange(u64, u64),
    /// No change of the members: the configuration only records which version
    /// of the group's placement it follows.
    Record,
}

pub enum Proposal {
    /// Writes and transactions, in one log entry, each with its place in a
    /// client session if sent in one (R-API-6). Each succeeds or fails on
    /// its own; a transaction is all or nothing (R-TXN-1, R-TXN-3).
    Write(Vec<(Token, Prepared)>),
    /// A keyspace, in the meta group: name, indexes, whether it keeps a change feed,
    /// the region it is to be led in, if it matters (R-PART-9), and the
    /// cluster's group count to place it in (R-PART-6).
    CreateKeyspace(Token, String, Vec<IndexDef>, bool, String, u32),
    CreateIndex(Token, String, IndexDef),
    /// Register a client session of a shard (R-API-6); answered with
    /// `Reply::Ok`.
    RegisterSession(Token, u32, u128),
    /// In the meta group: change the table of nodes (R-REPL-4b); answered
    /// with `Reply::Ok`.
    Nodes(Token, zeta_core::NodeChange),
    /// In the meta group: this keyspace is to move to that group (R-PART-8).
    /// Answered with `Reply::Ok` once that is noted; the directory says when it
    /// is there.
    SendShard(Token, String, u32),
    /// Change the table of placements (R-PART-7); in the meta group.
    Placement(Token, PlacementChange),
}

/// A write or a transaction made ready for a log entry, with its place in
/// a client session if sent in one: already encoded as the entry holds it,
/// on whatever thread prepared it, so that the replica thread only joins
/// encodings (E-0095).
#[derive(Clone, Debug)]
pub struct Prepared {
    pub origin: Option<Origin>,
    pub op: BatchOp,
    encoded: Vec<u8>,
}

impl Prepared {
    pub fn new(op: BatchOp, origin: Option<Origin>) -> Prepared {
        let encoded = wire::batch_op_to_pb(&op, origin).encode_to_vec();
        Prepared {
            origin,
            op,
            encoded,
        }
    }
}

/// The ops of a proposed batch, kept until its entry is applied: the
/// leader applies them as they are instead of decoding its own entry.
struct Batch {
    ops: Vec<BatchOp>,
    origins: Vec<Option<Origin>>,
    /// The leader's stamp (R-TXN-10).
    ts: u64,
    /// The leader's change feed retention; 0 for the default (R-CDC-5).
    retention: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Write(WriteOutcome),
    Ok,
    Txn(TxnOutcome),
}

/// An applied log entry, reported when `record_applied` is set.
#[derive(Clone, Debug)]
pub struct AppliedEntry {
    pub index: u64,
    pub term: u64,
    pub data: Vec<u8>,
}

/// Takes the results of an entry's proposals out of the list: each one's token,
/// the log index it was applied at (0 if it was not applied), and the result.
pub type ReplySink<'a> = dyn FnMut(&mut Vec<(Token, u64, Result<Reply, Error>)>) + 'a;

/// Everything the replica wants done after a call.
#[derive(Default)]
pub struct Output {
    /// Raft messages to send to other replicas.
    pub messages: Vec<Message>,
    /// Results of proposals, with the log index they were applied at (0 if
    /// they were not applied).
    pub replies: Vec<(Token, u64, Result<Reply, Error>)>,
    /// Reads that may now run against the state machine (`Ok`), or must be
    /// refused (`Err`, safe to retry elsewhere).
    pub reads: Vec<(Token, Result<(), Error>)>,
    pub applied: Vec<AppliedEntry>,
    /// Snapshot fetch messages to send to other replicas.
    pub peer_messages: Vec<ipb::PeerMessage>,
    /// What the ordered group tells others and its clients.
    pub order: Vec<(order::To, order::Message)>,
    /// It gave a shard away, for which another group of this node may wait.
    pub gave: bool,
}

/// Election timeouts a leader holds a group before it hands the group to
/// one that is to lead it rather ([`Replica::balance`]).
const BALANCE_AFTER_ELECTIONS: u64 = 3;
/// What a Raft snapshot message carries: only a marker. The state itself is
/// fetched from the sender in chunks ([`Replica::step_peer`]).
const STREAMED_SNAPSHOT: &[u8] = b"zeta-streamed-snapshot-1";

/// What a snapshot's data says of its configuration, after the marker: the
/// index of the configuration change it reflects, which may be later than
/// the snapshot's own (E-0113), and the version of the group's placement it
/// follows (R-PART-7). `None` if the data is not ours.
fn snapshot_conf(data: &[u8]) -> Option<(u64, u64)> {
    let (index, placed) = data
        .strip_prefix(STREAMED_SNAPSHOT)?
        .split_first_chunk::<8>()?;
    Some((
        u64::from_le_bytes(*index),
        u64::from_le_bytes(placed.try_into().ok()?),
    ))
}
/// A fetch request unanswered for this many ticks is sent again, and a
/// fetch that made no progress in this many retries is abandoned (the
/// leader sends the snapshot message again).
const FETCH_RETRY_TICKS: u64 = 5;
const FETCH_MAX_RETRIES: u32 = 10;
/// A forgetful replica with [`Ack::Memory`] votes again after
/// this many election timeouts without hearing from a leader.
const RECOVERY_TICKS: u64 = 10;
/// How long a forgetful replica waits for its leader to say how far the
/// group has committed before it asks again.
const CATCH_UP_RETRY_TICKS: u64 = 2;

/// A state pinned for a snapshot is released after this many ticks with no
/// one fetching it.
const PIN_IDLE_TICKS: u64 = 100;

mod moves;

/// How far an idle group's last commit may fall behind its leader's clock
/// before the leader proposes an `Advance` entry, and how often it does
/// at most (R-TXN-10).
const ADVANCE_AFTER_MS: u64 = 1_000;
/// The same while followers want reads fresher than that
/// ([`Replica::want_fresh`], E-0154).
const ADVANCE_WANTED_MS: u64 = 200;
/// Snapshot chunks this replica serves per tick, at most (R-LAT-3): about
/// 8 MiB, 80 MB/s at the server's 100 ms tick. Requests beyond it wait for
/// the next tick, the latest one per peer.
const CHUNKS_PER_TICK: u32 = 8;

/// A snapshot being fetched in chunks.
struct Fetch {
    /// The Raft snapshot message, stepped into Raft once the state is here.
    msg: Message,
    stage: zeta_core::db::SnapshotStage,
    /// When the last request was sent, and retries since the last chunk.
    asked: u64,
    retries: u32,
}

enum Waiting {
    Write(Vec<Token>),
    Admin(Token),
}

/// Takes messages for clients at once, and gives those back whose client is not
/// of this node.
pub type OrderAnswers = Arc<dyn Fn(Vec<order::Message>) -> Vec<order::Message> + Send + Sync>;

/// A leader applies several of its entries for an ordered group in one go, until
/// they hold so many.
const RUN_TOGETHER: usize = 256;

/// An entry this leader proposed for its ordered group.
struct OurOrder {
    index: u64,
    term: u64,
    ts: u64,
    retention: u64,
    entries: Vec<order::Entry>,
}

struct Pending {
    term: u64,
    waiting: Waiting,
    batch: Option<Batch>,
}

/// The leader's right to serve strong reads alone (R-HA-2): in `term`,
/// before tick `until`. Term 0 is none.
#[derive(Clone, Copy, Debug, Default)]
struct Lease {
    term: u64,
    until: u64,
}

/// How far a forgetful replica has to catch up, as the leader of `term`
/// says ([`Replica::check_recovered`]).
#[derive(Default)]
struct CatchUp {
    term: u64,
    /// The question's context, and the tick it was last asked at.
    asked: Option<([u8; 16], u64)>,
    /// The answer.
    to: Option<u64>,
}

/// A ReadIndex round: a quorum confirms that this replica still leads. It
/// allows the reads waiting on it, and renews the lease from when it began.
struct ReadRound {
    /// The tick and term it began at.
    tick: u64,
    term: u64,
    /// None for a round that only renews the lease.
    reads: Vec<Token>,
}

/// A node's place for a replica of one group. It may hold none: then it
/// takes no part in the group, ignores its messages, and refuses requests
/// ([`Replica::active`], [`Replica::retire`], [`Replica::assign`]). What
/// other threads keep of it, its [`Db`] and [`ReadGate`], stays the same
/// throughout.
pub struct Replica {
    node: RawNode<RaftLog>,
    /// Whether this node holds a replica of the group.
    active: bool,
    /// The state a deleted replica left, on its way out.
    wiping: Option<zeta_core::db::SnapshotStage>,
    /// A tick passed since some of it was last deleted.
    wipe_due: bool,
    /// Readies whose log writes are not yet durable, oldest first, with the
    /// messages that must wait for them (E-0048).
    unpersisted: VecDeque<Unpersisted>,
    applied_ahead: u64,
    snapshots_installed: u64,
    /// The last index the durable log holds as the log holds it now, by
    /// our own count: see [`Replica::persisted`].
    written: u64,
    /// With [`Ack::Memory`], readies Raft has been told are
    /// persisted (their entries handed to the log writer) whose writes are not
    /// yet durable: the job and the log's last index once it is.
    unsynced: VecDeque<(u64, u64)>,
    ack: Ack,
    /// Forgetful and not yet holding every entry the leader has committed
    /// (see [`Ack::Memory`]): it neither votes nor campaigns. Ends early
    /// after `RECOVERY_TICKS` without word from one, so that a group most of
    /// whose nodes stopped uncleanly can elect one. That may lose writes
    /// another node holds, if it is down meanwhile: then a majority has
    /// failed at once (R-STOR-3, E-0189).
    recovering: bool,
    /// Forgetful, and not known to hold again all it acknowledged. Unlike
    /// `recovering`, no timeout ends it. For the simulator, which must not
    /// let another node fail meanwhile (E-0253).
    lacking: bool,
    /// While `lacking`: the question to the leader how far the group had
    /// committed (E-0257).
    catch_up: CatchUp,
    /// [`Ack::Memory`]: a term, and the last index up to which an append
    /// from its leader made this log match the leader's. Past it, a log
    /// that forgot entries may hold another term's.
    confirmed: (u64, u64),
    /// Ticks since this replica last heard from a leader.
    leaderless_ticks: u64,
    /// Recovery ended and [`Replica::take_recovered`] has not said so yet.
    just_recovered: bool,
    /// How often, as leader, it found a follower lacking entries the
    /// follower had acknowledged (it stopped uncleanly).
    forgotten: u64,
    db: Arc<Db>,
    rng: SimRng,
    tuning: Tuning,
    /// The node's clock: stamps proposed entries, observes applied ones.
    hlc: Arc<zeta_core::hlc::Hlc>,
    record_applied: bool,
    /// Proposals by log index, waiting to be applied.
    pending: BTreeMap<u64, Pending>,
    /// Reads not yet given to Raft.
    new_reads: Vec<Token>,
    /// ReadIndex rounds not answered yet, by request context.
    read_rounds: BTreeMap<u64, ReadRound>,
    /// Ticks since this replica started.
    ticks: u64,
    /// Ticks since this replica last became leader, 0 when it is not.
    led_ticks: u64,
    /// While it leads: the log's last index at a heartbeat, and when that was;
    /// and that of the heartbeat before it, 0 if there was none yet.
    beat: (u64, u64),
    beat_before: u64,
    /// When [`Replica::balance`] last looked.
    balanced: u64,
    /// From when on another transfer may be tried after the last one.
    rests_until: u64,
    lease: Lease,
    /// The lease as readers on other threads see it.
    gate: Arc<ReadGate>,
    /// The last term in which a leadership transfer was started: no lease
    /// in that term.
    transfer_term: u64,
    renewing: bool,
    next_read_ctx: u64,
    /// Reads that know their index and wait for it to be applied.
    reads_by_index: VecDeque<(u64, Vec<Token>)>,
    was_leader: bool,
    snapshots_sent: Vec<u64>,
    /// Whether this replica holds one group of an engine and log that
    /// other groups share ([`crate::store::Store`]). The store then decides
    /// when the engine freezes, and this replica stops applying while a
    /// snapshot of its group arrives (E-0081).
    shared: bool,
    /// With a shared engine: the applied index the store has made durable
    /// for this group, which bounds log compaction.
    durable_applied: u64,
    /// With a shared engine: a fully fetched snapshot waiting until no
    /// memtable holds keys of the group, before Raft sees it.
    installing: Option<Fetch>,
    /// The snapshot this follower is fetching, if any.
    fetch: Option<Fetch>,
    /// A fetched snapshot stepped into Raft, installed when Raft hands it
    /// back in a ready.
    fetched: Option<zeta_core::db::SnapshotStage>,
    /// When a peer last used this replica's pinned snapshot state.
    pin_used: u64,
    /// One more than the least index of a snapshot of an ordered group that
    /// Raft asked for and that is not pinned yet, or 0.
    pin_wanted: Arc<AtomicU64>,
    /// Storing the group's rows failed where nobody could be told. The next
    /// [`Replica::handle_ready`] says so.
    order_failed: Option<io::Error>,
    /// As leader: the stamp of the last `Advance` entry proposed.
    advanced_at: u64,
    /// The change feed retention this replica writes into the entries it
    /// proposes as leader; 0 for the default (R-CDC-5).
    cdc_retention_ms: u64,
    /// Which ordered group this is, if it may be one ([`Replica::order_as`]),
    /// and the group once its log says so.
    order_as: Option<(u32, order::Limits)>,
    order_reads: Arc<order::Reads>,
    order: Option<Ordered>,
    /// The tick of the group's last regular work.
    order_ticked: u64,
    /// It proposed entries since the last ready was handled.
    order_unsent: bool,
    /// Those that are not applied yet, in the order of the log. As many as
    /// Raft lets wait to be committed.
    order_ours: VecDeque<OurOrder>,
    order_answers: Option<OrderAnswers>,
    moves: moves::Moves,
    /// If it needs a snapshot: one from this index or later.
    snapshot_from: u64,
    /// The term whose leader has no older entries for it, only a snapshot from
    /// before that.
    short_in: u64,
    /// Whether reads at followers want this group resolved close to the
    /// clock ([`Replica::want_fresh`]).
    fresh_wanted: bool,
    /// As leader: when a message of each member last arrived, if that was
    /// within an election timeout.
    heard: BTreeMap<u64, u64>,
    /// As leader: the voter it was last asked to remove, when it was asked
    /// first, and when last.
    removing: Option<(u64, u64, u64)>,
    /// Chunks still to serve this tick, and requests waiting for the next
    /// (one per peer).
    chunk_budget: u32,
    deferred_fetches: BTreeMap<u64, (u64, ipb::SnapshotFetch)>,
    applied: u64,
    conf_changes: u64,
    applied_bytes: u64,
    out: Output,
}

/// A replica's lease as other threads see it, so that a strong read can
/// be served on the request's own thread (E-0104, R-HA-2). The replica's
/// thread alone writes it. A reader takes a ticket with [`ReadGate::open`],
/// reads its snapshot, and keeps the result only if [`ReadGate::held`]
/// then confirms the lease held throughout; otherwise it asks the replica.
#[derive(Default)]
pub struct ReadGate {
    /// Bumped whenever the gate closes, so a reader notices a close and a
    /// reopening between its two checks.
    epoch: AtomicU64,
    /// When the lease ends, on the driver's clock; 0 when closed.
    until: AtomicU64,
    /// The commit index when the lease was published, and the applied
    /// index then: reads wait until the latter reaches the former.
    floor: AtomicU64,
    applied: AtomicU64,
}

impl ReadGate {
    fn close(&self) {
        self.until.store(0, Ordering::SeqCst);
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    /// A ticket if a strong read may start now (`now` on the driver's
    /// clock): the lease holds and the state is applied far enough.
    pub fn open(&self, now: u64) -> Option<u64> {
        let epoch = self.epoch.load(Ordering::SeqCst);
        if now >= self.until.load(Ordering::SeqCst) {
            return None;
        }
        let floor = self.floor.load(Ordering::SeqCst);
        (self.applied.load(Ordering::SeqCst) >= floor).then_some(epoch)
    }

    /// Whether the lease of `ticket` held from then until `now`.
    pub fn held(&self, ticket: u64, now: u64) -> bool {
        now < self.until.load(Ordering::SeqCst) && self.epoch.load(Ordering::SeqCst) == ticket
    }
}

/// The end of a lease with `left` ticks left, the current one included
/// ([`Replica::lease_ticks_left`]), on the clock of `next_tick`, the time
/// of the next tick the replica has not yet been given, with ticks
/// `tick` apart; 0 for none. The current tick started one period before
/// `next_tick`, so the lease ends `left - 1` periods after the current
/// tick, `left - 2` after `next_tick`; one more period is taken off as a
/// margin beyond the lease's own. Ticks keep the
/// phase of `next_tick` however late the driver catches up, so the end is
/// fixed in real time.
pub fn lease_until(left: u64, next_tick: u64, tick: u64) -> u64 {
    if left < 2 {
        return 0;
    }
    next_tick.saturating_add(tick.saturating_mul(left - 2))
}

/// Safety margin for lease expiry, in ticks: tick phase differences between
/// nodes and bounded clock-rate drift.
const LEASE_MARGIN_TICKS: u64 = 2;
/// At most this many bytes of entries are applied ahead of raft-rs per
/// call (bounds the batch; the rest follows on the next call).
const MAX_APPLY_BYTES: u64 = 16 << 20;

fn not_leader() -> Error {
    Error::NotLeader { leader: None }
}

/// The request may or may not have been executed (R-API-5).
fn unknown_outcome() -> Error {
    Error::Unavailable("outcome unknown: the request may or may not have been applied".into())
}

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// What Raft calls the replica of a node that holds none. It gives its node
/// a log without members, so that it does nothing; no real id is this high.
const NO_REPLICA: u64 = u64::MAX;

/// Replica `id`'s Raft node on `log`, whose state machine has applied up to
/// `applied`.
fn raft_node(t: &Tuning, id: u64, applied: u64, log: RaftLog) -> io::Result<RawNode<RaftLog>> {
    let cfg = Config {
        id,
        election_tick: t.election_ticks,
        heartbeat_tick: t.heartbeat_ticks,
        min_election_tick: t.election_ticks,
        max_election_tick: 2 * t.election_ticks,
        applied,
        check_quorum: true,
        pre_vote: true,
        read_only_option: ReadOnlyOption::Safe,
        max_size_per_msg: t.max_msg_bytes,
        max_inflight_msgs: 256,
        max_uncommitted_size: t.max_uncommitted_bytes,
        ..Config::default()
    };
    let logger = slog::Logger::root(slog::Discard, slog::o!());
    RawNode::new(&cfg, log, &logger).map_err(io_err)
}

/// The node never gives out a timestamp again that `db` committed at. Those
/// of an ordered group come from the group and not from the node, and may be
/// so far ahead that other nodes would refuse this one's clock.
fn observe_commits(clock: &zeta_core::hlc::Hlc, db: &Db) {
    if !db.ordered() {
        clock.observe(db.commit_ts());
    }
}

impl Replica {
    pub fn open(cfg: ReplicaConfig, vfs: Arc<dyn Vfs>) -> io::Result<Replica> {
        Self::open_with_writer(cfg, vfs.clone(), vfs, Arc::new(InlineWriter::default()))
    }

    /// [`Replica::open`], with the log in `log_vfs` (which may be `vfs`),
    /// and log writes made durable by `writer`, which may complete them in
    /// the background.
    pub fn open_with_writer(
        cfg: ReplicaConfig,
        vfs: Arc<dyn Vfs>,
        log_vfs: Arc<dyn Vfs>,
        writer: Arc<dyn LogWriter>,
    ) -> io::Result<Replica> {
        let db = Db::open(vfs.clone(), "state", cfg.db.clone());
        let db = Arc::new(db.map_err(io_err)?);
        // The voters only when the log has no configuration yet (E-0110).
        let conf = conf_state(&cfg.members);
        let log = crate::log::LogStore::open(log_vfs, cfg.tuning.segment_bytes, writer)?;
        let log = RaftLog::found(log, 1, cfg.id, conf)?;
        Self::open_parts(cfg, db, log, false)
    }

    /// Group `group`'s replica on an engine and a log that other groups
    /// share (R-STOR-5): its state is the group's part of `engine`, its log
    /// number `group + 1` in `log` (1 is that of group 0, the only group
    /// before there were several).
    pub fn open_group(
        cfg: ReplicaConfig,
        group: u32,
        engine: Arc<zeta_core::lsm::Lsm>,
        log: crate::log::SharedLog,
    ) -> io::Result<Replica> {
        let db = Arc::new(Db::open_group(engine, group).map_err(io_err)?);
        // The voters only when the log has no configuration yet (E-0110),
        // and only for a replica: without one the group has no members here.
        let conf = if cfg.id == 0 {
            ConfState::default()
        } else {
            conf_state(&cfg.members)
        };
        let log = RaftLog::found(log, u64::from(group) + 1, cfg.id, conf)?;
        Self::open_parts(cfg, db, log, true)
    }

    fn open_parts(
        cfg: ReplicaConfig,
        db: Arc<Db>,
        mut log: RaftLog,
        shared: bool,
    ) -> io::Result<Replica> {
        let (id, gone) = log.replica();
        let active = id != 0 && !gone;
        db.set_held(active);
        if active
            && db.applied_index() == 0
            && log.snap_index() == INIT_INDEX
            && log.term(INIT_INDEX) == Ok(INIT_TERM)
        {
            // A group just founded starts after an empty snapshot at
            // INIT_INDEX (E-0113): the state machine, empty, is at it.
            db.apply_batch_from_at(&[], &[], Some(INIT_INDEX))
                .map_err(io_err)?;
        }
        // What a deleted replica left counts for nothing: `wipe` finishes
        // deleting it.
        let applied = if active { db.applied_index() } else { 0 };
        // A crash after a snapshot was imported but before the log was reset:
        // finish the reset.
        if active
            && let Some((si, st)) = db.last_snapshot().map_err(io_err)?
            && si == applied
            && log.term(applied).ok() != Some(st)
        {
            log.apply_snapshot(si, st)?;
        }
        let snap_db = db.clone();
        let pin_wanted = Arc::new(AtomicU64::new(0));
        let wanted = pin_wanted.clone();
        log.set_snapshotter(Arc::new(move |min| {
            // It has nothing to give that is any good.
            if !snap_db.whole() {
                return Err(io::Error::from(io::ErrorKind::WouldBlock));
            }
            // What an ordered group knows has to be stored first, which its
            // replica does ([`Replica::pin_order`]). Raft asks again.
            if snap_db.pinned_snapshot().is_none_or(|i| i < min) && snap_db.ordered() {
                wanted.store(min + 1, Ordering::Relaxed);
                return Err(io::Error::from(io::ErrorKind::WouldBlock));
            }
            let index = snap_db.pin_snapshot(min).map_err(io_err)?;
            Ok((index, STREAMED_SNAPSHOT.to_vec()))
        }));
        // Invariants: the state machine becomes durable only up to what the
        // log holds durably, and the log is compacted only behind a
        // checkpoint.
        assert!(
            applied >= log.snap_index() && applied <= log.last(),
            "applied index {applied} outside the log ({}..={})",
            log.snap_index(),
            log.last()
        );
        // The commit index is persisted lazily; anything applied was
        // committed. So was a change of the members that another one follows:
        // without knowing, this replica might stand for election by members
        // from before it.
        let committed = applied.max(log.followed_conf_change());
        if log.hard_state().commit < committed {
            log.set_commit(committed);
        }
        // Everything recovered is durable (replay synced it).
        let written = log.last();
        db.limit_freezes_to(written);
        let node = raft_node(
            &cfg.tuning,
            if active { id } else { NO_REPLICA },
            applied,
            log,
        )?;
        // Nor are commit timestamps applied before a restart (R-TXN-10).
        observe_commits(&cfg.hlc, &db);
        let mut r = Replica {
            node,
            active,
            wiping: None,
            wipe_due: true,
            unpersisted: VecDeque::new(),
            applied_ahead: 0,
            snapshots_installed: 0,
            written,
            unsynced: VecDeque::new(),
            ack: cfg.ack,
            // Without a replica there is nothing it could have forgotten.
            recovering: active && matches!(cfg.ack, Ack::Memory { forgetful: true }),
            lacking: active && matches!(cfg.ack, Ack::Memory { forgetful: true }),
            catch_up: CatchUp::default(),
            confirmed: (0, 0),
            leaderless_ticks: 0,
            just_recovered: !active && matches!(cfg.ack, Ack::Memory { forgetful: true }),
            forgotten: 0,
            db,
            rng: SimRng::new(cfg.seed ^ id.wrapping_mul(0x9E37_79B9_7F4A_7C15)),
            tuning: cfg.tuning,
            hlc: cfg.hlc.clone(),
            record_applied: cfg.record_applied,
            pending: BTreeMap::new(),
            new_reads: Vec::new(),
            read_rounds: BTreeMap::new(),
            ticks: 0,
            led_ticks: 0,
            beat: (0, 0),
            beat_before: 0,
            balanced: 0,
            rests_until: 0,
            lease: Lease::default(),
            gate: Arc::new(ReadGate::default()),
            transfer_term: 0,
            renewing: false,
            next_read_ctx: 1,
            reads_by_index: VecDeque::new(),
            was_leader: false,
            snapshots_sent: Vec::new(),
            shared,
            durable_applied: applied,
            installing: None,
            fetch: None,
            fetched: None,
            pin_used: 0,
            pin_wanted,
            order_failed: None,
            advanced_at: 0,
            cdc_retention_ms: 0,
            order_as: None,
            order_reads: Arc::default(),
            order: None,
            order_ticked: 0,
            order_unsent: false,
            order_ours: VecDeque::new(),
            order_answers: None,
            moves: moves::Moves::default(),
            snapshot_from: 0,
            short_in: 0,
            fresh_wanted: false,
            chunk_budget: CHUNKS_PER_TICK,
            heard: BTreeMap::new(),
            removing: None,
            deferred_fetches: BTreeMap::new(),
            applied,
            conf_changes: 0,
            applied_bytes: 0,
            out: Output::default(),
        };
        r.ask_for_snapshot()?;
        r.fix_election_timeout();
        Ok(r)
    }

    /// Where the node held the group before, make this replica, still empty,
    /// start from a snapshot no older than what was deleted then
    /// ([`Db::wiped_at`]): it answers its leader with that index until one
    /// arrives.
    fn ask_for_snapshot(&mut self) -> io::Result<()> {
        if self.active {
            let from = self.db.wiped_at().map_err(io_err)?;
            self.node.raft.pending_request_snapshot = from;
        }
        Ok(())
    }

    /// Whether this node holds a replica of the group.
    pub fn active(&self) -> bool {
        self.active
    }

    /// The highest id of a replica of this group that the node held, 0 if
    /// it held none: only a higher one can be taken up.
    pub fn last_id(&self) -> u64 {
        self.node.store().replica().0
    }

    /// Delete this node's replica of the group: its vote and its log at
    /// once and durably, so that it never takes part again, and its state
    /// over the next ticks ([`Replica::wiped`]). The caller made sure that
    /// the group does without it. After an error, the replica must not be
    /// used on: its log says whether it was deleted once opened again. The
    /// same goes for [`Replica::assign`].
    pub fn retire(&mut self) -> io::Result<()> {
        if !self.active {
            return Ok(());
        }
        // Invariant: a replica with an engine of its own is its node's only
        // one, and never leaves.
        assert!(self.shared, "only a group of a shared engine is deleted");
        self.gate.close();
        self.db.set_held(false);
        self.node.mut_store().retire()?;
        self.start_over(false)?;
        Ok(())
    }

    /// Whether nothing is left of a deleted replica: another one can be
    /// taken up.
    pub fn wiped(&self) -> bool {
        !self.active && self.wiping.is_none() && self.db.applied_index() == 0
    }

    /// Take up replica `id` of the group, empty: it takes no part until the
    /// group's leader adds it and sends a snapshot. Refused, with `false`,
    /// while the node holds a replica or remains of one, and if the id is
    /// not higher than any the node held: that replica voted, and forgot it.
    pub fn assign(&mut self, id: u64) -> io::Result<bool> {
        if !self.wiped() || id <= self.last_id() || id == NO_REPLICA {
            return Ok(false);
        }
        self.node.mut_store().assign(id)?;
        self.start_over(true)?;
        Ok(true)
    }

    /// Found the group as its replica `id`, with the voters `with`, which it is
    /// one of: each of them does the same. Refused, with `false`, if the node
    /// ever held the group.
    pub fn begin(&mut self, id: u64, with: &[u64]) -> io::Result<bool> {
        if self.active || self.last_id() != 0 || !with.contains(&id) {
            return Ok(false);
        }
        let conf = conf_state(&Members::voters(with.to_vec()));
        self.node.mut_store().begin(id, conf)?;
        self.start_over(true)?;
        Ok(true)
    }

    /// Replace the Raft node with one on the log as it is now, empty, and
    /// forget all that belonged to the one before. Messages of its that
    /// wait for a write are dropped, as if lost.
    fn start_over(&mut self, active: bool) -> io::Result<()> {
        let pending: Vec<Waiting> = std::mem::take(&mut self.pending)
            .into_values()
            .map(|p| p.waiting)
            .collect();
        for w in pending {
            self.fail(w, unknown_outcome());
        }
        let rounds = std::mem::take(&mut self.read_rounds);
        let reads = std::mem::take(&mut self.new_reads)
            .into_iter()
            .chain(rounds.into_values().flat_map(|r| r.reads))
            .chain(
                std::mem::take(&mut self.reads_by_index)
                    .into_iter()
                    .flat_map(|(_, t)| t),
            );
        for t in reads {
            self.out.reads.push((t, Err(not_leader())));
        }
        self.db.unpin_snapshot();
        let log = self.node.store().handle();
        let id = if active { log.replica().0 } else { NO_REPLICA };
        // Where the log of a group just founded begins; of any other, 0.
        let applied = log.snap_index();
        if applied > 0 {
            // The state machine, empty, is there (E-0113).
            let at = Some(applied);
            (self.db.apply_batch_from_at(&[], &[], at)).map_err(io_err)?;
        }
        self.written = log.last();
        self.node = raft_node(&self.tuning, id, applied, log)?;
        self.active = active;
        self.order = None;
        self.order_ours.clear();
        self.moves = moves::Moves::default();
        self.snapshot_from = 0;
        self.db.set_held(active);
        self.just_recovered |= self.recovering;
        self.recovering = false;
        self.lacking = false;
        self.unpersisted.clear();
        self.unsynced.clear();
        self.snapshots_sent.clear();
        self.heard.clear();
        self.removing = None;
        self.deferred_fetches.clear();
        (self.fetch, self.installing, self.fetched) = (None, None, None);
        self.catch_up = CatchUp::default();
        self.confirmed = (0, 0);
        self.leaderless_ticks = 0;
        self.led_ticks = 0;
        self.lease = Lease::default();
        self.transfer_term = 0;
        self.renewing = false;
        self.was_leader = false;
        self.advanced_at = 0;
        self.durable_applied = 0;
        self.applied = applied;
        self.applied_bytes = 0;
        self.ask_for_snapshot()?;
        self.fix_election_timeout();
        Ok(())
    }

    /// Without a replica: delete some more of the state the last one left,
    /// a bounded part of it per tick (R-LAT-3). It goes once the store has
    /// flushed what the memtables hold of it ([`Replica::needs_flush`]). A
    /// node that stops halfway starts again when it is next opened.
    fn wipe(&mut self) -> io::Result<()> {
        if self.db.applied_index() == 0 {
            return Ok(());
        }
        let mut stage = match self.wiping.take() {
            Some(s) => s,
            None => self.db.begin_wipe().map_err(io_err)?,
        };
        let done = stage.is_done()
            || self
                .db
                .wipe_step(&mut stage, self.tuning.wipe_keys)
                .map_err(io_err)?;
        self.wiping = match done.then(|| self.db.reserve_install(&mut stage)) {
            Some(Ok(true)) => self.db.install_snapshot_stage(stage).map_err(io_err)?,
            // A shard of it is another group's by now: begin again.
            Some(Err(Error::InvalidArgument(_))) => None,
            Some(Err(e)) => return Err(io_err(e)),
            Some(Ok(false)) | None => Some(stage),
        };
        Ok(())
    }

    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    /// This replica's id, 0 if the node holds none.
    pub fn id(&self) -> u64 {
        if self.active { self.node.raft.id } else { 0 }
    }

    /// Forgetful with [`Ack::Memory`] and not yet holding every
    /// entry a leader has committed: it neither votes nor campaigns.
    pub fn recovering(&self) -> bool {
        self.recovering
    }

    /// Forgetful with [`Ack::Memory`], and possibly without entries it
    /// acknowledged: it has not caught up with a leader since, nor was it
    /// elected. [`Replica::recovering`] may have ended without that.
    pub fn lacking(&self) -> bool {
        self.lacking
    }

    pub fn is_leader(&self) -> bool {
        self.node.raft.state == StateRole::Leader
    }

    /// The current leader's id, 0 if unknown.
    pub fn leader_id(&self) -> u64 {
        self.node.raft.leader_id
    }

    /// The index and term of the last entry in this replica's log. Right
    /// after a successful [`Replica::propose`], where that proposal sits: by
    /// Raft's log matching, it was committed exactly if the agreed log holds
    /// this term at this index. For tests that track their requests.
    pub fn last_entry(&self) -> (u64, u64) {
        let log = &self.node.raft.raft_log;
        let i = log.last_index();
        (i, log.term(i).unwrap_or(0))
    }

    pub fn term(&self) -> u64 {
        self.node.raft.term
    }

    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// The group's voters, in id order, as its log records them (E-0110).
    pub fn voters(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self.node.raft.prs().conf().voters().ids().iter().collect();
        v.sort_unstable();
        v
    }

    /// The highest log index this replica knows to be committed.
    pub fn committed(&self) -> u64 {
        self.node.raft.raft_log.committed
    }

    /// The index of the last entry in this replica's log.
    pub fn last_index(&self) -> u64 {
        self.node.raft.raft_log.last_index()
    }

    /// The gate through which other threads serve strong reads under this
    /// replica's lease.
    pub fn read_gate(&self) -> Arc<ReadGate> {
        self.gate.clone()
    }

    /// Ticks left of the lease, counting the current one; 0 without one.
    pub fn lease_ticks_left(&self) -> u64 {
        if self.has_lease() {
            self.lease.until - self.ticks
        } else {
            0
        }
    }

    /// Open the read gate until `until` on the driver's clock, which must
    /// fall within the lease ([`Replica::lease_ticks_left`] ticks, the
    /// current one included, of real time), or close it if there is no
    /// lease. Call after [`Replica::handle_ready`].
    pub fn publish_read_gate(&self, until: u64) {
        if !self.has_lease() || until == 0 {
            self.gate.close();
            return;
        }
        let g = &self.gate;
        // Applied before floor, floor before until: a reader loads them
        // in the opposite order, so it never pairs a newer floor with an
        // older applied index.
        g.applied.store(self.applied, Ordering::SeqCst);
        g.floor
            .store(self.node.raft.raft_log.committed, Ordering::SeqCst);
        g.until.store(until, Ordering::SeqCst);
    }

    /// How many entries were applied before this node's own copy of them
    /// was durable (E-0048).
    pub fn applied_ahead(&self) -> u64 {
        self.applied_ahead
    }

    /// How often, as leader, this replica found a follower lacking entries
    /// it had acknowledged ([`Ack::Memory`]).
    pub fn forgotten(&self) -> u64 {
        self.forgotten
    }

    /// Bytes of its entries this node's log holds.
    pub fn log_bytes(&self) -> u64 {
        self.node.store().entry_bytes()
    }

    /// How many snapshots this replica has installed since it opened.
    pub fn snapshots_installed(&self) -> u64 {
        self.snapshots_installed
    }

    /// raft-rs draws election timeouts from `thread_rng`, which would break
    /// determinism. Every timeout reset also zeroes `election_elapsed`, so
    /// whenever it is zero we replace the timeout with one from our seeded
    /// generator before any tick can read it.
    fn fix_election_timeout(&mut self) {
        if self.node.raft.election_elapsed == 0 {
            let e = self.tuning.election_ticks;
            let t = e + self.rng.below(e);
            self.node.raft.set_randomized_election_timeout(t);
        }
    }

    pub fn tick(&mut self) {
        self.tick_elapsed(1);
    }

    /// Advance by `periods` tick periods of real time (at least 1), for
    /// example after the driving thread stalled. The lease and the restart
    /// vote guard count all of them. Raft's own timers advance by one tick:
    /// firing many at once would start elections before the messages queued
    /// during the stall are processed, and slower Raft timers are always
    /// safe (they only delay elections and heartbeats).
    pub fn tick_elapsed(&mut self, periods: u64) {
        assert!(periods >= 1, "a tick is at least one period");
        self.ticks += periods;
        if !self.active {
            self.wipe_due = true;
            return;
        }
        self.led_ticks = if self.is_leader() {
            self.led_ticks + periods
        } else {
            0
        };
        if !self.is_leader() {
            (self.beat, self.beat_before) = ((0, 0), 0);
        } else if self.ticks >= self.beat.1 + self.tuning.heartbeat_ticks as u64 {
            self.beat_before = self.beat.0;
            self.beat = (self.last_index(), self.ticks);
        }
        let (now, lately) = (self.ticks, self.tuning.election_ticks as u64);
        self.heard.retain(|_, at| now <= *at + lately);
        self.check_recovered();
        if self.recovering {
            // No campaign while it may lack committed entries.
            self.node.raft.election_elapsed = 0;
        }
        self.drop_needless_fetch();
        let timeout = self.tuning.election_ticks;
        if !self.is_leader()
            && self.node.raft.election_elapsed + 1 >= timeout
            && self.members_outdated()
        {
            // It may not stand for election now, but votes: only a replica
            // that hears from its leader refuses to.
            self.node.raft.leader_id = raft::INVALID_ID;
            self.node.raft.election_elapsed = 0;
        }
        self.node.tick();
        self.confirm_again();
        self.fix_election_timeout();
        self.drop_lost();
        self.end_swap();
        self.advance_if_idle();
        self.try_install();
        if let Some(f) = &mut self.fetch
            && self.ticks >= f.asked + FETCH_RETRY_TICKS
        {
            if f.retries >= FETCH_MAX_RETRIES {
                self.fetch_ended();
            } else {
                f.retries += 1;
                self.ask_for_chunk();
            }
        }
        if self.ticks > self.pin_used + PIN_IDLE_TICKS && self.db.pinned_snapshot().is_some() {
            self.db.unpin_snapshot();
        }
        self.chunk_budget = CHUNKS_PER_TICK;
        for (from, (index, f)) in std::mem::take(&mut self.deferred_fetches) {
            self.serve_chunk(from, index, f);
        }
    }

    /// As leader: the storage debt of the followers a commit waits for.
    /// A commit needs a quorum, so it waits for the healthiest followers
    /// that, with the leader, make one: this is the debt of the worst of
    /// those, by `debt`, what is known of the node of a replica. A follower that
    /// has not answered lately does not count, whatever its node reports: it may
    /// be one whose data was lost, with its successor on the same node (E-0114).
    /// `None` if this replica is not the leader or runs alone, or too little is
    /// known.
    pub fn quorum_debt(&self, debt: impl Fn(u64) -> Option<Debt>) -> Option<Debt> {
        if !self.is_leader() {
            return None;
        }
        let me = self.id();
        let voters = self.node.raft.prs().conf().voters().ids();
        let need = voters.len() / 2; // followers in a quorum, beside the leader
        if need == 0 {
            return None;
        }
        let mut debts: Vec<Debt> = voters
            .iter()
            .filter(|id| *id != me && self.heard.contains_key(id))
            .filter_map(debt)
            .collect();
        if debts.len() < need {
            return None;
        }
        debts.sort_by(|a, b| a.pressure().total_cmp(&b.pressure()));
        Some(debts[need - 1])
    }

    /// The pinned snapshot state, if a follower is fetching it.
    fn pin_in_use(&self) -> Option<u64> {
        if self.ticks > self.pin_used + PIN_IDLE_TICKS {
            return None;
        }
        self.db.pinned_snapshot()
    }

    /// Answer a chunk request, within this tick's budget; past it, the
    /// request waits for the next tick.
    fn serve_chunk(&mut self, from: u64, index: u64, f: ipb::SnapshotFetch) {
        if self.chunk_budget == 0 {
            self.deferred_fetches.insert(from, (index, f));
            return;
        }
        self.chunk_budget -= 1;
        self.pin_used = self.ticks;
        let chunk = self
            .db
            .snapshot_chunk(
                index,
                f.after.as_deref().map(|k| (k, f.after_ts)),
                self.tuning.snapshot_chunk_bytes,
            )
            .ok()
            .flatten();
        let reply = match chunk {
            Some(c) => ipb::SnapshotChunk {
                after: f.after,
                after_ts: f.after_ts,
                data: c.data.into(),
                last_ts: c.last.as_ref().map_or(0, |l| l.1),
                last: c.last.map(|l| l.0.into()),
                done: c.done,
                gone: false,
            },
            None => ipb::SnapshotChunk {
                after: f.after,
                after_ts: f.after_ts,
                gone: true,
                ..Default::default()
            },
        };
        self.out.peer_messages.push(ipb::PeerMessage {
            from: self.node.raft.id,
            to: from,
            index,
            kind: Some(ipb::peer_message::Kind::Chunk(reply)),
        });
    }

    /// Whether this replica may serve a strong read locally right now.
    pub fn has_lease(&self) -> bool {
        self.is_leader()
            && self.lease.term == self.term()
            && self.ticks < self.lease.until
            && self.transfer_term != self.term()
            && self.node.raft.lead_transferee.is_none()
    }

    /// The best voter to hand leadership to now, whatever comes of it: of those
    /// that `order` returns, given all, the first that can take over at once, or
    /// else the most caught-up one that has been active recently. None that a
    /// swap is taking out.
    pub fn transfer_target(&self, order: impl FnOnce(&[u64]) -> Vec<u64>) -> Option<u64> {
        let me = self.id();
        let voters = order(&self.node.raft.prs().conf().to_conf_state().voters);
        let ready = |id: &u64| *id != me && self.can_take_over(*id);
        if let Some(id) = voters.iter().copied().find(ready) {
            return Some(id);
        }
        self.node
            .raft
            .prs()
            .iter()
            .filter(|(id, pr)| {
                let whole = pr.pending_request_snapshot == 0;
                **id != me && pr.recent_active && whole && voters.contains(id)
            })
            .max_by_key(|(id, pr)| (pr.matched, std::cmp::Reverse(**id)))
            .map(|(id, _)| *id)
    }

    /// Whether the group would hardly pause if voter `id` led it: it answered
    /// the last heartbeats, and has all that the log held at the one before
    /// them. It gets the rest during the transfer, while nothing is added.
    /// Having the whole log now would be too much to ask: under constant
    /// writes, a voter far away never does. False for the first two heartbeats of
    /// a leader, which does not know yet.
    fn can_take_over(&self, id: u64) -> bool {
        let lately = 2 * self.tuning.heartbeat_ticks as u64;
        let answers = self
            .heard
            .get(&id)
            .is_some_and(|at| self.ticks <= at + lately);
        answers
            && self.beat_before > 0
            && self.node.raft.prs().get(id).is_some_and(|pr| {
                pr.recent_active
                    && pr.pending_request_snapshot == 0
                    && pr.state == raft::ProgressState::Replicate
                    && pr.matched >= self.beat_before
            })
    }

    pub fn step(&mut self, mut msg: Message) {
        // For another replica of this slot: one deleted, or whose data was
        // lost, and that this one replaced (E-0114).
        if msg.to != self.id() {
            return;
        }
        let t = msg.get_msg_type();
        if self.ticks < self.tuning.election_ticks as u64
            && (t == MessageType::MsgRequestVote || t == MessageType::MsgRequestPreVote)
        {
            // Just started: we may have acknowledged a leader whose lease
            // depends on our vote. Dropping is like losing the message.
            return;
        }
        if self.ack != Ack::Disk && !self.screen_forgetful(&mut msg) {
            return;
        }
        if t == MessageType::MsgSnapshot {
            self.receive_snapshot(msg);
            return;
        }
        if t == MessageType::MsgTimeoutNow && self.members_outdated() {
            return; // The transfer fails, and the leader stays.
        }
        if self.is_leader() && self.node.raft.prs().get(msg.from).is_some() {
            self.heard.insert(msg.from, self.ticks);
        }
        // Errors here are messages from unknown peers or stale ones; Raft
        // tolerates losing them.
        let _ = self.node.step(msg);
        if self.node.raft.lead_transferee.is_some() && self.transfer_term != self.term() {
            // A transfer another node asked for: its TimeoutNow is queued
            // already, and a tick may abort the transfer before the next
            // ready, which would then send it without revoking.
            self.revoke_lease_for_transfer();
        }
        self.fix_election_timeout();
    }

    /// [`Ack::Memory`]: a replica that stopped uncleanly may
    /// have lost entries it acknowledged, which Raft assumes never happens.
    /// Returns false to drop `msg`.
    /// - A leader that learns a follower lacks entries it acknowledged
    ///   (a rejection below what the follower matched) probes it again
    ///   from where its log ends; raft-rs would take the rejection for a
    ///   stale one and never resend them.
    /// - So does one that a forgetful follower asks how far to catch up: it no
    ///   longer counts what the follower acknowledged before it stopped, which
    ///   could commit an entry the follower lacks after it has caught up.
    /// - A follower takes a heartbeat's commit index only as far as an
    ///   append of this term has made its log match the leader's. Past
    ///   that, its log may end early, which raft-rs would take for a
    ///   corrupt log, or hold another term's entries that forgetting
    ///   uncovered, which raft-rs would commit. It tells the leader where
    ///   its log is known to match instead.
    /// - A forgetful replica neither votes nor campaigns until it has caught
    ///   up ([`Replica::check_recovered`]): with its vote, a majority
    ///   without the entries it forgot could elect a leader.
    fn screen_forgetful(&mut self, msg: &mut Message) -> bool {
        let t = msg.get_msg_type();
        // What a follower says it holds: when it refuses an append, and when
        // it asks how far to catch up. That question has no term, and names
        // an index the follower's log is committed to, which holds for every
        // leader. This replica's own may come back to it once it leads.
        let holds = match t {
            MessageType::MsgAppendResponse if msg.reject && msg.term == self.term() => {
                Some(msg.reject_hint)
            }
            MessageType::MsgReadIndex if msg.from != self.id() => Some(msg.index),
            _ => None,
        };
        if let Some(holds) = holds.filter(|_| self.is_leader()) {
            if let Some(pr) = self.node.raft.mut_prs().get_mut(msg.from)
                && holds < pr.matched
                && pr.state != raft::ProgressState::Snapshot
            {
                pr.matched = holds;
                pr.become_probe();
                // Who only asks may have lost nothing.
                self.forgotten += u64::from(msg.reject);
            }
            return true;
        }
        if matches!(t, MessageType::MsgAppend | MessageType::MsgHeartbeat)
            && msg.term >= self.term()
        {
            if msg.term != self.confirmed.0 {
                self.confirmed = (msg.term, 0);
            }
            self.leaderless_ticks = 0;
            let log = &self.node.raft.raft_log;
            if t == MessageType::MsgAppend {
                // Raft takes its entries, and the log then matches the
                // leader's through the last of them (one before the
                // commit index is answered without being looked at).
                if msg.index >= log.committed && log.match_term(msg.index, msg.log_term) {
                    let end = msg.index + msg.entries.len() as u64;
                    self.confirmed.1 = self.confirmed.1.max(end);
                }
                return true;
            }
            let matched = self.confirmed.1.max(log.committed).min(log.last_index());
            if msg.commit > matched {
                msg.commit = matched;
                // With no new entries to send, the leader would never
                // learn the rest: reject as an append would.
                let mut reject = Message::default();
                reject.set_msg_type(MessageType::MsgAppendResponse);
                reject.from = self.id();
                reject.to = msg.from;
                reject.term = msg.term;
                reject.index = matched;
                reject.reject = true;
                reject.reject_hint = matched;
                self.out.messages.push(reject);
            }
            return true;
        }
        let refuses = matches!(
            t,
            MessageType::MsgRequestVote
                | MessageType::MsgRequestPreVote
                | MessageType::MsgTimeoutNow
        );
        !(self.recovering && refuses)
    }

    /// Whether a forgetful replica holds again all it acknowledged that was
    /// committed. It asks its leader how far the group has committed: a
    /// ReadIndex round, which the leader answers once a quorum confirmed that
    /// it still leads and an entry of its own term is committed. From then on
    /// the leader does not count what it had this replica down for before
    /// ([`Replica::screen_forgetful`]). Once this log is committed that far,
    /// it has caught up (E-0257). Or it was
    /// elected, or no leader was heard from for [`RECOVERY_TICKS`] election
    /// timeouts: most of the group's nodes may have stopped uncleanly; what
    /// they all lost is lost, and so is what a node that is down holds alone
    /// (E-0189).
    fn check_recovered(&mut self) {
        if !self.lacking {
            return;
        }
        if self.catch_up.term != self.term() {
            self.catch_up = CatchUp {
                term: self.term(),
                ..CatchUp::default()
            };
        }
        let committed = self.node.raft.raft_log.committed;
        // A leader holds what its group committed: here only a node alone
        // in its group, which campaigns at once, becomes one while
        // recovering.
        if self.is_leader() || self.catch_up.to.is_some_and(|to| committed >= to) {
            self.lacking = false;
        } else if self.catch_up.to.is_none() && self.leader_id() != 0 {
            self.ask_how_far(committed);
        }
        if !self.recovering {
            return;
        }
        // Not since it last knew a leader: Raft forgets one that died only
        // when the election timer ends, which recovery holds back. A stall
        // of this node counts once, however long: what the leader sent
        // meanwhile is still waiting to be read.
        self.leaderless_ticks += 1;
        if !self.lacking
            || self.leaderless_ticks >= RECOVERY_TICKS * self.tuning.election_ticks as u64
        {
            self.recovering = false;
            self.just_recovered = true;
        }
    }

    /// Ask the leader how far to catch up, unless it still has time to answer:
    /// Raft may lose a question that its leader cannot answer yet. It names
    /// the index this log is `committed` to: up to there it is sure to match
    /// the leader's.
    fn ask_how_far(&mut self, committed: u64) {
        let ctx = match self.catch_up.asked {
            Some((_, at)) if self.ticks < at + CATCH_UP_RETRY_TICKS => return,
            // The same context, so that a late answer to an earlier one
            // counts.
            Some((ctx, _)) => ctx,
            // Never that of an earlier start, whose answer may still be on
            // its way, nor one of the leader's own, which are shorter.
            None => {
                let mut ctx = [0; 16];
                ctx[..8].copy_from_slice(&self.id().to_be_bytes());
                ctx[8..].copy_from_slice(&self.rng.next_u64().to_be_bytes());
                ctx
            }
        };
        self.catch_up.asked = Some((ctx, self.ticks));
        let mut ask = Message::default();
        ask.set_msg_type(MessageType::MsgReadIndex);
        ask.index = committed;
        ask.entries.push(raft::prelude::Entry {
            data: ctx.to_vec().into(),
            ..Default::default()
        });
        // Raft passes it on to the leader. An error means that it is lost.
        let _ = self.node.raft.step(ask);
    }

    /// True once, after a forgetful replica recovered.
    pub fn take_recovered(&mut self) -> bool {
        std::mem::take(&mut self.just_recovered)
    }

    /// A Raft snapshot message: fetch the state it names before Raft sees
    /// it. Raft then hands it back in a ready, and the fetched state is
    /// installed.
    fn receive_snapshot(&mut self, msg: Message) {
        let index = msg.get_snapshot().get_metadata().index;
        if msg.term < self.term() || snapshot_conf(msg.get_snapshot().get_data()).is_none() {
            return; // stale, or not ours: as if lost
        }
        if index < self.snapshot_from && self.node.raft.pending_request_snapshot == 0 {
            self.short_in = msg.term;
        }
        self.ask_if_lost();
        if index < self.node.raft.pending_request_snapshot {
            return; // made before its leader heard how new it must be
        }
        let term = msg.get_snapshot().get_metadata().term;
        if self.node.raft.pending_request_snapshot == 0
            && (index <= self.node.raft.raft_log.committed
                || self.node.raft.raft_log.match_term(index, term))
        {
            // Raft needs no data for it: it refuses it, or moves its commit
            // index up to it, and tells the leader where this log is.
            let _ = self.node.step(msg);
            self.fix_election_timeout();
            return;
        }
        if self.fetched.is_some() || self.installing.is_some() {
            // One is being installed already. The leader sends the same
            // snapshot message again until it hears back: that is not a
            // reason to fetch it again.
            if let Some(f) = &mut self.installing
                && f.msg.from == msg.from
                && f.stage.index() == index
            {
                f.msg = msg;
            }
            return;
        }
        if let Some(f) = &mut self.fetch
            && f.msg.from == msg.from
            && f.stage.index() == index
        {
            // The same snapshot, asked for again: go on fetching it.
            f.msg = msg;
            return;
        }
        // From here on this group writes nothing until it is installed. Nor will
        // it give any shard before that.
        let begun = self.store_order();
        self.db.give_up();
        let begun = begun.and_then(|()| {
            let stage = self.db.begin_snapshot_stage(index, term);
            stage.map_err(io_err)
        });
        let stage = match begun {
            Ok(stage) => stage,
            Err(e) => {
                self.order_failed = Some(e);
                return;
            }
        };
        self.fetch = Some(Fetch {
            msg,
            stage,
            asked: 0,
            retries: 0,
        });
        self.ask_for_chunk();
    }

    /// Drop a snapshot that is being fetched, or waits to be installed, once
    /// the log is committed past it: nothing is missing, and waiting for it
    /// would only keep this replica from applying.
    fn drop_needless_fetch(&mut self) {
        if self.node.raft.pending_request_snapshot > 0 {
            return;
        }
        let committed = self.node.raft.raft_log.committed;
        let needless = |f: &mut Fetch| f.stage.index() <= committed;
        let fetch = self.fetch.take_if(needless);
        if fetch.or(self.installing.take_if(needless)).is_some() {
            self.fetch_ended();
        }
    }

    /// Nothing came of a snapshot. This replica goes on from its log, if there
    /// is a way, until another one arrives.
    fn fetch_ended(&mut self) {
        (self.fetch, self.installing) = (None, None);
        match self.db.go_on() {
            // One that is still empty asked for another reason.
            Ok(true) if self.applied > 0 => self.node.raft.pending_request_snapshot = 0,
            Ok(_) => {}
            Err(e) => self.order_failed = Some(io_err(e)),
        }
    }

    fn ask_for_chunk(&mut self) {
        let Some(f) = &mut self.fetch else { return };
        f.asked = self.ticks;
        self.out.peer_messages.push(ipb::PeerMessage {
            from: self.node.raft.id,
            to: f.msg.from,
            index: f.stage.index(),
            kind: Some(ipb::peer_message::Kind::Fetch(ipb::SnapshotFetch {
                after: f.stage.after().map(|a| a.0.to_vec().into()),
                after_ts: f.stage.after().map_or(0, |a| a.1),
            })),
        });
    }

    /// A snapshot fetch message from another replica: a request for a
    /// chunk of this replica's pinned state, or a chunk of the state this
    /// replica is fetching.
    pub fn step_peer(&mut self, m: ipb::PeerMessage) {
        if m.to != self.id() {
            return;
        }
        match m.kind {
            Some(ipb::peer_message::Kind::Fetch(f)) => self.serve_chunk(m.from, m.index, f),
            Some(ipb::peer_message::Kind::Chunk(c)) => {
                let db = &self.db;
                let Some(f) = &mut self.fetch else { return };
                // Only the answer to the request outstanding counts: others
                // are duplicates or stale.
                if f.msg.from != m.from
                    || f.stage.index() != m.index
                    || f.stage.after() != c.after.as_deref().map(|k| (k, c.after_ts))
                {
                    return;
                }
                if c.gone
                    || db
                        .append_snapshot_chunk(&mut f.stage, &c.data, c.done)
                        .is_err()
                {
                    // The sender moved on, the chunk was bad or could not
                    // be written: drop the fetch (and what it wrote); the
                    // leader sends the snapshot message again.
                    self.fetch_ended();
                    return;
                }
                if let Some(why) = f.stage.blocked() {
                    // Its leader sends one again. Meanwhile nobody waits for
                    // this group, which may be what they wait for.
                    let newer = f.stage.index() + 1;
                    self.fetch = None;
                    if why == zeta_core::Claim::Newer {
                        self.snapshot_from = self.snapshot_from.max(newer);
                    }
                    self.ask_if_lost();
                    return;
                }
                f.retries = 0;
                if !c.done {
                    self.ask_for_chunk();
                    return;
                }
                let f = self.fetch.take().expect("matched above");
                if self.shared {
                    // Installed once the group's keys are out of the
                    // memtables: the store flushes them.
                    self.installing = Some(f);
                    self.try_install();
                } else {
                    self.fetched = Some(f.stage);
                    let _ = self.node.step(f.msg);
                    self.fix_election_timeout();
                }
            }
            None => {}
        }
    }

    /// With a shared engine: hand a fully fetched snapshot to Raft once it
    /// can be installed. Raft gives it back in the next ready, which
    /// installs it.
    fn try_install(&mut self) {
        if self.fetched.is_some() {
            return; // Raft has one already; this waits for the next.
        }
        let Some(f) = &mut self.installing else {
            return;
        };
        match self.db.reserve_install(&mut f.stage) {
            Ok(false) => {}
            Ok(true) => {
                let f = self.installing.take().expect("checked above");
                self.fetched = Some(f.stage);
                let _ = self.node.step(f.msg);
                self.fix_election_timeout();
            }
            // The group wrote since the snapshot began to arrive, which
            // pausing should prevent: drop it; the leader sends the
            // snapshot again. The same if a shard changed hands.
            Err(_) => self.fetch_ended(),
        }
    }

    /// With a shared engine: whether this group waits for the engine's
    /// memtables to be flushed, to install a snapshot or delete its state.
    /// Not once they hold nothing of it: it goes on by itself at its next
    /// pass or tick, and further freezes would only write tiny runs.
    pub fn needs_flush(&self) -> bool {
        let wiping = self.wiping.as_ref().filter(|s| s.is_done());
        let installing = self.installing.as_ref().map(|f| &f.stage);
        // An error means that it never can be installed: no flush helps.
        installing
            .into_iter()
            .chain(wiping)
            .any(|s| !self.db.can_install(s).unwrap_or(true))
    }

    /// With a shared engine: whether this group's log or applied bytes
    /// call for a checkpoint.
    pub fn wants_checkpoint(&self) -> bool {
        // Only if a freeze would let it compact: else every flush would
        // freeze again.
        self.applied > self.durable_applied
            && (self.applied_bytes >= self.tuning.checkpoint_bytes
                || self.node.store().entry_bytes() >= self.max_log()
                || self.pins_log())
    }

    /// This group keeps the shared log's oldest segment, and so every
    /// later one, on disk while the log is past its limit: a quiet group
    /// with a small log of its own, or one keeping entries for a lagging
    /// follower. It compacts anyway (T-028).
    fn pins_log(&self) -> bool {
        self.shared
            && self
                .node
                .store()
                .pins_oldest_segment(self.tuning.max_log_bytes)
    }

    /// The log size past which a checkpoint compacts it: twice the usual
    /// while a follower fetches a snapshot from this leader (E-0077).
    fn max_log(&self) -> u64 {
        if self.pin_in_use().is_some() && self.is_leader() {
            self.tuning.max_log_bytes.saturating_mul(2)
        } else {
            self.tuning.max_log_bytes
        }
    }

    /// With a shared engine: the store froze the engine with this group's
    /// writes up to its applied index in it.
    pub fn note_frozen(&mut self) {
        self.applied_bytes = 0;
    }

    /// With a shared engine: this group's state is durable up to `applied`.
    pub fn set_durable(&mut self, applied: u64) {
        self.durable_applied = self.durable_applied.max(applied);
    }

    /// Fail the proposals of an earlier term that can no longer commit:
    /// the log no longer reaches their index, or holds another term's
    /// entry there. Applying would fail them once an entry reaches that
    /// index, but an idle group never writes one, and a pending proposal
    /// stops its leader from advancing the commit timestamp
    /// ([`Replica::advance_if_idle`]), so the group's resolved timestamp
    /// would never move again. Bounded by the proposals pending.
    fn drop_lost(&mut self) {
        let term = self.node.raft.term;
        let log = &self.node.raft.raft_log;
        let last = log.last_index();
        let lost: Vec<u64> = self
            .pending
            .iter()
            .filter(|(i, p)| {
                // A truncated log, or another term's entry: never ours. An
                // index compacted away is left to the snapshot's install,
                // which settles the proposals it covers.
                p.term < term && (**i > last || log.term(**i).is_ok_and(|t| t != 0 && t != p.term))
            })
            .map(|(i, _)| *i)
            .collect();
        for i in lost {
            let p = self.pending.remove(&i).expect("listed above");
            self.fail(p.waiting, not_leader());
        }
    }

    /// As leader of a group whose last commit is more than
    /// [`ADVANCE_AFTER_MS`] behind the clock, with nothing in flight that
    /// would commit anyway, propose an entry that only moves the commit
    /// timestamp up to the clock: the group's resolved timestamp then keeps
    /// up with time, for reads at a timestamp and for CDC (R-TXN-10). At
    /// most one a second, or every [`ADVANCE_WANTED_MS`] while followers
    /// want fresher reads, and none while the group is busy. While the last
    /// entry left expired records or old delete markers behind, more than it
    /// may delete, it does so every tick, because applying the entry deletes
    /// more (R-API-9, R-CDC-5).
    fn advance_if_idle(&mut self) {
        if !self.is_leader() || self.paused() || self.order.is_some() {
            return;
        }
        let after = zeta_core::hlc::from_millis(if self.fresh_wanted {
            ADVANCE_WANTED_MS
        } else {
            ADVANCE_AFTER_MS
        });
        // Read without advancing the clock: most ticks propose nothing.
        let now = self.hlc.peek().max(self.hlc.wall());
        let behind = now.saturating_sub(self.db.commit_ts()) > after
            && now.saturating_sub(self.advanced_at) > after;
        let backlog = self.db.next_expiry_ms() <= zeta_core::hlc::millis(self.db.commit_ts())
            || self.db.purge_behind();
        if !(behind || backlog)
            || !self.pending.is_empty()
            || self.node.raft.raft_log.last_index() > self.applied
        {
            return;
        }
        let now = self.hlc.now();
        self.advanced_at = now;
        let data = ipb::Command {
            cmd: Some(ipb::command::Cmd::Advance(ipb::Advance {})),
            origin: None,
            ts: now,
            groups: 0,
            cdc_retention_ms: self.cdc_retention_ms,
        }
        .encode_to_vec();
        // Dropped (for instance during a leadership transfer): a later
        // tick tries again, as for any other.
        let _ = self.node.propose(vec![], data);
    }

    /// Whether applying is paused: a snapshot of this shared-engine group
    /// is arriving, and its install requires that the group writes
    /// nothing meanwhile. Or it needs one, as a shard is missing.
    fn paused(&self) -> bool {
        self.shared && (self.fetch.is_some() || self.installing.is_some() || !self.db.whole())
    }

    /// Whether a change of the members is committed, as this replica knows, but
    /// not applied: while paused it applies nothing, though raft-rs takes it to
    /// have. By members from before that change it must neither stand for
    /// election nor start another change (E-0269).
    fn members_outdated(&self) -> bool {
        let known = self.node.raft.raft_log.applied;
        self.applied < known && self.node.store().changes_members(self.applied, known)
    }

    pub fn campaign(&mut self) {
        if !self.active || self.members_outdated() {
            return;
        }
        let _ = self.node.campaign();
        self.fix_election_timeout();
    }

    /// Hand leadership to the first of the voters, in the order in which
    /// `order` returns them, that can take over at once and comes before this
    /// one (R-PART-3, R-PART-9). Nodes that know the same compute the same
    /// order, so leadership does not move back and forth. Only a leader of some
    /// standing does it (`BALANCE_AFTER_ELECTIONS` election timeouts), counted
    /// anew after a transfer that failed: each holds writes up for as long as
    /// an election timeout.
    ///
    /// After one that failed, this leader first begins a new term, as it can
    /// have no lease in this one. Looks once a tick. Returns whether a transfer
    /// started.
    pub fn balance(&mut self, order: impl FnOnce(&[u64]) -> Vec<u64>) -> bool {
        if !self.is_leader() || self.transferring() || self.balanced == self.ticks {
            return false;
        }
        self.balanced = self.ticks;
        if self.transfer_term == self.term() {
            self.renew_term();
            return false;
        }
        // A transfer would fail while members change: the target may not stand
        // for election, and raft-rs gives up if it is the one to go.
        let changes = self.node.raft.has_pending_conf() || self.is_joint();
        if self.led_ticks < self.standing() || self.rests() || changes {
            return false;
        }
        let voters: Vec<u64> = self.node.raft.prs().conf().voters().ids().iter().collect();
        let me = self.id();
        let before = order(&voters).into_iter().take_while(|id| *id != me);
        let ready = before.into_iter().find(|id| self.can_take_over(*id));
        if let Some(to) = ready {
            self.transfer_leader(to);
        }
        ready.is_some()
    }

    /// As leader: be elected again, for a term in which no transfer was
    /// started. The others vote for it although they hear from a leader, as
    /// they do for the target of a transfer. Not while too few of them could
    /// lead themselves, or a change of members is on its way, as it might lose.
    /// The only voter needs no lease, and raft-rs has it campaign only once its
    /// log is durable.
    fn renew_term(&mut self) {
        let raft = &self.node.raft;
        let voters = raft.prs().conf().voters().ids();
        let answers = |v: &u64| *v == self.id() || self.can_take_over(*v);
        let most = voters.iter().filter(answers).count() * 2 > voters.len();
        let changes = raft.has_pending_conf() || self.is_joint() || self.members_outdated();
        if voters.len() == 1 || !most || changes {
            return;
        }
        self.hand_over_order();
        let (me, term) = (self.id(), self.term());
        self.node.raft.become_follower(term, raft::INVALID_ID);
        let mut now = Message::default();
        now.set_msg_type(MessageType::MsgTimeoutNow);
        (now.from, now.to, now.term) = (me, me, term);
        let _ = self.node.step(now);
        self.led_ticks = 0;
        self.fix_election_timeout();
    }

    /// The group's voters and learners, each sorted. During a swap both the
    /// voters before and after it count.
    pub fn conf(&self) -> (Vec<u64>, Vec<u64>) {
        let c = self.node.raft.prs().conf();
        let mut voters: Vec<u64> = c.voters().ids().iter().collect();
        let mut learners: Vec<u64> = c.learners().iter().copied().collect();
        voters.sort_unstable();
        learners.sort_unstable();
        (voters, learners)
    }

    /// As leader: the last index replica `id` is known to hold, if it is
    /// in the group and has answered recently.
    pub fn matched(&self, id: u64) -> Option<u64> {
        self.node
            .raft
            .prs()
            .get(id)
            .filter(|pr| pr.recent_active)
            .map(|pr| pr.matched)
    }

    /// As leader: the last index replica `id` is known to hold, if it is
    /// in the group, however long ago it answered.
    pub fn progress(&self, id: u64) -> Option<u64> {
        self.node.raft.prs().get(id).map(|pr| pr.matched)
    }

    /// Set the change feed retention this replica, as leader, writes into
    /// the entries it proposes (R-CDC-5); 0 for the default day.
    pub fn set_cdc_retention(&mut self, ms: u64) {
        self.cdc_retention_ms = ms;
    }

    /// Say whether reads at followers want this group resolved close to
    /// the clock. While they do, an idle group's leader proposes an
    /// `Advance` every 200 ms instead of every second (E-0154).
    pub fn want_fresh(&mut self, on: bool) {
        self.fresh_wanted = on;
    }

    /// Configuration changes this replica has applied since it opened.
    pub fn conf_changes(&self) -> u64 {
        self.conf_changes
    }

    /// As leader, with no configuration change in progress: propose one
    /// change to the group's members (R-REPL-4): add a learner, make a
    /// learner a voter, remove a member, or swap one for another, which goes or
    /// becomes a learner. Returns
    /// whether it was proposed; it then takes effect once applied. To remove a
    /// voter that is up, or to have it change places with a learner, takes asking
    /// again every tick: it waits until a majority of those that vote then has
    /// answered since it was first asked.
    ///
    /// A swap changes two voters, so it takes a joint configuration: until the
    /// leader ends it ([`Replica::tick`]), whatever needs a majority needs one
    /// of the old voters and one of the new.
    ///
    /// `placed` is the version of the group's placement that the change
    /// follows, 0 in the meta group. The configuration records it, so that a
    /// later leader with an older copy of the table does not undo the change
    /// (R-PART-7).
    pub fn propose_conf_change(&mut self, change: MemberChange, placed: u64) -> bool {
        if !self.is_leader()
            || self.node.raft.has_pending_conf()
            || self.is_joint()
            || self.transferring()
            || placed < self.conf_placed()
        {
            return false;
        }
        let (voters, learners) = self.conf();
        let (kind, id) = match change {
            MemberChange::AddLearner(id) if !voters.contains(&id) && !learners.contains(&id) => {
                (ConfChangeType::AddLearnerNode, id)
            }
            MemberChange::Promote(id) if learners.contains(&id) => (ConfChangeType::AddNode, id),
            MemberChange::Swap(id, old) | MemberChange::Exchange(id, old)
                if learners.contains(&id) && voters.contains(&old) && old != self.id() =>
            {
                if matches!(change, MemberChange::Exchange(..)) {
                    let mut then = voters.clone();
                    then.push(id);
                    if !self.others_answer(old, &then) {
                        return false;
                    }
                }
                (ConfChangeType::AddNode, id)
            }
            // Never the leader itself, and never the last voter.
            MemberChange::Remove(id)
                if id != self.id()
                    && (learners.contains(&id) || (voters.contains(&id) && voters.len() > 1)) =>
            {
                if voters.contains(&id) && !self.others_answer(id, &voters) {
                    return false;
                }
                (ConfChangeType::RemoveNode, id)
            }
            // raft-rs changes nothing for the node 0.
            MemberChange::Record if placed > self.conf_placed() => (ConfChangeType::AddNode, 0),
            _ => return false,
        };
        let mut cc = ConfChangeV2::default();
        let mut push = |kind, id| {
            let mut single = ConfChangeSingle::default();
            single.set_change_type(kind);
            single.node_id = id;
            cc.mut_changes().push(single);
        };
        push(kind, id);
        // The default transition with one change is a simple change; any other
        // enters a joint configuration. raft-rs would leave that by itself, but
        // not if the leader changes at the wrong moment, so the leader does.
        let out = match change {
            MemberChange::Swap(_, old) => Some((ConfChangeType::RemoveNode, old)),
            MemberChange::Exchange(_, old) => Some((ConfChangeType::AddLearnerNode, old)),
            _ => None,
        };
        if let Some((kind, old)) = out {
            push(kind, old);
            cc.set_transition(ConfChangeTransition::Explicit);
        }
        self.propose_members(cc, placed)
    }

    /// Whether a majority of the voters besides `id` answered since this was
    /// first asked. That a voter answered lately is not enough to remove
    /// another: it may have been lost since, and then the group could be left
    /// without a majority for good.
    fn others_answer(&mut self, id: u64, voters: &[u64]) -> bool {
        let (now, lately) = (self.ticks, self.tuning.election_ticks as u64);
        let since = match self.removing {
            Some((of, since, last)) if of == id && now <= last + lately => since,
            _ => now,
        };
        self.removing = Some((id, since, now));
        // What arrives before that may have been on its way already.
        let after = since + self.tuning.heartbeat_ticks as u64;
        let answers = |v: &u64| *v == self.id() || self.heard.get(v).is_some_and(|at| *at > after);
        let stay = voters.iter().filter(|v| **v != id);
        stay.clone().filter(|v| answers(v)).count() * 2 > stay.count()
    }

    fn propose_members(&mut self, mut cc: ConfChangeV2, placed: u64) -> bool {
        if placed > 0 {
            cc.context = placed.to_le_bytes().to_vec().into();
        }
        !self.members_outdated() && self.node.propose_conf_change(Vec::new(), cc).is_ok()
    }

    /// Whether the group is in the middle of a swap of two voters.
    fn is_joint(&self) -> bool {
        self.node.store().is_joint()
    }

    /// As leader, end a swap of two voters: the old one is out then. The empty
    /// change says so.
    fn end_swap(&mut self) {
        if self.is_leader()
            && self.is_joint()
            && !self.node.raft.has_pending_conf()
            && !self.transferring()
        {
            self.propose_members(ConfChangeV2::default(), self.conf_placed());
        }
    }

    /// The version of the group's placement that its members follow, 0 if
    /// none.
    pub fn conf_placed(&self) -> u64 {
        self.node.store().conf_placed()
    }

    /// As leader: whether a majority of the voters is known to have committed
    /// the last change of the members. No voter it removed can then help to
    /// elect a leader any more.
    pub fn conf_settled(&self) -> bool {
        let index = self.node.store().conf_index();
        let prs = self.node.raft.prs();
        let voters = prs.conf().voters().ids();
        let knows = |id: &u64| prs.get(*id).is_some_and(|p| p.committed_index >= index);
        let known = voters.iter().filter(knows).count();
        self.is_leader()
            && !self.is_joint()
            && !self.node.raft.has_pending_conf()
            && known * 2 > voters.len()
    }

    /// Whether a leadership transfer is in progress. Raft drops one that
    /// has not completed within an election timeout.
    pub fn transferring(&self) -> bool {
        self.node.raft.lead_transferee.is_some()
    }

    /// How long a leader leads before it hands over to a better one, and how
    /// long it waits after a transfer that failed.
    fn standing(&self) -> u64 {
        BALANCE_AFTER_ELECTIONS * self.tuning.election_ticks as u64
    }

    /// Whether a transfer was tried so lately that another has to wait: each that
    /// fails holds writes up for an election timeout.
    pub fn rests(&self) -> bool {
        self.ticks < self.rests_until
    }

    /// Hand leadership to `to` (graceful shutdown, R-HA-4).
    pub fn transfer_leader(&mut self, to: u64) {
        self.led_ticks = 0;
        self.rests_until = self.ticks + self.standing();
        self.revoke_lease_for_transfer();
        // Raft takes no proposal once a transfer is under way.
        self.hand_over_order();
        self.node.transfer_leader(to);
        self.fix_election_timeout();
    }

    /// Before another term: log what lets its leader go on in the group's order
    /// without a gap.
    fn hand_over_order(&mut self) {
        if let Some((e, entries)) = self.order.as_mut().and_then(Ordered::hand_over) {
            let _ = self.log_order(e, entries);
            let last = self.last_index();
            if let Some(o) = &mut self.order {
                o.dropped(last, &[]);
            }
        }
    }

    fn revoke_lease_for_transfer(&mut self) {
        self.transfer_term = self.term();
        self.lease = Lease::default();
        // Before any TimeoutNow leaves: its target may win at once.
        self.gate.close();
    }

    /// Propose a command. Replies arrive in [`Output::replies`].
    pub fn propose(&mut self, p: Proposal) {
        let (cmd, waiting, groups) = match p {
            Proposal::Write(ops) if self.order.is_some() => {
                let e = Error::InvalidArgument("an ordered group".into());
                self.fail(Waiting::Write(ops.into_iter().map(|(t, _)| t).collect()), e);
                return;
            }
            Proposal::Write(ops) => {
                if !self.is_leader() {
                    let tokens = ops.into_iter().map(|(t, _)| t).collect();
                    self.fail(Waiting::Write(tokens), not_leader());
                    return;
                }
                let (data, tokens, batch) = join_batch(ops, self.hlc.now(), self.cdc_retention_ms);
                self.propose_data(data, Waiting::Write(tokens), Some(batch));
                return;
            }
            Proposal::CreateKeyspace(t, name, idx, changes, home, n) => (
                ipb::command::Cmd::CreateKeyspace(wire::pb::CreateKeyspaceRequest {
                    name,
                    indexes: wire::index_defs_to_pb(&idx),
                    changes: Some(changes),
                    home,
                }),
                Waiting::Admin(t),
                n,
            ),
            Proposal::CreateIndex(t, keyspace, idx) => (
                ipb::command::Cmd::CreateIndex(wire::pb::CreateIndexRequest {
                    keyspace,
                    index: wire::index_defs_to_pb(std::slice::from_ref(&idx)).pop(),
                }),
                Waiting::Admin(t),
                0,
            ),
            Proposal::RegisterSession(t, shard, id) => (
                ipb::command::Cmd::RegisterSession(ipb::RegisterSession {
                    shard,
                    session: wire::session_to_pb(id),
                }),
                Waiting::Admin(t),
                0,
            ),
            Proposal::Nodes(t, c) => (
                ipb::command::Cmd::Nodes(wire::node_change_to_pb(&c)),
                Waiting::Admin(t),
                0,
            ),
            Proposal::SendShard(t, keyspace, to) => (
                ipb::command::Cmd::Send(ipb::SendShard {
                    keyspace,
                    to,
                    via: 0,
                }),
                Waiting::Admin(t),
                0,
            ),
            Proposal::Placement(t, c) => (
                ipb::command::Cmd::Placement(wire::placement_change_to_pb(&c)),
                Waiting::Admin(t),
                0,
            ),
        };
        if !self.is_leader() {
            self.fail(waiting, not_leader());
            return;
        }
        let data = ipb::Command {
            cmd: Some(cmd),
            // Only older versions' single-transaction entries carry one.
            origin: None,
            ts: self.hlc.now(),
            groups,
            cdc_retention_ms: self.cdc_retention_ms,
        }
        .encode_to_vec();
        self.propose_data(data, waiting, None);
    }

    /// As the meta group's leader, propose a change to the table of
    /// placements (R-PART-7). Nobody waits for it: the caller sees it applied
    /// in [`Db::placement`], or proposes another. Whether it was proposed.
    pub fn propose_placement(&mut self, c: &PlacementChange) -> bool {
        self.propose_unawaited(ipb::command::Cmd::Placement(wire::placement_change_to_pb(
            c,
        )))
        .is_some()
    }

    /// As leader, propose installing keyspace definitions from the meta
    /// group's directory at `version` (R-PART-6). Nobody waits for it: the
    /// caller sees it applied in [`Db::catalog_version`]. Whether it was
    /// proposed.
    pub fn propose_install(&mut self, i: &CatalogInstall) -> bool {
        self.propose_unawaited(ipb::command::Cmd::InstallCatalog(ipb::InstallCatalog {
            version: i.version,
            defs: i.defs.iter().map(|d| d.encode().into()).collect(),
            after: i.after,
        }))
        .is_some()
    }

    /// As the meta group's leader, propose what [`crate::placement::plan_shards`]
    /// says about shards. Nobody waits for it. Whether it was proposed.
    pub fn propose_shard_step(&mut self, s: ShardStep) -> bool {
        let (keyspace, to, via) = match s {
            ShardStep::Send(k, to) => (k, to, 0),
            ShardStep::Pass(k, via) => (k, 0, via),
        };
        let send = ipb::SendShard { keyspace, to, via };
        self.propose_unawaited(ipb::command::Cmd::Send(send))
            .is_some()
    }

    fn propose_unawaited(&mut self, cmd: ipb::command::Cmd) -> Option<u64> {
        if !self.is_leader() || self.paused() {
            return None;
        }
        let ts = self.hlc.now();
        let data = ipb::Command {
            cmd: Some(cmd),
            origin: None,
            ts,
            groups: 0,
            cdc_retention_ms: self.cdc_retention_ms,
        }
        .encode_to_vec();
        self.node.propose(vec![], data).ok().map(|()| ts)
    }

    fn propose_data(&mut self, data: Vec<u8>, waiting: Waiting, batch: Option<Batch>) {
        match self.node.propose(vec![], data) {
            Ok(()) => {
                let index = self.node.raft.raft_log.last_index();
                let term = self.node.raft.term;
                let p = Pending {
                    term,
                    waiting,
                    batch,
                };
                if let Some(old) = self.pending.insert(index, p) {
                    // Our own new entry replaced an older, uncommitted one at
                    // this index: that proposal is lost for good.
                    assert!(old.term < term, "one proposal per index and term");
                    self.fail(old.waiting, not_leader());
                }
            }
            // Dropped proposals were never appended: safe to retry. raft-rs
            // drops them when not leader, during a leadership transfer, or
            // when too much is uncommitted (overload).
            Err(_) => {
                let e = if self.is_leader() && self.node.raft.lead_transferee.is_none() {
                    Error::Overloaded {
                        retry_after_ms: None,
                    }
                } else {
                    not_leader()
                };
                self.fail(waiting, e);
            }
        }
        self.fix_election_timeout();
    }

    /// This is the replica of ordered group `group` (`crate::order`), if
    /// its log says that it is one. Call before anything else.
    pub fn order_as(&mut self, group: u32, limits: order::Limits) -> io::Result<()> {
        // One with an engine of its own freezes it without `store_order`.
        assert!(self.shared, "an ordered group shares the node's engine");
        self.order_as = Some((group, limits));
        self.open_order()
    }

    fn open_order(&mut self) -> io::Result<()> {
        self.order = match self.order_as {
            Some((group, limits)) if self.active && self.db.ordered() => {
                let reads = self.order_reads.clone();
                Some(Ordered::open(self.db.clone(), group, limits, reads)?)
            }
            _ => None,
        };
        Ok(())
    }

    /// As leader, begin to order the group's transactions: its keyspaces are
    /// there, and nothing else writes from now on. Whether it was proposed.
    pub fn propose_order(&mut self) -> bool {
        self.propose_unawaited(ipb::command::Cmd::Order(ipb::Order {
            begin: true,
            entries: Vec::new(),
        }))
        .is_some()
    }

    /// Store what the ordered group keeps in memory, so that the engine has all
    /// of its state: before a snapshot is taken or replaces it.
    pub fn store_order(&mut self) -> io::Result<()> {
        match &mut self.order {
            Some(o) => {
                o.store_rows()?;
                self.db.store_sessions().map_err(io_err)
            }
            None => Ok(()),
        }
    }

    /// The same before the memtable freezes, but for the sessions, of which
    /// there can be too much to wait for ([`Replica::set_aside`]).
    pub fn store_rows(&mut self) -> io::Result<()> {
        self.order.as_mut().map_or(Ok(()), Ordered::store_rows)
    }

    /// The rest, which the frozen memtable's flush is to store.
    pub fn set_aside(&mut self) -> Option<Arc<dyn zeta_core::lsm::Late>> {
        self.order.as_ref()?;
        self.db.set_sessions_aside()
    }

    /// Pin the snapshot that Raft asked for, if it has yet to be.
    fn pin_order(&mut self) -> io::Result<()> {
        if let Some(e) = self.order_failed.take() {
            return Err(e);
        }
        let min = self.pin_wanted.swap(0, Ordering::Relaxed);
        if min > 0 && !self.order_paused() {
            self.store_order()?;
            self.db.pin_snapshot(min - 1).map_err(io_err)?;
            self.pin_used = self.ticks;
        }
        Ok(())
    }

    /// Whether [`Replica::handle_ready`] has more to do at once.
    pub fn order_unsent(&self) -> bool {
        self.order_unsent
    }

    /// For strong reads of the ordered group that do not go through this, also
    /// once it was replaced by a snapshot's.
    pub fn order_reads(&self) -> &Arc<order::Reads> {
        &self.order_reads
    }

    /// Whether the ordered group may write to the engine. Not while a snapshot
    /// is on its way in ([`Replica::paused`]), up to the moment it is there.
    fn order_paused(&self) -> bool {
        self.paused() || self.fetched.is_some()
    }

    /// Whether the ordered group can be asked to do something.
    pub fn orders(&self) -> bool {
        self.order.as_ref().is_some_and(|o| o.group.leads())
    }

    /// Give the ordered group's answers to `f` as soon as they are known.
    pub fn answer_orders(&mut self, f: OrderAnswers) {
        self.order_answers = Some(f);
    }

    /// Whether it is an ordered group.
    pub fn is_ordered(&self) -> bool {
        self.order.is_some()
    }

    /// Whether this replica, which need not lead, can serve a strong read
    /// that the leader gave timestamp `ts` when it had applied up to `index`
    /// ([`order::Reads::index`]).
    pub fn caught_up(&self, ts: u64, index: u64) -> bool {
        let has_all = |o: &order::Ordered| o.group.has_all(ts);
        !self.order_paused() && self.applied >= index && self.order.as_ref().is_some_and(has_all)
    }

    /// Whether this replica, which leads an ordered group under a lease, has all
    /// that a strong read needs. `ts` is what [`order::Group::read_at`] gave it.
    /// `came` is [`Replica::committed`] as of then, or none if it has to be at
    /// that timestamp. Else it may get an earlier one, once ([`order::Group::earlier`]).
    pub fn may_read(
        &mut self,
        now_ms: u64,
        ts: &mut u64,
        came: &mut Option<u64>,
        names: Option<&order::Names>,
    ) -> bool {
        let applied = self.applied;
        let Some(o) = self.ordered() else {
            return false;
        };
        if o.readable(*ts, names) {
            return true;
        }
        // Another replica may have applied more than this one, and shown it.
        if came.take_if(|index| *index <= applied).is_none() {
            return false;
        }
        *ts = o.earlier(now_ms, *ts, names);
        o.readable(*ts, names)
    }

    /// What the node's clock last gave out or saw (R-TXN-7).
    pub fn clock(&self) -> u64 {
        self.hlc.peek()
    }

    /// The ordered group, once it is one.
    pub fn ordered(&mut self) -> Option<&mut order::Group<order::Engine>> {
        self.order.as_mut().map(|o| &mut o.group)
    }

    /// A message of another group or a client for the ordered group. What
    /// comes of it is in [`Output::order`] after [`Replica::handle_ready`].
    pub fn step_order(&mut self, m: order::Message) -> io::Result<()> {
        self.step_orders([m])
    }

    /// [`Replica::step_order`] for several.
    pub fn step_orders(&mut self, all: impl IntoIterator<Item = order::Message>) -> io::Result<()> {
        if self.order_paused() {
            return Ok(());
        }
        let now = order::now_ms(&self.hlc);
        for m in all {
            if let order::Message::Shard(m) = m {
                self.step_shard(m);
            } else if let Some(o) = &mut self.order {
                o.group.receive(now, m);
            }
        }
        let Some(o) = &mut self.order else {
            return Ok(());
        };
        // What ran and that it ran become durable together, so before
        // anything else is applied or a snapshot is taken.
        o.store(None)
    }

    /// Let the ordered group do what is due, log what it has to, and store
    /// what it learned before anybody hears of it.
    pub fn run_order(&mut self) -> io::Result<()> {
        let term = self.is_leader().then(|| self.term());
        let last = self.last_index();
        let paused = self.order_paused();
        let Some(o) = &mut self.order else {
            return Ok(());
        };
        o.role(term.filter(|_| !paused), last, self.applied);
        if paused {
            return Ok(());
        }
        if self.order_ticked != self.ticks {
            self.order_ticked = self.ticks;
            // As often as [`Replica::advance_if_idle`] has other groups do it.
            let db = &self.db;
            let left = db.next_expiry_ms() <= zeta_core::hlc::millis(db.commit_ts());
            o.group.close_after(match self.fresh_wanted {
                _ if left || db.purge_behind() => 0,
                true => ADVANCE_WANTED_MS,
                false => ADVANCE_AFTER_MS,
            });
            o.group.tick(order::now_ms(&self.hlc));
        }
        o.store(None)?;
        self.out.order.extend(o.take_messages());
        let mut all = o.take_entries().into_iter();
        while let Some((e, entries)) = all.next() {
            if let Err(not_logged) = self.log_order(e, entries) {
                let last = self.last_index();
                let mut entries = not_logged;
                entries.extend(all.flat_map(|(_, entries)| entries));
                if let Some(o) = &mut self.order {
                    o.dropped(last, &entries);
                }
                break;
            }
        }
        Ok(())
    }

    /// Log these entries of the ordered group, which it gets back if it cannot.
    fn log_order(
        &mut self,
        e: ipb::Order,
        entries: Vec<order::Entry>,
    ) -> Result<(), Vec<order::Entry>> {
        self.order_unsent = true;
        let Some(ts) = self.propose_unawaited(ipb::command::Cmd::Order(e)) else {
            return Err(entries);
        };
        self.order_ours.push_back(OurOrder {
            index: self.last_index(),
            term: self.term(),
            ts,
            retention: self.cdc_retention_ms,
            entries,
        });
        Ok(())
    }

    /// Ask to serve a strong read. Its permission arrives in
    /// [`Output::reads`].
    pub fn read(&mut self, token: Token) {
        if self.has_lease() {
            let index = self.node.raft.raft_log.committed;
            self.reads_by_index.push_back((index, vec![token]));
        } else if self.is_leader() {
            self.new_reads.push(token);
        } else {
            self.out.reads.push((token, Err(not_leader())));
        }
    }

    fn fail(&mut self, waiting: Waiting, e: Error) {
        match waiting {
            Waiting::Write(tokens) => {
                for t in tokens {
                    self.out.replies.push((t, 0, Err(e.clone())));
                }
            }
            Waiting::Admin(t) => self.out.replies.push((t, 0, Err(e))),
        }
    }

    pub fn take_output(&mut self) -> Output {
        std::mem::take(&mut self.out)
    }

    /// Do all pending work: persist, send, apply. Call after any input. An
    /// error is a storage failure: the replica must be discarded (and the
    /// node restarted), never used again.
    pub fn handle_ready(&mut self) -> io::Result<()> {
        self.handle_ready_with(None, None)
    }

    /// Like [`Replica::handle_ready`], but hands work on as soon as it
    /// exists instead of leaving it in the output:
    /// - to `send`, messages that need nothing persisted first (the
    ///   leader's appends), before this node's own log fsync. Followers
    ///   then write their copies while the leader writes its own (Raft
    ///   thesis §10.2.1), instead of one fsync later.
    /// - to `reply`, the results of proposals, as each entry is applied.
    ///   A reply then waits for its own entry only, not for every entry
    ///   this call applies.
    pub fn handle_ready_with(
        &mut self,
        mut send: Option<&mut dyn FnMut(Vec<Message>)>,
        mut reply: Option<&mut ReplySink<'_>>,
    ) -> io::Result<()> {
        if !self.active {
            if std::mem::take(&mut self.wipe_due) {
                self.wipe()?;
            }
            return Ok(());
        }
        self.order_unsent = false;
        self.pin_order()?;
        self.try_install();
        self.start_read_round();
        loop {
            self.poll_persisted()?;
            if !self.node.has_ready() {
                break;
            }
            let mut rd = self.node.ready();
            // Messages that need nothing persisted first: the leader sends
            // appends while it fsyncs its own copy.
            let msgs = rd.take_messages();
            self.note_snapshots(&msgs);
            match send.as_mut() {
                Some(send) if !msgs.is_empty() => send(msgs),
                _ => self.out.messages.extend(msgs),
            }
            let has_snapshot = !rd.snapshot().is_empty();
            if has_snapshot {
                self.install_snapshot(rd.snapshot())?;
            }
            for rs in rd.take_read_states() {
                self.finish_read_round(rs);
            }
            let committed = rd.take_committed_entries();
            if let Some(first) = rd.entries().first()
                && first.index <= self.node.store().last()
            {
                // A conflicting suffix is replaced: what is or will be
                // durable from here on is no longer this log's.
                self.truncate_written(first.index - 1);
            }
            let log = self.node.mut_store();
            log.append(rd.entries())?;
            // A new term or vote must be durable before anything that
            // depends on it is sent, in every mode: a replica that forgot
            // its vote could vote twice in a term.
            let mut sync = has_snapshot;
            if let Some(hs) = rd.hs() {
                let old = log.hard_state();
                sync |= hs.term != old.term || hs.vote != old.vote;
                log.set_hard_state(*hs);
            }
            // Durable in the background; messages that acknowledge these
            // writes (a follower's append responses, votes) wait for it.
            let job = log.flush()?;
            if has_snapshot {
                // raft-rs moves the applied index to the snapshot's as soon
                // as this ready is advanced, so it must be durable by then.
                log.writer().wait_for(job)?;
            }
            let last = log.last();
            let messages = rd.take_persisted_messages();
            self.note_snapshots(&messages);
            match self.unpersisted.back_mut() {
                // A ready that wrote nothing new waits for the same job as
                // the one before it: one entry per job keeps this queue as
                // bounded as the writer's.
                Some(u) if u.job == job => {
                    u.ready = rd.number();
                    u.last = last;
                    u.sync |= sync;
                    u.messages.extend(messages);
                }
                _ => self.unpersisted.push_back(Unpersisted {
                    ready: rd.number(),
                    job,
                    last,
                    sync,
                    messages,
                }),
            }
            self.apply(committed, &mut reply)?;
            self.node.advance_append_async(rd);
            // Writes that completed already (all of them, with an inline
            // writer, or a snapshot's) count at once: raft-rs only lets the
            // applied index advance to what it knows is persisted.
            self.poll_persisted()?;
            self.node.advance_apply();
        }
        // A fetched snapshot Raft did not hand back was refused.
        self.fetched = None;
        self.apply_committed(&mut reply)?;
        // A snapshot handed to the transport counts as sent: the follower is
        // probed again and gets another if it lost this one.
        for to in std::mem::take(&mut self.snapshots_sent) {
            self.node.report_snapshot(to, SnapshotStatus::Finish);
        }
        self.ask_if_lost();
        self.run_order()?;
        self.run_moves();
        self.release_reads();
        self.check_role();
        self.maybe_checkpoint()?;
        self.fix_election_timeout();
        Ok(())
    }

    /// Start a ReadIndex round if reads wait for one or the lease is due for
    /// renewal.
    fn start_read_round(&mut self) {
        let election = self.tuning.election_ticks as u64;
        // A round that has not completed within an election timeout (its
        // heartbeats lost) is retried; a late answer is still used.
        let newest = self.read_rounds.values().map(|r| r.tick).max();
        if newest.is_none_or(|t| t + election <= self.ticks) {
            self.renewing = false;
        }
        if self.node.raft.lead_transferee.is_some() {
            self.revoke_lease_for_transfer();
        }
        let renew = !self.renewing
            && self.transfer_term != self.term()
            && self.node.raft.lead_transferee.is_none()
            && (self.lease.term != self.term() || self.lease.until <= self.ticks + election / 2);
        // raft-rs silently drops ReadIndex requests until the leader has
        // committed an entry in its own term: wait for that. Asked last, as
        // it may take the log's lock, which all of the node's groups share.
        if self.is_leader()
            && (!self.new_reads.is_empty() || renew)
            && self.node.raft.commit_to_current_term()
        {
            let ctx = self.next_read_ctx;
            self.next_read_ctx += 1;
            self.renewing = true;
            let round = ReadRound {
                tick: self.ticks,
                term: self.term(),
                reads: std::mem::take(&mut self.new_reads),
            };
            self.read_rounds.insert(ctx, round);
            self.node.read_index(ctx.to_be_bytes().to_vec());
        }
    }

    /// A quorum answered a ReadIndex round: renew the lease, and let the
    /// round's reads run once the state has reached the index it gave.
    fn finish_read_round(&mut self, rs: raft::ReadState) {
        let asked = self.catch_up.asked;
        if asked.is_some_and(|(ctx, _)| ctx[..] == rs.request_ctx[..]) {
            self.catch_up.to = Some(rs.index);
            return;
        }
        // Contexts are ours, 8 bytes; anything else is not ours.
        let Ok(ctx) = <[u8; 8]>::try_from(rs.request_ctx.as_slice()) else {
            return;
        };
        let Some(round) = self.read_rounds.remove(&u64::from_be_bytes(ctx)) else {
            return;
        };
        self.renewing = false;
        if round.term == self.term() {
            let until = round.tick + self.tuning.election_ticks as u64 - LEASE_MARGIN_TICKS;
            if self.lease.term != round.term || self.lease.until < until {
                self.lease = Lease {
                    term: round.term,
                    until,
                };
            }
        }
        if !round.reads.is_empty() {
            self.reads_by_index.push_back((rs.index, round.reads));
        }
    }

    fn observe_commits(&self) {
        observe_commits(&self.hlc, &self.db);
    }

    /// Replace the state and the log with the snapshot Raft restored.
    fn install_snapshot(&mut self, s: &raft::prelude::Snapshot) -> io::Result<()> {
        let (index, term) = (s.get_metadata().index, s.get_metadata().term);
        // Invariant: Raft hands back only a snapshot this replica
        // fetched in full and stepped in itself (step_peer), in
        // the same call: raft-rs puts a snapshot in a ready only
        // from a snapshot message it accepted.
        let stage = self.fetched.take();
        assert!(
            stage.as_ref().is_some_and(|f| f.index() == index),
            "Raft restored a snapshot at {index} (term {term}) that was not fetched"
        );
        let stage = stage.expect("checked just above");
        // The snapshot's configuration is the group's as of its index. It is
        // durable before the state: a crash in between leaves the log to be
        // reset at the next start, and the state does not say who the
        // members are. Without them this replica, made a voter later, would
        // take itself for the only one (E-0252). Known early, it does no
        // harm: every change in it is committed, and its index says which
        // changes it holds, so replay of this log skips just those.
        let conf = s.get_metadata().get_conf_state().clone();
        // Checked when the message arrived (receive_snapshot).
        let (conf_index, placed) = snapshot_conf(s.get_data()).unwrap_or_default();
        let log = self.node.mut_store();
        log.set_conf_state(conf, conf_index.max(index), placed);
        self.node.mut_store().sync()?;
        let back = self.db.install_snapshot_stage(stage).map_err(io_err)?;
        // Invariant: a whole-engine install never waits for a
        // flush, and a shared-engine group hands a snapshot to Raft
        // only once it can be installed (`try_install`); nothing
        // has written the group since, as applying is paused.
        assert!(back.is_none(), "a snapshot install came back");
        // The installed state's commit timestamp, like an applied
        // entry's, is never given out again (R-TXN-10).
        self.observe_commits();
        self.durable_applied = self.durable_applied.max(index);
        self.snapshots_installed += 1;
        self.node.mut_store().apply_snapshot(index, term)?;
        // The log now durably holds nothing past the snapshot.
        self.truncate_written(index);
        self.written = index;
        // Anything waiting on an index the snapshot covers may or
        // may not be in it: its outcome is unknown.
        let covered: Vec<u64> = self.pending.range(..=index).map(|(i, _)| *i).collect();
        for i in covered {
            let p = self.pending.remove(&i).expect("listed above");
            self.fail(p.waiting, unknown_outcome());
        }
        self.applied = index;
        self.applied_bytes = 0;
        self.snapshot_from = 0;
        self.open_order()?;
        Ok(())
    }

    fn apply(
        &mut self,
        entries: Vec<Entry>,
        reply: &mut Option<&mut ReplySink<'_>>,
    ) -> io::Result<()> {
        // Paused: these are applied later from the log, or covered by the
        // snapshot.
        if self.paused() {
            return Ok(());
        }
        let persisted = self.persisted();
        self.db.limit_freezes_to(persisted);
        let mut entries = entries.into_iter().peekable();
        while let Some(mut e) = entries.next() {
            let mut index = e.index;
            if index <= self.applied {
                // Applied already, as soon as it was committed, before this
                // node's own copy was durable.
                continue;
            }
            if self.shared && index > self.applied + 1 {
                // Entries skipped while applying was paused (a snapshot
                // that then did not arrive) come first, from the log
                // (`apply_committed`); these follow them.
                break;
            }
            assert_eq!(index, self.applied + 1, "entries are applied in order");
            if index > persisted {
                self.applied_ahead += 1;
            }
            // Our own batch is applied from the ops we proposed, as they
            // are: the entry holds exactly their encoding.
            let ours = match self.pending.get_mut(&index) {
                Some(p) if p.term == e.term => p.batch.take(),
                _ => None,
            };
            let results = if let Some(mut o) = self.our_order(index, e.term) {
                // Those that follow run together with it, so that there is
                // enough for several cores. It is as if one entry held them all.
                while o.entries.len() < RUN_TOGETHER
                    && let Some(next) = entries.peek()
                    && !self.pending.contains_key(&next.index)
                    && let Some(more) = self.our_order(next.index, next.term)
                {
                    assert_eq!(more.index, index + 1, "entries are applied in order");
                    o.entries.extend(more.entries);
                    (o.ts, o.retention) = (more.ts, more.retention);
                    self.applied_ahead += u64::from(more.index > persisted);
                    self.note_applied(&e);
                    // Invariant: it was just looked at.
                    e = entries.next().expect("the next entry");
                    index = e.index;
                }
                self.db.stamp_next(o.ts);
                self.db.set_cdc_retention(o.retention);
                let now = order::now_ms(&self.hlc);
                // Invariant: only an ordered group proposes these.
                let group = self.order.as_mut().expect("an ordered group");
                group.apply_ours(now, &o.entries, index)?;
                // Those of the next entry need not wait for it.
                if let Some(answer) = &self.order_answers {
                    let all = group.take_messages();
                    let mut answers = Vec::with_capacity(all.len());
                    for (to, m) in all {
                        match to {
                            order::To::Client => answers.push(m),
                            to => self.out.order.push((to, m)),
                        }
                    }
                    let rest = answer(answers).into_iter();
                    self.out.order.extend(rest.map(|m| (order::To::Client, m)));
                }
                Some(Applied::Admin(Ok(())))
            } else if let Some(b) = ours {
                self.db.stamp_next(b.ts);
                self.db.set_cdc_retention(b.retention);
                let results = self
                    .db
                    .apply_batch_from_at(&b.ops, &b.origins, Some(index))
                    .map_err(io_err)?;
                Some(Applied::Write(results))
            } else if e.get_entry_type() == EntryType::EntryNormal && !e.data.is_empty() {
                let r = self.apply_command(index, &e.data)?;
                if matches!(r, Applied::NotYet) {
                    // It comes again from the log, with those after it.
                    return Ok(());
                }
                Some(r)
            } else {
                if e.get_entry_type() == EntryType::EntryConfChangeV2 {
                    self.apply_conf_change(index, &e.data)?;
                }
                None
            };
            // No timestamp this node gives out again is at or below a
            // commit it applied (R-TXN-10).
            self.observe_commits();
            match self.pending.remove(&index) {
                Some(p) if p.term == e.term => {
                    let results = results.expect("our proposals are normal, non-empty entries");
                    self.deliver(index, p.waiting, results);
                    if let Some(reply) = reply.as_mut() {
                        reply(&mut self.out.replies);
                    }
                }
                // Another leader's entry took this index: ours was lost and
                // can never commit, so retrying is safe.
                Some(p) => self.fail(p.waiting, not_leader()),
                None => {}
            }
            self.note_applied(&e);
            self.applied = index;
        }
        Ok(())
    }

    fn note_applied(&mut self, e: &Entry) {
        if self.record_applied {
            self.out.applied.push(AppliedEntry {
                index: e.index,
                term: e.term,
                // Configuration changes are Raft's own: reported empty.
                data: if e.get_entry_type() == EntryType::EntryNormal {
                    e.data.to_vec()
                } else {
                    Vec::new()
                },
            });
        }
        self.applied_bytes += e.data.len() as u64;
    }

    /// Apply the configuration change at `index`, unless the configuration
    /// already reflects it: after a restart, replay starts at the state
    /// machine's applied index, which may be before the change the stored
    /// configuration was made from (E-0113). The new configuration is
    /// durable before anything else happens.
    fn apply_conf_change(&mut self, index: u64, data: &[u8]) -> io::Result<()> {
        if index <= self.node.store().conf_index() {
            return Ok(());
        }
        let cc = <ConfChangeV2 as prost::Message>::decode(data).map_err(io_err)?;
        // Changes are checked when proposed (`propose_conf_change`); one
        // that does not apply here would leave this replica's view of the
        // group wrong, so it stops the replica rather than being skipped.
        let conf = self.node.apply_conf_change(&cc).map_err(io_err)?;
        // The meta group's changes follow no placement.
        let follows = <[u8; 8]>::try_from(cc.context.as_ref()).map_or(0, u64::from_le_bytes);
        let placed = follows.max(self.conf_placed());
        let votes = conf.voters.contains(&self.id()) || conf.voters_outgoing.contains(&self.id());
        if self.is_leader() && !votes {
            // A leader that applies its own removal: elected with the
            // change already in its log, after the leader that proposed it
            // was lost. raft-rs keeps it leader, and panics on its next
            // commit; it steps down instead, and the remaining voters elect
            // one of their own.
            let term = self.term();
            self.node.raft.become_follower(term, raft::INVALID_ID);
        }
        let log = self.node.mut_store();
        log.set_conf_state(conf, index, placed);
        let job = log.flush()?;
        log.writer().wait_for(job)?;
        self.conf_changes += 1;
        Ok(())
    }

    /// Note which readies' writes are now durable: tell Raft, and release
    /// the messages that waited for them.
    ///
    /// With [`Ack::Memory`], a ready counts as persisted once
    /// its writes are handed to the log writer, unless it changed the term or vote
    /// or installed a snapshot; [`Replica::persisted`], which bounds what
    /// the state machine may make durable, still waits for the fsync.
    fn poll_persisted(&mut self) -> io::Result<()> {
        if self.awaited_job().is_none() {
            return Ok(());
        }
        let writer = self.node.store().writer();
        let done = writer.completed()?;
        let written = match self.ack {
            Ack::Disk => done,
            Ack::Memory { .. } => writer.written()?.max(done),
        };
        while self.unsynced.front().is_some_and(|&(job, _)| job <= done) {
            let (_, last) = self.unsynced.pop_front().expect("checked above");
            self.written = self.written.max(last);
        }
        let mut ready = None;
        while self
            .unpersisted
            .front()
            .is_some_and(|u| u.job <= done || (u.job <= written && !u.sync))
        {
            let u = self.unpersisted.pop_front().expect("checked above");
            ready = Some(u.ready);
            if u.job <= done {
                self.written = self.written.max(u.last);
            } else {
                self.unsynced.push_back((u.job, u.last));
            }
            self.out.messages.extend(u.messages);
        }
        if let Some(n) = ready {
            self.node.on_persist_ready(n);
        }
        Ok(())
    }

    /// The first log job this replica waits for to become durable, if any.
    pub fn awaited_job(&self) -> Option<u64> {
        let unpersisted = self.unpersisted.front().map(|u| u.job);
        let unsynced = self.unsynced.front().map(|&(job, _)| job);
        unpersisted.into_iter().chain(unsynced).min()
    }

    /// Entries after `index` are being replaced: neither what is durable
    /// nor what is being written holds this log's entries there any more.
    fn truncate_written(&mut self, index: u64) {
        self.written = self.written.min(index);
        for u in &mut self.unpersisted {
            u.last = u.last.min(index);
        }
        for (_, last) in &mut self.unsynced {
            *last = (*last).min(index);
        }
    }

    /// The last index up to which this node's durable log holds the
    /// entries the log holds now. The state machine may become durable only
    /// up to here, or recovery would find it ahead of the log; with a shared
    /// engine, its flush sees to that ([`crate::store`]). raft-rs
    /// tracks the same index (rising as writes complete, checking terms,
    /// falling when a conflicting suffix is replaced), but its term check
    /// cannot tell an old write of the same entries' indexes and term from
    /// a newer one in groups of five or more; our own count, kept per write,
    /// can. Each guards the other.
    fn persisted(&self) -> u64 {
        self.node.raft.raft_log.persisted.min(self.written)
    }

    /// Apply every committed entry, whether or not this node's own copy is
    /// durable yet: a committed entry is durable on a majority, so a leader
    /// can answer once two followers hold it, without waiting for its own
    /// disk (Raft thesis §10.2.1). raft-rs alone would wait for it.
    fn apply_committed(&mut self, reply: &mut Option<&mut ReplySink<'_>>) -> io::Result<()> {
        if self.paused() {
            return Ok(());
        }
        let raft_log = &self.node.raft.raft_log;
        // Invariant: every entry Raft knows of is in our log (the ready loop
        // above drained them), so the committed prefix there is the one
        // Raft committed.
        assert!(
            raft_log.unstable_entries().is_empty(),
            "entries not yet handed to the log"
        );
        let commit = raft_log.committed.min(self.node.store().last());
        if commit <= self.applied {
            return Ok(());
        }
        let ents = self
            .node
            .store()
            .entries(
                self.applied + 1,
                commit + 1,
                Some(MAX_APPLY_BYTES),
                GetEntriesContext::empty(false),
            )
            .map_err(io_err)?;
        self.apply(ents, reply)
    }

    fn deliver(&mut self, index: u64, waiting: Waiting, results: Applied) {
        match (waiting, results) {
            (Waiting::Write(tokens), Applied::Write(results)) => {
                assert_eq!(tokens.len(), results.len(), "one result per op");
                for (t, r) in tokens.into_iter().zip(results) {
                    let r = match r {
                        BatchResult::Write(r) => r.map(Reply::Write),
                        BatchResult::Txn(r) => r.map(Reply::Txn),
                    };
                    self.out.replies.push((t, index, r));
                }
            }
            (Waiting::Admin(t), Applied::Admin(r)) => {
                self.out.replies.push((t, index, r.map(|()| Reply::Ok)));
            }
            _ => unreachable!("a proposal's entry holds the command it proposed"),
        }
    }

    /// What this replica proposed for the ordered group as the entry at
    /// `index`, if that is the one committed there.
    fn our_order(&mut self, index: u64, term: u64) -> Option<OurOrder> {
        while self.order_ours.front().is_some_and(|o| o.index < index) {
            self.order_ours.pop_front();
        }
        let o = self.order_ours.pop_front_if(|o| o.index == index)?;
        (o.term == term).then_some(o)
    }

    fn apply_command(&mut self, index: u64, data: &[u8]) -> io::Result<Applied> {
        let bad = |e: String| io::Error::new(io::ErrorKind::InvalidData, e);
        let cmd = ipb::Command::decode(data)
            .map_err(|e| bad(format!("undecodable command at {index}: {e}")))?;
        // Another replica that serves a read needs what any command does, be it
        // that a shard left (R-HA-7).
        if let Some(o) = &self.order {
            o.group.reads().reach(index);
        }
        let at = Some(index);
        self.db.stamp_next(cmd.ts);
        self.db.set_cdc_retention(cmd.cdc_retention_ms);
        // A storage error while applying a committed entry cannot be
        // skipped: it is fatal for this replica.
        let fatal = |e: &Error| matches!(e, Error::Storage(_) | Error::Corruption(_));
        if self.db.ordered() {
            use ipb::command::Cmd;
            // The others have no place in the order, and replicas may run a
            // transaction before or after them. What a transaction cannot name
            // yet is decided as it is logged ([`order::State::unfit`]), so the
            // catalog needs none.
            let placed = |c: &Cmd| {
                matches!(
                    c,
                    Cmd::Order(_)
                        | Cmd::RegisterSession(_)
                        | Cmd::Advance(_)
                        | Cmd::Write(_)
                        | Cmd::InstallCatalog(_)
                        | Cmd::Give(_)
                        | Cmd::Take(_)
                )
            };
            if !cmd.cmd.as_ref().is_some_and(placed) {
                self.db.write_batch_at(&[], at).map_err(io_err)?;
                let e = Error::InvalidArgument("the group is ordered".into());
                return Ok(Applied::Admin(Err(e)));
            }
        }
        Ok(match cmd.cmd {
            Some(ipb::command::Cmd::Write(b)) => {
                let b = batch_from_pb(index, b, cmd.ts, cmd.cdc_retention_ms)?;
                let results = self
                    .db
                    .apply_batch_from_at(&b.ops, &b.origins, at)
                    .map_err(io_err)?;
                Applied::Write(results)
            }
            Some(ipb::command::Cmd::Advance(_)) => {
                self.db.advance_at(at).map_err(io_err)?;
                Applied::Admin(Ok(()))
            }
            Some(ipb::command::Cmd::RegisterSession(r)) => {
                let id = wire::session_from_pb(&r.session)
                    .map_err(|e| bad(format!("bad session at {index}: {e}")))?;
                let known = self.db.register_session_at(r.shard, id, at);
                Applied::Admin(match known.map_err(io_err)? {
                    true => Ok(()),
                    false => Err(Error::Unavailable("the shard is not in place".into())),
                })
            }
            Some(ipb::command::Cmd::CreateKeyspace(c)) => {
                let idx: Vec<_> = c.indexes.into_iter().map(wire::index_def_from_pb).collect();
                // Always set by the proposer, which resolves the default.
                let changes = c.changes.unwrap_or(true);
                let r = self
                    .db
                    .define_keyspace_at(&c.name, &idx, changes, &c.home, cmd.groups, at)
                    .map(drop);
                if let Err(e) = &r
                    && fatal(e)
                {
                    return Err(io_err(e));
                }
                Applied::Admin(r)
            }
            Some(ipb::command::Cmd::CreateIndex(c)) => {
                let r = match c.index {
                    Some(i) => self
                        .db
                        .define_index_at(&c.keyspace, &wire::index_def_from_pb(i), at)
                        .map(drop),
                    None => Err(Error::InvalidArgument("missing index".into())),
                };
                if let Err(e) = &r
                    && fatal(e)
                {
                    return Err(io_err(e));
                }
                Applied::Admin(r)
            }
            Some(ipb::command::Cmd::Nodes(c)) => {
                let change = wire::node_change_from_pb(c)
                    .map_err(|e| bad(format!("bad node change at {index}: {e}")))?;
                let r = self.db.change_nodes_at(&change, at);
                if let Err(e) = &r
                    && fatal(e)
                {
                    return Err(io_err(e));
                }
                Applied::Admin(r)
            }
            Some(ipb::command::Cmd::Placement(c)) => {
                let change = wire::placement_change_from_pb(c)
                    .map_err(|e| bad(format!("bad placement at {index}: {e}")))?;
                let r = self.db.change_placement_at(&change, at);
                if let Err(e) = &r
                    && fatal(e)
                {
                    return Err(io_err(e));
                }
                Applied::Admin(r)
            }
            Some(ipb::command::Cmd::InstallCatalog(c)) => {
                let defs = c
                    .defs
                    .iter()
                    .map(|d| KeyspaceDef::decode(d))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| bad(format!("bad definition at {index}: {e}")))?;
                let i = CatalogInstall {
                    after: c.after,
                    version: c.version,
                    defs,
                };
                let r = self.db.install_catalog_at(&i, at);
                if let Err(e) = &r
                    && fatal(e)
                {
                    return Err(io_err(e));
                }
                match r {
                    // It goes on from a snapshot, as with one it takes over.
                    Ok(zeta_core::Taken::Lost) => Applied::NotYet,
                    r => Applied::Admin(r.map(drop)),
                }
            }
            Some(ipb::command::Cmd::Order(o)) => {
                if o.begin {
                    if self.db.ordered() {
                        self.db.write_batch_at(&[], at).map_err(io_err)?;
                    } else if self.db.begin_order(at).map_err(io_err)? {
                        self.open_order()?;
                    }
                    return Ok(Applied::Admin(Ok(())));
                }
                let now = order::now_ms(&self.hlc);
                let group = self.order.as_mut();
                let group = group.ok_or_else(|| bad(format!("not an ordered group at {index}")))?;
                group.apply(now, o, index)?;
                Applied::Admin(Ok(()))
            }
            Some(ipb::command::Cmd::Give(m)) => {
                self.apply_give(index, m)?;
                Applied::Admin(Ok(()))
            }
            Some(ipb::command::Cmd::Take(m)) => match self.apply_take(index, m)? {
                true => Applied::Admin(Ok(())),
                false => Applied::NotYet,
            },
            Some(ipb::command::Cmd::Send(m)) => {
                let r = match m.via {
                    0 => self.db.send_shard_at(&m.keyspace, m.to, at),
                    via => self.db.pass_shard_at(&m.keyspace, via, at),
                };
                self.ask_now();
                if let Err(e) = &r
                    && fatal(e)
                {
                    return Err(io_err(e));
                }
                Applied::Admin(r)
            }
            Some(ipb::command::Cmd::Moved(m)) => {
                let moved = self.db.move_shard_at(m.shard, m.to, m.term, at);
                moved.map_err(io_err)?;
                Applied::Admin(Ok(()))
            }
            // Written by older versions: one transaction per entry.
            Some(ipb::command::Cmd::Txn(t)) => {
                let txn = wire::txn_from_pb(t)
                    .map_err(|e| bad(format!("bad transaction at {index}: {e}")))?;
                let origin = wire::origin_from_pb(cmd.origin)
                    .map_err(|e| bad(format!("bad origin at {index}: {e}")))?;
                Applied::Write(
                    self.db
                        .apply_batch_from_at(&[BatchOp::Txn(txn)], &[origin], at)
                        .map_err(io_err)?,
                )
            }
            None => return Err(bad(format!("empty command at {index}"))),
        })
    }

    fn note_snapshots(&mut self, msgs: &[Message]) {
        for m in msgs {
            if m.get_msg_type() == MessageType::MsgSnapshot {
                self.snapshots_sent.push(m.to);
                self.pin_used = self.ticks;
            }
        }
    }

    fn release_reads(&mut self) {
        while let Some((index, _)) = self.reads_by_index.front() {
            if *index > self.applied {
                break;
            }
            let (_, tokens) = self.reads_by_index.pop_front().expect("front exists");
            for t in tokens {
                self.out.reads.push((t, Ok(())));
            }
        }
    }

    /// A replica that loses leadership refuses the reads it has not served;
    /// proposals stay pending until their index is decided.
    fn check_role(&mut self) {
        let leader = self.is_leader();
        if !leader {
            self.gate.close();
        }
        if self.was_leader && !leader {
            let mut refused: Vec<Token> = std::mem::take(&mut self.new_reads);
            for (_, round) in std::mem::take(&mut self.read_rounds) {
                refused.extend(round.reads);
            }
            self.renewing = false;
            for (_, ts) in std::mem::take(&mut self.reads_by_index) {
                refused.extend(ts);
            }
            for t in refused {
                self.out.reads.push((t, Err(not_leader())));
            }
        }
        if !leader {
            self.heard.clear();
            self.removing = None;
        }
        self.was_leader = leader;
    }

    fn maybe_checkpoint(&mut self) -> io::Result<()> {
        let t = &self.tuning;
        let log_bytes = self.node.store().entry_bytes();
        // A follower fetching a snapshot needs the entries after it once it
        // has installed it: the leader keeps them.
        let pin = self.pin_in_use().filter(|_| self.is_leader());
        let max_log = self.max_log();
        // A group of a shared log compacts only once its log has grown:
        // each compaction syncs the shared log, and thousands of groups
        // compacting after every flush would each cost an fsync.
        let pins_log = self.pins_log();
        if pins_log && !self.paused() && self.db.applied_index() < self.applied {
            // The state records the index of commands only, and the log
            // is never compacted past it, so a group whose last entries
            // are a new leader's empty ones would keep them, and every
            // segment after them, for good. Record that they were applied
            // (they change nothing else).
            self.db
                .write_batch_at(&[], Some(self.applied))
                .map_err(io_err)?;
        }
        let small = if self.shared {
            log_bytes < max_log / 2 && !pins_log
        } else {
            self.applied_bytes < t.checkpoint_bytes && log_bytes < max_log
        };
        if small {
            return Ok(());
        }
        let durable = if self.shared {
            // The store freezes the shared engine; compact behind what it
            // made durable.
            self.durable_applied
        } else {
            self.db.limit_freezes_to(self.persisted());
            let d = self.db.checkpoint().map_err(io_err)?;
            self.applied_bytes = 0;
            d
        };
        if durable <= self.node.store().snap_index() {
            return Ok(());
        }
        let mut target = durable;
        if self.is_leader() && log_bytes < t.max_log_bytes && !pins_log {
            // Keep what lagging followers still need, so they catch up
            // without a snapshot.
            let me = self.id();
            for (id, pr) in self.node.raft.prs().iter() {
                if *id != me {
                    target = target.min(pr.matched);
                }
            }
        }
        if let Some(p) = pin
            && log_bytes < max_log
        {
            target = target.min(p);
        }
        self.node.mut_store().compact(target)
    }
}

struct Unpersisted {
    ready: u64,
    job: u64,
    /// The log's last index once the job is durable (lowered if a
    /// conflicting suffix replaces part of it meanwhile).
    last: u64,
    /// The ready changed the term or vote, or installed a snapshot: it
    /// counts only once durable, whatever the [`Ack`].
    sync: bool,
    messages: Vec<Message>,
}

enum Applied {
    Write(Vec<BatchResult>),
    Admin(Result<(), Error>),
    /// Not applied, as what it needs is not there.
    NotYet,
}

/// The entry for a batch: a `Command` holding a `WriteBatch` of the ops'
/// encodings, written as prost would write it (field 1, length-delimited,
/// at both levels), then the leader's stamp (field 11), as prost would
/// write it last.
fn join_batch(
    ops: Vec<(Token, Prepared)>,
    ts: u64,
    retention: u64,
) -> (Vec<u8>, Vec<Token>, Batch) {
    use prost::encoding::{encode_varint, encoded_len_varint};
    const FIELD_1_LEN: u8 = (1 << 3) | 2;
    let field = |n: usize| 1 + encoded_len_varint(n as u64) + n;
    let len: usize = ops.iter().map(|(_, p)| field(p.encoded.len())).sum();
    let mut data =
        Vec::with_capacity(field(len) + 2 + encoded_len_varint(ts) + encoded_len_varint(retention));
    data.push(FIELD_1_LEN); // Command.write
    encode_varint(len as u64, &mut data);
    let mut tokens = Vec::with_capacity(ops.len());
    let mut batch = Batch {
        ops: Vec::with_capacity(ops.len()),
        origins: Vec::with_capacity(ops.len()),
        ts,
        retention,
    };
    for (t, p) in ops {
        data.push(FIELD_1_LEN); // WriteBatch.ops
        encode_varint(p.encoded.len() as u64, &mut data);
        data.extend_from_slice(&p.encoded);
        tokens.push(t);
        batch.ops.push(p.op);
        batch.origins.push(p.origin);
    }
    data.push(11 << 3); // Command.ts, a varint
    encode_varint(ts, &mut data);
    if retention != 0 {
        data.push(13 << 3); // Command.cdc_retention_ms, a varint
        encode_varint(retention, &mut data);
    }
    (data, tokens, batch)
}

fn batch_from_pb(index: u64, b: ipb::WriteBatch, ts: u64, retention: u64) -> io::Result<Batch> {
    let bad = |e: String| io::Error::new(io::ErrorKind::InvalidData, e);
    let mut batch = Batch {
        ops: Vec::with_capacity(b.ops.len()),
        origins: Vec::with_capacity(b.ops.len()),
        ts,
        retention,
    };
    for op in b.ops {
        let origin = wire::origin_from_pb(op.origin.clone())
            .map_err(|e| bad(format!("bad origin at {index}: {e}")))?;
        batch.origins.push(origin);
        batch
            .ops
            .push(wire::batch_op_from_pb(op).map_err(|e| bad(format!("bad op at {index}: {e}")))?);
    }
    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::vfs::SimVfs;
    use zeta_core::{Txn, WriteOp, tuple};

    /// A log writer that can be stopped: from then on, what it is given
    /// never becomes durable. With [`Ack::Memory`] it still counts.
    #[derive(Default)]
    struct StoppableWriter {
        stopped: std::sync::atomic::AtomicBool,
        submitted: std::sync::atomic::AtomicU64,
        inner: InlineWriter,
    }

    impl crate::log::LogWriter for StoppableWriter {
        fn submit(&self, job: crate::log::LogJob) -> io::Result<()> {
            self.submitted
                .store(job.number, std::sync::atomic::Ordering::Relaxed);
            if self.stopped.load(std::sync::atomic::Ordering::Relaxed) {
                return Ok(());
            }
            self.inner.submit(job)
        }

        fn wait_all(&self) -> io::Result<()> {
            Ok(())
        }

        fn wait_for(&self, _: u64) -> io::Result<()> {
            Ok(())
        }

        fn completed(&self) -> io::Result<u64> {
            self.inner.completed()
        }

        fn written(&self) -> io::Result<u64> {
            Ok(self.submitted.load(std::sync::atomic::Ordering::Relaxed))
        }
    }

    /// A group's only voter elects itself. Until the term it leads is
    /// durable it sends nothing of that term: after a crash it would lead
    /// the same term again, and a learner could keep an entry that the
    /// voter has since replaced by another (E-0290, raft-rs issue 613).
    // spec: R-REPL-5, R-VER-6
    #[test]
    fn a_lone_voter_sends_nothing_of_a_term_it_could_forget() {
        for ack in [Ack::Disk, Ack::Memory { forgetful: false }] {
            let cfg = ReplicaConfig {
                id: 1,
                members: Members {
                    voters: vec![1],
                    learners: vec![2],
                },
                db: DbOptions::default(),
                tuning: Tuning::default(),
                seed: 1,
                record_applied: false,
                hlc: Arc::new(zeta_core::hlc::Hlc::logical()),
                ack,
            };
            let vfs = Arc::new(SimVfs::new());
            let writer = Arc::new(StoppableWriter::default());
            let mut r = Replica::open_with_writer(cfg, vfs.clone(), vfs, writer.clone()).unwrap();
            r.handle_ready().unwrap();
            writer
                .stopped
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let mut sent = Vec::new();
            for _ in 0..100 {
                if r.is_leader() {
                    break;
                }
                r.tick();
                r.handle_ready_with(Some(&mut |m| sent.extend(m)), None)
                    .unwrap();
            }
            assert!(r.is_leader());
            // As if the learner had answered, so that it is sent the entry.
            let mut m = Message::default();
            m.set_msg_type(MessageType::MsgAppendResponse);
            (m.from, m.to, m.term, m.index) = (2, 1, r.term(), r.last_index());
            r.step(m);
            r.propose(Proposal::CreateKeyspace(
                1,
                "k".into(),
                vec![],
                true,
                String::new(),
                1,
            ));
            r.handle_ready_with(Some(&mut |m| sent.extend(m)), None)
                .unwrap();
            sent.extend(r.take_output().messages);
            assert!(
                sent.is_empty(),
                "sent before its term was durable: {sent:?}"
            );
        }
    }

    /// Logs written before transactions shared entries hold one
    /// transaction per entry (`Command.txn`); a replica still applies them
    /// (E-0092).
    // spec: R-STOR-4, R-TXN-1
    #[test]
    fn an_entry_of_one_transaction_from_older_logs_still_applies() {
        let cfg = ReplicaConfig {
            id: 1,
            members: Members::voters(vec![1]),
            db: DbOptions::default(),
            tuning: Tuning::default(),
            seed: 1,
            record_applied: false,
            hlc: Arc::new(zeta_core::hlc::Hlc::logical()),
            ack: Ack::Disk,
        };
        let mut r = Replica::open(cfg, Arc::new(SimVfs::new())).unwrap();
        let settle = |r: &mut Replica| {
            for _ in 0..5 {
                r.handle_ready().unwrap();
            }
        };
        for _ in 0..100 {
            if r.is_leader() {
                break;
            }
            r.tick();
            settle(&mut r);
        }
        assert!(r.is_leader());
        r.propose(Proposal::CreateKeyspace(
            1,
            "k".into(),
            vec![],
            true,
            String::new(),
            1,
        ));
        settle(&mut r);
        let put = |pk: u64, v: u8| WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![pk],
            value: vec![v],
            keys: None,
            cond: None,
            ttl_ms: None,
        };
        let txn = Txn {
            conditions: vec![],
            ops: vec![put(1, 7), put(2, 8)],
        };
        let data = ipb::Command {
            cmd: Some(ipb::command::Cmd::Txn(wire::txn_to_pb(&txn))),
            origin: None,
            ts: 0,
            groups: 0,
            cdc_retention_ms: 0,
        }
        .encode_to_vec();
        r.node.propose(vec![], data).unwrap();
        settle(&mut r);
        for (pk, v) in [(1u64, 7u8), (2, 8)] {
            let rec = r.db().get("k", &tuple![pk]).unwrap();
            assert_eq!(rec.map(|r| r.value), Some(vec![v]), "record {pk}");
        }
    }

    /// A node back from an unclean stop does not take its own stall for a
    /// dead leader, does give up on one it no longer hears, and counts as
    /// lacking entries until it holds what its leader, asked since, says is
    /// committed.
    // spec: R-STOR-3, R-HA-3
    #[test]
    fn a_forgetful_replica_waits_for_a_leader_that_can_tell() {
        let forgetful = || {
            let cfg = ReplicaConfig {
                id: 1,
                members: Members::voters(vec![1, 2, 3]),
                db: DbOptions::default(),
                tuning: Tuning::default(),
                seed: 1,
                record_applied: false,
                hlc: Arc::new(zeta_core::hlc::Hlc::logical()),
                ack: Ack::Memory { forgetful: true },
            };
            Replica::open(cfg, Arc::new(SimVfs::new())).unwrap()
        };
        let from_leader = |t: MessageType| {
            let mut m = Message::default();
            m.set_msg_type(t);
            (m.from, m.to, m.term) = (2, 1, 2);
            m
        };
        let settle = |r: &mut Replica| {
            r.handle_ready().unwrap();
            r.tick();
            r.handle_ready().unwrap();
        };

        let mut r = forgetful();
        r.step(from_leader(MessageType::MsgHeartbeat));
        let limit = RECOVERY_TICKS * r.tuning.election_ticks as u64;
        r.tick_elapsed(limit * 10);
        assert!(r.recovering(), "gave up after a stall");
        for _ in 1..limit {
            assert!(r.recovering());
            r.tick();
        }
        assert!(!r.recovering() && r.lacking());

        // The leader has committed up to 2 entries past this log. What it
        // sends does not say so: only its answer to the question does.
        let mut r = forgetful();
        let first = r.last_index();
        let log_term = r.node.raft.raft_log.term(first).unwrap();
        let append = |index: u64, log_term: u64, terms: &[u64], commit: u64| {
            let mut m = from_leader(MessageType::MsgAppend);
            (m.index, m.log_term, m.commit) = (index, log_term, commit);
            for (i, &term) in (index + 1..).zip(terms) {
                let mut e = raft::prelude::Entry::default();
                (e.index, e.term) = (i, term);
                m.entries.push(e);
            }
            m
        };
        let question = |r: &mut Replica| {
            settle(r);
            let sent = r.take_output().messages;
            let mut asked = sent
                .into_iter()
                .filter(|m| m.get_msg_type() == MessageType::MsgReadIndex);
            asked.next().map(|m| m.entries[0].data.to_vec())
        };
        let answer = |ctx: &[u8], index: u64| {
            let mut m = from_leader(MessageType::MsgReadIndexResp);
            m.index = index;
            m.entries.push(raft::prelude::Entry {
                data: ctx.to_vec().into(),
                ..Default::default()
            });
            m
        };
        r.step(append(first, log_term, &[2], first + 1));
        let ctx = question(&mut r).expect("asks its leader");
        assert!(r.recovering() && r.committed() == first + 1);
        for _ in 0..CATCH_UP_RETRY_TICKS {
            r.tick();
        }
        let again = question(&mut r).expect("asks again without an answer");
        assert_eq!(ctx, again, "a late answer would not count");
        // One to a question from before the node stopped says too little.
        r.step(answer(&[7; 16], first));
        settle(&mut r);
        assert!(r.recovering());
        r.step(answer(&ctx, first + 2));
        settle(&mut r);
        assert!(r.recovering() && r.lacking(), "one entry is missing");
        r.step(append(first + 1, 2, &[2], first + 2));
        settle(&mut r);
        assert!(!r.recovering() && !r.lacking());
    }

    /// A replica that loads a snapshot, and so applies nothing, hears of a
    /// change of the members. It does not stand for election by those from
    /// before, but votes once it no longer hears its leader. When its log
    /// reaches past the snapshot, it drops that and goes on applying.
    // spec: R-REPL-3, R-REPL-4, R-HA-3
    #[test]
    fn a_replica_with_outdated_members_votes_but_does_not_stand() {
        let members = Members::voters(vec![1, 2, 3]);
        let cfg = ReplicaConfig {
            id: 2,
            members: Members::default(),
            db: DbOptions::default(),
            tuning: Tuning::default(),
            seed: 1,
            record_applied: false,
            hlc: Arc::new(zeta_core::hlc::Hlc::logical()),
            ack: Ack::Disk,
        };
        let vfs = Arc::new(SimVfs::new());
        let mut store = crate::store::Store::open(
            &cfg,
            &[(0, members.clone()), (1, members)],
            vfs.clone(),
            vfs,
            Arc::new(crate::log::InlineWriter::default()),
        )
        .unwrap();
        let mut r = store.replica_mut(1).unwrap();
        let settle = |r: &mut Replica| {
            for _ in 0..3 {
                r.handle_ready().unwrap();
            }
        };
        let from = |from: u64, term: u64, t: MessageType| {
            let mut m = Message::default();
            m.set_msg_type(t);
            (m.from, m.to, m.term) = (from, 2, term);
            m
        };
        let first = r.last_index();
        let log_term = r.node.raft.raft_log.term(first).unwrap();
        let snap = first + 6;

        let mut m = from(1, 2, MessageType::MsgSnapshot);
        let s = m.mut_snapshot();
        s.data = [STREAMED_SNAPSHOT, &[0; 16]].concat().into();
        (s.mut_metadata().index, s.mut_metadata().term) = (snap, 2);
        s.mut_metadata().mut_conf_state().voters = vec![1, 2, 3];
        r.step(m);
        assert!(r.paused());

        // The next leader still has the entries, and sends some.
        let append = |after: u64, to: u64| {
            let mut m = from(3, 3, MessageType::MsgAppend);
            let term = if after == first { log_term } else { 3 };
            (m.index, m.log_term, m.commit) = (after, term, to);
            for i in after + 1..=to {
                let mut e = Entry::default();
                (e.index, e.term) = (i, 3);
                if i == first + 1 {
                    let mut cc = ConfChangeV2::default();
                    let mut single = ConfChangeSingle::default();
                    single.set_change_type(ConfChangeType::AddLearnerNode);
                    single.node_id = 4;
                    cc.mut_changes().push(single);
                    e.set_entry_type(EntryType::EntryConfChangeV2);
                    e.data = prost::Message::encode_to_vec(&cc).into();
                }
                m.entries.push(e);
            }
            m
        };
        r.step(append(first, first + 2));
        settle(&mut r);
        assert_eq!((r.committed(), r.applied), (first + 2, first));
        assert!(r.members_outdated());

        // That leader falls silent. Long enough to stand for election twice.
        r.take_output();
        for _ in 0..4 * r.tuning.election_ticks {
            r.tick();
            settle(&mut r);
            assert!(r.paused() && r.node.raft.state == StateRole::Follower);
        }
        r.campaign();
        r.step(from(3, 3, MessageType::MsgTimeoutNow));
        assert_eq!(r.node.raft.state, StateRole::Follower);
        r.take_output();
        let mut ask = from(1, 4, MessageType::MsgRequestPreVote);
        (ask.index, ask.log_term) = (first + 9, 3);
        r.step(ask);
        settle(&mut r);
        let vote = r.take_output().messages.into_iter();
        let mut vote = vote.filter(|m| m.get_msg_type() == MessageType::MsgRequestPreVoteResponse);
        assert!(vote.next().is_some_and(|m| m.to == 1 && !m.reject));

        // Its log comes to hold more than the snapshot has.
        r.step(append(first + 2, snap + 1));
        settle(&mut r);
        r.tick();
        settle(&mut r);
        assert!(!r.paused());
        assert_eq!(r.applied, snap + 1);
        assert_eq!(r.conf(), (vec![1, 2, 3], vec![4]));
    }

    /// A leader does not count what a node acknowledged before it stopped
    /// uncleanly once that node asked how far it has to catch up. Otherwise
    /// an entry not committed when it asked could be committed on the word
    /// of a node that forgot it, and votes again (E-0257). Only groups of
    /// more than three voters can get there: in one of three, an
    /// acknowledgement of one follower commits.
    // spec: R-STOR-3, R-HA-1
    #[test]
    fn a_leader_does_not_count_what_a_node_forgot() {
        let cfg = ReplicaConfig {
            id: 1,
            members: Members::voters(vec![1, 2, 3, 4, 5]),
            db: DbOptions::default(),
            tuning: Tuning::default(),
            seed: 1,
            record_applied: false,
            hlc: Arc::new(zeta_core::hlc::Hlc::logical()),
            ack: Ack::Memory { forgetful: false },
        };
        let mut r = Replica::open(cfg, Arc::new(SimVfs::new())).unwrap();
        let from = |from: u64, term: u64, t: MessageType| {
            let mut m = Message::default();
            m.set_msg_type(t);
            (m.from, m.to, m.term) = (from, 1, term);
            m
        };
        // Everyone votes for it, whenever it asks.
        for _ in 0..200 {
            r.tick();
            r.handle_ready().unwrap();
            for m in r.take_output().messages {
                let t = match m.get_msg_type() {
                    MessageType::MsgRequestPreVote => MessageType::MsgRequestPreVoteResponse,
                    MessageType::MsgRequestVote => MessageType::MsgRequestVoteResponse,
                    _ => continue,
                };
                r.step(from(m.to, m.term, t));
            }
            r.handle_ready().unwrap();
            if r.is_leader() {
                break;
            }
        }
        assert!(r.is_leader());
        let term = r.term();
        let holds = |id: u64, index: u64| {
            let mut m = from(id, term, MessageType::MsgAppendResponse);
            m.index = index;
            m
        };
        // The leader's first entry; node 2 acknowledges it, and stops.
        let (before, entry) = (r.committed(), r.last_index());
        assert!(entry > before);
        r.step(holds(2, entry));
        // Back without it, node 2 asks how far it has to catch up.
        let mut ask = from(2, 0, MessageType::MsgReadIndex);
        ask.index = before;
        ask.entries.push(raft::prelude::Entry {
            data: vec![7; 16].into(),
            ..Default::default()
        });
        r.step(ask);
        // With node 3 only two hold the entry.
        r.step(holds(3, entry));
        r.handle_ready().unwrap();
        assert_eq!(r.committed(), before, "counted what node 2 forgot");
        r.step(holds(2, entry));
        r.handle_ready().unwrap();
        assert_eq!(r.committed(), entry);
    }

    /// A replica reopened with a fresh clock never gives out a timestamp at
    /// or below a commit it applied before the restart.
    // spec: R-TXN-10
    #[test]
    fn a_reopened_replica_starts_its_clock_past_its_commits() {
        let vfs: Arc<dyn zeta_core::vfs::Vfs> = Arc::new(SimVfs::new());
        let cfg = |hlc: &Arc<zeta_core::hlc::Hlc>| ReplicaConfig {
            id: 1,
            members: Members::voters(vec![1]),
            db: DbOptions::default(),
            tuning: Tuning::default(),
            seed: 1,
            record_applied: false,
            hlc: hlc.clone(),
            ack: Ack::Disk,
        };
        let first = Arc::new(zeta_core::hlc::Hlc::logical());
        let mut r = Replica::open(cfg(&first), vfs.clone()).unwrap();
        for _ in 0..100 {
            if r.is_leader() {
                break;
            }
            r.tick();
            for _ in 0..5 {
                r.handle_ready().unwrap();
            }
        }
        assert!(r.is_leader());
        r.propose(Proposal::CreateKeyspace(
            1,
            "k".into(),
            vec![],
            true,
            String::new(),
            1,
        ));
        for _ in 0..5 {
            r.handle_ready().unwrap();
        }
        let committed = r.db().commit_ts();
        assert!(committed > 0, "the keyspace committed at a timestamp");
        // Make the state durable, so the reopened replica starts from it
        // rather than applying the log again.
        r.db().checkpoint().unwrap();
        while r.db().background_work().unwrap() {}
        drop(r);
        let second = Arc::new(zeta_core::hlc::Hlc::logical());
        let r = Replica::open(cfg(&second), vfs).unwrap();
        assert_eq!(r.db().commit_ts(), committed, "the state is durable");
        assert!(
            second.now() > committed,
            "the clock starts past the commits"
        );
    }

    /// An idle group's leader moves the commit timestamp up to its clock
    /// once it falls more than a second behind, with one entry, and adds
    /// none while the group is recent.
    // spec: R-TXN-10
    #[test]
    fn an_idle_leader_keeps_the_commit_timestamp_up_with_its_clock() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use zeta_core::hlc::{Hlc, from_millis, millis};
        let wall = Arc::new(AtomicU64::new(1_000_000));
        let w = wall.clone();
        let cfg = ReplicaConfig {
            id: 1,
            members: Members::voters(vec![1]),
            db: DbOptions::default(),
            tuning: Tuning::default(),
            seed: 1,
            record_applied: false,
            hlc: Arc::new(Hlc::new(Arc::new(move || w.load(Ordering::Relaxed)))),
            ack: Ack::Disk,
        };
        let mut r = Replica::open(cfg, Arc::new(SimVfs::new())).unwrap();
        let step = |r: &mut Replica| {
            r.tick();
            for _ in 0..5 {
                r.handle_ready().unwrap();
            }
        };
        while !r.is_leader() {
            step(&mut r);
        }
        r.propose(Proposal::CreateKeyspace(
            1,
            "k".into(),
            vec![],
            true,
            String::new(),
            1,
        ));
        for _ in 0..5 {
            step(&mut r);
        }
        // Recent: no entries, however many ticks.
        let index = r.db().applied_index();
        wall.fetch_add(900, Ordering::Relaxed);
        for _ in 0..50 {
            step(&mut r);
        }
        assert_eq!(r.db().applied_index(), index, "nothing while recent");
        // Idle past a second: one entry brings it up to the clock.
        wall.fetch_add(4_000, Ordering::Relaxed);
        for _ in 0..50 {
            step(&mut r);
        }
        assert_eq!(r.db().applied_index(), index + 1, "one entry");
        assert_eq!(millis(r.db().commit_ts()), wall.load(Ordering::Relaxed));
        assert!(r.db().resolved_ts().unwrap() >= from_millis(wall.load(Ordering::Relaxed)));
    }
}
