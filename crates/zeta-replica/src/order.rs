//! Order between groups (R-TXN-6, `proposals/ordered-groups.md`).
//!
//! A transaction gets one place in an order that the groups it touches
//! agree on before any of them logs it. Each then logs its part with the
//! place, runs it once everything before it on the same records is decided,
//! and tells the others yes or no. It happened if all said yes at the same
//! place. There are no locks. A transaction waits for those with an earlier place,
//! and, for a limited time, for those whose place is not agreed yet and may
//! be earlier. So there are no deadlocks.
//!
//! [`Queue`] is what every replica of a group works out from its log.
//! [`Leader`] is what only a leader holds, in memory: times reserved for
//! transactions that are not in the log yet. [`Group`] is one replica with
//! both. It does no I/O: messages and entries go in and come out, and the
//! caller says what time it is (R-EXEC-3).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use prost::Message as _;
use zeta_core::coord::{self, Share};
use zeta_core::hlc;
use zeta_core::map::Map;
use zeta_core::{Error, Origin, Tuple, Txn, TxnOutcome, TxnPart, WriteOutcome};

mod line;
mod reads;
mod store;
pub use line::key;
use line::{Line, keys};
use reads::Busy;
pub use reads::Reads;
pub use store::Engine;
pub(crate) use store::{Ordered, now_ms};
pub use store::{message_from_pb, message_to_pb};

/// A transaction's place in the order. No two groups reserve the same, and
/// neither do two leaders of one group, as each starts above the times that
/// the log lets those before it give out ([`Entry::Reserved`]). So no two
/// transactions have the same. The timestamp alone says which group it is
/// from ([`GROUP_BITS`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place {
    pub ts: u64,
    pub group: u32,
}

/// The lowest bits of a time that a group reserves are its number plus one: no
/// other group reserves the same, and none is the start of a millisecond, where
/// the records that expire then are deleted.
const GROUP_BITS: u32 = 10;
/// The most groups that can order transactions with each other.
pub const MAX_GROUPS: u32 = (1 << GROUP_BITS) - 1;

/// The first place after every one with timestamp `ts`.
fn after(ts: u64) -> Place {
    Place {
        ts: ts.saturating_add(1),
        group: 0,
    }
}

/// A transaction, by when its coordinator started it and a random number.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Id {
    pub birth: u64,
    pub nonce: u64,
}

/// Something two transactions can compete for: a record, or a unique key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Name {
    pub keyspace: String,
    /// The unique index; `None` for a record.
    pub index: Option<String>,
    pub key: Tuple,
}

pub type Names = BTreeSet<Name>;

/// What a part names.
#[derive(Clone)]
struct Named {
    /// What stands for it in a [`Line`].
    keys: Arc<[u64]>,
    /// Whether unique keys are among it.
    unique: bool,
    /// Whether all of it exists. That stays so until it is run: nothing goes
    /// that an open part names. So nothing makes it unfit ([`State::unfit`]).
    exists: bool,
}

impl Named {
    fn of(state: &impl State, part: &Txn) -> Named {
        let Keys {
            all,
            unique,
            exists,
        } = state.keys(part);
        let keys = all.into();
        Named {
            keys,
            unique,
            exists,
        }
    }
}

/// What a leader worked out about a part when it gave it a time.
struct Mine {
    place: Place,
    named: Named,
    busy: Busy,
}

/// Whether a part on any of these records may still be logged with a place
/// before this one.
type Unlogged<'a> = &'a dyn Fn(Place, &[u64]) -> bool;

/// What a part did, or would do.
pub type Ran = Result<Vec<WriteOutcome>, Failed>;

/// As much of `part`, which fails for `unfit` in any case, as may fail before
/// that: its other conditions and, if none is among `unfit`, the operations up
/// to the one that is.
fn before_unfit(part: &Txn, unfit: &Failed) -> Txn {
    let has = |p| unfit.iter().any(|(q, _)| *q == p);
    let conditions = part.conditions.iter().enumerate();
    let conditions = conditions.filter(|(i, _)| !has(TxnPart::Condition(*i)));
    let conditions: Vec<_> = conditions.map(|(_, c)| c.clone()).collect();
    let ops = match conditions.len() == part.conditions.len() {
        true => part.ops.iter().enumerate(),
        false => [].iter().enumerate(),
    };
    let ops = ops.take_while(|(i, _)| !has(TxnPart::Op(*i)));
    Txn {
        conditions,
        ops: ops.map(|(_, op)| op.clone()).collect(),
    }
}

/// Why a part failed: for `unfit`, and for what came of [`before_unfit`].
fn why(unfit: &Failed, ran: Ran) -> Failed {
    let known = |i: usize| unfit.iter().any(|(p, _)| *p == TxnPart::Condition(i));
    let mut failed = match ran {
        Ok(_) => return unfit.clone(),
        Err(f) if !matches!(unfit[..], [(TxnPart::Condition(_), _), ..]) => return f,
        Err(f) => f,
    };
    // The conditions as the whole part numbers them.
    let mut rest = (0..).filter(|i| !known(*i));
    let mut at = Vec::new();
    for (p, _) in &mut failed {
        if let TxnPart::Condition(i) = p {
            while at.len() <= *i {
                at.extend(rest.next());
            }
            *i = at[*i];
        }
    }
    failed.extend(unfit.iter().cloned());
    failed.sort_by_key(|(p, _)| match p {
        TxnPart::Condition(i) | TxnPart::Op(i) => *i,
    });
    failed
}

/// What a transaction does in one group.
#[derive(Debug)]
pub struct Body {
    txn: Txn,
    encoded: OnceLock<Bytes>,
}

impl Body {
    /// As the log and other nodes get it. It is encoded only the first time,
    /// which is best not on the group's thread.
    pub fn encoded(&self) -> &Bytes {
        let encode = || zeta_proto::txn_to_pb(&self.txn).encode_to_vec().into();
        self.encoded.get_or_init(encode)
    }
}

impl Body {
    /// One that came encoded like this.
    pub fn with(txn: Txn, encoded: Bytes) -> Body {
        Body {
            txn,
            encoded: encoded.into(),
        }
    }
}

impl From<Txn> for Body {
    fn from(txn: Txn) -> Self {
        Body {
            txn,
            encoded: OnceLock::new(),
        }
    }
}

impl std::ops::Deref for Body {
    type Target = Txn;

    fn deref(&self) -> &Txn {
        &self.txn
    }
}

impl AsRef<Txn> for Body {
    fn as_ref(&self) -> &Txn {
        &self.txn
    }
}

impl PartialEq for Body {
    fn eq(&self, other: &Self) -> bool {
        self.txn == other.txn
    }
}

/// Where a client session sent a transaction (R-API-6). Only the first group
/// that it names knows, and keeps the reply: the one that has the session.
#[derive(Clone, Debug, PartialEq)]
pub struct Sent {
    pub origin: Origin,
    /// What each of its groups has of the whole, if there are several, to put
    /// the reply together.
    pub shares: Arc<[Share]>,
}

impl From<Origin> for Sent {
    fn from(origin: Origin) -> Sent {
        Sent {
            origin,
            shares: [].into(),
        }
    }
}

/// A part whose turn has come.
#[derive(Clone)]
pub struct Job {
    pub place: Place,
    pub part: Arc<Body>,
    /// What stands for all it depends on or changes. Two with one in common
    /// must run in their order.
    pub keys: Arc<[u64]>,
    /// See [`Turn::Now`].
    pub unheld: bool,
    pub todo: Todo,
    id: Id,
    /// Dropped once it has run.
    _busy: Busy,
}

#[derive(Clone, Copy)]
pub enum Todo {
    /// Decide it, as no other group has a say in it, do it if it works out,
    /// and keep the reply if a client session sent it.
    Run(Option<Origin>),
    /// Say what it would do.
    Try,
    /// It has happened: do it. It worked out when tried.
    Do,
}

/// Most to run in one go.
const MAX_BATCH: usize = 1024;
/// It takes no more once the values it carries are this long.
const MAX_BATCH_BYTES: usize = 4 << 20;

/// What is to run in one go.
#[derive(Clone, Default)]
struct Batch {
    jobs: Vec<Job>,
    bytes: usize,
    /// What the jobs are about, and which is the last of them.
    about: Map<u64, Place>,
}

impl Batch {
    fn full(&self) -> bool {
        self.jobs.len() >= MAX_BATCH || self.bytes >= MAX_BATCH_BYTES
    }

    /// Make room for `n` jobs, most of them about one or two records.
    fn expect(&mut self, n: usize) {
        self.jobs.reserve(n);
        self.about.reserve(2 * n);
    }

    fn about(&self, keys: &[u64]) -> bool {
        keys.iter().any(|k| self.about.contains_key(k))
    }

    /// Whether the jobs that are about any of these have earlier places.
    fn all_before(&self, keys: &[u64], p: Place) -> bool {
        let mut last = keys.iter().filter_map(|k| self.about.get(k));
        last.all(|last| *last < p)
    }

    fn push(&mut self, j: Job) {
        assert!(
            self.all_before(&j.keys, j.place),
            "those on the same records run in order"
        );
        self.about.extend(j.keys.iter().map(|k| (*k, j.place)));
        self.bytes += j.part.values_len();
        self.jobs.push(j);
    }
}

/// Whether the turn of a part has come.
enum Turn {
    /// It has, and it is about these ([`Job::keys`]). Also whether it names
    /// unique keys that nobody holds, which it then need not look up again.
    Now(Arc<[u64]>, bool),
    /// As soon as the jobs so far have run.
    Next,
    /// Another one on the same records is before it.
    Behind,
    /// Others may be before it on a record that it found.
    Unclear,
}

/// What [`Queue::advance`] answered.
#[derive(Default)]
struct Answered {
    ids: Vec<Id>,
    /// Those of this group alone, which it forgets at once: each is sent to
    /// it once, so nothing can ask about it again.
    alone: Vec<(Id, Answer)>,
}

/// Why a part did not work out, as in `TxnOutcome::Aborted`.
pub type Failed = Vec<(TxnPart, Error)>;

/// See [`State::keys`].
pub struct Keys {
    pub all: Vec<u64>,
    /// Whether any is a unique key.
    pub unique: bool,
    /// Whether the keyspaces and indexes are known to exist.
    pub exists: bool,
}

/// A group's records, with their history.
pub trait State {
    /// The records and unique keys `part` names. All that it depends on or
    /// changes is among them, but for what [`State::found`] says.
    fn names(&self, part: &Txn) -> Names;
    /// The [`key`] of each of them.
    fn keys(&self, part: &Txn) -> Keys {
        let names = self.names(part);
        Keys {
            all: keys(&names),
            unique: names.iter().any(|n| n.index.is_some()),
            exists: false,
        }
    }
    /// The records that hold the unique keys among `names` as of `place`,
    /// also those that have expired but were not deleted yet. A part depends
    /// on them without naming them.
    fn found(&self, place: Place, names: &Names) -> Names;
    /// The [`key`] of each of those for what `part` names.
    fn found_by(&self, place: Place, part: &Txn) -> Vec<u64> {
        keys(&self.found(place, &self.names(part)))
    }
    /// Why `part` cannot work out whatever the records are, as it names what
    /// does not exist by now. Asked as it is logged, so every replica says the
    /// same, and it stays so if that is created later. If it is `None`,
    /// nothing created later changes what the part does.
    fn unfit(&self, _: &Txn) -> Option<Failed> {
        None
    }
    /// Do these, each as of its place, whatever later ones have done. Those
    /// with a key in common are in the order of their places. Returns what
    /// came of each, but of those that are only done.
    fn run(&mut self, all: &[Job]) -> Vec<Option<Ran>>;
    /// The one at `place`, which was tried, did not happen.
    fn drop_kept(&mut self, _: Place) {}
    /// Whether it still has what any came to when tried.
    fn keeps_any(&self) -> bool {
        false
    }
    /// What a request sent in a client session gets instead of being run, if
    /// it was run before or cannot be (R-API-6).
    fn replied(&self, _: Origin) -> Option<Result<TxnOutcome, Error>> {
        None
    }
    /// A request sent in a session is in the log.
    fn sent(&mut self, _: Origin) {}
    /// It has run: keep the reply.
    fn remember(&mut self, _: Origin, _: &TxnOutcome) {}
    /// Whether a record that it has may expire by then.
    fn expires_by(&self, _now_ms: u64) -> bool {
        false
    }
    /// A keyspace that `part` names and that this group gave another one.
    fn gave_away(&self, _: &Txn) -> Option<String> {
        None
    }
    /// Whether the shard is here that has a session.
    fn has_shard(&self, _: u32) -> bool {
        true
    }
    /// Whether what it said so far means something: not once it failed.
    fn sound(&self) -> bool {
        true
    }
}

/// An entry of a group's log.
#[derive(Clone, Debug, PartialEq)]
pub enum Entry {
    /// The group's part of a transaction. Those on the same records are in
    /// the order of their places.
    Part {
        id: Id,
        place: Place,
        /// The first is that of what the transaction names first.
        groups: Vec<u32>,
        part: Arc<Body>,
        /// Where a client session sent it, if this is the first group.
        origin: Option<Sent>,
    },
    /// The group will never log a part of this transaction.
    Refused(Id),
    /// Which transactions of several groups happened.
    Outcomes(Vec<(Id, bool)>),
    /// The same for one that a session sent, with the reply to keep.
    Reply {
        id: Id,
        origin: Origin,
        outcome: TxnOutcome,
    },
    /// No later part has a place at or below this timestamp.
    Closed(u64),
    /// Later leaders start above this timestamp. This one gives out times and
    /// answers reads up to it, and no further.
    Reserved(u64),
    /// No later part is of a transaction started at or before this.
    TooOld(u64),
    /// No other group will ask about these again.
    Forgotten(Vec<Id>),
}

/// What a group says about a transaction, once that is final. Leaders of a
/// group may differ in one way: one says [`Answer::Never`] if it heard that
/// the groups do not have it at one place before it came to its own part, and
/// another what that part would have done. The outcome is the same.
#[derive(Clone, Debug, PartialEq)]
pub enum Answer {
    Yes {
        place: Place,
        outcomes: Vec<WriteOutcome>,
    },
    No {
        place: Place,
        failed: Failed,
    },
    /// It did not happen, and not because of its own conditions.
    Never,
}

impl Answer {
    /// What group `to` of a transaction's needs of it: all of it if that is the
    /// first, which may have to keep the reply.
    fn told(&self, groups: &[u32], to: u32) -> Answer {
        match groups.first() {
            Some(g) if *g == to => self.clone(),
            _ => self.bare(),
        }
    }

    fn bare(&self) -> Answer {
        match self {
            Answer::Yes { place, .. } => Answer::Yes {
                place: *place,
                outcomes: Vec::new(),
            },
            Answer::No { place, .. } => Answer::No {
                place: *place,
                failed: Vec::new(),
            },
            Answer::Never => Answer::Never,
        }
    }
}

#[derive(Clone, Debug)]
pub enum Message {
    /// A group's part, from the coordinator.
    Part {
        id: Id,
        groups: Vec<u32>,
        part: Arc<Body>,
        origin: Option<Sent>,
    },
    /// What a session's request was told before under another id, or why it
    /// is refused: it was not run again.
    Replied {
        id: Id,
        reply: Result<TxnOutcome, Error>,
        /// Not before its place, if it was run.
        ts: u64,
    },
    /// The time `from` reserved, or the place its log has if `logged`.
    Time {
        id: Id,
        from: u32,
        place: Place,
        logged: bool,
    },
    Answer {
        id: Id,
        from: u32,
        answer: Answer,
    },
    /// `from` waits for an answer. `refuse`: long enough that a part which
    /// is not in the log should be refused.
    Ask {
        id: Id,
        from: u32,
        refuse: bool,
    },
    /// The answer to that of a group that has no part of it in its log, and
    /// never will: it never had one, or every group has logged the outcome
    /// and it forgot. Only a leader that still leads can tell which, so
    /// this decides nothing until its log says so.
    Gone {
        id: Id,
    },
    /// `from` has the outcome in its log and wants to forget it.
    May {
        id: Id,
        from: u32,
    },
    /// `from` will never ask about it again.
    Done {
        id: Id,
        from: u32,
    },
    /// A single group refused it, before anything was logged. So whoever
    /// sends a part of one group alone sends it once: another copy could
    /// still run.
    Overloaded {
        id: Id,
    },
    /// To the client: this replica does not lead group `from`, or no longer,
    /// or the group is not ordered yet. It logged nothing of the part.
    NotYet {
        id: Id,
        from: u32,
    },
    /// Of a shard that moves from group to group, not of a transaction.
    Shard(ShardMessage),
}

/// A shard passes to another group ([`crate::Replica`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardMessage {
    pub what: Moving,
    pub shard: u32,
    /// How many times it was given, this one included.
    pub term: u32,
    pub to: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moving {
    /// To the group that has it: give it to `to`.
    Move,
    /// To `to`: `from` gave it to you. Nobody reads there at `ts` or above.
    Take { from: u32, ts: u64 },
    /// To the group that gave it: `to` has it.
    Taken,
    /// To the meta group: `to` has it.
    Moved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum To {
    Group(u32),
    /// Whoever sent the transaction.
    Client,
}

/// Limits of one group.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Most transactions reserved, being logged or undecided at once.
    pub waiting: usize,
    /// Most transactions others may tell us about before we know them.
    pub early: usize,
    /// Most transactions remembered, finished ones included.
    pub remembered: usize,
    /// Most transactions in one entry of outcomes, or forgotten at once.
    pub batch: usize,
    /// Most bytes to keep of what undecided transactions would write. Those
    /// beyond that are worked out again once they are decided.
    pub kept: usize,
    /// Most transactions of which something is yet to be stored.
    pub unstored: usize,
    /// How long to wait for another group before asking.
    pub ask_ms: u64,
    /// How long to wait for another group before refusing.
    pub refuse_ms: u64,
    /// How long a group with nothing to log goes without closing its order
    /// up to now. Whatever is logged closes it too.
    pub close_ms: u64,
    /// How far ahead to reserve time. No longer than an election takes at
    /// least: whoever leads after a crash begins at the end of it.
    pub reserve_ms: u64,
    /// How long after it started a transaction may still be logged.
    pub remember_ms: u64,
}

impl Limits {
    /// The latest timestamp to accept from others. A new leader may be as
    /// far ahead of its clock as the one before it reserved.
    fn latest(&self, now_ms: u64) -> u64 {
        hlc::from_millis(now_ms + self.reserve_ms + hlc::MAX_CLOCK_JUMP_MS)
    }
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            waiting: 4096,
            early: 4096,
            remembered: 1 << 20,
            batch: 1024,
            kept: 16 << 20,
            unstored: 2048,
            ask_ms: 100,
            refuse_ms: 1_000,
            close_ms: 200,
            reserve_ms: 500,
            remember_ms: 60_000,
        }
    }
}

/// A part in the log that has not finished.
#[derive(Clone)]
struct Waiting {
    id: Id,
    groups: Vec<u32>,
    part: Arc<Body>,
    origin: Option<Sent>,
    named: Named,
    /// While this replica leads.
    busy: Busy,
    /// What each group said, this one included.
    answers: BTreeMap<u32, Answer>,
    /// What failed in it as it was logged. `part` and `named` then are only
    /// what is left to look at ([`before_unfit`]).
    unfit: Option<Failed>,
    decided: Option<bool>,
    /// It is in the batch that runs next.
    trying: bool,
    /// To be forgotten as soon as it has run.
    forgotten: bool,
}

impl Waiting {
    /// Whether its turn is all it waits for: no other group has a say in it.
    fn alone(&self) -> bool {
        self.groups.len() == 1 && self.unfit.is_none()
    }

    /// Run it, if it is alone.
    fn run(self, place: Place, keys: Arc<[u64]>, unheld: bool) -> Job {
        Job {
            place,
            part: self.part,
            keys,
            unheld,
            todo: Todo::Run(self.origin.map(|o| o.origin)),
            id: self.id,
            _busy: self.busy,
        }
    }

    /// The reply to keep of one at `p` of several groups, if a session sent it
    /// and they all have it there.
    fn reply(&self, p: Place) -> Option<(Origin, TxnOutcome)> {
        let sent = self.origin.as_ref().filter(|_| self.groups.len() > 1)?;
        let said = self.groups.iter().map(|g| match self.answers.get(g)? {
            Answer::Yes { place, outcomes } if *place == p => Some(Ok(outcomes.clone())),
            Answer::No { place, failed } if *place == p => Some(Err(failed.clone())),
            _ => None,
        });
        let said: Vec<_> = said.collect::<Option<_>>()?;
        Some((sent.origin, coord::merge(&*sent.shares, said)))
    }
}

/// What a replica remembers of a transaction in its log.
#[derive(Clone, Debug)]
enum Known {
    Waiting(Place),
    Refused,
    Finished { happened: bool, answer: Answer },
}

#[derive(Clone)]
struct Memory {
    known: Known,
    groups: Vec<u32>,
    /// The log has the outcome, or can always give it again.
    logged: bool,
    /// Until then, the reply to keep, if this group is to and there is one.
    reply: Option<(Origin, TxnOutcome)>,
}

/// What a replica works out from its group's log, and nothing else but
/// other groups' answers, which are final. So a snapshot holds all of it.
#[derive(Clone)]
pub struct Queue<S> {
    group: u32,
    pub state: S,
    /// What runs next. Empty but while entries are taken in.
    now: Batch,
    waiting: BTreeMap<Place, Waiting>,
    /// Those that wait, by record.
    line: Line,
    /// Those that may be able to go on, as something changed for them.
    look: BTreeSet<Place>,
    /// Those that found a record that others may change first. They are
    /// looked at each time.
    stuck: BTreeSet<Place>,
    known: BTreeMap<Id, Memory>,
    /// Finished ones whose outcome the log does not have.
    untold: BTreeSet<Id>,
    /// Whether that got more since [`Ordered::store`] last looked.
    more_untold: bool,
    /// The highest place in the log.
    top: u64,
    closed: u64,
    reserved: u64,
    too_old: u64,
    /// What to store, and whether nothing is stored of it so far: see
    /// [`Queue::take_rows`].
    changed: BTreeMap<Id, bool>,
    marks_changed: bool,
}

impl<S: State> Queue<S> {
    /// Whether every later leader begins after this timestamp.
    fn passed(&self, ts: u64) -> bool {
        self.reserved.max(self.top).max(self.closed) >= ts
    }

    pub fn new(group: u32, state: S) -> Queue<S> {
        assert!(group < MAX_GROUPS, "too many groups");
        Queue {
            group,
            state,
            now: Batch::default(),
            waiting: BTreeMap::new(),
            line: Line::default(),
            look: BTreeSet::new(),
            stuck: BTreeSet::new(),
            known: BTreeMap::new(),
            untold: BTreeSet::new(),
            more_untold: false,
            top: 0,
            closed: 0,
            reserved: 0,
            too_old: 0,
            changed: BTreeMap::new(),
            marks_changed: false,
        }
    }

    /// A group whose records were all written at or before `ts`, outside any
    /// order.
    pub fn after(group: u32, state: S, ts: u64) -> Queue<S> {
        let mut q = Queue::new(group, state);
        (q.top, q.closed) = (ts, ts);
        q
    }

    /// Every change up to this timestamp is in [`Queue::state`], and none
    /// will be added: for reads by followers, and change feeds.
    pub fn resolved(&self) -> u64 {
        let first = self.waiting.keys().next();
        self.closed
            .min(first.map_or(u64::MAX, |p| p.ts.saturating_sub(1)))
    }

    fn mark(&self, closed: u64) -> Mark {
        Mark {
            untold: self.untold.clone(),
            closed,
        }
    }

    fn reached(&self, m: &Mark) -> bool {
        self.closed >= m.closed && m.untold.is_disjoint(&self.untold)
    }

    /// The log says of these that they did not happen. They only wait for their
    /// turn, to say in it what else did not hold, which a leader may have known
    /// earlier. Done with now, so that what is behind them can run as it did
    /// there.
    fn drop_failed(&mut self) {
        let failed = |w: &Waiting| {
            let logged = self.known.get(&w.id).is_some_and(|m| m.logged);
            w.decided == Some(false) && w.groups.len() > 1 && logged
        };
        let all = self.waiting.iter().filter(|(_, w)| failed(w));
        let all: Vec<Place> = all.map(|(p, _)| *p).collect();
        for p in all {
            // It is told by whoever leads, if to anybody.
            self.finish(p, &mut Answered::default());
        }
    }

    /// Whether anything that waits names this keyspace.
    fn names(&self, keyspace: &str) -> bool {
        let mut all = self.waiting.values();
        all.any(|w| w.part.keyspaces().any(|k| k == keyspace))
    }

    /// How many transactions are undecided, and how many remembered.
    pub fn sizes(&self) -> (usize, usize) {
        (self.waiting.len(), self.known.len())
    }

    /// Whether a transaction of the log happened, if that is known.
    pub fn happened(&self, id: Id) -> Option<bool> {
        match self.known.get(&id)?.known {
            Known::Waiting(_) => None,
            Known::Refused => Some(false),
            Known::Finished { happened, .. } => Some(happened),
        }
    }

    /// Take in a committed entry, which is `mine` if this leader logged it.
    /// Returns a transaction it refused.
    fn take(&mut self, e: &Entry, mine: Option<Mine>) -> Option<Id> {
        self.marks_changed = true;
        match e {
            Entry::Part {
                id,
                place,
                groups,
                part,
                origin,
            } => {
                // Of a part and a refusal, the first counts.
                if self.known.contains_key(id) {
                    return None;
                }
                assert!(id.birth > self.too_old, "a part logged after its time");
                assert!(place.ts > self.closed, "a part logged in a closed past");
                let mine = mine.unwrap_or_else(|| Mine {
                    place: *place,
                    named: Named::of(&self.state, part),
                    busy: Busy::default(),
                });
                assert_eq!(mine.place, *place, "logged as it was proposed");
                let Mine {
                    mut named, busy, ..
                } = mine;
                assert!(
                    !self.line.any_from(&named.keys, *place),
                    "parts on the same records are logged in order"
                );
                self.top = self.top.max(place.ts);
                if let Some(o) = origin {
                    assert_eq!(groups[0], self.group, "the first has the session");
                    self.state.sent(o.origin);
                }
                let unfit = match named.exists {
                    true => None,
                    false => self.state.unfit(part),
                };
                let mut part = part.clone();
                if let Some(unfit) = &unfit {
                    part = Arc::new(before_unfit(&part, unfit).into());
                    named = Named::of(&self.state, &part);
                }
                let w = Waiting {
                    id: *id,
                    groups: groups.clone(),
                    part,
                    origin: origin.clone(),
                    named,
                    busy,
                    answers: BTreeMap::new(),
                    unfit,
                    decided: None,
                    trying: false,
                    forgotten: false,
                };
                // Only what has to wait is entered where others look for it.
                if w.alone()
                    && !self.now.full()
                    && let Turn::Now(keys, unheld) = self.turn(*place, &w, None, &self.now)
                {
                    self.now.push(w.run(*place, keys, unheld));
                } else {
                    self.enter(*place, w);
                }
            }
            Entry::Refused(id) => {
                if self.known.contains_key(id) {
                    return None;
                }
                self.changed.insert(*id, true);
                self.known.insert(
                    *id,
                    Memory {
                        known: Known::Refused,
                        groups: Vec::new(),
                        logged: true,
                        reply: None,
                    },
                );
                return Some(*id);
            }
            Entry::Outcomes(all) => {
                for (id, happened) in all {
                    self.logged(*id, *happened);
                }
            }
            Entry::Reply {
                id,
                origin,
                outcome,
            } => {
                let happened = matches!(outcome, TxnOutcome::Committed(_));
                if self.logged(*id, happened) {
                    self.state.remember(*origin, outcome);
                }
            }
            Entry::Closed(ts) => self.closed = self.closed.max(*ts),
            // Less than before if a leader handed over.
            Entry::Reserved(ts) => self.reserved = *ts,
            Entry::TooOld(ts) => {
                self.too_old = self.too_old.max(*ts);
            }
            Entry::Forgotten(ids) => {
                for id in ids {
                    assert!(id.birth <= self.too_old, "forgotten too early");
                    if let Some(Known::Waiting(p)) = self.known.get(id).map(|m| &m.known) {
                        // The leader has run it, and this replica, which
                        // knows less, has yet to.
                        // Invariant: `known` and `waiting` agree.
                        self.waiting.get_mut(p).expect("it waits").forgotten = true;
                        self.changed.entry(*id).or_default();
                    } else {
                        self.forget(*id);
                    }
                }
            }
        }
        None
    }

    /// The log has the outcome of a transaction. Returns whether it is
    /// remembered: it was forgotten since if this is there twice.
    fn logged(&mut self, id: Id, happened: bool) -> bool {
        let Some(m) = self.known.get_mut(&id) else {
            return false;
        };
        m.logged = true;
        m.reply = None;
        self.changed.entry(id).or_default();
        match m.known {
            Known::Waiting(p) => {
                // Invariant: `known` and `waiting` agree.
                let w = self.waiting.get_mut(&p).expect("it waits");
                assert!(w.decided.is_none_or(|d| d == happened));
                w.decided = Some(happened);
                self.look.insert(p);
            }
            Known::Finished { happened: h, .. } => {
                assert_eq!(h, happened);
                self.untold.remove(&id);
            }
            Known::Refused => panic!("a refused part has no outcome"),
        }
        true
    }

    /// It is as if this had never been. That often comes before anything is
    /// stored of it.
    fn forget(&mut self, id: Id) {
        if self.known.remove(&id).is_none() {
            return;
        }
        if self.changed.get(&id) == Some(&true) {
            self.changed.remove(&id);
        } else {
            self.changed.insert(id, false);
        }
    }

    /// The log has this part, which cannot run at once or takes other groups to
    /// decide.
    fn enter(&mut self, p: Place, w: Waiting) {
        assert!(
            self.now.all_before(&w.named.keys, p),
            "parts on the same records are logged in order"
        );
        let m = Memory {
            known: Known::Waiting(p),
            groups: w.groups.clone(),
            logged: w.groups.len() == 1,
            reply: None,
        };
        self.changed.insert(w.id, true);
        self.known.insert(w.id, m);
        self.wait(p, w);
    }

    /// Let a part wait for its turn.
    fn wait(&mut self, p: Place, w: Waiting) {
        self.line.join(&w.named.keys, p);
        self.look.insert(p);
        let other = self.waiting.insert(p, w);
        assert!(other.is_none(), "two transactions at one place");
    }

    fn heard(&mut self, id: Id, from: u32, answer: Answer) {
        if let Some(Known::Waiting(p)) = self.known.get(&id).map(|m| &m.known) {
            // Invariant: `known` and `waiting` agree.
            let w = self.waiting.get_mut(p).expect("it waits");
            if w.groups.contains(&from) {
                w.answers.insert(from, answer);
                self.changed.entry(id).or_default();
            }
            Self::decide(*p, w);
            self.look.insert(*p);
        }
    }

    /// It happened if every group said yes at the place it has here. One
    /// that has another place in another group did not: that group lost its
    /// leader in between. The group that keeps the reply hears all of them
    /// first, as the client is told of every condition that does not hold.
    fn decide(p: Place, w: &mut Waiting) {
        if w.decided.is_some() {
            return;
        }
        let yes = |a: &Answer| matches!(a, Answer::Yes { place, .. } if *place == p);
        let here = |a: &Answer| matches!(a, Answer::No { place, .. } if *place == p) || yes(a);
        let all = w.answers.len() == w.groups.len();
        let enough = all || w.origin.is_none() || !w.answers.values().all(here);
        if enough && w.answers.values().any(|a| !yes(a)) {
            w.decided = Some(false);
        } else if all {
            w.decided = Some(true);
        }
    }

    /// Run whatever can. Only a leader knows what is `unlogged`; other
    /// replicas wait until the log says that nothing is. Returns the
    /// transactions this group has now answered.
    fn advance(&mut self, unlogged: Option<Unlogged<'_>>) -> Answered {
        let mut answered = Answered::default();
        self.look.append(&mut self.stuck);
        loop {
            // What runs lets others go on.
            let jobs = self.ready(unlogged, &mut answered);
            if jobs.is_empty() {
                break;
            }
            self.run(jobs, &mut answered);
        }
        assert!(
            !self.waiting.is_empty() || !self.state.keeps_any(),
            "only what waits is kept"
        );
        answered
    }

    /// What can run now, in one go.
    fn ready(&mut self, unlogged: Option<Unlogged<'_>>, answered: &mut Answered) -> Vec<Job> {
        let mut now = std::mem::take(&mut self.now);
        while let Some(p) = self.look.pop_first() {
            // It may have finished since.
            let Some(w) = self.waiting.get(&p) else {
                continue;
            };
            if w.trying {
                continue;
            }
            if now.full() {
                self.look.insert(p);
                break;
            }
            // If another said no, this group still says in its turn whether its
            // own conditions hold: the client is told of all that do not
            // (R-TXN-8). Not if nobody asks for its reasons.
            let same = |a: &Answer| matches!(a, Answer::Yes { place, .. } | Answer::No { place, .. } if *place == p);
            let own = w.answers.contains_key(&self.group);
            if w.decided == Some(false) && (own || !w.answers.values().all(same)) {
                self.finish(p, answered);
                continue;
            }
            if own {
                if w.decided.is_some()
                    && !self.line.any_before(&w.named.keys, p)
                    && let Some(job) = self.finish(p, answered)
                {
                    now.push(job);
                }
                continue;
            }
            let (keys, unheld) = match self.turn(p, w, unlogged, &now) {
                Turn::Now(keys, unheld) => (keys, unheld),
                Turn::Next => {
                    self.look.insert(p);
                    break;
                }
                // Looked at again when it is first.
                Turn::Behind => continue,
                Turn::Unclear => {
                    self.stuck.insert(p);
                    continue;
                }
            };
            if w.alone() {
                // Its outcome follows, and those behind it may run with it.
                let w = self.leave(p);
                now.push(w.run(p, keys, unheld));
                continue;
            }
            // Invariant: as above.
            let w = self.waiting.get_mut(&p).expect("it waits");
            w.trying = true;
            now.push(Job {
                place: p,
                part: w.part.clone(),
                keys,
                unheld,
                todo: Todo::Try,
                id: w.id,
                _busy: Busy::default(),
            });
        }
        now.jobs
    }

    /// Whether the part at `p` can run with the jobs that come before it.
    fn turn(&self, p: Place, w: &Waiting, unlogged: Option<Unlogged<'_>>, now: &Batch) -> Turn {
        let keys = &w.named.keys;
        if self.line.any_before(keys, p) {
            return Turn::Behind;
        }
        if !w.named.unique {
            return Turn::Now(keys.clone(), false);
        }
        // Which record has a unique key may be up to a job on either.
        if now.about(keys) {
            return Turn::Next;
        }
        // A record it finds through a unique key: another part may name only the
        // record, and so not have been held back. A logged outcome says that the
        // leader has waited for it.
        let mut found = self.state.found_by(p, &w.part);
        let unheld = found.is_empty();
        found.retain(|k| !keys.contains(k));
        if found.is_empty() {
            return Turn::Now(keys.clone(), unheld);
        }
        let settled = self.closed >= p.ts
            || w.decided == Some(true)
            || unlogged.is_some_and(|f| !f(p, &found));
        if !settled || self.line.any_before(&found, p) {
            return Turn::Unclear;
        }
        if now.about(&found) {
            return Turn::Next;
        }
        Turn::Now(keys.iter().chain(&found).copied().collect(), false)
    }

    fn run(&mut self, jobs: Vec<Job>, answered: &mut Answered) {
        let ran = self.state.run(&jobs);
        assert_eq!(ran.len(), jobs.len(), "each is done");
        for (j, ran) in jobs.iter().zip(ran) {
            let place = j.place;
            let Some(ran) = ran else { continue };
            if let Todo::Run(_) = j.todo {
                self.forget(j.id);
                answered.alone.push((j.id, answer(place, ran)));
                continue;
            }
            // Invariant: one that is tried waits until it is decided.
            let w = self.waiting.get_mut(&place).expect("it waits");
            w.trying = false;
            let ran = match &w.unfit {
                None => ran,
                Some(unfit) => Err(why(unfit, ran)),
            };
            let answer = answer(place, ran);
            assert!(
                w.decided != Some(true)
                    || matches!(answer, Answer::Yes { .. })
                    || !self.state.sound(),
                "it happened, so this group said yes"
            );
            w.answers.insert(self.group, answer);
            Self::decide(place, w);
            if w.groups.len() > 1 {
                answered.ids.push(w.id);
            }
            if w.decided.is_some() {
                self.look.insert(place);
            }
            self.changed.entry(w.id).or_default();
        }
    }

    /// The one at `p` is decided, and its turn has come if it happened: then
    /// this returns what to do.
    fn finish(&mut self, p: Place, answered: &mut Answered) -> Option<Job> {
        let mut w = self.leave(p);
        // Invariant: the caller saw it.
        let happened = w.decided.expect("it is decided");
        let job = happened.then(|| Job {
            place: p,
            part: w.part.clone(),
            keys: w.named.keys.clone(),
            unheld: false,
            todo: Todo::Do,
            id: w.id,
            _busy: std::mem::take(&mut w.busy),
        });
        if !happened {
            self.state.drop_kept(p);
        }
        let reply = w.reply(p);
        let answer = w.answers.remove(&self.group);
        if w.groups.len() == 1 {
            let answer = answer.unwrap_or(Answer::Never);
            if let Some(o) = w.origin.map(|o| o.origin) {
                let outcome = match &answer {
                    Answer::Yes { outcomes, .. } => TxnOutcome::Committed(outcomes.clone()),
                    Answer::No { failed, .. } => TxnOutcome::Aborted(failed.clone()),
                    a => unreachable!("invariant: the only group answers itself, not {a:?}"),
                };
                self.state.remember(o, &outcome);
            }
            self.forget(w.id);
            answered.alone.push((w.id, answer));
            return job;
        }
        if w.forgotten {
            self.forget(w.id);
            return job;
        }
        if answer.is_none() {
            // Decided before its turn came.
            answered.ids.push(w.id);
        }
        // Invariant: `known` and `waiting` agree.
        let m = self.known.get_mut(&w.id).expect("it is known");
        if !m.logged {
            self.untold.insert(w.id);
            self.more_untold = true;
            m.reply = reply;
        }
        m.known = Known::Finished {
            happened,
            answer: answer.unwrap_or(Answer::Never),
        };
        job
    }

    /// It no longer waits, and those behind it are looked at again.
    fn leave(&mut self, p: Place) -> Waiting {
        // Invariant: the caller found it there.
        let w = self.waiting.remove(&p).expect("it waits");
        self.changed.entry(w.id).or_default();
        self.look.extend(self.line.leave(&w.named.keys, p));
        self.look.append(&mut self.stuck);
        w
    }
}

/// Take what is there, and make room for as many again.
pub(crate) fn take_all<T>(all: &mut Vec<T>) -> Vec<T> {
    let room = Vec::with_capacity(all.len());
    std::mem::replace(all, room)
}

/// What a part that ran at `place` lets its group say.
fn answer(place: Place, ran: Ran) -> Answer {
    match ran {
        Ok(outcomes) => Answer::Yes { place, outcomes },
        Err(failed) => Answer::No { place, failed },
    }
}

/// A time reserved for a transaction that is not in the log yet.
struct Reserved {
    groups: Vec<u32>,
    part: Arc<Body>,
    origin: Option<Sent>,
    named: Named,
    busy: Busy,
    own: Place,
    /// Its place, once agreed.
    place: Option<Place>,
    times: BTreeMap<u32, Place>,
    since: u64,
}

impl Reserved {
    fn earliest(&self) -> Place {
        self.place.unwrap_or(self.own)
    }
}

/// What others said about a transaction before it was in the log here.
struct Early {
    times: BTreeMap<u32, (Place, bool)>,
    answers: BTreeMap<u32, Answer>,
    since: u64,
}

/// A part on its way into the log, as [`Message::Part`].
struct Held {
    id: Id,
    groups: Vec<u32>,
    part: Arc<Body>,
    origin: Option<Sent>,
    /// It gets a time once the log has reserved up to here.
    until: Option<u64>,
    /// The time it gets is not below this.
    from: u64,
}

/// A point in the log that is yet to come: from there on every replica knows
/// what this leader knew.
pub(crate) struct Mark {
    untold: BTreeSet<Id>,
    closed: u64,
}

/// A keyspace that the group is about to give away. It takes no more parts
/// that name it.
struct Leaving {
    shard: u32,
    keyspace: String,
    /// The parts being logged that name it, or may, as they were already when
    /// that began.
    logging: BTreeSet<Id>,
    /// Once nothing that names it is open.
    mark: Option<Mark>,
}

impl Leaving {
    /// Whether the part has to do with it, or its session has.
    fn named_by(&self, part: &Txn, origin: Option<&Sent>) -> bool {
        origin.is_some_and(|o| o.origin.shard == self.shard)
            || part.keyspaces().any(|k| k == self.keyspace)
    }
}

/// What only a leader holds. All of it is lost with the leader.
struct Leader {
    leaving: Option<Leaving>,
    /// For the times it gives out.
    group: u32,
    /// Its clock is above every time given out, logged, heard of or read at.
    reads: Arc<Reads>,
    reserved: BTreeMap<Id, Reserved>,
    /// Those by the earliest place each can get, also by record.
    earliest: BTreeMap<Place, Id>,
    reserved_line: Line,
    /// Parts that wait until the log reserves more time.
    held: Vec<Held>,
    /// The requests of sessions that have no reply yet, by which transaction
    /// they are, and the later ones that wait for the same reply. One leader
    /// sees them all: whatever another one logs after it began is never
    /// committed. So no request gets into the log twice.
    sent: Map<Origin, (Id, Vec<Id>)>,
    /// Those of `sent`, by transaction.
    sent_as: Map<Id, Origin>,
    /// Proposed and not committed yet: parts with place and names.
    logging: Map<Id, Option<Mine>>,
    logging_line: Line,
    /// Those of `logging` that are refused as they came, with their other
    /// groups, and whether it is as their session is not known.
    turned_away: BTreeMap<Id, (Vec<u32>, bool)>,
    early: BTreeMap<Id, Early>,
    /// When each undecided transaction began to wait here, and when the
    /// others were last asked.
    asked: BTreeMap<Id, (u64, u64)>,
    /// Which groups have the outcome of a transaction in their logs.
    done: BTreeMap<Id, BTreeSet<u32>>,
    entries: Vec<Entry>,
    /// The time at the last tick, and at the last one before a close.
    now_ms: u64,
    closed_at: u64,
    /// The clock after the last tick. Beyond that, somebody needed a time.
    ticked: u64,
    /// When the others were last asked what may be forgotten.
    may_at: u64,
    /// The highest timestamps proposed for these entries.
    closing: u64,
    reserving: u64,
    aging: u64,
    /// Outcomes and forgotten ones proposed and not committed yet.
    telling: BTreeSet<Id>,
    forgetting: BTreeSet<Id>,
}

/// One replica of a group.
pub struct Group<S> {
    pub queue: Queue<S>,
    limits: Limits,
    /// At most that of `limits`.
    close_ms: u64,
    reads: Arc<Reads>,
    leader: Option<Leader>,
    messages: Vec<(To, Message)>,
}

impl<S: State> Group<S> {
    pub fn new(queue: Queue<S>, limits: Limits) -> Group<S> {
        Self::with_reads(queue, limits, Arc::default())
    }

    /// The same for whoever has the [`Group::reads`] of this replica as it was
    /// before.
    pub fn with_reads(queue: Queue<S>, limits: Limits, reads: Arc<Reads>) -> Group<S> {
        reads.follow();
        Group {
            queue,
            limits,
            close_ms: limits.close_ms,
            reads,
            leader: None,
            messages: Vec::new(),
        }
    }

    /// Another leads now.
    pub fn follow(&mut self) {
        self.reads.follow();
        let l = self.leader.take();
        for w in self.queue.waiting.values_mut() {
            w.busy = Busy::default();
        }
        if let Some(l) = l {
            // Those of one that leads no more are not to be sent. What is said
            // below is, even if this comes again before.
            self.messages.clear();
            for id in l.reserved.keys().chain(l.held.iter().map(|h| &h.id)) {
                self.lost(*id);
            }
            self.not_logged(&l.entries);
        }
    }

    /// Give out no more times, as another replica is about to lead. What to
    /// log for it, so that it begins where this one got to: from the end of
    /// what this one reserved it would be ahead of the clock, and a snapshot
    /// would seem fresher than it is (R-CONS-3).
    pub fn hand_over(&mut self) -> Option<Entry> {
        if !self.leads() {
            return None;
        }
        self.follow();
        let ts = self.reads.clock();
        self.reads.reserve(ts);
        Some(Entry::Reserved(ts))
    }

    /// These entries, which a leader wanted to log, never will be.
    pub fn not_logged(&mut self, entries: &[Entry]) {
        for e in entries {
            if let Entry::Part { id, .. } = e {
                self.lost(*id);
            }
        }
    }

    /// Nothing comes of a part here, so whoever sent it can send it again.
    fn lost(&mut self, id: Id) {
        let from = self.queue.group;
        self.send(To::Client, Message::NotYet { id, from });
    }

    /// For strong reads that do not go through this.
    pub fn reads(&self) -> &Arc<Reads> {
        &self.reads
    }

    pub fn leads(&self) -> bool {
        self.leader.is_some()
    }

    /// Lead the group, having taken in every entry a former leader can have
    /// committed.
    pub fn lead(&mut self) {
        self.follow();
        for w in self.queue.waiting.values_mut() {
            w.busy = Busy::new(&self.reads, &w.named);
        }
        let q = &self.queue;
        // As [`Queue::passed`] says.
        self.reads.raise(q.top.max(q.closed).max(q.reserved));
        self.reads.reserve(q.reserved);
        // Also those whose reply is yet to be logged.
        let waiting = q.waiting.values();
        let waiting = waiting.filter_map(|w| Some((w.id, w.origin.as_ref()?.origin)));
        let untold = q.untold.iter();
        let untold = untold.filter_map(|id| Some((*id, q.known.get(id)?.reply.as_ref()?.0)));
        // In order: a request may be there twice.
        let sent_as: BTreeMap<Id, Origin> = waiting.chain(untold).collect();
        let sent = sent_as.iter().map(|(id, o)| (*o, (*id, Vec::new())));
        self.leader = Some(Leader {
            leaving: None,
            group: q.group,
            sent: sent.collect(),
            sent_as: sent_as.into_iter().collect(),
            reads: self.reads.clone(),
            reserved: BTreeMap::new(),
            earliest: BTreeMap::new(),
            reserved_line: Line::default(),
            held: Vec::new(),
            logging: Map::default(),
            logging_line: Line::default(),
            turned_away: BTreeMap::new(),
            early: BTreeMap::new(),
            asked: BTreeMap::new(),
            done: BTreeMap::new(),
            entries: Vec::new(),
            now_ms: 0,
            closed_at: 0,
            ticked: 0,
            may_at: 0,
            closing: q.closed,
            reserving: q.reserved,
            aging: q.too_old,
            telling: BTreeSet::new(),
            forgetting: BTreeSet::new(),
        });
        self.reads.lead();
        self.advance();
    }

    /// What to send, since the last call.
    pub fn take_messages(&mut self) -> Vec<(To, Message)> {
        take_all(&mut self.messages)
    }

    /// What to log, in this order, since the last call.
    pub fn take_entries(&mut self) -> Vec<Entry> {
        let Some(l) = &mut self.leader else {
            return Vec::new();
        };
        if !l.entries.is_empty() {
            l.close();
        }
        take_all(&mut l.entries)
    }

    /// Close the order at least this often while there is nothing to log, if
    /// that is more often than the limits say: followers are to be fresher, or
    /// the state has more to clean up.
    pub fn close_after(&mut self, ms: u64) {
        self.close_ms = ms.min(self.limits.close_ms);
    }

    fn send(&mut self, to: To, m: Message) {
        self.messages.push((to, m));
    }

    /// Entries of the log are committed, the next ones after the last call.
    pub fn committed(&mut self, now_ms: u64, entries: &[Entry]) {
        self.queue.now.expect(entries.len());
        for e in entries {
            let mine = match (&mut self.leader, e) {
                (Some(l), Entry::Part { id, .. } | Entry::Refused(id)) => l.logged(id),
                _ => None,
            };
            let refused = self.queue.take(e, mine);
            if let Some(id) = refused
                && let Some(l) = &mut self.leader
            {
                let (groups, expired) = l.turned_away.remove(&id).unwrap_or_default();
                let from = self.queue.group;
                let answer = Answer::Never;
                for g in groups.into_iter().filter(|g| *g != from) {
                    let answer = answer.clone();
                    self.send(To::Group(g), Message::Answer { id, from, answer });
                }
                self.send(
                    To::Client,
                    match expired {
                        true => Message::Replied {
                            id,
                            reply: Err(Error::SessionExpired),
                            ts: self.queue.top,
                        },
                        false => Message::Answer { id, from, answer },
                    },
                );
                self.reply(id, None);
            }
            let Some(l) = &mut self.leader else { continue };
            match e {
                Entry::Part { id, .. } => {
                    if let Some(early) = l.early.remove(id) {
                        for (from, a) in early.answers {
                            self.queue.heard(*id, from, a);
                        }
                    }
                }
                Entry::Refused(id) => {
                    l.early.remove(id);
                }
                Entry::Outcomes(all) => {
                    for (id, _) in all {
                        l.telling.remove(id);
                    }
                    for (id, _) in all {
                        self.reply(*id, None);
                    }
                }
                Entry::Reply { id, outcome, .. } => {
                    l.telling.remove(id);
                    self.reply(*id, Some(outcome));
                }
                Entry::Forgotten(ids) => {
                    for id in ids {
                        l.forgetting.remove(id);
                        l.done.remove(id);
                    }
                }
                Entry::Reserved(ts) => self.reads.reserve(*ts),
                Entry::Closed(_) | Entry::TooOld(_) => {}
            }
        }
        self.advance();
        let held = self.leader.as_mut().map(|l| std::mem::take(&mut l.held));
        for h in held.unwrap_or_default() {
            self.reserve(now_ms, h);
        }
    }

    fn advance(&mut self) {
        let Some(l) = &self.leader else {
            self.queue.advance(None);
            return;
        };
        // Whatever this leader has not reserved gets a later place than any
        // in the log, and so does everything of later leaders.
        let unlogged = |p: Place, keys: &[u64]| {
            l.reserved_line.any_before(keys, p) || l.logging_line.any_before(keys, p)
        };
        let answered = self.queue.advance(Some(&unlogged));
        self.messages.reserve(answered.alone.len());
        for (id, answer) in answered.alone {
            let again = self.again(id);
            if !again.is_empty() {
                let outcome = match &answer {
                    Answer::Yes { outcomes, .. } => Some(TxnOutcome::Committed(outcomes.clone())),
                    Answer::No { failed, .. } => Some(TxnOutcome::Aborted(failed.clone())),
                    Answer::Never => None,
                };
                self.reply_to(again, outcome.as_ref());
            }
            let from = self.queue.group;
            self.send(To::Client, Message::Answer { id, from, answer });
        }
        for id in answered.ids {
            if let Some(a) = self.answer(id) {
                self.say(id, a);
            }
        }
    }

    /// What this group says about a transaction in its log, if it has
    /// worked that out.
    fn answer(&self, id: Id) -> Option<Answer> {
        match &self.queue.known.get(&id)?.known {
            Known::Waiting(p) => {
                // Invariant: `known` and `waiting` agree.
                let w = self.queue.waiting.get(p).expect("it waits");
                w.answers.get(&self.queue.group).cloned()
            }
            Known::Refused => Some(Answer::Never),
            Known::Finished { answer, .. } => Some(answer.clone()),
        }
    }

    /// Tell everybody concerned: the client and the first group what came of it,
    /// and the other groups only whether it did.
    fn say(&mut self, id: Id, answer: Answer) {
        let from = self.queue.group;
        let groups = &self.queue.known[&id].groups;
        for to in groups.iter().filter(|g| **g != from) {
            let answer = answer.told(groups, *to);
            let m = Message::Answer { id, from, answer };
            self.messages.push((To::Group(*to), m));
        }
        self.send(To::Client, Message::Answer { id, from, answer });
    }

    /// Tell the later copies of a session's request, if this is one, its reply,
    /// or that it did not happen and there is none.
    fn reply(&mut self, id: Id, outcome: Option<&TxnOutcome>) {
        let again = self.again(id);
        self.reply_to(again, outcome);
    }

    /// The later copies of it that wait for its reply. They do no more.
    fn again(&mut self, id: Id) -> Vec<Id> {
        let Some(l) = &mut self.leader else {
            return Vec::new();
        };
        let origin = l.sent_as.remove(&id);
        let sent = origin.and_then(|o| l.sent.remove(&o));
        sent.map_or(Vec::new(), |(_, again)| again)
    }

    fn reply_to(&mut self, again: Vec<Id>, outcome: Option<&TxnOutcome>) {
        for id in again {
            let m = match outcome {
                Some(o) => Message::Replied {
                    id,
                    reply: Ok(o.clone()),
                    ts: self.queue.top,
                },
                None => Message::Answer {
                    id,
                    from: self.queue.group,
                    answer: Answer::Never,
                },
            };
            self.send(To::Client, m);
        }
    }

    pub fn receive(&mut self, now_ms: u64, m: Message) {
        if self.leader.is_none() {
            return;
        }
        match m {
            Message::Part {
                id,
                groups,
                part,
                origin,
            } => self.part(
                now_ms,
                Held {
                    id,
                    groups,
                    part,
                    origin,
                    until: None,
                    from: 0,
                },
            ),
            Message::Time {
                id,
                from,
                place,
                logged,
            } => self.time(now_ms, id, from, place, logged),
            Message::Answer { id, from, answer } => self.heard(now_ms, id, from, answer),
            Message::Ask { id, from, refuse } => self.asked(id, from, refuse),
            Message::Gone { id } => self.gone(id),
            Message::May { id, from } => self.may(id, from),
            Message::Done { id, from } => {
                if let Some(l) = &mut self.leader
                    && self.queue.known.contains_key(&id)
                {
                    l.done.entry(id).or_default().insert(from);
                }
            }
            Message::Overloaded { .. }
            | Message::Replied { .. }
            | Message::NotYet { .. }
            | Message::Shard(_) => {}
        }
    }

    /// Take no more parts that name this shard and its keyspace, or as before.
    pub fn leave(&mut self, shard: Option<(u32, &str)>) {
        let Some(l) = &mut self.leader else { return };
        let parts = l.logging.iter().filter(|(_, m)| m.is_some());
        l.leaving = shard.map(|(shard, k)| Leaving {
            shard,
            keyspace: k.into(),
            logging: parts.map(|(id, _)| *id).collect(),
            mark: None,
        });
    }

    /// Let go of the shard that is given now, as the log says. Whether nothing
    /// is open on its keyspace.
    pub(crate) fn left(&mut self, keyspace: &str) -> bool {
        self.leave(None);
        if self.leader.is_none() && self.queue.names(keyspace) {
            self.queue.drop_failed();
            self.advance();
        }
        !self.queue.names(keyspace)
    }

    /// Whether every replica is done with all that ever named the keyspace that
    /// is leaving, once it has applied what this leader has.
    pub fn has_left(&mut self) -> bool {
        let q = &self.queue;
        let Some(l) = &mut self.leader else {
            return false;
        };
        let Some(leaving) = &mut l.leaving else {
            return false;
        };
        let names = |part: &Txn, o: &Option<Sent>| leaving.named_by(part, o.as_ref());
        // Of one that cannot run as it is, the part does not say all it named.
        let open = l.reserved.values().any(|r| names(&r.part, &r.origin))
            || l.held.iter().any(|h| names(&h.part, &h.origin))
            || (q.waiting.values()).any(|w| w.unfit.is_some() || names(&w.part, &w.origin))
            || leaving.logging.iter().any(|id| l.logging.contains_key(id));
        if open {
            return false;
        }
        let mark = leaving.mark.get_or_insert_with(|| q.mark(q.top));
        q.reached(mark)
    }

    /// Whether every replica has all that this group will ever have up to `ts`,
    /// once it has applied what this leader has. The caller asks again with the
    /// same `mark`, at first none.
    pub(crate) fn settled(&mut self, ts: u64, mark: &mut Option<Mark>) -> bool {
        let q = &self.queue;
        let Some(l) = &mut self.leader else {
            *mark = None;
            return false;
        };
        l.reads.raise(ts);
        if q.resolved() < ts {
            if l.closing < ts {
                l.close();
            }
            return false;
        }
        q.reached(mark.get_or_insert_with(|| q.mark(ts)))
    }

    /// The leader, its queue and its limits. The caller knows that this
    /// replica leads.
    fn lead_parts(&mut self) -> (&mut Leader, &Queue<S>, Limits) {
        // Invariant: `receive` and `tick` return at once without a leader.
        let l = self.leader.as_mut().expect("it leads");
        (l, &self.queue, self.limits)
    }

    fn part(&mut self, now_ms: u64, h: Held) {
        let id = h.id;
        let me = self.queue.group;
        let fits = |o: &Sent| {
            h.groups[0] == me && (h.groups.len() == 1 || o.shares.len() == h.groups.len())
        };
        if !h.groups.contains(&me) || !h.origin.as_ref().is_none_or(fits) {
            // Nobody sends this, and no log may have it.
            return;
        }
        let (l, q, limits) = self.lead_parts();
        if q.known.contains_key(&id) {
            if let Some(answer) = self.answer(id) {
                self.send(
                    To::Client,
                    Message::Answer {
                        id,
                        from: me,
                        answer,
                    },
                );
            }
            return;
        }
        if l.reserved.contains_key(&id) || l.logging.contains_key(&id) {
            return;
        }
        if id.birth <= l.aging.max(q.too_old) {
            // It may have happened long ago: the client is told nothing.
            return;
        }
        if l.held.iter().any(|h| h.id == id) || id.birth > limits.latest(now_ms) {
            return;
        }
        let single = h.groups.len() == 1;
        let leaving = l.leaving.as_ref();
        let leaving = leaving.filter(|l| l.named_by(&h.part, h.origin.as_ref()));
        let leaving = leaving.map(|l| l.keyspace.clone());
        if let Some(k) = leaving.or_else(|| q.state.gave_away(&h.part)) {
            self.elsewhere(id, h.groups, k);
            return;
        }
        if let Some(o) = h.origin.as_ref().map(|o| o.origin) {
            // Not if it has run since and was forgotten at once, as the
            // leader before had run it: then nobody was told.
            let on_way = |id: &Id| {
                let known = q.known.get(id);
                let open = |m: &Memory| matches!(m.known, Known::Waiting(_)) || m.reply.is_some();
                l.reserved.contains_key(id)
                    || l.logging.contains_key(id)
                    || l.held.iter().any(|h| h.id == *id)
                    || known.is_some_and(open)
            };
            if let Some((_, again)) = l.sent.get_mut(&o).filter(|(first, _)| on_way(first)) {
                if !single {
                    // The other groups have it too, and are not to wait. It
                    // comes again under another id.
                    self.turn_away(id, h.groups, false);
                } else if again.len() < limits.batch && !again.contains(&id) {
                    again.push(id);
                }
                return;
            }
            let reply = q.state.replied(o);
            if matches!(reply, Some(Err(Error::SessionExpired))) {
                if !q.state.has_shard(o.shard) {
                    self.elsewhere(id, h.groups, format!("of shard {}", o.shard));
                    return;
                }
                // A deposed leader may not have heard of the session. So this
                // is said only once the refusal is committed.
                self.turn_away(id, h.groups, true);
                return;
            }
            if let Some(reply) = reply {
                let ts = self.queue.top;
                self.send(To::Client, Message::Replied { id, reply, ts });
                if !single {
                    self.turn_away(id, h.groups, false);
                }
                return;
            }
        }
        let all = l.reserved.len() + l.held.len() + l.logging.len() + q.waiting.len();
        if all >= limits.waiting || q.known.len() >= limits.remembered {
            if single {
                self.send(To::Client, Message::Overloaded { id });
            } else {
                // Another group may have it already, and a late copy of this
                // part could still be logged, so the refusal must be too.
                self.turn_away(id, h.groups, false);
            }
            return;
        }
        if let Some(o) = h.origin.as_ref().map(|o| o.origin) {
            // Whoever waited for one that came to nothing waits for this one.
            let (first, _) = l.sent.entry(o).or_insert((id, Vec::new()));
            let first = std::mem::replace(first, id);
            l.sent_as.remove(&first);
            l.sent_as.insert(id, o);
        }
        self.reserve(now_ms, h);
    }

    /// Refuse a part that names keyspace `k`, which went to another group or is
    /// about to. Whoever sent it looks for the group that has it, and sends it
    /// there. Nothing of it was logged.
    fn elsewhere(&mut self, id: Id, groups: Vec<u32>, k: String) {
        let me = self.queue.group;
        if groups.len() > 1 {
            self.turn_away(id, groups, false);
            return;
        }
        let place = Place {
            ts: self.queue.top,
            group: me,
        };
        let failed = vec![(TxnPart::Op(0), Error::KeyspaceNotFound(k))];
        let answer = Answer::No { place, failed };
        let from = me;
        self.send(To::Client, Message::Answer { id, from, answer });
    }

    /// Refuse a part as it comes, and tell its other groups once that is final.
    fn turn_away(&mut self, id: Id, groups: Vec<u32>, expired: bool) {
        self.refuse(id);
        if let Some(l) = &mut self.leader
            && l.logging.contains_key(&id)
        {
            l.turned_away.insert(id, (groups, expired));
        }
    }

    /// Reserve a time for a part, or let it wait until there is one.
    fn reserve(&mut self, now_ms: u64, mut h: Held) {
        let me = self.queue.group;
        if h.until.is_none() {
            // A record would live for less long than its writer asked for.
            let lives = |op: &zeta_core::WriteOp| {
                use zeta_core::WriteOp::*;
                matches!(op, Put { ttl_ms, .. } | Add { ttl_ms, .. } | SetTtl { ttl_ms, .. } if ttl_ms.is_some())
            };
            let any = h.part.ops.iter().any(lives) || !self.may_be_behind(now_ms);
            let now = hlc::from_millis(now_ms);
            (h.until, h.from) = match any {
                true => (Some(self.reserve_up_to(now)), now),
                false => (Some(0), 0),
            };
        }
        let (l, q, _) = self.lead_parts();
        if h.until.is_some_and(|u| u > q.reserved) {
            l.held.push(h);
            return;
        }
        let named = Named::of(&q.state, &h.part);
        // Before it has a time, so that no read overlooks it.
        let busy = Busy::new(&l.reads, &named);
        let Some(ts) = l.tick(now_ms, h.from, q.reserved) else {
            l.held.push(h);
            return;
        };
        let Held {
            id,
            groups,
            part,
            origin,
            ..
        } = h;
        let own = Place { ts, group: me };
        if groups.len() == 1 && !l.reserved_line.any_before(&named.keys, own) {
            // No other group has a say in its place, and nobody is before it.
            let mine = Mine {
                place: own,
                named,
                busy,
            };
            l.log(id, mine, groups, part, origin);
            return;
        }
        let single = groups.len() == 1;
        let r = Reserved {
            groups,
            part,
            origin,
            named,
            busy,
            own,
            place: single.then_some(own),
            times: BTreeMap::from([(me, own)]),
            since: now_ms,
        };
        l.earliest.insert(own, id);
        l.reserved_line.join(&r.named.keys, own);
        l.reserved.insert(id, r);
        self.send_time(id);
        if let Some(l) = &mut self.leader
            && let Some(early) = l.early.get_mut(&id)
        {
            for (from, (place, logged)) in std::mem::take(&mut early.times) {
                self.time(now_ms, id, from, place, logged);
            }
        }
        self.log_ready(vec![id]);
    }

    fn send_time(&mut self, id: Id) {
        let from = self.queue.group;
        let Some(r) = self.leader.as_ref().and_then(|l| l.reserved.get(&id)) else {
            return;
        };
        let place = r.own;
        let others: Vec<u32> = r.groups.iter().copied().filter(|g| *g != from).collect();
        for g in others {
            self.send(
                To::Group(g),
                Message::Time {
                    id,
                    from,
                    place,
                    logged: false,
                },
            );
        }
    }

    /// Another group reserved a time, or logged its part at one.
    fn time(&mut self, now_ms: u64, id: Id, from: u32, place: Place, logged: bool) {
        let me = self.queue.group;
        let (l, q, limits) = self.lead_parts();
        if place.ts > limits.latest(now_ms) {
            // One bad clock must not drag the others along (R-TXN-7).
            return;
        }
        l.reads.raise(place.ts);
        if let Some(m) = q.known.get(&id) {
            if logged {
                return;
            }
            // It has a new leader, which lacks what we agreed before.
            let (known, groups) = (m.known.clone(), m.groups.clone());
            let reply = match known {
                Known::Waiting(place) => Message::Time {
                    id,
                    from: me,
                    place,
                    logged: true,
                },
                _ => match self.answer(id) {
                    Some(answer) => Message::Answer {
                        id,
                        from: me,
                        answer: answer.told(&groups, from),
                    },
                    None => return,
                },
            };
            self.send(To::Group(from), reply);
            return;
        }
        if l.logging.contains_key(&id) {
            return;
        }
        let Some(r) = l.reserved.get_mut(&id) else {
            if let Some(e) = l.early(now_ms, id, limits) {
                e.times.insert(from, (place, logged));
            }
            return;
        };
        if r.place.is_some() {
            return;
        }
        if logged && place < r.own {
            // Too late for that place: later ones may be in the log.
            self.refuse(id);
            return;
        }
        r.times.insert(from, place);
        if logged {
            r.place = Some(place);
        } else if r.times.len() == r.groups.len() {
            r.place = r.times.values().max().copied();
        }
        let Some(place) = r.place else { return };
        // It moves back in the line, and others may be first now.
        let mut look = vec![id];
        if place != r.own {
            let (own, keys) = (r.own, r.named.keys.clone());
            look.extend(l.left(own, &keys));
            l.earliest.insert(place, id);
            l.reserved_line.join(&keys, place);
        }
        self.log_ready(look);
    }

    /// Log those of `look` that have their place and are the first on all
    /// their records, and then those behind them.
    fn log_ready(&mut self, mut look: Vec<Id>) {
        let Some(l) = &mut self.leader else { return };
        while let Some(id) = look.pop() {
            let Some(r) = l.reserved.get(&id) else {
                continue;
            };
            let Some(place) = r.place else { continue };
            if l.reserved_line.any_before(&r.named.keys, place) {
                continue;
            }
            // Invariant: just found.
            let r = l.reserved.remove(&id).expect("reserved");
            look.extend(l.left(place, &r.named.keys));
            let mine = Mine {
                place,
                named: r.named,
                busy: r.busy,
            };
            l.log(id, mine, r.groups, r.part, r.origin);
        }
    }

    /// Log that this group never logs a part of this transaction. Others
    /// hear of it only once that is committed.
    fn refuse(&mut self, id: Id) {
        let (l, q, limits) = self.lead_parts();
        if q.known.contains_key(&id) || l.logging.contains_key(&id) {
            return;
        }
        if l.logging.len() >= limits.waiting
            && l.logging.values().filter(|p| p.is_none()).count() >= limits.waiting
        {
            // It is sent or asked for again.
            return;
        }
        let r = l.reserved.remove(&id);
        let look = r.map_or(Vec::new(), |r| l.left(r.earliest(), &r.named.keys));
        l.held.retain(|h| h.id != id);
        l.logging.insert(id, None);
        l.entries.push(Entry::Refused(id));
        self.log_ready(look);
        self.advance();
    }

    fn heard(&mut self, now_ms: u64, id: Id, from: u32, answer: Answer) {
        let (l, q, limits) = self.lead_parts();
        if q.known.contains_key(&id) {
            self.queue.heard(id, from, answer);
            self.advance();
            return;
        }
        if !l.logging.contains_key(&id) && l.reserved.contains_key(&id) {
            match answer {
                Answer::Yes { place, .. } | Answer::No { place, .. } => {
                    self.time(now_ms, id, from, place, true);
                }
                Answer::Never => {
                    self.refuse(id);
                    return;
                }
            }
        }
        let (l, _, _) = self.lead_parts();
        if (l.logging.contains_key(&id) || l.reserved.contains_key(&id))
            && let Some(e) = l.early(now_ms, id, limits)
        {
            e.answers.insert(from, answer);
        }
    }

    fn asked(&mut self, id: Id, from: u32, refuse: bool) {
        let me = self.queue.group;
        let known = self.queue.known.get(&id);
        let known = known.map(|m| (m.known.clone(), m.groups.clone()));
        let answer = self.answer(id);
        let (l, q, _) = self.lead_parts();
        let reply = if let Some((known, groups)) = known {
            match (answer, known) {
                (Some(answer), _) => Message::Answer {
                    id,
                    from: me,
                    answer: answer.told(&groups, from),
                },
                (None, Known::Waiting(place)) => Message::Time {
                    id,
                    from: me,
                    place,
                    logged: true,
                },
                (None, _) => return,
            }
        } else if l.logging.contains_key(&id) {
            return;
        } else if id.birth <= q.too_old {
            Message::Gone { id }
        } else {
            if refuse {
                self.refuse(id);
            }
            return;
        };
        self.send(To::Group(from), reply);
    }

    /// Another group has no part of a transaction and never will. This one
    /// has the outcome in its log or, if it leads, it did not happen.
    /// Nothing that a deposed leader logs is committed.
    fn gone(&mut self, id: Id) {
        let (l, q, _) = self.lead_parts();
        if let Some(m) = q.known.get(&id)
            && matches!(m.known, Known::Waiting(_))
            && !m.logged
            && l.telling.insert(id)
        {
            l.entries.push(Entry::Outcomes(vec![(id, false)]));
        }
    }

    /// `from` has the outcome logged. Say whether this group needs nothing
    /// more from it either.
    fn may(&mut self, id: Id, from: u32) {
        let me = self.queue.group;
        let (l, q, _) = self.lead_parts();
        let done = match q.known.get(&id) {
            Some(m) => m.logged && !matches!(m.known, Known::Waiting(_)),
            None => {
                if id.birth > q.too_old {
                    if !l.logging.contains_key(&id) {
                        self.refuse(id);
                    }
                    return;
                }
                true
            }
        };
        if done {
            self.send(To::Group(from), Message::Done { id, from: me });
        }
    }

    /// Regular work. At least every few milliseconds while anything waits.
    pub fn tick(&mut self, now_ms: u64) {
        if self.leader.is_none() {
            return;
        }
        self.refuse_late(now_ms);
        self.ask(now_ms);
        self.advance();
        self.log_outcomes();
        self.forget(now_ms);
        let close_ms = self.close_ms;
        let (l, q, limits) = self.lead_parts();
        l.early
            .retain(|_, e| now_ms.saturating_sub(e.since) < 4 * limits.refuse_ms);
        l.now_ms = now_ms;
        let now = hlc::from_millis(now_ms);
        let idle = now_ms.saturating_sub(l.closed_at) >= close_ms;
        let clock = l.reads.clock();
        let few = |part: u64| hlc::from_millis((limits.reserve_ms / part).max(1));
        // Before the clock gets there, so that hardly anything has to wait. A
        // new leader may be ahead of the clock. Until that catches up it needs
        // little, or leaders that change often would get further ahead each
        // time.
        let ahead = |ms: u64| (now + hlc::from_millis(ms)).max(clock + few(10));
        let used = clock > l.ticked;
        let due = (used || idle) && ahead(limits.reserve_ms / 2) > l.reserving;
        if due || clock + few(20) > l.reserving {
            l.reserving = ahead(limits.reserve_ms);
            l.entries.push(Entry::Reserved(l.reserving));
        }
        // While nobody needs a time, no more is reserved, and a little is left
        // for whoever comes next.
        let left = q.reserved.saturating_sub(few(20));
        l.reads.raise(if idle { now } else { now.min(left) });
        l.ticked = l.reads.clock();
        if idle {
            l.close();
        }
    }

    /// Give up on transactions whose place takes too long to agree on.
    fn refuse_late(&mut self, now_ms: u64) {
        let (l, _, limits) = self.lead_parts();
        let open = l.reserved.iter().filter(|(_, r)| r.place.is_none());
        let waited = |r: &Reserved| now_ms.saturating_sub(r.since);
        let (late, open): (Vec<_>, Vec<_>) = open
            .map(|(id, r)| (*id, waited(r)))
            .partition(|(_, w)| *w >= limits.refuse_ms);
        for (id, _) in late {
            self.refuse(id);
        }
        for (id, waited) in open {
            if waited >= limits.ask_ms {
                self.send_time(id);
            }
        }
    }

    /// Ask the other groups for answers that are missing.
    fn ask(&mut self, now_ms: u64) {
        let from = self.queue.group;
        let (l, q, limits) = self.lead_parts();
        let mut ask = Vec::new();
        for w in q.waiting.values() {
            let (since, last) = l.asked.entry(w.id).or_insert((now_ms, now_ms));
            if now_ms.saturating_sub(*last) < limits.ask_ms {
                continue;
            }
            *last = now_ms;
            let refuse = now_ms.saturating_sub(*since) >= limits.refuse_ms;
            let missing = w.groups.iter().filter(|g| !w.answers.contains_key(g));
            ask.extend(missing.filter(|g| **g != from).map(|g| (*g, w.id, refuse)));
        }
        l.asked.retain(
            |id, _| matches!(q.known.get(id), Some(m) if matches!(m.known, Known::Waiting(_))),
        );
        for (g, id, refuse) in ask {
            self.send(To::Group(g), Message::Ask { id, from, refuse });
        }
    }

    /// Log the outcomes now that would wait for the next tick: another replica
    /// needs them for a read.
    pub fn tell(&mut self) {
        if self.leader.is_some() {
            self.log_outcomes();
        }
    }

    fn log_outcomes(&mut self) {
        let (l, q, limits) = self.lead_parts();
        let new = q.untold.iter().filter(|id| !l.telling.contains(id));
        let new: Vec<Id> = new.take(limits.batch).copied().collect();
        l.telling.extend(&new);
        // Invariant: `known` has all of `untold`.
        let (with, new): (Vec<_>, Vec<_>) = (new.into_iter())
            .map(|id| (id, &q.known[&id]))
            .partition(|(_, m)| m.reply.is_some());
        for (id, m) in with {
            let (origin, outcome) = m.reply.clone().expect("just found");
            l.entries.push(Entry::Reply {
                id,
                origin,
                outcome,
            });
        }
        let new = new.into_iter().filter_map(|(id, m)| match m.known {
            Known::Finished { happened, .. } => Some((id, happened)),
            _ => None,
        });
        let mut new: Vec<(Id, bool)> = new.collect();
        if !new.is_empty() {
            // As the log has them, and so every replica.
            new.sort_by_key(|(_, happened)| !happened);
            l.entries.push(Entry::Outcomes(new));
        }
    }

    /// Stop accepting old transactions, and forget those that no group can
    /// ask about any more.
    fn forget(&mut self, now_ms: u64) {
        let me = self.queue.group;
        let (l, q, limits) = self.lead_parts();
        let old = hlc::from_millis(now_ms.saturating_sub(limits.remember_ms));
        // Never one that is on its way into the log. The first that is reserved
        // is the oldest.
        let on_way = l.reserved.keys().take(1).chain(l.logging.keys());
        let on_way = on_way.chain(l.held.iter().map(|h| &h.id));
        let first = on_way.map(|id| id.birth).min();
        let old = old.min(first.map_or(u64::MAX, |b| b.saturating_sub(1)));
        if old >= l.aging + hlc::from_millis(limits.remember_ms / 8) {
            l.aging = old;
            l.entries.push(Entry::TooOld(old));
        }
        let upto = Id {
            birth: q.too_old,
            nonce: u64::MAX,
        };
        let again = now_ms.saturating_sub(l.may_at) >= limits.ask_ms;
        if again {
            l.may_at = now_ms;
        }
        let mut asked: BTreeMap<u32, usize> = BTreeMap::new();
        let (mut forget, mut ask) = (Vec::new(), Vec::new());
        for (id, m) in q.known.range((Bound::Unbounded, Bound::Included(upto))) {
            if !m.logged || matches!(m.known, Known::Waiting(_)) || l.forgetting.contains(id) {
                continue;
            }
            // A refusal is of no use once the part can never come.
            let done = l.done.get(id);
            let missing = m
                .groups
                .iter()
                .filter(|g| **g != me && !done.is_some_and(|d| d.contains(g)));
            let missing: Vec<u32> = missing.copied().collect();
            if missing.is_empty() && forget.len() < limits.batch {
                forget.push(*id);
            }
            for g in missing {
                let n = asked.entry(g).or_default();
                if again && *n < limits.batch {
                    *n += 1;
                    ask.push((g, *id));
                }
            }
        }
        if !forget.is_empty() {
            l.forgetting.extend(&forget);
            l.entries.push(Entry::Forgotten(forget));
        }
        for (g, id) in ask {
            self.send(To::Group(g), Message::May { id, from: me });
        }
    }

    /// A timestamp for a strong read: above everything this group can have
    /// told a client. Nothing gets a place at or below it any more. A read
    /// of several groups takes the highest of theirs and tells it to each
    /// as `at`.
    pub fn read_at(&mut self, now_ms: u64, at: Option<u64>) -> Option<u64> {
        let next = self.leader.as_ref()?.reads.clock() + 1;
        let ts = at.unwrap_or_else(|| {
            let now = next.max(hlc::from_millis(now_ms));
            // Without waiting for the log, if possible.
            match next <= self.queue.reserved && self.may_be_behind(now_ms) {
                true if self.queue.reserved < now => next,
                _ => {
                    self.reserve_up_to(now);
                    now
                }
            }
        });
        self.lead_parts().0.reads.raise(ts);
        Some(ts)
    }

    /// A timestamp for a strong read that has `ts` from [`Group::read_at`] and
    /// would have to wait: an earlier one, if that shows all that anybody can have
    /// seen. The group has taken in everything that a majority had in its log when the
    /// read came.
    ///
    /// Whatever anybody was told of or has read is in the log of a majority, so its
    /// place is not after the last one there. Of what is open, only that up to there
    /// is waited for: it may have been told by another group, or it stands
    /// behind such a one on its records.
    ///
    /// Not one so far back that a scan could not go on at it (R-CONS-2), as after a
    /// time without a leader.
    pub fn earlier(&self, now_ms: u64, ts: u64, names: Option<&Names>) -> u64 {
        let Some(l) = &self.leader else { return ts };
        let q = &self.queue;
        // Somebody may have read when a record was gone already (R-API-9).
        if q.state.expires_by(now_ms.max(hlc::millis(l.reads.clock()))) {
            return ts;
        }
        let open = match names {
            None => {
                let logging = l.logging.values().flatten().map(|m| m.place);
                let first = [l.earliest.keys().next(), q.waiting.keys().next()];
                logging.chain(first.into_iter().flatten().copied()).min()
            }
            Some(names) => {
                let keys = keys(names);
                let lines = [&l.reserved_line, &l.logging_line, &q.line];
                lines.iter().filter_map(|line| line.first(&keys)).min()
            }
        };
        let before = open.map_or(ts, |p| p.ts - 1).min(q.reserved);
        let earlier = ts.min(before.max(q.top).max(q.closed));
        let kept = hlc::from_millis(zeta_core::db::PIN_MARGIN_MS);
        if ts - earlier > kept { ts } else { earlier }
    }

    /// Whether a time behind the clock on the wall is as good as one that
    /// is not, for what comes in now. An idle group's clock stops at what the
    /// log has reserved, and nobody can tell, unless a record expires
    /// (R-API-9).
    fn may_be_behind(&self, now_ms: u64) -> bool {
        let l = self.leader.as_ref();
        let idle = |l: &Leader| l.reserved.is_empty() && l.held.is_empty() && l.logging.is_empty();
        l.is_some_and(idle) && self.queue.waiting.is_empty() && !self.queue.state.expires_by(now_ms)
    }

    /// See to it that the log reserves up to `now`, the clock on the wall.
    /// Returns up to where it is about to, or has already.
    fn reserve_up_to(&mut self, now: u64) -> u64 {
        let (l, _, limits) = self.lead_parts();
        if l.reserving < now {
            l.reserving = now + hlc::from_millis(limits.reserve_ms);
            l.entries.push(Entry::Reserved(l.reserving));
        }
        l.reserving
    }

    /// Whether [`Queue::state`] has every change up to `ts`, of a replica that
    /// has applied all that the leader had when it gave a read that timestamp.
    pub fn has_all(&self, ts: u64) -> bool {
        let first = self.queue.waiting.keys().next();
        first.is_none_or(|p| *p >= after(ts)) && self.queue.state.sound()
    }

    /// Whether [`Queue::state`] has every change to these records up to
    /// `ts`, or to all records. The caller makes sure that this is still the
    /// leader, as for every strong read (R-CONS-1).
    pub fn readable(&self, ts: u64, names: Option<&Names>) -> bool {
        let Some(l) = &self.leader else { return false };
        let end = after(ts);
        let Some(names) = names else {
            let logging = l.logging.values().flatten().map(|m| &m.place);
            let first = [l.earliest.keys().next(), self.queue.waiting.keys().next()];
            let mut open = first.into_iter().flatten().chain(logging);
            return self.queue.passed(ts) && !open.any(|p| *p < end) && self.queue.state.sound();
        };
        let settled = |names: &Names| {
            let keys = keys(names);
            let lines = [&l.reserved_line, &l.logging_line, &self.queue.line];
            !lines.iter().any(|line| line.any_before(&keys, end))
        };
        let state = &self.queue.state;
        let known = self.queue.passed(ts) && settled(names);
        known && settled(&state.found(end, names)) && state.sound()
    }
}

impl<S> Drop for Group<S> {
    fn drop(&mut self) {
        self.reads.follow();
    }
}

impl Leader {
    /// Say in the log that nothing gets a place any more up to now, or up to
    /// the first that may still get an earlier one.
    fn close(&mut self) {
        self.closed_at = self.now_ms;
        let first = self.earliest.keys().next();
        let clock = self.reads.clock();
        let to = clock.min(first.map_or(u64::MAX, |p| p.ts - 1));
        if to > self.closing {
            self.closing = to;
            self.entries.push(Entry::Closed(to));
        }
    }

    /// One that was reserved for `p` has left that place. Those that are first
    /// on one of its records now.
    fn left(&mut self, p: Place, keys: &[u64]) -> Vec<Id> {
        self.earliest.remove(&p);
        let first = self.reserved_line.leave(keys, p);
        first.iter().map(|p| self.earliest[p]).collect()
    }

    fn log(&mut self, id: Id, mine: Mine, groups: Vec<u32>, part: Arc<Body>, origin: Option<Sent>) {
        if let Some(l) = &mut self.leaving
            && l.named_by(&part, origin.as_ref())
        {
            l.logging.insert(id);
        }
        self.entries.push(Entry::Part {
            id,
            place: mine.place,
            groups,
            part,
            origin,
        });
        self.logging_line.join(&mine.named.keys, mine.place);
        self.logging.insert(id, Some(mine));
    }

    /// The entry for this transaction is committed.
    fn logged(&mut self, id: &Id) -> Option<Mine> {
        let mine = self.logging.remove(id)??;
        self.logging_line.leave(&mine.named.keys, mine.place);
        Some(mine)
    }

    /// A new time from `from` on, if there is one that the log lets this leader
    /// give out. It may be behind the clock on the wall, if that is further
    /// than what is reserved: in an idle group ([`Group::may_be_behind`]), or
    /// if the log is slow.
    fn tick(&mut self, now_ms: u64, from: u64, reserved: u64) -> Option<u64> {
        // The group's first one at or after `from`.
        let own = u64::from(self.group) + 1;
        let first = |from: u64| {
            let up = from.saturating_sub(own).div_ceil(1 << GROUP_BITS);
            (up << GROUP_BITS) + own
        };
        let now = first(hlc::from_millis(now_ms));
        self.reads.tick(|clock| {
            let next = first(from.max(clock + 1));
            let next = if now <= reserved { next.max(now) } else { next };
            (next <= reserved).then_some(next)
        })
    }

    /// Where to keep what is heard of a transaction before its part, if
    /// there is room. What is dropped is asked for later.
    fn early(&mut self, now_ms: u64, id: Id, limits: Limits) -> Option<&mut Early> {
        if self.early.len() >= limits.early && !self.early.contains_key(&id) {
            return None;
        }
        Some(self.early.entry(id).or_insert_with(|| Early {
            times: BTreeMap::new(),
            answers: BTreeMap::new(),
            since: now_ms,
        }))
    }
}
