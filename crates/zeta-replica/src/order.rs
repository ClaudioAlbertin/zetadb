//! Order between groups, step 3 of `proposals/ordered-groups.md`: an
//! experiment that only the simulator runs. The server still uses locks
//! (`zeta_core::cross`, R-TXN-6).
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
use std::sync::Arc;

use zeta_core::hlc;
use zeta_core::{Error, Origin, Tuple, Txn, TxnOutcome, TxnPart, WriteOutcome};

mod store;
pub use store::Engine;
pub(crate) use store::{Ordered, now_ms};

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
const GROUP_BITS: u32 = 6;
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Id {
    pub birth: u64,
    pub nonce: u64,
}

/// Something two transactions can compete for: a record, or a unique key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Name {
    pub keyspace: String,
    /// The unique index; `None` for a record.
    pub index: Option<String>,
    pub key: Tuple,
}

pub type Names = BTreeSet<Name>;

/// Whether a part on any of these records may still be logged with a place
/// before this one.
type Unlogged<'a> = &'a dyn Fn(Place, &Names) -> bool;

/// What a part did when checked.
type Ran = Result<Vec<WriteOutcome>, Failed>;

fn meet(a: &Names, b: &Names) -> bool {
    let (few, many) = if a.len() < b.len() { (a, b) } else { (b, a) };
    few.iter().any(|n| many.contains(n))
}

/// Why a part did not work out, as in `TxnOutcome::Aborted`.
pub type Failed = Vec<(TxnPart, Error)>;

/// A group's records, with their history.
pub trait State {
    /// The records and unique keys `part` names. All that it depends on or
    /// changes is among them, but for what [`State::found`] says.
    fn names(&self, part: &Txn) -> Names;
    /// The records that hold the unique keys among `names` as of `place`,
    /// also those that have expired but were not deleted yet. A part depends
    /// on them without naming them.
    fn found(&self, place: Place, names: &Names) -> Names;
    /// What `part` would do as of `place`, whatever later ones have done.
    fn check(&self, place: Place, part: &Txn) -> Result<Vec<WriteOutcome>, Failed>;
    /// Do it. It worked out when checked.
    fn apply(&mut self, place: Place, part: &Txn);
    /// What a request sent in a client session gets instead of being run, if
    /// it was run before or cannot be (R-API-6).
    fn replied(&self, _: Origin) -> Option<Result<TxnOutcome, Error>> {
        None
    }
    /// A request sent in a session is in the log.
    fn sent(&mut self, _: Origin) {}
    /// It has run: keep the reply.
    fn remember(&mut self, _: Origin, _: &TxnOutcome) {}
    /// Whether what it said so far means something: not once it failed.
    fn sound(&self) -> bool {
        true
    }
}

/// An entry of a group's log.
#[derive(Clone, Debug)]
pub enum Entry {
    /// The group's part of a transaction. Those on the same records are in
    /// the order of their places.
    Part {
        id: Id,
        place: Place,
        groups: Vec<u32>,
        part: Arc<Txn>,
        /// Where a client session sent it, if it is of this group alone.
        origin: Option<Origin>,
    },
    /// The group will never log a part of this transaction.
    Refused(Id),
    /// Which transactions of several groups happened.
    Outcomes(Vec<(Id, bool)>),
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
/// the transaction failed elsewhere before it came to its own part, and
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

#[derive(Clone, Debug)]
pub enum Message {
    /// A group's part, from the coordinator.
    Part {
        id: Id,
        groups: Vec<u32>,
        part: Arc<Txn>,
        origin: Option<Origin>,
    },
    /// What a session's request was told before under another id, or why it
    /// is refused: it was not run again.
    Replied {
        id: Id,
        reply: Result<TxnOutcome, Error>,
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
    /// How long to wait for another group before asking.
    pub ask_ms: u64,
    /// How long to wait for another group before refusing.
    pub refuse_ms: u64,
    /// How often to log how far the order is closed.
    pub close_ms: u64,
    /// How far ahead to reserve time for reads.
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
    part: Arc<Txn>,
    origin: Option<Origin>,
    names: Names,
    /// What each group said, this one included.
    answers: BTreeMap<u32, Answer>,
    decided: Option<bool>,
    /// To be forgotten as soon as it has run.
    forgotten: bool,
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
}

/// What a replica works out from its group's log, and nothing else but
/// other groups' answers, which are final. So a snapshot holds all of it.
#[derive(Clone)]
pub struct Queue<S> {
    group: u32,
    pub state: S,
    waiting: BTreeMap<Place, Waiting>,
    known: BTreeMap<Id, Memory>,
    /// The highest place in the log.
    top: u64,
    closed: u64,
    reserved: u64,
    too_old: u64,
    /// What to store again: see [`Queue::take_rows`].
    changed: BTreeSet<Id>,
    marks_changed: bool,
}

impl<S: State> Queue<S> {
    pub fn new(group: u32, state: S) -> Queue<S> {
        assert!(group < MAX_GROUPS, "too many groups");
        Queue {
            group,
            state,
            waiting: BTreeMap::new(),
            known: BTreeMap::new(),
            top: 0,
            closed: 0,
            reserved: 0,
            too_old: 0,
            changed: BTreeSet::new(),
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

    /// Take in a committed entry. Returns a transaction it refused.
    fn take(&mut self, e: &Entry) -> Option<Id> {
        match e {
            Entry::Part { id, .. } | Entry::Refused(id) => {
                self.changed.insert(*id);
            }
            Entry::Outcomes(all) => self.changed.extend(all.iter().map(|(id, _)| *id)),
            Entry::Forgotten(ids) => self.changed.extend(ids),
            Entry::Closed(_) | Entry::Reserved(_) | Entry::TooOld(_) => {}
        }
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
                let names = self.state.names(part);
                assert!(
                    !self
                        .waiting
                        .range(place..)
                        .any(|(_, w)| meet(&w.names, &names)),
                    "parts on the same records are logged in order"
                );
                self.top = self.top.max(place.ts);
                if let Some(o) = origin {
                    assert!(groups.len() == 1, "a session's request has one group");
                    self.state.sent(*o);
                }
                let w = Waiting {
                    id: *id,
                    groups: groups.clone(),
                    part: part.clone(),
                    origin: *origin,
                    names,
                    answers: BTreeMap::new(),
                    decided: None,
                    forgotten: false,
                };
                let other = self.waiting.insert(*place, w);
                assert!(other.is_none(), "two transactions at one place");
                self.known.insert(
                    *id,
                    Memory {
                        known: Known::Waiting(*place),
                        groups: groups.clone(),
                        logged: groups.len() == 1,
                    },
                );
            }
            Entry::Refused(id) => {
                if self.known.contains_key(id) {
                    return None;
                }
                self.known.insert(
                    *id,
                    Memory {
                        known: Known::Refused,
                        groups: Vec::new(),
                        logged: true,
                    },
                );
                return Some(*id);
            }
            Entry::Outcomes(all) => {
                for (id, happened) in all {
                    // Forgotten since, if it was logged twice.
                    let Some(m) = self.known.get_mut(id) else {
                        continue;
                    };
                    m.logged = true;
                    match m.known {
                        Known::Waiting(p) => {
                            // Invariant: `known` and `waiting` agree.
                            let w = self.waiting.get_mut(&p).expect("it waits");
                            assert!(w.decided.is_none_or(|d| d == *happened));
                            w.decided = Some(*happened);
                        }
                        Known::Finished { happened: h, .. } => assert_eq!(h, *happened),
                        Known::Refused => panic!("a refused part has no outcome"),
                    }
                }
            }
            Entry::Closed(ts) => self.closed = self.closed.max(*ts),
            Entry::Reserved(ts) => self.reserved = self.reserved.max(*ts),
            Entry::TooOld(ts) => {
                self.too_old = self.too_old.max(*ts);
                // Nobody asks about a transaction of this group alone, and
                // one that is too old cannot come again.
                let changed = &mut self.changed;
                self.known.retain(|id, m| {
                    let keep = id.birth > *ts
                        || m.groups.len() != 1
                        || matches!(m.known, Known::Waiting(_));
                    if !keep {
                        changed.insert(*id);
                    }
                    keep
                });
            }
            Entry::Forgotten(ids) => {
                for id in ids {
                    assert!(id.birth <= self.too_old, "forgotten too early");
                    if let Some(Known::Waiting(p)) = self.known.get(id).map(|m| &m.known) {
                        // The leader has run it, and this replica, which
                        // knows less, has yet to.
                        // Invariant: `known` and `waiting` agree.
                        self.waiting.get_mut(p).expect("it waits").forgotten = true;
                    } else {
                        self.known.remove(id);
                    }
                }
            }
        }
        None
    }

    fn heard(&mut self, id: Id, from: u32, answer: Answer) {
        if let Some(Known::Waiting(p)) = self.known.get(&id).map(|m| &m.known) {
            // Invariant: `known` and `waiting` agree.
            let w = self.waiting.get_mut(p).expect("it waits");
            if w.groups.contains(&from) {
                w.answers.insert(from, answer);
                self.changed.insert(id);
            }
            Self::decide(*p, w);
        }
    }

    /// It happened if every group said yes at the place it has here. One
    /// that has another place in another group did not: that group lost its
    /// leader in between.
    fn decide(p: Place, w: &mut Waiting) {
        if w.decided.is_some() {
            return;
        }
        let yes = |a: &Answer| matches!(a, Answer::Yes { place, .. } if *place == p);
        if w.answers.values().any(|a| !yes(a)) {
            w.decided = Some(false);
        } else if w.answers.len() == w.groups.len() {
            w.decided = Some(true);
        }
    }

    /// Run whatever can. Only a leader knows what is `unlogged`; other
    /// replicas wait until the log says that nothing is. Returns the
    /// transactions this group has now answered.
    fn advance(&mut self, unlogged: Option<Unlogged<'_>>) -> Vec<Id> {
        let mut answered = Vec::new();
        while let Some((p, checked)) = self.next(unlogged) {
            // Invariant: `next` returns one that waits.
            let w = self.waiting.get_mut(&p).expect("it waits");
            if let Some(c) = checked {
                let answer = match c {
                    Ok(outcomes) => Answer::Yes { place: p, outcomes },
                    Err(failed) => Answer::No { place: p, failed },
                };
                assert!(
                    w.decided != Some(true) || matches!(answer, Answer::Yes { .. }),
                    "it happened, so this group said yes"
                );
                w.answers.insert(self.group, answer);
                Self::decide(p, w);
                answered.push(w.id);
                self.changed.insert(w.id);
            }
            let Some(happened) = w.decided else { continue };
            let w = self.waiting.remove(&p).expect("it waits");
            self.changed.insert(w.id);
            if happened {
                self.state.apply(p, &w.part);
            }
            if let Some(o) = w.origin {
                let outcome = match w.answers.get(&self.group) {
                    Some(Answer::Yes { outcomes, .. }) => TxnOutcome::Committed(outcomes.clone()),
                    Some(Answer::No { failed, .. }) => TxnOutcome::Aborted(failed.clone()),
                    a => unreachable!("invariant: the only group answers itself, not {a:?}"),
                };
                self.state.remember(o, &outcome);
            }
            if w.forgotten {
                self.known.remove(&w.id);
                continue;
            }
            let answer = w.answers.get(&self.group).cloned();
            if answer.is_none() {
                // Decided before its turn came.
                answered.push(w.id);
            }
            // Invariant: `known` and `waiting` agree.
            self.known.get_mut(&w.id).expect("it is known").known = Known::Finished {
                happened,
                answer: answer.unwrap_or(Answer::Never),
            };
        }
        answered
    }

    /// The next to answer or to finish, and what it does if that is new.
    fn next(&self, unlogged: Option<Unlogged<'_>>) -> Option<(Place, Option<Ran>)> {
        for (p, w) in &self.waiting {
            if w.decided == Some(false) {
                return Some((*p, None));
            }
            let before =
                |names: &Names| self.waiting.range(..p).any(|(_, e)| meet(&e.names, names));
            if before(&w.names) {
                continue;
            }
            if w.answers.contains_key(&self.group) {
                if w.decided.is_some() {
                    return Some((*p, None));
                }
                continue;
            }
            let found = self.state.found(*p, &w.names);
            if !found.is_empty() {
                // A record it found through a unique key: another part may
                // name only the record, and so not have been held back. A
                // logged outcome says that the leader has waited for it.
                let settled = self.closed >= p.ts
                    || w.decided == Some(true)
                    || unlogged.is_some_and(|f| !f(*p, &found));
                if !settled || before(&found) {
                    continue;
                }
            }
            return Some((*p, Some(self.state.check(*p, &w.part))));
        }
        None
    }
}

/// A time reserved for a transaction that is not in the log yet.
struct Reserved {
    groups: Vec<u32>,
    part: Arc<Txn>,
    origin: Option<Origin>,
    names: Names,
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
    part: Arc<Txn>,
    origin: Option<Origin>,
}

/// What only a leader holds. All of it is lost with the leader.
struct Leader {
    /// For the times it gives out.
    group: u32,
    /// Above every time given out, logged, heard of or read at.
    clock: u64,
    reserved: BTreeMap<Id, Reserved>,
    /// Parts that wait until the log reserves more time.
    held: Vec<Held>,
    /// The requests of sessions that have no reply yet, by which transaction
    /// they are, and the later ones that wait for the same reply. One leader
    /// sees them all: whatever another one logs after it began is never
    /// committed. So no request gets into the log twice.
    sent: BTreeMap<Origin, (Id, Vec<Id>)>,
    /// Proposed and not committed yet: parts with place and names.
    logging: BTreeMap<Id, Option<(Place, Names)>>,
    /// Those of `logging` that are refused as their session is not known.
    expired: BTreeSet<Id>,
    early: BTreeMap<Id, Early>,
    /// When each undecided transaction began to wait here, and when the
    /// others were last asked.
    asked: BTreeMap<Id, (u64, u64)>,
    /// Which groups have the outcome of a transaction in their logs.
    done: BTreeMap<Id, BTreeSet<u32>>,
    entries: Vec<Entry>,
    closed_at: u64,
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
    leader: Option<Leader>,
    messages: Vec<(To, Message)>,
}

impl<S: State> Group<S> {
    pub fn new(queue: Queue<S>, limits: Limits) -> Group<S> {
        Group {
            queue,
            limits,
            leader: None,
            messages: Vec::new(),
        }
    }

    /// Another leads now.
    pub fn follow(&mut self) {
        self.leader = None;
        self.messages.clear();
    }

    pub fn leads(&self) -> bool {
        self.leader.is_some()
    }

    /// Lead the group, having taken in every entry a former leader can have
    /// committed.
    pub fn lead(&mut self) {
        let q = &self.queue;
        let sent = q.waiting.values();
        let sent = sent.filter_map(|w| Some((w.origin?, (w.id, Vec::new()))));
        self.leader = Some(Leader {
            group: q.group,
            sent: sent.collect(),
            clock: q.top.max(q.closed).max(q.reserved),
            reserved: BTreeMap::new(),
            held: Vec::new(),
            logging: BTreeMap::new(),
            expired: BTreeSet::new(),
            early: BTreeMap::new(),
            asked: BTreeMap::new(),
            done: BTreeMap::new(),
            entries: Vec::new(),
            closed_at: 0,
            may_at: 0,
            closing: q.closed,
            reserving: q.reserved,
            aging: q.too_old,
            telling: BTreeSet::new(),
            forgetting: BTreeSet::new(),
        });
        self.advance();
    }

    /// What to send, since the last call.
    pub fn take_messages(&mut self) -> Vec<(To, Message)> {
        std::mem::take(&mut self.messages)
    }

    /// What to log, in this order, since the last call.
    pub fn take_entries(&mut self) -> Vec<Entry> {
        let entries = self.leader.as_mut().map(|l| std::mem::take(&mut l.entries));
        entries.unwrap_or_default()
    }

    fn send(&mut self, to: To, m: Message) {
        self.messages.push((to, m));
    }

    /// Entries of the log are committed, the next ones after the last call.
    pub fn committed(&mut self, now_ms: u64, entries: &[Entry]) {
        for e in entries {
            let refused = self.queue.take(e);
            if let Some(id) = refused
                && let Some(l) = &mut self.leader
            {
                if l.expired.remove(&id) {
                    let reply = Err(Error::SessionExpired);
                    self.send(To::Client, Message::Replied { id, reply });
                } else {
                    self.say(id, Answer::Never);
                }
            }
            let Some(l) = &mut self.leader else { continue };
            match e {
                Entry::Part { id, .. } => {
                    l.logging.remove(id);
                    if let Some(early) = l.early.remove(id) {
                        for (from, a) in early.answers {
                            self.queue.heard(*id, from, a);
                        }
                    }
                }
                Entry::Refused(id) => {
                    l.logging.remove(id);
                    l.early.remove(id);
                }
                Entry::Outcomes(all) => {
                    for (id, _) in all {
                        l.telling.remove(id);
                    }
                }
                Entry::Forgotten(ids) => {
                    for id in ids {
                        l.forgetting.remove(id);
                        l.done.remove(id);
                    }
                }
                Entry::Closed(_) | Entry::Reserved(_) | Entry::TooOld(_) => {}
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
        let unlogged = |p: Place, names: &Names| {
            let reserved = l.reserved.values();
            let mut reserved = reserved.filter(|r| r.earliest() < p).map(|r| &r.names);
            let mut logging = l.logging.values().flatten();
            reserved.any(|n| meet(n, names)) || logging.any(|(at, n)| *at < p && meet(n, names))
        };
        let answered = self.queue.advance(Some(&unlogged));
        for id in answered {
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

    /// Tell everybody concerned.
    fn say(&mut self, id: Id, answer: Answer) {
        self.reply(id, &answer);
        let from = self.queue.group;
        let m = &self.queue.known[&id];
        let mut to: Vec<To> = m.groups.iter().copied().map(To::Group).collect();
        to.retain(|t| *t != To::Group(from));
        to.push(To::Client);
        for t in to {
            let answer = answer.clone();
            self.send(t, Message::Answer { id, from, answer });
        }
    }

    /// Tell the later copies of a session's request, if this is one.
    fn reply(&mut self, id: Id, answer: &Answer) {
        let Some(l) = &mut self.leader else { return };
        let mut same = Vec::new();
        l.sent.retain(|_, (first, again)| {
            if *first == id {
                same = std::mem::take(again);
            }
            *first != id
        });
        for id in same {
            let reply = match answer {
                Answer::Yes { outcomes, .. } => Ok(TxnOutcome::Committed(outcomes.clone())),
                Answer::No { failed, .. } => Ok(TxnOutcome::Aborted(failed.clone())),
                Answer::Never => unreachable!("invariant: a session's request has one group"),
            };
            self.send(To::Client, Message::Replied { id, reply });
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
            Message::Overloaded { .. } | Message::Replied { .. } => {}
        }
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
        if !h.groups.contains(&me) || h.origin.is_some() && h.groups.len() != 1 {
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
        if let Some(o) = h.origin {
            // Not if it has run since and was forgotten at once, as the
            // leader before had run it: then nobody was told.
            let on_way = |id: &Id| {
                let known = q.known.get(id).map(|m| &m.known);
                l.reserved.contains_key(id)
                    || l.logging.contains_key(id)
                    || l.held.iter().any(|h| h.id == *id)
                    || matches!(known, Some(Known::Waiting(_)))
            };
            if let Some((_, again)) = l.sent.get_mut(&o).filter(|(first, _)| on_way(first)) {
                if again.len() < limits.batch && !again.contains(&id) {
                    again.push(id);
                }
                return;
            }
            let reply = q.state.replied(o);
            if matches!(reply, Some(Err(Error::SessionExpired))) {
                // A deposed leader may not have heard of the session. So this
                // is said only once the refusal is committed.
                self.refuse(id);
                if let Some(l) = &mut self.leader
                    && l.logging.contains_key(&id)
                {
                    l.expired.insert(id);
                }
                return;
            }
            if let Some(reply) = reply {
                self.send(To::Client, Message::Replied { id, reply });
                return;
            }
        }
        let logging = l.logging.values().flatten().count();
        let all = l.reserved.len() + l.held.len() + logging + q.waiting.len();
        if all >= limits.waiting || q.known.len() >= limits.remembered {
            if h.groups.len() == 1 {
                self.send(To::Client, Message::Overloaded { id });
            } else {
                // Another group may have it already, and a late copy of this
                // part could still be logged, so the refusal must be too.
                self.refuse(id);
            }
            return;
        }
        if let Some(o) = h.origin {
            l.sent.insert(o, (id, Vec::new()));
        }
        self.reserve(now_ms, h);
    }

    /// Reserve a time for a part, or let it wait until there is one.
    fn reserve(&mut self, now_ms: u64, h: Held) {
        let me = self.queue.group;
        let (l, q, _) = self.lead_parts();
        let Some(ts) = l.tick(now_ms, q.reserved) else {
            l.held.push(h);
            return;
        };
        let Held {
            id,
            groups,
            part,
            origin,
        } = h;
        let own = Place { ts, group: me };
        let names = q.state.names(&part);
        let single = groups.len() == 1;
        let r = Reserved {
            groups,
            part,
            origin,
            names,
            own,
            place: single.then_some(own),
            times: BTreeMap::from([(me, own)]),
            since: now_ms,
        };
        l.reserved.insert(id, r);
        self.send_time(id);
        if let Some(l) = &mut self.leader
            && let Some(early) = l.early.get_mut(&id)
        {
            for (from, (place, logged)) in std::mem::take(&mut early.times) {
                self.time(now_ms, id, from, place, logged);
            }
        }
        self.log_ready();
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
        l.clock = l.clock.max(place.ts);
        if let Some(m) = q.known.get(&id) {
            if logged {
                return;
            }
            // It has a new leader, which lacks what we agreed before.
            let reply = match m.known {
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
                        answer,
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
        self.log_ready();
    }

    /// Log what has its place, in the order of places on each record.
    fn log_ready(&mut self) {
        let Some(l) = &mut self.leader else { return };
        loop {
            let ready = l.reserved.iter().find(|(id, r)| {
                r.place.is_some_and(|p| {
                    !l.reserved
                        .iter()
                        .any(|(o, e)| o != *id && e.earliest() < p && meet(&e.names, &r.names))
                })
            });
            let Some(id) = ready.map(|(id, _)| *id) else {
                break;
            };
            // Invariant: just found, and with its place.
            let r = l.reserved.remove(&id).expect("reserved");
            let place = r.place.expect("agreed");
            l.logging.insert(id, Some((place, r.names)));
            l.entries.push(Entry::Part {
                id,
                place,
                groups: r.groups,
                part: r.part,
                origin: r.origin,
            });
        }
    }

    /// Log that this group never logs a part of this transaction. Others
    /// hear of it only once that is committed.
    fn refuse(&mut self, id: Id) {
        let (l, q, limits) = self.lead_parts();
        if q.known.contains_key(&id) || l.logging.contains_key(&id) {
            return;
        }
        if l.logging.values().filter(|p| p.is_none()).count() >= limits.waiting {
            // It is sent or asked for again.
            return;
        }
        l.reserved.remove(&id);
        l.held.retain(|h| h.id != id);
        l.logging.insert(id, None);
        l.entries.push(Entry::Refused(id));
        self.log_ready();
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
        let known = self.queue.known.get(&id).map(|m| m.known.clone());
        let answer = self.answer(id);
        let (l, q, _) = self.lead_parts();
        let reply = if let Some(known) = known {
            match (answer, known) {
                (Some(answer), _) => Message::Answer {
                    id,
                    from: me,
                    answer,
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
        let (l, q, limits) = self.lead_parts();
        l.early
            .retain(|_, e| now_ms.saturating_sub(e.since) < 4 * limits.refuse_ms);
        let now = hlc::from_millis(now_ms);
        l.clock = l.clock.max(now.min(q.reserved));
        if now_ms.saturating_sub(l.closed_at) >= limits.close_ms {
            l.closed_at = now_ms;
            let first = l.reserved.values().map(|r| r.earliest().ts).min();
            let to = l.clock.min(first.map_or(u64::MAX, |ts| ts - 1));
            if to > l.closing {
                l.closing = to;
                l.entries.push(Entry::Closed(to));
            }
        }
        // Before the clock gets there, so that reads rarely wait.
        let now = now.max(l.clock);
        if now + hlc::from_millis(limits.reserve_ms / 2) > l.reserving {
            l.reserving = now + hlc::from_millis(limits.reserve_ms);
            l.entries.push(Entry::Reserved(l.reserving));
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

    fn log_outcomes(&mut self) {
        let (l, q, limits) = self.lead_parts();
        let new = q.known.iter().filter_map(|(id, m)| match m.known {
            Known::Finished { happened, .. } if !m.logged && !l.telling.contains(id) => {
                Some((*id, happened))
            }
            _ => None,
        });
        let new: Vec<(Id, bool)> = new.take(limits.batch).collect();
        if !new.is_empty() {
            l.telling.extend(new.iter().map(|(id, _)| *id));
            l.entries.push(Entry::Outcomes(new));
        }
    }

    /// Stop accepting old transactions, and forget those that no group can
    /// ask about any more.
    fn forget(&mut self, now_ms: u64) {
        let me = self.queue.group;
        let (l, q, limits) = self.lead_parts();
        let old = hlc::from_millis(now_ms.saturating_sub(limits.remember_ms));
        // Never one that is on its way into the log.
        let on_way = l.reserved.keys().chain(l.logging.keys());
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
        let l = self.leader.as_mut()?;
        let ts = at.unwrap_or_else(|| (l.clock + 1).max(hlc::from_millis(now_ms)));
        l.clock = l.clock.max(ts);
        Some(ts)
    }

    /// Whether [`Queue::state`] has every change to these records up to
    /// `ts`. The caller makes sure that this is still the leader, as for
    /// every strong read (R-CONS-1).
    pub fn readable(&self, ts: u64, names: &Names) -> bool {
        let Some(l) = &self.leader else { return false };
        let end = after(ts);
        let settled = |names: &Names| {
            let blocks = |p: Place, n: &Names| p < end && meet(n, names);
            !l.reserved.values().any(|r| blocks(r.earliest(), &r.names))
                && !l.logging.values().flatten().any(|(p, n)| blocks(*p, n))
                && !self.queue.waiting.iter().any(|(p, w)| blocks(*p, &w.names))
        };
        let state = &self.queue.state;
        let known = self.queue.reserved >= ts && settled(names);
        known && settled(&state.found(end, names)) && state.sound()
    }
}

impl Leader {
    /// A new time, if there is one that the log lets this leader give out.
    /// It may be behind the clock on the wall: if the log is slow, that is
    /// always further than what is reserved.
    fn tick(&mut self, now_ms: u64, reserved: u64) -> Option<u64> {
        // The group's first one at or after `from`.
        let own = u64::from(self.group) + 1;
        let first = |from: u64| {
            let up = from.saturating_sub(own).div_ceil(1 << GROUP_BITS);
            (up << GROUP_BITS) + own
        };
        let next = first(self.clock + 1);
        if next > reserved {
            return None;
        }
        let now = first(hlc::from_millis(now_ms));
        self.clock = if now <= reserved { next.max(now) } else { next };
        Some(self.clock)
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
