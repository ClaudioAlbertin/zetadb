//! An ordered group on a real log and a real engine: how its entries are
//! encoded, what of it is stored, and its records in a [`Db`].

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, OnceLock};

use zeta_core::catalog::Catalog;
use zeta_core::coord::Share;
use zeta_core::limits::SESSION_WINDOW;
use zeta_core::map::Map;
use zeta_core::{
    Db, Did, Error, Keep, OrderRow, Origin, Target, Tried, Txn, TxnOutcome, TxnPart, hlc,
};
use zeta_proto::{self as wire, ipb};

use super::line::key;
use prost::Message as _;

use super::{
    Answer, Body, Entry, Failed, Group, Id, Job, Keys, Known, Limits, Memory, Message, Moving,
    Name, Names, Place, Queue, Ran, Reads, Sent, ShardMessage, State, To, Todo, Waiting,
};

/// How many bytes of replies and of when sessions were used to keep that are not
/// in the engine yet. All are stored at more, which takes a while, so it is
/// well above what comes before the memtable is full and its flush stores
/// them: only requests that write next to nothing get there.
const MAX_UNSTORED: usize = 32 << 20;

/// How many sessions to know the latest request of.
const MAX_NEWEST: usize = 1 << 16;

/// What undecided transactions would write, by place.
struct Kept {
    all: BTreeMap<Place, Tried>,
    bytes: usize,
    /// See [`Limits::kept`].
    most: usize,
}

impl Kept {
    fn put(&mut self, p: Place, t: Tried) {
        let bytes = t.bytes();
        if self.bytes + bytes <= self.most && !self.all.contains_key(&p) {
            self.bytes += bytes;
            self.all.insert(p, t);
        }
    }

    fn take(&mut self, p: Place) -> Option<Tried> {
        let t = self.all.remove(&p)?;
        self.bytes -= t.bytes();
        Some(t)
    }
}

/// A group's records in the engine. A storage error is kept, and what is
/// returned instead means nothing: [`Ordered`] looks for one before anything
/// comes of it.
pub struct Engine {
    db: Arc<Db>,
    /// The requests of sessions that came since they were last noted, in order.
    sent: Vec<Origin>,
    /// The latest request of a session, by shard and id, that has a reply, or a
    /// later number. Whatever comes after it has not run. Filled in as sessions
    /// are asked about.
    newest: RefCell<Map<(u32, u128), u64>>,
    /// Whether the next session not in there may be looked up. That reads
    /// all its replies, so a new leader, which knows none, does one with
    /// each run and not all at once (R-LAT-3).
    look_up: Cell<bool>,
    kept: Kept,
    failed: OnceLock<Error>,
}

impl Engine {
    fn or<T>(&self, r: Result<T, Error>, instead: T) -> T {
        r.unwrap_or_else(|e| {
            let _ = self.failed.set(e);
            instead
        })
    }

    /// Whether no later request of the session can have its reply where this
    /// one's goes, as far as this knows.
    fn keeps_newest(&mut self, o: Origin) -> bool {
        let newest = self.newest.get_mut().get(&(o.shard, o.session));
        newest.is_some_and(|n| *n < o.seq.saturating_add(SESSION_WINDOW))
    }

    fn answered(&mut self, o: Origin) {
        if let Some(n) = self.newest.get_mut().get_mut(&(o.shard, o.session)) {
            *n = o.seq.max(*n);
        }
    }
}

fn record(keyspace: &str, key: &zeta_core::Tuple) -> Name {
    Name {
        keyspace: keyspace.into(),
        index: None,
        key: key.clone(),
    }
}

/// What is not there yet may be created as one before the part is logged.
fn may_be_unique(cat: &Catalog, keyspace: &str, index: &str) -> bool {
    let index = cat.get(keyspace).and_then(|ks| ks.index(index));
    index.map_or(true, |i| i.unique)
}

impl State for Engine {
    fn names(&self, part: &Txn) -> Names {
        let cat = self.db.catalog();
        let unique = |keyspace: &str, index: &str| may_be_unique(&cat, keyspace, index);
        let entry = |keyspace: &str, index: &str, key: &zeta_core::Tuple| Name {
            index: Some(index.into()),
            ..record(keyspace, key)
        };
        let mut names = Names::new();
        for c in &part.conditions {
            names.insert(match &c.target {
                Target::Pk(pk) => record(&c.keyspace, pk),
                Target::Unique { index, key } => entry(&c.keyspace, index, key),
            });
        }
        for op in &part.ops {
            let keyspace = op.keyspace();
            names.insert(record(keyspace, op.pk()));
            let keys = op
                .index_keys()
                .iter()
                .filter(|k| unique(keyspace, &k.index));
            names.extend(keys.map(|k| entry(keyspace, &k.index, &k.key)));
        }
        names
    }

    fn keys(&self, part: &Txn) -> Keys {
        let cat = self.db.catalog();
        let (mut unique, mut exists) = (false, true);
        let mut all = Vec::with_capacity(part.conditions.len() + 2 * part.ops.len());
        for c in &part.conditions {
            let ks = cat.get(&c.keyspace).ok();
            exists &= ks.is_some();
            all.push(match &c.target {
                Target::Pk(pk) => key(&c.keyspace, None, pk),
                Target::Unique { index, key: k } => {
                    unique = true;
                    exists &= ks.is_some_and(|ks| ks.index(index).is_ok());
                    key(&c.keyspace, Some(index), k)
                }
            });
        }
        for op in &part.ops {
            let keyspace = op.keyspace();
            let ks = cat.get(keyspace).ok();
            exists &= ks.is_some();
            all.push(key(keyspace, None, op.pk()));
            for k in op.index_keys() {
                let index = ks.and_then(|ks| ks.index(&k.index).ok());
                exists &= index.is_some();
                // As in `may_be_unique`.
                if index.is_none_or(|i| i.unique) {
                    unique = true;
                    all.push(key(keyspace, Some(&k.index), &k.key));
                }
            }
        }
        all.sort_unstable();
        all.dedup();
        Keys {
            all,
            unique,
            exists,
        }
    }

    fn unfit(&self, part: &Txn) -> Option<Failed> {
        let cat = self.db.catalog();
        let missing = |keyspace: &str, index: Option<&str>| {
            let ks = cat.get(keyspace);
            let found = ks.and_then(|ks| index.map_or(Ok(()), |i| ks.index(i).map(drop)));
            found.err()
        };
        let mut failed = Failed::new();
        for (i, c) in part.conditions.iter().enumerate() {
            let index = match &c.target {
                Target::Pk(_) => None,
                Target::Unique { index, .. } => Some(index.as_str()),
            };
            let e = missing(&c.keyspace, index);
            failed.extend(e.map(|e| (TxnPart::Condition(i), e)));
        }
        if failed.is_empty() {
            let first = part.ops.iter().enumerate().find_map(|(i, op)| {
                let keys = op.index_keys().iter().map(|k| Some(k.index.as_str()));
                let mut all = std::iter::once(None).chain(keys);
                let e = all.find_map(|index| missing(op.keyspace(), index))?;
                Some((TxnPart::Op(i), e))
            });
            failed.extend(first);
        }
        (!failed.is_empty()).then_some(failed)
    }

    fn found(&self, place: Place, names: &Names) -> Names {
        let mut found = Names::new();
        for n in names {
            let Some(index) = &n.index else { continue };
            // Before the place: nothing else is at the same timestamp.
            let holder = self
                .db
                .holder_at(place.ts.saturating_sub(1), &n.keyspace, index, &n.key);
            found.extend(self.or(holder, None).map(|pk| record(&n.keyspace, &pk)));
        }
        found
    }

    fn found_by(&self, place: Place, part: &Txn) -> Vec<u64> {
        // As above.
        let found = self.db.holders_at(place.ts.saturating_sub(1), part);
        let found = self.or(found, Vec::new());
        let found = found.iter().map(|(keyspace, pk)| key(keyspace, None, pk));
        found.collect()
    }

    fn drop_kept(&mut self, place: Place) {
        self.kept.take(place);
    }

    fn keeps_any(&self) -> bool {
        !self.kept.all.is_empty()
    }

    fn replied(&self, o: Origin) -> Option<Result<TxnOutcome, Error>> {
        let mut newest = self.newest.borrow_mut();
        let session = (o.shard, o.session);
        if newest.get(&session).is_some_and(|n| o.seq > *n) && self.db.knows_session(o) {
            return None;
        }
        if !newest.contains_key(&session) && self.look_up.replace(false) {
            if newest.len() >= MAX_NEWEST {
                newest.clear();
            }
            let last = self.or(self.db.newest_reply(o.shard, o.session), None);
            newest.insert(session, last.unwrap_or(0));
        }
        self.or(self.db.replied(o), None)
    }

    fn run(&mut self, all: &[Job]) -> Vec<Option<Ran>> {
        let mut jobs = Vec::with_capacity(all.len());
        for j in all {
            if let Todo::Run(Some(o)) = j.todo {
                self.answered(o);
            }
        }
        for j in all {
            let todo = match j.todo {
                Todo::Run(origin) => zeta_core::Todo::Run(origin.map(|origin| Keep {
                    origin,
                    newest: self.keeps_newest(origin),
                })),
                Todo::Try => zeta_core::Todo::Try,
                Todo::Do => zeta_core::Todo::Do(self.kept.take(j.place)),
            };
            jobs.push(zeta_core::Job {
                ts: j.place.ts,
                txn: j.part.clone(),
                keys: j.keys.clone(),
                unheld: j.unheld,
                todo,
            });
        }
        self.look_up.set(true);
        let did = match self.db.run_batch(jobs) {
            Ok(did) => did,
            Err(e) => {
                let _ = self.failed.set(e);
                // It means nothing, but is one for each.
                let nothing = |j: &Job| (!matches!(j.todo, Todo::Do)).then(|| Err(Failed::new()));
                return all.iter().map(nothing).collect();
            }
        };
        let ran = |o| match o {
            TxnOutcome::Committed(o) => Ok(o),
            TxnOutcome::Aborted(f) => Err(f),
        };
        let did = did.into_iter().zip(all).map(|(d, j)| match d {
            Did::Ran(o) => Some(ran(o)),
            Did::Tried(o, tried) => {
                if let Some(t) = tried {
                    self.kept.put(j.place, t);
                }
                Some(ran(o))
            }
            Did::Done => None,
        });
        did.collect()
    }

    fn sent(&mut self, o: Origin) {
        self.sent.push(o);
    }

    fn remember(&mut self, o: Origin, outcome: &TxnOutcome) {
        self.answered(o);
        self.or(self.db.remember(o, outcome), ());
    }

    fn gave_away(&self, part: &Txn) -> Option<String> {
        let cat = self.db.catalog();
        let gave = |k: &str| cat.given.values().any(|g| g.keyspace == k);
        // Seldom one that is not here, so no copy of the names is kept.
        let mut all = part.keyspaces();
        let k = all.find(|k| !cat.by_name.contains_key(*k) && gave(k))?;
        Some(k.into())
    }

    fn has_shard(&self, id: u32) -> bool {
        self.db.catalog().by_id(id).is_some()
    }

    fn expires_by(&self, now_ms: u64) -> bool {
        self.db.next_expiry_ms() <= now_ms
    }

    fn sound(&self) -> bool {
        self.failed.get().is_none()
    }
}

/// One replica of a group, stored in its engine.
pub(crate) struct Ordered {
    pub group: Group<Engine>,
    db: Arc<Db>,
    /// While its replica leads: the term, and the log index up to which there
    /// may be entries that this leader did not log or lost sight of. It gives
    /// out times once those are applied.
    leads: Option<(u64, u64)>,
}

/// The most bytes of entries in one of the log's.
const MAX_ENTRY_BYTES: usize = 1 << 20;

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

impl Ordered {
    /// As the engine has it, which is ordered.
    pub fn open(db: Arc<Db>, group: u32, limits: Limits, reads: Arc<Reads>) -> io::Result<Ordered> {
        let state = Engine {
            db: db.clone(),
            sent: Vec::new(),
            newest: RefCell::default(),
            look_up: Cell::new(true),
            kept: Kept {
                all: BTreeMap::new(),
                bytes: 0,
                most: limits.kept,
            },
            failed: OnceLock::new(),
        };
        let rows = db.order_rows().map_err(io_err)?;
        let mut queue = Queue::after(group, state, db.commit_ts());
        queue.load(rows).map_err(io_err)?;
        Ok(Ordered {
            group: Group::with_reads(queue, limits, reads),
            db,
            leads: None,
        })
    }

    /// Apply the log's entry at `at`.
    pub fn apply(&mut self, now_ms: u64, o: ipb::Order, at: u64) -> io::Result<()> {
        self.apply_ours(now_ms, &entries_from_pb(o)?, at)
    }

    /// The same for an entry that this replica proposed.
    pub fn apply_ours(&mut self, now_ms: u64, entries: &[Entry], at: u64) -> io::Result<()> {
        self.group.reads().reach(at);
        self.group.committed(now_ms, entries);
        self.store(Some(at))
    }

    /// Record how far the group is, before anybody hears of it. What it knows
    /// of its transactions stays in memory: most of them are over before it is
    /// worth storing, and the log has them. It has to be stored before the
    /// engine's state becomes durable or goes elsewhere
    /// ([`Ordered::store_rows`]).
    pub fn store(&mut self, at: Option<u64>) -> io::Result<()> {
        if std::mem::take(&mut self.group.queue.more_untold) {
            self.group.reads().leave_untold();
        }
        let state = &mut self.group.queue.state;
        let sent = super::take_all(&mut state.sent);
        if self.db.touch_sessions(&sent) > MAX_UNSTORED {
            self.db.store_sessions().map_err(io_err)?;
        }
        if let Some(e) = self.group.queue.state.failed.get() {
            return Err(io_err(e));
        }
        // Never so many that storing the rest takes long.
        let more = self
            .group
            .queue
            .unstored()
            .saturating_sub(self.group.limits.unstored);
        if more > 0 {
            let rows = self.group.queue.take_rows(more);
            self.db.keep_order(&rows).map_err(io_err)?;
        }
        let resolved = self.group.queue.resolved();
        self.db.settle(resolved, at).map_err(io_err)
    }

    /// Store what the group knows of its transactions, so that the engine has
    /// all of its state but for the sessions ([`Db::store_sessions`]).
    pub fn store_rows(&mut self) -> io::Result<()> {
        let rows = self.group.queue.take_rows(usize::MAX);
        self.db.keep_order(&rows).map_err(io_err)
    }

    /// Be done with all that names a keyspace that the group is about to give
    /// away, as the log's next entry says.
    pub fn leaves(&mut self, keyspace: &str) -> io::Result<()> {
        let done = self.group.left(keyspace);
        assert!(done, "nothing is open on a shard that leaves");
        self.store(None)
    }

    /// The group gave shard `id` away.
    pub fn gave(&mut self, id: u32) {
        let newest = self.group.queue.state.newest.get_mut();
        newest.retain(|(shard, _), _| *shard != id);
    }

    /// Follow whoever leads the log: `term` if this replica does, whose log
    /// ends at `last` and is applied up to `applied`.
    pub fn role(&mut self, term: Option<u64>, last: u64, applied: u64) {
        let Some(term) = term else {
            self.group.follow();
            self.leads = None;
            return;
        };
        let from = match self.leads {
            Some((t, from)) if t == term => from,
            _ => {
                self.group.follow();
                self.leads = Some((term, last));
                last
            }
        };
        if !self.group.leads() && applied >= from {
            self.group.reads().reach(applied);
            self.group.lead();
        }
    }

    /// What to log before another replica is asked to lead
    /// ([`Group::hand_over`]). Follow it with [`Ordered::dropped`].
    pub fn hand_over(&mut self) -> Option<(ipb::Order, Vec<Entry>)> {
        let e = self.group.hand_over()?;
        let order = ipb::Order {
            entries: vec![entry_to_pb(&e)],
            ..Default::default()
        };
        Some((order, vec![e]))
    }

    /// These entries were not logged, those before up to `last` may be: begin
    /// again as a new leader would.
    pub fn dropped(&mut self, last: u64, entries: &[Entry]) {
        self.group.follow();
        self.group.not_logged(entries);
        if let Some((_, from)) = &mut self.leads {
            *from = last;
        }
    }

    /// What to log, in parts that fit in one entry of the log, also as it was
    /// before it was encoded.
    pub fn take_entries(&mut self) -> Vec<(ipb::Order, Vec<Entry>)> {
        use prost::Message as _;
        let mut out: Vec<(ipb::Order, Vec<Entry>)> = Vec::new();
        let mut size = 0;
        for e in self.group.take_entries() {
            let encoded = entry_to_pb(&e);
            let len = encoded.encoded_len();
            if out.is_empty() || size + len > MAX_ENTRY_BYTES {
                out.push(Default::default());
                size = 0;
            }
            size += len;
            // Invariant: just pushed, if there was none.
            let (order, entries) = out.last_mut().expect("one");
            order.entries.push(encoded);
            entries.push(e);
        }
        out
    }

    pub fn take_messages(&mut self) -> Vec<(To, Message)> {
        self.group.take_messages()
    }
}

fn entries_from_pb(o: ipb::Order) -> io::Result<Vec<Entry>> {
    let entries = o.entries.into_iter().map(entry_from_pb);
    entries.collect::<Result<_, _>>().map_err(io_err)
}

fn bad(what: &str) -> Error {
    Error::Corruption(format!("order: {what}"))
}

fn id_to_pb(id: &Id) -> ipb::OrderId {
    ipb::OrderId {
        birth: id.birth,
        nonce: id.nonce,
    }
}

fn id_from_pb(id: ipb::OrderId) -> Id {
    Id {
        birth: id.birth,
        nonce: id.nonce,
    }
}

fn place_to_pb(p: Place) -> ipb::OrderPlace {
    ipb::OrderPlace {
        ts: p.ts,
        group: p.group,
    }
}

fn place_from_pb(p: Option<ipb::OrderPlace>) -> Result<Place, Error> {
    let p = p.ok_or_else(|| bad("no place"))?;
    Ok(Place {
        ts: p.ts,
        group: p.group,
    })
}

fn part_to_pb(
    id: &Id,
    place: Option<Place>,
    groups: &[u32],
    part: &Body,
    sent: Option<&Sent>,
) -> ipb::OrderPart {
    let shares = sent.into_iter().flat_map(|o| &*o.shares);
    ipb::OrderPart {
        id: Some(id_to_pb(id)),
        place: place.map(place_to_pb),
        groups: groups.to_vec(),
        part: part.encoded().clone(),
        origin: sent.map(|o| wire::origin_to_pb(o.origin)),
        shares: shares.map(share_to_pb).collect(),
    }
}

fn share_to_pb(s: &Share) -> ipb::OrderShare {
    ipb::OrderShare {
        conditions: s.conds.clone(),
        ops: s.ops.clone(),
    }
}

fn sent_from_pb(
    origin: Option<ipb::Origin>,
    shares: Vec<ipb::OrderShare>,
) -> Result<Option<Sent>, Error> {
    let shares = shares.into_iter().map(|s| Share {
        conds: s.conditions,
        ops: s.ops,
    });
    let shares: Arc<[Share]> = shares.collect();
    Ok(wire::origin_from_pb(origin)?.map(|origin| Sent { origin, shares }))
}

fn reply_to_pb(id: Option<&Id>, origin: Origin, outcome: &TxnOutcome) -> ipb::OrderReply {
    ipb::OrderReply {
        id: id.map(id_to_pb),
        origin: Some(wire::origin_to_pb(origin)),
        outcome: Some(wire::txn_outcome_to_pb(outcome.clone())),
    }
}

fn reply_from_pb(r: ipb::OrderReply) -> Result<(Origin, TxnOutcome), Error> {
    let origin = wire::origin_from_pb(r.origin)?;
    let outcome = r.outcome.ok_or_else(|| bad("no reply"))?;
    let origin = origin.ok_or_else(|| bad("a reply to nobody"))?;
    Ok((origin, wire::txn_outcome_from_pb(outcome)?))
}

/// A part with its id, its place and where a session sent it.
type Part = (Id, Place, Vec<u32>, Arc<Body>, Option<Sent>);

fn txn_from(part: &[u8]) -> Result<Txn, Error> {
    let part = zeta_proto::pb::TxnRequest::decode(part).map_err(|_| bad("a part"))?;
    wire::txn_from_pb(part)
}

fn part_from_pb(p: ipb::OrderPart) -> Result<Part, Error> {
    Ok((
        id_from_pb(p.id.ok_or_else(|| bad("a part without an id"))?),
        place_from_pb(p.place)?,
        p.groups,
        Arc::new(txn_from(&p.part)?.into()),
        sent_from_pb(p.origin, p.shares)?,
    ))
}

fn entry_to_pb(e: &Entry) -> ipb::OrderEntry {
    use ipb::order_entry::Entry as E;
    let ids = |all: &[(Id, bool)], is: bool| {
        let of = all.iter().filter(|(_, happened)| *happened == is);
        of.map(|(id, _)| id_to_pb(id)).collect()
    };
    let e = match e {
        Entry::Part {
            id,
            place,
            groups,
            part,
            origin,
        } => E::Part(part_to_pb(id, Some(*place), groups, part, origin.as_ref())),
        Entry::Refused(id) => E::Refused(id_to_pb(id)),
        Entry::Outcomes(all) => E::Outcomes(ipb::OrderOutcomes {
            happened: ids(all, true),
            not: ids(all, false),
        }),
        Entry::Reply {
            id,
            origin,
            outcome,
        } => E::Reply(reply_to_pb(Some(id), *origin, outcome)),
        Entry::Closed(ts) => E::Closed(*ts),
        Entry::Reserved(ts) => E::Reserved(*ts),
        Entry::TooOld(ts) => E::TooOld(*ts),
        Entry::Forgotten(ids) => E::Forgotten(ipb::OrderIds {
            ids: ids.iter().map(id_to_pb).collect(),
        }),
    };
    ipb::OrderEntry { entry: Some(e) }
}

fn entry_from_pb(e: ipb::OrderEntry) -> Result<Entry, Error> {
    use ipb::order_entry::Entry as E;
    Ok(match e.entry.ok_or_else(|| bad("an empty entry"))? {
        E::Part(p) => {
            let (id, place, groups, part, origin) = part_from_pb(p)?;
            Entry::Part {
                id,
                place,
                groups,
                part,
                origin,
            }
        }
        E::Refused(id) => Entry::Refused(id_from_pb(id)),
        E::Outcomes(o) => {
            let happened = o.happened.into_iter().map(|id| (id_from_pb(id), true));
            let not = o.not.into_iter().map(|id| (id_from_pb(id), false));
            Entry::Outcomes(happened.chain(not).collect())
        }
        E::Reply(mut r) => {
            let id = r.id.take().ok_or_else(|| bad("a reply without an id"))?;
            let (origin, outcome) = reply_from_pb(r)?;
            Entry::Reply {
                id: id_from_pb(id),
                origin,
                outcome,
            }
        }
        E::Closed(ts) => Entry::Closed(ts),
        E::Reserved(ts) => Entry::Reserved(ts),
        E::TooOld(ts) => Entry::TooOld(ts),
        E::Forgotten(f) => Entry::Forgotten(f.ids.into_iter().map(id_from_pb).collect()),
    })
}

fn answer_to_pb(group: u32, a: &Answer) -> ipb::OrderAnswer {
    let (place, outcome) = match a {
        Answer::Yes { place, outcomes } => {
            (Some(*place), Some(TxnOutcome::Committed(outcomes.clone())))
        }
        Answer::No { place, failed } => (Some(*place), Some(TxnOutcome::Aborted(failed.clone()))),
        Answer::Never => (None, None),
    };
    ipb::OrderAnswer {
        group,
        place: place.map(place_to_pb),
        outcome: outcome.map(wire::txn_outcome_to_pb),
    }
}

fn answer_from_pb(a: ipb::OrderAnswer) -> Result<(u32, Answer), Error> {
    let answer = match a.outcome {
        None => Answer::Never,
        Some(o) => {
            let place = place_from_pb(a.place)?;
            match wire::txn_outcome_from_pb(o)? {
                TxnOutcome::Committed(outcomes) => Answer::Yes { place, outcomes },
                TxnOutcome::Aborted(failed) => Answer::No { place, failed },
            }
        }
    };
    Ok((a.group, answer))
}

/// A message, for another node.
pub fn message_to_pb(m: &Message) -> ipb::OrderMessage {
    use ipb::order_message::Message as M;
    let from = |id: &Id, from: u32| ipb::OrderFrom {
        id: Some(id_to_pb(id)),
        from,
    };
    let m = match m {
        Message::Part {
            id,
            groups,
            part,
            origin,
        } => M::Part(part_to_pb(id, None, groups, part, origin.as_ref())),
        Message::Replied { id, reply, ts } => M::Replied(ipb::OrderReplied {
            ts: *ts,
            id: Some(id_to_pb(id)),
            outcome: reply.clone().ok().map(wire::txn_outcome_to_pb),
            error: reply.as_ref().err().map(wire::error_to_pb),
        }),
        Message::Time {
            id,
            from,
            place,
            logged,
        } => M::Time(ipb::OrderTime {
            id: Some(id_to_pb(id)),
            from: *from,
            place: Some(place_to_pb(*place)),
            logged: *logged,
        }),
        Message::Answer { id, from, answer } => M::Answer(ipb::OrderAnswered {
            id: Some(id_to_pb(id)),
            answer: Some(answer_to_pb(*from, answer)),
        }),
        Message::Ask { id, from, refuse } => M::Ask(ipb::OrderAsk {
            id: Some(id_to_pb(id)),
            from: *from,
            refuse: *refuse,
        }),
        Message::Gone { id } => M::Gone(id_to_pb(id)),
        Message::May { id, from: f } => M::May(from(id, *f)),
        Message::Done { id, from: f } => M::Done(from(id, *f)),
        Message::Overloaded { id } => M::Overloaded(id_to_pb(id)),
        Message::NotYet { id, from: f } => M::NotYet(from(id, *f)),
        Message::Shard(m) => {
            let mut all = ipb::ShardMove {
                shard: m.shard,
                term: m.term,
                to: m.to,
                ..Default::default()
            };
            match m.what {
                Moving::Move => M::Move(all),
                Moving::Take { from, ts } => {
                    (all.from, all.ts) = (from, ts);
                    M::Take(all)
                }
                Moving::Taken => M::Taken(all),
                Moving::Moved => M::Moved(all),
            }
        }
    };
    ipb::OrderMessage { message: Some(m) }
}

pub fn message_from_pb(m: ipb::OrderMessage) -> Result<Message, Error> {
    use ipb::order_message::Message as M;
    let id = |id: Option<ipb::OrderId>| id.map(id_from_pb).ok_or_else(|| bad("no id"));
    Ok(match m.message.ok_or_else(|| bad("an empty message"))? {
        M::Part(p) => Message::Part {
            id: id(p.id)?,
            groups: p.groups,
            // The leader logs it as it came.
            part: Arc::new(Body::with(txn_from(&p.part)?, p.part)),
            origin: sent_from_pb(p.origin, p.shares)?,
        },
        M::Replied(r) => Message::Replied {
            id: id(r.id)?,
            ts: r.ts,
            reply: match (r.outcome, r.error) {
                (Some(o), _) => Ok(wire::txn_outcome_from_pb(o)?),
                (None, Some(e)) => Err(wire::error_from_pb(e)),
                (None, None) => return Err(bad("no reply")),
            },
        },
        M::Time(t) => Message::Time {
            id: id(t.id)?,
            from: t.from,
            place: place_from_pb(t.place)?,
            logged: t.logged,
        },
        M::Answer(a) => {
            let (from, answer) = answer_from_pb(a.answer.ok_or_else(|| bad("no answer"))?)?;
            Message::Answer {
                id: id(a.id)?,
                from,
                answer,
            }
        }
        M::Ask(a) => Message::Ask {
            id: id(a.id)?,
            from: a.from,
            refuse: a.refuse,
        },
        M::Gone(i) => Message::Gone { id: id_from_pb(i) },
        M::May(f) => Message::May {
            id: id(f.id)?,
            from: f.from,
        },
        M::Done(f) => Message::Done {
            id: id(f.id)?,
            from: f.from,
        },
        M::Overloaded(i) => Message::Overloaded { id: id_from_pb(i) },
        M::NotYet(f) => Message::NotYet {
            id: id(f.id)?,
            from: f.from,
        },
        M::Move(m) => shard(Moving::Move, m),
        M::Take(m) => {
            let (from, ts) = (m.from, m.ts);
            shard(Moving::Take { from, ts }, m)
        }
        M::Taken(m) => shard(Moving::Taken, m),
        M::Moved(m) => shard(Moving::Moved, m),
    })
}

fn shard(what: Moving, m: ipb::ShardMove) -> Message {
    Message::Shard(ShardMessage {
        what,
        shard: m.shard,
        term: m.term,
        to: m.to,
    })
}

fn row_key(id: &Id) -> Vec<u8> {
    [id.birth.to_be_bytes(), id.nonce.to_be_bytes()].concat()
}

/// The row of what is of no one transaction. The others have longer keys.
const MARKS: &[u8] = &[];

impl<S: State> Queue<S> {
    /// How many rows changed since they were taken.
    pub fn unstored(&self) -> usize {
        self.changed.len()
    }

    /// What to store: the rows that changed, up to `max` of them, those of the
    /// oldest transactions first, as the least still happens to them. What
    /// belongs to none comes with the last.
    pub fn take_rows(&mut self, max: usize) -> Vec<OrderRow> {
        use prost::Message as _;
        let mut rows = Vec::new();
        while rows.len() < max
            && let Some((id, _)) = self.changed.pop_first()
        {
            let row = self.known.get(&id).map(|m| self.row(&id, m));
            rows.push((row_key(&id), row.map(|r| r.encode_to_vec())));
        }
        if self.changed.is_empty() && std::mem::take(&mut self.marks_changed) {
            let marks = ipb::OrderMarks {
                top: self.top,
                closed: self.closed,
                reserved: self.reserved,
                too_old: self.too_old,
            };
            rows.push((MARKS.to_vec(), Some(marks.encode_to_vec())));
        }
        rows
    }

    fn row(&self, id: &Id, m: &Memory) -> ipb::OrderRow {
        let row = ipb::OrderRow {
            groups: m.groups.clone(),
            logged: m.logged,
            reply: m.reply.as_ref().map(|(o, r)| reply_to_pb(None, *o, r)),
            ..Default::default()
        };
        match &m.known {
            Known::Refused => row,
            Known::Finished { happened, answer } => ipb::OrderRow {
                answers: vec![answer_to_pb(self.group, answer)],
                decided: true,
                happened: *happened,
                ..row
            },
            Known::Waiting(p) => {
                // Invariant: `known` and `waiting` agree.
                let w = &self.waiting[p];
                ipb::OrderRow {
                    part: Some(part_to_pb(
                        id,
                        Some(*p),
                        &w.groups,
                        &w.part,
                        w.origin.as_ref(),
                    )),
                    answers: w.answers.iter().map(|(g, a)| answer_to_pb(*g, a)).collect(),
                    decided: w.decided.is_some(),
                    happened: w.decided == Some(true),
                    forgotten: w.forgotten,
                    unfit: w.unfit.as_ref().map(|failed| {
                        let (place, failed) = (*p, failed.clone());
                        answer_to_pb(self.group, &Answer::No { place, failed })
                    }),
                    ..row
                }
            }
        }
    }

    /// Take in the rows that were stored.
    fn load(&mut self, rows: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), Error> {
        use prost::Message as _;
        for (k, v) in rows {
            if k == MARKS {
                let m = ipb::OrderMarks::decode(&v[..]).map_err(|_| bad("marks"))?;
                self.top = m.top;
                self.closed = m.closed;
                self.reserved = m.reserved;
                self.too_old = m.too_old;
                continue;
            }
            let k: [u8; 16] = k.try_into().map_err(|_| bad("a row's key"))?;
            let k = u128::from_be_bytes(k);
            let id = Id {
                birth: (k >> 64) as u64,
                nonce: k as u64,
            };
            let row = ipb::OrderRow::decode(&v[..]).map_err(|_| bad("a row"))?;
            let answers = row.answers.into_iter().map(answer_from_pb);
            let mut answers = answers.collect::<Result<BTreeMap<_, _>, _>>()?;
            let known = match row.part {
                Some(p) => {
                    let (_, place, groups, part, origin) = part_from_pb(p)?;
                    let w = Waiting {
                        busy: super::Busy::default(),
                        id,
                        groups,
                        named: super::Named::of(&self.state, &part),
                        part,
                        origin,
                        answers,
                        unfit: match row.unfit.map(answer_from_pb).transpose()? {
                            None => None,
                            Some((_, Answer::No { failed, .. })) => Some(failed),
                            Some(_) => return Err(bad("what failed")),
                        },
                        decided: row.decided.then_some(row.happened),
                        trying: false,
                        forgotten: row.forgotten,
                    };
                    self.wait(place, w);
                    Known::Waiting(place)
                }
                None if row.decided => Known::Finished {
                    happened: row.happened,
                    answer: answers
                        .remove(&self.group)
                        .ok_or_else(|| bad("no answer"))?,
                },
                None => Known::Refused,
            };
            if !row.logged && matches!(known, Known::Finished { .. }) {
                self.untold.insert(id);
            }
            let m = Memory {
                known,
                groups: row.groups,
                logged: row.logged,
                reply: row.reply.map(reply_from_pb).transpose()?,
            };
            self.known.insert(id, m);
        }
        self.changed = BTreeMap::new();
        Ok(())
    }
}

/// A timestamp's millisecond, for [`Group`].
pub(crate) fn now_ms(clock: &hlc::Hlc) -> u64 {
    hlc::millis(clock.wall())
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::vfs::SimVfs;
    use zeta_core::{DbOptions, WriteOp, WriteOutcome, tuple};

    /// Two requests of a session whose replies have the same place, the later
    /// one first: its reply stays, whatever is known of the session.
    // spec: R-API-6
    #[test]
    fn the_reply_of_a_later_request_stays() {
        for (known, together) in [(false, false), (false, true), (true, false), (true, true)] {
            let db = Db::open(Arc::new(SimVfs::new()), "db", DbOptions::default()).unwrap();
            db.create_keyspace("k", &[]).unwrap();
            let shard = zeta_core::layout::FIRST_SHARD;
            db.register_session_at(shard, 9, None).unwrap();
            db.begin_order(None).unwrap();
            let db = Arc::new(db);
            let limits = Limits::default();
            let mut o = Ordered::open(db.clone(), 0, limits, Arc::default()).unwrap();
            let e = &mut o.group.queue.state;
            let origin = |seq| Origin {
                shard,
                session: 9,
                seq,
            };
            let job = |seq: u64, ms: u64| {
                let part = Txn {
                    conditions: Vec::new(),
                    ops: vec![WriteOp::Delete {
                        keyspace: "k".into(),
                        pk: tuple![seq],
                        cond: None,
                    }],
                };
                let ts = hlc::from_millis(ms) + 1;
                let id = Id {
                    birth: ts,
                    nonce: seq,
                };
                Job {
                    place: Place { ts, group: 0 },
                    keys: [key("k", None, &tuple![seq])].into(),
                    unheld: false,
                    part: Arc::new(part.into()),
                    todo: Todo::Run(Some(origin(seq))),
                    id,
                    _busy: Default::default(),
                }
            };
            if known {
                assert_eq!(e.replied(origin(1)), None);
                assert!(e.keeps_newest(origin(1)));
            }
            let (later, late) = (job(1 + SESSION_WINDOW, 1_000), job(1, 2_000));
            if together {
                e.run(&[later, late]);
            } else {
                e.run(&[later]);
                e.run(&[late]);
            }
            let outcome = TxnOutcome::Committed(vec![WriteOutcome::Deleted { existed: false }]);
            let kept = db.replied(origin(1 + SESSION_WINDOW)).unwrap();
            assert_eq!(kept, Some(Ok(outcome)), "{known} {together}");
        }
    }
}
