//! Simulation of the order between groups (`zeta_replica::order`, step 3 of
//! proposals/ordered-groups.md).
//!
//! Three groups of three replicas run random transactions on few records,
//! with unique keys, conditions and expiry. Messages are lost, repeated and
//! late, clocks are off, and leaders crash or are deposed and go on. Raft
//! itself is left out: a log is a list, a leader's entries are committed a
//! little later in their order, and a new leader has every committed one.
//!
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;
use std::sync::Arc;

use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::*;
use zeta_replica::order::{
    Answer, Body, Entry, Group, Id, Job, Limits, Message, Name, Names, Place, Queue, Ran, State,
    To, Todo,
};

mod orders;
use orders::{dump, env, indexes, keyspace, part, seeds};

const GROUPS: u32 = 3;
const REPLICAS: usize = 3;
/// When requests, crashes and losses end, and when all must be settled.
const LOAD_MS: u64 = 600;
const CALM_MS: u64 = 700;
const END_MS: u64 = 2_600;

/// A group's records as the reference model has them after each
/// transaction, in the order of places (R-VER-1).
#[derive(Clone)]
struct History {
    start: Model,
    done: BTreeMap<Place, (Txn, Vec<WriteOutcome>, Model)>,
    /// Every record that was ever given a unique key: more than hold it.
    holders: BTreeMap<Name, Names>,
    /// When the first record expires, for a test that says so.
    expiry: u64,
}

fn record(keyspace: &str, key: &Tuple) -> Name {
    Name {
        keyspace: keyspace.into(),
        index: None,
        key: key.clone(),
    }
}

fn unique(keyspace: &str, key: &Tuple) -> Name {
    Name {
        keyspace: keyspace.into(),
        index: Some("u".into()),
        key: key.clone(),
    }
}

fn pk(op: &WriteOp) -> &Tuple {
    match op {
        WriteOp::Put { pk, .. }
        | WriteOp::AddKeys { pk, .. }
        | WriteOp::RemoveKeys { pk, .. }
        | WriteOp::Delete { pk, .. }
        | WriteOp::Add { pk, .. }
        | WriteOp::SetTtl { pk, .. } => pk,
    }
}

fn keys(op: &WriteOp) -> &[IndexKey] {
    match op {
        WriteOp::Put { keys: Some(k), .. } => k,
        WriteOp::AddKeys { keys, .. } | WriteOp::RemoveKeys { keys, .. } => keys,
        _ => &[],
    }
}

/// Run `part` at `place`. Its versions come from its place.
fn run(m: &mut Model, place: Place, part: &Txn) -> TxnOutcome {
    let version = (place.ts * 8 + u64::from(place.group)) * 32;
    m.begin_entry(place.ts);
    m.apply_txn_after(version, place.ts, part).unwrap()
}

impl History {
    fn new(group: u32) -> History {
        let mut start = Model::new();
        start.create_keyspace(&keyspace(group), &indexes()).unwrap();
        // Above every version that a place gives.
        start.reserve_versions(1 << 62);
        History {
            start,
            done: BTreeMap::new(),
            holders: BTreeMap::new(),
            expiry: u64::MAX,
        }
    }

    /// The records after everything before `place`.
    fn before(&self, place: Place) -> &Model {
        let last = self.done.range(..place).next_back();
        last.map_or(&self.start, |(_, (_, _, m))| m)
    }

    /// The records at timestamp `ts`, without those expired by then.
    fn at(&self, ts: u64) -> Model {
        let end = Place {
            ts: ts + 1,
            group: 0,
        };
        let mut m = self.before(end).clone();
        m.begin_entry(ts);
        m
    }

    /// Whether record `r` had the unique key as of `place`, when last
    /// written, though it may have expired since.
    fn holds(&self, place: Place, r: &Name, key: &Name) -> bool {
        let mut before = self.done.range(..place).rev();
        let last = before.find(|(_, (t, ..))| t.ops.iter().any(|op| *pk(op) == r.key));
        last.is_some_and(|(_, (_, _, m))| {
            let holder = m.get_by(&key.keyspace, "u", &key.key).unwrap();
            holder.is_some_and(|h| h.pk == r.key)
        })
    }
}

impl State for History {
    fn expires_by(&self, now_ms: u64) -> bool {
        self.expiry <= now_ms
    }

    fn names(&self, part: &Txn) -> Names {
        let mut names = Names::new();
        for c in &part.conditions {
            names.insert(match &c.target {
                Target::Pk(pk) => record(&c.keyspace, pk),
                Target::Unique { key, .. } => unique(&c.keyspace, key),
            });
        }
        for op in &part.ops {
            names.insert(record(op.keyspace(), pk(op)));
            let keys = keys(op).iter().filter(|k| k.index == "u");
            names.extend(keys.map(|k| unique(op.keyspace(), &k.key)));
        }
        names
    }

    fn found(&self, place: Place, names: &Names) -> Names {
        let ever = names.iter().flat_map(|n| {
            self.holders
                .get(n)
                .into_iter()
                .flatten()
                .map(move |r| (n, r))
        });
        let found = ever.filter(|(n, r)| self.holds(place, r, n));
        found.map(|(_, r)| r.clone()).collect()
    }

    fn run(&mut self, all: &[Job]) -> Vec<Option<Ran>> {
        let mut last = BTreeMap::new();
        let ran = all.iter().map(|j| {
            for k in &*j.keys {
                let before = last.insert(*k, j.place);
                assert!(before.is_none_or(|p| p <= j.place), "out of order");
            }
            let ran = self.check(j.place, &j.part);
            match j.todo {
                Todo::Try => {}
                Todo::Run(_) if ran.is_err() => {}
                Todo::Run(_) | Todo::Do => self.apply(j.place, &j.part),
            }
            (!matches!(j.todo, Todo::Do)).then_some(ran)
        });
        ran.collect()
    }
}

impl History {
    fn check(&self, place: Place, part: &Txn) -> Ran {
        match run(&mut self.before(place).clone(), place, part) {
            TxnOutcome::Committed(o) => Ok(o),
            TxnOutcome::Aborted(f) => Err(f),
        }
    }

    fn apply(&mut self, place: Place, part: &Txn) {
        let mut m = self.before(place).clone();
        let TxnOutcome::Committed(outcomes) = run(&mut m, place, part) else {
            panic!("applied, but does not work out at {place:?}");
        };
        for op in &part.ops {
            for k in keys(op).iter().filter(|k| k.index == "u") {
                let held = self.holders.entry(unique(op.keyspace(), &k.key));
                held.or_default().insert(record(op.keyspace(), pk(op)));
            }
        }
        // Whatever ran before with a later place must come out the same.
        for (p, (txn, outcomes, after)) in self
            .done
            .range_mut((Bound::Excluded(place), Bound::Unbounded))
        {
            let again = run(&mut m, *p, txn);
            assert_eq!(again, TxnOutcome::Committed(outcomes.clone()), "at {p:?}");
            *after = m.clone();
        }
        let mut m = self.before(place).clone();
        run(&mut m, place, part);
        let twice = self.done.insert(place, (part.clone(), outcomes, m));
        assert!(twice.is_none(), "applied twice at {place:?}");
    }
}

struct Replica {
    group: Group<History>,
    /// How much of the log it has taken in.
    fed: usize,
    /// What it starts from after a crash.
    saved: (usize, Queue<History>),
}

struct Deposed {
    until: u64,
    replica: usize,
    /// How much of the log it had taken in.
    fed: usize,
    group: Group<History>,
}

struct Log {
    entries: Vec<Entry>,
    replicas: Vec<Replica>,
    leader: usize,
    /// Entries of the leader that are not committed yet.
    flight: VecDeque<Vec<Entry>>,
    epoch: u64,
    /// Leaders that do not know yet that they are not.
    deposed: Vec<Deposed>,
    /// How far each replica's clock is ahead.
    skew: Vec<u64>,
}

struct Tx {
    parts: BTreeMap<u32, Arc<Body>>,
    started: u64,
    answers: BTreeMap<u32, Answer>,
    /// What the client knows, and since when.
    known: Option<(bool, u64)>,
}

struct Read {
    ts: u64,
    group: u32,
    name: Name,
    started: u64,
    epoch: u64,
    /// It may get an earlier timestamp yet.
    movable: bool,
}

enum Event {
    Start,
    Send(u32, Message),
    Client(Message),
    Commit(u32, u64),
    Tick(u32),
    Reads(Vec<Read>),
}

#[derive(Default, Debug)]
struct Stats {
    happened: usize,
    refused_by_conditions: usize,
    did_not_happen: usize,
    crashes: usize,
    reads: usize,
    snapshots: usize,
    restored: usize,
    overloaded: usize,
    /// Reads that did not go through a group.
    aside: usize,
    aside_by_key: usize,
    /// Reads that got an earlier timestamp, those of them that had no need to
    /// wait then, and those that waited on.
    earlier: usize,
    at_once: usize,
    waited: usize,
    two_places: usize,
    returned: usize,
    unanswered: usize,
    never_logged: usize,
    lost: usize,
}

impl Stats {
    fn add(&mut self, o: &Stats) {
        self.happened += o.happened;
        self.refused_by_conditions += o.refused_by_conditions;
        self.did_not_happen += o.did_not_happen;
        self.crashes += o.crashes;
        self.reads += o.reads;
        self.snapshots += o.snapshots;
        self.restored += o.restored;
        self.overloaded += o.overloaded;
        self.aside += o.aside;
        self.aside_by_key += o.aside_by_key;
        self.earlier += o.earlier;
        self.at_once += o.at_once;
        self.waited += o.waited;
        self.two_places += o.two_places;
        self.returned += o.returned;
        self.unanswered += o.unanswered;
        self.never_logged += o.never_logged;
        self.lost += o.lost;
    }
}

struct Sim {
    rng: SimRng,
    /// A leader crashes at one in so many ticks.
    crash_every: u64,
    /// A commit takes up to so long.
    commit_ms: u64,
    now: u64,
    events: BTreeMap<(u64, u64), Event>,
    count: u64,
    logs: Vec<Log>,
    limits: Limits,
    txns: BTreeMap<Id, Tx>,
    waiting_reads: Vec<Read>,
    /// Finished reads, and what they saw.
    reads: Vec<(Read, Option<Record>)>,
    /// What a replica called final, by group and timestamp.
    snapshots: Vec<(u32, u64, Vec<Record>)>,
    /// When somebody saw a group's state, all of it or a record's, as of which
    /// timestamp.
    seen: Vec<(u64, u32, Option<Name>, u64)>,
    stats: Stats,
}

impl Sim {
    fn new(seed: u64) -> Sim {
        let mut rng = SimRng::new(seed);
        // In half the runs clocks are further off than most waits are long.
        let skew = if rng.chance(1, 2) { 20 } else { 180 };
        let limits = Limits {
            waiting: if rng.chance(1, 4) { 5 } else { 100 },
            early: if rng.chance(1, 4) { 2 } else { 100 },
            remembered: 200,
            batch: if rng.chance(1, 4) { 2 } else { 100 },
            kept: 0,
            unstored: 2048,
            ask_ms: 20,
            refuse_ms: 80,
            close_ms: 20,
            reserve_ms: 40,
            remember_ms: if rng.chance(1, 2) { 250 } else { 500 },
        };
        let logs = (0..GROUPS).map(|g| {
            let queue = Queue::new(g, History::new(g));
            let replicas = (0..REPLICAS).map(|_| Replica {
                group: Group::new(queue.clone(), limits),
                fed: 0,
                saved: (0, queue.clone()),
            });
            let mut replicas: Vec<Replica> = replicas.collect();
            replicas[0].group.lead();
            Log {
                entries: Vec::new(),
                replicas,
                leader: 0,
                flight: VecDeque::new(),
                epoch: 0,
                deposed: Vec::new(),
                skew: (0..REPLICAS).map(|_| rng.range(0, skew)).collect(),
            }
        });
        let logs = logs.collect();
        Sim {
            // Sometimes longer than time is reserved ahead.
            commit_ms: if rng.chance(1, 6) { 90 } else { 10 },
            crash_every: if rng.chance(1, 2) { 60 } else { 400 },
            rng,
            now: 1,
            events: BTreeMap::new(),
            count: 0,
            logs,
            limits,
            txns: BTreeMap::new(),
            waiting_reads: Vec::new(),
            reads: Vec::new(),
            snapshots: Vec::new(),
            seen: Vec::new(),
            stats: Stats::default(),
        }
    }

    fn calm(&self) -> bool {
        self.now >= CALM_MS
    }

    fn after(&mut self, ms: u64, e: Event) {
        self.count += 1;
        self.events.insert((self.now + ms, self.count), e);
    }

    /// Send over a network that loses, repeats and delays.
    fn send(&mut self, to: To, m: Message) {
        if !self.calm() && self.rng.chance(1, 20) {
            return;
        }
        let event = |m| match to {
            To::Group(g) => Event::Send(g, m),
            To::Client => Event::Client(m),
        };
        if !self.calm() && self.rng.chance(1, 20) {
            let late = if self.rng.chance(1, 4) { 700 } else { 90 };
            let ms = self.rng.range(1, late);
            self.after(ms, event(m.clone()));
        }
        let ms = self.rng.range(1, 9);
        self.after(ms, event(m));
    }

    fn clock(&self, g: u32) -> u64 {
        let log = &self.logs[g as usize];
        self.now + log.skew[log.leader]
    }

    /// Send and log what group `g`'s leaders have to.
    fn collect(&mut self, g: u32) {
        let log = &mut self.logs[g as usize];
        let mut messages = Vec::new();
        for d in &mut log.deposed {
            messages.extend(d.group.take_messages());
            d.group.take_entries();
        }
        for (i, r) in log.replicas.iter_mut().enumerate() {
            messages.extend(r.group.take_messages());
            let entries = r.group.take_entries();
            if !entries.is_empty() {
                assert_eq!(i, log.leader, "only the leader logs");
                log.flight.push_back(entries);
                let (ms, epoch) = (self.rng.range(3, self.commit_ms), log.epoch);
                self.count += 1;
                self.events
                    .insert((self.now + ms, self.count), Event::Commit(g, epoch));
            }
        }
        for (to, m) in messages {
            self.send(to, m);
        }
    }

    /// Give replica `i` of group `g` the log up to `upto`.
    fn feed(&mut self, g: u32, i: usize, upto: usize) {
        let now = self.clock(g);
        let log = &mut self.logs[g as usize];
        let r = &mut log.replicas[i];
        while r.fed < upto {
            let n = (upto - r.fed).min(self.rng.range(1, 6) as usize);
            r.group.committed(now, &log.entries[r.fed..r.fed + n]);
            r.fed += n;
        }
    }

    fn crash(&mut self, g: u32) {
        self.stats.crashes += 1;
        let log = &mut self.logs[g as usize];
        // Some of what it proposed is committed all the same.
        let kept = self.rng.below(log.flight.len() + 1);
        log.entries.extend(log.flight.drain(..kept).flatten());
        log.flight.clear();
        log.epoch += 1;
        let old = log.leader;
        let (fed, queue) = log.replicas[old].saved.clone();
        let again = Replica {
            group: Group::new(queue.clone(), self.limits),
            fed,
            saved: (fed, queue),
        };
        let was = std::mem::replace(&mut log.replicas[old], again);
        if self.rng.chance(1, 2) {
            log.deposed.push(Deposed {
                until: self.now + self.rng.range(5, 300),
                replica: old,
                fed: was.fed,
                group: was.group,
            });
        }
        log.leader = self.rng.below(REPLICAS);
        let (leader, end) = (log.leader, log.entries.len());
        self.feed(g, leader, end);
        self.logs[g as usize].replicas[leader].group.lead();
        self.collect(g);
    }

    fn start(&mut self) {
        if self.rng.chance(1, 4) {
            return self.start_read();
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
        let skew = self.rng.range(0, 30);
        let id = Id {
            birth: hlc::from_millis(self.now + skew),
            nonce: self.rng.next_u64(),
        };
        let parts: BTreeMap<u32, Arc<Body>> = groups
            .iter()
            .map(|g| (*g, Arc::new(part(&mut self.rng, *g).into())))
            .collect();
        let groups: Vec<u32> = groups.into_iter().collect();
        for (g, part) in &parts {
            let m = Message::Part {
                id,
                groups: groups.clone(),
                part: part.clone(),
                origin: None,
            };
            if groups.len() == 1 {
                // Over one connection and never again, as a refusal for
                // too much work is not logged.
                let ms = self.rng.range(1, 9);
                self.after(ms, Event::Send(*g, m));
                continue;
            }
            self.send(To::Group(*g), m.clone());
            // The coordinator tries again, whatever happened.
            if self.rng.chance(1, 2) {
                let ms = self.rng.range(5, 100);
                self.after(ms, Event::Send(*g, m));
            }
        }
        let tx = Tx {
            parts,
            started: self.now,
            answers: BTreeMap::new(),
            known: None,
        };
        self.txns.insert(id, tx);
    }

    /// A strong read of a record or a unique key, of one group or of two at
    /// one timestamp.
    fn start_read(&mut self) {
        self.read_aside();
        let mut groups: Vec<u32> = (0..GROUPS).collect();
        groups.remove(self.rng.below(groups.len()));
        groups.truncate(self.rng.range(1, 3) as usize);
        let mut ts = 0;
        for &g in &groups {
            let now = self.clock(g);
            let log = &mut self.logs[g as usize];
            let l = &mut log.replicas[log.leader].group;
            ts = ts.max(l.read_at(now, None).unwrap());
        }
        let movable = groups.len() == 1;
        let reads = groups.into_iter().map(|group| {
            let key = tuple![self.rng.range(0, 3)];
            let name = if self.rng.chance(1, 2) {
                record(&keyspace(group), &key)
            } else {
                unique(&keyspace(group), &key)
            };
            Read {
                ts,
                group,
                name,
                started: self.now,
                epoch: self.logs[group as usize].epoch,
                movable,
            }
        });
        let reads = reads.collect();
        let ms = self.rng.range(1, 9);
        self.after(ms, Event::Reads(reads));
    }

    /// A strong read that does not go through its group, if it can: of a record,
    /// also by its unique key.
    fn read_aside(&mut self) {
        let group = self.rng.range(0, GROUPS.into()) as u32;
        let key = tuple![self.rng.range(0, 3)];
        let by = self.rng.chance(1, 3);
        let name = if by { unique } else { record };
        let name = name(&keyspace(group), &key);
        let now = self.clock(group);
        let log = &self.logs[group as usize];
        let l = &log.replicas[log.leader].group;
        let names = Names::from([name.clone()]);
        let Some(ts) = l.reads().read_named(now, &names) else {
            return;
        };
        assert!(l.readable(ts, Some(&names)), "it overlooked a transaction");
        let r = Read {
            ts,
            group,
            name,
            started: self.now,
            epoch: log.epoch,
            movable: false,
        };
        let saw = see(&l.queue.state, &r);
        self.stats.aside += 1;
        self.stats.aside_by_key += usize::from(by);
        self.saw(r, saw);
    }

    fn saw(&mut self, r: Read, saw: Option<Record>) {
        self.seen
            .push((self.now, r.group, Some(r.name.clone()), r.ts));
        self.reads.push((r, saw));
    }

    fn try_reads(&mut self) {
        for mut r in std::mem::take(&mut self.waiting_reads) {
            let now = self.clock(r.group);
            let log = &self.logs[r.group as usize];
            if log.epoch != r.epoch {
                continue;
            }
            let l = &log.replicas[log.leader].group;
            let names = Names::from([r.name.clone()]);
            let mut done = l.readable(r.ts, Some(&names));
            if !done && std::mem::take(&mut r.movable) {
                let ts = l.earlier(now, r.ts, Some(&names));
                assert!(ts <= r.ts);
                self.stats.earlier += usize::from(ts < r.ts);
                r.ts = ts;
                done = l.readable(ts, Some(&names));
                self.stats.at_once += usize::from(done);
                self.stats.waited += usize::from(!done);
            }
            if !done {
                self.waiting_reads.push(r);
                continue;
            }
            let saw = see(&l.queue.state, &r);
            self.saw(r, saw);
        }
    }

    fn client(&mut self, m: Message) {
        let (id, from, answer) = match m {
            Message::Answer { id, from, answer } => (id, from, answer),
            Message::NotYet { id, .. } => {
                let tx = self.txns.get_mut(&id).unwrap();
                if tx.parts.len() == 1 {
                    // It was sent once, so nothing ever comes of it.
                    assert!(tx.answers.is_empty(), "{id:?} was logged, then lost");
                    tx.known.get_or_insert((false, self.now));
                }
                return;
            }
            Message::Overloaded { id } => {
                self.stats.overloaded += 1;
                let tx = self.txns.get_mut(&id).unwrap();
                // The reply may come twice, but never after another.
                assert!(tx.answers.is_empty(), "{id:?} was logged, then refused");
                tx.known.get_or_insert((false, self.now));
                return;
            }
            m => panic!("sent to a client: {m:?}"),
        };
        let tx = self.txns.get_mut(&id).unwrap();
        let yes = |a: &Answer| matches!(a, Answer::Yes { .. });
        if let Some(before) = tx.answers.insert(from, answer.clone()) {
            // Whoever leads the group says the same, unless another group's
            // answer has settled it.
            let settled = |a: &Answer| matches!(a, Answer::Never);
            assert!(
                before == answer || settled(&before) || settled(&answer),
                "{id:?} in group {from}: {before:?}, then {answer:?}"
            );
        }
        if let Some((happened, _)) = tx.known {
            assert!(!happened || yes(&answer), "{id:?} happened, then not");
            return;
        }
        let place = |a: &Answer| match a {
            Answer::Yes { place, .. } => Some(*place),
            _ => None,
        };
        let places: BTreeSet<Option<Place>> = tx.answers.values().map(place).collect();
        if places.contains(&None) || places.len() > 1 {
            tx.known = Some((false, self.now));
        } else if tx.answers.len() == tx.parts.len() {
            tx.known = Some((true, self.now));
        }
    }

    fn tick(&mut self, g: u32) {
        let now = self.clock(g);
        let log = &mut self.logs[g as usize];
        for mut d in std::mem::take(&mut log.deposed) {
            if d.until > self.now {
                d.group.tick(self.now + log.skew[d.replica]);
                log.deposed.push(d);
            } else if d.replica != log.leader {
                // It hears of its successor and follows, with what it knew.
                self.stats.returned += 1;
                d.group.follow();
                let r = &mut log.replicas[d.replica];
                (r.group, r.fed) = (d.group, d.fed);
            }
        }
        let leader = log.leader;
        log.replicas[leader].group.tick(now);
        self.collect(g);
        for i in 0..REPLICAS {
            let log = &self.logs[g as usize];
            let (fed, end) = (log.replicas[i].fed, log.entries.len());
            if i != leader && self.rng.chance(1, 3) {
                let upto = self.rng.range(fed as u64, end as u64 + 1) as usize;
                self.feed(g, i, upto);
            }
            let log = &mut self.logs[g as usize];
            if self.rng.chance(1, 30) {
                let r = &mut log.replicas[i];
                r.saved = (r.fed, r.group.queue.clone());
            }
            if self.rng.chance(1, 20) {
                let q = &log.replicas[i].group.queue;
                let ts = q.resolved();
                let seen = dump(&q.state.at(ts), g);
                self.snapshots.push((g, ts, seen));
                self.seen.push((self.now, g, None, ts));
            }
        }
        // A replica that fell behind gets another's snapshot.
        if self.rng.chance(1, 60) {
            let (from, to) = (self.rng.below(REPLICAS), self.rng.below(REPLICAS));
            let log = &mut self.logs[g as usize];
            let saved = log.replicas[from].saved.clone();
            if to != log.leader && log.replicas[to].fed < saved.0 {
                self.stats.restored += 1;
                log.replicas[to] = Replica {
                    group: Group::new(saved.1.clone(), self.limits),
                    fed: saved.0,
                    saved,
                };
            }
        }
        self.try_reads();
        if !self.calm() && self.rng.chance(1, self.crash_every) {
            self.crash(g);
        }
        let ms = self.rng.range(1, 4);
        self.after(ms, Event::Tick(g));
    }

    fn step(&mut self, e: Event) {
        match e {
            Event::Start => self.start(),
            Event::Client(m) => self.client(m),
            Event::Send(g, m) => {
                let mut now = self.clock(g);
                let log = &mut self.logs[g as usize];
                let to = if !log.deposed.is_empty() && self.rng.chance(1, 3) {
                    let i = self.rng.below(log.deposed.len());
                    now = self.now + log.skew[log.deposed[i].replica];
                    &mut log.deposed[i].group
                } else {
                    &mut log.replicas[log.leader].group
                };
                to.receive(now, m);
                self.collect(g);
            }
            Event::Commit(g, epoch) => {
                let log = &mut self.logs[g as usize];
                if log.epoch != epoch {
                    return;
                }
                let batch = log.flight.pop_front().unwrap();
                log.entries.extend(batch);
                let (leader, end) = (log.leader, log.entries.len());
                self.feed(g, leader, end);
                self.collect(g);
            }
            Event::Tick(g) => self.tick(g),
            Event::Reads(reads) => {
                for r in reads {
                    let now = self.clock(r.group);
                    let log = &mut self.logs[r.group as usize];
                    if log.epoch == r.epoch {
                        let l = &mut log.replicas[log.leader].group;
                        l.read_at(now, Some(r.ts));
                        self.waiting_reads.push(r);
                    }
                }
                self.try_reads();
            }
        }
    }

    fn run(mut self) -> Stats {
        for g in 0..GROUPS {
            self.after(0, Event::Tick(g));
        }
        for _ in 0..60 {
            let ms = self.rng.range(0, LOAD_MS);
            self.after(ms, Event::Start);
        }
        while let Some(((t, _), e)) = self.events.pop_first() {
            if t > END_MS {
                break;
            }
            self.now = t;
            self.step(e);
        }
        self.check();
        self.stats
    }

    fn check(&mut self) {
        for g in 0..GROUPS {
            for i in 0..REPLICAS {
                let end = self.logs[g as usize].entries.len();
                self.feed(g, i, end);
            }
            let log = &self.logs[g as usize];
            for r in &log.replicas {
                let (waiting, known) = r.group.queue.sizes();
                assert_eq!(waiting, 0, "group {g} is stuck");
                assert_eq!(known, 0, "group {g} forgets everything in the end");
            }
        }
        let history = |g: u32| &self.logs[g as usize].replicas[0].group.queue.state;
        for g in 0..GROUPS {
            let places = |h: &History| h.done.keys().copied().collect::<Vec<_>>();
            for r in &self.logs[g as usize].replicas {
                let h = &r.group.queue.state;
                assert_eq!(
                    places(h),
                    places(history(g)),
                    "replicas of group {g} differ"
                );
                let end = hlc::from_millis(END_MS);
                assert_eq!(dump(&h.at(end), g), dump(&history(g).at(end), g));
            }
        }
        // The first of a part and a refusal in each log counts.
        let mut logged: BTreeMap<Id, BTreeMap<u32, Option<Place>>> = BTreeMap::new();
        for (g, log) in (0..).zip(&self.logs) {
            for e in &log.entries {
                let (id, place) = match e {
                    Entry::Part { id, place, .. } => (id, Some(*place)),
                    Entry::Refused(id) => (id, None),
                    _ => continue,
                };
                let of = logged.entry(*id).or_default();
                of.entry(g).or_insert(place);
            }
        }
        // Everything one after another, in the order of places.
        let mut order: Vec<(Place, Id)> = Vec::new();
        let mut happened: BTreeMap<Id, Place> = BTreeMap::new();
        for (id, tx) in &self.txns {
            let places = logged.get(id).cloned().unwrap_or_default();
            let all: BTreeSet<Option<Place>> = places.values().copied().collect();
            self.stats.two_places += usize::from(all.iter().flatten().count() > 1);
            let agreed = match all.first() {
                Some(Some(p)) if all.len() == 1 && places.len() == tx.parts.len() => Some(*p),
                _ => None,
            };
            for g in tx.parts.keys() {
                if let Some(Some(p)) = places.get(g)
                    && history(*g).done.contains_key(p)
                {
                    assert_eq!(agreed, Some(*p), "{id:?} happened in group {g} only");
                }
            }
            match agreed {
                Some(p) => order.push((p, *id)),
                None => self.stats.did_not_happen += 1,
            }
        }
        order.sort();
        let mut now: Vec<Model> = (0..GROUPS).map(|g| History::new(g).start).collect();
        for (p, id) in &order {
            let tx = &self.txns[id];
            let mut after = Vec::new();
            // It has one place, so every group says what became of its part,
            // also if another was the first to say no (R-TXN-8).
            assert!(
                !tx.answers.values().any(|a| *a == Answer::Never),
                "{id:?} was not told every reason"
            );
            for (g, part) in &tx.parts {
                let mut m = now[*g as usize].clone();
                match run(&mut m, *p, part) {
                    TxnOutcome::Committed(o) => after.push((*g, m, o)),
                    TxnOutcome::Aborted(f) => {
                        let told =
                            |a: &Answer| matches!(a, Answer::No { failed, .. } if *failed == f);
                        let a = tx.answers.get(g);
                        assert!(a.is_none_or(told), "{id:?} was told other reasons: {a:?}");
                    }
                }
            }
            let yes = after.len() == tx.parts.len();
            for g in tx.parts.keys() {
                let done = history(*g).done.contains_key(p);
                assert_eq!(done, yes, "{id:?} at {p:?} in group {g}");
            }
            if !yes {
                self.stats.refused_by_conditions += 1;
                continue;
            }
            self.stats.happened += 1;
            happened.insert(*id, *p);
            for (g, m, outcomes) in after {
                now[g as usize] = m;
                if let Some(Answer::Yes { outcomes: o, .. }) = tx.answers.get(&g) {
                    assert_eq!(*o, outcomes, "{id:?} was told other results");
                }
            }
        }
        self.check_clients(&happened);
        for (id, tx) in self.txns.iter().filter(|(_, tx)| tx.known.is_none()) {
            // One in a single group is lost with its leader. The others
            // are asked about until they are decided.
            if tx.parts.len() == 1 {
                self.stats.lost += 1;
            } else if logged.contains_key(id) {
                self.stats.unanswered += 1;
            } else {
                self.stats.never_logged += 1;
            }
        }
        for (g, ts, seen) in &self.snapshots {
            self.stats.snapshots += 1;
            let is = dump(&history(*g).at(*ts), *g);
            assert_eq!(*seen, is, "group {g} was not final at {ts}");
        }
        for (r, saw) in &self.reads {
            self.stats.reads += 1;
            let is = see(history(r.group), r);
            assert_eq!(*saw, is, "read at {} of {:?}", r.ts, r.name);
            // Not older than what anybody saw before it began.
            let same = |n: &Option<Name>| n.as_ref().is_none_or(|n| *n == r.name);
            let before = self
                .seen
                .iter()
                .filter(|(at, g, n, _)| *at < r.started && *g == r.group && same(n));
            if let Some(ts) = before.map(|(.., ts)| *ts).max().filter(|ts| *ts > r.ts) {
                let m = history(r.group).at(ts);
                assert_eq!(*saw, see_in(&m, r), "read at {}, behind {ts}", r.ts);
            }
        }
        assert!(self.waiting_reads.is_empty(), "a read waits for ever");
    }

    /// What clients were told is so, and whatever began after that comes
    /// after it.
    fn check_clients(&self, happened: &BTreeMap<Id, Place>) {
        for (id, tx) in &self.txns {
            let Some((yes, at)) = tx.known else { continue };
            assert_eq!(yes, happened.contains_key(id), "{id:?} was told {yes}");
            let Some(place) = happened.get(id) else {
                continue;
            };
            for (other, p) in happened {
                let o = &self.txns[other];
                let shares = o.parts.keys().any(|g| tx.parts.contains_key(g));
                assert!(
                    o.started <= at || !shares || p > place,
                    "{other:?} began after {id:?} was answered, but is before it"
                );
            }
            for (r, _) in &self.reads {
                assert!(
                    r.started <= at || !tx.parts.contains_key(&r.group) || r.ts >= place.ts,
                    "a read missed {id:?}"
                );
            }
        }
    }
}

/// What a read sees.
fn see(h: &History, r: &Read) -> Option<Record> {
    see_in(&h.at(r.ts), r)
}

fn see_in(m: &Model, r: &Read) -> Option<Record> {
    match &r.name.index {
        None => m.get(&r.name.keyspace, &r.name.key).unwrap(),
        Some(i) => m.get_by(&r.name.keyspace, i, &r.name.key).unwrap(),
    }
}

/// What the leader of a group that has been idle does at `now`, with the log
/// an instant away.
fn commit(g: &mut Group<History>, now: u64) -> Vec<Message> {
    loop {
        let entries = g.take_entries();
        if entries.is_empty() {
            return g.take_messages().into_iter().map(|(_, m)| m).collect();
        }
        g.committed(now, &entries);
    }
}

/// An idle group's clock stops where the log has reserved time. What lives for
/// a while must not begin there, or it is gone too early.
// spec: R-API-9
#[test]
fn a_record_lives_as_long_as_asked_in_an_idle_group() {
    let limits = Limits {
        close_ms: 1_000,
        ..Limits::default()
    };
    let part = |id, ttl_ms| Message::Part {
        id: Id {
            birth: hlc::from_millis(id),
            nonce: id,
        },
        groups: vec![0],
        part: Arc::new(
            Txn {
                conditions: Vec::new(),
                ops: vec![WriteOp::Put {
                    keyspace: keyspace(0),
                    pk: tuple![1u64],
                    value: vec![1],
                    keys: None,
                    cond: None,
                    ttl_ms,
                }],
            }
            .into(),
        ),
        origin: None,
    };
    let placed = |m: Vec<Message>| match &m[..] {
        [
            Message::Answer {
                answer: Answer::Yes { place, .. },
                ..
            },
        ] => hlc::millis(place.ts),
        m => panic!("{m:?}"),
    };
    let mut g = Group::new(Queue::new(0, History::new(0)), limits);
    g.lead();
    let mut now = 10_000;
    let mut idle = |g: &mut Group<History>| {
        // Up to just before it closes again.
        for _ in 0..29 {
            g.tick(now);
            assert!(commit(g, now).is_empty());
            now += 100;
        }
        now - 1
    };
    let now = idle(&mut g);
    // Nobody can tell when this was, so it does not wait for the log.
    g.receive(now, part(now, None));
    let at = placed(commit(&mut g, now));
    assert!(at < now, "{at}, at {now}: the group was not idle");
    let now = idle(&mut g);
    g.receive(now, part(now, Some(100)));
    // A read meanwhile does not go before it, to see what has expired by now.
    let ts = g.read_at(now, None).unwrap();
    assert!(hlc::millis(ts) >= now, "it reads at {ts}");
    let at = placed(commit(&mut g, now));
    assert!(at >= now, "{at}, at {now}");
    // Nor when the log takes longer than what it reserves lasts.
    let now = idle(&mut g);
    g.receive(now, part(now, Some(100)));
    let at = placed(commit(&mut g, now + 10 * Limits::default().reserve_ms));
    assert!(at >= now, "{at}, at {now}");
}

/// A strong read that comes while a write is on its way into the log reads as of just
/// before it, and waits for nothing. Not if a record has expired since the last
/// write: somebody may have seen that already.
// spec: R-TXN-7, R-API-9, R-CONS-2
#[test]
fn a_strong_read_does_not_wait_for_what_nobody_can_have_seen() {
    let mut g = Group::new(Queue::new(0, History::new(0)), Limits::default());
    g.lead();
    let now = 10_000;
    g.tick(now);
    commit(&mut g, now);
    let put = |g: &mut Group<History>, nonce| {
        let ops = vec![WriteOp::Put {
            keyspace: keyspace(0),
            pk: tuple![nonce],
            value: vec![1],
            keys: None,
            cond: None,
            ttl_ms: None,
        }];
        let birth = hlc::from_millis(now);
        let txn = Txn {
            conditions: Vec::new(),
            ops,
        };
        let part = Message::Part {
            id: Id { birth, nonce },
            groups: vec![0],
            part: Arc::new(txn.into()),
            origin: None,
        };
        g.receive(now, part);
    };
    put(&mut g, 1);
    commit(&mut g, now);
    put(&mut g, 2);
    let open = g.take_entries();
    assert!(!open.is_empty());

    let ts = g.read_at(now, None).unwrap();
    assert!(!g.readable(ts, None));
    let earlier = g.earlier(now, ts, None);
    assert!(earlier < ts && g.readable(earlier, None));
    let key = |n: u64| Names::from([record(&keyspace(0), &tuple![n])]);
    let one = g.earlier(now, ts, Some(&key(2)));
    assert!(one < ts && g.readable(one, Some(&key(2))));
    assert_eq!(
        g.earlier(now, ts, Some(&key(1))),
        ts,
        "nothing is open on it"
    );

    let clock = hlc::millis(ts);
    g.queue.state.expiry = clock;
    assert_eq!(g.earlier(now, ts, None), ts);
    g.queue.state.expiry = clock + 1;
    assert_eq!(g.earlier(now, ts, None), earlier);
    // A read may have been later than this node's clock is.
    g.read_at(now, Some(hlc::from_millis(clock + 2))).unwrap();
    assert_eq!(g.earlier(now, ts, None), ts);

    g.queue.state.expiry = u64::MAX;
    // Nor is it so far back that its history may soon be gone.
    let late = g.read_at(now + 60_000, None).unwrap();
    assert_eq!(g.earlier(now + 60_000, late, None), late);
    g.committed(now, &open);
    assert!(g.readable(ts, None));
}

/// Who sent a part that a leader has not logged when it hands over learns that
/// nothing came of it, however often this replica begins again before it says
/// so: it can send it again, instead of not knowing what came of it.
// spec: R-API-5, R-HA-4
#[test]
fn a_leader_that_hands_over_says_what_it_did_not_log() {
    let mut g = Group::new(Queue::new(0, History::new(0)), Limits::default());
    g.lead();
    g.tick(10_000);
    commit(&mut g, 10_000);
    let id = Id {
        birth: hlc::from_millis(10_000),
        nonce: 1,
    };
    // It waits for the time that the other group reserves.
    let part = Message::Part {
        id,
        groups: vec![0, 1],
        part: Arc::new(Txn::default().into()),
        origin: None,
    };
    g.receive(10_000, part);
    commit(&mut g, 10_000);
    assert!(g.hand_over().is_some());
    g.follow();
    g.lead();
    let said = g.take_messages();
    let not_yet = |m: &Message| matches!(m, Message::NotYet { id: i, from: 0 } if *i == id);
    assert!(said.iter().any(|(_, m)| not_yet(m)), "{said:?}");
}

// spec: R-TXN-1, R-VER-2
#[test]
fn transactions_run_in_one_order() {
    let mut stats = Stats::default();
    for seed in seeds(300) {
        let run = std::panic::catch_unwind(|| Sim::new(seed).run());
        match run {
            Ok(s) => stats.add(&s),
            Err(e) => {
                eprintln!("failed with ZETA_SEED={seed}");
                std::panic::resume_unwind(e);
            }
        }
    }
    println!("{stats:?}");
    // The runs met what they are for.
    if env("ZETA_SEED").is_none() {
        assert!(stats.happened > 1000 && stats.refused_by_conditions > 500);
        assert!(stats.crashes > 500 && stats.reads > 500 && stats.snapshots > 5000);
        assert!(
            stats.returned > 200
                && stats.unanswered < stats.happened / 5
                && stats.never_logged < stats.happened / 5
        );
        assert!(stats.aside > 500);
        assert!(stats.aside_by_key > 50);
        assert!(stats.earlier > 50 && stats.at_once > 50 && stats.waited > 20);
        assert!(stats.restored > 50 && stats.overloaded > 0 && stats.two_places > 0);
    }
}
