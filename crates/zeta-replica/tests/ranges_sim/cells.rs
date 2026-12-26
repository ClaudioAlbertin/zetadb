//! A load for checking the guarantee across ranges (R-CONS-1, R-VER-3):
//! clients read and write a few cells in every range, alone and in
//! cross-range transactions with conditions on what they saw, while others
//! read all cells of all ranges in one snapshot. Every value names the
//! access that wrote it, so that [`serialize::check`] can tell from what clients saw
//! whether one order explains it all, but for the anomaly of R-CONS-7.
//!
//! It runs only where a test asks for it, so that other seeds replay
//! unchanged.

use std::collections::{BTreeMap, BTreeSet};

use zeta_core::Moment;
use zeta_core::rng::SimRng;
use zeta_core::serialize::{self, Access, Key, RealTime};

use super::*;

/// Where the cells begin, in the ranges' account keyspaces, and how many
/// each range has.
const CELL_PK: u64 = 1 << 34;
const CELLS: u64 = 2;
const CLIENTS: usize = 6;
/// How long a client waits for a read or a write of one range.
const TIMEOUT_MS: u64 = 400;
/// Tokens of this load, apart from the other clients'.
const TOKENS: Token = 1 << 41;

pub fn cell_pks() -> impl Iterator<Item = Tuple> {
    (0..CELLS).map(|c| tuple![CELL_PK + c])
}

enum Doing {
    /// Read every cell of a range, since the given time; as of a moment if
    /// it met a lock.
    Read(Token, u32, u64, Option<Moment>),
    /// Do so again soon at this node, which it met a lock at.
    Again(u64, u32, u64, Moment),
    /// Write a cell: the access with this id.
    Write(Token, u64),
    /// Run a transaction: this one of `Sim::moves`, for this access.
    Txn(usize, u64),
}

#[derive(Default)]
struct CellClient {
    doing: Option<Doing>,
    /// When it gives up what it does, or starts on something else.
    at: u64,
    /// The version and writer it last saw of each cell.
    saw: BTreeMap<Key, (u64, u64)>,
}

pub struct Cells {
    rng: SimRng,
    clients: Vec<CellClient>,
    next_token: Token,
    /// What clients saw. Access `id` is at `id - 1`.
    history: Vec<Access>,
    /// The accesses known not to have happened.
    gone: BTreeSet<u64>,
    /// Transactions whose coordinator died, by their place in
    /// `Sim::moves`, and the ranges that are still to say how they ended.
    unsettled: BTreeMap<usize, BTreeSet<u32>>,
}

impl Cells {
    pub fn new(seed: u64) -> Cells {
        Cells {
            rng: SimRng::new(seed ^ 0x6365_6c6c),
            clients: (0..CLIENTS).map(|_| CellClient::default()).collect(),
            next_token: TOKENS,
            history: Vec::new(),
            gone: BTreeSet::new(),
            unsettled: BTreeMap::new(),
        }
    }

    /// Add an access, giving it its id.
    fn add(&mut self, a: Access) -> u64 {
        let id = self.history.len() as u64 + 1;
        self.history.push(Access { id, ..a });
        id
    }

    fn access(&mut self, id: u64) -> &mut Access {
        &mut self.history[id as usize - 1]
    }

    fn token(&mut self) -> Token {
        self.next_token += 1;
        self.next_token
    }

    /// Access `id` committed, its writes at these versions; its client
    /// remembers them.
    fn committed(&mut self, id: u64, now: u64, versions: &[u64], client: usize) {
        let a = self.access(id);
        a.ret = Some(now);
        assert_eq!(a.writes.len(), versions.len());
        for (w, v) in a.writes.iter_mut().zip(versions) {
            w.1 = Some(*v);
        }
        let wrote: Vec<Key> = a.writes.iter().map(|w| w.0).collect();
        for (key, v) in wrote.into_iter().zip(versions) {
            self.clients[client].saw.insert(key, (*v, id));
        }
    }

    fn idle(&mut self, client: usize, now: u64) {
        let pause = self.rng.range(1, 15);
        let c = &mut self.clients[client];
        c.doing = None;
        c.at = now + pause;
    }
}

fn put(key: Key, id: u64) -> WriteOp {
    WriteOp::Put {
        keyspace: acct_ks(key.0),
        pk: tuple![CELL_PK + key.1],
        value: id.to_be_bytes().to_vec(),
        keys: None,
        cond: None,
        ttl_ms: None,
    }
}

/// The version and the writer of a cell's record.
fn seen(r: &Record) -> (u64, u64) {
    let id = r.value[..].try_into().expect("a cell holds a writer's id");
    (r.version, u64::from_be_bytes(id))
}

fn version_of(o: &WriteOutcome) -> u64 {
    match o {
        WriteOutcome::Written { version } => *version,
        other => panic!("a put answered {other:?}"),
    }
}

impl Sim {
    /// Let the clients of cells go on, and read a snapshot now and then.
    pub fn cells_step(&mut self) {
        let Some(mut cells) = self.cells.take() else {
            return;
        };
        for c in 0..CLIENTS {
            let due = self.now >= cells.clients[c].at;
            match cells.clients[c].doing {
                Some(Doing::Again(..)) if due => self.cells_again(&mut cells, c),
                None if due && self.clients_on => self.cells_start(&mut cells, c),
                // No reply: a read is left out, a write has no return.
                Some(Doing::Read(..) | Doing::Write(..)) if due => cells.idle(c, self.now),
                // Its coordinator died, before it reported anything.
                Some(Doing::Txn(k, id)) if self.moves[k].attempt.is_none() => {
                    let a = cells.access(id);
                    let writes = a.writes.iter().map(|w| w.0.0);
                    let ranges = writes.chain(a.reads.iter().map(|r| r.0.0)).collect();
                    cells.unsettled.insert(k, ranges);
                    cells.idle(c, self.now);
                }
                _ => {}
            }
        }
        if self.clients_on && cells.rng.chance(1, 8) {
            self.cells_snapshot(&mut cells);
        }
        self.cells = Some(cells);
    }

    /// Client `c` reads again, as the server does for it once it hears that
    /// the lock is gone (R-TXN-6).
    fn cells_again(&mut self, cells: &mut Cells, c: usize) {
        let Some(Doing::Again(node, range, call, m)) = cells.clients[c].doing.take() else {
            unreachable!("only for a client that waits");
        };
        let store = self.nodes[node as usize - 1].store.as_mut();
        let x = store.and_then(|s| s.replica_mut(range));
        let Some(mut x) = x.filter(|x| x.is_leader()) else {
            cells.idle(c, self.now);
            return;
        };
        let t = cells.token();
        cells.clients[c].at = self.now + TIMEOUT_MS;
        cells.clients[c].doing = Some(Doing::Read(t, range, call, Some(m)));
        x.read(t);
    }

    fn cells_start(&mut self, cells: &mut Cells, c: usize) {
        let (now, rng) = (self.now, &mut cells.rng);
        let range = RANGES[rng.below(RANGES.len())];
        let what = rng.below(8);
        if what >= 6 {
            self.cells_txn(cells, c);
            return;
        }
        // Any node that thinks it leads the range: an old leader must not
        // answer with what it no longer knows (R-HA-2).
        let leaders: Vec<u64> = (1..=self.count())
            .filter(|id| {
                let store = self.nodes[*id as usize - 1].store.as_ref();
                let x = store.and_then(|s| s.replica(range));
                x.is_some_and(|x| x.is_leader())
            })
            .collect();
        if leaders.is_empty() {
            return;
        }
        let node = leaders[rng.below(leaders.len())];
        let key = (range, rng.below(CELLS as usize) as u64);
        let t = cells.token();
        cells.clients[c].at = now + TIMEOUT_MS;
        let store = self.nodes[node as usize - 1].store.as_mut().unwrap();
        let mut x = store.replica_mut(range).unwrap();
        if what < 3 {
            cells.clients[c].doing = Some(Doing::Read(t, range, now, None));
            x.read(t);
        } else {
            let id = cells.add(Access {
                call: now,
                writes: vec![(key, None)],
                ..Access::default()
            });
            cells.clients[c].doing = Some(Doing::Write(t, id));
            let op = BatchOp::Write(put(key, id));
            x.propose(Proposal::Write(vec![(t, Prepared::new(op, None))]));
        }
    }

    /// A transaction over two or three ranges: in each it writes a cell,
    /// has a condition on one its client saw, or both.
    fn cells_txn(&mut self, cells: &mut Cells, c: usize) {
        let now = self.now;
        let rng = &mut cells.rng;
        let node = rng.range(1, self.count() + 1);
        if self.nodes[node as usize - 1].store.is_none() {
            return;
        }
        let mut ranges = RANGES.to_vec();
        ranges.swap(0, rng.below(RANGES.len()));
        if rng.chance(2, 3) {
            ranges.swap_remove(1 + rng.below(2));
        }
        let (mut reads, mut writes) = (Vec::new(), Vec::new());
        for &r in &ranges {
            let key = (r, rng.below(CELLS as usize) as u64);
            let saw = cells.clients[c].saw.get(&key).filter(|_| rng.chance(1, 3));
            if let Some(&saw) = saw {
                reads.push((key, Some(saw)));
            }
            if saw.is_none() || rng.chance(1, 2) {
                writes.push((key, None));
            }
        }
        let conditions = reads.iter().map(|&(key, saw)| TxnCondition {
            keyspace: acct_ks(key.0),
            target: Target::Pk(tuple![CELL_PK + key.1]),
            cond: Condition::VersionIs(saw.expect("read above").0),
        });
        let conditions = conditions.collect();
        let id = cells.add(Access {
            call: now,
            reads,
            writes: writes.clone(),
            ..Access::default()
        });
        let k = self.moves.len();
        let mut ops: Vec<WriteOp> = writes.iter().map(|w| put(w.0, id)).collect();
        // Its record, as a transfer's: last, so that the outcomes of the
        // cells come first.
        ops.push(WriteOp::Put {
            keyspace: acct_ks(ranges[0]),
            pk: tuple![LOG_PK + k as u64],
            value: Vec::new(),
            keys: None,
            cond: None,
            ttl_ms: None,
        });
        // It moves nothing.
        let moves = vec![(ranges[0], 0, 0)];
        self.begin(node, moves, &Txn { conditions, ops }, Some((c, id)));
        cells.clients[c].doing = Some(Doing::Txn(k, id));
        self.stat("cell transactions");
    }

    /// The coordinator of client `c`'s transaction reported its outcome.
    pub fn cells_decided(&mut self, c: usize, reply: &Result<TxnOutcome, Error>) {
        let cells = self.cells.as_mut().unwrap();
        let Some(Doing::Txn(_, id)) = cells.clients[c].doing else {
            panic!("a client waits for its transaction");
        };
        if let Ok(TxnOutcome::Committed(outcomes)) = reply {
            let n = cells.access(id).writes.len();
            let versions: Vec<u64> = outcomes[..n].iter().map(version_of).collect();
            cells.committed(id, self.now, &versions, c);
            self.stat("cell transactions committed");
        } else {
            cells.gone.insert(id);
        }
        let (now, cells) = (self.now, self.cells.as_mut().unwrap());
        cells.idle(c, now);
    }

    /// Whether token `t` was a client of cells' write, now answered.
    pub fn cells_wrote(&mut self, t: Token, res: &Result<Reply, Error>) -> bool {
        let now = self.now;
        let Some(cells) = self.cells.as_mut().filter(|_| t >= TOKENS) else {
            return false;
        };
        let waits = |c: &CellClient| match c.doing {
            Some(Doing::Write(w, id)) if w == t => Some(id),
            _ => None,
        };
        let mut waiting = cells.clients.iter().enumerate();
        let Some((c, id)) = waiting.find_map(|(i, c)| Some((i, waits(c)?))) else {
            return true; // it gave up
        };
        match res {
            Ok(Reply::Write(o)) => cells.committed(id, now, &[version_of(o)], c),
            Ok(other) => panic!("a write answered {other:?}"),
            // Refused outright.
            Err(Error::NotLeader { .. }) => {
                cells.gone.insert(id);
            }
            // It met a lock and did nothing.
            Err(Error::Locked(l)) => {
                let range = cells.access(id).writes[0].0.0;
                let holder = (l.holder.anchor, l.holder.id);
                cells.gone.insert(id);
                cells.idle(c, now);
                self.waited(holder, range);
                return true;
            }
            Err(_) => {}
        }
        cells.idle(c, now);
        true
    }

    /// Whether token `t` was a client of cells' read; if so, node `node`
    /// serves it now.
    pub fn cells_read(&mut self, node: u64, t: Token, res: &Result<(), Error>) -> bool {
        let now = self.now;
        let Some(cells) = self.cells.as_mut().filter(|_| t >= TOKENS) else {
            return false;
        };
        let waits = |c: &CellClient| match &c.doing {
            Some(Doing::Read(w, range, call, began)) if *w == t => {
                Some((*range, *call, began.clone()))
            }
            _ => None,
        };
        let mut waiting = cells.clients.iter().enumerate();
        let found = waiting.find_map(|(i, c)| Some((i, waits(c)?)));
        let Some((c, (range, call, began))) = found else {
            return true; // it gave up
        };
        cells.idle(c, now);
        if res.is_err() {
            return true;
        }
        let x = self.nodes[node as usize - 1].store.as_ref().unwrap();
        let db = x.replica(range).unwrap().db().clone();
        let pks: Vec<Tuple> = cell_pks().collect();
        let ks = acct_ks(range);
        let records = match &began {
            None => db.get_many_ts(&ks, &pks, usize::MAX).map(|r| r.0),
            Some(m) => db
                .since(m)
                .and_then(|at| at.get_many(&ks, &pks, usize::MAX)),
        };
        let waited = began.is_some();
        let records = match records {
            Ok(records) => records,
            Err(Error::Locked(l)) => {
                let m = began.unwrap_or_else(|| db.moment().unwrap());
                cells.clients[c].doing = Some(Doing::Again(node, range, call, m));
                self.waited((l.holder.anchor, l.holder.id), range);
                return true;
            }
            Err(e) => panic!("seed {}: cells of range {range}: {e}", self.seed),
        };
        // Only a read as of a moment ignores locks.
        let latest = || db.get_many_ts(&ks, &pks, usize::MAX);
        let ignored = waited && matches!(latest(), Err(Error::Locked(_)));
        let reads = (0..).zip(&records);
        let reads: Vec<_> = reads
            .map(|(i, r)| ((range, i), r.as_ref().map(seen)))
            .collect();
        for &(key, saw) in &reads {
            if let Some(saw) = saw {
                cells.clients[c].saw.insert(key, saw);
            }
        }
        cells.add(Access {
            call,
            ret: Some(now),
            reads,
            ..Access::default()
        });
        if waited {
            self.stat("cell reads that waited");
        }
        if ignored {
            self.stat("cell reads that ignored a lock");
        }
        true
    }

    /// Read every cell of every range as of one timestamp, each range from
    /// a replica picked at random (R-CONS-4).
    fn cells_snapshot(&mut self, cells: &mut Cells) {
        let mut from = Vec::new();
        for r in RANGES {
            let node = cells.rng.below(self.nodes.len());
            let store = self.nodes[node].store.as_ref();
            let Some(x) = store.and_then(|s| s.replica(r)) else {
                return;
            };
            let Ok(resolved) = x.db().resolved_ts() else {
                return;
            };
            from.push((r, x.db().clone(), resolved));
        }
        let ts = from.iter().map(|f| f.2).min().unwrap();
        let back = zeta_core::hlc::from_millis(cells.rng.range(0, 300));
        let ts = ts.saturating_sub(back);
        let mut reads = Vec::new();
        for (r, db, _) in from {
            let at = match db.at(ts) {
                Ok(at) => at,
                // Too old, or a replica that holds nothing yet.
                Err(Error::SnapshotExpired | Error::NotResolved { .. }) => return,
                Err(e) => panic!("seed {}: range {r} at {ts}: {e}", self.seed),
            };
            for (c, pk) in (0..).zip(cell_pks()) {
                match at.get(&acct_ks(r), &pk) {
                    Ok(record) => reads.push(((r, c), record.as_ref().map(seen))),
                    Err(Error::KeyspaceNotFound(_)) => return,
                    Err(e) => panic!("seed {}: range {r} at {ts}: {e}", self.seed),
                }
            }
        }
        cells.add(Access {
            call: self.now,
            ret: Some(self.now),
            reads,
            snapshot: true,
            ..Access::default()
        });
        self.stat("cell snapshots");
    }

    /// A range says how a transaction ended whose coordinator died.
    pub fn cells_settled(&mut self, k: usize, range: u32, res: Result<CrossOutcome, Error>) {
        let Ok(CrossOutcome::Decided {
            committed,
            outcomes,
            ..
        }) = res
        else {
            self.cells_ask(k, range, 20);
            return;
        };
        let (_, access) = self.moves[k].cells.expect("a transaction on cells");
        let cells = self.cells.as_mut().unwrap();
        if committed {
            let a = cells.access(access);
            let writes = a.writes.iter_mut().filter(|w| w.0.0 == range);
            for (w, o) in writes.zip(&outcomes) {
                w.1 = Some(version_of(o));
            }
        } else {
            cells.gone.insert(access);
        }
        let of = cells.unsettled.get_mut(&k);
        let of = of.expect("each of its ranges is asked once");
        of.remove(&range);
        if of.is_empty() {
            cells.unsettled.remove(&k);
        }
    }

    fn cells_ask(&mut self, k: usize, range: u32, delay: u64) {
        let (id, at) = (self.moves[k].id, self.now);
        let op = CrossOp::Recover { id, at };
        self.queue(StepFor::Settle(k), (range, op), delay);
    }

    /// Once no lock is held: learn how the transactions ended whose
    /// coordinators died, as their clients would by trying again, read
    /// every cell once more, and check the whole history.
    pub fn cells_check(&mut self, ctx: &str) {
        let Some(cells) = &self.cells else { return };
        let asks: Vec<(usize, u32)> = cells
            .unsettled
            .iter()
            .flat_map(|(k, of)| of.iter().map(|r| (*k, *r)))
            .collect();
        for (k, range) in asks {
            self.cells_ask(k, range, 0);
        }
        let start = self.now;
        while !self.cells.as_ref().unwrap().unsettled.is_empty() {
            self.step();
            assert!(
                self.now < start + 10_000,
                "{ctx}: transactions never settle"
            );
        }
        for r in RANGES {
            let leader = self.leader(r).expect("a settled range has a leader");
            let x = self.store(leader).unwrap().replica(r).unwrap();
            let db = x.db().clone();
            drop(x);
            let read = |pk| db.get(&acct_ks(r), &pk).unwrap();
            let records: Vec<_> = cell_pks().map(read).collect();
            let reads = (0..).zip(&records);
            let reads = reads.map(|(c, rec)| ((r, c), rec.as_ref().map(seen)));
            let last = Access {
                call: self.now,
                ret: Some(self.now),
                reads: reads.collect(),
                ..Access::default()
            };
            self.cells.as_mut().unwrap().add(last);
        }
        let cells = self.cells.take().unwrap();
        let mut history = cells.history;
        history.retain(|a| !cells.gone.contains(&a.id));
        if let Err(v) = serialize::check(&history, RealTime::WithinRanges) {
            let named: BTreeSet<u64> = match &v {
                serialize::Violation::Cycle(c) => c.iter().map(|(id, _)| *id).collect(),
                _ => BTreeSet::new(),
            };
            let named = history.iter().filter(|a| named.contains(&a.id));
            let named: Vec<String> = named.map(|a| format!("{a:?}")).collect();
            let named = named.join("\n");
            panic!("{ctx}: no order explains what clients saw: {v:?}\n{named}");
        }
        *self.stats.entry("cell accesses checked").or_default() += history.len() as u64;
        // Runs in which strict serializability would not have held.
        let anomaly = serialize::check(&history, RealTime::Everywhere).is_err();
        *self.stats.entry("runs with the anomaly").or_default() += u64::from(anomaly);
    }
}
