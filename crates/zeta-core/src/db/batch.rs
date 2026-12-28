//! Run what an ordered group ([`super::order`]) has ready, in one go: whole
//! transactions of its own, and its parts of others. Those with a record in
//! common run one after another, the rest on several cores, and all are
//! written in one commit.

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::feed::{MarkerSizes, count_markers, store_markers};
use crate::hlc;
use crate::layout;
use crate::lsm::{Lane, Lsm, WriteView, Writes};
use crate::map::Map;
use crate::record::StoredRecord;
use crate::session::slot;
use crate::types::{Origin, Target, Txn, TxnOutcome, WriteOp};
use crate::workers::{Workers, each};

use super::Db;
use super::expiry::expired;
use super::ops::{Counters, delete_record, encode_key, txn_in};
use super::order::remember_in;

/// The most that what a core tries would write and is kept until it is decided
/// may take. Whatever is beyond that is worked out again.
const MAX_TRIED_BYTES: usize = 4 << 20;

/// A transaction to run as of `ts`, which no other has.
pub struct Job {
    pub ts: u64,
    pub txn: Arc<dyn AsRef<Txn> + Send + Sync>,
    /// Two that must run in this order have one of these in common.
    pub keys: Arc<[u64]>,
    /// Whoever sends it saw that nobody holds the unique keys it names just
    /// before `ts`, and none of the jobs before it here is about them.
    pub unheld: bool,
    pub todo: Todo,
}

pub enum Todo {
    /// Decide it, do it if it works out, and keep the reply for the client
    /// session it was sent in.
    Run(Option<Keep>),
    /// Only say what it would do.
    Try,
    /// Do it. It worked out when tried, and whatever ran since changed none of
    /// what it depends on. What it came to need not be there any more.
    Do(Option<Tried>),
}

/// A reply to keep.
#[derive(Clone, Copy)]
pub struct Keep {
    pub origin: Origin,
    /// Whether that of no later request is in its place, which is looked up
    /// otherwise.
    pub newest: bool,
}

impl From<Origin> for Keep {
    fn from(origin: Origin) -> Keep {
        Keep {
            origin,
            newest: false,
        }
    }
}

/// What came of a [`Job`].
pub enum Did {
    Ran(TxnOutcome),
    /// Also what it would write, if it works out and that is not too much.
    Tried(TxnOutcome, Option<Tried>),
    Done,
}

/// What a transaction that works out would write.
pub struct Tried {
    ts: u64,
    writes: Writes,
    /// When the first of its records expires, `u64::MAX` if none does.
    next_expiry_ms: u64,
}

impl Tried {
    /// About how much memory it takes.
    pub fn bytes(&self) -> usize {
        self.writes.bytes()
    }
}

/// What came of the jobs that one core ran.
struct Ran {
    lane: Lane,
    did: Vec<(usize, Did)>,
    next_expiry_ms: u64,
    expired: u64,
    markers: MarkerSizes,
}

/// What the cores share.
struct Batch {
    jobs: Vec<Job>,
    store: Arc<Lsm>,
    cat: Arc<Catalog>,
    /// The commit timestamp.
    settled: u64,
    n: Counters,
}

impl Db {
    /// Do these, all above the commit timestamp. Those that have a key in
    /// common are in the order in which they must run; the others may have come
    /// in any. Nobody may read at their timestamps until this returns. Reads at
    /// times before them go on, and see a record that expired by then all there
    /// or gone.
    pub fn run_batch(&self, mut jobs: Vec<Job>) -> Result<Vec<Did>> {
        let mut g = self.lock_writer();
        let settled = g.commit_ts;
        for j in &mut jobs {
            assert!(j.ts > settled, "nothing changes in the settled past");
            if let Todo::Run(keep) = &mut j.todo {
                // A session that is not known has no replies.
                keep.take_if(|k| !g.knows(&k.origin));
            }
        }
        self.store.make_room()?;
        let lanes = lanes(&jobs, self.store.workers());
        let count = jobs.len();
        let batch = Arc::new(Batch {
            jobs,
            store: self.store.clone(),
            cat: self.catalog(),
            settled,
            n: g.counters(),
        });
        let run = lanes.into_iter().map(|lane| {
            let batch = batch.clone();
            move || batch.run(&lane)
        });
        let ran = each(self.store.workers(), run.collect());
        let mut did: Vec<Option<Did>> = Vec::new();
        did.resize_with(count, || None);
        let mut written = Vec::with_capacity(ran.len());
        let (mut next, mut expired) = (g.next_expiry_ms, 0);
        let mut markers = MarkerSizes::new();
        for r in ran {
            let r = r?;
            for (i, d) in r.did {
                did[i] = Some(d);
            }
            written.push(r.lane);
            next = next.min(r.next_expiry_ms);
            expired += r.expired;
            for (of, by) in r.markers {
                *markers.entry(of).or_default() += by;
            }
        }
        self.count_commit();
        self.store.commit_lanes(written);
        if markers.values().any(|by| *by != 0) {
            self.commit(settled, |w| store_markers(w, markers))?;
        }
        g.next_expiry_ms = next;
        self.count_expired(expired);
        // Invariant: each is in one lane.
        Ok(did.into_iter().map(|d| d.expect("it ran")).collect())
    }
}

impl Batch {
    fn run(&self, lane: &[usize]) -> Result<Ran> {
        let (jobs, cat, settled) = (&self.jobs, &*self.cat, self.settled);
        let mut n = self.n;
        let mut w = self.store.lane();
        let mut did = Vec::with_capacity(lane.len());
        let (mut past, mut tried_bytes) = (BTreeSet::new(), 0);
        n.step = 0;
        for &i in lane {
            let j = &jobs[i];
            w.read_as_of(j.ts);
            if let Todo::Do(Some(t)) = &j.todo {
                assert_eq!(t.ts, j.ts, "tried where it is done");
                w.write_ts(Some(j.ts));
                w.adopt(&t.writes);
                if t.next_expiry_ms != u64::MAX {
                    n.next_expiry_ms = n.next_expiry_ms.min(t.next_expiry_ms);
                    // Somebody may have looked since it was tried.
                    for op in &(*j.txn).as_ref().ops {
                        let ks = cat.get(op.keyspace())?;
                        ks.first_expiry.note(t.next_expiry_ms);
                    }
                }
                did.push((i, Did::Done));
                continue;
            }
            if n.next_expiry_ms <= hlc::millis(j.ts) {
                delete_expired(&mut w, cat, j, settled, &mut n, &mut past)?;
            }
            w.write_ts(Some(j.ts));
            let sp = w.savepoint();
            // Its place is its version.
            let mut own = Counters {
                version: j.ts,
                next_expiry_ms: u64::MAX,
                met_expired: false,
                unheld: j.unheld,
                ..n
            };
            let outcome = txn_in(&mut w, cat, (*j.txn).as_ref(), &mut own, j.ts)?;
            assert!(!own.met_expired, "expired records are deleted before");
            let works = matches!(outcome, TxnOutcome::Committed(_));
            if let Todo::Try = j.todo {
                let writes = w.take_back(sp);
                let bytes = writes.bytes();
                let keep = works && tried_bytes + bytes <= MAX_TRIED_BYTES;
                let tried = keep.then_some(Tried {
                    ts: j.ts,
                    writes,
                    next_expiry_ms: own.next_expiry_ms,
                });
                tried_bytes += if keep { bytes } else { 0 };
                did.push((i, Did::Tried(outcome, tried)));
                continue;
            }
            if works {
                w.release(sp);
                n.next_expiry_ms = n.next_expiry_ms.min(own.next_expiry_ms);
            } else {
                w.rollback(sp);
            }
            let Todo::Run(keep) = j.todo else {
                if !works {
                    let m = format!("a transaction no longer works out: {outcome:?}");
                    return Err(Error::Corruption(m));
                }
                did.push((i, Did::Done));
                continue;
            };
            if let Some(keep) = keep {
                w.write_ts(Some(settled));
                remember_in(&mut w, keep, &outcome)?;
            }
            did.push((i, Did::Ran(outcome)));
        }
        let mut markers = MarkerSizes::new();
        // As of the last of them, whichever that is: one before it may have
        // changed markers above its own.
        w.read_as_of(lane.iter().map(|i| jobs[*i].ts).max().unwrap_or(settled));
        count_markers(&w, &mut markers)?;
        Ok(Ran {
            lane: self.store.end_lane(w, &past),
            did,
            next_expiry_ms: n.next_expiry_ms,
            expired: n.expired,
            markers,
        })
    }
}

/// Delete the records that a transaction depends on and that have expired by
/// then, each at the moment it expired: nothing before that can still concern
/// it.
fn delete_expired(
    w: &mut WriteView,
    cat: &Catalog,
    j: &Job,
    settled: u64,
    n: &mut Counters,
    past: &mut BTreeSet<u64>,
) -> Result<()> {
    let mut records: Vec<(&str, Vec<u8>)> = Vec::new();
    let holder = |w: &WriteView, keyspace: &str, index: &str, key: &crate::Tuple| {
        // What does not exist nobody holds.
        let Ok(ks) = cat.get(keyspace) else {
            return Ok(None);
        };
        match ks.index(index) {
            Ok(i) if i.unique => w.get(&layout::unique_entry_key(ks.id, i.id, &key.encode())),
            _ => Ok(None),
        }
    };
    let txn = (*j.txn).as_ref();
    for c in &txn.conditions {
        let pk = match &c.target {
            // One that names nothing there is does not work out.
            Target::Pk(pk) => encode_key(pk).ok(),
            Target::Unique { index, key } => holder(w, &c.keyspace, index, key)?,
        };
        records.extend(pk.map(|pk| (c.keyspace.as_str(), pk)));
    }
    for op in &txn.ops {
        let keyspace = op.keyspace();
        records.extend(encode_key(op.pk()).ok().map(|pk| (keyspace, pk)));
        if let WriteOp::Put { .. } | WriteOp::AddKeys { .. } = op {
            for k in op.index_keys() {
                let pk = holder(w, keyspace, &k.index, &k.key)?;
                records.extend(pk.map(|pk| (keyspace, pk)));
            }
        }
    }
    for (keyspace, pk_enc) in records {
        let Ok(ks) = cat.get(keyspace) else { continue };
        let found = w.get_ts_with(&layout::record_key(ks.id, &pk_enc), |b| {
            b.map(|(at, b)| StoredRecord::decode(b).map(|r| (at, r)))
        })?;
        let Some((at, record)) = found.transpose()? else {
            continue;
        };
        if !expired(record.expires_at_ms, j.ts) {
            continue;
        }
        let expiry = hlc::from_millis(record.expires_at_ms.unwrap_or(0));
        assert!(expiry > settled, "expired unseen");
        w.write_ts(Some(expiry));
        past.insert(expiry);
        let feed = ks.changes.then_some(expiry);
        delete_record(w, ks, &pk_enc, &record, at, feed, n)?;
        n.expired += 1;
    }
    Ok(())
}

/// Divide the jobs among the cores there are: those that have a key in common,
/// or the slot of a session's reply, go to one, in their order.
fn lanes(jobs: &[Job], workers: &dyn Workers) -> Vec<Vec<usize>> {
    let width = workers.width().min(jobs.len() / workers.least().max(1));
    if width < 2 {
        return vec![(0..jobs.len()).collect()];
    }
    // Each job points to an earlier one that it goes with, or to itself.
    let mut with: Vec<usize> = (0..jobs.len()).collect();
    fn first(with: &mut [usize], mut i: usize) -> usize {
        while with[i] != i {
            with[i] = with[with[i]];
            i = with[i];
        }
        i
    }
    let mut join = |a: usize, b: usize| {
        let (a, b) = (first(&mut with, a), first(&mut with, b));
        with[a.max(b)] = a.min(b);
    };
    let keys = jobs.iter().enumerate();
    let mut keys: Vec<(u64, usize)> = keys
        .flat_map(|(i, j)| j.keys.iter().map(move |k| (*k, i)))
        .collect();
    keys.sort_unstable();
    for two in keys.windows(2) {
        if two[0].0 == two[1].0 {
            join(two[0].1, two[1].1);
        }
    }
    let mut replies = Map::default();
    for (i, j) in jobs.iter().enumerate() {
        if let Todo::Run(Some(Keep { origin: o, .. })) = j.todo
            && let Some(before) = replies.insert((o.shard, o.session, slot(o.seq)), i)
        {
            join(before, i);
        }
    }
    let mut size = vec![0usize; jobs.len()];
    for i in 0..jobs.len() {
        size[first(&mut with, i)] += 1;
    }
    let mut groups: Vec<usize> = (0..jobs.len()).filter(|i| size[*i] > 0).collect();
    // The largest first, each to the core that has the least.
    groups.sort_by_key(|i| std::cmp::Reverse(size[*i]));
    let mut load = vec![0usize; width.min(groups.len())];
    let mut lane = vec![0; jobs.len()];
    for i in groups {
        // Invariant: there is at least one group, so at least one lane.
        let l = (0..load.len()).min_by_key(|l| load[*l]).expect("a lane");
        load[l] += size[i];
        lane[i] = l;
    }
    let mut lanes: Vec<Vec<usize>> = load.into_iter().map(Vec::with_capacity).collect();
    for i in 0..jobs.len() {
        lanes[lane[first(&mut with, i)]].push(i);
    }
    lanes
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::SimRng;
    use crate::workers::{Caller, Piece};

    struct Wide(usize);

    impl Workers for Wide {
        fn width(&self) -> usize {
            self.0
        }

        fn run(&self, all: Vec<Piece>) {
            Caller.run(all);
        }
    }

    // spec: R-PERF-4, R-TXN-1
    #[test]
    fn jobs_in_common_share_a_lane_in_order() {
        let txn: Arc<Txn> = Arc::new(Txn {
            conditions: Vec::new(),
            ops: Vec::new(),
        });
        let mut several = 0;
        for seed in 0..200 {
            let mut rng = SimRng::new(seed);
            let of = rng.range(4, 400);
            let keys: Vec<Vec<u64>> = (0..rng.range(1, 200))
                .map(|_| (0..rng.range(0, 4)).map(|_| rng.range(0, of)).collect())
                .collect();
            let jobs: Vec<Job> = keys
                .iter()
                .map(|keys| Job {
                    ts: 1,
                    txn: txn.clone(),
                    keys: keys[..].into(),
                    unheld: false,
                    todo: Todo::Run(rng.chance(1, 9).then(|| {
                        let seq = rng.range(0, 500);
                        let (shard, session) = (1, 1);
                        Keep::from(Origin {
                            shard,
                            session,
                            seq,
                        })
                    })),
                })
                .collect();
            let width = rng.range(1, 6) as usize;
            let lanes = lanes(&jobs, &Wide(width));
            assert!(lanes.len() <= width.max(1));
            several += usize::from(lanes.len() > 1);
            let mut at = vec![None; jobs.len()];
            for (l, lane) in lanes.iter().enumerate() {
                assert!(lane.is_sorted(), "seed {seed}");
                for i in lane {
                    assert!(at[*i].replace(l).is_none(), "seed {seed}: twice");
                }
            }
            assert!(at.iter().all(Option::is_some), "seed {seed}: none left out");
            let slot_of = |j: &Job| match j.todo {
                Todo::Run(keep) => keep.map(|k| slot(k.origin.seq)),
                _ => None,
            };
            for i in 0..jobs.len() {
                for k in 0..i {
                    let common = keys[i].iter().any(|x| keys[k].contains(x))
                        || slot_of(&jobs[i]).is_some_and(|s| slot_of(&jobs[k]) == Some(s));
                    assert!(!common || at[i] == at[k], "seed {seed}: {k} and {i}");
                }
            }
        }
        assert!(several > 50, "{several}");
    }
}
