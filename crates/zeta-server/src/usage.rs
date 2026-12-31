//! What the keyspaces are used for: how much is read and written in each, and
//! which are used together in transactions (R-OBS-7). From that follows what
//! crosses groups and which moves of shards would change it. Zeta only reports
//! this; a person decides (R-PART-8).
//!
//! Each node counts the requests that it runs, one in [`ONE_IN`], over the last
//! ten to twenty minutes. The node that is asked for the report adds up what
//! all of them counted.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;
use zeta_core::map::Map;

use tokio::time::Instant;
use zeta_proto::{self as wire, pb};

/// One request in so many is counted, for all of them.
const ONE_IN: u32 = 16;
const PERIOD: Duration = Duration::from_secs(600);
/// The most sets of keyspaces a node counts apart in a period.
const MAX_SETS: usize = 4096;
/// The most keyspaces in a set that is counted apart.
const MAX_NAMES: usize = 16;
/// The most sets of keyspaces and moves in a report.
const MAX_TOGETHER: usize = 100;
const MAX_MOVES: usize = 10;
/// What a transaction costs each group that it crosses, where one within the
/// group costs 1.
const CROSSING: f64 = 2.0;
/// A move is worth telling if it saves this part of all work, or else takes this
/// part of it off the group that has the most.
const WORTH: f64 = 0.01;
const RELIEF: f64 = 0.05;

/// Requests per second, or how many there were.
#[derive(Clone, Copy, Default, PartialEq, Debug)]
struct Rate {
    reads: f64,
    writes: f64,
}

impl Rate {
    fn add(&mut self, r: Rate) {
        self.reads += r.reads;
        self.writes += r.writes;
    }
}

/// By the keyspaces that a request names, sorted. Those beyond [`MAX_SETS`] and
/// [`MAX_NAMES`] are under none.
type Counts = Map<Vec<String>, Rate>;

/// What a request names, sorted, and whether it reads.
pub(crate) struct Used {
    names: Vec<String>,
    reads: bool,
}

struct Periods {
    since: Instant,
    now: Counts,
    before: Counts,
    before_took: Duration,
}

pub(crate) struct Usage(Mutex<Periods>);

impl Usage {
    pub fn new() -> Usage {
        Usage(Mutex::new(Periods {
            since: Instant::now(),
            now: Counts::default(),
            before: Counts::default(),
            before_took: Duration::ZERO,
        }))
    }

    /// What `op` names, if it is one of those to count. It is to be counted with
    /// [`Usage::count`] once it was served: not each time it is tried, and only
    /// then do all its keyspaces exist.
    pub fn sample(op: &pb::request::Op) -> Option<Used> {
        thread_local!(static SEEN: Cell<u32> = const { Cell::new(0) });
        let n = SEEN.get().wrapping_add(1);
        SEEN.set(n);
        // Evenly spread, but in no rhythm that requests could have too.
        if n.wrapping_mul(0x9E37_79B1) >= u32::MAX / ONE_IN {
            return None;
        }
        used(op)
    }

    pub fn count(&self, u: Used) {
        let one = f64::from(ONE_IN);
        let (reads, writes) = if u.reads { (one, 0.0) } else { (0.0, one) };
        self.add(u.names, Rate { reads, writes }, Instant::now());
    }

    fn add(&self, names: Vec<String>, r: Rate, at: Instant) {
        // Invariant: no code panics while holding this lock.
        let mut p = self.0.lock().expect("usage lock poisoned");
        p.roll(at);
        let known = p.now.len() < MAX_SETS || p.now.contains_key(&names);
        let names = if known { names } else { Vec::new() };
        p.now.entry(names).or_default().add(r);
    }

    /// Per second, and since how long ago.
    fn rates(&self, at: Instant) -> (Counts, Duration) {
        let (mut all, now, took) = {
            let mut p = self.0.lock().expect("usage lock poisoned");
            p.roll(at);
            let took = p.before_took + at.saturating_duration_since(p.since);
            (p.before.clone(), p.now.clone(), took)
        };
        let took = took.max(Duration::from_millis(1));
        for (k, r) in now {
            all.entry(k).or_default().add(r);
        }
        for r in all.values_mut() {
            r.reads /= took.as_secs_f64();
            r.writes /= took.as_secs_f64();
        }
        (all, took)
    }

    /// What this node counted, for another one to add up.
    pub fn counted(&self) -> pb::ShardReport {
        let (all, took) = self.rates(Instant::now());
        pb::ShardReport {
            over_ms: took.as_millis() as u64,
            together: all.into_iter().map(|(k, r)| together(k, r)).collect(),
            ..Default::default()
        }
    }
}

impl Periods {
    /// Begin a new period if this one is over. All that was counted in it was
    /// within its time, as each count asks for this first.
    fn roll(&mut self, at: Instant) {
        let took = at.saturating_duration_since(self.since);
        if took < PERIOD {
            return;
        }
        self.before = std::mem::take(&mut self.now);
        self.before_took = PERIOD;
        self.since += PERIOD;
        if took >= 2 * PERIOD {
            // Nothing since: that was long ago.
            self.before = Counts::default();
            self.since = at;
        }
    }
}

/// `None` for what is about no keyspace, and for what is made of other requests,
/// each of which is counted itself.
fn used(op: &pb::request::Op) -> Option<Used> {
    use pb::request::Op;
    let reads = match op {
        Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) | Op::Scan(_) | Op::Changes(_) => true,
        Op::Txn(t) => {
            let names: BTreeSet<&str> = wire::txn_keyspaces(t).collect();
            let names = match names.len() {
                0..=MAX_NAMES => names.into_iter().map(Into::into).collect(),
                _ => Vec::new(),
            };
            let reads = false;
            return Some(Used { names, reads });
        }
        Op::Put(_)
        | Op::AddKeys(_)
        | Op::RemoveKeys(_)
        | Op::Delete(_)
        | Op::Increment(_)
        | Op::SetTtl(_) => false,
        _ => return None,
    };
    let names = vec![wire::request_keyspace(op)?.into()];
    Some(Used { names, reads })
}

fn together(keyspaces: Vec<String>, r: Rate) -> pb::Together {
    pb::Together {
        keyspaces,
        reads: r.reads,
        writes: r.writes,
        groups: Vec::new(),
    }
}

/// Where a keyspace is.
#[derive(Clone, Copy)]
pub(crate) struct Place {
    pub group: u32,
    /// It is on its way to another one.
    pub moving: bool,
}

/// The report from what each node counted. `place` has every keyspace, and
/// `groups` are those that shards belong in. Moves are only between two groups
/// that are `alike`: led in the same regions (R-PART-9).
pub(crate) fn report(
    counted: Vec<pb::ShardReport>,
    place: &BTreeMap<String, Place>,
    groups: &[u32],
    alike: impl Fn(u32, u32) -> bool,
) -> pb::ShardReport {
    let mut all: BTreeMap<Vec<String>, Rate> = BTreeMap::new();
    let mut over_ms = 0;
    for c in counted {
        over_ms = over_ms.max(c.over_ms);
        for t in c.together {
            let (reads, writes) = (t.reads, t.writes);
            all.entry(t.keyspaces)
                .or_default()
                .add(Rate { reads, writes });
        }
    }
    let other = all.remove(&Vec::new()).unwrap_or_default();
    // Not what names a keyspace that is gone.
    all.retain(|names, _| names.iter().all(|k| place.contains_key(k)));
    let mut now = Load::new(groups);
    let mut sets_of: BTreeMap<&String, Vec<(&Vec<String>, Rate)>> = BTreeMap::new();
    for (names, r) in &all {
        now.add(names.iter().map(|k| place[k].group), *r, 1.0);
        for k in names {
            sets_of.entry(k).or_default().push((names, *r));
        }
    }

    let mut moves = Vec::new();
    for (k, sets) in sets_of {
        let Place { group, moving } = place[k];
        // All that a move can change is the work for what names the keyspace.
        let at = |names: &Vec<String>| names.iter().map(|k| place[k].group).collect();
        let costs = sets.iter().map(|(names, r)| cost(&at(names)) * r.writes);
        if moving || costs.sum::<f64>() <= WORTH * now.all() {
            continue;
        }
        // Where it is used together with others, and where there is least to do.
        let with = sets.iter().flat_map(|(names, _)| *names);
        let mut to: BTreeSet<u32> = with.map(|k| place[k].group).collect();
        let work = |g: &u32| now.work[g];
        let near = groups.iter().filter(|g| alike(group, **g));
        to.extend(near.min_by(|a, b| work(a).total_cmp(&work(b))));
        to.retain(|g| *g != group && groups.contains(g) && alike(group, *g));
        for to in to {
            let mut then = now.clone();
            for (names, r) in &sets {
                then.add(names.iter().map(|o| place[o].group), *r, -1.0);
                let moved = |o| if o == k { to } else { place[o].group };
                then.add(names.iter().map(moved), *r, 1.0);
            }
            // All as parts of what there is to do now.
            let work = then.all() / now.all();
            let busiest = (now.most() / now.all(), then.most() / now.all());
            let relief = busiest.0 - busiest.1;
            if work < 1.0 - WORTH || work < 1.0 + 1e-9 && relief > RELIEF {
                moves.push(pb::ShardAdvice {
                    keyspace: k.clone(),
                    from: group,
                    to,
                    crossing: now.crossing,
                    // Not a little below zero.
                    crossing_after: then.crossing.max(0.0),
                    work_after: work,
                    busiest: busiest.0,
                    busiest_after: busiest.1,
                });
            }
        }
    }
    moves.sort_by(|a, b| {
        let key = |m: &pb::ShardAdvice| (m.work_after, m.busiest_after);
        let ((a1, a2), (b1, b2)) = (key(a), key(b));
        a1.total_cmp(&b1).then(a2.total_cmp(&b2))
    });
    moves.truncate(MAX_MOVES);

    let mut listed: Vec<pb::Together> = all
        .into_iter()
        .filter(|(names, _)| names.len() > 1)
        .map(|(names, r)| {
            let groups: BTreeSet<u32> = names.iter().map(|k| place[k].group).collect();
            pb::Together {
                groups: groups.into_iter().collect(),
                ..together(names, r)
            }
        })
        .collect();
    listed.sort_by(|a, b| b.writes.total_cmp(&a.writes));
    listed.truncate(MAX_TOGETHER);
    pb::ShardReport {
        over_ms,
        together: listed,
        groups: now.groups(),
        moves,
        other: other.reads + other.writes,
        silent: Vec::new(),
    }
}

/// What a transaction costs these groups together.
fn cost(on: &BTreeSet<u32>) -> f64 {
    if on.len() > 1 {
        CROSSING * on.len() as f64
    } else {
        1.0
    }
}

/// What the groups have to do if the shards are placed in some way.
#[derive(Clone)]
struct Load {
    work: BTreeMap<u32, f64>,
    rates: BTreeMap<u32, (Rate, f64)>,
    crossing: f64,
}

impl Load {
    fn new(groups: &[u32]) -> Load {
        Load {
            work: groups.iter().map(|g| (*g, 0.0)).collect(),
            rates: groups.iter().map(|g| (*g, Default::default())).collect(),
            crossing: 0.0,
        }
    }

    /// Requests that name shards of the groups `on`, or with a `sign` of -1, no
    /// longer.
    fn add(&mut self, on: impl Iterator<Item = u32>, r: Rate, sign: f64) {
        let on: BTreeSet<u32> = on.collect();
        let r = Rate {
            reads: sign * r.reads,
            writes: sign * r.writes,
        };
        let crossing = if on.len() > 1 { r.writes } else { 0.0 };
        self.crossing += crossing;
        let each = cost(&on) / on.len().max(1) as f64;
        for g in on {
            *self.work.entry(g).or_default() += each * r.writes;
            let of = self.rates.entry(g).or_default();
            of.0.add(r);
            of.1 += crossing;
        }
    }

    fn all(&self) -> f64 {
        self.work.values().sum()
    }

    /// What the group with the most has to do.
    fn most(&self) -> f64 {
        self.work.values().copied().fold(0.0, f64::max)
    }

    fn groups(&self) -> Vec<pb::GroupUse> {
        let all = self.all();
        let of = |(g, (r, crossing)): (&u32, &(Rate, f64))| pb::GroupUse {
            group: *g,
            reads: r.reads,
            writes: r.writes,
            crossing: *crossing,
            work: if all > 0.0 { self.work[g] / all } else { 0.0 },
        };
        self.rates.iter().map(of).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rate(names: &[&str], writes: f64) -> pb::Together {
        let names = names.iter().map(|k| k.to_string()).collect();
        together(names, Rate { reads: 0.0, writes })
    }

    fn counted(together: Vec<pb::Together>) -> pb::ShardReport {
        pb::ShardReport {
            over_ms: 1000,
            together,
            ..Default::default()
        }
    }

    fn place(of: &[(&str, u32)]) -> BTreeMap<String, Place> {
        let moving = false;
        let at = |(k, group): &(&str, u32)| {
            (
                k.to_string(),
                Place {
                    group: *group,
                    moving,
                },
            )
        };
        of.iter().map(at).collect()
    }

    /// Two keyspaces that are used together but lie apart: either may go to the
    /// other. It says what else that does.
    // spec: R-OBS-7
    #[test]
    fn it_tells_which_move_saves_crossings() {
        let nodes = vec![
            counted(vec![rate(&["accounts", "transfers"], 60.0)]),
            counted(vec![
                rate(&["accounts", "transfers"], 40.0),
                rate(&["logs"], 100.0),
            ]),
        ];
        let at = place(&[("accounts", 1), ("transfers", 2), ("logs", 3), ("idle", 3)]);
        let r = report(nodes.clone(), &at, &[1, 2, 3], |_, _| true);
        assert_eq!(
            r.together,
            [pb::Together {
                groups: vec![1, 2],
                ..rate(&["accounts", "transfers"], 100.0)
            }]
        );
        let work: Vec<f64> = r.groups.iter().map(|g| g.work).collect();
        assert_eq!(work, [0.4, 0.4, 0.2]);
        let to: Vec<_> = r.moves.iter().map(|m| (&*m.keyspace, m.to)).collect();
        assert_eq!(to, [("accounts", 2), ("transfers", 1)]);
        for m in &r.moves {
            assert_eq!((m.crossing, m.crossing_after), (100.0, 0.0));
            assert_eq!((m.work_after, m.busiest, m.busiest_after), (0.4, 0.4, 0.2));
        }
        // Not to a group that is no longer to be in use.
        let r = report(nodes, &at, &[1, 3], |_, _| true);
        assert!(r.moves.iter().all(|m| m.to != 2), "{:?}", r.moves);
    }

    /// Bringing two of three together saves work, though the transactions still
    /// cross.
    // spec: R-OBS-7
    #[test]
    fn it_tells_of_a_first_step() {
        let used = vec![rate(&["a", "b", "c"], 30.0)];
        let at = place(&[("a", 1), ("b", 2), ("c", 3)]);
        let r = report(vec![counted(used)], &at, &[1, 2, 3], |_, _| true);
        assert_eq!(r.moves.len(), 6);
        for m in &r.moves {
            assert_eq!((m.crossing, m.crossing_after), (30.0, 30.0));
            assert!((m.work_after - 2.0 / 3.0).abs() < 1e-9);
        }
    }

    /// One group does everything and another nothing: what is used alone may go
    /// there, and what is used together stays.
    // spec: R-OBS-7
    #[test]
    fn it_tells_which_move_relieves_a_group() {
        let used = vec![
            rate(&["a", "b"], 50.0),
            rate(&["c"], 30.0),
            rate(&["gone", "a"], 9.0),
            rate(&[], 5.0),
        ];
        let at = place(&[("a", 1), ("b", 1), ("c", 1)]);
        let r = report(vec![counted(used)], &at, &[1, 2], |_, _| true);
        assert_eq!(r.other, 5.0);
        let [m] = &r.moves[..] else {
            panic!("{:?}", r.moves);
        };
        assert_eq!((&*m.keyspace, m.from, m.to), ("c", 1, 2));
        assert_eq!(
            (m.work_after, m.busiest, m.busiest_after),
            (1.0, 1.0, 0.625)
        );
        assert_eq!(m.crossing_after, 0.0);
    }

    /// Requests are counted by what they name, about one in sixteen for all, and
    /// forgotten after a while.
    // spec: R-OBS-7
    #[test]
    fn requests_are_counted_for_a_while() {
        let u = Usage::new();
        let put = |k: &str| pb::PutRequest {
            keyspace: k.into(),
            ..Default::default()
        };
        let txn = |names: &[String]| {
            let op = |k: &String| pb::TxnOp {
                op: Some(pb::txn_op::Op::Put(put(k))),
            };
            pb::request::Op::Txn(pb::TxnRequest {
                ops: names.iter().map(op).collect(),
                ..Default::default()
            })
        };
        let names = |of: &[&str]| -> Vec<String> { of.iter().map(|k| k.to_string()).collect() };
        let both = txn(&names(&["b", "a", "b"]));
        let get = pb::request::Op::Get(pb::GetRequest {
            keyspace: "a".into(),
            ..Default::default()
        });
        for _ in 0..16_000 {
            for op in [&both, &get, &pb::request::Op::Topology(Default::default())] {
                if let Some(used) = Usage::sample(op) {
                    u.count(used);
                }
            }
        }
        let mut now = Instant::now() + Duration::from_secs(10);
        let (rates, _) = u.rates(now);
        assert_eq!(rates.len(), 2);
        let of = |k: &[&str]| rates[&names(k)];
        assert!((1_400.0..1_800.0).contains(&of(&["a", "b"]).writes));
        assert!((1_400.0..1_800.0).contains(&of(&["a"]).reads));

        // No more sets than there is room for, and none that is large.
        let many: Vec<String> = (0..=MAX_NAMES).map(|i| i.to_string()).collect();
        assert!(used(&txn(&many)).unwrap().names.is_empty());
        assert_eq!(used(&txn(&many[1..])).unwrap().names.len(), MAX_NAMES);
        for i in 0..2 * MAX_SETS {
            u.add(vec![i.to_string()], Rate::default(), now);
        }
        assert_eq!(u.rates(now).0.len(), MAX_SETS + 1);

        // Two periods are kept, whenever somebody asks.
        for _ in 0..2 {
            now += PERIOD;
            u.add(names(&["a"]), Rate::default(), now);
        }
        assert_eq!(u.rates(now).0.len(), 1);
        now += PERIOD;
        let (rates, over) = u.rates(now + PERIOD / 2);
        assert_eq!(rates.len(), 1);
        assert!(over >= PERIOD && over < 2 * PERIOD, "{over:?}");
        let (rates, over) = u.rates(now + 500 * PERIOD);
        assert!(rates.is_empty());
        assert_eq!(over, PERIOD);
    }

    /// With many keyspaces, each used alone and all with one, a report is still
    /// made at once.
    // spec: R-OBS-7
    #[test]
    fn a_report_of_many_keyspaces_is_quick() {
        let names: Vec<String> = (0..8_000).map(|i| format!("k{i:05}")).collect();
        let at = |(i, k): (usize, &String)| {
            let (group, moving) = (1 + i as u32 % 100, false);
            (k.clone(), Place { group, moving })
        };
        let place = names.iter().enumerate().map(at).collect();
        let used = names
            .iter()
            .flat_map(|k| [rate(&[k], 1.0), rate(&["k00000", k], 1.0)]);
        let groups: Vec<u32> = (1..=100).collect();
        let began = std::time::Instant::now();
        let r = report(vec![counted(used.collect())], &place, &groups, |_, _| true);
        assert_eq!(r.together.len(), MAX_TOGETHER);
        // Far more than it takes, even in a debug build.
        assert!(
            began.elapsed() < Duration::from_secs(20),
            "{:?}",
            began.elapsed()
        );
    }
}
