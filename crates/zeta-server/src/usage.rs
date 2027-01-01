//! What the keyspaces are used for: how much is read and written in each, and
//! which are used together in transactions (R-OBS-7). From that follows what
//! crosses groups and which moves of shards would change it. Zeta only reports
//! this; a person decides (R-PART-8).
//!
//! Likewise, for clients that say which region they run in, from where each
//! keyspace is used, and whether it is led there.
//!
//! Each node counts the requests that it runs, one in [`ONE_IN`], over the last
//! ten to twenty minutes. The node that is asked for the report adds up what
//! all of them counted.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;
use zeta_core::db::MAX_ZONE_BYTES;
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
/// The most regions counted in one period. What comes from others is left out.
const MAX_REGIONS: usize = 64;
/// The most keyspaces in a report of where requests come from.
const MAX_FROM: usize = 100;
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

/// How many requests named a keyspace, by the region they came from: its place in the
/// list. At most [`MAX_SETS`] keyspaces.
#[derive(Clone, Default)]
struct Origins {
    regions: Vec<String>,
    counts: Map<String, Vec<f64>>,
}

/// A request that says from which region it is, and what each of its operations names.
pub(crate) struct FromRegion {
    region: String,
    names: Vec<Vec<String>>,
}

impl FromRegion {
    /// None if it does not say, or a node near the client could answer it: then it does
    /// not matter where the group is led.
    pub fn of(req: &pb::Request) -> Option<FromRegion> {
        use pb::request::Op;
        let names = |op: &Op| match op {
            Op::Scan(_) | Op::Changes(_) => Vec::new(),
            Op::DeleteRange(d) => vec![d.keyspace.clone()],
            op => used(op).map(|u| u.names).unwrap_or_default(),
        };
        if req.region.is_empty() || req.read.is_some() {
            return None;
        }
        let names: Vec<_> = match req.op.as_ref()? {
            Op::Batch(b) => {
                let ops = b.ops.iter();
                ops.map(|r| r.op.as_ref().map(names).unwrap_or_default())
                    .collect()
            }
            op => vec![names(op)],
        };
        Some(FromRegion {
            region: req.region.clone(),
            names,
        })
    }
}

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
    from_now: Origins,
    from_before: Origins,
}

pub(crate) struct Usage(Mutex<Periods>);

impl Usage {
    pub fn new() -> Usage {
        Usage(Mutex::new(Periods {
            since: Instant::now(),
            now: Counts::default(),
            before: Counts::default(),
            before_took: Duration::ZERO,
            from_now: Origins::default(),
            from_before: Origins::default(),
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

    /// A request of a client that says from which region it is was answered.
    pub fn count_from(&self, f: FromRegion, answer: &pb::Response) {
        use pb::response::Result as R;
        // The others may name keyspaces that do not exist, or come again.
        let served = |r: &pb::Response| !matches!(r.result, None | Some(R::Error(_)));
        let names: Vec<String> = match &answer.result {
            Some(R::Batch(b)) => {
                let each = f.names.into_iter().zip(&b.results);
                each.filter(|(_, r)| served(r)).flat_map(|e| e.0).collect()
            }
            _ if served(answer) => f.names.into_iter().flatten().collect(),
            _ => return,
        };
        self.add_from(&f.region, names, Instant::now());
    }

    fn add_from(&self, region: &str, names: Vec<String>, at: Instant) {
        // Invariant: no code panics while holding this lock.
        let mut p = self.0.lock().expect("usage lock poisoned");
        p.roll(at);
        let Origins { regions, counts } = &mut p.from_now;
        let from = match regions.iter().position(|r| r == region) {
            Some(from) => from,
            None if regions.len() < MAX_REGIONS && region.len() <= MAX_ZONE_BYTES => {
                regions.push(region.into());
                regions.len() - 1
            }
            None => return,
        };
        for k in names {
            if counts.len() < MAX_SETS || counts.contains_key(&k) {
                let of = counts.entry(k).or_default();
                of.resize(of.len().max(from + 1), 0.0);
                of[from] += f64::from(wire::REGION_ONE_IN);
            }
        }
    }

    /// Where requests came from, per second.
    fn origins(&self, at: Instant) -> Vec<pb::KeyspaceUse> {
        let (periods, took) = {
            // Invariant: as above.
            let mut p = self.0.lock().expect("usage lock poisoned");
            p.roll(at);
            ([p.from_before.clone(), p.from_now.clone()], p.took(at))
        };
        let per_second = |n: f64| n / took.as_secs_f64();
        // One for each period, which a report adds up as it does those of the nodes.
        let uses = periods.into_iter().flat_map(|Origins { regions, counts }| {
            counts.into_iter().map(move |(keyspace, of)| {
                let each = regions.iter().zip(of).filter(|(_, n)| *n > 0.0);
                let each = each.map(|(region, n)| pb::RegionUse {
                    region: region.clone(),
                    requests: per_second(n),
                });
                pb::KeyspaceUse {
                    keyspace,
                    regions: each.collect(),
                    ..Default::default()
                }
            })
        });
        uses.collect()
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
            (p.before.clone(), p.now.clone(), p.took(at))
        };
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
        let now = Instant::now();
        let (all, took) = self.rates(now);
        pb::ShardReport {
            from: self.origins(now),
            over_ms: took.as_millis() as u64,
            together: all.into_iter().map(|(k, r)| together(k, r)).collect(),
            ..Default::default()
        }
    }
}

impl Periods {
    /// Since how long ago it counts.
    fn took(&self, at: Instant) -> Duration {
        let took = self.before_took + at.saturating_duration_since(self.since);
        took.max(Duration::from_millis(1))
    }

    /// Begin a new period if this one is over. All that was counted in it was
    /// within its time, as each count asks for this first.
    fn roll(&mut self, at: Instant) {
        let took = at.saturating_duration_since(self.since);
        if took < PERIOD {
            return;
        }
        self.before = std::mem::take(&mut self.now);
        self.from_before = std::mem::take(&mut self.from_now);
        self.before_took = PERIOD;
        self.since += PERIOD;
        if took >= 2 * PERIOD {
            // Nothing since: that was long ago.
            self.before = Counts::default();
            self.from_before = Origins::default();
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
        ..Default::default()
    }
}

/// Where a group is led, and in which region it is to be, if it has a home.
#[derive(Clone, Default)]
pub(crate) struct Site {
    pub led_in: String,
    pub home: Option<String>,
}

/// Where requests come from, by what each node counted. `groups` are those that
/// shards belong in, with what they have to do.
pub(crate) fn from_where(
    counted: impl IntoIterator<Item = pb::KeyspaceUse>,
    place: &BTreeMap<String, Place>,
    groups: &[pb::GroupUse],
    sites: &BTreeMap<u32, Site>,
) -> Vec<pb::KeyspaceUse> {
    let mut all: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    for u in counted {
        if place.contains_key(&u.keyspace) {
            let of = all.entry(u.keyspace).or_default();
            for r in u.regions {
                *of.entry(r.region).or_default() += r.requests;
            }
        }
    }
    let home = |g: u32| sites.get(&g).and_then(|s| s.home.as_deref());
    let uses = all.into_iter().map(|(keyspace, of)| {
        let Place { group, moving } = place[&keyspace];
        let led_in = sites.get(&group).map(|s| s.led_in.clone());
        let led_in = led_in.unwrap_or_default();
        let there = of.get(&led_in).copied().unwrap_or(0.0);
        let mut regions: Vec<_> = of
            .into_iter()
            .map(|(region, requests)| pb::RegionUse { region, requests })
            .collect();
        regions.sort_by(|a, b| b.requests.total_cmp(&a.requests));
        let most = regions.first().filter(|r| r.requests > there);
        let most = most.filter(|_| !led_in.is_empty() && !moving);
        let nearer = most.and_then(|r| {
            let at = |g: &&pb::GroupUse| home(g.group) == Some(&r.region);
            // Its own one, which is led elsewhere for now, or the one with the least to do.
            let key = |g: &pb::GroupUse| (g.group != group, g.work);
            let best = groups.iter().filter(at).min_by(|a, b| {
                let ((a1, a2), (b1, b2)) = (key(a), key(b));
                a1.cmp(&b1).then(a2.total_cmp(&b2))
            });
            best.map(|g| g.group)
        });
        pb::KeyspaceUse {
            keyspace,
            group,
            led_in,
            regions,
            nearer,
            moving,
        }
    });
    let mut uses: Vec<pb::KeyspaceUse> = uses.collect();
    let sum = |u: &pb::KeyspaceUse| u.regions.iter().map(|r| r.requests).sum::<f64>();
    uses.sort_by(|a, b| sum(b).total_cmp(&sum(a)));
    uses.truncate(MAX_FROM);
    uses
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

    /// Of a keyspace that is used mostly from another region than it is led in, the
    /// report says which group would be nearer, or that its own one is away.
    // spec: R-OBS-7, R-PART-9
    #[test]
    fn it_tells_where_requests_come_from() {
        let u = Usage::new();
        let from = |region: &str, all: &[&str]| {
            let all = all.iter().map(|k| k.to_string()).collect();
            u.add_from(region, all, Instant::now());
        };
        for _ in 0..10 {
            from("us", &["orders", "stock"]);
            from("eu", &["accounts"]);
            from("us", &["gone"]);
        }
        from("eu", &["orders"]);
        let nodes = [u.origins(Instant::now()), u.origins(Instant::now())].concat();
        let at = place(&[("orders", 1), ("stock", 3), ("accounts", 1), ("idle", 2)]);
        let group = |(group, work)| pb::GroupUse {
            group,
            work,
            ..Default::default()
        };
        let groups: Vec<_> = [(1, 0.1), (2, 0.6), (3, 0.3)].map(group).into();
        let site = |home: &str| Site {
            led_in: "eu".into(),
            home: Some(home.into()),
        };
        let sites = BTreeMap::from([(1, site("eu")), (2, site("us")), (3, site("us"))]);
        let r = from_where(nodes.clone(), &at, &groups, &sites);
        let nearer: Vec<_> = r.iter().map(|u| (&*u.keyspace, u.nearer)).collect();
        let want = [("orders", Some(3)), ("accounts", None), ("stock", Some(3))];
        assert_eq!(nearer, want);
        assert_eq!(r[0].led_in, "eu");
        let of: Vec<_> = r[0].regions.iter().map(|r| &*r.region).collect();
        assert_eq!(of, ["us", "eu"]);
        assert!((r[0].regions[0].requests / r[0].regions[1].requests - 10.0).abs() < 1e-9);
        // No group has its home there, or nobody knows where it is led.
        let sites = BTreeMap::from([(1, site("eu"))]);
        let r = from_where(nodes.clone(), &at, &groups, &sites);
        assert!(r.iter().all(|u| u.nearer.is_none() && !u.moving));
        let mut at = at;
        at.get_mut("orders").unwrap().moving = true;
        let r = from_where(nodes, &at, &groups, &sites);
        assert!(r[0].moving && r[0].nearer.is_none());

        // It keeps no more than there is room for, and forgets.
        for i in 0..2 * MAX_SETS {
            from("eu", &[&i.to_string()]);
        }
        assert_eq!(u.origins(Instant::now()).len(), MAX_SETS);
        for i in 0..2 * MAX_REGIONS {
            from(&i.to_string(), &["orders"]);
        }
        from(&"x".repeat(MAX_ZONE_BYTES + 1), &["stock"]);
        let all = u.origins(Instant::now());
        let regions = |k| all.iter().find(|u| u.keyspace == k).unwrap().regions.len();
        assert_eq!((regions("orders"), regions("stock")), (MAX_REGIONS, 1));
        assert!(u.origins(Instant::now() + 3 * PERIOD).is_empty());
    }

    /// What a node near the client could answer does not count, nor what failed, each
    /// write of a batch by itself.
    // spec: R-OBS-7
    #[test]
    fn it_counts_by_region_what_a_leader_answered() {
        use pb::request::Op;
        let put = |k: &str| {
            Op::Put(pb::PutRequest {
                keyspace: k.into(),
                ..Default::default()
            })
        };
        let get = Op::Get(pb::GetRequest {
            keyspace: "k".into(),
            ..Default::default()
        });
        let scan = Op::Scan(pb::ScanRequest {
            keyspace: "k".into(),
            ..Default::default()
        });
        let request = |op: Op| pb::Request {
            region: "eu".into(),
            op: Some(op),
            ..Default::default()
        };
        let ok = || pb::Response {
            result: Some(pb::response::Result::Ok(pb::Empty {})),
            ..Default::default()
        };
        let failed = || pb::Response {
            result: Some(pb::response::Result::Error(pb::Error::default())),
            ..Default::default()
        };
        let counted = |req: pb::Request, answer: pb::Response| {
            let u = Usage::new();
            if let Some(f) = FromRegion::of(&req) {
                u.count_from(f, &answer);
            }
            let all = u.origins(Instant::now()).into_iter();
            let names: BTreeSet<_> = all.map(|u| u.keyspace).collect();
            names.into_iter().collect::<Vec<_>>().join(" ")
        };
        assert_eq!(counted(request(put("k")), ok()), "k");
        assert_eq!(counted(request(put("k")), failed()), "");
        assert_eq!(counted(request(get.clone()), ok()), "k");
        assert_eq!(counted(request(scan), ok()), "");
        let range = Op::DeleteRange(pb::DeleteRangeRequest {
            keyspace: "k".into(),
            ..Default::default()
        });
        assert_eq!(counted(request(range), ok()), "k");
        let near = pb::Request {
            read: Some(pb::ReadMode::default()),
            ..request(get)
        };
        assert_eq!(counted(near, ok()), "");
        let silent = pb::Request {
            region: String::new(),
            ..request(put("k"))
        };
        assert_eq!(counted(silent, ok()), "");
        let ops = ["a", "b", "c"].map(|k| pb::Request {
            op: Some(put(k)),
            ..Default::default()
        });
        let batch = Op::Batch(pb::BatchRequest { ops: ops.into() });
        let answer = pb::Response {
            result: Some(pb::response::Result::Batch(pb::BatchResponse {
                results: vec![ok(), failed(), ok()],
            })),
            ..Default::default()
        };
        assert_eq!(counted(request(batch), answer), "a c");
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
