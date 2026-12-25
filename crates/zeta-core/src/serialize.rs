//! A checker of the guarantee across ranges (SPEC R-CONS-1, R-VER-3), in
//! the style of Elle: a history of transactions is right if some order of
//! them explains everything clients saw, respecting as much of real time as
//! the spec promises.
//!
//! It is black-box, like [`crate::linearize`], but searches for no order.
//! Records carry versions that only rise, and every value names the access
//! that wrote it, so what clients saw already says which transactions must come
//! before which:
//! - the writer of a version before the writer of the record's next one;
//! - the writer of a version before whoever read it;
//! - whoever read a version before the writer of the next one;
//! - a transaction that returned before another was called, if the two
//!   touch a range in common.
//!
//! An order exists exactly if these never form a cycle. The last rule is
//! what permits the one anomaly of R-CONS-7: two transactions on disjoint
//! sets of ranges may take effect in either order. [`RealTime::Everywhere`]
//! drops the exception, to tell whether a history has the anomaly.
//!
//! A snapshot read (R-CONS-4) may see an old state, so nothing that
//! returned before it was called need come before it. It must still fit in
//! the one order: a state that never held is a violation.
//!
//! An access whose outcome its client never learned counts only if a read
//! saw one of its writes. If its version is unknown on some record, the order there goes
//! unchecked for it: the checker may then miss a violation, but never
//! reports one that is not.
//!
//! Records must not be deleted or expire: having no record is taken for the
//! state before the first write.

use std::collections::{BTreeMap, HashMap};

/// A record: its range, and its key there.
pub type Key = (u32, u64);

/// One transaction, or a single read or write, as its client saw it.
#[derive(Clone, Debug, Default)]
pub struct Access {
    /// Unique in the history, and not 0. The value of each of its writes
    /// names it.
    pub id: u64,
    pub call: u64,
    /// `None` if the client never learned the outcome. Transactions known
    /// not to have happened are left out of the history.
    pub ret: Option<u64>,
    /// Records read, with the version and the id of the writer seen; `None`
    /// where there was no record. All as before its own writes.
    pub reads: Vec<(Key, Option<(u64, u64)>)>,
    /// Records written, with the version each got, if known.
    pub writes: Vec<(Key, Option<u64>)>,
    /// A read of a snapshot, which may be old (R-CONS-4).
    pub snapshot: bool,
}

impl Access {
    fn keys(&self) -> impl Iterator<Item = Key> {
        let reads = self.reads.iter().map(|r| r.0);
        reads.chain(self.writes.iter().map(|w| w.0))
    }
}

/// Between which transactions real time counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RealTime {
    /// Those that touch a range in common: what R-CONS-1 and R-CONS-7
    /// promise.
    WithinRanges,
    /// All of them: strict serializability, which Zeta does not promise.
    Everywhere,
}

/// Why one transaction must come before another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    /// It wrote the version of this record before the other's.
    Overwritten(Key),
    /// The other read what it wrote to this record.
    ReadFrom(Key),
    /// It read this record as it was before the other's write.
    ReadBefore(Key),
    /// It returned before the other was called.
    RealTime,
}

/// Why no order explains the history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Violation {
    /// `reader` saw a value that `writer` never wrote there, or a version
    /// other than the one it was told.
    Unwritten { reader: u64, key: Key, writer: u64 },
    /// Two transactions were given the same version of a record.
    SameVersion { key: Key, writers: (u64, u64) },
    /// Each of these must come before the next, for the reason given, and
    /// the last before the first.
    Cycle(Vec<(u64, Why)>),
}

/// The graph of what must come before what. Nodes past the transactions
/// stand for moments in time, so that real time takes a number of edges in
/// proportion to the history's length, not its square.
struct Graph {
    edges: Vec<Vec<(usize, Why)>>,
}

impl Graph {
    fn edge(&mut self, from: usize, to: usize, why: Why) {
        if from != to {
            self.edges[from].push((to, why));
        }
    }

    /// Whatever in `of` returned before another in
    /// `of` was called comes before it, unless that is a snapshot read.
    fn real_time(&mut self, history: &[Access], of: &[usize]) {
        let mut rets: Vec<(u64, usize)> = of
            .iter()
            .filter_map(|&i| Some((history[i].ret?, i)))
            .collect();
        rets.sort_unstable();
        // Moment `k`: the first `k + 1` have returned.
        let base = self.edges.len();
        self.edges.resize(base + rets.len(), Vec::new());
        for (k, &(_, i)) in rets.iter().enumerate() {
            self.edge(i, base + k, Why::RealTime);
            if k > 0 {
                self.edge(base + k - 1, base + k, Why::RealTime);
            }
        }
        for &i in of.iter().filter(|&&i| !history[i].snapshot) {
            // At the same time counts as concurrent.
            let before = rets.partition_point(|&(ret, _)| ret < history[i].call);
            if before > 0 {
                self.edge(base + before - 1, i, Why::RealTime);
            }
        }
    }

    /// A cycle, as nodes and the edge that leads on from each.
    fn cycle(&self) -> Option<Vec<(usize, Why)>> {
        #[derive(Clone, Copy, PartialEq)]
        enum Seen {
            No,
            OnPath,
            Done,
        }
        let mut seen = vec![Seen::No; self.edges.len()];
        for root in 0..self.edges.len() {
            if seen[root] != Seen::No {
                continue;
            }
            seen[root] = Seen::OnPath;
            // Each node on the path, and which of its edges is next.
            let mut path = vec![(root, 0)];
            while let Some((node, next)) = path.last_mut() {
                let Some(&(to, _)) = self.edges[*node].get(*next) else {
                    seen[*node] = Seen::Done;
                    path.pop();
                    continue;
                };
                *next += 1;
                match seen[to] {
                    Seen::No => {
                        seen[to] = Seen::OnPath;
                        path.push((to, 0));
                    }
                    Seen::OnPath => {
                        let start = path.iter().position(|&(n, _)| n == to);
                        let start = start.expect("a node marked so is on the path");
                        let on = path[start..].iter();
                        return Some(on.map(|&(n, k)| (n, self.edges[n][k - 1].1)).collect());
                    }
                    Seen::Done => {}
                }
            }
        }
        None
    }
}

/// The accesses that touch each record, or each group of them that `part`
/// maps to one value.
fn touching<T: Ord>(history: &[Access], part: impl Fn(Key) -> T) -> BTreeMap<T, Vec<usize>> {
    let mut out: BTreeMap<T, Vec<usize>> = BTreeMap::new();
    for (i, a) in history.iter().enumerate() {
        for key in a.keys() {
            let of = out.entry(part(key)).or_default();
            if of.last() != Some(&i) {
                of.push(i);
            }
        }
    }
    out
}

/// Whether some order of `history` explains what its clients saw and
/// respects `real_time`.
pub fn check(history: &[Access], real_time: RealTime) -> Result<(), Violation> {
    let mut index = HashMap::new();
    for (i, a) in history.iter().enumerate() {
        assert!(a.id != 0, "an access needs an id");
        assert!(
            a.ret.is_none_or(|r| r >= a.call),
            "access {} returned before it was called",
            a.id
        );
        assert!(
            index.insert(a.id, i).is_none(),
            "two accesses with id {}",
            a.id
        );
    }
    // Who wrote each version of each record: as told, and as seen by reads.
    let mut versions: BTreeMap<Key, BTreeMap<u64, usize>> = BTreeMap::new();
    let mut note = |key: Key, version: u64, i: usize| {
        let by = *versions.entry(key).or_default().entry(version).or_insert(i);
        if by == i {
            return Ok(());
        }
        let writers = (history[by].id, history[i].id);
        Err(Violation::SameVersion { key, writers })
    };
    for (i, a) in history.iter().enumerate() {
        for &(key, version) in &a.writes {
            if let Some(v) = version {
                note(key, v, i)?;
            }
        }
    }
    for a in history {
        for &(key, seen) in &a.reads {
            let Some((version, writer)) = seen else {
                continue;
            };
            let wrote = index.get(&writer).copied().filter(|&w| {
                let mut writes = history[w].writes.iter();
                writes.any(|&(k, v)| k == key && v.is_none_or(|v| v == version))
            });
            let Some(w) = wrote else {
                let reader = a.id;
                return Err(Violation::Unwritten {
                    reader,
                    key,
                    writer,
                });
            };
            note(key, version, w)?;
        }
    }

    let mut g = Graph {
        edges: vec![Vec::new(); history.len()],
    };
    for (&key, by) in &versions {
        for (&a, &b) in by.values().zip(by.values().skip(1)) {
            g.edge(a, b, Why::Overwritten(key));
        }
    }
    let mut happened: Vec<bool> = history.iter().map(|a| a.ret.is_some()).collect();
    for i in versions.values().flat_map(|by| by.values()) {
        happened[*i] = true;
    }
    let read = history.iter().enumerate().filter(|(i, _)| happened[*i]);
    for (i, a) in read {
        for &(key, seen) in &a.reads {
            let Some(by) = versions.get(&key) else {
                continue;
            };
            let version = seen.map_or(0, |(v, _)| v);
            if seen.is_some() {
                g.edge(by[&version], i, Why::ReadFrom(key));
            }
            let next = by.range((
                std::ops::Bound::Excluded(version),
                std::ops::Bound::Unbounded,
            ));
            if let Some((_, &w)) = next.into_iter().next() {
                g.edge(i, w, Why::ReadBefore(key));
            }
        }
    }
    match real_time {
        RealTime::Everywhere => {
            let all: Vec<usize> = (0..history.len()).collect();
            g.real_time(history, &all);
        }
        RealTime::WithinRanges => {
            for of in touching(history, |k| k.0).values() {
                g.real_time(history, of);
            }
        }
    }
    let Some(cycle) = g.cycle() else {
        return Ok(());
    };
    // Without the moments in time: only real time leads to and from them.
    let of = cycle.iter().filter(|(n, _)| *n < history.len());
    let cycle = of.map(|&(n, why)| (history[n].id, why)).collect();
    Err(Violation::Cycle(cycle))
}

#[cfg(test)]
mod tests {
    use super::*;

    const X: Key = (1, 0);
    const X2: Key = (1, 1);
    const Y: Key = (2, 0);

    fn write(id: u64, call: u64, ret: u64, writes: &[(Key, u64)]) -> Access {
        Access {
            id,
            call,
            ret: Some(ret),
            writes: writes.iter().map(|&(k, v)| (k, Some(v))).collect(),
            ..Access::default()
        }
    }

    fn read(id: u64, call: u64, ret: u64, reads: &[(Key, Option<(u64, u64)>)]) -> Access {
        Access {
            id,
            call,
            ret: Some(ret),
            reads: reads.to_vec(),
            ..Access::default()
        }
    }

    fn snapshot(a: Access) -> Access {
        Access {
            snapshot: true,
            ..a
        }
    }

    fn ranges(h: &[Access]) -> Result<(), Violation> {
        check(h, RealTime::WithinRanges)
    }

    fn cyclic(r: Result<(), Violation>) -> bool {
        matches!(r, Err(Violation::Cycle(_)))
    }

    /// T1 returned before T2 was called, on another range, and a reader
    /// concurrent with both sees T2 without T1: allowed, and the only thing
    /// strict serializability would add.
    // spec: R-CONS-7, R-VER-3
    #[test]
    fn the_permitted_anomaly_passes() {
        let h = [
            write(1, 10, 11, &[(X, 1)]),
            write(2, 20, 21, &[(Y, 1)]),
            read(3, 5, 30, &[(X, None), (Y, Some((1, 2)))]),
        ];
        assert_eq!(ranges(&h), Ok(()));
        assert!(cyclic(check(&h, RealTime::Everywhere)));
    }

    /// Whoever starts after both are acknowledged sees both.
    // spec: R-CONS-1, R-CONS-7, R-VER-3
    #[test]
    fn a_later_read_must_see_both() {
        let mut h = [
            write(1, 10, 11, &[(X, 1)]),
            write(2, 20, 21, &[(Y, 1)]),
            read(3, 22, 30, &[(X, None), (Y, Some((1, 2)))]),
        ];
        assert!(cyclic(ranges(&h)));
        h[2].reads[0].1 = Some((1, 1));
        assert_eq!(ranges(&h), Ok(()));
    }

    /// The anomaly ends where T2 touches a range of T1's: by another
    /// record there, or by a condition on the one T1 wrote.
    // spec: R-CONS-7, R-VER-3
    #[test]
    fn a_range_in_common_orders_them() {
        let seen = read(3, 5, 30, &[(X, None), (Y, Some((1, 2)))]);
        let other = write(2, 20, 21, &[(X2, 2), (Y, 1)]);
        let h = [write(1, 10, 11, &[(X, 1)]), other, seen.clone()];
        assert!(cyclic(ranges(&h)));
        let mut linked = write(2, 20, 21, &[(Y, 1)]);
        linked.reads.push((X, Some((1, 1))));
        let h = [write(1, 10, 11, &[(X, 1)]), linked, seen];
        assert!(cyclic(ranges(&h)));
    }

    /// Two readers that see two writes in opposite orders: no one order
    /// explains both, whatever the clocks did.
    // spec: R-CONS-1, R-CONS-7, R-VER-3
    #[test]
    fn readers_must_agree_on_the_order() {
        let h = [
            write(1, 10, 11, &[(X, 1)]),
            write(2, 10, 11, &[(Y, 1)]),
            read(3, 5, 30, &[(X, None), (Y, Some((1, 2)))]),
            read(4, 5, 30, &[(X, Some((1, 1))), (Y, None)]),
        ];
        assert!(cyclic(ranges(&h)));
        assert_eq!(ranges(&h[..3]), Ok(()));
    }

    /// Half of a transaction, and two that each missed the other's write.
    // spec: R-CONS-1, R-TXN-1, R-VER-3
    #[test]
    fn torn_reads_and_write_skew_are_violations() {
        let h = [
            write(1, 10, 20, &[(X, 1), (Y, 1)]),
            snapshot(read(2, 30, 30, &[(X, Some((1, 1))), (Y, None)])),
        ];
        assert!(cyclic(ranges(&h)));
        let mut a = write(1, 10, 20, &[(X, 1)]);
        a.reads.push((Y, None));
        let mut b = write(2, 10, 20, &[(Y, 1)]);
        b.reads.push((X, None));
        assert!(cyclic(ranges(&[a, b])));
    }

    /// A snapshot may be old, where a strong read may not.
    // spec: R-CONS-1, R-CONS-4, R-VER-3
    #[test]
    fn only_snapshots_may_be_stale() {
        let old = read(3, 30, 31, &[(X, Some((1, 1)))]);
        let mut h = [
            write(1, 10, 11, &[(X, 1)]),
            write(2, 20, 21, &[(X, 2)]),
            old.clone(),
        ];
        assert!(cyclic(ranges(&h)));
        h[2] = snapshot(old);
        assert_eq!(ranges(&h), Ok(()));
    }

    /// A write with an unknown outcome counts once it is seen, and has no
    /// place in real time but after its call.
    // spec: R-API-5, R-VER-3
    #[test]
    fn unknown_outcomes_count_once_seen() {
        let lost = Access {
            id: 1,
            call: 10,
            writes: vec![(X, None), (Y, None)],
            ..Access::default()
        };
        let none = read(2, 20, 21, &[(X, None), (Y, None)]);
        let both = read(3, 30, 31, &[(X, Some((1, 1))), (Y, Some((1, 1)))]);
        let mut h = vec![lost, none, both];
        assert_eq!(ranges(&h), Ok(()));
        h.push(read(4, 40, 41, &[(Y, None)]));
        assert!(cyclic(ranges(&h)));
        // Seen before it was called.
        h[0].call = 50;
        h.truncate(3);
        assert_eq!(ranges(&h[..1]), Ok(()));
        assert!(cyclic(ranges(&h)));
    }

    /// A transaction that never came back, with a condition on a version
    /// already replaced: it must have aborted, unless its write is seen.
    // spec: R-API-5, R-VER-3
    #[test]
    fn what_an_unknown_outcome_read_counts_once_it_is_seen() {
        let lost = Access {
            id: 3,
            call: 30,
            reads: vec![(X, Some((1, 1)))],
            writes: vec![(Y, None)],
            ..Access::default()
        };
        let mut h = vec![
            write(1, 10, 11, &[(X, 1)]),
            write(2, 20, 21, &[(X, 2)]),
            lost,
        ];
        assert_eq!(ranges(&h), Ok(()));
        h.push(read(4, 40, 41, &[(Y, Some((1, 3)))]));
        assert!(cyclic(ranges(&h)));
    }

    /// Values from nowhere, and versions given out twice.
    // spec: R-DATA-2, R-VER-3
    #[test]
    fn values_and_versions_must_match_their_writes() {
        let w = write(1, 10, 11, &[(X, 1)]);
        let unwritten = |r| matches!(r, Err(Violation::Unwritten { .. }));
        for (key, seen) in [(X, (1, 9)), (X, (2, 1)), (Y, (1, 1))] {
            let h = [w.clone(), read(2, 20, 21, &[(key, Some(seen))])];
            assert!(unwritten(ranges(&h)), "{key:?} {seen:?}");
        }
        let h = [w, write(2, 20, 21, &[(X, 1)])];
        assert!(matches!(ranges(&h), Err(Violation::SameVersion { .. })));
    }
}
