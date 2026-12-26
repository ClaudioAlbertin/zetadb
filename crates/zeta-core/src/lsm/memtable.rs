//! The in-memory write buffer: every version of every key written since the
//! last freeze, tagged with the commit sequence number that wrote it, so a
//! reader sees exactly the commits up to its snapshot. It is a skiplist
//! that takes no lock: commits of different keys fill it at once, while
//! readers read it (E-0296).

use std::borrow::Borrow;
use std::cmp::Ordering as Order;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::{Bytes, BytesMut};
use crossbeam_epoch::{self as epoch, Guard};
use crossbeam_skiplist::base::{self, SkipList};

/// A value, or `None` for a deletion (a tombstone).
pub type Slot = Option<Vec<u8>>;
/// One entry as sources yield it: a key, its version's commit timestamp,
/// and its value or tombstone.
pub type Entry = (Vec<u8>, u64, Slot);

/// Rough memory per entry in the list besides its key and value: the node's
/// [`Key`] (64 bytes) and [`Value`] (40), its header and padding (16), two
/// links on average (16), and what the allocator rounds up.
const OVERHEAD: usize = 144;

/// How many versions of one key a scan steps over on its way to the next
/// key before it searches for that instead: a step is cheaper than a search, but a key may
/// have any number of versions.
const STEPS: usize = 8;

/// Writers copy keys and values into chunks of this size, and memtables
/// hold them as slices of those chunks, so that a write does not allocate
/// each key and value (E-0065).
const CHUNK: usize = 1 << 20;

/// A key or value at least this large gets an allocation of its own, so
/// that it never makes a writer abandon most of a chunk.
const OWN: usize = CHUNK / 8;

/// The chunk a writer copies into, and the memory its copies have taken
/// that no memtable has counted yet.
#[derive(Default)]
pub struct Chunk {
    buf: BytesMut,
    used: usize,
}

impl Chunk {
    /// Copy `b` and return it as a slice of the chunk. Everything copied
    /// counts, including what is later replaced within the same commit or
    /// belongs to an aborted one: a slice keeps its whole chunk alive.
    pub fn copy(&mut self, b: &[u8]) -> Bytes {
        if b.len() >= OWN {
            self.used += b.len();
            return Bytes::copy_from_slice(b);
        }
        let free = self.buf.capacity() - self.buf.len();
        if free < b.len() {
            // The rest of this chunk is never used.
            self.used += free;
            self.buf = BytesMut::with_capacity(CHUNK);
        }
        self.used += b.len();
        self.buf.extend_from_slice(b);
        self.buf.split().freeze()
    }
}

/// A version's commit timestamp (MVCC, R-STOR-4) and its value or tombstone.
type Value = (u64, Option<Bytes>);

/// A version's place in the list: by key, then newest first. The key's
/// first 16 bytes are held inline as a big-endian integer (zero-padded),
/// beside the key itself. Ordering by the head and then by the whole key is
/// the bytes' own order, and most comparisons in the list end at the head,
/// without reading the key's bytes, which live elsewhere in memory (E-0100).
struct Key {
    head: u128,
    bytes: Bytes,
    /// The sequence number of the commit that wrote the version.
    seq: u64,
}

pub(super) fn head(b: &[u8]) -> u128 {
    let mut a = [0u8; 16];
    let n = b.len().min(16);
    a[..n].copy_from_slice(&b[..n]);
    u128::from_be_bytes(a)
}

/// A place in the list as it compares them: a stored [`Key`], or a
/// [`Probe`] made from a borrowed slice, so that lookups need no copy of
/// the key.
trait View {
    fn parts(&self) -> (u128, &[u8], u64);
}

impl View for Key {
    fn parts(&self) -> (u128, &[u8], u64) {
        (self.head, &self.bytes, self.seq)
    }
}

/// The place of the version of `bytes` that commit `seq` wrote, or would
/// have: at or after it come the versions a reader at `seq` may see.
struct Probe<'a> {
    head: u128,
    bytes: &'a [u8],
    seq: u64,
}

/// Commits count from more than 0, and never get as far as `u64::MAX`, so these
/// come after and before every version of a key.
const OLDEST: u64 = 0;
const NEWEST: u64 = u64::MAX;

impl<'a> Probe<'a> {
    fn new(bytes: &'a [u8], seq: u64) -> Probe<'a> {
        Probe {
            head: head(bytes),
            bytes,
            seq,
        }
    }
}

impl View for Probe<'_> {
    fn parts(&self) -> (u128, &[u8], u64) {
        (self.head, self.bytes, self.seq)
    }
}

/// Heads that differ order the keys as their bytes do: they differ at a
/// byte both keys have, or where one key has ended (a padding zero) and
/// the other has a non-zero byte after an equal prefix. Equal heads fall
/// back to the whole keys.
fn compare(a: (u128, &[u8], u64), b: (u128, &[u8], u64)) -> Order {
    a.0.cmp(&b.0)
        .then_with(|| a.1.cmp(b.1))
        .then_with(|| b.2.cmp(&a.2))
}

impl Ord for dyn View + '_ {
    fn cmp(&self, other: &Self) -> Order {
        compare(self.parts(), other.parts())
    }
}

impl PartialOrd for dyn View + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<Order> {
        Some(self.cmp(other))
    }
}

impl PartialEq for dyn View + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Order::Equal
    }
}

impl Eq for dyn View + '_ {}

impl Ord for Key {
    fn cmp(&self, other: &Self) -> Order {
        compare(self.parts(), other.parts())
    }
}

impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Order> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Order::Equal
    }
}

impl Eq for Key {}

impl<'a> Borrow<dyn View + 'a> for Key {
    fn borrow(&self) -> &(dyn View + 'a) {
        self
    }
}

/// A version in the list.
type Node<'g> = base::Entry<'g, 'g, Key, Value>;

pub struct Memtable {
    /// Nothing is ever removed from it, so its nodes are freed only with
    /// the memtable, and the epochs the crate frees removed ones by have
    /// nothing to do. The heights of its nodes come from a generator that
    /// starts the same in every list (R-EXEC-3).
    list: SkipList<Key, Value>,
    bytes: AtomicUsize,
    /// A filter over the hashes ([`super::run::hash`]) of the keys
    /// written: two bits in one word per key. Most lookups are of keys a
    /// memtable does not hold, and the filter answers them without a
    /// search (E-0169).
    filter: Box<[AtomicU64]>,
}

impl Memtable {
    #[cfg(test)]
    pub fn new() -> Memtable {
        Memtable::sized(1 << 20)
    }

    /// A memtable that will hold about `bytes`: its filter gets a bit per
    /// 16 bytes, and an entry counts at least [`OVERHEAD`] bytes, so 9 or
    /// more bits per key (about 4% false positives).
    pub fn sized(bytes: usize) -> Memtable {
        Memtable {
            list: SkipList::new(epoch::default_collector().clone()),
            bytes: AtomicUsize::new(0),
            filter: (0..(bytes / 16 / 64).max(64))
                .map(|_| AtomicU64::new(0))
                .collect(),
        }
    }

    /// The filter word and bits for a key's hash.
    fn filter_bits(&self, h: u64) -> (usize, u64) {
        let w = (h % self.filter.len() as u64) as usize;
        (w, (1u64 << (h >> 58)) | (1u64 << ((h >> 52) & 63)))
    }

    /// Estimated memory in use.
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.bytes() == 0
    }

    /// Add one commit's writes, all at sequence number `seq` and commit
    /// timestamp `ts`, but for the keys `ts_of` gives a timestamp of their
    /// own (no higher). They are slices of `chunk`, kept as they are, and
    /// the memory the chunk has taken since it was last applied counts
    /// towards this memtable.
    ///
    /// Several commits may be added at once if they share no key. Nobody
    /// sees any of this until the caller publishes `seq`, with release
    /// ordering.
    pub fn apply(
        &self,
        seq: u64,
        ts: u64,
        writes: BTreeMap<Bytes, Option<Bytes>>,
        ts_of: &BTreeMap<Bytes, u64>,
        chunk: &mut Chunk,
    ) {
        let added = std::mem::take(&mut chunk.used) + writes.len() * OVERHEAD;
        let guard = &epoch::pin();
        for (k, v) in writes {
            let t = match ts_of.get(&k) {
                Some(t) => {
                    assert!(*t <= ts, "a write's timestamp is at most its commit's");
                    *t
                }
                None => ts,
            };
            let (w, bits) = self.filter_bits(super::run::hash(&k));
            // Before the commit's sequence number is published (with
            // release ordering), so a reader that sees the commit sees
            // the bits.
            self.filter[w].fetch_or(bits, Ordering::Relaxed);
            let key = Key {
                head: head(&k),
                bytes: k,
                seq,
            };
            let new = self.list.insert(key, (t, v), guard);
            if let Some(older) = new.next(guard) {
                assert!(
                    older.key().bytes != new.key().bytes || older.value().0 <= t,
                    "a key's timestamps never fall"
                );
                older.release(guard);
            }
            new.release(guard);
        }
        self.bytes.fetch_add(added, Ordering::Relaxed);
    }

    /// `f` of the newest version of `key` visible at `seq` with a
    /// timestamp at or below `ts`, and of its timestamp, read in place
    /// (`None` for a tombstone); `None` if this memtable has
    /// no such version.
    pub fn get_with<R>(
        &self,
        key: &[u8],
        h: u64,
        seq: u64,
        ts: u64,
        f: &mut impl FnMut(u64, Option<&[u8]>) -> R,
    ) -> Option<R> {
        let (w, bits) = self.filter_bits(h);
        if self.filter[w].load(Ordering::Relaxed) & bits != bits {
            return None;
        }
        let guard = &epoch::pin();
        let first = self.seek(key, seq, guard)?;
        let (t, v) = visible(first, key, ts)?.value();
        Some(f(*t, v.as_deref()))
    }

    /// The first version in the list at or after that of `key` by commit
    /// `seq`: the newest a reader at `seq` may see, if it is one of `key`.
    fn seek<'g>(&'g self, key: &[u8], seq: u64, guard: &'g Guard) -> Option<Node<'g>> {
        let probe = Probe::new(key, seq);
        self.list
            .lower_bound::<dyn View>(Bound::Included(&probe), guard)
    }

    /// The last version in the list before every version of `key`: the
    /// oldest of the key before it.
    fn before<'g>(&'g self, key: &[u8], guard: &'g Guard) -> Option<Node<'g>> {
        let probe = Probe::new(key, NEWEST);
        self.list
            .upper_bound::<dyn View>(Bound::Excluded(&probe), guard)
    }

    /// The newest version of the key after `e`'s.
    fn next_key<'g>(&'g self, e: &Node<'g>, guard: &'g Guard) -> Option<Node<'g>> {
        let key = &e.key().bytes;
        let mut next = e.next()?;
        for _ in 0..STEPS {
            if next.key().bytes != *key {
                return Some(next);
            }
            next = next.next()?;
        }
        // No version has this sequence number, so this is past them all.
        self.seek(key, OLDEST, guard)
    }

    /// Up to `max` entries visible at `seq` and `ts` within the bounds, in
    /// order: each key's newest such version, copied out.
    pub fn chunk(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        seq: u64,
        ts: u64,
        max: usize,
    ) -> Vec<Entry> {
        if is_empty(lo, hi) {
            return Vec::new();
        }
        let guard = &epoch::pin();
        let mut out = Vec::new();
        let mut take = |key: &[u8], first: Option<Node<'_>>| {
            if let Some(v) = first.and_then(|n| visible(n, key, ts)) {
                let (t, v) = v.value();
                out.push((key.to_vec(), *t, v.as_deref().map(<[u8]>::to_vec)));
            }
            out.len() < max
        };
        if reverse {
            // At the oldest version of each key.
            let mut at = match hi {
                Bound::Unbounded => self.list.back(guard),
                Bound::Excluded(k) => self.before(k, guard),
                Bound::Included(k) => {
                    let probe = Probe::new(k, OLDEST);
                    self.list
                        .upper_bound::<dyn View>(Bound::Included(&probe), guard)
                }
            };
            while let Some(oldest) = at {
                let key = &oldest.key().bytes;
                if !above(lo, key) {
                    break;
                }
                // Each step back is a search. Most keys have one version.
                let prev = oldest.prev();
                let one = prev.as_ref().is_none_or(|p| p.key().bytes != *key);
                let first = if !one {
                    self.seek(key, seq, guard)
                } else if oldest.key().seq <= seq {
                    Some(oldest.clone())
                } else {
                    None
                };
                if !take(key, first) {
                    break;
                }
                at = if one { prev } else { self.before(key, guard) };
            }
        } else {
            // At the newest version of each key.
            let mut at = match lo {
                Bound::Unbounded => self.list.front(guard),
                Bound::Included(k) => self.seek(k, NEWEST, guard),
                Bound::Excluded(k) => self.seek(k, OLDEST, guard),
            };
            while let Some(newest) = at {
                let key = &newest.key().bytes;
                if !below(hi, key) {
                    break;
                }
                let first = if newest.key().seq <= seq {
                    Some(newest.clone())
                } else {
                    self.seek(key, seq, guard)
                };
                if !take(key, first) {
                    break;
                }
                at = self.next_key(&newest, guard);
            }
        }
        out
    }

    /// Visit, in key order and newest first, the versions of every key a
    /// flush keeps: one per
    /// timestamp, the last written, and of those at or below `horizon`
    /// only the newest (R-STOR-4).
    pub fn for_each_retained(
        &self,
        horizon: u64,
        mut f: impl FnMut(&[u8], u64, Option<&[u8]>) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let guard = &epoch::pin();
        let mut at = self.list.front(guard);
        // The key visited, and the timestamp of its last version kept.
        let mut last: Option<(&Bytes, u64)> = None;
        while let Some(e) = at {
            let (k, (t, v)) = (&e.key().bytes, e.value());
            if !last.is_some_and(|(l, lt)| l == k && (lt == *t || lt <= horizon)) {
                last = Some((k, *t));
                f(k, *t, v.as_deref())?;
            }
            at = e.next();
        }
        Ok(())
    }
}

/// The newest version of `key` with a timestamp at or below `ts`, from
/// `first` on.
fn visible<'g>(first: Node<'g>, key: &[u8], ts: u64) -> Option<Node<'g>> {
    let mut at = first;
    while at.key().bytes == key {
        if at.value().0 <= ts {
            return Some(at);
        }
        at = at.next()?;
    }
    None
}

/// Whether `key` lies on the right side of a lower bound.
fn above(lo: Bound<&[u8]>, key: &[u8]) -> bool {
    match lo {
        Bound::Included(b) => key >= b,
        Bound::Excluded(b) => key > b,
        Bound::Unbounded => true,
    }
}

/// Whether `key` lies on the right side of an upper bound.
fn below(hi: Bound<&[u8]>, key: &[u8]) -> bool {
    match hi {
        Bound::Included(b) => key <= b,
        Bound::Excluded(b) => key < b,
        Bound::Unbounded => true,
    }
}

/// Whether no key lies within the bounds.
pub fn is_empty(lo: Bound<&[u8]>, hi: Bound<&[u8]>) -> bool {
    match (lo, hi) {
        (Bound::Included(a), Bound::Included(b)) => a > b,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Excluded(b))
        | (Bound::Excluded(a), Bound::Included(b)) => a >= b,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Keys whose order the inline head must get right: shared prefixes,
    /// zero bytes (padding looks like them), and lengths around 16.
    fn keys(seed: u64, n: usize) -> Vec<Vec<u8>> {
        let mut x = seed;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        // Half the keys share a prefix of 16 bytes or more, as a keyspace
        // and table prefix does, so their heads are equal and the full
        // comparison decides.
        let prefix: Vec<u8> = (0..20).map(|_| next() as u8).collect();
        (0..n)
            .map(|_| {
                let shared = if next() % 2 == 0 {
                    16 + (next() % 5) as usize
                } else {
                    0
                };
                let len = (next() % 34) as usize;
                let mut k = prefix[..shared].to_vec();
                k.extend((0..len).map(|i| match next() % 4 {
                    0 => 0,
                    1 => i as u8 % 3,
                    _ => next() as u8,
                }));
                k
            })
            .collect()
    }

    // spec: R-DATA-5, R-DATA-6 (keys order as their bytes)
    #[test]
    fn inline_heads_keep_the_bytes_order() {
        for seed in 1..20 {
            let ks = keys(seed, 300);
            let m = Memtable::new();
            let mut chunk = Chunk::default();
            let writes: BTreeMap<Bytes, Option<Bytes>> = ks
                .iter()
                .map(|k| (Bytes::from(k.clone()), Some(Bytes::from(k.clone()))))
                .collect();
            m.apply(1, 0, writes, &BTreeMap::new(), &mut chunk);
            let mut want = ks.clone();
            want.sort();
            want.dedup();
            let mut got = Vec::new();
            m.for_each_retained(0, |k, _, _| {
                got.push(k.to_vec());
                Ok(())
            })
            .unwrap();
            assert_eq!(got, want, "seed {seed}: iteration order");
            for k in keys(seed + 1000, 300).iter().chain(&ks) {
                let present = want.binary_search(k).is_ok();
                let h = super::super::run::hash(k);
                let found = m.get_with(k, h, 1, u64::MAX, &mut |_, v| v.map(<[u8]>::to_vec));
                assert_eq!(found, present.then(|| Some(k.clone())), "seed {seed}: get");
            }
            // Ranges between pairs of keys, both ways.
            for w in ks.windows(2) {
                let (lo, hi) = if w[0] <= w[1] {
                    (&w[0], &w[1])
                } else {
                    (&w[1], &w[0])
                };
                let r = m.chunk(
                    Bound::Included(lo),
                    Bound::Excluded(hi),
                    false,
                    1,
                    u64::MAX,
                    usize::MAX,
                );
                let expect: Vec<&Vec<u8>> = want.iter().filter(|k| *k >= lo && *k < hi).collect();
                assert_eq!(
                    r.iter().map(|(k, _, _)| k).collect::<Vec<_>>(),
                    expect,
                    "seed {seed}: range"
                );
                let r = m.chunk(
                    Bound::Excluded(lo),
                    Bound::Included(hi),
                    true,
                    1,
                    u64::MAX,
                    usize::MAX,
                );
                let mut expect: Vec<&Vec<u8>> =
                    want.iter().filter(|k| *k > lo && *k <= hi).collect();
                expect.reverse();
                assert_eq!(
                    r.iter().map(|(k, _, _)| k).collect::<Vec<_>>(),
                    expect,
                    "seed {seed}: reverse range"
                );
            }
        }
    }

    /// Keys with many versions, more than a reader steps over, beside keys
    /// with few, against a map of every version: reads at each commit and
    /// timestamp, both ways and with bounds, and what a flush keeps.
    // spec: R-STOR-4, R-DATA-6
    #[test]
    fn versions_read_as_a_map_of_them_would() {
        type Model = BTreeMap<Vec<u8>, Vec<(u64, u64, Slot)>>;
        for seed in 1..12u64 {
            let mut rng = crate::rng::SimRng::new(seed);
            let ks = keys(seed, 12);
            let m = Memtable::new();
            let mut chunk = Chunk::default();
            let mut model = Model::new();
            let mut ts = 5;
            let commits = 40u64;
            for seq in 1..=commits {
                ts += rng.range(0, 3);
                let mut writes = BTreeMap::new();
                for (i, k) in ks.iter().enumerate() {
                    // The first keys are written by nearly every commit.
                    if rng.range(0, i as u64 + 2) > 1 {
                        continue;
                    }
                    let v = (rng.range(0, 4) > 0).then(|| seq.to_be_bytes().to_vec());
                    writes.insert(Bytes::from(k.clone()), v.clone().map(Bytes::from));
                    model.entry(k.clone()).or_default().push((seq, ts, v));
                }
                m.apply(seq, ts, writes, &BTreeMap::new(), &mut chunk);
            }
            assert!(model.values().any(|vs| vs.len() > 2 * STEPS), "seed {seed}");
            for _ in 0..400 {
                let seq = rng.range(0, commits + 2);
                let at = if rng.range(0, 2) == 0 {
                    u64::MAX
                } else {
                    rng.range(4, ts + 2)
                };
                let mut bound = || {
                    let k = ks[rng.range(0, ks.len() as u64) as usize].clone();
                    match rng.range(0, 3) {
                        0 => Bound::Unbounded,
                        1 => Bound::Included(k),
                        _ => Bound::Excluded(k),
                    }
                };
                let (lo, hi) = (bound(), bound());
                let (lo, hi) = (
                    lo.as_ref().map(|k| k.as_slice()),
                    hi.as_ref().map(|k| k.as_slice()),
                );
                let newest = |vs: &[(u64, u64, Slot)]| {
                    let v = vs.iter().rev().find(|(s, t, _)| *s <= seq && *t <= at);
                    v.map(|(_, t, v)| (*t, v.clone()))
                };
                let mut want: Vec<Entry> = model
                    .iter()
                    .filter(|(k, _)| above(lo, k) && below(hi, k))
                    .filter_map(|(k, vs)| newest(vs).map(|(t, v)| (k.clone(), t, v)))
                    .collect();
                let ctx = format!("seed {seed}, commit {seq}, timestamp {at}, {lo:?}..{hi:?}");
                let max = rng.range(1, 14) as usize;
                let got = m.chunk(lo, hi, false, seq, at, max);
                assert_eq!(got, want[..max.min(want.len())], "{ctx}");
                want.reverse();
                let got = m.chunk(lo, hi, true, seq, at, max);
                assert_eq!(got, want[..max.min(want.len())], "{ctx}, reverse");
                for k in &ks {
                    let h = super::super::run::hash(k);
                    let got = m.get_with(k, h, seq, at, &mut |t, v| (t, v.map(<[u8]>::to_vec)));
                    let want = model.get(k).and_then(|vs| newest(vs));
                    assert_eq!(got, want, "{ctx}, key {k:?}");
                }
            }
            for horizon in 0..ts + 2 {
                let mut want = Vec::new();
                for (k, vs) in &model {
                    let mut last = None;
                    for (_, t, v) in vs.iter().rev() {
                        if last.is_none_or(|l| l != *t && l > horizon) {
                            last = Some(*t);
                            want.push((k.clone(), *t, v.clone()));
                        }
                    }
                }
                let mut got = Vec::new();
                m.for_each_retained(horizon, |k, t, v| {
                    got.push((k.to_vec(), t, v.map(<[u8]>::to_vec)));
                    Ok(())
                })
                .unwrap();
                assert_eq!(got, want, "seed {seed}, horizon {horizon}");
            }
        }
    }
}
