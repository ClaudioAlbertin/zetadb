//! The in-memory write buffer: every version of every key written since the
//! last freeze, tagged with the commit sequence number that wrote it, so a
//! reader sees exactly the commits up to its snapshot.
//!
//! Groups that share an engine write at once, each into parts of the memtable
//! that are its own. A storage key starts with the number of a group or of a
//! shard, which has a part, so the parts in order hold the keys in order. A part is several trees, and a key's hash says
//! which it is in, so that several cores can write one group's changes at once
//! (E-0307). The memtable is one to everybody else: it is read in the order of
//! the keys, and it freezes and is flushed as a whole.

use std::borrow::Borrow;
use std::cmp::Ordering as Order;
use std::collections::btree_map::Entry as MapEntry;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bytes::{Bytes, BytesMut};

use super::view::Written;

/// A value, or `None` for a deletion (a tombstone).
pub type Slot = Option<Bytes>;
/// One entry as sources yield it: a key, its version's commit timestamp,
/// and its value or tombstone. Key and value share the memtable's memory.
pub type Entry = (Bytes, u64, Slot);

/// Rough memory per entry in the map besides its key and value: the key's
/// handle and inline head (48 bytes), one inline version (48) and the
/// B-tree nodes' spare room.
const OVERHEAD: usize = 144;

/// Writers copy keys and values into chunks of this size, and memtables
/// hold them as slices of those chunks: a write allocates nothing per key
/// or value, and freeing a flushed memtable frees a few chunks instead of
/// every key and value (E-0065).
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

    /// Count `bytes` that the commit takes over from elsewhere.
    pub fn count(&mut self, bytes: usize) {
        self.used += bytes;
    }
}

/// A version: the commit's sequence number, its commit timestamp (MVCC,
/// R-STOR-4) and its value or tombstone.
type Version = (u64, u64, Option<Bytes>);

/// A key's versions, oldest first. Most keys have one, held inline.
enum Versions {
    One(Version),
    Many(Vec<Version>),
}

impl Versions {
    fn push(&mut self, v: Version) {
        let last = self.as_slice().last().map(|(s, t, _)| (*s, *t));
        // One commit may write several, each at a timestamp of its own.
        assert!(
            last.is_none_or(|(s, t)| (s < v.0 && t <= v.1) || (s == v.0 && t < v.1)),
            "a key's sequence numbers increase, and its timestamps never fall"
        );
        match self {
            Versions::One(first) => {
                let first = (first.0, first.1, first.2.take());
                *self = Versions::Many(vec![first, v]);
            }
            Versions::Many(vs) => vs.push(v),
        }
    }

    fn as_slice(&self) -> &[Version] {
        match self {
            Versions::One(v) => std::slice::from_ref(v),
            Versions::Many(vs) => vs,
        }
    }
}

/// A key in the map: its first 16 bytes held inline as a big-endian
/// integer (zero-padded), beside the key itself. Ordering by the head and
/// then by the whole key is the bytes' own order, and most comparisons in
/// the tree end at the head, without reading the key's bytes, which live
/// elsewhere in memory (E-0100).
#[derive(Clone)]
pub(super) struct Key {
    head: u128,
    pub(super) bytes: Bytes,
}

pub(super) fn head(b: &[u8]) -> u128 {
    let mut a = [0u8; 16];
    let n = b.len().min(16);
    a[..n].copy_from_slice(&b[..n]);
    u128::from_be_bytes(a)
}

impl Key {
    pub(super) fn new(bytes: Bytes) -> Key {
        Key {
            head: head(&bytes),
            bytes,
        }
    }
}

/// A key as the map compares it: a stored [`Key`], or a [`Probe`] made
/// from a borrowed slice, so that lookups need no copy of the key.
pub(super) trait View {
    fn parts(&self) -> (u128, &[u8]);
}

impl View for Key {
    fn parts(&self) -> (u128, &[u8]) {
        (self.head, &self.bytes)
    }
}

pub(super) struct Probe<'a> {
    head: u128,
    bytes: &'a [u8],
}

impl<'a> Probe<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Probe<'a> {
        Probe {
            head: head(bytes),
            bytes,
        }
    }
}

impl View for Probe<'_> {
    fn parts(&self) -> (u128, &[u8]) {
        (self.head, self.bytes)
    }
}

/// Heads that differ order the keys as their bytes do: they differ at a
/// byte both keys have, or where one key has ended (a padding zero) and
/// the other has a non-zero byte after an equal prefix. Equal heads fall
/// back to the whole keys.
fn compare(a: (u128, &[u8]), b: (u128, &[u8])) -> Order {
    a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1))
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

/// How many trees a part has: E-0307 saw little gain beyond four, and every
/// scan looks into each.
pub(super) const TREES: usize = 4;

type Tree = BTreeMap<Key, Versions>;

/// What a writer has so far.
pub(super) type Pending = BTreeMap<Key, Written>;

/// The keys under one number ([`crate::layout`]), those of a shard or a
/// group's own, in trees by their hash.
#[derive(Default)]
struct Part {
    trees: [RwLock<Tree>; TREES],
}

impl Part {
    fn read(&self) -> [RwLockReadGuard<'_, Tree>; TREES] {
        // Invariant: no code panics while holding one of these locks.
        let all = self.trees.each_ref().map(RwLock::read);
        all.map(|t| t.expect("memtable lock poisoned"))
    }
}

/// The tree that a key with this hash is in. The filter uses the highest and
/// the lowest bits.
fn tree_of(h: u64) -> usize {
    (h >> 32) as usize % TREES
}

/// The entries of a part's trees in the order of their keys, or in reverse.
struct Merged<'a, I: Iterator<Item = (&'a Key, &'a Versions)>> {
    trees: [(I, Option<(&'a Key, &'a Versions)>); TREES],
    reverse: bool,
}

impl<'a, I: Iterator<Item = (&'a Key, &'a Versions)>> Merged<'a, I> {
    fn new(trees: [I; TREES], reverse: bool) -> Self {
        let trees = trees.map(|mut t| {
            let first = t.next();
            (t, first)
        });
        Merged { trees, reverse }
    }
}

impl<'a, I: Iterator<Item = (&'a Key, &'a Versions)>> Iterator for Merged<'a, I> {
    type Item = (&'a Key, &'a Versions);

    fn next(&mut self) -> Option<Self::Item> {
        let mut first: Option<(usize, &Key)> = None;
        for (i, (_, e)) in self.trees.iter().enumerate() {
            let Some((k, _)) = e else { continue };
            // No two are equal: a key is in one tree.
            if first.is_none_or(|(_, f)| (*k < f) != self.reverse) {
                first = Some((i, k));
            }
        }
        let (rest, e) = &mut self.trees[first?.0];
        std::mem::replace(e, rest.next())
    }
}

/// A version to add, with its key's hash.
struct Write {
    h: u64,
    key: Key,
    ts: u64,
    value: Option<Bytes>,
}

/// What one writer wrote at timestamps of its own, by tree, and the memory
/// its chunk has taken for it.
pub struct Sorted {
    trees: [Vec<Write>; TREES],
    /// What readers have to see all of or nothing.
    pub(super) at_once: Pending,
    used: usize,
}

impl Sorted {
    /// `writes`: a key's versions in the order of their timestamps. Deletions
    /// at one of the times in `past` are to be seen at once: somebody may be
    /// reading there. Not one of a key that was written before it here, at a
    /// time when nobody reads yet, nor from there on.
    pub(super) fn new(
        writes: impl Iterator<Item = (Key, Written)>,
        past: &BTreeSet<u64>,
        chunk: &mut Chunk,
    ) -> Sorted {
        let mut trees: [Vec<Write>; TREES] = Default::default();
        let mut at_once = BTreeMap::new();
        let mut later = crate::map::Set::default();
        for (key, w) in writes {
            if !past.is_empty() {
                let gone = w.value.is_none() && w.ts.is_some_and(|ts| past.contains(&ts));
                if gone && !later.contains(&key.bytes) && !at_once.contains_key(&key) {
                    at_once.insert(key, w);
                    continue;
                }
                later.insert(key.bytes.clone());
            }
            let h = super::run::hash(&key.bytes);
            trees[tree_of(h)].push(Write {
                h,
                key,
                // Invariant: such a writer gives each write a timestamp.
                ts: w.ts.expect("written at a timestamp"),
                value: w.value,
            });
        }
        let used = std::mem::take(&mut chunk.used);
        Sorted {
            trees,
            at_once,
            used,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.trees.iter().all(Vec::is_empty)
    }
}

/// What several writers have for one tree of each part.
pub struct ForTree(Vec<Vec<Write>>);

impl ForTree {
    pub fn of(all: Vec<Sorted>) -> [ForTree; TREES] {
        let mut trees = [(); TREES].map(|()| ForTree(Vec::with_capacity(all.len())));
        for s in all {
            for (tree, writes) in trees.iter_mut().zip(s.trees) {
                tree.0.push(writes);
            }
        }
        trees
    }
}

/// The number of a key's part. Parts are in the order of their keys.
fn part_of(key: &[u8]) -> u32 {
    let at = |i| key.get(i).copied().unwrap_or(0);
    u32::from_be_bytes([at(0), at(1), at(2), at(3)])
}

/// One for each value of a byte, made when first needed.
type Slots<T> = Box<[OnceLock<T>]>;

fn slots<T>() -> Slots<T> {
    (0..256).map(|_| OnceLock::new()).collect()
}

/// Those of `slots` that exist and have a number from `lo` to `hi`, in order,
/// with the first number of each. The numbers in `slots` start at `at`, `1 <<
/// shift` in each, and some are from `lo` to `hi`.
fn some<T>(
    slots: &Slots<T>,
    (at, shift): (u32, u32),
    (lo, hi): (u32, u32),
) -> impl DoubleEndedIterator<Item = (u32, &T)> {
    let first = (lo.max(at) - at) >> shift;
    let last = ((hi - at) >> shift).min(255);
    (first..=last).filter_map(move |i| Some((at | i << shift, slots[i as usize].get()?)))
}

pub struct Memtable {
    /// By the four bytes of their number.
    parts: Slots<Slots<Slots<Slots<Part>>>>,
    bytes: AtomicUsize,
    /// A filter over the hashes ([`super::run::hash`]) of the keys
    /// written: two bits in one word per key. Most lookups are of keys a
    /// memtable does not hold, and the filter answers them without the lock
    /// or the tree (E-0169).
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
            parts: slots(),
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

    fn part(&self, n: u32) -> Option<&Part> {
        let [a, b, c, d] = n.to_be_bytes().map(usize::from);
        self.parts[a].get()?[b].get()?[c].get()?[d].get()
    }

    /// The parts from `lo` to `hi` that exist, in order.
    fn parts(&self, lo: u32, hi: u32) -> impl DoubleEndedIterator<Item = &Part> {
        let of = (lo, hi);
        some(&self.parts, (0, 24), of)
            .flat_map(move |(at, s)| some(s, (at, 16), of))
            .flat_map(move |(at, s)| some(s, (at, 8), of))
            .flat_map(move |(at, s)| some(s, (at, 0), of))
            .map(|(_, part)| part)
    }

    fn lock(&self, n: u32, tree: usize) -> RwLockWriteGuard<'_, Tree> {
        let [a, b, c, d] = n.to_be_bytes().map(usize::from);
        let part = self.parts[a].get_or_init(slots)[b].get_or_init(slots)[c].get_or_init(slots)[d]
            .get_or_init(Part::default);
        // Invariant: no code panics while holding this lock.
        part.trees[tree].write().expect("memtable lock poisoned")
    }

    fn note(&self, h: u64) {
        let (w, bits) = self.filter_bits(h);
        self.filter[w].fetch_or(bits, Ordering::Relaxed);
    }

    /// Add one commit's writes, all at the sequence number after `last` and
    /// at commit timestamp `ts`, but for those with a timestamp of their
    /// own (no higher). They are slices of `chunk`, kept as they are, and
    /// the memory the chunk has taken since it was last applied counts
    /// towards this memtable.
    ///
    /// Commits to different parts go on at once. Each takes its sequence
    /// number once it holds its trees' locks and the filter has its keys, so
    /// a reader that sees the number finds all of the commit: it waits for
    /// the lock until everything is there.
    pub(super) fn apply(&self, last: &AtomicU64, ts: u64, writes: Pending, chunk: &mut Chunk) {
        let added = std::mem::take(&mut chunk.used) + writes.len() * OVERHEAD;
        let mut at = Vec::with_capacity(writes.len());
        for k in writes.keys() {
            let h = super::run::hash(&k.bytes);
            self.note(h);
            at.push((part_of(&k.bytes), tree_of(h)));
        }
        // All in one order, so that commits never wait in a circle.
        let mut trees = at.clone();
        trees.sort_unstable();
        trees.dedup();
        let mut trees: Vec<_> = trees
            .into_iter()
            .map(|t| (t, self.lock(t.0, t.1)))
            .collect();
        let seq = last.fetch_add(1, Ordering::AcqRel) + 1;
        for ((k, w), at) in writes.into_iter().zip(at) {
            let t = w.ts.unwrap_or(ts);
            assert!(t <= ts, "a write's timestamp is at most its commit's");
            // Invariant: the locks are those of all the keys.
            let i = trees
                .binary_search_by_key(&at, |(t, _)| *t)
                .expect("locked");
            add(&mut trees[i].1, k, (seq, t, w.value));
        }
        self.bytes.fetch_add(added, Ordering::Relaxed);
    }

    /// Add what several writers have for one tree, as part of the commit
    /// `seq`. No two have the same key. Readers may see some of the commit
    /// before all of it is there, so nobody may read at the timestamps in it
    /// until then.
    pub fn apply_tree(&self, seq: u64, tree: usize, all: ForTree) {
        let mut added = 0;
        let mut locked: Option<(u32, RwLockWriteGuard<'_, Tree>)> = None;
        for w in all.0.into_iter().flatten() {
            self.note(w.h);
            added += OVERHEAD;
            let n = part_of(&w.key.bytes);
            if locked.as_ref().is_none_or(|(m, _)| *m != n) {
                // The one before goes first: a writer holds one at a time.
                locked = None;
            }
            let (_, map) = locked.get_or_insert_with(|| (n, self.lock(n, tree)));
            add(map, w.key, (seq, w.ts, w.value));
        }
        self.bytes.fetch_add(added, Ordering::Relaxed);
    }

    /// The memory that those writes have taken besides what each entry does.
    pub fn count(&self, all: &[Sorted]) {
        let used = all.iter().map(|s| s.used).sum();
        self.bytes.fetch_add(used, Ordering::Relaxed);
    }

    /// `f` of the newest version of `key` visible at `seq` with a
    /// timestamp at or below `ts`, and of its timestamp, read in place
    /// under the lock (`None` for a tombstone); `None` if this memtable has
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
        let tree = &self.part(part_of(key))?.trees[tree_of(h)];
        // Invariant: no code panics while holding this lock.
        let map = tree.read().expect("memtable lock poisoned");
        let probe = Probe::new(key);
        let (_, t, v) = map
            .get(&probe as &dyn View)?
            .as_slice()
            .iter()
            .rev()
            .find(|(s, t, _)| *s <= seq && *t <= ts)?;
        Some(f(*t, v.as_deref()))
    }

    /// Up to `max` entries visible at `seq` and `ts` within the bounds, in
    /// order: each key's newest such version. No lock is held while the
    /// caller works with them.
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
        let part = |b: Bound<&[u8]>, open| match b {
            Bound::Included(k) | Bound::Excluded(k) => part_of(k),
            Bound::Unbounded => open,
        };
        let parts = self.parts(part(lo, 0), part(hi, u32::MAX));
        let (lo, hi) = (lo.map(Probe::new), hi.map(Probe::new));
        let mut found = Vec::new();
        let mut visit = |part: &Part| {
            let trees = part.read();
            let ranges = trees.each_ref().map(|t| {
                t.range::<dyn View, _>((
                    lo.as_ref().map(|p| p as &dyn View),
                    hi.as_ref().map(|p| p as &dyn View),
                ))
            });
            let pick = |(k, vs): (&Key, &Versions)| {
                visible(vs, seq, ts).map(|(t, v)| (k.bytes.clone(), t, v))
            };
            let left = max - found.len();
            if reverse {
                let all = Merged::new(ranges.map(Iterator::rev), true);
                found.extend(all.filter_map(pick).take(left));
            } else {
                let all = Merged::new(ranges, false);
                found.extend(all.filter_map(pick).take(left));
            }
            found.len() < max
        };
        if reverse {
            parts.rev().all(&mut visit);
        } else {
            let mut parts = parts;
            parts.all(&mut visit);
        }
        found
    }

    /// Visit, in key order and newest first, the versions of every key a
    /// flush keeps (once frozen: no writer then waits on the lock): one per
    /// timestamp, the last written, and of those at or below the
    /// `horizon` of the key only the newest (R-STOR-4).
    pub fn for_each_retained(
        &self,
        horizon: impl Fn(&[u8]) -> u64,
        mut f: impl FnMut(&[u8], u64, Option<&[u8]>) -> crate::Result<()>,
    ) -> crate::Result<()> {
        for part in self.parts(0, u32::MAX) {
            let trees = part.read();
            for (k, vs) in Merged::new(trees.each_ref().map(|t| t.iter()), false) {
                let mut last = None;
                let horizon = horizon(&k.bytes);
                for (_, t, v) in vs.as_slice().iter().rev() {
                    if last.is_some_and(|l| l == *t || l <= horizon) {
                        continue;
                    }
                    last = Some(*t);
                    f(&k.bytes, *t, v.as_deref())?;
                }
            }
        }
        Ok(())
    }
}

/// Whether no key lies within the bounds. `BTreeMap::range` panics on such
/// bounds instead.
pub fn is_empty(lo: Bound<&[u8]>, hi: Bound<&[u8]>) -> bool {
    match (lo, hi) {
        (Bound::Included(a), Bound::Included(b)) => a > b,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Excluded(b))
        | (Bound::Excluded(a), Bound::Included(b)) => a >= b,
        _ => false,
    }
}

fn add(map: &mut Tree, key: Key, v: Version) {
    match map.entry(key) {
        MapEntry::Occupied(e) => e.into_mut().push(v),
        MapEntry::Vacant(e) => {
            e.insert(Versions::One(v));
        }
    }
}

fn visible(versions: &Versions, seq: u64, ts: u64) -> Option<(u64, Slot)> {
    versions
        .as_slice()
        .iter()
        .rev()
        .find(|(s, t, _)| *s <= seq && *t <= ts)
        .map(|(_, t, v)| (*t, v.clone()))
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
            let write = |k: &Vec<u8>| Written {
                value: Some(Bytes::from(k.clone())),
                ts: None,
            };
            let writes = ks.iter().map(|k| (Key::new(k.clone().into()), write(k)));
            m.apply(&AtomicU64::new(0), 0, writes.collect(), &mut chunk);
            let mut want = ks.clone();
            want.sort();
            want.dedup();
            let mut got = Vec::new();
            m.for_each_retained(
                |_| 0,
                |k, _, _| {
                    got.push(k.to_vec());
                    Ok(())
                },
            )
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
}
