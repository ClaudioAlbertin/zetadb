//! The in-memory write buffer: every version of every key written since the
//! last freeze, tagged with the commit sequence number that wrote it, so a
//! reader sees exactly the commits up to its snapshot.

use std::borrow::Borrow;
use std::cmp::Ordering as Order;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry as MapEntry;
use std::ops::Bound;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::{Bytes, BytesMut};

/// A value, or `None` for a deletion (a tombstone).
pub type Slot = Option<Vec<u8>>;
/// One entry as sources yield it: a key, its version's commit timestamp,
/// and its value or tombstone.
pub type Entry = (Vec<u8>, u64, Slot);

/// Rough memory per entry in the map besides its key and value: the key's
/// handle and inline head (48 bytes), one inline version (56) and the
/// B-tree nodes' spare room. Measured (E-0291), a new key takes about 170
/// bytes if keys arrive in random order, 215 in ascending or descending
/// order and 250 in the worst order found, and a further version of a key
/// 60 to 100.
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
        assert!(
            last.is_none_or(|(s, t)| s < v.0 && t <= v.1),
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
struct Key {
    head: u128,
    bytes: Bytes,
}

pub(super) fn head(b: &[u8]) -> u128 {
    let mut a = [0u8; 16];
    let n = b.len().min(16);
    a[..n].copy_from_slice(&b[..n]);
    u128::from_be_bytes(a)
}

impl Key {
    fn new(bytes: Bytes) -> Key {
        Key {
            head: head(&bytes),
            bytes,
        }
    }
}

/// A key as the map compares it: a stored [`Key`], or a [`Probe`] made
/// from a borrowed slice, so that lookups need no copy of the key.
trait View {
    fn parts(&self) -> (u128, &[u8]);
}

impl View for Key {
    fn parts(&self) -> (u128, &[u8]) {
        (self.head, &self.bytes)
    }
}

struct Probe<'a> {
    head: u128,
    bytes: &'a [u8],
}

impl<'a> Probe<'a> {
    fn new(bytes: &'a [u8]) -> Probe<'a> {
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

#[derive(Default)]
struct Inner {
    map: BTreeMap<Key, Versions>,
}

pub struct Memtable {
    inner: RwLock<Inner>,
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
            inner: RwLock::default(),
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

    fn read(&self) -> std::sync::RwLockReadGuard<'_, Inner> {
        // Invariant: no code panics while holding this lock.
        self.inner.read().expect("memtable lock poisoned")
    }

    /// Add one commit's writes, all at sequence number `seq` and commit
    /// timestamp `ts`, but for the keys `ts_of` gives a timestamp of their
    /// own (no higher). They are slices of `chunk`, kept as they are, and
    /// the memory the chunk has taken since it was last applied counts
    /// towards this memtable.
    pub fn apply(
        &self,
        seq: u64,
        ts: u64,
        writes: BTreeMap<Bytes, Option<Bytes>>,
        ts_of: &BTreeMap<Bytes, u64>,
        chunk: &mut Chunk,
    ) {
        let added = std::mem::take(&mut chunk.used) + writes.len() * OVERHEAD;
        let mut inner = self.inner.write().expect("memtable lock poisoned");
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
            match inner.map.entry(Key::new(k)) {
                MapEntry::Occupied(e) => e.into_mut().push((seq, t, v)),
                MapEntry::Vacant(e) => {
                    e.insert(Versions::One((seq, t, v)));
                }
            }
        }
        self.bytes.fetch_add(added, Ordering::Relaxed);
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
        let inner = self.read();
        let probe = Probe::new(key);
        let (_, t, v) = inner
            .map
            .get(&probe as &dyn View)?
            .as_slice()
            .iter()
            .rev()
            .find(|(s, t, _)| *s <= seq && *t <= ts)?;
        Some(f(*t, v.as_deref()))
    }

    /// Up to `max` entries visible at `seq` and `ts` within the bounds, in
    /// order: each key's newest such version. Copies them out, so no lock
    /// is held while the caller works.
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
        let inner = self.read();
        let (lo, hi) = (lo.map(Probe::new), hi.map(Probe::new));
        let range = inner.map.range::<dyn View, _>((
            lo.as_ref().map(|p| p as &dyn View),
            hi.as_ref().map(|p| p as &dyn View),
        ));
        let pick = |(k, vs): (&Key, &Versions)| {
            visible(vs, seq, ts).map(|(t, v)| (k.bytes.to_vec(), t, v))
        };
        if reverse {
            range.rev().filter_map(pick).take(max).collect()
        } else {
            range.filter_map(pick).take(max).collect()
        }
    }

    /// Visit, in key order and newest first, the versions of every key a
    /// flush keeps (once frozen: no writer then waits on the lock): one per
    /// timestamp, the last written, and of those at or below `horizon`
    /// only the newest (R-STOR-4).
    pub fn for_each_retained(
        &self,
        horizon: u64,
        mut f: impl FnMut(&[u8], u64, Option<&[u8]>) -> crate::Result<()>,
    ) -> crate::Result<()> {
        for (k, vs) in self.read().map.iter() {
            let mut last = None;
            for (_, t, v) in vs.as_slice().iter().rev() {
                if last.is_some_and(|l| l == *t || l <= horizon) {
                    continue;
                }
                last = Some(*t);
                f(&k.bytes, *t, v.as_deref())?;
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

fn visible(versions: &Versions, seq: u64, ts: u64) -> Option<(u64, Slot)> {
    versions
        .as_slice()
        .iter()
        .rev()
        .find(|(s, t, _)| *s <= seq && *t <= ts)
        .map(|(_, t, v)| (*t, v.as_deref().map(<[u8]>::to_vec)))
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
}
