//! The in-memory write buffer: every version of every key written since the
//! last freeze, tagged with the commit sequence number that wrote it, so a
//! reader sees exactly the commits up to its snapshot.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::RwLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::{Bytes, BytesMut};

/// A value, or `None` for a deletion (a tombstone).
pub type Slot = Option<Vec<u8>>;
/// One entry as sources yield it: a key and its value or tombstone.
pub type Entry = (Vec<u8>, Slot);

/// Rough per-entry overhead in the map, for the size estimate.
const OVERHEAD: usize = 48;

/// Writers copy keys and values into chunks of this size, and memtables
/// hold them as slices of those chunks: a write allocates nothing per key
/// or value, and freeing a flushed memtable frees a few chunks instead of
/// every key and value (E-0065). A larger key or value gets a chunk of its
/// own.
const CHUNK: usize = 1 << 20;

/// Copy `b` into what is left of `chunk`, starting a new chunk when it does
/// not fit, and return it as a slice of the chunk.
pub fn copy(chunk: &mut BytesMut, b: &[u8]) -> Bytes {
    if chunk.capacity() - chunk.len() < b.len() {
        *chunk = BytesMut::with_capacity(CHUNK.max(b.len()));
    }
    chunk.extend_from_slice(b);
    chunk.split().freeze()
}

/// A version: the commit's sequence number and its value or tombstone.
type Version = (u64, Option<Bytes>);

/// A key's versions, oldest first. Most keys have one, held inline.
enum Versions {
    One(Version),
    Many(Vec<Version>),
}

impl Versions {
    fn push(&mut self, v: Version) {
        let last = self.as_slice().last().map(|(s, _)| *s);
        assert!(last.is_none_or(|s| s < v.0), "sequence numbers increase");
        match self {
            Versions::One(first) => {
                let first = (first.0, first.1.take());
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

#[derive(Default)]
struct Inner {
    map: BTreeMap<Bytes, Versions>,
}

#[derive(Default)]
pub struct Memtable {
    inner: RwLock<Inner>,
    bytes: AtomicUsize,
}

impl Memtable {
    pub fn new() -> Memtable {
        Memtable::default()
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

    /// Add one commit's writes, all at sequence number `seq`. They are
    /// slices of a writer's chunk ([`copy`]), kept as they are.
    pub fn apply(&self, seq: u64, writes: BTreeMap<Bytes, Option<Bytes>>) {
        let mut added = 0;
        let mut inner = self.inner.write().expect("memtable lock poisoned");
        for (k, v) in writes {
            added += k.len() + v.as_ref().map_or(0, Bytes::len) + OVERHEAD;
            if let Some(versions) = inner.map.get_mut(&k) {
                versions.push((seq, v));
            } else {
                inner.map.insert(k, Versions::One((seq, v)));
            }
        }
        self.bytes.fetch_add(added, Ordering::Relaxed);
    }

    /// The newest version of `key` visible at `seq`: `None` if this
    /// memtable has none, `Some(None)` for a tombstone.
    pub fn get(&self, key: &[u8], seq: u64) -> Option<Slot> {
        let inner = self.read();
        visible(inner.map.get(key)?, seq)
    }

    /// Up to `max` entries visible at `seq` within the bounds, in order.
    /// Copies them out, so no lock is held while the caller works.
    pub fn chunk(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        seq: u64,
        max: usize,
    ) -> Vec<Entry> {
        if is_empty(lo, hi) {
            return Vec::new();
        }
        let inner = self.read();
        let range = inner.map.range::<[u8], _>((lo, hi));
        let pick = |(k, vs): (&Bytes, &Versions)| visible(vs, seq).map(|v| (k.to_vec(), v));
        if reverse {
            range.rev().filter_map(pick).take(max).collect()
        } else {
            range.filter_map(pick).take(max).collect()
        }
    }

    /// Visit the newest version of every key, in key order (for a flush,
    /// once frozen: no writer then waits on the lock).
    pub fn for_each_latest(
        &self,
        mut f: impl FnMut(&[u8], Option<&[u8]>) -> crate::Result<()>,
    ) -> crate::Result<()> {
        for (k, vs) in self.read().map.iter() {
            let (_, v) = vs
                .as_slice()
                .last()
                .expect("a key has at least one version");
            f(k, v.as_deref())?;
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

fn visible(versions: &Versions, seq: u64) -> Option<Slot> {
    versions
        .as_slice()
        .iter()
        .rev()
        .find(|(s, _)| *s <= seq)
        .map(|(_, v)| v.as_deref().map(<[u8]>::to_vec))
}
