//! The in-memory write buffer: every version of every key written since the
//! last freeze, tagged with the commit sequence number that wrote it, so a
//! reader sees exactly the commits up to its snapshot.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::RwLock;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A value, or `None` for a deletion (a tombstone).
pub type Slot = Option<Vec<u8>>;
/// One entry as sources yield it: a key and its value or tombstone.
pub type Entry = (Vec<u8>, Slot);

/// Each key's versions, oldest first.
type Versions = BTreeMap<Vec<u8>, Vec<(u64, Slot)>>;

/// Rough per-entry overhead in the map, for the size estimate.
const OVERHEAD: usize = 48;

#[derive(Default)]
pub struct Memtable {
    /// Versions of each key, oldest first.
    map: RwLock<Versions>,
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

    fn read(&self) -> std::sync::RwLockReadGuard<'_, Versions> {
        // Invariant: no code panics while holding this lock.
        self.map.read().expect("memtable lock poisoned")
    }

    /// Add one commit's writes, all at sequence number `seq`.
    pub fn apply(&self, seq: u64, writes: BTreeMap<Vec<u8>, Slot>) {
        let mut added = 0;
        let mut map = self.map.write().expect("memtable lock poisoned");
        for (k, v) in writes {
            added += k.len() + v.as_ref().map_or(0, Vec::len) + OVERHEAD;
            let versions = map.entry(k).or_default();
            assert!(
                versions.last().is_none_or(|(s, _)| *s < seq),
                "sequence numbers increase"
            );
            versions.push((seq, v));
        }
        self.bytes.fetch_add(added, Ordering::Relaxed);
    }

    /// The newest version of `key` visible at `seq`: `None` if this
    /// memtable has none, `Some(None)` for a tombstone.
    pub fn get(&self, key: &[u8], seq: u64) -> Option<Slot> {
        let map = self.read();
        visible(map.get(key)?, seq)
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
        let map = self.read();
        let range = map.range::<[u8], _>((lo, hi));
        let pick =
            |(k, vs): (&Vec<u8>, &Vec<(u64, Slot)>)| visible(vs, seq).map(|v| (k.clone(), v));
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
        for (k, vs) in self.read().iter() {
            let (_, v) = vs.last().expect("a key has at least one version");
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

fn visible(versions: &[(u64, Slot)], seq: u64) -> Option<Slot> {
    versions
        .iter()
        .rev()
        .find(|(s, _)| *s <= seq)
        .map(|(_, v)| v.clone())
}
