//! What readers and writers see of the engine: a fixed state to read, and
//! the writes of a commit on top of one.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use crate::error::Result;
use bytes::Bytes;

use super::merge::{LevelCursor, MemCursor, Merge, Source};
use super::run::RunCursor;
use super::{Frozen, Version, memtable, run};

/// A snapshot for reading.
#[derive(Clone)]
pub struct ReadView {
    pub(super) version: Arc<Version>,
    pub(super) seq: u64,
    /// The commit timestamp read at (`u64::MAX`: the latest).
    pub(super) ts: u64,
}

impl ReadView {
    /// The same state, read at commit timestamp `ts` instead. The caller
    /// checks `ts` against the history horizon after taking this view
    /// (see [`Lsm::read_at`]).
    pub fn at(&self, ts: u64) -> ReadView {
        ReadView {
            version: self.version.clone(),
            seq: self.seq,
            ts,
        }
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_with(key, |v| v.map(<[u8]>::to_vec))
    }

    /// `f` of `key`'s value, read in place without copying it (`None` if
    /// there is none).
    pub fn get_with<R>(&self, key: &[u8], mut f: impl FnMut(Option<&[u8]>) -> R) -> Result<R> {
        self.get_ts_with(key, |v| f(v.map(|(_, v)| v)))
    }

    /// `f` of `key`'s value and the commit timestamp of that version, read
    /// in place (`None` if there is none).
    pub fn get_ts_with<R>(
        &self,
        key: &[u8],
        mut g: impl FnMut(Option<(u64, &[u8])>) -> R,
    ) -> Result<R> {
        match self.find(key, &mut |t, v| g(v.map(|v| (t, v))))? {
            Some(r) => Ok(r),
            None => Ok(g(None)),
        }
    }

    /// `f` of the timestamp and value of `key`'s version, `None` if that is
    /// a deletion. Not called if there is no version.
    fn find<R>(
        &self,
        key: &[u8],
        f: &mut impl FnMut(u64, Option<&[u8]>) -> R,
    ) -> Result<Option<R>> {
        let v = &self.version;
        // A key's versions are newer in each source than in the next, so
        // the first source with one at or below `ts` has the newest.
        let h = run::hash(key);
        if let Some(r) = v.mem.get_with(key, h, self.seq, self.ts, f) {
            return Ok(Some(r));
        }
        for Frozen { mem: m, .. } in &v.frozen {
            if let Some(r) = m.get_with(key, h, self.seq, self.ts, f) {
                return Ok(Some(r));
            }
        }
        for r in &v.l0 {
            if let Some(r) = r.get_with(key, h, self.ts, f)? {
                return Ok(Some(r));
            }
        }
        // At most one run per level can hold the key.
        for level in &v.levels {
            let i = level.partition_point(|r| r.last_key() < key);
            if let Some(r) = level.get(i).filter(|r| r.first_key() <= key)
                && let Some(r) = r.get_with(key, h, self.ts, f)?
            {
                return Ok(Some(r));
            }
        }
        Ok(None)
    }

    /// The newest version of `key`, a deletion included, and its commit
    /// timestamp.
    fn newest(&self, key: &[u8]) -> Result<Option<(u64, Option<Vec<u8>>)>> {
        let found = std::cell::Cell::new(None);
        self.find(key, &mut |t, v| found.set(Some((t, v.map(<[u8]>::to_vec)))))?;
        Ok(found.into_inner())
    }

    /// Visit the keys within the bounds in order until `f` returns
    /// `Ok(false)`, each with its versions, newest first: those above
    /// `floor`, deletions included, and the newest at or below it. A key
    /// with only a deletion there is left out. One that has versions above
    /// `floor` and none there comes with a deletion at it: whoever takes the
    /// versions over an older state would find that one's there.
    #[allow(clippy::type_complexity)]
    pub fn scan_versions(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        floor: u64,
        mut f: impl FnMut(&[u8], &[(u64, Option<Vec<u8>>)]) -> Result<bool>,
    ) -> Result<()> {
        let mut versions = Vec::new();
        self.scan_newest(lo, hi, false, |k, mut ts, v| {
            versions.clear();
            versions.push((ts, v.map(<[u8]>::to_vec)));
            while ts > floor {
                // Invariant: above `floor`, so not 0.
                match self.at(self.ts.min(ts - 1)).newest(k)? {
                    Some((t, v)) => {
                        versions.push((t, v));
                        ts = t;
                    }
                    None => break,
                }
            }
            if ts > floor {
                versions.push((floor, None));
            }
            if matches!(versions[..], [(t, None)] if t <= floor) {
                return Ok(true);
            }
            f(k, &versions)
        })
    }

    /// Visit the keys within the bounds in order until `f` returns
    /// `Ok(false)`, each with the timestamp of a deletion that hides it, once
    /// written over this state, from every read at or above `floor`: its
    /// newest version's, but no higher than `floor`, or a read between the two
    /// would find an older version. A key that is gone at `floor` and since is
    /// left out.
    pub fn scan_to_hide(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        floor: u64,
        mut f: impl FnMut(&[u8], u64) -> Result<bool>,
    ) -> Result<()> {
        self.scan_newest(lo, hi, false, |k, ts, v| {
            if v.is_none() && ts <= floor {
                return Ok(true);
            }
            f(k, ts.min(floor))
        })
    }

    /// Visit entries within the bounds in order (or reverse order) until
    /// `f` returns `Ok(false)`.
    pub fn scan(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        mut f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        self.scan_ts(lo, hi, reverse, |k, _, v| f(k, v))
    }

    /// As [`ReadView::scan`], with each version's commit timestamp.
    pub fn scan_ts(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        mut f: impl FnMut(&[u8], u64, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        self.scan_newest(lo, hi, reverse, |k, ts, v| match v {
            Some(v) => f(k, ts, v),
            None => Ok(true),
        })
    }

    /// As [`ReadView::scan_ts`], deletions included.
    fn scan_newest(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        mut f: impl FnMut(&[u8], u64, Option<&[u8]>) -> Result<bool>,
    ) -> Result<()> {
        let owned = |b: Bound<&[u8]>| b.map(|x| x.to_vec());
        let (lo, hi) = (owned(lo), owned(hi));
        let v = &self.version;
        let mut sources: Vec<Source> = Vec::new();
        sources.push(Source::Mem(MemCursor::new(
            &v.mem,
            (self.seq, self.ts),
            lo.clone(),
            hi.clone(),
            reverse,
        )));
        for Frozen { mem: m, .. } in &v.frozen {
            sources.push(Source::Mem(MemCursor::new(
                m,
                (self.seq, self.ts),
                lo.clone(),
                hi.clone(),
                reverse,
            )));
        }
        for r in &v.l0 {
            sources.push(Source::Run(RunCursor::new(
                r,
                lo.clone(),
                hi.clone(),
                reverse,
                Some(self.ts),
            )));
        }
        for level in &v.levels {
            sources.push(Source::Level(LevelCursor::new(
                level,
                lo.clone(),
                hi.clone(),
                reverse,
                self.ts,
            )));
        }
        let mut merge = Merge::new(sources, reverse, false)?;
        while let Some(go) = merge.next_with(&mut f)? {
            if !go? {
                break;
            }
        }
        Ok(())
    }
}

/// A write in progress: reads see its own writes.
pub struct WriteView {
    pub(super) base: ReadView,
    pub(super) writes: BTreeMap<Bytes, Option<Bytes>>,
    /// Where keys and values are copied; the memtable keeps them there.
    pub(super) chunk: memtable::Chunk,
    /// While a savepoint is open (`undoing`): each write's key with what
    /// `writes` held for it before (`None`: nothing), newest last. Kept
    /// between savepoints, so a batch of transactions allocates it once.
    /// The third field is the timestamp `ts_of` held for the key before.
    pub(super) undo: Vec<(Bytes, Option<Option<Bytes>>, Option<u64>)>,
    pub(super) undoing: bool,
    /// While on: every key read, for the locks of a cross-range
    /// transaction (R-TXN-6). Off on the common path.
    pub(super) reads: Option<std::cell::RefCell<Vec<Vec<u8>>>>,
    /// While set ([`WriteView::write_ts`]), the commit timestamp of the
    /// writes made, kept in `ts_of` for each key whose last write it is.
    pub(super) write_ts: Option<u64>,
    pub(super) ts_of: BTreeMap<Bytes, u64>,
    /// Bytes read and written since the last savepoint was opened,
    /// replaced writes included: a rollback needs them.
    pub(super) work: std::cell::Cell<Work>,
}

/// What a write that did not commit wrote, by key; `None` is a removal. It
/// lies in one buffer of just its size, so that keeping it keeps nothing else.
pub struct Writes {
    all: Vec<(Bytes, Option<Bytes>)>,
    len: usize,
}

impl Writes {
    pub(super) fn of(writes: &BTreeMap<Bytes, Option<Bytes>>) -> Writes {
        let size = |(k, v): (&Bytes, &Option<Bytes>)| k.len() + v.as_ref().map_or(0, Bytes::len);
        let len = writes.iter().map(size).sum();
        let mut buf = Vec::with_capacity(len);
        for (k, v) in writes {
            buf.extend_from_slice(k);
            buf.extend_from_slice(v.as_deref().unwrap_or_default());
        }
        let mut buf = Bytes::from(buf);
        let all = writes.iter().map(|(k, v)| {
            let k = buf.split_to(k.len());
            (k, v.as_ref().map(|v| buf.split_to(v.len())))
        });
        let all = all.collect();
        Writes { all, len }
    }

    /// About how much memory it takes.
    pub fn bytes(&self) -> usize {
        self.len + self.all.len() * 64
    }
}

/// See [`WriteView::work`].
#[derive(Clone, Copy, Default)]
pub struct Work {
    pub read: usize,
    pub written: usize,
}

/// A point in a [`WriteView`] that later writes can be rolled back to.
#[must_use]
pub struct Savepoint(());

impl WriteView {
    pub(super) fn new(base: ReadView, chunk: memtable::Chunk) -> WriteView {
        WriteView {
            base,
            writes: BTreeMap::new(),
            chunk,
            undo: Vec::new(),
            undoing: false,
            reads: None,
            write_ts: None,
            ts_of: BTreeMap::new(),
            work: Default::default(),
        }
    }

    /// Read the state as of timestamp `ts` from here on, besides this
    /// write's own.
    pub fn read_as_of(&mut self, ts: u64) {
        self.base = self.base.at(ts);
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_with(key, |v| v.map(<[u8]>::to_vec))
    }

    /// `f` of `key`'s value, this write's own included, read in place.
    pub fn get_with<R>(&self, key: &[u8], mut f: impl FnMut(Option<&[u8]>) -> R) -> Result<R> {
        self.get_ts_with(key, |v| f(v.map(|(_, v)| v)))
    }

    /// `f` of `key`'s value and the commit timestamp of that version, this
    /// write's own included: for a value this write wrote, the timestamp
    /// [`WriteView::write_ts`] gave it, or `None` for the commit's own.
    pub fn get_ts_with<R>(
        &self,
        key: &[u8],
        mut f: impl FnMut(Option<(Option<u64>, &[u8])>) -> R,
    ) -> Result<R> {
        if let Some(reads) = &self.reads {
            reads.borrow_mut().push(key.to_vec());
        }
        let mut f = |v: Option<(Option<u64>, &[u8])>| {
            let mut work = self.work.get();
            work.read += v.map_or(0, |(_, v)| v.len());
            self.work.set(work);
            f(v)
        };
        match self.writes.get(key) {
            Some(s) => Ok(f(s.as_deref().map(|v| (self.ts_of.get(key).copied(), v)))),
            None => self
                .base
                .get_ts_with(key, |v| f(v.map(|(t, v)| (Some(t), v)))),
        }
    }

    pub fn insert(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let k = self.chunk.copy(key);
        let v = self.chunk.copy(value);
        self.put(k, Some(v));
        Ok(())
    }

    /// Write what [`super::Lsm::try_out`] returned.
    pub fn adopt(&mut self, writes: &Writes) {
        self.chunk.count(writes.len);
        for (k, v) in &writes.all {
            self.put(k.clone(), v.clone());
        }
    }

    /// How much was read and written since the last savepoint was opened.
    pub fn work(&self) -> Work {
        self.work.get()
    }

    fn put(&mut self, k: Bytes, v: Option<Bytes>) {
        // Each entry takes some memory besides its bytes.
        self.work.get_mut().written += k.len() + v.as_ref().map_or(0, Bytes::len) + 64;
        let ts_before = match self.write_ts {
            Some(t) => self.ts_of.insert(k.clone(), t),
            None if !self.ts_of.is_empty() => self.ts_of.remove(&k),
            None => None,
        };
        if self.undoing {
            // A rollback restores the key's timestamp too: a part written
            // at its transaction's timestamp stays there (R-TXN-10).
            let before = self.writes.insert(k.clone(), v);
            self.undo.push((k, before, ts_before));
        } else {
            self.writes.insert(k, v);
        }
    }

    /// Give the writes from here on commit timestamp `ts` instead of the
    /// commit's, until set back to `None`: a cross-range transaction's
    /// part, written at the transaction's timestamp (R-TXN-10). No
    /// higher than the commit's, nor below a version a key already has.
    /// Not inside a savepoint, which does not undo it.
    pub fn write_ts(&mut self, ts: Option<u64>) {
        assert!(!self.undoing, "no write timestamp inside a savepoint");
        self.write_ts = ts;
    }

    /// Open a savepoint: writes from here on can be undone with
    /// [`WriteView::rollback`], or kept with [`WriteView::release`]. One
    /// savepoint is open at a time.
    pub fn savepoint(&mut self) -> Savepoint {
        assert!(!self.undoing, "one savepoint at a time");
        self.undoing = true;
        self.undo.clear();
        self.work.set(Work::default());
        Savepoint(())
    }

    /// Undo every write made since the savepoint, and close it.
    pub fn rollback(&mut self, _: Savepoint) {
        assert!(self.undoing, "a savepoint is open");
        self.undoing = false;
        while let Some((k, before, ts_before)) = self.undo.pop() {
            match ts_before {
                Some(t) => {
                    self.ts_of.insert(k.clone(), t);
                }
                None => {
                    self.ts_of.remove(&k);
                }
            }
            match before {
                Some(v) => {
                    self.writes.insert(k, v);
                }
                None => {
                    self.writes.remove(&k);
                }
            }
        }
    }

    /// Keep the writes made since the savepoint, and close it.
    pub fn release(&mut self, _: Savepoint) {
        self.undoing = false;
        self.undo.clear();
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        let k = self.chunk.copy(key);
        self.put(k, None);
        Ok(())
    }

    /// Forget this commit's write of `key`, if any, so the state the
    /// commit started from shows through again. A rollback undoes it like
    /// a write.
    pub fn revert(&mut self, key: &[u8]) {
        let ts_before = self.ts_of.remove(key);
        let entry = self.writes.remove_entry(key);
        if self.undoing && (entry.is_some() || ts_before.is_some()) {
            let (k, before) = match entry {
                Some((k, v)) => (k, Some(v)),
                None => (self.chunk.copy(key), None),
            };
            self.undo.push((k, before, ts_before));
        }
    }

    /// Start recording the keys read, until [`WriteView::take_reads`].
    pub fn track_reads(&mut self) {
        self.reads = Some(Default::default());
    }

    /// The keys read since [`WriteView::track_reads`], and stop recording.
    pub fn take_reads(&mut self) -> Vec<Vec<u8>> {
        self.reads
            .take()
            .map(|r| r.into_inner())
            .unwrap_or_default()
    }

    /// Read `key` without recording it (a lock table lookup).
    pub fn get_untracked(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.writes.get(key) {
            Some(s) => Ok(s.as_deref().map(<[u8]>::to_vec)),
            None => self.base.get(key),
        }
    }

    /// Each key written since the open savepoint, once, with its value now
    /// (`None`: removed), in key order.
    pub fn written(&self) -> Vec<(Bytes, Option<Bytes>)> {
        assert!(self.undoing, "a savepoint is open");
        let keys: std::collections::BTreeSet<&Bytes> = self.undo.iter().map(|(k, ..)| k).collect();
        keys.into_iter()
            .map(|k| (k.clone(), self.writes.get(k).cloned().flatten()))
            .collect()
    }

    /// The writes so far of keys that start with `prefix`, in key order.
    pub fn writes_under<'a>(
        &'a self,
        prefix: &'a [u8],
    ) -> impl Iterator<Item = (&'a Bytes, Option<&'a Bytes>)> {
        let from = (
            std::ops::Bound::Included(prefix),
            std::ops::Bound::Unbounded,
        );
        self.writes
            .range::<[u8], _>(from)
            .take_while(move |(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k, v.as_ref()))
    }

    /// The state this write started from, without its own writes.
    pub fn base(&self) -> &ReadView {
        &self.base
    }
}
