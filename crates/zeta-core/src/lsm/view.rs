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
    /// versions over an older state would find that one's there. To go on
    /// after a version visited before, `lo` excludes its key and `after` is
    /// its timestamp: the key's older versions then come first.
    pub fn scan_versions(
        &self,
        lo: Bound<&[u8]>,
        after: Option<u64>,
        hi: Bound<&[u8]>,
        floor: u64,
        mut f: impl FnMut(&[u8], u64, Option<&[u8]>) -> Result<bool>,
    ) -> Result<()> {
        type Visit<'a> = &'a mut dyn FnMut(&[u8], u64, Option<&[u8]>) -> Result<bool>;
        // The versions of `k` before `ts`.
        let older = |k: &[u8], mut ts: u64, f: Visit| -> Result<bool> {
            while ts > floor {
                // Invariant: above `floor`, so not 0.
                let Some((t, v)) = self.at(self.ts.min(ts - 1)).newest(k)? else {
                    return f(k, floor, None);
                };
                if !f(k, t, v.as_deref())? {
                    return Ok(false);
                }
                ts = t;
            }
            Ok(true)
        };
        if let (Bound::Excluded(k), Some(ts)) = (lo, after)
            && !older(k, ts, &mut f)?
        {
            return Ok(());
        }
        self.scan_newest(lo, hi, false, |k, ts, v| {
            if v.is_none() && ts <= floor {
                return Ok(true);
            }
            Ok(f(k, ts, v)? && older(k, ts, &mut f)?)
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

/// What a write has for a key: `None` is a removal. `ts` is the commit
/// timestamp of that version, `None` for the commit's own.
#[derive(Clone)]
pub struct Written {
    pub value: Option<Bytes>,
    pub ts: Option<u64>,
}

/// A write in progress: reads see its own writes.
pub struct WriteView {
    pub(super) base: ReadView,
    pub(super) writes: BTreeMap<Bytes, Written>,
    /// Whether a key keeps a version for each timestamp it is written at
    /// ([`super::Lsm::lane`]). Those that `writes` no longer has are in
    /// `older`, a key's in the order of their timestamps.
    pub(super) each: bool,
    pub(super) older: Vec<(Bytes, Written)>,
    /// Where keys and values are copied; the memtable keeps them there.
    pub(super) chunk: memtable::Chunk,
    /// While a savepoint is open (`undoing`): each write's key with what
    /// `writes` held for it before (`None`: nothing), newest last. Kept
    /// between savepoints, so a batch of transactions allocates it once.
    undo: Vec<(Bytes, Option<Written>)>,
    undoing: bool,
    /// How many `older` had as the savepoint was opened.
    undo_older: usize,
    /// While on: every key read, for the locks of a cross-range
    /// transaction (R-TXN-6). Off on the common path.
    reads: Option<std::cell::RefCell<Vec<Vec<u8>>>>,
    /// While set ([`WriteView::write_ts`]), the commit timestamp of the
    /// writes made.
    write_ts: Option<u64>,
    /// Bytes read and written since the last savepoint was opened,
    /// replaced writes included: a rollback needs them.
    work: std::cell::Cell<Work>,
}

/// What a write that did not commit wrote, by key; `None` is a removal. It
/// lies in one buffer of just its size, so that keeping it keeps nothing else.
pub struct Writes {
    all: Vec<(Bytes, Option<Bytes>)>,
    len: usize,
}

impl Writes {
    fn of(writes: &[(Bytes, Option<Bytes>)]) -> Writes {
        let size = |(k, v): &(Bytes, Option<Bytes>)| k.len() + v.as_ref().map_or(0, Bytes::len);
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
            each: false,
            older: Vec::new(),
            chunk,
            undo: Vec::new(),
            undoing: false,
            undo_older: 0,
            reads: None,
            write_ts: None,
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
            Some(w) => Ok(f(w.value.as_deref().map(|v| (w.ts, v)))),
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

    /// Write what another write came to ([`WriteView::take_back`]).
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
        let w = Written {
            value: v,
            ts: self.write_ts,
        };
        self.set(k, Some(w));
    }

    /// Let `writes` have this for `k`, or nothing.
    fn set(&mut self, k: Bytes, w: Option<Written>) {
        let ts = w.as_ref().map(|w| w.ts);
        let before = match w {
            Some(w) => self.writes.insert(k.clone(), w),
            None => self.writes.remove(&k),
        };
        if self.each
            && let Some(b) = &before
            && ts.is_some_and(|ts| ts != b.ts)
        {
            self.older.push((k.clone(), b.clone()));
        }
        if self.undoing {
            self.undo.push((k, before));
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
        self.undo_older = self.older.len();
        self.work.set(Work::default());
        Savepoint(())
    }

    /// Undo every write made since the savepoint, and close it.
    pub fn rollback(&mut self, _: Savepoint) {
        assert!(self.undoing, "a savepoint is open");
        self.undoing = false;
        self.older.truncate(self.undo_older);
        while let Some((k, before)) = self.undo.pop() {
            match before {
                Some(w) => self.writes.insert(k, w),
                None => self.writes.remove(&k),
            };
        }
    }

    /// As [`WriteView::rollback`], and return what is undone, for a later
    /// write to take over ([`WriteView::adopt`]). Only for writes at a timestamp
    /// that none before the savepoint had.
    pub fn take_back(&mut self, sp: Savepoint) -> Writes {
        // Not what it wrote and then reverted.
        let own = |k: &Bytes| self.writes.get(k).filter(|w| w.ts == self.write_ts);
        let keys: std::collections::BTreeSet<&Bytes> = self.undo.iter().map(|(k, _)| k).collect();
        let keys = keys.into_iter();
        let writes: Vec<_> = keys
            .filter_map(|k| Some((k.clone(), own(k)?.value.clone())))
            .collect();
        let writes = Writes::of(&writes);
        self.rollback(sp);
        writes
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

    /// What this write found: the state that the commit started from or, if
    /// it keeps each timestamp's version, that the savepoint did.
    fn found(&self, key: &[u8]) -> Option<&Written> {
        if !self.each {
            return None;
        }
        match self.undo.iter().find(|(k, _)| k == key) {
            Some((_, before)) if self.undoing => before.as_ref(),
            _ => self.writes.get(key),
        }
    }

    /// The value of `key` in the state this write found.
    pub fn get_found(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.found(key) {
            Some(w) => Ok(w.value.as_deref().map(<[u8]>::to_vec)),
            None => self.base.get(key),
        }
    }

    /// Forget this write's own of `key`, if any, so the state that it found
    /// shows through again. A rollback undoes it like a write.
    pub fn revert(&mut self, key: &[u8]) {
        let found = self.found(key).cloned();
        let Some((k, _)) = self.writes.get_key_value(key) else {
            return;
        };
        let k = k.clone();
        // It is the latest again, and what replaced it since is not kept.
        let each = std::mem::replace(&mut self.each, false);
        self.set(k, found);
        self.each = each;
        let since = &self.older[self.undo_older.min(self.older.len())..];
        if self.undoing
            && let Some(i) = since.iter().rposition(|(k, _)| k == key)
        {
            self.older.remove(self.undo_older + i);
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
            Some(w) => Ok(w.value.as_deref().map(<[u8]>::to_vec)),
            None => self.base.get(key),
        }
    }

    /// Each key written since the open savepoint, once, with its value now
    /// (`None`: removed), in key order.
    pub fn written(&self) -> Vec<(Bytes, Option<Bytes>)> {
        assert!(self.undoing, "a savepoint is open");
        let keys: std::collections::BTreeSet<&Bytes> = self.undo.iter().map(|(k, ..)| k).collect();
        keys.into_iter()
            .map(|k| (k.clone(), self.writes.get(k).and_then(|w| w.value.clone())))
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
            .map(|(k, w)| (k, w.value.as_ref()))
    }

    /// The state this write started from, without its own writes.
    pub fn base(&self) -> &ReadView {
        &self.base
    }
}
