//! The replicated state machine's database: the data model (SPEC §2, §3.1)
//! on top of the log-structured engine ([`crate::lsm`]).
//!
//! Durability comes from the Raft log (E-0034): writes carry the log index
//! they apply, stored in the same commit, and after a crash the database
//! holds the state as of [`Db::applied_index`], which may be older than the
//! last write. The caller replays the log from there.
//!
//! Concurrency: reads run concurrently on snapshots. Writes are serialized by
//! one writer lock; callers batch many operations into one commit
//! ([`Db::write_batch_at`]).

use std::ops::Bound;
use std::sync::{Arc, Mutex, RwLock};

use crate::catalog::{Catalog, IndexMeta, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout::{self, PREFIX_LEN, PRIMARY_INDEX, SEP};
use crate::limits::*;
use crate::lsm::{Lsm, LsmOptions, ReadView, WriteView};
use crate::record::StoredRecord;
use crate::session::{self, Admission, Remembered, Sessions};
use crate::tuple::Tuple;
use crate::types::*;
use crate::vfs::Vfs;

mod meta;
mod nodes;
pub use meta::{CatalogInstall, Directory};
use meta::{load_catalog_version, load_directory};
pub use nodes::{MAX_NODE_CHANGE, MAX_ZONE_BYTES, NodeChange, NodeInfo};
use nodes::{Nodes, load_nodes};

pub type DbOptions = LsmOptions;

pub struct Db {
    store: Arc<Lsm>,
    /// Whether other ranges share the engine ([`Db::open_range`]). Then the
    /// engine's owner decides when memtables freeze, and a snapshot
    /// replaces only this range's keys.
    shared: bool,
    /// The system keyspace of the range this database holds
    /// (`layout::system_ks`); its keyspaces take the ids after it.
    sys: u32,
    /// The state pinned for a snapshot being sent, and its applied index.
    pinned: Mutex<Option<(u64, ReadView)>>,
    /// The memtable is frozen (so later made durable) only at applied
    /// indexes up to here: see [`Db::limit_freezes_to`].
    freeze_limit: std::sync::atomic::AtomicU64,
    catalog: RwLock<Arc<Catalog>>,
    /// The meta range's directory: empty in every other range.
    directory: RwLock<Arc<Directory>>,
    /// The meta range's table of nodes: empty in every other range.
    nodes: RwLock<Arc<Nodes>>,
    /// The change feed retention of the entry being applied (R-CDC-5).
    cdc_retention: std::sync::atomic::AtomicU64,
    /// The directory version this range's catalog matches (R-PART-6).
    catalog_version: std::sync::atomic::AtomicU64,
    /// How many installs this range's catalog has applied.
    catalog_installs: std::sync::atomic::AtomicU64,
    /// Held for the duration of every write.
    writer: Mutex<WriterState>,
    /// How many keys cross-range transactions hold locked (R-TXN-6), for
    /// readers: a view taken with none skips the lock table.
    locks: LockCount,
}

/// How many keys cross-range transactions hold locked, for readers to skip
/// the lock table when there are none.
///
/// A reader holds its view while the range commits on, so the count is
/// read around taking the view, not when checking a key: a commit that
/// releases the last lock must not let a view taken before it skip the
/// lock it still holds (T-066). The writer publishes more locks before the
/// commit that lays them, fewer only after the commit that releases them,
/// and counts each change, so that a reader notices one made while it
/// took its view.
struct LockCount {
    n: std::sync::atomic::AtomicU64,
    changes: std::sync::atomic::AtomicU64,
}

impl LockCount {
    fn new(n: u64) -> LockCount {
        LockCount {
            n: std::sync::atomic::AtomicU64::new(n),
            changes: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn set(&self, n: u64) {
        use std::sync::atomic::Ordering::SeqCst;
        self.n.store(n, SeqCst);
        self.changes.fetch_add(1, SeqCst);
    }

    /// Before a commit that leaves `n` locks, under the writer lock.
    fn before(&self, n: u64) {
        if n > self.n.load(std::sync::atomic::Ordering::SeqCst) {
            self.set(n);
        }
    }

    /// After a commit (or none) that left `n` locks, under the writer
    /// lock.
    fn after(&self, n: u64) {
        if n != self.n.load(std::sync::atomic::Ordering::SeqCst) {
            self.set(n);
        }
    }

    /// A view of `store`, and whether it may hold locks: false only if
    /// none were held from before it was taken until after.
    fn read(&self, store: &Lsm) -> (ReadView, bool) {
        self.around(|| store.read())
    }

    /// `take`'s result, and whether locks may have been held at any time
    /// while it ran.
    fn around<V>(&self, take: impl FnOnce() -> V) -> (V, bool) {
        use std::sync::atomic::Ordering::SeqCst;
        let changes = self.changes.load(SeqCst);
        let none = self.n.load(SeqCst) == 0;
        let view = take();
        let locks = !none || self.changes.load(SeqCst) != changes;
        (view, locks)
    }
}

struct WriterState {
    /// Catalog changes since opened (none are undone without a reload).
    catalog_changes: u64,
    /// Client sessions (R-API-6), indexed from their headers.
    sessions: Sessions,
    /// The last version assigned.
    last_version: u64,
    /// The last replicated log index applied (0 outside replication).
    applied: u64,
    /// Keys locked by cross-range transactions (R-TXN-6).
    locks: u64,
    /// The commit timestamp of the last applied log entry (R-TXN-10).
    commit_ts: u64,
    /// The leader's stamp on the entry about to be applied, if set.
    stamp: u64,
}

impl WriterState {
    /// The commit timestamp of the next applied entry: its leader's stamp,
    /// but always above the last one, so that commit timestamps match on
    /// every replica and increase within the range (R-TXN-10).
    fn next_ts(&self) -> u64 {
        // Saturating: a timestamp never wraps to below the last one.
        self.stamp.max(self.commit_ts.saturating_add(1))
    }
}

const LAST_VERSION: &str = "last_version";
const SESSION_CLOCK: &str = "session_clock";
const APPLIED_INDEX: &str = "applied_index";
const COMMIT_TS: &str = "commit_ts";
/// The commit timestamp of the last snapshot installed: the range holds no
/// history below it (R-STOR-4). Sorts after `COMMIT_TS`, so an install
/// meets the snapshot's commit timestamp before it writes this.
const HISTORY_FLOOR: &str = "history_floor";
/// How long versions are kept for reads at a timestamp that nothing pins
/// (R-STOR-4): one-off reads at a timestamp, and the first pages of scans.
const HISTORY_MS: u64 = 30_000;
/// How long a scan's snapshot stays pinned after its last page, and at
/// most in all (R-CONS-2, E-0152).
pub const PIN_IDLE_MS: u64 = 60_000;
pub const PIN_MAX_MS: u64 = 3_600_000;
/// A snapshot is pinned only while it is at least this far above the
/// horizon (see [`crate::lsm::Lsm::pin`]).
const PIN_MARGIN_MS: u64 = 5_000;

impl Db {
    /// How far behind the storage engine is, for write pacing (R-LAT-4).
    pub fn storage_debt(&self) -> crate::lsm::pace::Debt {
        self.store.debt()
    }

    /// Open the database on files named `prefix-*` in `vfs`. After a crash
    /// it holds the state as of [`Db::applied_index`]: the caller replays
    /// the log from there.
    pub fn open(vfs: Arc<dyn Vfs>, prefix: &str, opts: DbOptions) -> Result<Db> {
        let store = Arc::new(Lsm::open(vfs, prefix, opts)?);
        let sys = layout::system_ks(0);
        let (catalog, state) = load_state(sys, &store)?;
        let directory = load_directory(sys, &store)?;
        let nodes = load_nodes(sys, &store)?;
        let (catalog_version, catalog_installs) = load_catalog_version(sys, &store)?;
        // Each flushed memtable ends with the write that recorded its tag.
        let t = store.durable_tag();
        if t != state.applied {
            return Err(Error::Corruption(format!(
                "durable state is at index {t} but records index {}",
                state.applied
            )));
        }
        Ok(Db {
            store,
            shared: false,
            sys,
            pinned: Mutex::new(None),
            freeze_limit: std::sync::atomic::AtomicU64::new(u64::MAX),
            catalog: RwLock::new(Arc::new(catalog)),
            directory: RwLock::new(Arc::new(directory)),
            nodes: RwLock::new(Arc::new(nodes)),
            cdc_retention: std::sync::atomic::AtomicU64::new(0),
            catalog_version: std::sync::atomic::AtomicU64::new(catalog_version),
            catalog_installs: std::sync::atomic::AtomicU64::new(catalog_installs),
            locks: LockCount::new(state.locks),
            writer: Mutex::new(state),
        })
    }

    /// Open range `range` of an engine that other ranges share (R-STOR-5).
    /// Its state is what the engine holds durably for it: the caller
    /// replays the range's log from [`Db::applied_index`]. Freezing the
    /// shared memtable is the caller's: it must never make a range's state
    /// durable ahead of that range's log ([`Db::limit_freezes_to`]
    /// explains why), so this database never freezes it.
    pub fn open_range(store: Arc<Lsm>, range: u32) -> Result<Db> {
        if range >= layout::MAX_RANGES {
            return Err(Error::LimitExceeded("ranges"));
        }
        let sys = layout::system_ks(range);
        let (catalog, state) = load_state(sys, &store)?;
        let directory = load_directory(sys, &store)?;
        let nodes = load_nodes(sys, &store)?;
        let (catalog_version, catalog_installs) = load_catalog_version(sys, &store)?;
        Ok(Db {
            store,
            shared: true,
            sys,
            pinned: Mutex::new(None),
            freeze_limit: std::sync::atomic::AtomicU64::new(u64::MAX),
            catalog: RwLock::new(Arc::new(catalog)),
            directory: RwLock::new(Arc::new(directory)),
            nodes: RwLock::new(Arc::new(nodes)),
            cdc_retention: std::sync::atomic::AtomicU64::new(0),
            catalog_version: std::sync::atomic::AtomicU64::new(catalog_version),
            catalog_installs: std::sync::atomic::AtomicU64::new(catalog_installs),
            locks: LockCount::new(state.locks),
            writer: Mutex::new(state),
        })
    }

    /// Run `f` as one atomic engine commit. A range sharing the engine
    /// builds its writes outside the engine's write lock, so ranges
    /// applied on different threads build theirs at once (R-PERF-4): its
    /// keys are its own, and its writes are serialized by `writer` or by
    /// the one thread applying it.
    fn commit<T>(&self, ts: u64, f: impl FnOnce(&mut WriteView) -> Result<T>) -> Result<T> {
        if self.shared {
            self.store.write_disjoint(ts, f)
        } else {
            self.store.write_at(ts, f)
        }
    }

    #[doc(hidden)]
    /// How many delete markers keyspace `keyspace`'s feed holds, for
    /// tests and diagnostics: a scan of them all.
    pub fn delete_markers(&self, keyspace: &str) -> Result<u64> {
        let id = self.catalog().get(keyspace)?.id;
        let (lo, hi) = layout::prefix_range(&layout::deleted_key(id, &[]));
        let mut n = 0;
        self.store.read().scan(
            lo.as_ref().map(|b| b.as_slice()),
            hi.as_ref().map(|b| b.as_slice()),
            false,
            |_, _| {
                n += 1;
                Ok(true)
            },
        )?;
        Ok(n)
    }

    /// In a commit at `ts` after one at `prev`, purge the delete markers
    /// older than the retention (R-CDC-5), about once a second. Never
    /// above the resolved timestamp, where a new round starts.
    fn purge_markers(&self, w: &mut WriteView, cat: &Catalog, prev: u64, ts: u64) -> Result<()> {
        if !crate::feed::purge_due(prev, ts) {
            return Ok(());
        }
        let retention = match self
            .cdc_retention
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            0 => crate::feed::CDC_RETENTION_MS,
            ms => ms,
        };
        let old = crate::hlc::millis(ts).saturating_sub(retention);
        let cutoff = crate::hlc::from_millis(old).min(self.resolved_in(w.base())?.0);
        crate::feed::purge_markers(w, self.sys, cat, cutoff)
    }

    /// This range's keys in the engine: `[lo, hi)`, or to the end.
    fn span(&self) -> (Vec<u8>, Option<Vec<u8>>) {
        layout::range_span(layout::range_of(self.sys))
    }

    /// Scan this range's keys in `view` after `after`, in order, with each
    /// version's commit timestamp.
    fn scan_span(
        &self,
        view: &ReadView,
        after: Option<&[u8]>,
        f: impl FnMut(&[u8], u64, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let (lo, hi) = self.span();
        // `after` may come from a peer: never below the range.
        let lo = match after {
            Some(a) if a >= lo.as_slice() => Bound::Excluded(a),
            _ => Bound::Included(lo.as_slice()),
        };
        let hi = hi.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
        view.scan_ts(lo, hi, false, f)
    }

    /// Pin the state as of the last applied index for a snapshot that
    /// followers fetch in chunks ([`Db::snapshot_chunk`]), and return that
    /// index. A pinned state at `min_index` or later is reused, so a
    /// follower part way through fetching it can go on. One state is
    /// pinned at a time; it keeps the runs and memtables it reads alive
    /// until [`Db::unpin_snapshot`].
    pub fn pin_snapshot(&self, min_index: u64) -> Result<u64> {
        let mut pinned = self.pinned.lock().expect("pinned lock poisoned");
        if let Some((index, _)) = pinned.as_ref()
            && *index >= min_index
        {
            return Ok(*index);
        }
        let view = self.store.read();
        let index = view_applied(self.sys, &view)?;
        *pinned = Some((index, view));
        Ok(index)
    }

    /// Release the pinned snapshot state, if any.
    pub fn unpin_snapshot(&self) {
        *self.pinned.lock().expect("pinned lock poisoned") = None;
    }

    /// The index of the pinned snapshot state, if any.
    pub fn pinned_snapshot(&self) -> Option<u64> {
        self.pinned
            .lock()
            .expect("pinned lock poisoned")
            .as_ref()
            .map(|(i, _)| *i)
    }

    /// The next chunk of the snapshot pinned at `index`: the entries after
    /// key `after` (from the start if `None`), at least one and about
    /// `max_bytes` in all. `None` if that state is no longer pinned.
    pub fn snapshot_chunk(
        &self,
        index: u64,
        after: Option<&[u8]>,
        max_bytes: usize,
    ) -> Result<Option<SnapshotChunk>> {
        let view = {
            let pinned = self.pinned.lock().expect("pinned lock poisoned");
            match pinned.as_ref() {
                Some((i, v)) if *i == index => v.clone(),
                _ => return Ok(None),
            }
        };
        let mut data = Vec::new();
        let mut last: Option<Vec<u8>> = None;
        let mut done = true;
        self.scan_span(&view, after, |k, ts, v| {
            if !data.is_empty() && data.len() >= max_bytes {
                done = false;
                return Ok(false);
            }
            push_pair(&mut data, k, ts, v);
            last = Some(k.to_vec());
            Ok(true)
        })?;
        Ok(Some(SnapshotChunk { data, last, done }))
    }

    /// Start receiving a snapshot taken at log index `index` (term `term`).
    /// Its entries go straight into new runs as they arrive, so memory
    /// stays bounded and installing it is one cheap commit.
    pub fn begin_snapshot_stage(&self, index: u64, term: u64) -> SnapshotStage {
        // The installed state records where it came from; these replace the
        // sender's own values.
        let mut overrides = vec![
            (
                layout::meta_key(self.sys, APPLIED_INDEX),
                index.to_be_bytes().to_vec(),
            ),
            (
                layout::meta_key(self.sys, SNAPSHOT),
                [index.to_be_bytes(), term.to_be_bytes()].concat(),
            ),
            // Filled in with the snapshot's commit timestamp once read.
            (layout::meta_key(self.sys, HISTORY_FLOOR), Vec::new()),
        ];
        overrides.sort();
        SnapshotStage {
            index,
            // A shared engine keeps the other ranges' keys: the snapshot
            // replaces only this range's, deleting those it no longer has.
            sink: if self.shared {
                self.store.range_sink()
            } else {
                self.store.run_sink()
            },
            ts: self.commit_ts(),
            commit_ts: 0,
            old: self.shared.then(|| self.store.read()),
            begun: self.shared.then(|| self.write_mark()),
            overrides,
            bytes: 0,
            done: false,
        }
    }

    /// Add a snapshot entry, committed at `ts`, to the stage's sink. With a
    /// shared engine, it first deletes this range's old keys between the
    /// previous entry and `key`, or up to the end of the range if `key` is
    /// `None`.
    ///
    /// Every key keeps its commit timestamp (E-0125): a replica's history
    /// is a prefix of the sender's, so it is at least that of any version
    /// the replica holds, and below every later write, a resolve's at its
    /// transaction's timestamp included. A deletion takes the timestamp of
    /// the version it hides, which is below any later write too.
    fn stage_put(
        &self,
        stage: &mut SnapshotStage,
        key: Option<&[u8]>,
        ts: u64,
        v: &[u8],
    ) -> Result<()> {
        if let Some(old) = &stage.old {
            let (lo, hi) = self.span();
            let from = stage.sink.last().map(<[u8]>::to_vec);
            let lo = from
                .as_deref()
                .map_or(Bound::Included(lo.as_slice()), Bound::Excluded);
            let hi = match key {
                Some(k) => Bound::Excluded(k),
                None => hi.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
            };
            let sink = &mut stage.sink;
            old.scan_ts(lo, hi, false, |ok, ots, _| {
                self.store.sink_delete(sink, ok, ots)?;
                Ok(true)
            })?;
        }
        match key {
            Some(k) => self.store.sink_put(&mut stage.sink, k, ts, v),
            None => Ok(()),
        }
    }

    /// Append the next chunk of a snapshot to `stage`; `last` says the
    /// snapshot ends with it. Malformed entries, or keys not strictly after
    /// those already received, are refused as corruption before anything
    /// is written.
    pub fn append_snapshot_chunk(
        &self,
        stage: &mut SnapshotStage,
        data: &[u8],
        last: bool,
    ) -> Result<()> {
        if stage.done {
            return Err(Error::InvalidArgument("the snapshot is complete".into()));
        }
        let mut prev: Option<&[u8]> = stage.after();
        let (lo, hi) = self.span();
        for_each_pair(data, |k, _, _| {
            if prev.is_some_and(|p| p >= k) {
                return Err(Error::Corruption("snapshot entries out of order".into()));
            }
            if k < lo.as_slice() || hi.as_ref().is_some_and(|h| k >= h.as_slice()) {
                return Err(Error::Corruption("snapshot entry outside the range".into()));
            }
            prev = Some(k);
            Ok(())
        })?;
        // Once checked, a write failure leaves the stage unusable: the
        // caller drops it and starts over.
        // The overrides are this replica's own: at its last commit
        // timestamp, or the sender's for the key if later, which is at
        // least that of the version they replace and at most the next
        // commit's.
        let own = stage.ts;
        let commit_key = layout::meta_key(self.sys, COMMIT_TS);
        for_each_pair(data, |k, ts, v| {
            if k == commit_key.as_slice() {
                stage.commit_ts = u64::from_be_bytes(
                    v.try_into()
                        .map_err(|_| Error::Corruption("bad snapshot commit_ts".into()))?,
                );
            }
            while stage
                .overrides
                .first()
                .is_some_and(|(ok, _)| ok.as_slice() < k)
            {
                let (ok, ov) = stage.take_override();
                self.stage_put(stage, Some(&ok), own, &ov)?;
            }
            if stage
                .overrides
                .first()
                .is_some_and(|(ok, _)| ok.as_slice() == k)
            {
                let (ok, ov) = stage.take_override();
                self.stage_put(stage, Some(&ok), ts.max(own), &ov)
            } else {
                self.stage_put(stage, Some(k), ts, v)
            }
        })?;
        if last {
            while !stage.overrides.is_empty() {
                let (ok, ov) = stage.take_override();
                self.stage_put(stage, Some(&ok), own, &ov)?;
            }
            self.stage_put(stage, None, 0, &[])?;
        }
        stage.bytes += data.len() as u64;
        stage.done = last;
        Ok(())
    }

    /// What changes whenever this range writes: its applied index, last
    /// version, session clock and catalog.
    fn write_mark(&self) -> (u64, u64, u64, u64) {
        let w = self.lock_writer();
        self.mark_of(&w)
    }

    fn mark_of(&self, w: &WriterState) -> (u64, u64, u64, u64) {
        (
            w.applied,
            w.last_version,
            w.sessions.clock,
            w.catalog_changes,
        )
    }

    /// Whether a fully received `stage` can be installed now: always with
    /// an engine of its own; with a shared one, once no memtable holds keys
    /// of the range. An error if the range wrote since the stage began, as
    /// it then never can be.
    pub fn can_install(&self, stage: &SnapshotStage) -> Result<bool> {
        if !self.shared {
            return Ok(true);
        }
        let w = self.lock_writer();
        if stage.begun != Some(self.mark_of(&w)) {
            return Err(Error::InvalidArgument(
                "the range wrote while its snapshot arrived".into(),
            ));
        }
        let (lo, hi) = self.span();
        Ok(!self.store.span_in_memtables(&lo, hi.as_deref()))
    }

    /// Replace the database with a fully received snapshot, durably. With
    /// a shared engine only this range's keys are replaced, and only if the
    /// range wrote nothing since the stage began (the deletions of its old
    /// keys were worked out from its state then): otherwise this fails. If
    /// a memtable still holds keys of the range, nothing is installed and
    /// the stage comes back: flush the engine, then try again.
    pub fn install_snapshot_stage(&self, stage: SnapshotStage) -> Result<Option<SnapshotStage>> {
        if !stage.done {
            return Err(Error::InvalidArgument("the snapshot is incomplete".into()));
        }
        let index = stage.index;
        let mut w = self.lock_writer();
        if self.shared {
            if stage.begun != Some(self.mark_of(&w)) {
                return Err(Error::InvalidArgument(
                    "the range wrote while its snapshot arrived".into(),
                ));
            }
            let (lo, hi) = self.span();
            // Holding the writer lock: nothing writes in the span meanwhile.
            if self.store.span_in_memtables(&lo, hi.as_deref()) {
                return Ok(Some(stage));
            }
            // The snapshot may hold any number of locks.
            self.locks.before(u64::MAX);
            self.store.install_range(&lo, hi.as_deref(), stage.sink)?;
        } else {
            self.locks.before(u64::MAX);
            self.store.install_sink(index, stage.sink)?;
        }
        let (catalog, state) = load_state(self.sys, &self.store)?;
        assert_eq!(state.applied, index, "snapshot install records its index");
        *self.catalog.write().expect("catalog lock poisoned") = Arc::new(catalog);
        *self.directory.write().expect("directory lock poisoned") =
            Arc::new(load_directory(self.sys, &self.store)?);
        *self.nodes.write().expect("nodes lock poisoned") =
            Arc::new(load_nodes(self.sys, &self.store)?);
        let (version, installs) = load_catalog_version(self.sys, &self.store)?;
        self.catalog_version
            .store(version, std::sync::atomic::Ordering::Release);
        self.catalog_installs
            .store(installs, std::sync::atomic::Ordering::Release);
        self.locks.after(state.locks);
        *w = state;
        Ok(None)
    }

    /// The whole database as of the last applied index, in one piece: the
    /// index and the data. For tests and tools; replicas send snapshots in
    /// chunks.
    pub fn export_snapshot(&self) -> Result<(u64, Vec<u8>)> {
        let view = self.store.read();
        let applied = view_applied(self.sys, &view)?;
        let mut out = vec![SNAPSHOT_FORMAT];
        self.scan_span(&view, None, |k, ts, v| {
            push_pair(&mut out, k, ts, v);
            Ok(true)
        })?;
        Ok((applied, out))
    }

    /// Replace the whole database with an [`Db::export_snapshot`] taken at
    /// log index `index` (term `term`), durably.
    pub fn import_snapshot(&self, data: &[u8], index: u64, term: u64) -> Result<()> {
        if data.first() != Some(&SNAPSHOT_FORMAT) {
            return Err(Error::Corruption("malformed snapshot".into()));
        }
        let mut stage = self.begin_snapshot_stage(index, term);
        self.append_snapshot_chunk(&mut stage, &data[1..], true)?;
        match self.install_snapshot_stage(stage)? {
            None => Ok(()),
            Some(_) => Err(Error::InvalidArgument(
                "a memtable holds keys of the range; flush it first".into(),
            )),
        }
    }

    /// The (index, term) of the last snapshot imported, if any.
    pub fn last_snapshot(&self) -> Result<Option<(u64, u64)>> {
        let view = self.store.read();
        Ok(match view.get(&layout::meta_key(self.sys, SNAPSHOT))? {
            Some(b) if b.len() == 16 => Some((
                u64::from_be_bytes(b[..8].try_into().expect("8 bytes")),
                u64::from_be_bytes(b[8..].try_into().expect("8 bytes")),
            )),
            Some(_) => return Err(Error::Corruption("bad snapshot meta".into())),
            None => None,
        })
    }
}

/// Format 2 gives each entry its commit timestamp (E-0125).
const SNAPSHOT_FORMAT: u8 = 2;
const SNAPSHOT: &str = "snapshot";

/// Part of a snapshot ([`Db::snapshot_chunk`]): entries in key order,
/// encoded as `u32` length and key, then `u32` length and value, the last
/// key, and whether the snapshot ends here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotChunk {
    pub data: Vec<u8>,
    pub last: Option<Vec<u8>>,
    pub done: bool,
}

/// A snapshot being received ([`Db::begin_snapshot_stage`]): chunks are
/// checked and written into new runs until the last one. Dropped before
/// it is installed, it removes what it wrote.
pub struct SnapshotStage {
    index: u64,
    sink: crate::lsm::RunSink,
    /// With a shared engine, this range's state when the stage began: its
    /// keys that the snapshot lacks are deleted.
    old: Option<ReadView>,
    /// With a shared engine, the range's write mark when the stage began.
    begun: Option<(u64, u64, u64, u64)>,
    /// Meta entries the installed state takes from the snapshot's own index
    /// and term, in key order, not yet written.
    overrides: Vec<(Vec<u8>, Vec<u8>)>,
    /// The range's last commit timestamp when the stage began.
    ts: u64,
    /// The snapshot's commit timestamp, once its entry was read.
    commit_ts: u64,
    bytes: u64,
    done: bool,
}

impl SnapshotStage {
    /// The next override to write; the history floor's value is the
    /// snapshot's commit timestamp, read by now if the snapshot has one.
    fn take_override(&mut self) -> (Vec<u8>, Vec<u8>) {
        let (k, mut v) = self.overrides.remove(0);
        if v.is_empty() {
            v = self.commit_ts.to_be_bytes().to_vec();
        }
        (k, v)
    }

    /// The log index the snapshot was taken at.
    pub fn index(&self) -> u64 {
        self.index
    }

    /// The last key received: the next chunk starts after it. (An override
    /// written in its place has the same key; deletions of old keys are
    /// only ever written before a received key, until the last chunk.)
    pub fn after(&self) -> Option<&[u8]> {
        self.sink.last()
    }

    pub fn is_done(&self) -> bool {
        self.done
    }

    /// Bytes of entries received so far.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

fn push_pair(out: &mut Vec<u8>, k: &[u8], ts: u64, v: &[u8]) {
    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
    out.extend_from_slice(k);
    out.extend_from_slice(&ts.to_le_bytes());
    out.extend_from_slice(&(v.len() as u32).to_le_bytes());
    out.extend_from_slice(v);
}

/// Call `f` on each (key, commit timestamp, value) of snapshot data,
/// refusing malformed data.
fn for_each_pair<'a>(
    mut data: &'a [u8],
    mut f: impl FnMut(&'a [u8], u64, &'a [u8]) -> Result<()>,
) -> Result<()> {
    fn bad() -> Error {
        Error::Corruption("malformed snapshot".into())
    }
    fn take<'a>(data: &mut &'a [u8]) -> Result<&'a [u8]> {
        let (l, r) = data.split_at_checked(4).ok_or_else(bad)?;
        let l = u32::from_le_bytes(l.try_into().map_err(|_| bad())?) as usize;
        let (v, r) = r.split_at_checked(l).ok_or_else(bad)?;
        *data = r;
        Ok(v)
    }
    while !data.is_empty() {
        let k = take(&mut data)?;
        let (ts, r) = data.split_first_chunk::<8>().ok_or_else(bad)?;
        data = r;
        let v = take(&mut data)?;
        f(k, u64::from_le_bytes(*ts), v)?;
    }
    Ok(())
}

/// The applied index a read view holds.
fn view_applied(sys: u32, view: &ReadView) -> Result<u64> {
    Ok(match view.get(&layout::meta_key(sys, APPLIED_INDEX))? {
        Some(b) => u64::from_be_bytes(
            b.try_into()
                .map_err(|_| Error::Corruption("bad applied_index".into()))?,
        ),
        None => 0,
    })
}

fn load_state(sys: u32, store: &Lsm) -> Result<(Catalog, WriterState)> {
    {
        let view = store.read();
        let mut catalog = Catalog::default();
        let (lo, hi) = layout::prefix_range(&layout::prefix(sys, layout::CATALOG_INDEX));
        view.scan(
            lo.as_ref().map(Vec::as_slice),
            hi.as_ref().map(Vec::as_slice),
            false,
            |_, v| {
                let def = KeyspaceDef::decode(v)?;
                catalog.by_name.insert(def.name.clone(), Arc::new(def));
                Ok(true)
            },
        )?;
        let meta_u64 = |name: &str| meta_u64_in(&view, sys, name);
        let mut sessions = Sessions::default();
        sessions.clock = meta_u64(SESSION_CLOCK)?;
        // Session ids are random: a key may continue with any byte.
        let (lo, hi) = layout::prefix_range(&layout::prefix(sys, layout::SESSION_INDEX));
        view.scan(
            lo.as_ref().map(Vec::as_slice),
            hi.as_ref().map(Vec::as_slice),
            false,
            |k, v| {
                let id = k[PREFIX_LEN..]
                    .try_into()
                    .map(u128::from_be_bytes)
                    .map_err(|_| Error::Corruption("bad session key".into()))?;
                sessions.touch(id, session::decode_header(v)?);
                Ok(true)
            },
        )?;
        let mut locks = 0;
        let (lo, hi) = layout::prefix_range(&layout::prefix(sys, layout::LOCK_INDEX));
        view.scan(
            lo.as_ref().map(Vec::as_slice),
            hi.as_ref().map(Vec::as_slice),
            false,
            |_, _| {
                locks += 1;
                Ok(true)
            },
        )?;
        let state = WriterState {
            catalog_changes: 0,
            sessions,
            last_version: meta_u64(LAST_VERSION)?,
            applied: meta_u64(APPLIED_INDEX)?,
            locks,
            commit_ts: meta_u64(COMMIT_TS)?,
            stamp: 0,
        };
        Ok((catalog, state))
    }
}

/// What [`Db::stale_transactions`] found: (anchor, id) of each abandoned
/// transaction, and the id to resume after.
pub type StaleTransactions = (Vec<(u32, u128)>, Option<u128>);

impl Db {
    /// How many keys cross-range transactions hold locked (R-TXN-6).
    pub fn lock_count(&self) -> u64 {
        self.lock_writer().locks
    }

    /// The last version assigned to any write. Versions come from one
    /// counter, so this is the database's logical write clock.
    pub fn last_version(&self) -> u64 {
        self.lock_writer().last_version
    }

    /// The commit timestamp of the last applied log entry (R-TXN-10).
    pub fn commit_ts(&self) -> u64 {
        self.lock_writer().commit_ts
    }

    /// Set the leader's stamp for the next log entry applied: its commit
    /// timestamp is this, unless that is not above the last one (R-TXN-10).
    pub fn stamp_next(&self, stamp: u64) {
        self.lock_writer().stamp = stamp;
    }

    /// The change feed retention the next commits purge by, as their log
    /// entry says; 0 for the default day (R-CDC-5).
    pub fn set_cdc_retention(&self, ms: u64) {
        self.cdc_retention
            .store(ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// The last replicated log index applied. After a crash this is the last
    /// index made durable by a [`Db::checkpoint`].
    pub fn applied_index(&self) -> u64 {
        self.lock_writer().applied
    }

    /// Start making every write so far durable, in the background. Returns
    /// the newest applied index that is already durable: a crash never
    /// loses state up to it.
    pub fn checkpoint(&self) -> Result<u64> {
        if self.shared {
            return Err(Error::InvalidArgument(
                "a shared engine is checkpointed by its owner".into(),
            ));
        }
        let w = self.lock_writer();
        // While an earlier freeze still waits for its flush, another would
        // only add a small memtable: let the flush finish.
        if self.store.frozen() == 0 && w.applied <= self.freeze_limit() {
            self.store.freeze(w.applied);
        }
        Ok(self.store.durable_tag())
    }

    /// Note that the state now reflects log index `i`, committed at `ts`:
    /// freeze the memtable once it is full. Infallible, so a write that
    /// succeeded is never reported as failed.
    fn written(&self, i: u64, ts: u64) {
        // Keep the history reads at a timestamp need (R-STOR-4).
        self.store
            .advance_horizon(ts.saturating_sub(crate::hlc::from_millis(HISTORY_MS)), ts);
        if !self.shared
            && self.store.active_bytes() >= self.store.memtable_bytes()
            && i <= self.freeze_limit()
        {
            self.store.freeze(i);
        }
    }

    /// Never let state past log index `index` become durable, until the
    /// limit is raised: a replica applies entries before its own copy of
    /// the log is durable, and after a crash the state must not be ahead
    /// of the log. The memtable may grow past its size meanwhile, by as
    /// much as the log is behind.
    pub fn limit_freezes_to(&self, index: u64) {
        self.freeze_limit
            .store(index, std::sync::atomic::Ordering::Relaxed);
    }

    fn freeze_limit(&self) -> u64 {
        self.freeze_limit.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The storage engine under this database.
    pub fn engine(&self) -> &Arc<Lsm> {
        &self.store
    }

    /// One unit of the storage engine's background work (flushing and
    /// merging). Returns whether there was any. Callers run it on a thread
    /// of their own, or in the simulator at chosen moments.
    pub fn background_work(&self) -> Result<bool> {
        self.store.background_work()
    }

    pub fn catalog(&self) -> Arc<Catalog> {
        self.catalog.read().expect("catalog lock poisoned").clone()
    }

    fn lock_writer(&self) -> std::sync::MutexGuard<'_, WriterState> {
        self.writer.lock().expect("writer lock poisoned")
    }

    // ---- keyspaces and indexes -------------------------------------------

    /// Create a keyspace. Idempotent if a keyspace with exactly these
    /// indexes already exists.
    pub fn create_keyspace(&self, name: &str, indexes: &[IndexDef]) -> Result<()> {
        self.create_keyspace_at(name, indexes, true, None)
    }

    /// [`Db::create_keyspace`] as the command at replicated log index `at`.
    /// For a database on its own: in a cluster, keyspaces are defined in
    /// the meta range's directory ([`Db::define_keyspace_at`]) and
    /// installed from there, and this would bypass the directory;
    /// `changes` says whether the keyspace keeps a change feed (R-CDC-5).
    pub fn create_keyspace_at(
        &self,
        name: &str,
        indexes: &[IndexDef],
        changes: bool,
        at: Option<u64>,
    ) -> Result<()> {
        validate_name(name)?;
        if indexes.len() > MAX_INDEXES_PER_KEYSPACE {
            return Err(Error::LimitExceeded("indexes per keyspace"));
        }
        for (i, d) in indexes.iter().enumerate() {
            validate_name(&d.name)?;
            if indexes[..i].iter().any(|o| o.name == d.name) {
                return Err(Error::InvalidArgument(format!(
                    "duplicate index name {}",
                    d.name
                )));
            }
        }
        let mut w = self.lock_writer();
        let ts = w.next_ts();
        let cat = self.catalog();
        if let Some(existing) = cat.by_name.get(name) {
            let same = existing.changes == changes
                && existing.indexes.len() == indexes.len()
                && existing
                    .indexes
                    .iter()
                    .zip(indexes)
                    .all(|(a, b)| a.name == b.name && a.unique == b.unique);
            return if same {
                Ok(())
            } else {
                Err(Error::AlreadyExists(name.to_string()))
            };
        }
        let def = KeyspaceDef {
            id: cat.next_keyspace_id(self.sys)?,
            name: name.to_string(),
            indexes: indexes
                .iter()
                .enumerate()
                .map(|(i, d)| IndexMeta {
                    id: i as u16 + 1,
                    name: d.name.clone(),
                    unique: d.unique,
                })
                .collect(),
            changes,
        };
        self.store.make_room()?;
        self.commit(ts, |tx| {
            tx.insert(&layout::catalog_key(self.sys, name), &def.encode())?;
            record_applied(self.sys, tx, at, ts)
        })?;
        // With or without a log index: the next commit goes above it.
        w.commit_ts = ts;
        if let Some(i) = at {
            w.applied = i;
            self.written(i, ts);
        }
        w.catalog_changes += 1;
        self.publish(cat, def);
        Ok(())
    }

    /// Add an index to a keyspace. Metadata only: the index starts empty and
    /// clients populate it with `add_keys` (R-DATA-7). Idempotent if an
    /// identical index exists.
    pub fn create_index(&self, keyspace: &str, index: &IndexDef) -> Result<()> {
        self.create_index_at(keyspace, index, None)
    }

    /// [`Db::create_index`] as the command at replicated log index `at`.
    pub fn create_index_at(&self, keyspace: &str, index: &IndexDef, at: Option<u64>) -> Result<()> {
        validate_name(&index.name)?;
        let mut w = self.lock_writer();
        let ts = w.next_ts();
        let cat = self.catalog();
        let ks = cat.get(keyspace)?;
        if let Some(i) = ks.indexes.iter().find(|i| i.name == index.name) {
            return if i.unique == index.unique {
                Ok(())
            } else {
                Err(Error::AlreadyExists(index.name.clone()))
            };
        }
        if ks.indexes.len() >= MAX_INDEXES_PER_KEYSPACE {
            return Err(Error::LimitExceeded("indexes per keyspace"));
        }
        let mut def = (**ks).clone();
        let id = def.indexes.iter().map(|i| i.id).max().unwrap_or(0) + 1;
        def.indexes.push(IndexMeta {
            id,
            name: index.name.clone(),
            unique: index.unique,
        });
        self.store.make_room()?;
        self.commit(ts, |tx| {
            tx.insert(&layout::catalog_key(self.sys, keyspace), &def.encode())?;
            record_applied(self.sys, tx, at, ts)
        })?;
        // With or without a log index: the next commit goes above it.
        w.commit_ts = ts;
        if let Some(i) = at {
            w.applied = i;
            self.written(i, ts);
        }
        w.catalog_changes += 1;
        self.publish(cat, def);
        Ok(())
    }

    fn publish(&self, old: Arc<Catalog>, def: KeyspaceDef) {
        let mut cat = (*old).clone();
        cat.by_name.insert(def.name.clone(), Arc::new(def));
        *self.catalog.write().expect("catalog lock poisoned") = Arc::new(cat);
    }

    // ---- writes -----------------------------------------------------------

    /// Apply `ops` in order in one durable commit. Each op succeeds or fails
    /// on its own and sees the effects of earlier ops in the batch. The outer
    /// `Err` means the commit itself failed and nothing was applied.
    pub fn write_batch(&self, ops: &[WriteOp]) -> Result<Vec<Result<WriteOutcome>>> {
        self.write_batch_at(ops, None)
    }

    /// [`Db::write_batch`] as the command at replicated log index `at`.
    pub fn write_batch_at(
        &self,
        ops: &[WriteOp],
        at: Option<u64>,
    ) -> Result<Vec<Result<WriteOutcome>>> {
        self.write_batch_from_at(ops, &[], at)
    }

    /// [`Db::write_batch_at`] for requests sent in client sessions
    /// (R-API-6): `origins` holds one entry per op, or none at all. An op in
    /// a session is executed once; a retry gets the reply it had.
    pub fn write_batch_from_at(
        &self,
        ops: &[WriteOp],
        origins: &[Option<Origin>],
        at: Option<u64>,
    ) -> Result<Vec<Result<WriteOutcome>>> {
        let ops: Vec<_> = ops.iter().cloned().map(BatchOp::Write).collect();
        Ok(self
            .apply_batch_from_at(&ops, origins, at)?
            .into_iter()
            .map(|r| match r {
                BatchResult::Write(r) => r,
                BatchResult::Txn(_) | BatchResult::Cross(_) => {
                    unreachable!("a write's result is a write's")
                }
            })
            .collect())
    }

    /// Apply a transaction (R-TXN-1) in one durable commit: if every
    /// condition holds, its operations in order, all or nothing. The outer
    /// `Err` means the commit itself failed.
    pub fn write_txn(&self, txn: &Txn) -> Result<TxnOutcome> {
        self.write_txn_at(txn, None)?
    }

    /// [`Db::write_txn`] as the command at replicated log index `at`. The
    /// outer error is a storage failure; the inner result is the request's.
    /// A transaction that is aborted, or malformed (empty or over the size
    /// limit), still records `at`.
    pub fn write_txn_at(&self, txn: &Txn, at: Option<u64>) -> Result<Result<TxnOutcome>> {
        self.write_txn_from_at(txn, None, at)
    }

    /// [`Db::write_txn_at`] for a transaction sent in a client session
    /// (R-API-6): executed once; a retry gets the reply it had.
    pub fn write_txn_from_at(
        &self,
        txn: &Txn,
        origin: Option<Origin>,
        at: Option<u64>,
    ) -> Result<Result<TxnOutcome>> {
        let ops = [BatchOp::Txn(txn.clone())];
        match self.apply_batch_from_at(&ops, &[origin], at)?.pop() {
            Some(BatchResult::Txn(r)) => Ok(r),
            _ => unreachable!("one transaction's result"),
        }
    }

    /// Apply writes and transactions in order, in one durable commit, as
    /// the command at replicated log index `at` (R-TXN-1, R-REPL-3). Each
    /// succeeds or fails on its own and sees the effects of those before
    /// it; a transaction is all or nothing. `origins` holds one entry per
    /// op, or none at all: an op in a client session is executed once, and
    /// a retry gets the reply it had (R-API-6). The outer `Err` means the
    /// commit itself failed and nothing was applied.
    pub fn apply_batch_from_at(
        &self,
        ops: &[BatchOp],
        origins: &[Option<Origin>],
        at: Option<u64>,
    ) -> Result<Vec<BatchResult>> {
        assert!(
            origins.is_empty() || origins.len() == ops.len(),
            "one origin per op, or none"
        );
        let mut guard = self.lock_writer();
        // A batch of nothing only records an applied index (a new leader's
        // empty entries, which replicas record when they like): it commits
        // nothing, so it keeps the commit timestamp. A committing resolve
        // writes its part at the transaction's commit timestamp, so the
        // entry commits at or above it (R-TXN-10).
        let first = if ops.is_empty() {
            guard.commit_ts
        } else {
            guard.next_ts()
        };
        let ts = ops.iter().fold(first, |t, op| match op {
            BatchOp::Cross(CrossOp::Resolve {
                commit: true, ts, ..
            }) => t.max(*ts),
            _ => t,
        });
        let cat = self.catalog();
        let mut version = guard.last_version;
        let mut clock = guard.sessions.clock;
        let mut locks = guard.locks;
        let mut touched = Vec::new();
        let prev = guard.commit_ts;
        self.store.make_room()?;
        let results = self.commit(ts, |w| {
            let mut results = Vec::with_capacity(ops.len());
            for (i, op) in ops.iter().enumerate() {
                let origin = origins.get(i).copied().flatten();
                let admission = match origin {
                    None => Admission::Execute,
                    Some(o) if !guard.sessions.contains(o.session) => {
                        Admission::Refuse(Error::SessionExpired)
                    }
                    Some(o) => {
                        clock += 1;
                        touched.push((o.session, clock));
                        w.insert(
                            &layout::session_key(self.sys, o.session),
                            &session::encode_header(clock),
                        )?;
                        let key = layout::reply_key(self.sys, o.session, session::slot(o.seq));
                        w.get_with(&key, |slot| session::admit(true, o, slot))??
                    }
                };
                let result = match (op, admission) {
                    (BatchOp::Write(_), Admission::Answer(Remembered::Write(r))) => {
                        BatchResult::Write(r)
                    }
                    (BatchOp::Txn(_), Admission::Answer(Remembered::Txn(r))) => BatchResult::Txn(r),
                    (BatchOp::Write(_), Admission::Answer(Remembered::Txn(_))) => {
                        BatchResult::Write(Err(reused()))
                    }
                    (BatchOp::Txn(_), Admission::Answer(Remembered::Write(_))) => {
                        BatchResult::Txn(Err(reused()))
                    }
                    (BatchOp::Cross(_), Admission::Answer(_)) => BatchResult::Cross(Err(reused())),
                    (BatchOp::Write(_), Admission::Refuse(e)) => BatchResult::Write(Err(e)),
                    (BatchOp::Txn(_), Admission::Refuse(e)) => BatchResult::Txn(Err(e)),
                    (BatchOp::Cross(_), Admission::Refuse(e)) => BatchResult::Cross(Err(e)),
                    (BatchOp::Cross(op), Admission::Execute) => {
                        let r = crate::cross::apply(
                            w,
                            self.sys,
                            &cat,
                            op,
                            ts,
                            &mut version,
                            &mut locks,
                        );
                        if let Err(e) = &r
                            && fatal(e)
                        {
                            return Err(e.clone());
                        }
                        BatchResult::Cross(r)
                    }
                    (BatchOp::Write(op), Admission::Execute) if locks > 0 => {
                        // Locks are held: the write waits for any it meets,
                        // and so is not remembered.
                        let before = version;
                        w.track_reads();
                        let sp = w.savepoint();
                        let r = apply(w, &cat, op, &mut version, Some(ts));
                        match self.settle(w, sp, r, |r| r.is_ok(), &mut version, before)? {
                            Err(e @ Error::Locked { .. }) => BatchResult::Write(Err(e)),
                            r => {
                                if let Some(o) = origin {
                                    remember(self.sys, w, o, &Remembered::Write(r.clone()))?;
                                }
                                BatchResult::Write(r)
                            }
                        }
                    }
                    (BatchOp::Write(op), Admission::Execute) => {
                        let r = apply(w, &cat, op, &mut version, Some(ts));
                        // A storage error inside an op poisons the whole
                        // batch: nothing is committed.
                        if let Err(e) = &r
                            && fatal(e)
                        {
                            return Err(e.clone());
                        }
                        if let Some(o) = origin {
                            remember(self.sys, w, o, &Remembered::Write(r.clone()))?;
                        }
                        BatchResult::Write(r)
                    }
                    (BatchOp::Txn(txn), Admission::Execute) => {
                        let r = match crate::model::check_txn(txn) {
                            Err(e) => Err(e),
                            Ok(()) if locks > 0 => {
                                let before = version;
                                w.track_reads();
                                let sp = w.savepoint();
                                let r = txn_in(w, &cat, txn, &mut version, Some(ts));
                                let keep = |r: &Result<TxnOutcome>| {
                                    matches!(r, Ok(TxnOutcome::Committed(_)))
                                };
                                match self.settle(w, sp, r, keep, &mut version, before)? {
                                    Err(e @ Error::Locked { .. }) => {
                                        results.push(BatchResult::Txn(Err(e)));
                                        continue;
                                    }
                                    r => r,
                                }
                            }
                            Ok(()) => {
                                let before = version;
                                let sp = w.savepoint();
                                let r = txn_in(w, &cat, txn, &mut version, Some(ts))?;
                                if let TxnOutcome::Aborted(_) = r {
                                    w.rollback(sp);
                                    version = before;
                                } else {
                                    w.release(sp);
                                }
                                Ok(r)
                            }
                        };
                        if let Some(o) = origin {
                            remember(self.sys, w, o, &Remembered::Txn(r.clone()))?;
                        }
                        BatchResult::Txn(r)
                    }
                };
                results.push(result);
            }
            if version != guard.last_version {
                w.insert(
                    &layout::meta_key(self.sys, LAST_VERSION),
                    &version.to_be_bytes(),
                )?;
            }
            if clock != guard.sessions.clock {
                w.insert(
                    &layout::meta_key(self.sys, SESSION_CLOCK),
                    &clock.to_be_bytes(),
                )?;
            }
            self.purge_markers(w, &cat, prev, ts)?;
            record_applied(self.sys, w, at, ts)?;
            // Last before the commit, which is all that follows.
            self.locks.before(locks);
            Ok(results)
        })?;
        guard.last_version = version;
        guard.sessions.clock = clock;
        guard.locks = locks;
        self.locks.after(locks);
        for (id, at) in touched {
            guard.sessions.touch(id, at);
        }
        // With or without a log index: the next commit goes above it.
        guard.commit_ts = ts;
        if let Some(i) = at {
            guard.applied = i;
            self.written(i, ts);
        }
        Ok(results)
    }

    /// Apply an entry that changes nothing but the commit timestamp, as the
    /// command at log index `at`: an idle range's leader proposes one so
    /// that the range's resolved timestamp keeps up (R-TXN-10).
    pub fn advance_at(&self, at: Option<u64>) -> Result<()> {
        let mut guard = self.lock_writer();
        let ts = guard.next_ts();
        let prev = guard.commit_ts;
        let cat = self.catalog();
        self.store.make_room()?;
        self.commit(ts, |w| {
            self.purge_markers(w, &cat, prev, ts)?;
            record_applied(self.sys, w, at, ts)
        })?;
        guard.commit_ts = ts;
        if let Some(i) = at {
            guard.applied = i;
            self.written(i, ts);
        }
        Ok(())
    }

    /// Register a client session (R-API-6), as the command at log index
    /// `at`. Registering a known session only marks it used. When the table
    /// is full, the session used least recently is evicted with its replies.
    pub fn register_session_at(&self, id: u128, at: Option<u64>) -> Result<()> {
        let mut guard = self.lock_writer();
        let ts = guard.next_ts();
        let clock = guard.sessions.clock + 1;
        let evict = if !guard.sessions.contains(id) && guard.sessions.len() >= MAX_SESSIONS {
            guard.sessions.oldest()
        } else {
            None
        };
        self.store.make_room()?;
        self.commit(ts, |w| {
            if let Some(old) = evict {
                w.remove(&layout::session_key(self.sys, old))?;
                let (lo, hi) = (
                    layout::reply_key(self.sys, old, 0),
                    layout::reply_key(self.sys, old, u16::MAX),
                );
                let mut slots = Vec::new();
                w.base()
                    .scan(Bound::Included(&lo), Bound::Included(&hi), false, |k, _| {
                        slots.push(k.to_vec());
                        Ok(true)
                    })?;
                for k in slots {
                    w.remove(&k)?;
                }
            }
            w.insert(
                &layout::session_key(self.sys, id),
                &session::encode_header(clock),
            )?;
            w.insert(
                &layout::meta_key(self.sys, SESSION_CLOCK),
                &clock.to_be_bytes(),
            )?;
            record_applied(self.sys, w, at, ts)
        })?;
        if let Some(old) = evict {
            guard.sessions.remove(old);
        }
        guard.sessions.clock = clock;
        guard.sessions.touch(id, clock);
        // With or without a log index: the next commit goes above it.
        guard.commit_ts = ts;
        if let Some(i) = at {
            guard.applied = i;
            self.written(i, ts);
        }
        Ok(())
    }

    /// How many client sessions are registered.
    pub fn sessions(&self) -> usize {
        self.lock_writer().sessions.len()
    }

    /// Convenience: one op in its own commit.
    pub fn write(&self, op: WriteOp) -> Result<WriteOutcome> {
        self.write_batch(std::slice::from_ref(&op))?
            .pop()
            .expect("one result per op")
    }

    /// Finish an operation run on savepoint `sp` with its reads tracked,
    /// while cross-range transactions hold locks (R-TXN-6). If it touched a
    /// locked key it is undone and its result is `Locked`. Otherwise it is
    /// kept if `keep` says so, and undone if not. A fatal error is returned
    /// as is, to poison the batch.
    fn settle<T>(
        &self,
        w: &mut WriteView,
        sp: crate::lsm::Savepoint,
        r: Result<T>,
        keep: impl Fn(&Result<T>) -> bool,
        version: &mut u64,
        before: u64,
    ) -> Result<Result<T>> {
        let reads = w.take_reads();
        if let Err(e) = &r
            && fatal(e)
        {
            w.rollback(sp);
            return Err(e.clone());
        }
        let written = w.written();
        let keys = reads
            .iter()
            .map(Vec::as_slice)
            .chain(written.iter().map(|(k, _)| &k[..]))
            .filter(|k| crate::cross::is_user(self.sys, k));
        if let Some(l) = crate::cross::first_lock(w, self.sys, keys, None)? {
            w.rollback(sp);
            *version = before;
            return Ok(Err(locked_error(l)));
        }
        if keep(&r) {
            w.release(sp);
        } else {
            w.rollback(sp);
            *version = before;
        }
        Ok(r)
    }

    /// `Locked` if a cross-range transaction holds the lock on storage key
    /// `key` (R-TXN-6), read in `view`.
    fn check_lock(&self, view: &crate::lsm::ReadView, key: &[u8]) -> Result<()> {
        match view.get(&layout::lock_key(self.sys, key))? {
            None => Ok(()),
            Some(l) => {
                let (anchor, id, age) = crate::cross::decode_lock(&l)?;
                Err(Error::Locked { anchor, id, age })
            }
        }
    }

    /// The record at `pk_enc`, or `Locked` (R-TXN-6) if `locks`.
    fn read_unlocked(
        &self,
        view: &crate::lsm::ReadView,
        locks: bool,
        ks: &KeyspaceDef,
        pk_enc: &[u8],
    ) -> Result<Option<Record>> {
        if locks {
            self.check_lock(view, &layout::record_key(ks.id, pk_enc))?;
        }
        read_record(view, ks, pk_enc)
    }

    /// `Locked` if a cross-range transaction holds any key of keyspace
    /// `ks` (R-TXN-6): a scan waits for all of them.
    fn check_keyspace_locks(&self, view: &crate::lsm::ReadView, ks: u32) -> Result<()> {
        let lo = layout::lock_key(self.sys, &ks.to_be_bytes());
        let hi = layout::lock_key(self.sys, &(ks + 1).to_be_bytes());
        let mut found = None;
        view.scan(Bound::Included(&lo), Bound::Excluded(&hi), false, |_, v| {
            found = Some(crate::cross::decode_lock(v)?);
            Ok(false)
        })?;
        match found {
            None => Ok(()),
            Some((anchor, id, age)) => Err(Error::Locked { anchor, id, age }),
        }
    }

    // ---- reads ------------------------------------------------------------

    pub fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>> {
        let (view, locks) = self.locks.read(&self.store);
        self.get_in(&view, locks, keyspace, pk)
    }

    /// Exact lookup on a unique index.
    pub fn get_by(&self, keyspace: &str, index: &str, key: &Tuple) -> Result<Option<Record>> {
        let (view, locks) = self.locks.read(&self.store);
        self.get_by_in(&view, locks, keyspace, index, key)
    }

    /// The commit timestamp of the latest state applied, read without
    /// waiting for the writer.
    pub fn applied_ts(&self) -> Result<u64> {
        meta_u64_in(&self.store.read(), self.sys, COMMIT_TS)
    }

    /// Keep the history of snapshot `ts` for a scan that reads at it, for
    /// [`PIN_IDLE_MS`] from `now` (a timestamp), and never more than
    /// [`PIN_MAX_MS`] past `ts` (R-CONS-2, E-0152). Every range sharing
    /// this engine keeps it. False if it cannot: the snapshot is too old
    /// already, or too many are pinned; the scan then has only the plain
    /// history window.
    pub fn hold_snapshot(&self, ts: u64, now: u64) -> bool {
        let until = now
            .saturating_add(crate::hlc::from_millis(PIN_IDLE_MS))
            .min(ts.saturating_add(crate::hlc::from_millis(PIN_MAX_MS)));
        until > now
            && self
                .store
                .pin(ts, until, crate::hlc::from_millis(PIN_MARGIN_MS))
    }

    /// The snapshot timestamp a scan cursor reads at (R-CONS-2).
    pub fn scan_cursor_ts(cursor: &[u8]) -> Result<u64> {
        Ok(split_cursor(cursor)?.0)
    }

    /// [`Db::get`], with the commit timestamp of the state read
    /// (R-CONS-4).
    pub fn get_ts(&self, keyspace: &str, pk: &Tuple) -> Result<(Option<Record>, u64)> {
        let (view, locks) = self.locks.read(&self.store);
        let r = self.get_in(&view, locks, keyspace, pk)?;
        Ok((r, meta_u64_in(&view, self.sys, COMMIT_TS)?))
    }

    /// Many records of one keyspace, all from one state, with its commit
    /// timestamp (R-API-8). Stops after the record that brings the values
    /// read to `max_bytes`, so the result may be shorter than `pks`; it
    /// always has at least one record.
    pub fn get_many_ts(
        &self,
        keyspace: &str,
        pks: &[Tuple],
        max_bytes: usize,
    ) -> Result<(Vec<Option<Record>>, u64)> {
        let (view, locks) = self.locks.read(&self.store);
        let r = get_many_in(pks, max_bytes, |pk| self.get_in(&view, locks, keyspace, pk))?;
        Ok((r, meta_u64_in(&view, self.sys, COMMIT_TS)?))
    }

    /// [`Db::get_by`], with the commit timestamp of the state read
    /// (R-CONS-4).
    pub fn get_by_ts(
        &self,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<(Option<Record>, u64)> {
        let (view, locks) = self.locks.read(&self.store);
        let r = self.get_by_in(&view, locks, keyspace, index, key)?;
        Ok((r, meta_u64_in(&view, self.sys, COMMIT_TS)?))
    }

    /// A page of a scan. Every page reads the state of the first one
    /// (R-CONS-2): its cursor carries that state's commit timestamp, and
    /// the next page reads at it ([`Db::at`]).
    pub fn scan(&self, req: &ScanRequest) -> Result<ScanPage> {
        match req.cursor.as_deref() {
            None => {
                let (view, locks) = self.locks.read(&self.store);
                let ts = meta_u64_in(&view, self.sys, COMMIT_TS)?;
                self.scan_in(&view, locks, ts, None, req)
            }
            Some(c) => {
                let (ts, key) = split_cursor(c)?;
                let at = self.at(ts)?;
                self.scan_in(&at.view, false, ts, Some(key), req)
            }
        }
    }

    /// The range's state at commit timestamp `ts`, to read from (R-STOR-4,
    /// R-CONS-3). `NotResolved` if a change may still commit at or below
    /// `ts`, and `SnapshotExpired` if `ts` is below the history this
    /// replica keeps. Its reads never meet locks: whatever commits later
    /// commits above `ts`.
    ///
    /// The catalog is the current one: a keyspace or index created after
    /// `ts` reads as empty there.
    pub fn at(&self, ts: u64) -> Result<At<'_>> {
        let now = self.store.read();
        let (resolved, holder) = self.resolved_in(&now)?;
        if ts > resolved {
            // Below the last commit, only an unresolved part stands in the
            // way: wait for its transaction, as for a lock.
            if let Some(intent) = holder
                && ts <= self.commit_ts_in(&now)?
                && let Some((anchor, id, age)) =
                    crate::cross::intent_holder(&now, self.sys, &intent)?
            {
                return Err(Error::Locked { anchor, id, age });
            }
            return Err(Error::NotResolved { resolved });
        }
        if ts < self.floor_in(&now)? {
            return Err(Error::SnapshotExpired);
        }
        Ok(At {
            db: self,
            view: now.at(ts),
            ts,
        })
    }

    /// The range's resolved timestamp (R-TXN-10): no change will ever
    /// commit at or below it.
    pub fn resolved_ts(&self) -> Result<u64> {
        Ok(self.resolved_in(&self.store.read())?.0)
    }

    /// Cross-range transactions with a part prepared here that began
    /// before `older_than` (in the coordinator's milliseconds, a lock's
    /// `age`), as (anchor, id): ones whose coordinator has most likely
    /// given up, for recovery (R-TXN-6). Visits at most `visit` intents
    /// from just after transaction `after`; the second value is where the
    /// next call resumes, `None` once it reached the end.
    pub fn stale_transactions(
        &self,
        older_than: u64,
        after: Option<u128>,
        visit: usize,
    ) -> Result<StaleTransactions> {
        let view = self.store.read();
        let (lo, hi) = layout::prefix_range(&layout::prefix(self.sys, layout::INTENT_INDEX));
        let lo = match after {
            Some(id) => Bound::Excluded(layout::xtxn_key(self.sys, layout::INTENT_INDEX, id)),
            None => lo,
        };
        let (mut stale, mut seen, mut last) = (Vec::new(), 0, None);
        view.scan(as_ref(&lo), as_ref(&hi), false, |k, v| {
            if seen == visit {
                return Ok(false);
            }
            seen += 1;
            let id = k
                .len()
                .checked_sub(16)
                .and_then(|at| k[at..].try_into().ok())
                .map(u128::from_be_bytes)
                .ok_or_else(|| Error::Corruption("intent key".into()))?;
            last = Some(id);
            if let Some((anchor, holder, age)) = crate::cross::intent_holder(&view, self.sys, v)?
                && age < older_than
            {
                stale.push((anchor, holder));
            }
            Ok(true)
        })?;
        let next = if seen == visit { last } else { None };
        Ok((stale, next))
    }

    /// The oldest timestamp this replica can read the range at (R-STOR-4).
    pub fn history_floor(&self) -> Result<u64> {
        self.floor_in(&self.store.read())
    }

    /// Check the change feeds against the records, reading the whole range
    /// (for tests and the simulator): in a keyspace that keeps a feed,
    /// each live record has exactly one entry, live, at its version's
    /// commit timestamp, and each deleted one at most one, a delete marker
    /// at the timestamp its marker holds; other keyspaces have none
    /// (R-CDC-1, R-CDC-5).
    pub fn check_changes(&self) -> Result<()> {
        use std::collections::BTreeMap;
        let view = self.store.read();
        let cat = self.catalog();
        let bad = |m: String| Err(Error::Corruption(format!("change feed: {m}")));
        // (ks, pk) -> the record's commit timestamp.
        let mut records = BTreeMap::new();
        // (ks, pk) -> [(ts, kind)].
        type Entries = BTreeMap<(u32, Vec<u8>), Vec<(u64, u8)>>;
        let mut entries = Entries::new();
        let mut markers = BTreeMap::new();
        let changes = layout::prefix(self.sys, layout::CHANGES_INDEX);
        let deleted = layout::prefix(self.sys, layout::DELETED_INDEX);
        let mut err = None;
        self.scan_span(&view, None, |k, ts, v| {
            let rest = |p: &[u8]| k.strip_prefix(p).filter(|r| r.len() >= 4);
            if let Some((ks, pk)) = layout::parse_record_key(k) {
                records.insert((ks, pk.to_vec()), ts);
            } else if let Some(r) = rest(&changes) {
                let ks = u32::from_be_bytes(r[..4].try_into().expect("4 bytes"));
                match (r.get(4..12), v) {
                    // An entry is committed at the timestamp it names, so
                    // a read at any timestamp sees it with its record.
                    (Some(t), [kind])
                        if u64::from_be_bytes(t.try_into().expect("8 bytes")) == ts =>
                    {
                        entries
                            .entry((ks, r[12..].to_vec()))
                            .or_default()
                            .push((ts, *kind))
                    }
                    _ => err = Some(format!("bad entry {k:02x?} at {ts}")),
                }
            } else if let Some(r) = rest(&deleted) {
                let ks = u32::from_be_bytes(r[..4].try_into().expect("4 bytes"));
                match <[u8; 8]>::try_from(v).map(u64::from_be_bytes) {
                    Ok(t) if t == ts => {
                        markers.insert((ks, r[4..].to_vec()), t);
                    }
                    _ => err = Some(format!("bad marker {k:02x?} at {ts}")),
                }
            }
            Ok(true)
        })?;
        if let Some(e) = err {
            return bad(e);
        }
        let feed = |ks: u32| cat.by_id(ks).is_some_and(|d| d.changes);
        for (key, ts) in &records {
            if !feed(key.0) {
                continue;
            }
            match entries.remove(key).as_deref() {
                Some([(t, layout::CHANGE_LIVE)]) if t == ts => {}
                e => return bad(format!("record {key:02x?} at {ts}: entries {e:?}")),
            }
            if markers.contains_key(key) {
                return bad(format!("live record {key:02x?} has a delete marker"));
            }
        }
        for (key, ts) in &markers {
            match entries.remove(key).as_deref() {
                Some([(t, layout::CHANGE_DELETED)]) if t == ts && feed(key.0) => {}
                e => return bad(format!("marker {key:02x?} at {ts}: entries {e:?}")),
            }
        }
        match entries.into_iter().next() {
            Some((key, e)) => bad(format!("entries {e:?} for {key:02x?}, with no record")),
            None => Ok(()),
        }
    }

    /// The last commit timestamp in `view`, or just below the lowest
    /// prepare timestamp of an unresolved part: its resolve commits at or
    /// above that. With the stored intent of that part, if one sets it.
    fn resolved_in(&self, view: &crate::lsm::ReadView) -> Result<(u64, Option<Vec<u8>>)> {
        let mut resolved = self.commit_ts_in(view)?;
        let mut holder = None;
        let (lo, hi) = layout::prefix_range(&layout::prefix(self.sys, layout::INTENT_INDEX));
        view.scan(as_ref(&lo), as_ref(&hi), false, |_, v| {
            let below = crate::cross::intent_ts(v)?.saturating_sub(1);
            if below < resolved {
                resolved = below;
                holder = Some(v.to_vec());
            }
            Ok(true)
        })?;
        Ok((resolved, holder))
    }

    fn commit_ts_in(&self, view: &crate::lsm::ReadView) -> Result<u64> {
        meta_u64_in(view, self.sys, COMMIT_TS)
    }

    /// The oldest timestamp the range reads exactly at in `view`, taken
    /// just before. A flush or compaction drops a version only for a newer
    /// one of the same key at or below its horizon, so a read at `ts` is
    /// exact unless the range committed in (`ts`, horizon]: from the
    /// horizon on, or from the range's last commit if earlier (an idle or
    /// lagging range on an engine others move on). Never below the last
    /// installed snapshot's commit timestamp, under which the range holds
    /// newest versions only.
    fn floor_in(&self, view: &crate::lsm::ReadView) -> Result<u64> {
        // The horizon after taking the view: a flush or compaction whose
        // runs are in it raised the horizon before installing them.
        let kept = self.store.horizon().min(self.commit_ts_in(view)?);
        Ok(kept.max(meta_u64_in(view, self.sys, HISTORY_FLOOR)?))
    }

    fn get_in(
        &self,
        view: &crate::lsm::ReadView,
        locks: bool,
        keyspace: &str,
        pk: &Tuple,
    ) -> Result<Option<Record>> {
        let cat = self.catalog();
        let ks = cat.get(keyspace)?;
        let pk_enc = encode_key(pk)?;
        if locks {
            self.check_lock(view, &layout::record_key(ks.id, &pk_enc))?;
        }
        read_record(view, ks, &pk_enc)
    }

    fn get_by_in(
        &self,
        view: &crate::lsm::ReadView,
        locks: bool,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<Option<Record>> {
        let cat = self.catalog();
        let ks = cat.get(keyspace)?;
        let idx = ks.index(index)?;
        if !idx.unique {
            return Err(Error::InvalidArgument(format!(
                "get_by needs a unique index; {index} is not unique"
            )));
        }
        let key_enc = key.encode();
        if key_enc.len() > MAX_KEY_BYTES {
            return Err(Error::LimitExceeded("key size"));
        }
        let entry = layout::unique_entry_key(ks.id, idx.id, &key_enc);
        if locks {
            self.check_lock(view, &entry)?;
        }
        match view.get(&entry)? {
            None => Ok(None),
            Some(pk_enc) => match self.read_unlocked(view, locks, ks, &pk_enc)? {
                Some(r) => Ok(Some(r)),
                None => Err(Error::Corruption(format!(
                    "index {index} points to a missing record"
                ))),
            },
        }
    }

    /// A page of `req` read in `view`, the state at commit timestamp `ts`,
    /// after `cursor` (a storage key) if set; `req.cursor` is not read.
    fn scan_in(
        &self,
        view: &crate::lsm::ReadView,
        locks: bool,
        ts: u64,
        cursor: Option<&[u8]>,
        req: &ScanRequest,
    ) -> Result<ScanPage> {
        let cat = self.catalog();
        let ks = cat.get(&req.keyspace)?;
        let idx: Option<&IndexMeta> = req.index.as_deref().map(|i| ks.index(i)).transpose()?;
        if req.limit == 0 {
            return Err(Error::InvalidArgument(
                "scan limit must be at least 1".into(),
            ));
        }
        if req.limit > MAX_SCAN_LIMIT {
            return Err(Error::LimitExceeded("scan limit"));
        }
        let index_id = idx.map_or(PRIMARY_INDEX, |i| i.id);
        let (mut lo, mut hi) = layout::storage_bounds(ks.id, index_id, &req.start, &req.end);
        if let Some(c) = cursor {
            if !c.starts_with(&layout::prefix(ks.id, index_id)) {
                return Err(Error::InvalidArgument(
                    "cursor does not belong to this scan".into(),
                ));
            }
            if req.reverse {
                hi = Bound::Excluded(c.to_vec());
            } else {
                lo = Bound::Excluded(c.to_vec());
            }
        }
        if locks {
            self.check_keyspace_locks(view, ks.id)?;
        }
        let mut items = Vec::new();
        let mut bytes = 0usize;
        let mut last_key: Option<Vec<u8>> = None;
        let limit = req.limit as usize;
        view.scan(as_ref(&lo), as_ref(&hi), req.reverse, |k, v| {
            let rest = &k[PREFIX_LEN..];
            let item = match idx {
                None => {
                    let pk_enc = &rest[..rest.len() - 1];
                    let pk = Tuple::decode(pk_enc)?;
                    ScanItem {
                        key: pk.clone(),
                        record: to_record(ks, pk, StoredRecord::decode(v)?)?,
                    }
                }
                Some(i) => {
                    let (ikey, used) = Tuple::decode_prefix(rest)?;
                    if rest.get(used) != Some(&SEP) {
                        return Err(Error::Corruption("malformed index entry".into()));
                    }
                    let pk_enc = if i.unique { v } else { &rest[used + 1..] };
                    let record = read_record(view, ks, pk_enc)?.ok_or_else(|| {
                        Error::Corruption(format!("index {} points to a missing record", i.name))
                    })?;
                    ScanItem { key: ikey, record }
                }
            };
            bytes += item.record.value.len();
            items.push(item);
            last_key = Some(k.to_vec());
            Ok(items.len() < limit && bytes < MAX_SCAN_BYTES)
        })?;
        let full = items.len() >= limit || bytes >= MAX_SCAN_BYTES;
        Ok(ScanPage {
            items,
            ts,
            cursor: if full {
                last_key.map(|k| [&ts.to_be_bytes()[..], &k].concat())
            } else {
                None
            },
        })
    }
}

/// Read `pks` in order with `get` until the values read reach
/// `max_bytes` (R-API-8).
fn get_many_in(
    pks: &[Tuple],
    max_bytes: usize,
    mut get: impl FnMut(&Tuple) -> Result<Option<Record>>,
) -> Result<Vec<Option<Record>>> {
    if pks.len() > crate::limits::MAX_BATCH_OPS {
        return Err(Error::LimitExceeded("batch size"));
    }
    let mut out = Vec::with_capacity(pks.len());
    let mut bytes = 0;
    for pk in pks {
        if bytes >= max_bytes {
            break;
        }
        let r = get(pk)?;
        bytes += r.as_ref().map_or(0, |r| r.value.len());
        out.push(r);
    }
    Ok(out)
}

/// The range's state at one commit timestamp ([`Db::at`]).
pub struct At<'a> {
    db: &'a Db,
    pub(crate) view: crate::lsm::ReadView,
    ts: u64,
}

impl At<'_> {
    /// The commit timestamp read at.
    pub fn ts(&self) -> u64 {
        self.ts
    }

    pub fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>> {
        self.db.get_in(&self.view, false, keyspace, pk)
    }

    /// [`Db::get_many_ts`] at this timestamp.
    pub fn get_many(
        &self,
        keyspace: &str,
        pks: &[Tuple],
        max_bytes: usize,
    ) -> Result<Vec<Option<Record>>> {
        get_many_in(pks, max_bytes, |pk| self.get(keyspace, pk))
    }

    /// Exact lookup on a unique index.
    pub fn get_by(&self, keyspace: &str, index: &str, key: &Tuple) -> Result<Option<Record>> {
        self.db.get_by_in(&self.view, false, keyspace, index, key)
    }

    /// A page of a scan at this timestamp; a cursor must come from a
    /// page at the same one.
    pub fn scan(&self, req: &ScanRequest) -> Result<ScanPage> {
        let key = match req.cursor.as_deref() {
            None => None,
            Some(c) => match split_cursor(c)? {
                (ts, key) if ts == self.ts => Some(key),
                _ => {
                    return Err(Error::InvalidArgument(
                        "cursor from a scan at another timestamp".into(),
                    ));
                }
            },
        };
        self.db.scan_in(&self.view, false, self.ts, key, req)
    }
}

/// A scan cursor: the commit timestamp its scan reads at, then the last
/// storage key it returned.
fn split_cursor(c: &[u8]) -> Result<(u64, &[u8])> {
    match c.split_first_chunk::<8>() {
        Some((ts, key)) => Ok((u64::from_be_bytes(*ts), key)),
        None => Err(Error::InvalidArgument("malformed scan cursor".into())),
    }
}

/// A `u64` meta value of range `sys` in `view`, 0 if unset.
fn meta_u64_in(view: &crate::lsm::ReadView, sys: u32, name: &str) -> Result<u64> {
    match view.get(&layout::meta_key(sys, name))? {
        Some(b) => Ok(u64::from_be_bytes(
            b.try_into()
                .map_err(|_| Error::Corruption(format!("bad {name}")))?,
        )),
        None => Ok(0),
    }
}

fn as_ref(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match b {
        Bound::Included(v) => Bound::Included(v.as_slice()),
        Bound::Excluded(v) => Bound::Excluded(v.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn fatal(e: &Error) -> bool {
    matches!(e, Error::Storage(_) | Error::Corruption(_))
}

fn reused() -> Error {
    Error::InvalidArgument("sequence number already used by another kind of request".into())
}

fn remember(sys: u32, w: &mut WriteView, o: Origin, r: &Remembered) -> Result<()> {
    w.insert(
        &layout::reply_key(sys, o.session, session::slot(o.seq)),
        &session::encode_reply(o.seq, r),
    )
}

/// A well-formed transaction within one write. Storage errors are `Err`;
/// everything else is an outcome, and an aborted one leaves writes in `w`
/// for the caller to discard.
/// `feed`: as for [`apply`].
pub(crate) fn txn_in(
    w: &mut WriteView,
    cat: &Catalog,
    txn: &Txn,
    version: &mut u64,
    feed: Option<u64>,
) -> Result<TxnOutcome> {
    let fatal = |e: &Error| matches!(e, Error::Storage(_) | Error::Corruption(_));
    let mut failed = Vec::new();
    for (i, c) in txn.conditions.iter().enumerate() {
        match condition_version(w, cat, c) {
            Ok(current_version) => {
                if !c.cond.holds(current_version) {
                    failed.push((
                        TxnPart::Condition(i),
                        Error::ConditionFailed { current_version },
                    ));
                }
            }
            Err(e) if fatal(&e) => return Err(e),
            Err(e) => failed.push((TxnPart::Condition(i), e)),
        }
    }
    if !failed.is_empty() {
        return Ok(TxnOutcome::Aborted(failed));
    }
    let mut outcomes = Vec::with_capacity(txn.ops.len());
    for (i, op) in txn.ops.iter().enumerate() {
        match apply(w, cat, op, version, feed) {
            Ok(o) => outcomes.push(o),
            Err(e) if fatal(&e) => return Err(e),
            Err(e) => return Ok(TxnOutcome::Aborted(vec![(TxnPart::Op(i), e)])),
        }
    }
    Ok(TxnOutcome::Committed(outcomes))
}

/// The current version of the record a transaction condition names.
fn condition_version(w: &WriteView, cat: &Catalog, c: &TxnCondition) -> Result<Option<u64>> {
    let ks = cat.get(&c.keyspace)?;
    let pk_enc = match &c.target {
        Target::Pk(pk) => encode_key(pk)?,
        Target::Unique { index, key } => {
            let idx = ks.index(index)?;
            if !idx.unique {
                return Err(Error::InvalidArgument(format!(
                    "a condition by index needs a unique index; {index} is not unique"
                )));
            }
            let key_enc = key.encode();
            if key_enc.len() > MAX_KEY_BYTES {
                return Err(Error::LimitExceeded("key size"));
            }
            match w.get(&layout::unique_entry_key(ks.id, idx.id, &key_enc))? {
                None => return Ok(None),
                Some(pk) => pk,
            }
        }
    };
    match w.get(&layout::record_key(ks.id, &pk_enc))? {
        Some(b) => Ok(Some(StoredRecord::decode(&b)?.version)),
        None if matches!(c.target, Target::Unique { .. }) => Err(Error::Corruption(
            "a unique index entry points to a missing record".into(),
        )),
        None => Ok(None),
    }
}

/// Record the log index `at` a commit applies, with its commit timestamp
/// `ts` (R-TXN-10).
///
/// The commit timestamp is stored even with no log index: reads at a
/// timestamp and scan cursors take it from the stored state, and it must
/// survive a reopen.
fn record_applied(sys: u32, w: &mut WriteView, at: Option<u64>, ts: u64) -> Result<()> {
    if let Some(i) = at {
        w.insert(&layout::meta_key(sys, APPLIED_INDEX), &i.to_be_bytes())?;
    }
    w.insert(&layout::meta_key(sys, COMMIT_TS), &ts.to_be_bytes())
}

fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::InvalidArgument("names must not be empty".into()));
    }
    if name.len() > MAX_NAME_BYTES {
        return Err(Error::LimitExceeded("name length"));
    }
    Ok(())
}

/// Validate and encode a primary or secondary key.
fn encode_key(t: &Tuple) -> Result<Vec<u8>> {
    if t.is_empty() {
        return Err(Error::InvalidArgument(
            "keys need at least one component".into(),
        ));
    }
    let enc = t.encode();
    if enc.len() > MAX_KEY_BYTES {
        return Err(Error::LimitExceeded("key size"));
    }
    Ok(enc)
}

pub(crate) fn read_record(
    view: &ReadView,
    ks: &KeyspaceDef,
    pk_enc: &[u8],
) -> Result<Option<Record>> {
    // Decoded in place, so the stored bytes are copied once, not twice.
    let stored = view.get_with(&layout::record_key(ks.id, pk_enc), |b| {
        b.map(StoredRecord::decode).transpose()
    })??;
    match stored {
        None => Ok(None),
        Some(s) => Ok(Some(to_record(ks, Tuple::decode(pk_enc)?, s)?)),
    }
}

fn to_record(ks: &KeyspaceDef, pk: Tuple, s: StoredRecord) -> Result<Record> {
    let mut keys = Vec::with_capacity(s.keys.len());
    for (id, k) in &s.keys {
        keys.push((ks.index_by_id(*id)?.name.clone(), k));
    }
    keys.sort();
    let keys = keys
        .into_iter()
        .map(|(index, k)| {
            Ok(IndexKey {
                index,
                key: Tuple::decode(k)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Record {
        pk,
        value: s.value,
        version: s.version,
        keys,
    })
}

type KeySet = Vec<(u16, Vec<u8>)>;

/// Validate keys and convert them into a sorted, duplicate-free key set.
fn resolve_keys(ks: &KeyspaceDef, keys: &[IndexKey]) -> Result<KeySet> {
    let mut out = Vec::with_capacity(keys.len());
    for k in keys {
        let idx = ks.index(&k.index)?;
        out.push((idx.id, encode_key(&k.key)?));
    }
    out.sort();
    out.dedup();
    if out.len() > MAX_KEYS_PER_RECORD {
        return Err(Error::LimitExceeded("keys per record"));
    }
    Ok(out)
}

/// Apply one op inside a write transaction. All validation happens before
/// the first mutation, so a failed op leaves no trace. `feed` is the
/// commit timestamp to record the change at in the keyspace's change feed
/// (R-CDC-1); `None` in a cross-range prepare, whose resolve records it.
fn apply(
    w: &mut WriteView,
    cat: &Catalog,
    op: &WriteOp,
    version: &mut u64,
    feed: Option<u64>,
) -> Result<WriteOutcome> {
    let ks = cat.get(op.keyspace())?;
    let (pk, cond) = match op {
        WriteOp::Put { pk, cond, .. }
        | WriteOp::AddKeys { pk, cond, .. }
        | WriteOp::RemoveKeys { pk, cond, .. }
        | WriteOp::Delete { pk, cond, .. }
        | WriteOp::Add { pk, cond, .. } => (pk, cond),
    };
    let pk_enc = encode_key(pk)?;
    // Stateless validation.
    let request_keys = match op {
        WriteOp::Put { value, keys, .. } => {
            if value.len() > MAX_VALUE_BYTES {
                return Err(Error::LimitExceeded("value size"));
            }
            keys.as_ref().map(|k| resolve_keys(ks, k)).transpose()?
        }
        WriteOp::AddKeys { keys, .. } | WriteOp::RemoveKeys { keys, .. } => {
            Some(resolve_keys(ks, keys)?)
        }
        WriteOp::Add { min, max, .. } => {
            check_add(*min, *max)?;
            None
        }
        WriteOp::Delete { .. } => None,
    };
    // Stateful checks.
    let rkey = layout::record_key(ks.id, &pk_enc);
    let (current, current_ts) = w.get_ts_with(&rkey, |b| match b {
        Some((t, b)) => StoredRecord::decode(b).map(|r| (Some(r), Some(t))),
        None => Ok((None, None)),
    })??;
    let current_version = current.as_ref().map(|r| r.version);
    // The change feed entry to move, and where to (R-CDC-1): the record's
    // latest state is at its version's commit timestamp, or this commit's
    // if this commit wrote it.
    let feed = feed.filter(|_| ks.changes).map(|ts| ChangeAt {
        ts,
        prev: current_ts.map(|t| t.unwrap_or(ts)),
    });
    if let Some(c) = cond
        && !c.holds(current_version)
    {
        return Err(Error::ConditionFailed { current_version });
    }
    let old_keys: KeySet = current.as_ref().map(|r| r.keys.clone()).unwrap_or_default();
    let (new_keys, value) = match op {
        WriteOp::Put { value, .. } => (
            request_keys.unwrap_or_else(|| old_keys.clone()),
            value.clone(),
        ),
        WriteOp::Add {
            delta, min, max, ..
        } => {
            let sum = apply_add(current.as_ref().map(|r| &r.value[..]), *delta, *min, *max)?;
            if let Some(c) = &feed {
                note_change(w, ks.id, &pk_enc, c, true)?;
            }
            *version += 1;
            w.insert(
                &rkey,
                &StoredRecord {
                    version: *version,
                    keys: old_keys,
                    value: encode_number(sum).to_vec(),
                }
                .encode(),
            )?;
            return Ok(WriteOutcome::Added {
                version: *version,
                value: sum,
            });
        }
        WriteOp::AddKeys { .. } | WriteOp::RemoveKeys { .. } => {
            let cur = current.ok_or(Error::NotFound)?;
            let req = request_keys.expect("validated above");
            let mut merged: KeySet = if matches!(op, WriteOp::AddKeys { .. }) {
                old_keys.iter().chain(req.iter()).cloned().collect()
            } else {
                old_keys
                    .iter()
                    .filter(|k| !req.contains(k))
                    .cloned()
                    .collect()
            };
            merged.sort();
            merged.dedup();
            if merged.len() > MAX_KEYS_PER_RECORD {
                return Err(Error::LimitExceeded("keys per record"));
            }
            (merged, cur.value)
        }
        WriteOp::Delete { .. } => {
            if current.is_none() {
                return Ok(WriteOutcome::Deleted { existed: false });
            }
            update_index_entries(w, ks, &pk_enc, &old_keys, &Vec::new())?;
            if let Some(c) = &feed {
                if current_ts == Some(None) && w.base().get(&rkey)?.is_none() {
                    // Created by this commit and gone again: nothing
                    // changed, so the feed stays as the commit found it.
                    unnote_change(w, ks.id, &pk_enc, c.ts)?;
                } else {
                    note_change(w, ks.id, &pk_enc, c, false)?;
                }
            }
            w.remove(&rkey)?;
            return Ok(WriteOutcome::Deleted { existed: true });
        }
    };
    update_index_entries(w, ks, &pk_enc, &old_keys, &new_keys)?;
    if let Some(c) = &feed {
        note_change(w, ks.id, &pk_enc, c, true)?;
    }
    *version += 1;
    w.insert(
        &rkey,
        &StoredRecord {
            version: *version,
            keys: new_keys,
            value,
        }
        .encode(),
    )?;
    Ok(WriteOutcome::Written { version: *version })
}

/// Where a record's change feed entry moves: to commit timestamp `ts`,
/// from `prev`, the commit timestamp of its live version (`None`: it has
/// none, and may have a delete marker).
pub(crate) struct ChangeAt {
    pub ts: u64,
    pub prev: Option<u64>,
}

/// Put the change feed of keyspace `ks`'s record `pk_enc` back as the
/// commit at `ts` found it, the record having been created and deleted in
/// it: drop the entry at `ts`, and keep any older delete marker.
fn unnote_change(w: &mut WriteView, ks: u32, pk_enc: &[u8], ts: u64) -> Result<()> {
    w.revert(&layout::change_key(ks, ts, pk_enc));
    let dk = layout::deleted_key(ks, pk_enc);
    w.revert(&dk);
    if let Some(m) = w.base().get(&dk)? {
        let t = m
            .as_slice()
            .try_into()
            .map(u64::from_be_bytes)
            .map_err(|_| Error::Corruption("bad delete marker".into()))?;
        w.revert(&layout::change_key(ks, t, pk_enc));
    }
    Ok(())
}

/// Move the change feed entry of keyspace `ks`'s record `pk_enc` to the
/// commit at `c.ts`, as `live` or deleted (R-CDC-1). A deletion leaves a
/// marker; a later write of the key removes it. Called only for a record
/// that changes.
pub(crate) fn note_change(
    w: &mut WriteView,
    ks: u32,
    pk_enc: &[u8],
    c: &ChangeAt,
    live: bool,
) -> Result<()> {
    let old = match c.prev {
        Some(t) => Some(t),
        None => {
            let dk = layout::deleted_key(ks, pk_enc);
            let marker = w.get_untracked(&dk)?;
            if marker.is_some() && live {
                w.remove(&dk)?;
            }
            marker
                .map(|m| {
                    m.as_slice()
                        .try_into()
                        .map(u64::from_be_bytes)
                        .map_err(|_| Error::Corruption("bad delete marker".into()))
                })
                .transpose()?
        }
    };
    if let Some(t) = old
        && t != c.ts
    {
        w.remove(&layout::change_key(ks, t, pk_enc))?;
    }
    let kind = if live {
        layout::CHANGE_LIVE
    } else {
        layout::CHANGE_DELETED
    };
    w.insert(&layout::change_key(ks, c.ts, pk_enc), &[kind])?;
    if !live {
        w.insert(&layout::deleted_key(ks, pk_enc), &c.ts.to_be_bytes())?;
    }
    Ok(())
}

/// Move the record's index entries from `old` to `new`. Checks unique
/// constraints before mutating anything.
fn update_index_entries(
    w: &mut WriteView,
    ks: &KeyspaceDef,
    pk_enc: &[u8],
    old: &KeySet,
    new: &KeySet,
) -> Result<()> {
    let added: Vec<_> = new.iter().filter(|k| !old.contains(k)).collect();
    let removed: Vec<_> = old.iter().filter(|k| !new.contains(k)).collect();
    for (id, key) in &added {
        let idx = ks.index_by_id(*id)?;
        if idx.unique
            && let Some(owner) = w.get(&layout::unique_entry_key(ks.id, *id, key))?
            && owner != pk_enc
        {
            return Err(Error::UniqueViolation {
                index: idx.name.clone(),
            });
        }
    }
    for (id, key) in removed {
        let unique = ks.index_by_id(*id)?.unique;
        let k = if unique {
            layout::unique_entry_key(ks.id, *id, key)
        } else {
            layout::nonunique_entry_key(ks.id, *id, key, pk_enc)
        };
        w.remove(&k)?;
    }
    for (id, key) in added {
        if ks.index_by_id(*id)?.unique {
            w.insert(&layout::unique_entry_key(ks.id, *id, key), pk_enc)?;
        } else {
            w.insert(&layout::nonunique_entry_key(ks.id, *id, key, pk_enc), &[])?;
        }
    }
    Ok(())
}

fn locked_error(l: crate::types::CrossOutcome) -> Error {
    match l {
        crate::types::CrossOutcome::Locked { anchor, id, age } => Error::Locked { anchor, id, age },
        other => unreachable!("first_lock returns Locked, not {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader holds its view while the range commits on: a view taken
    /// while a cross-range part holds a key still meets the lock after the
    /// part resolves and the range holds no lock any more, instead of
    /// reading the value from before the transaction (T-066).
    // spec: R-CONS-1, R-TXN-6
    #[test]
    fn a_view_from_before_a_resolve_still_meets_its_lock() {
        let db = Db::open(
            Arc::new(crate::vfs::SimVfs::new()),
            "state",
            DbOptions::default(),
        )
        .unwrap();
        db.create_keyspace("k", &[]).unwrap();
        let pk = crate::tuple![1u64];
        let put = |v: u8| WriteOp::Put {
            keyspace: "k".into(),
            pk: pk.clone(),
            value: vec![v],
            keys: None,
            cond: None,
        };
        let base = db.applied_index();
        let apply = |i: u64, op: BatchOp| {
            db.stamp_next(i * 100);
            db.apply_batch_from_at(&[op], &[], Some(base + i)).unwrap();
        };
        let (_, locks) = db.locks.read(&db.store);
        assert!(!locks, "none held: reads skip the lock table");
        apply(1, BatchOp::Write(put(1)));
        let part = Txn {
            conditions: Vec::new(),
            ops: vec![put(2)],
        };
        let prepare = CrossOp::Prepare {
            id: 5,
            anchor: 1,
            age: 1,
            part,
            participants: Vec::new(),
        };
        apply(2, BatchOp::Cross(prepare));
        let (before, locks) = db.locks.read(&db.store);
        let resolve = CrossOp::Resolve {
            id: 5,
            commit: true,
            at: 0,
            ts: 200,
        };
        apply(3, BatchOp::Cross(resolve));
        assert_eq!(db.lock_count(), 0);
        assert!(locks, "taken while a part held a key");
        assert!(matches!(
            db.get_in(&before, locks, "k", &pk),
            Err(Error::Locked { id: 5, .. })
        ));
        assert!(matches!(
            db.scan_in(
                &before,
                locks,
                200,
                None,
                &ScanRequest::prefix("k", None, crate::tuple![], 10)
            ),
            Err(Error::Locked { id: 5, .. })
        ));
        // A view taken after has the part's write, and skips the lock table.
        let (after, locks) = db.locks.read(&db.store);
        assert!(!locks);
        let got = db.get_in(&after, locks, "k", &pk).unwrap().unwrap();
        assert_eq!(got.value, vec![2]);
    }

    /// A lock laid while a reader takes its view counts, though the count
    /// was 0 when the reader looked, and again once it is released (E-0204).
    // spec: R-TXN-6
    #[test]
    fn a_lock_laid_while_a_view_is_taken_counts() {
        let count = LockCount::new(0);
        let ((), locks) = count.around(|| count.before(1));
        assert!(locks, "raised while the view was taken");
        let ((), locks) = count.around(|| count.after(0));
        assert!(locks, "released while the view was taken");
        let ((), locks) = count.around(|| ());
        assert!(!locks, "none held, none laid");
    }
}
