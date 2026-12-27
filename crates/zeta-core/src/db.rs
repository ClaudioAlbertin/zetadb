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

use crate::catalog::{Catalog, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout::PREFIX_LEN;
use crate::limits::MAX_NAME_BYTES;
use crate::lsm::{Lsm, LsmOptions, ReadView, WriteView};
use crate::session::Sessions;
use crate::types::IndexDef;
use crate::vfs::Vfs;
use crate::{layout, session};

mod batch;
mod changes;
mod expiry;
mod meta;
mod nodes;
mod ops;
mod order;
mod placement;
mod read;
mod snapshot;
mod write;
pub use batch::{Did, Job, Todo, Tried};
pub(crate) use changes::{ChangeAt, note_change};
pub(crate) use expiry::{expired, released};
pub use meta::{CatalogInstall, Directory};
use meta::{load_catalog_version, load_directory, validate_keyspace};
use nodes::load_nodes;
pub use nodes::{MAX_NODE_CHANGE, MAX_ZONE_BYTES, NodeChange, NodeInfo, Nodes};
pub(crate) use ops::{Counters, txn_in};
pub use order::OrderRow;
use placement::load_placement;
pub use placement::{Place, Placed, PlacedReplica, Placement, PlacementChange, SLOT_BITS};
pub(crate) use read::read_record;
pub use read::{At, Moment, StaleTransactions};
pub use snapshot::{SnapshotChunk, SnapshotStage};

pub type DbOptions = LsmOptions;

pub struct Db {
    store: Arc<Lsm>,
    /// Whether other ranges share the engine ([`Db::open_range`]). Then the
    /// engine's owner decides when memtables freeze, and a snapshot
    /// replaces only this range's keys.
    shared: bool,
    /// Whether the node holds a replica of the range ([`Db::set_held`]).
    held: std::sync::atomic::AtomicBool,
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
    /// The meta range's table of placements: empty in every other range.
    placement: RwLock<Arc<Placement>>,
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
    /// From when on the engine keeps this range's history in any case
    /// ([`Lsm::hold`]). An ordered group has versions above its commit
    /// timestamp already, and may need those before them until it gets there,
    /// for reads and for transactions with an earlier place, even if other
    /// ranges are long past it.
    needed_from: Arc<std::sync::atomic::AtomicU64>,
    /// Expired records deleted since the database was opened (R-OBS-1).
    expired: std::sync::atomic::AtomicU64,
    /// Commits since then, to see whether anything was written meanwhile.
    commits: std::sync::atomic::AtomicU64,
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
    /// Client sessions (R-API-6), indexed from their headers.
    sessions: Sessions,
    /// The last version assigned.
    last_version: u64,
    /// As in [`Counters`] (R-API-9).
    next_expiry_ms: u64,
    expiry_passed_locked: bool,
    /// Whether the last purge of delete markers left some (R-CDC-5).
    purge_behind: bool,
    /// The last replicated log index applied (0 outside replication).
    applied: u64,
    /// Keys locked by cross-range transactions (R-TXN-6).
    locks: u64,
    /// The commit timestamp of the last applied log entry (R-TXN-10).
    commit_ts: u64,
    /// The leader's stamp on the entry about to be applied, if set.
    stamp: u64,
    /// Whether the group's order decides what commits when
    /// ([`Db::begin_order`]).
    ordered: bool,
}

impl WriterState {
    /// For [`Db::needed_from`].
    fn needs(&self) -> u64 {
        match self.ordered {
            true => self.commit_ts,
            false => u64::MAX,
        }
    }

    /// The commit timestamp of the next applied entry: its leader's stamp,
    /// but always above the last one, so that commit timestamps match on
    /// every replica and increase within the range (R-TXN-10). Only the
    /// order moves that of an ordered group.
    fn next_ts(&self) -> u64 {
        if self.ordered {
            return self.commit_ts;
        }
        // Saturating: a timestamp never wraps to below the last one.
        self.stamp.max(self.commit_ts.saturating_add(1))
    }

    /// What the next commit counts on from.
    fn counters(&self) -> Counters {
        Counters {
            version: self.last_version,
            step: 1,
            next_expiry_ms: self.next_expiry_ms,
            expiry_passed_locked: self.expiry_passed_locked,
            expired: 0,
            met_expired: false,
        }
    }

    /// Keep what a commit has counted.
    fn count(&mut self, n: &Counters) {
        self.last_version = n.version;
        self.next_expiry_ms = n.next_expiry_ms;
        self.expiry_passed_locked = n.expiry_passed_locked;
    }
}

const LAST_VERSION: &str = "last_version";
const SESSION_CLOCK: &str = "session_clock";
const PURGE_BEHIND: &str = "purge_behind";
const ORDERED: &str = "ordered";
const APPLIED_INDEX: &str = "applied_index";
const COMMIT_TS: &str = "commit_ts";
/// The commit timestamp of the last snapshot installed: the range holds no
/// history below it (R-STOR-4). Sorts after `COMMIT_TS`, so an install
/// meets the snapshot's commit timestamp before it writes this.
const HISTORY_FLOOR: &str = "history_floor";
/// While the range is empty after [`Db::begin_wipe`]: the log index it was at.
const WIPED_AT: &str = "wiped_at";
/// A snapshot is pinned only while it is at least this far above the
/// horizon (see [`crate::lsm::Lsm::pin`]).
pub const PIN_MARGIN_MS: u64 = 5_000;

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
        let db = Db::load(store, layout::META_RANGE, false)?;
        // Each flushed memtable ends with the write that recorded its tag.
        let (tag, applied) = (db.store.durable_tag(), db.applied_index());
        if tag != applied {
            return Err(Error::Corruption(format!(
                "durable state is at index {tag} but records index {applied}"
            )));
        }
        Ok(db)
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
        Db::load(store, range, true)
    }

    /// The database of range `range`, as `store` holds it.
    fn load(store: Arc<Lsm>, range: u32, shared: bool) -> Result<Db> {
        let sys = layout::system_ks(range);
        let (catalog, state) = load_state(sys, &store)?;
        let directory = load_directory(sys, &store)?;
        let nodes = load_nodes(sys, &store)?;
        let placement = load_placement(sys, &store)?;
        let (catalog_version, catalog_installs) = load_catalog_version(sys, &store)?;
        let needed_from = store.hold(layout::range_prefix(range));
        needed_from.store(state.needs(), std::sync::atomic::Ordering::Release);
        Ok(Db {
            needed_from,
            store,
            shared,
            held: std::sync::atomic::AtomicBool::new(true),
            sys,
            pinned: Mutex::new(None),
            freeze_limit: std::sync::atomic::AtomicU64::new(u64::MAX),
            catalog: RwLock::new(Arc::new(catalog)),
            directory: RwLock::new(Arc::new(directory)),
            nodes: RwLock::new(Arc::new(nodes)),
            placement: RwLock::new(Arc::new(placement)),
            cdc_retention: std::sync::atomic::AtomicU64::new(0),
            catalog_version: std::sync::atomic::AtomicU64::new(catalog_version),
            catalog_installs: std::sync::atomic::AtomicU64::new(catalog_installs),
            locks: LockCount::new(state.locks),
            writer: Mutex::new(state),
            expired: std::sync::atomic::AtomicU64::new(0),
            commits: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Run `f` as one atomic engine commit. A range sharing the engine
    /// builds its writes outside the engine's write lock, so ranges
    /// applied on different threads build theirs at once (R-PERF-4): its
    /// keys are its own, and its writes are serialized by `writer` or by
    /// the one thread applying it.
    fn commit<T>(&self, ts: u64, f: impl FnOnce(&mut WriteView) -> Result<T>) -> Result<T> {
        self.count_commit();
        if self.shared {
            self.store.write_disjoint(ts, f)
        } else {
            self.store.write_at(ts, f)
        }
    }

    fn count_commit(&self) {
        self.commits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// This range's keys in the engine: `[lo, hi)`, or to the end.
    fn span(&self) -> (Vec<u8>, Option<Vec<u8>>) {
        layout::range_span(layout::range_of(self.sys))
    }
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
            sessions,
            last_version: meta_u64(LAST_VERSION)?,
            next_expiry_ms: expiry::first_expiry(&view, sys, 0)?,
            expiry_passed_locked: false,
            purge_behind: meta_u64(PURGE_BEHIND)? != 0,
            applied: meta_u64(APPLIED_INDEX)?,
            locks,
            commit_ts: meta_u64(COMMIT_TS)?,
            stamp: 0,
            ordered: meta_u64(ORDERED)? != 0,
        };
        Ok((catalog, state))
    }
}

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

    /// Expired records this database has deleted since it was opened
    /// (R-API-9, R-OBS-1).
    pub fn expired_records(&self) -> u64 {
        self.expired.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Changes whenever this range writes. Two equal ones under the writer
    /// lock say that it did not in between.
    fn write_mark(&self) -> u64 {
        self.commits.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn count_expired(&self, n: u64) {
        if n > 0 {
            self.expired
                .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Whether delete markers past the retention are left to purge, which
    /// the next entry does more of (R-CDC-5).
    pub fn purge_behind(&self) -> bool {
        self.lock_writer().purge_behind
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

    /// Note that the state now reflects a commit at `ts`, of log index `at`
    /// if it came from the log: then the memtable is frozen once it is
    /// full. Infallible, so a write that succeeded is never reported as
    /// failed.
    fn committed(&self, w: &mut WriterState, at: Option<u64>, ts: u64) {
        // With or without a log index: the next commit goes above it.
        w.commit_ts = ts;
        self.needed_from
            .store(w.needs(), std::sync::atomic::Ordering::Release);
        let Some(i) = at else { return };
        w.applied = i;
        // Keep the history reads at a timestamp need (R-STOR-4).
        let kept = crate::hlc::from_millis(self.store.options().history_ms);
        self.store.advance_horizon(ts.saturating_sub(kept), ts);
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
        validate_keyspace(name, indexes)?;
        let mut w = self.lock_writer();
        let ts = w.next_ts();
        let cat = self.catalog();
        if let Some(existing) = cat.by_name.get(name) {
            return if existing.is_same(indexes, changes) {
                Ok(())
            } else {
                Err(Error::AlreadyExists(name.to_string()))
            };
        }
        let def = KeyspaceDef::new(cat.next_keyspace_id(self.sys)?, name, indexes, changes);
        self.store.make_room()?;
        self.commit(ts, |tx| {
            tx.insert(&layout::catalog_key(self.sys, name), &def.encode())?;
            record_applied(self.sys, tx, at, ts)
        })?;
        self.committed(&mut w, at, ts);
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
        let Some(def) = ks.with_index(index)? else {
            return Ok(());
        };
        self.store.make_room()?;
        self.commit(ts, |tx| {
            tx.insert(&layout::catalog_key(self.sys, keyspace), &def.encode())?;
            record_applied(self.sys, tx, at, ts)
        })?;
        self.committed(&mut w, at, ts);
        self.publish(cat, def);
        Ok(())
    }

    fn publish(&self, old: Arc<Catalog>, def: KeyspaceDef) {
        let mut cat = (*old).clone();
        cat.by_name.insert(def.name.clone(), Arc::new(def));
        *self.catalog.write().expect("catalog lock poisoned") = Arc::new(cat);
    }
}

/// A `u64` meta value of range `sys` in `view`, 0 if unset.
fn meta_u64_in(view: &ReadView, sys: u32, name: &str) -> Result<u64> {
    view.get_with(&layout::meta_key(sys, name), |b| match b {
        Some(b) => Ok(u64::from_be_bytes(
            b.try_into()
                .map_err(|_| Error::Corruption(format!("bad {name}")))?,
        )),
        None => Ok(0),
    })?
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

fn as_ref(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match b {
        Bound::Included(v) => Bound::Included(v.as_slice()),
        Bound::Excluded(v) => Bound::Excluded(v.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{BatchOp, CrossOp, ScanRequest, Txn, WriteOp};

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
            ttl_ms: None,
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
            db.get_in(&before, locks.then_some(&before), 200, "k", &pk),
            Err(Error::Locked(l)) if l.holder.id == 5
        ));
        assert!(matches!(
            db.scan_in(
                &before,
                locks.then_some(&before),
                200,
                None,
                &ScanRequest::prefix("k", None, crate::tuple![], 10)
            ),
            Err(Error::Locked(l)) if l.holder.id == 5
        ));
        // A view taken after has the part's write, and skips the lock table.
        let (after, locks) = db.locks.read(&db.store);
        assert!(!locks);
        let got = db
            .get_in(&after, locks.then_some(&after), 200, "k", &pk)
            .unwrap()
            .unwrap();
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
