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

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, RwLock};

use crate::catalog::{Catalog, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout::PREFIX_LEN;
use crate::limits::MAX_NAME_BYTES;
use crate::lsm::{Lsm, LsmOptions, ReadView, WriteView};
use crate::session::{Aside, Sessions, Unstored};
use crate::types::{IndexDef, Origin};
use crate::vfs::Vfs;
use crate::{layout, session};

mod batch;
mod changes;
mod expiry;
mod filter;
mod meta;
mod nodes;
mod ops;
mod order;
mod placement;
mod read;
pub mod shard;
mod snapshot;
mod write;
pub use batch::{Did, Job, Keep, Todo, Tried};
pub use meta::{CatalogInstall, Directory};
use meta::{load_catalog_version, load_directory, validate_keyspace};
use nodes::load_nodes;
pub use nodes::{MAX_NODE_CHANGE, MAX_ZONE_BYTES, NodeChange, NodeInfo, Nodes};
use ops::Counters;
pub use order::OrderRow;
use placement::load_placement;
pub use placement::{Place, Placed, PlacedReplica, Placement, PlacementChange, SLOT_BITS};
pub use read::At;
pub(crate) use read::read_record;
pub use snapshot::{SnapshotChunk, SnapshotStage};

pub type DbOptions = LsmOptions;

pub struct Db {
    store: Arc<Lsm>,
    /// Whether other groups share the engine ([`Db::open_group`]). Then the
    /// engine's owner decides when memtables freeze, and a snapshot
    /// replaces only this group's keys.
    shared: bool,
    /// The group this database holds, and the number that what is its own lies
    /// under (`layout::system_ks`). Its shards have numbers of their own.
    sys: u32,
    /// The state pinned for a snapshot being sent.
    pinned: Mutex<Option<snapshot::Pinned>>,
    /// The memtable is frozen (so later made durable) only at applied
    /// indexes up to here: see [`Db::limit_freezes_to`].
    freeze_limit: std::sync::atomic::AtomicU64,
    /// What it owns, for the other groups of the engine to see.
    own: Arc<shard::Owner>,
    /// The meta group's directory: empty in every other group.
    directory: RwLock<Arc<Directory>>,
    /// The meta group's table of nodes: empty in every other group.
    nodes: RwLock<Arc<Nodes>>,
    /// The meta group's table of placements: empty in every other group.
    placement: RwLock<Arc<Placement>>,
    /// The change feed retention of the entry being applied (R-CDC-5).
    cdc_retention: std::sync::atomic::AtomicU64,
    /// The directory version this group's catalog matches (R-PART-6).
    catalog_version: std::sync::atomic::AtomicU64,
    /// How many installs this group's catalog has applied.
    catalog_installs: std::sync::atomic::AtomicU64,
    /// Held for the duration of every write.
    writer: Mutex<WriterState>,
    /// From when on the engine keeps this group's history in any case
    /// ([`Lsm::hold`]). An ordered group has versions above its commit
    /// timestamp already, and may need those before them until it gets there,
    /// for reads and for transactions with an earlier place, even if other
    /// groups are long past it.
    needed_from: Arc<std::sync::atomic::AtomicU64>,
    /// Expired records deleted since the database was opened (R-OBS-1).
    expired: std::sync::atomic::AtomicU64,
    /// Commits since then, to see whether anything was written meanwhile.
    commits: std::sync::atomic::AtomicU64,
}

struct WriterState {
    /// The client sessions of each shard (R-API-6), indexed from their
    /// headers.
    sessions: BTreeMap<u32, Sessions>,
    /// What of them is not in the engine yet ([`Db::store_sessions`]).
    unstored: Unstored,
    /// What belongs to memtables that are frozen and is stored by their
    /// flushes, the newest last.
    aside: Vec<Arc<Aside>>,
    /// The last version assigned.
    last_version: u64,
    /// As in [`Counters`] (R-API-9).
    next_expiry_ms: u64,
    /// Whether the last purge of delete markers left some (R-CDC-5).
    purge_behind: bool,
    /// The last replicated log index applied (0 outside replication).
    applied: u64,
    /// The commit timestamp of the last applied log entry (R-TXN-10).
    commit_ts: u64,
    /// The leader's stamp on the entry about to be applied, if set.
    stamp: u64,
    /// Whether the group's order decides what commits when
    /// ([`Db::begin_order`]).
    ordered: bool,
}

impl WriterState {
    /// Whether the session that a request was sent in is known.
    fn knows(&self, o: &Origin) -> bool {
        let sessions = self.sessions.get(&o.shard);
        sessions.is_some_and(|s| s.contains(o.session))
    }

    /// `f` of the number and the reply in the slot of `o`, if the engine may
    /// not have it yet.
    fn reply<R>(&self, o: Origin, f: impl FnOnce(u64, &[u8]) -> R) -> Option<R> {
        if let Some((seq, reply)) = self.unstored.get(o) {
            return Some(f(*seq, reply));
        }
        for a in self.aside.iter().rev() {
            if let Some((seq, reply)) = a.get().get(o) {
                return Some(f(*seq, reply));
            }
        }
        None
    }

    /// For [`Db::needed_from`].
    fn needs(&self) -> u64 {
        match self.ordered {
            true => self.commit_ts,
            false => u64::MAX,
        }
    }

    /// The commit timestamp of the next applied entry: its leader's stamp,
    /// but always above the last one, so that commit timestamps match on
    /// every replica and increase within the group (R-TXN-10). Only the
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
            expired: 0,
            met_expired: false,
            unheld: false,
        }
    }

    /// Keep what a commit has counted.
    fn count(&mut self, n: &Counters) {
        self.last_version = n.version;
        self.next_expiry_ms = n.next_expiry_ms;
    }
}

const LAST_VERSION: &str = "last_version";
const PURGE_BEHIND: &str = "purge_behind";
const ORDERED: &str = "ordered";
const APPLIED_INDEX: &str = "applied_index";
const COMMIT_TS: &str = "commit_ts";
/// The commit timestamp of the last snapshot installed: the group holds no
/// history below it (R-STOR-4). Sorts after `COMMIT_TS`, so an install
/// meets the snapshot's commit timestamp before it writes this.
const HISTORY_FLOOR: &str = "history_floor";
/// While the group is empty after [`Db::begin_wipe`]: the log index it was at.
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
        let db = Db::load(store, layout::META_GROUP, false)?;
        // Each flushed memtable ends with the write that recorded its tag.
        let (tag, applied) = (db.store.durable_tag(), db.applied_index());
        if tag != applied {
            return Err(Error::Corruption(format!(
                "durable state is at index {tag} but records index {applied}"
            )));
        }
        Ok(db)
    }

    /// Open group `group` of an engine that other groups share (R-STOR-5).
    /// Its state is what the engine holds durably for it: the caller
    /// replays the group's log from [`Db::applied_index`]. Freezing the
    /// shared memtable is the caller's: it must never make a group's state
    /// durable ahead of that group's log ([`Db::limit_freezes_to`]
    /// explains why), so this database never freezes it.
    pub fn open_group(store: Arc<Lsm>, group: u32) -> Result<Db> {
        if group >= layout::MAX_GROUPS {
            return Err(Error::LimitExceeded("groups"));
        }
        Db::load(store, group, true)
    }

    /// The database of group `group`, as `store` holds it.
    fn load(store: Arc<Lsm>, group: u32, shared: bool) -> Result<Db> {
        let sys = layout::system_ks(group);
        let (catalog, state, whole) = load_state(sys, &store)?;
        let own = Arc::new(shard::Owner::new(catalog, whole));
        if shared {
            store.owners.join(group, &own);
        }
        let directory = load_directory(sys, &store)?;
        let nodes = load_nodes(sys, &store)?;
        let placement = load_placement(sys, &store)?;
        let (catalog_version, catalog_installs) = load_catalog_version(sys, &store)?;
        let needed_from = Arc::new(std::sync::atomic::AtomicU64::new(state.needs()));
        let db = Db {
            needed_from,
            store,
            shared,
            sys,
            pinned: Mutex::new(None),
            freeze_limit: std::sync::atomic::AtomicU64::new(u64::MAX),
            own,
            directory: RwLock::new(Arc::new(directory)),
            nodes: RwLock::new(Arc::new(nodes)),
            placement: RwLock::new(Arc::new(placement)),
            cdc_retention: std::sync::atomic::AtomicU64::new(0),
            catalog_version: std::sync::atomic::AtomicU64::new(catalog_version),
            catalog_installs: std::sync::atomic::AtomicU64::new(catalog_installs),
            writer: Mutex::new(state),
            expired: std::sync::atomic::AtomicU64::new(0),
            commits: std::sync::atomic::AtomicU64::new(0),
        };
        db.hold(sys);
        for d in db.catalog().by_name.values() {
            db.hold(d.id);
        }
        Ok(db)
    }

    /// Let the engine keep the history that this group needs of what lies
    /// under `id`, before anything is written there.
    fn hold(&self, id: u32) {
        self.store.hold(id.to_be_bytes(), &self.needed_from);
    }

    /// Run `f` as one atomic engine commit. A group sharing the engine
    /// builds its writes outside the engine's write lock, so groups
    /// applied on different threads build theirs at once (R-PERF-4): its
    /// keys are its own, and its writes are serialized by `writer` or by
    /// the one thread applying it.
    fn commit<T>(&self, ts: u64, f: impl FnOnce(&mut WriteView) -> Result<T>) -> Result<T> {
        self.count_commit();
        let r = if self.shared {
            self.store.write_disjoint(ts, f)
        } else {
            self.store.write_at(ts, f)
        };
        if r.is_err() {
            // It may have been to delete expired records, which are still there.
            for ks in self.catalog().by_name.values() {
                ks.first_expiry.set(0);
            }
        }
        r
    }

    fn count_commit(&self) {
        self.commits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The numbers that group `sys`'s keys lie under in `view`, in order: its own,
/// and those of its shards.
fn ids_in(view: &ReadView, sys: u32) -> Result<Vec<u32>> {
    let shards = shards_in(view, sys)?;
    let ids = shards.into_iter().map(|(id, _)| id);
    Ok(std::iter::once(sys).chain(ids).collect())
}

/// The shards that group `sys` says it owns, each with its term.
fn shards_in(view: &ReadView, sys: u32) -> Result<Vec<(u32, u32)>> {
    let mut shards = Vec::new();
    let (lo, hi) = layout::prefix_range(&layout::prefix(sys, layout::SHARDS_INDEX));
    view.scan(as_ref(&lo), as_ref(&hi), false, |k, v| {
        let shard = shard_entry(k, v);
        shards.push(shard.ok_or_else(|| Error::Corruption("bad shard entry".into()))?);
        Ok(true)
    })?;
    Ok(shards)
}

/// The shard that an entry of a group's list of them names, and its term;
/// `None` for any other entry.
fn shard_entry(k: &[u8], v: &[u8]) -> Option<(u32, u32)> {
    let id = layout::parse_shard_key(k).filter(|id| *id >= layout::FIRST_SHARD)?;
    Some((id, u32::from_be_bytes(v.try_into().ok()?)))
}

/// Write the definition of a shard that group `sys` owns.
fn put_shard(w: &mut WriteView, sys: u32, def: &KeyspaceDef) -> Result<()> {
    w.insert(&layout::shard_key(sys, def.id), &def.term.to_be_bytes())?;
    w.insert(&layout::definition_key(def.id), &def.encode())
}

/// The sessions of a shard, from their headers.
fn sessions_in(view: &ReadView, shard: u32) -> Result<Sessions> {
    let mut sessions = Sessions::default();
    // Session ids are random: a key may continue with any byte.
    let (lo, hi) = layout::prefix_range(&layout::prefix(shard, layout::SESSION_INDEX));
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
    Ok(sessions)
}

/// The state of group `sys`, and whether it is all there: not if another group
/// took over a shard that this one, being behind, still counts as its own
/// ([`shard`]).
fn load_state(sys: u32, store: &Lsm) -> Result<(Catalog, WriterState, bool)> {
    {
        let view = store.read();
        let mut catalog = Catalog {
            given: shard::given_in(&view, sys)?,
            ..Catalog::default()
        };
        let mut whole = true;
        for (id, term) in shards_in(&view, sys)? {
            match shard::definition(&view, id)? {
                Some(def) if (def.group, def.term) == (sys, term) => {
                    catalog.by_name.insert(def.name.clone(), Arc::new(def));
                }
                _ => whole = false,
            }
        }
        let meta_u64 = |name: &str| meta_u64_in(&view, sys, name);
        let mut sessions = BTreeMap::new();
        for ks in catalog.by_name.values() {
            sessions.insert(ks.id, sessions_in(&view, ks.id)?);
        }
        let state = WriterState {
            sessions,
            unstored: Unstored::default(),
            aside: Vec::new(),
            last_version: meta_u64(LAST_VERSION)?,
            next_expiry_ms: expiry::first_expiry(&view, &catalog)?,
            purge_behind: meta_u64(PURGE_BEHIND)? != 0,
            applied: meta_u64(APPLIED_INDEX)?,
            commit_ts: meta_u64(COMMIT_TS)?,
            stamp: 0,
            ordered: meta_u64(ORDERED)? != 0,
        };
        Ok((catalog, state, whole))
    }
}

impl Db {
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

    /// Changes whenever this group writes. Two equal ones under the writer
    /// lock, or on the thread that applies its log, say that it did not in
    /// between.
    pub fn write_mark(&self) -> u64 {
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
        let mut w = self.lock_writer();
        self.store_sessions_of(&mut w)?;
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
            // Else [`Db::checkpoint`] does it, which can fail.
            && w.unstored.is_empty()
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
        self.own.catalog()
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
    /// the meta group's directory ([`Db::define_keyspace_at`]) and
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
        // Other groups may do the same without knowing of this one, in tests of
        // an engine they share. So each has numbers of its own to give, which
        // lie between those of the others, as in a cluster.
        let last = cat.by_name.values().map(|d| d.id).max();
        let id = last.unwrap_or(self.sys).checked_add(layout::FIRST_SHARD);
        let id = id.ok_or(Error::LimitExceeded("keyspaces"))?;
        let def = KeyspaceDef::new(id, self.sys, name, indexes, changes);
        self.hold(id);
        self.store.make_room()?;
        self.commit(ts, |tx| {
            put_shard(tx, self.sys, &def)?;
            record_applied(self.sys, tx, at, ts)
        })?;
        self.committed(&mut w, at, ts);
        self.publish(&mut w, cat, def);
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
            put_shard(tx, self.sys, &def)?;
            record_applied(self.sys, tx, at, ts)
        })?;
        self.committed(&mut w, at, ts);
        self.publish(&mut w, cat, def);
        Ok(())
    }

    fn publish(&self, w: &mut WriterState, old: Arc<Catalog>, def: KeyspaceDef) {
        w.sessions.entry(def.id).or_default();
        let mut cat = (*old).clone();
        cat.by_name.insert(def.name.clone(), Arc::new(def));
        self.own.set_catalog(cat);
    }
}

/// A `u64` meta value of group `sys` in `view`, 0 if unset.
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
