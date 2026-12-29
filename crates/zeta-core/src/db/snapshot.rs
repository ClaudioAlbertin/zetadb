//! Snapshots of a group (R-REPL-3): sending one in chunks, and receiving
//! one into runs of its own until it is installed.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use crate::catalog::Given;
use crate::error::{Error, Result};
use crate::layout;
use crate::lsm::ReadView;

use super::meta::{load_catalog_version, load_directory};
use super::nodes::load_nodes;
use super::placement::load_placement;
use super::shard::{Changing, Claim, Reserved, owned_in, owner_in};
use super::{
    APPLIED_INDEX, COMMIT_TS, Db, HISTORY_FLOOR, WIPED_AT, ids_in, load_state, meta_u64_in,
    shard_entry,
};

impl Db {
    /// Scan this group's keys in `view`, in order, with each
    /// version's commit timestamp.
    pub(super) fn scan_all(
        &self,
        view: &ReadView,
        mut f: impl FnMut(&[u8], u64, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        for id in ids_in(view, self.sys)? {
            let (lo, hi) = layout::span(id);
            view.scan_ts(Bound::Included(&lo), Bound::Excluded(&hi), false, &mut f)?;
        }
        Ok(())
    }

    /// Append this group's entries in `p` after `after` to `out`:
    /// every key with the newest version at or below the group's commit
    /// timestamp and, in an ordered group ([`Db::begin_order`]), those above
    /// it. Ends once there are `max_bytes`, if need be between two versions of
    /// a key. Returns the last entry and whether that was all.
    fn copy_all(
        &self,
        p: &Pinned,
        after: Option<(&[u8], u64)>,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<(Option<LastEntry>, bool)> {
        let floor = meta_u64_in(&p.view, self.sys, COMMIT_TS)?;
        let (from, mut last, mut done) = (out.len(), None::<LastEntry>, true);
        for id in p.ids.iter() {
            let (lo, hi) = layout::span(*id);
            // `after` may come from a peer: never outside the group.
            let (lo, after) = match after {
                Some((k, _)) if k >= &hi[..] => continue,
                Some((k, ts)) if k >= &lo[..] => (Bound::Excluded(k), Some(ts)),
                _ => (Bound::Included(&lo[..]), None),
            };
            let hi = Bound::Excluded(&hi[..]);
            p.view.scan_versions(lo, after, hi, floor, |k, ts, v| {
                if out.len() > from && out.len() - from >= max_bytes {
                    done = false;
                    return Ok(false);
                }
                push_pair(out, k, ts, v);
                let (key, at) = last.get_or_insert_default();
                key.clear();
                key.extend_from_slice(k);
                *at = ts;
                Ok(true)
            })?;
            if !done {
                break;
            }
        }
        Ok((last, done))
    }

    /// The group's state now.
    fn pin(&self) -> Result<Pinned> {
        self.store_sessions()?;
        let view = self.store.read();
        Ok(Pinned {
            index: view_applied(self.sys, &view)?,
            ids: Arc::new(ids_in(&view, self.sys)?),
            view,
        })
    }

    /// Pin the state as of the last applied index for a snapshot that
    /// followers fetch in chunks ([`Db::snapshot_chunk`]), and return that
    /// index. A pinned state at `min_index` or later is reused, so a
    /// follower part way through fetching it can go on. One state is
    /// pinned at a time; it keeps the runs and memtables it reads alive
    /// until [`Db::unpin_snapshot`].
    pub fn pin_snapshot(&self, min_index: u64) -> Result<u64> {
        let mut pinned = self.pinned.lock().expect("pinned lock poisoned");
        if let Some(p) = pinned.as_ref()
            && p.index >= min_index
        {
            return Ok(p.index);
        }
        let p = pinned.insert(self.pin()?);
        Ok(p.index)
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
            .map(|p| p.index)
    }

    /// The next chunk of the snapshot pinned at `index`: the entries after
    /// `after`, a key and its version's timestamp (from the start if `None`),
    /// at least one and up to one more than fit in `max_bytes`. `None` if that state is no longer pinned.
    pub fn snapshot_chunk(
        &self,
        index: u64,
        after: Option<(&[u8], u64)>,
        max_bytes: usize,
    ) -> Result<Option<SnapshotChunk>> {
        let pinned = {
            let pinned = self.pinned.lock().expect("pinned lock poisoned");
            match pinned.as_ref() {
                Some(p) if p.index == index => p.clone(),
                _ => return Ok(None),
            }
        };
        let mut data = Vec::new();
        let (last, done) = self.copy_all(&pinned, after, max_bytes, &mut data)?;
        Ok(Some(SnapshotChunk { data, last, done }))
    }

    /// Start receiving a snapshot taken at log index `index` (term `term`).
    /// Its entries go straight into new runs as they arrive, so memory
    /// stays bounded and installing it is one cheap commit.
    pub fn begin_snapshot_stage(&self, index: u64, term: u64) -> Result<SnapshotStage> {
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
        // Else a flush would add it to what the snapshot replaces.
        self.store_sessions()?;
        // Nothing is written between the two.
        let w = self.lock_writer();
        let old = self.shared.then(|| self.store.read());
        let begun = self.shared.then(|| self.write_mark());
        drop(w);
        // By their definitions: another group may have one that this one, being
        // behind, still counts as its own.
        let had = match &old {
            Some(old) => owned_in(old, self.sys)?,
            None => Vec::new(),
        };
        let had = had.into_iter().map(|(id, t)| (id, Some((self.sys, t))));
        Ok(SnapshotStage {
            index,
            ids: vec![self.sys],
            had: had.collect(),
            gets: BTreeMap::new(),
            gave: BTreeMap::new(),
            blocked: None,
            reserved: None,
            // A shared engine keeps the other groups' keys: the snapshot
            // replaces only this group's, deleting those it no longer has.
            sink: if self.shared {
                self.store.range_sink()
            } else {
                self.store.run_sink()
            },
            // The group's commit timestamp may be above the snapshot's, if it
            // is an ordered group, and what is written after the install must
            // not be hidden. What the install replaces is, whatever its
            // timestamps.
            ts: 0,
            commit_ts: 0,
            old,
            begun,
            overrides,
            last_ts: 0,
            bytes: 0,
            done: false,
        })
    }

    /// Start deleting everything this group holds, with a shared engine:
    /// the state to install is an empty one, at log index 0. Two things stay,
    /// as the group may come back to this node with the same records, and none
    /// of them may lie below the deletions, which would hide it: the commit
    /// timestamp, and the index the group was at ([`Db::wiped_at`]).
    /// [`Db::wipe_step`] fills the stage.
    pub fn begin_wipe(&self) -> Result<SnapshotStage> {
        // Invariant: only groups of a shared engine leave a node.
        assert!(self.shared, "only a group of a shared engine is deleted");
        let mut stage = self.begin_snapshot_stage(0, 0)?;
        stage.ts = self.commit_ts();
        stage.commit_ts = stage.ts;
        // Also what it has yet to take over.
        stage.ids.extend(stage.had.keys());
        for (name, v) in [(COMMIT_TS, stage.ts), (WIPED_AT, self.applied_index())] {
            let key = layout::meta_key(self.sys, name);
            stage.overrides.push((key, v.to_be_bytes().to_vec()));
        }
        stage.overrides.sort();
        Ok(stage)
    }

    /// The log index that the group was at when it was deleted from this node
    /// ([`Db::begin_wipe`]), 0 once it holds something again. Only a snapshot
    /// from there on may be installed: the engine still holds deletions from
    /// up to that index, and they would hide records of an older one.
    pub fn wiped_at(&self) -> Result<u64> {
        meta_u64_in(&self.store.read(), self.sys, WIPED_AT)
    }

    /// Delete about `keys` more of the group's keys in `stage`
    /// ([`Db::begin_wipe`]). Whether it is complete, to be installed as a
    /// snapshot is.
    pub fn wipe_step(&self, stage: &mut SnapshotStage, keys: usize) -> Result<bool> {
        let own = stage.ts;
        // The keys before and between these go with them: the list of the
        // group's shards, which are small, and a few more.
        while !stage.overrides.is_empty() {
            let (k, v) = stage.take_override();
            self.stage_put(stage, Some(&k), own, Some(&v))?;
        }
        let Some(old) = &stage.old else {
            return Err(Error::InvalidArgument("not a stage to delete".into()));
        };
        let from = stage.sink.last().map(<[u8]>::to_vec);
        // Invariant: the overrides were written above.
        let from = from.expect("the stage holds its overrides");
        let sink = &mut stage.sink;
        let mut left = keys;
        hide(old, &stage.ids, Some(&from), None, own, |k, ts| {
            if left == 0 {
                return Ok(false);
            }
            left -= 1;
            self.store.sink_delete(sink, k, ts)?;
            Ok(true)
        })?;
        stage.done = left > 0;
        Ok(stage.done)
    }

    /// Add a snapshot entry, committed at `ts`, to the stage's sink: a
    /// deletion if there is no `v`. With a
    /// shared engine, it first deletes this group's old keys between the
    /// previous entry and `key`, or up to the end of the group if `key` is
    /// `None`.
    ///
    /// Every key keeps its commit timestamp (E-0125), which is below every
    /// later write. A
    /// deletion takes the timestamp of the version it hides, or the snapshot's
    /// commit timestamp if that is lower: in an ordered group this replica may
    /// have run transactions before the sender did, and now runs them once
    /// more, each as of its own timestamp, where it must find nothing of what
    /// they and later ones wrote the first time.
    fn stage_put(
        &self,
        stage: &mut SnapshotStage,
        key: Option<&[u8]>,
        ts: u64,
        v: Option<&[u8]>,
    ) -> Result<()> {
        let from = stage.sink.last().map(<[u8]>::to_vec);
        if let Some(old) = &stage.old
            && (key.is_none() || from.as_deref() != key)
        {
            // Unknown only for the few keys before it, which nobody reads as
            // of a time.
            let floor = match stage.commit_ts {
                0 => u64::MAX,
                ts => ts,
            };
            let sink = &mut stage.sink;
            hide(old, &stage.ids, from.as_deref(), key, floor, |ok, ots| {
                self.store.sink_delete(sink, ok, ots)?;
                Ok(true)
            })?;
        }
        match (key, v) {
            (Some(k), Some(v)) => self.store.sink_put(&mut stage.sink, k, ts, v),
            (Some(k), None) => self.store.sink_delete(&mut stage.sink, k, ts),
            (None, _) => Ok(()),
        }
    }

    /// Append the next chunk of a snapshot to `stage`; `last` says the
    /// snapshot ends with it. Malformed entries, or versions not strictly
    /// after those already received, are refused as corruption before anything
    /// is written. If what is here of a shard cannot be replaced, nothing is
    /// either, and [`SnapshotStage::blocked`] says so: the caller drops the
    /// stage and starts over, later or with a newer snapshot.
    pub fn append_snapshot_chunk(
        &self,
        stage: &mut SnapshotStage,
        data: &[u8],
        last: bool,
    ) -> Result<()> {
        if stage.done {
            return Err(Error::InvalidArgument("the snapshot is complete".into()));
        }
        let mut prev = stage.after();
        // They come before all that lies in them.
        let (mut shards, mut gave) = (Vec::new(), Vec::new());
        for_each_pair(data, |k, ts, v| {
            if prev.is_some_and(|(p, at)| p > k || p == k && at <= ts) {
                return Err(Error::Corruption("snapshot entries out of order".into()));
            }
            let id = layout::parse(k).map(|(id, _, _)| id);
            let known = |id| stage.ids.binary_search(&id).is_ok();
            let listed = |id| shards.binary_search_by_key(&id, |(id, _)| *id).is_ok();
            if !id.is_some_and(|id| known(id) || listed(id)) {
                return Err(Error::Corruption("snapshot entry outside the group".into()));
            }
            if let Some(v) = v
                && layout::parse_shard_key(k).is_some()
                && prev.is_none_or(|(p, _)| p != k)
            {
                let shard = shard_entry(k, v);
                let bad = || Error::Corruption("bad shard entry in a snapshot".into());
                shards.push(shard.ok_or_else(bad)?);
            }
            if let Some(v) = v
                && let Some(id) = layout::parse_given_key(k).filter(|_| id == Some(self.sys))
                && prev.is_none_or(|(p, _)| p != k)
            {
                gave.push((id, Given::decode(v)?.term));
            }
            prev = Some((k, ts));
            Ok(())
        })?;
        let last_ts = prev.map_or(0, |(_, ts)| ts);
        // What it gets is replaced, and what it had and gave since is deleted. The
        // rest was given to it after the snapshot: it stays, to be taken over.
        // All this is known before the first key that lies in a shard.
        stage.gets.extend(shards);
        stage.gave.extend(gave);
        stage.ids.truncate(1);
        stage.ids.extend(stage.gets.keys());
        let gone = stage.had.iter().filter(|(id, had)| {
            let since = had.filter(|(g, _)| *g == self.sys).map(|(_, term)| term);
            since.is_some_and(|t| t == 0 || stage.gave.get(id).is_some_and(|g| *g > t))
        });
        stage.ids.extend(gone.map(|(id, _)| *id));
        if let Some(old) = &stage.old {
            for id in stage.gets.keys() {
                if !stage.had.contains_key(id) {
                    stage.had.insert(*id, owner_in(old, *id)?);
                }
            }
            let changing = self.store.owners.lock();
            stage.blocked = self.blocks(&changing, stage)?;
            if stage.blocked.is_some() {
                return Ok(());
            }
        }
        stage.ids.sort_unstable();
        stage.ids.dedup();
        // Once checked, a write failure leaves the stage unusable: the
        // caller drops it and starts over.
        // The overrides are this replica's own, at the sender's timestamp for
        // the key if it has one, which is at most the next commit's.
        let own = stage.ts;
        let commit_key = layout::meta_key(self.sys, COMMIT_TS);
        for_each_pair(data, |k, ts, v| {
            if k == commit_key.as_slice() {
                let v = v.unwrap_or_default();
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
                self.stage_put(stage, Some(&ok), own, Some(&ov))?;
            }
            if stage
                .overrides
                .first()
                .is_some_and(|(ok, _)| ok.as_slice() == k)
            {
                let (ok, ov) = stage.take_override();
                self.stage_put(stage, Some(&ok), ts.max(own), Some(&ov))
            } else {
                self.stage_put(stage, Some(k), ts, v)
            }
        })?;
        if last {
            while !stage.overrides.is_empty() {
                let (ok, ov) = stage.take_override();
                self.stage_put(stage, Some(&ok), own, Some(&ov))?;
            }
            self.stage_put(stage, None, 0, None)?;
        }
        stage.last_ts = last_ts;
        stage.bytes += data.len() as u64;
        stage.done = last;
        Ok(())
    }

    /// Why what is here of the shards of `stage` cannot be replaced by it.
    fn blocks(&self, changing: &Changing<'_>, stage: &SnapshotStage) -> Result<Option<Claim>> {
        let view = self.store.read();
        for (id, term) in &stage.gets {
            match changing.claim(&view, self.sys, (*id, *term), None)? {
                Claim::Mine | Claim::Free => {}
                blocked => return Ok(Some(blocked)),
            }
        }
        // What the stage hides was worked out from what was there when it began.
        for (id, had) in &stage.had {
            if owner_in(&view, *id)? != *had || changing.reserved(self.sys, *id) {
                return Ok(Some(Claim::Wait));
            }
        }
        Ok(None)
    }

    /// Whether a fully received `stage` can be installed now: always with
    /// an engine of its own; with a shared one, once no memtable holds keys
    /// of the group. An error if the group wrote since the stage began, or one
    /// of its shards changed hands, as it then never can be.
    pub fn can_install(&self, stage: &SnapshotStage) -> Result<bool> {
        if !self.shared {
            return Ok(true);
        }
        let _w = self.lock_writer();
        self.installable(&self.store.owners.lock(), stage)
    }

    /// [`Db::can_install`], and if so, no shard of `stage` changes hands until it
    /// is installed or dropped: the install cannot fail for that any more. In
    /// between, Raft takes the snapshot on and the log is written, while the
    /// other groups of the node go on.
    pub fn reserve_install(&self, stage: &mut SnapshotStage) -> Result<bool> {
        if !self.shared || stage.reserved.is_some() {
            return Ok(true);
        }
        let _w = self.lock_writer();
        let changing = self.store.owners.lock();
        let can = self.installable(&changing, stage)?;
        if can {
            stage.reserved = Some(changing.reserve(&self.own, stage.had.keys().copied()));
        }
        Ok(can)
    }

    fn installable(&self, changing: &Changing<'_>, stage: &SnapshotStage) -> Result<bool> {
        if stage.begun != Some(self.write_mark()) {
            return Err(Error::InvalidArgument(
                "the group wrote while its snapshot arrived".into(),
            ));
        }
        if self.blocks(changing, stage)?.is_some() {
            return Err(changed_hands());
        }
        Ok(!self.in_memtables(stage))
    }

    /// Whether a memtable holds keys that the stage replaces.
    fn in_memtables(&self, stage: &SnapshotStage) -> bool {
        let mut spans = stage.ids.iter().map(|id| layout::span(*id));
        spans.any(|(lo, hi)| self.store.span_in_memtables((&lo, Some(&hi))))
    }

    /// Replace the database with a fully received snapshot, durably. With
    /// a shared engine only this group's keys are replaced, and only if the
    /// group wrote nothing since the stage began (the deletions of its old
    /// keys were worked out from its state then): otherwise this fails. If
    /// a memtable still holds keys of the group, nothing is installed and
    /// the stage comes back: flush the engine, then try again.
    pub fn install_snapshot_stage(
        &self,
        mut stage: SnapshotStage,
    ) -> Result<Option<SnapshotStage>> {
        if !stage.done {
            return Err(Error::InvalidArgument("the snapshot is incomplete".into()));
        }
        let index = stage.index;
        let mut w = self.lock_writer();
        let mut changing = self.store.owners.lock();
        if self.shared {
            // With its shards reserved, that was decided then. A replica that began
            // since, and now would be waited for, goes on from a snapshot.
            if stage.reserved.is_none() && self.blocks(&changing, &stage)?.is_some() {
                return Err(changed_hands());
            }
            if stage.begun != Some(self.write_mark()) {
                return Err(Error::InvalidArgument(
                    "the group wrote while its snapshot arrived".into(),
                ));
            }
            // Holding the writer lock: nothing writes there meanwhile.
            if self.in_memtables(&stage) {
                return Ok(Some(stage));
            }
            // Whatever it has is needed, until its state says from when on.
            self.needed_from
                .store(0, std::sync::atomic::Ordering::Release);
            stage.ids.iter().for_each(|id| self.hold(*id));
            let spans: Vec<_> = stage.ids.iter().map(|id| layout::span(*id)).collect();
            let spans = spans.iter().map(|(lo, hi)| (&lo[..], Some(&hi[..])));
            self.store
                .install_range(&spans.collect::<Vec<_>>(), stage.sink)?;
        } else {
            self.needed_from
                .store(0, std::sync::atomic::Ordering::Release);
            self.store.install_sink(index, stage.sink)?;
        }
        let (catalog, state, whole) = load_state(self.sys, &self.store)?;
        assert_eq!(state.applied, index, "snapshot install records its index");
        assert!(whole, "a snapshot holds the shards it lists");
        self.own.set_catalog(catalog);
        *self.directory.write().expect("directory lock poisoned") =
            Arc::new(load_directory(self.sys, &self.store)?);
        *self.nodes.write().expect("nodes lock poisoned") =
            Arc::new(load_nodes(self.sys, &self.store)?);
        *self.placement.write().expect("placement lock poisoned") =
            Arc::new(load_placement(self.sys, &self.store)?);
        let (version, installs) = load_catalog_version(self.sys, &self.store)?;
        self.catalog_version
            .store(version, std::sync::atomic::Ordering::Release);
        self.catalog_installs
            .store(installs, std::sync::atomic::Ordering::Release);
        self.needed_from
            .store(state.needs(), std::sync::atomic::Ordering::Release);
        *w = state;
        changing.whole(self.sys);
        stage.reserved = None;
        self.count_commit();
        Ok(None)
    }

    /// The whole database as of the last applied index, in one piece: the
    /// index and the data. For tests and tools; replicas send snapshots in
    /// chunks.
    pub fn export_snapshot(&self) -> Result<(u64, Vec<u8>)> {
        let now = self.pin()?;
        let mut out = vec![SNAPSHOT_FORMAT];
        self.copy_all(&now, None, usize::MAX, &mut out)?;
        Ok((now.index, out))
    }

    /// Replace the whole database with an [`Db::export_snapshot`] taken at
    /// log index `index` (term `term`), durably.
    pub fn import_snapshot(&self, data: &[u8], index: u64, term: u64) -> Result<()> {
        if data.first() != Some(&SNAPSHOT_FORMAT) {
            return Err(Error::Corruption("malformed snapshot".into()));
        }
        let mut stage = self.begin_snapshot_stage(index, term)?;
        self.append_snapshot_chunk(&mut stage, &data[1..], true)?;
        match self.install_snapshot_stage(stage)? {
            None => Ok(()),
            Some(_) => Err(Error::InvalidArgument(
                "a memtable holds keys of the group; flush it first".into(),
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

fn changed_hands() -> Error {
    Error::InvalidArgument("a shard changed hands while a snapshot arrived".into())
}

/// Format 2 gives each entry its commit timestamp (E-0125), format 3 a key
/// more than one, and deletions, format 4 shards with numbers of their own.
const SNAPSHOT_FORMAT: u8 = 4;

const SNAPSHOT: &str = "snapshot";

/// A snapshot entry's key and its version's timestamp.
pub type LastEntry = (Vec<u8>, u64);

/// The state of a group that a snapshot is made of.
#[derive(Clone)]
pub(super) struct Pinned {
    /// Its applied index.
    index: u64,
    view: ReadView,
    /// What its keys lie under ([`ids_in`]).
    ids: Arc<Vec<u32>>,
}

/// [`ReadView::scan_to_hide`] of the keys after `from` and before `to` that lie
/// under `ids`, which are in order.
fn hide(
    old: &ReadView,
    ids: &[u32],
    from: Option<&[u8]>,
    to: Option<&[u8]>,
    floor: u64,
    mut f: impl FnMut(&[u8], u64) -> Result<bool>,
) -> Result<()> {
    let first = match from {
        Some(k) => ids.partition_point(|id| layout::span(*id).1.as_slice() <= k),
        None => 0,
    };
    let mut more = true;
    for id in &ids[first..] {
        let (lo, hi) = layout::span(*id);
        if !more || to.is_some_and(|to| to <= &lo[..]) {
            break;
        }
        let lo = match from {
            Some(k) if k >= &lo[..] => Bound::Excluded(k),
            _ => Bound::Included(&lo[..]),
        };
        let hi = Bound::Excluded(to.map_or(&hi[..], |to| to.min(&hi[..])));
        old.scan_to_hide(lo, hi, floor, |k, ts| {
            more = f(k, ts)?;
            Ok(more)
        })?;
    }
    Ok(())
}

/// Part of a snapshot ([`Db::snapshot_chunk`]): entries in key order,
/// encoded as `u32` length and key, commit timestamp, then `u32` length and
/// value ([`DELETED`] and none for a deletion), the last entry, and whether the
/// snapshot ends here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotChunk {
    pub data: Vec<u8>,
    pub last: Option<LastEntry>,
    pub done: bool,
}

/// A snapshot being received ([`Db::begin_snapshot_stage`]): chunks are
/// checked and written into new runs until the last one. Dropped before
/// it is installed, it removes what it wrote.
pub struct SnapshotStage {
    index: u64,
    /// The numbers whose keys it replaces, in order: the group's own, and those
    /// of shards.
    ids: Vec<u32>,
    /// With a shared engine, which group had each of these shards when the
    /// stage began, and since which term.
    had: BTreeMap<u32, Option<(u32, u32)>>,
    /// The shards in the snapshot so far, with their terms.
    gets: BTreeMap<u32, u32>,
    /// Those that the group gave away before it, and which time that was.
    gave: BTreeMap<u32, u32>,
    blocked: Option<Claim>,
    /// Once it is about to be installed ([`Db::reserve_install`]).
    reserved: Option<Reserved>,
    sink: crate::lsm::RunSink,
    /// With a shared engine, this group's state when the stage began: its
    /// keys that the snapshot lacks are deleted.
    old: Option<ReadView>,
    /// With a shared engine, the group's write mark when the stage began.
    begun: Option<u64>,
    /// Meta entries the installed state takes from the snapshot's own index
    /// and term, in key order, not yet written.
    overrides: Vec<(Vec<u8>, Vec<u8>)>,
    /// When a group is wiped, its last commit timestamp; otherwise 0. What
    /// the stage writes of its own is no older.
    ts: u64,
    /// The snapshot's commit timestamp, once its entry was read.
    commit_ts: u64,
    /// The timestamp of the last entry received.
    last_ts: u64,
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

    /// Why the stage came to nothing: another group's replica here has yet to
    /// give a shard ([`Claim::Wait`]), or the snapshot is from before this
    /// group gave one that has moved on ([`Claim::Newer`]).
    pub fn blocked(&self) -> Option<Claim> {
        self.blocked
    }

    /// The log index the snapshot was taken at.
    pub fn index(&self) -> u64 {
        self.index
    }

    /// The last entry received, its key and its timestamp: the next chunk
    /// starts after it. (An override
    /// written in its place has the same key; deletions of old keys are
    /// only ever written before a received key, until the last chunk.)
    pub fn after(&self) -> Option<(&[u8], u64)> {
        self.sink.last().map(|k| (k, self.last_ts))
    }

    pub fn is_done(&self) -> bool {
        self.done
    }

    /// Bytes of entries received so far.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

/// The length of a deletion's value.
const DELETED: u32 = u32::MAX;

fn push_pair(out: &mut Vec<u8>, k: &[u8], ts: u64, v: Option<&[u8]>) {
    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
    out.extend_from_slice(k);
    out.extend_from_slice(&ts.to_le_bytes());
    let len = v.map_or(DELETED, |v| v.len() as u32);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(v.unwrap_or_default());
}

/// Call `f` on each (key, commit timestamp, value unless deleted) of snapshot data,
/// refusing malformed data.
fn for_each_pair<'a>(
    mut data: &'a [u8],
    mut f: impl FnMut(&'a [u8], u64, Option<&'a [u8]>) -> Result<()>,
) -> Result<()> {
    fn bad() -> Error {
        Error::Corruption("malformed snapshot".into())
    }
    fn take<'a>(data: &mut &'a [u8]) -> Result<Option<&'a [u8]>> {
        let (l, r) = data.split_at_checked(4).ok_or_else(bad)?;
        let l = u32::from_le_bytes(l.try_into().map_err(|_| bad())?);
        let len = if l == DELETED { 0 } else { l as usize };
        let (v, r) = r.split_at_checked(len).ok_or_else(bad)?;
        *data = r;
        Ok((l != DELETED).then_some(v))
    }
    while !data.is_empty() {
        let k = take(&mut data)?.ok_or_else(bad)?;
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
