//! Which group has which shard, and how one passes from a group to another on
//! the same nodes (R-PART-8, E-0321).
//!
//! What belongs to a shard lies in one place in the engine that all groups of
//! a node share, so nothing is copied. A command in the log of the group that
//! has it gives it away ([`Db::give_at`]), and a later one in the log of the
//! other takes it over ([`Db::take_at`]). Each time raises the shard's term.
//!
//! A node's replicas are not equally far. The shard's definition says which of
//! them has to do with it now, on this node: it is written where the one that
//! gives it applies that. So one that is to take it over and finds that the
//! other has yet to give it waits. If the other skipped that, as it went on
//! from a snapshot, then what is here is not the shard as it was given. The
//! same goes for a replica that is about to put a shard from its own snapshot
//! in the place of what is here.
//!
//! A replica that lost a shard it counts on, or never got it, is no longer
//! [whole](`Db::whole`): it applies nothing more and answers nothing, and goes
//! on from a snapshot. Nobody waits for it meanwhile, as it may itself wait
//! for them.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use crate::catalog::{Catalog, Given, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout;
use crate::lsm::ReadView;

use super::expiry::{EXPIRE_WHEN_IDLE, dues_of, first_of};
use super::{
    APPLIED_INDEX, Db, HISTORY_FLOOR, meta_u64_in, put_shard, record_applied, sessions_in,
};

/// What the replica of a group has, for those of other groups to see.
pub(crate) struct Owner {
    /// Whether the node holds a replica of the group.
    held: AtomicBool,
    /// Whether it has all that it counts on.
    whole: AtomicBool,
    catalog: RwLock<Arc<Catalog>>,
    /// How many catalogs it had.
    catalogs: AtomicU64,
    /// The shards in the place of which it is about to put those of a snapshot.
    reserved: Mutex<Vec<u32>>,
}

impl Owner {
    pub(super) fn new(catalog: Catalog, whole: bool) -> Owner {
        Owner {
            held: AtomicBool::new(true),
            whole: AtomicBool::new(whole),
            catalog: RwLock::new(Arc::new(catalog)),
            catalogs: AtomicU64::new(0),
            reserved: Mutex::default(),
        }
    }

    pub(super) fn held(&self) -> bool {
        self.held.load(Ordering::Acquire)
    }

    pub(super) fn set_held(&self, held: bool) {
        self.held.store(held, Ordering::Release);
    }

    pub(super) fn live(&self) -> bool {
        self.held() && self.whole.load(Ordering::Acquire)
    }

    pub(super) fn catalog(&self) -> Arc<Catalog> {
        self.catalog.read().expect("catalog lock poisoned").clone()
    }

    pub(super) fn set_catalog(&self, c: Catalog) {
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        *catalog = Arc::new(c);
        self.catalogs.fetch_add(1, Ordering::Release);
    }

    pub(super) fn catalogs(&self) -> u64 {
        self.catalogs.load(Ordering::Acquire)
    }
}

/// Shards that a group is about to replace by those of a snapshot
/// ([`Db::reserve_install`]). While this exists no other group takes one of them
/// over, or replaces it.
pub(super) struct Reserved(Arc<Owner>);

impl Drop for Reserved {
    fn drop(&mut self) {
        // Invariant: no code panics while holding this lock.
        let mut ids = self.0.reserved.lock().expect("reserved lock poisoned");
        ids.clear();
    }
}

/// The groups of an engine. Locked while a shard changes hands on this node,
/// after the writer lock of the group that changes.
#[derive(Default)]
pub(crate) struct Owners(Mutex<BTreeMap<u32, Arc<Owner>>>);

impl Owners {
    pub(super) fn join(&self, group: u32, o: &Arc<Owner>) {
        self.lock().insert(group, o.clone());
    }

    pub(super) fn lock(&self) -> Changing<'_> {
        // Invariant: no code panics while holding this lock, but for a storage
        // engine that is unusable then.
        Changing(self.0.lock().expect("owners lock poisoned"))
    }
}

/// While this exists, no shard of the node changes hands.
pub(super) struct Changing<'a>(MutexGuard<'a, BTreeMap<u32, Arc<Owner>>>);

impl std::ops::Deref for Changing<'_> {
    type Target = BTreeMap<u32, Arc<Owner>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for Changing<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// What is here of a shard, to a group that is to have it since a term.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    /// The shard as it was given to the group then.
    Mine,
    /// Nothing that anybody needs.
    Free,
    /// Another group's, which has yet to give it, or is about to replace it.
    Wait,
    /// Another's, or the group's own, since a later term.
    Newer,
}

impl Changing<'_> {
    /// Keep the others from `ids` until what this returns is dropped.
    pub(super) fn reserve(&self, o: &Arc<Owner>, ids: impl Iterator<Item = u32>) -> Reserved {
        let mut all = o.reserved.lock().expect("reserved lock poisoned");
        // Invariant: a replica installs one snapshot at a time.
        assert!(all.is_empty(), "a group reserves shards twice");
        all.extend(ids);
        drop(all);
        Reserved(o.clone())
    }

    /// Whether a group other than `group` is about to replace shard `id`.
    pub(super) fn reserved(&self, group: u32, id: u32) -> bool {
        self.iter().any(|(g, o)| {
            let ids = o.reserved.lock().expect("reserved lock poisoned");
            *g != group && ids.contains(&id)
        })
    }

    /// What is here of shard `id`, to `group`, which is to have it since `term`,
    /// from group `from` if that is known.
    pub(super) fn claim(
        &self,
        view: &ReadView,
        group: u32,
        (id, term): (u32, u32),
        from: Option<u32>,
    ) -> Result<Claim> {
        if self.reserved(group, id) {
            return Ok(Claim::Wait);
        }
        let Some((g, t)) = owner_in(view, id)? else {
            // The one that gives it may have yet to create it, as when all of them
            // begin again from their logs. It has given it by now if it says so, or
            // if there is no replica of it that would.
            let to_come = from.is_some_and(|f| {
                let given = |o: &Arc<Owner>| {
                    let cat = o.catalog();
                    cat.given.get(&id).is_some_and(|g| g.term >= term)
                };
                self.get(&f).is_none_or(|o| o.live() && !given(o))
            });
            return Ok(if to_come { Claim::Wait } else { Claim::Free });
        };
        let order = |mine| match t.cmp(&term) {
            std::cmp::Ordering::Less if mine => Claim::Free,
            std::cmp::Ordering::Less => Claim::Wait,
            std::cmp::Ordering::Equal if mine => Claim::Mine,
            _ => Claim::Newer,
        };
        if g == group {
            return Ok(order(true));
        }
        // One without any state gets it with a snapshot.
        let live = |o: &&Arc<Owner>| o.live();
        let Some(o) = self.get(&g).filter(live) else {
            return Ok(Claim::Free);
        };
        let gone = o.catalog().given.get(&id).is_some_and(|g| g.term > t);
        if gone || meta_u64_in(view, layout::system_ks(g), APPLIED_INDEX)? == 0 {
            return Ok(Claim::Free);
        }
        Ok(order(false))
    }
}

/// What came of taking over a shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Taken {
    Done,
    /// The other group's replica here has yet to give it. Nothing was applied:
    /// try again.
    Wait,
    /// It never will, and this replica can only go on from a snapshot.
    Lost,
}

/// The definition of shard `id` in `view`.
pub(super) fn definition(view: &ReadView, id: u32) -> Result<Option<KeyspaceDef>> {
    let def = view.get(&layout::definition_key(id))?;
    def.map(|d| KeyspaceDef::decode(&d)).transpose()
}

/// The group that has to do with shard `id` on this node, and since which term.
pub(super) fn owner_in(view: &ReadView, id: u32) -> Result<Option<(u32, u32)>> {
    Ok(definition(view, id)?.map(|d| (d.group, d.term)))
}

/// The shards of `group` in `view` by their definitions, also those that it has
/// yet to take over, and the term of each.
pub(super) fn owned_in(view: &ReadView, group: u32) -> Result<Vec<(u32, u32)>> {
    let mut owned = Vec::new();
    let mut from = layout::FIRST_SHARD;
    loop {
        let mut id = None;
        let lo = from.to_be_bytes();
        view.scan(Bound::Included(&lo), Bound::Unbounded, false, |k, _| {
            id = layout::parse(k).map(|(id, _, _)| id);
            Ok(false)
        })?;
        let Some(id) = id else { return Ok(owned) };
        if let Some((g, term)) = owner_in(view, id)?
            && g == group
        {
            owned.push((id, term));
        }
        // Invariant: no shard has the last number.
        from = id + 1;
    }
}

/// The shards that group `sys` gave away.
pub(super) fn given_in(view: &ReadView, sys: u32) -> Result<BTreeMap<u32, Given>> {
    let mut given = BTreeMap::new();
    let prefix = layout::prefix(sys, layout::GIVEN_INDEX);
    let (lo, hi) = layout::prefix_range(&prefix);
    view.scan(super::as_ref(&lo), super::as_ref(&hi), false, |k, v| {
        let id = k[prefix.len()..].try_into().map(u32::from_be_bytes);
        let id = id.map_err(|_| Error::Corruption("bad entry of a shard given away".into()))?;
        given.insert(id, Given::decode(v)?);
        Ok(true)
    })?;
    Ok(given)
}

impl Db {
    /// Give shard `id` to group `to`, as the command at log index `at` of a
    /// group that no longer has to do anything with it: all that ever named
    /// it is decided and done. It is the `term`th time. Given to the group
    /// itself, it stays, and nobody else gets it that time. Returns whether
    /// the group had it then.
    pub fn give_at(&self, id: u32, to: u32, term: u32, at: Option<u64>) -> Result<bool> {
        let mut g = self.lock_writer();
        let ts = g.next_ts();
        let cat = self.catalog();
        self.store.make_room()?;
        let had = cat.by_id(id).filter(|d| d.term + 1 == term);
        let Some(def) = had else {
            self.commit(ts, |w| record_applied(self.sys, w, at, ts))?;
            self.committed(&mut g, at, ts);
            return Ok(false);
        };
        let new = def.owned_by(to, term);
        let mut next = (*cat).clone();
        if to == self.sys {
            let new = Arc::new(new);
            new.first_expiry.set(def.first_expiry.get());
            next.by_name.insert(def.name.clone(), new.clone());
            let changing = self.store.owners.lock();
            self.commit(ts, |w| {
                put_shard(w, self.sys, &new)?;
                record_applied(self.sys, w, at, ts)
            })?;
            self.own.set_catalog(next);
            drop(changing);
            self.committed(&mut g, at, ts);
            return Ok(true);
        }
        // Its next group finds in the engine all that belongs to it.
        self.store_sessions_of(&mut g)?;
        next.by_name.remove(&def.name);
        let keyspace = def.name.clone();
        let given = Given { to, term, keyspace };
        next.given.insert(id, given.clone());
        let changing = self.store.owners.lock();
        self.commit(ts, |w| {
            let key = layout::history_key(id);
            let floor = |b: Option<&[u8]>| b.map_or(Ok(0), decode_u64);
            let known = w.get_with(&key, floor)??;
            let own = meta_u64_in(w.base(), self.sys, HISTORY_FLOOR)?;
            w.insert(&key, &known.max(own).to_be_bytes())?;
            w.insert(&layout::definition_key(id), &new.encode())?;
            w.insert(&layout::given_key(self.sys, id), &given.encode())?;
            w.remove(&layout::shard_key(self.sys, id))?;
            record_applied(self.sys, w, at, ts)
        })?;
        self.own.set_catalog(next);
        drop(changing);
        g.sessions.remove(&id);
        self.committed(&mut g, at, ts);
        Ok(true)
    }

    /// What is here of shard `id`, to this group, which is to have it since
    /// `term`, from group `from`. [`Claim::Mine`] stays so until the group takes
    /// it over.
    pub fn claim(&self, id: u32, term: u32, from: u32) -> Result<Claim> {
        let owners = self.store.owners.lock();
        owners.claim(&self.store.read(), self.sys, (id, term), Some(from))
    }

    /// Take over shard `id`, which group `from` gave to this one as the `term`th
    /// time, as the command at log index `at`. Nobody may have read or written
    /// it above this group's commit timestamp.
    pub fn take_at(&self, id: u32, term: u32, from: u32, at: Option<u64>) -> Result<Taken> {
        let mut g = self.lock_writer();
        let ts = g.next_ts();
        let cat = self.catalog();
        let had = cat.by_id(id).is_some_and(|d| d.term >= term);
        if had || cat.given.get(&id).is_some_and(|g| g.term >= term) {
            self.store.make_room()?;
            self.commit(ts, |w| record_applied(self.sys, w, at, ts))?;
            self.committed(&mut g, at, ts);
            return Ok(Taken::Done);
        }
        let mut changing = self.store.owners.lock();
        match changing.claim(&self.store.read(), self.sys, (id, term), Some(from))? {
            Claim::Mine => {}
            Claim::Wait => return Ok(Taken::Wait),
            Claim::Free | Claim::Newer => {
                // From here on others may take its shards, which it must not
                // write to any more.
                self.store_sessions_of(&mut g)?;
                changing.lose(self.sys);
                return Ok(Taken::Lost);
            }
        }
        self.hold(id);
        let def = definition(&self.store.read(), id)?;
        let def = Arc::new(def.ok_or_else(|| Error::Corruption(format!("no shard {id}")))?);
        // What expired by now, but not when the other group last looked.
        let now = crate::hlc::millis(ts);
        let mut from = 0;
        loop {
            self.store.make_room()?;
            let due = dues_of(&self.store.read(), &def, from, now, EXPIRE_WHEN_IDLE)?;
            let Some(last) = due.last() else { break };
            from = last.record.expires_at_ms.unwrap_or(0);
            self.delete_due(&mut g, &due)?;
        }
        let view = self.store.read();
        let first = first_of(&view, id, from)?;
        def.first_expiry.set(first);
        let sessions = sessions_in(&view, id)?;
        let history =
            view.get_with(&layout::history_key(id), |b| b.map_or(Ok(0), decode_u64))??;
        let history = history.max(meta_u64_in(&view, self.sys, HISTORY_FLOOR)?);
        self.commit(ts, |w| {
            put_shard(w, self.sys, &def)?;
            w.remove(&layout::given_key(self.sys, id))?;
            let floor = layout::meta_key(self.sys, HISTORY_FLOOR);
            w.insert(&floor, &history.to_be_bytes())?;
            record_applied(self.sys, w, at, ts)
        })?;
        let mut next = (*cat).clone();
        next.given.remove(&id);
        next.by_name.insert(def.name.clone(), def);
        self.own.set_catalog(next);
        drop(changing);
        g.sessions.insert(id, sessions);
        g.next_expiry_ms = g.next_expiry_ms.min(first);
        self.committed(&mut g, at, ts);
        Ok(Taken::Done)
    }

    /// This group's number.
    pub fn group(&self) -> u32 {
        self.sys
    }

    /// Whether the node's engine has a group of this number.
    pub fn has_group(&self, group: u32) -> bool {
        self.store.owners.lock().contains_key(&group)
    }

    /// Whether the replica has all that it counts on, and may go on.
    pub fn whole(&self) -> bool {
        self.own.whole.load(Ordering::Acquire)
    }

    /// The replica goes on from a snapshot, and no longer from its log: the
    /// others are not to wait for it.
    pub fn give_up(&self) {
        self.store.owners.lock().lose(self.sys);
    }

    /// It goes on from its log after all, if it still has all it counts on.
    /// Whether it has.
    pub fn go_on(&self) -> Result<bool> {
        let owners = self.store.owners.lock();
        let view = self.store.read();
        for (id, term) in super::shards_in(&view, self.sys)? {
            if owner_in(&view, id)? != Some((self.sys, term)) || owners.reserved(self.sys, id) {
                return Ok(false);
            }
        }
        if let Some(o) = owners.get(&self.sys) {
            o.whole.store(true, Ordering::Release);
        }
        Ok(true)
    }
}

impl Changing<'_> {
    pub(super) fn lose(&mut self, group: u32) {
        if let Some(o) = self.get(&group) {
            o.whole.store(false, Ordering::Release);
        }
    }

    pub(super) fn whole(&mut self, group: u32) {
        if let Some(o) = self.get(&group) {
            o.whole.store(true, Ordering::Release);
        }
    }
}

fn decode_u64(b: &[u8]) -> Result<u64> {
    let b = b.try_into().map(u64::from_be_bytes);
    b.map_err(|_| Error::Corruption("bad history of a shard".into()))
}
