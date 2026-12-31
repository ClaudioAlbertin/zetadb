//! The meta group's directory and catalog (R-PART-6, E-0144).
//!
//! Group [`layout::META_GROUP`] holds every keyspace's definition in its
//! directory, and decides there which group each keyspace lives in and
//! its id, from that group's block. A schema change commits in the meta
//! group first. Every group then installs the definitions of its own
//! keyspaces into its catalog, as a command in its own log
//! ([`Db::install_catalog_at`]), so its replicas apply writes against the
//! same definitions in the same order. Each group records the directory
//! version its catalog matches; a group behind it installs what changed
//! ([`Db::catalog_behind`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::catalog::{Catalog, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout;
use crate::limits::{MAX_SCAN_BYTES, check_indexes};
use crate::lsm::Lsm;
use crate::types::IndexDef;

use super::shard::{Taken, owner_in};
use super::{
    Db, MAX_ZONE_BYTES, Placement, WriterState, meta_u64_in, put_shard, record_applied,
    validate_name,
};

/// In the meta group: the directory's version, raised by every change.
const DIRECTORY_VERSION: &str = "directory_version";
/// In every group: the directory version its catalog matches.
const CATALOG_VERSION: &str = "catalog_version";
/// In every group: how many installs its catalog has applied.
const CATALOG_INSTALLS: &str = "catalog_installs";
/// Definitions one install carries at most, to keep its log entry small; it
/// also ends at [`MAX_SCAN_BYTES`] of them.
const MAX_INSTALL: usize = 256;

/// Definitions for a group's catalog from the meta group's directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogInstall {
    /// How many installs the group must have applied before this one.
    pub after: u64,
    /// The directory version the catalog matches once this applies.
    pub version: u64,
    pub defs: Vec<KeyspaceDef>,
}

/// Every keyspace's definition and where it lives, as the meta group
/// holds it.
#[derive(Clone, Debug, Default)]
pub struct Directory {
    pub version: u64,
    pub keyspaces: Catalog,
}

impl Directory {
    /// The group holding keyspace `name`.
    pub fn locate(&self, name: &str) -> Result<u32> {
        Ok(self.keyspaces.get(name)?.group)
    }

    /// The shards that are on their way to another group, in the order of their
    /// numbers, and to which.
    pub fn moving(&self) -> Vec<(&Arc<KeyspaceDef>, u32)> {
        let all = self.keyspaces.by_name.values();
        let mut all: Vec<_> = all.filter_map(|d| Some((d, d.moving?))).collect();
        all.sort_unstable_by_key(|(d, _)| d.id);
        all
    }

    /// Of `groups`, the one with the fewest keyspaces, counting those that are
    /// to end up there; the lowest of several.
    pub fn emptiest(&self, groups: impl IntoIterator<Item = u32>) -> Option<u32> {
        let mut count = BTreeMap::new();
        for d in self.keyspaces.by_name.values() {
            *count.entry(d.home()).or_insert(0u32) += 1;
        }
        let of = |g: &u32| (count.get(g).copied().unwrap_or(0), *g);
        groups.into_iter().min_by_key(of)
    }

    /// The groups that give or get one. Their replicas stay where they are
    /// meanwhile: what is in the shard is only on those nodes.
    pub fn busy(&self) -> BTreeSet<u32> {
        self.moving()
            .into_iter()
            .flat_map(|(d, to)| [d.group, to])
            .collect()
    }
}

/// Whether both groups have their replicas on the same nodes, and none is on
/// its way.
fn together(table: &Placement, a: u32, b: u32) -> bool {
    let on = table.settled_on(a);
    on.is_some() && on == table.settled_on(b)
}

/// The directory version group `sys`'s catalog matches, and how many
/// installs it has applied.
pub(super) fn load_catalog_version(sys: u32, store: &Lsm) -> Result<(u64, u64)> {
    let view = store.read();
    Ok((
        meta_u64_in(&view, sys, CATALOG_VERSION)?,
        meta_u64_in(&view, sys, CATALOG_INSTALLS)?,
    ))
}

/// The directory in `store`, if group `sys` is the meta group.
pub(super) fn load_directory(sys: u32, store: &Lsm) -> Result<Directory> {
    let mut dir = Directory::default();
    if sys != layout::system_ks(layout::META_GROUP) {
        return Ok(dir);
    }
    let view = store.read();
    dir.version = meta_u64_in(&view, sys, DIRECTORY_VERSION)?;
    let (lo, hi) = layout::prefix_range(&layout::prefix(sys, layout::DIRECTORY_INDEX));
    view.scan(
        lo.as_ref().map(Vec::as_slice),
        hi.as_ref().map(Vec::as_slice),
        false,
        |_, v| {
            let def = KeyspaceDef::decode(v)?;
            dir.keyspaces
                .by_name
                .insert(def.name.clone(), Arc::new(def));
            Ok(true)
        },
    )?;
    Ok(dir)
}

impl Db {
    /// The meta group's directory; empty in any other group.
    pub fn directory(&self) -> Arc<Directory> {
        self.directory
            .read()
            .expect("directory lock poisoned")
            .clone()
    }

    /// The group that keyspace `name` of the directory lies in. Every
    /// request asks, so this takes no reference to the directory, whose
    /// count all cores would contend for.
    pub fn locate(&self, name: &str) -> Result<u32> {
        self.directory
            .read()
            .expect("directory lock poisoned")
            .locate(name)
    }

    fn is_meta(&self) -> Result<()> {
        if self.sys == layout::system_ks(layout::META_GROUP) {
            Ok(())
        } else {
            Err(Error::InvalidArgument(
                "schema changes go to the meta group".into(),
            ))
        }
    }

    /// In the meta group: define keyspace `name`, as the command at log
    /// index `at` (R-PART-6). It goes to whichever group in use holds the
    /// fewest keyspaces, or is to, lowest first, as a shard with the next
    /// number of all. Before there is a table of placements, the groups are
    /// the first `groups`, and never the meta group, unless there is no other:
    /// a database on its own is one. Only a group counts whose home begins with
    /// the region `home`, or if that is empty, one with the cluster's home
    /// (R-PART-9). Idempotent for the same definition, wherever it is by now;
    /// another one with the name is `AlreadyExists`. Returns the definition.
    pub fn define_keyspace_at(
        &self,
        name: &str,
        indexes: &[IndexDef],
        changes: bool,
        home: &str,
        groups: u32,
        at: Option<u64>,
    ) -> Result<KeyspaceDef> {
        self.is_meta()?;
        validate_keyspace(name, indexes)?;
        if home.len() > MAX_ZONE_BYTES {
            return Err(Error::LimitExceeded("region name too long"));
        }
        let mut w = self.lock_writer();
        let dir = self.directory();
        if let Some(existing) = dir.keyspaces.by_name.get(name) {
            return if existing.is_same(indexes, changes) {
                Ok((**existing).clone())
            } else {
                Err(Error::AlreadyExists(name.to_string()))
            };
        }
        if groups == 0 || groups > layout::MAX_GROUPS {
            return Err(Error::InvalidArgument(format!("{groups} groups")));
        }
        // Fewest keyspaces first, so that they spread over the groups.
        let table = self.placement();
        if !home.is_empty() && table.at_home(home).next().is_none() {
            let homes = (1..=table.in_use).filter_map(|g| table.home_of(g).first());
            let homes: BTreeSet<&str> = homes.map(String::as_str).collect();
            let known = match homes.is_empty() {
                true => "no group has one".into(),
                false => {
                    let homes: Vec<&str> = homes.into_iter().collect();
                    format!("there are homes in {}", homes.join(", "))
                }
            };
            return Err(Error::InvalidArgument(format!(
                "no group has its home in region {home:?}: {known}"
            )));
        }
        let all: Vec<u32> = match table.version {
            0 => (u32::from(groups > 1)..groups).collect(),
            _ => table.at_home(home).filter(|g| table.takes(*g)).collect(),
        };
        let Some(group) = dir.emptiest(all) else {
            return Err(Error::Unavailable("no group has begun yet".into()));
        };
        let id = dir.keyspaces.next_id()?;
        let def = KeyspaceDef::new(id, group, name, indexes, changes);
        self.commit_definition(&mut w, &dir, def, at)
    }

    /// In the meta group: add index `index` to keyspace `keyspace`, as the
    /// command at log index `at`. Metadata only: the index starts empty.
    /// Idempotent for the same index. Returns the keyspace's definition.
    pub fn define_index_at(
        &self,
        keyspace: &str,
        index: &IndexDef,
        at: Option<u64>,
    ) -> Result<KeyspaceDef> {
        self.is_meta()?;
        validate_name(&index.name)?;
        let mut w = self.lock_writer();
        let dir = self.directory();
        let ks = dir.keyspaces.get(keyspace)?;
        let Some(def) = ks.with_index(index)? else {
            return Ok((**ks).clone());
        };
        self.commit_definition(&mut w, &dir, def, at)
    }

    /// In the meta group: keyspace `name` is to end up in group `to`, as the
    /// command at log index `at`. It takes the last step there at once if the
    /// two groups have their replicas on the same nodes; otherwise the meta
    /// group's leader sees to the steps ([`Db::pass_shard_at`]). A later goal
    /// replaces an earlier one, and the group that it is in ends it.
    pub fn send_shard_at(&self, name: &str, to: u32, at: Option<u64>) -> Result<()> {
        self.is_meta()?;
        let mut w = self.lock_writer();
        let dir = self.directory();
        let def = dir.keyspaces.get(name)?;
        let goal = Some(to).filter(|to| def.moving.is_some() || *to != def.group);
        if def.goal == goal {
            return Ok(());
        }
        let bad = |what: String| Err(Error::InvalidArgument(what));
        if to == layout::META_GROUP || def.group == layout::META_GROUP {
            return bad("the meta group neither gives nor gets data".into());
        }
        let table = self.placement();
        if to > table.in_use {
            return bad(format!("there is no group {to} in use"));
        }
        let mut def = (**def).clone();
        def.goal = goal;
        if goal.is_some() && def.moving.is_none() && together(&table, def.group, to) {
            def.moving = goal;
        }
        self.commit_definition(&mut w, &dir, def, at).map(drop)
    }

    /// In the meta group: keyspace `name`, which has a goal, takes the next step
    /// there and moves to group `to`, as the command at log index `at`. Both
    /// groups must have their replicas on the same nodes.
    /// [`Db::move_shard_at`] says what came of it.
    pub fn pass_shard_at(&self, name: &str, to: u32, at: Option<u64>) -> Result<()> {
        self.is_meta()?;
        let mut w = self.lock_writer();
        let dir = self.directory();
        let def = dir.keyspaces.get(name)?;
        if def.goal.is_none() || def.moving.is_some() || def.group == to {
            return Ok(());
        }
        if !together(&self.placement(), def.group, to) {
            let why = format!("groups {} and {to} are not on the same nodes", def.group);
            return Err(Error::Unavailable(why));
        }
        let mut def = (**def).clone();
        def.moving = Some(to);
        self.commit_definition(&mut w, &dir, def, at).map(drop)
    }

    /// In the meta group: record that `group` took over shard `id`, which was
    /// given for the `term`th time, as the command at log index `at`. It does
    /// nothing if the directory knows of that, or of a later time.
    pub fn move_shard_at(&self, id: u32, group: u32, term: u32, at: Option<u64>) -> Result<()> {
        self.is_meta()?;
        let mut w = self.lock_writer();
        let dir = self.directory();
        match dir.keyspaces.by_id(id).filter(|d| d.term < term) {
            Some(d) => {
                let def = d.owned_by(group, term);
                self.commit_definition(&mut w, &dir, def, at).map(drop)
            }
            None => {
                let ts = w.next_ts();
                self.store.make_room()?;
                self.commit(ts, |tx| record_applied(self.sys, tx, at, ts))?;
                self.committed(&mut w, at, ts);
                Ok(())
            }
        }
    }

    /// The shards of this group of which directory `dir` does not know yet that
    /// they came here ([`Db::move_shard_at`]).
    pub fn unheard_moves(&self, dir: &Directory) -> Vec<Arc<KeyspaceDef>> {
        let cat = self.catalog();
        let known = |d: &KeyspaceDef| dir.keyspaces.by_name.get(&d.name).map(|d| d.term);
        let all = cat.by_name.values();
        // One that the directory does not have is newer than this copy of it.
        let new = all.filter(|d| d.term > 0 && known(d).is_some_and(|t| t < d.term));
        let mut new: Vec<_> = new.cloned().collect();
        new.sort_unstable_by_key(|d| d.id);
        new
    }

    /// Record `def` in the directory, raising its version. The meta group's
    /// own catalog always matches the directory: a keyspace of the meta
    /// group is installed in the same commit.
    fn commit_definition(
        &self,
        w: &mut WriterState,
        dir: &Directory,
        def: KeyspaceDef,
        at: Option<u64>,
    ) -> Result<KeyspaceDef> {
        let ts = w.next_ts();
        let version = dir.version + 1;
        let own = def.group == layout::META_GROUP;
        if own {
            self.hold(def.id);
        }
        self.store.make_room()?;
        self.commit(ts, |tx| {
            tx.insert(&layout::directory_key(&def.name), &def.encode())?;
            tx.insert(
                &layout::meta_key(self.sys, DIRECTORY_VERSION),
                &version.to_be_bytes(),
            )?;
            if own {
                put_shard(tx, self.sys, &def)?;
            }
            tx.insert(
                &layout::meta_key(self.sys, CATALOG_VERSION),
                &version.to_be_bytes(),
            )?;
            record_applied(self.sys, tx, at, ts)
        })?;
        self.committed(w, at, ts);
        self.catalog_version.store(version, Ordering::Release);
        if own {
            self.publish(w, self.catalog(), def.clone());
        }
        let mut next = dir.clone();
        next.version = version;
        next.keyspaces
            .by_name
            .insert(def.name.clone(), Arc::new(def.clone()));
        *self.directory.write().expect("directory lock poisoned") = Arc::new(next);
        Ok(def)
    }

    /// The directory version this group's catalog matches.
    pub fn catalog_version(&self) -> u64 {
        self.catalog_version.load(Ordering::Acquire)
    }

    /// The installs applied to this group's catalog so far: the next
    /// install must name this count to apply.
    pub fn catalog_installs(&self) -> u64 {
        self.catalog_installs.load(Ordering::Acquire)
    }

    /// What this group must install to match directory `dir`: the
    /// definitions of its keyspaces that its catalog lacks or holds
    /// otherwise, or `None` if it matches. Past what one
    /// install carries, the version stays, so that the next install carries
    /// on.
    pub fn catalog_behind(&self, dir: &Directory) -> Result<Option<CatalogInstall>> {
        let have = self.catalog_version();
        if dir.version <= have {
            return Ok(None);
        }
        let cat = self.catalog();
        let mut defs: Vec<KeyspaceDef> = dir
            .keyspaces
            .by_name
            .values()
            .filter(|d| d.group == self.sys)
            .filter(|d| installs(&cat, d))
            .map(|d| (**d).clone())
            .collect();
        defs.sort_by_key(|d| d.id);
        // A shard that this group is about to take over may lack an index that
        // it has in the directory by now: it is installed after that.
        let comes = |d: &KeyspaceDef| {
            d.group == self.sys
                && d.term > 0
                && !cat.by_name.contains_key(&d.name)
                && cat.given.get(&d.id).is_none_or(|g| g.term < d.term)
        };
        let comes = dir.keyspaces.by_name.values().any(|d| comes(d));
        if comes && defs.is_empty() {
            return Ok(None);
        }
        let mut bytes = 0;
        let fit = defs.iter().take(MAX_INSTALL).take_while(|d| {
            let room = bytes < MAX_SCAN_BYTES;
            bytes += d.name.len() + d.indexes.iter().map(|i| 8 + i.name.len()).sum::<usize>();
            room
        });
        let fit = fit.count();
        let version = if comes || defs.len() > fit {
            defs.truncate(fit);
            have
        } else {
            dir.version
        };
        Ok(Some(CatalogInstall {
            after: self.catalog_installs(),
            version,
            defs,
        }))
    }

    /// Apply install `i` to this group's catalog, as the command at log
    /// index `at` (R-PART-6): its definitions, and that the catalog now
    /// matches directory version `i.version`. It applies only after as
    /// many installs as it names, and does nothing otherwise: computed
    /// before another install applied, it may hold older definitions.
    /// Each definition must be of a keyspace of this group.
    ///
    /// A replica that lags may create a shard that has long been given to another
    /// group, whose replica here has it by now, or is about to. Then nothing is
    /// applied, as all that follows would overwrite it: [`Taken::Lost`].
    pub fn install_catalog_at(&self, i: &CatalogInstall, at: Option<u64>) -> Result<Taken> {
        for d in &i.defs {
            if d.group != self.sys || d.id < layout::FIRST_SHARD {
                return Err(Error::InvalidArgument(format!(
                    "keyspace {} (id {}) is not of group {}",
                    d.name, d.id, self.sys
                )));
            }
        }
        let mut w = self.lock_writer();
        let ts = w.next_ts();
        let before = self.catalog_installs();
        let apply = i.after == before;
        let cat = self.catalog();
        if apply {
            for d in &i.defs {
                if let Some(c) = cat.by_name.get(&d.name)
                    && c.id != d.id
                {
                    return Err(Error::Corruption(format!(
                        "keyspace {} has id {} here but {} in the directory",
                        d.name, c.id, d.id
                    )));
                }
            }
        }
        // Never a definition older than the one held: an install computed
        // from a directory replica that lags could carry one.
        let defs = i.defs.iter().filter(|d| installs(&cat, d));
        // The directory may yet have to hear when the shard last changed hands.
        let own = |d: &KeyspaceDef| match cat.by_name.get(&d.name) {
            Some(c) => d.owned_by(self.sys, c.term),
            None => d.owned_by(self.sys, 0),
        };
        let defs: Vec<KeyspaceDef> = defs.map(own).collect();
        let version = self.catalog_version().max(i.version);
        self.store.make_room()?;
        let mut changing = self.store.owners.lock();
        if apply {
            let view = self.store.read();
            for d in defs.iter().filter(|d| cat.by_id(d.id).is_none()) {
                if owner_in(&view, d.id)?.is_some() || changing.reserved(self.sys, d.id) {
                    drop(view);
                    self.store_sessions_of(&mut w)?;
                    changing.lose(self.sys);
                    return Ok(Taken::Lost);
                }
            }
        }
        for d in defs.iter().filter(|_| apply) {
            self.hold(d.id);
        }
        self.commit(ts, |tx| {
            if apply {
                for d in &defs {
                    put_shard(tx, self.sys, d)?;
                }
                tx.insert(
                    &layout::meta_key(self.sys, CATALOG_VERSION),
                    &version.to_be_bytes(),
                )?;
                tx.insert(
                    &layout::meta_key(self.sys, CATALOG_INSTALLS),
                    &(before + 1).to_be_bytes(),
                )?;
            }
            record_applied(self.sys, tx, at, ts)
        })?;
        drop(changing);
        self.committed(&mut w, at, ts);
        if !apply {
            return Ok(Taken::Done);
        }
        self.catalog_version.store(version, Ordering::Release);
        self.catalog_installs.store(before + 1, Ordering::Release);
        for d in &defs {
            w.sessions.entry(d.id).or_default();
        }
        if !defs.is_empty() {
            let mut next = (*cat).clone();
            for d in defs {
                next.by_name.insert(d.name.clone(), Arc::new(d));
            }
            self.own.set_catalog(next);
        }
        Ok(Taken::Done)
    }
}

/// Whether a group with catalog `cat` installs `new` from the directory, which
/// says that the group owns it. A keyspace's definition only ever gains
/// indexes. A shard that changed hands comes from the group that had it, with
/// all that is in it, and never from here ([`super::shard`]).
fn installs(cat: &Catalog, new: &KeyspaceDef) -> bool {
    match cat.by_name.get(&new.name) {
        Some(held) => held.indexes.len() < new.indexes.len(),
        None => new.term == 0 && !cat.given.contains_key(&new.id),
    }
}

/// A keyspace's name and indexes are within the limits.
pub(super) fn validate_keyspace(name: &str, indexes: &[IndexDef]) -> Result<()> {
    validate_name(name)?;
    let sizes = indexes.iter().map(|d| d.name.len());
    check_indexes(indexes.len(), sizes)?;
    let mut names = crate::map::Set::default();
    for d in indexes {
        validate_name(&d.name)?;
        if !names.insert(&d.name) {
            return Err(Error::InvalidArgument(format!(
                "duplicate index name {}",
                d.name
            )));
        }
    }
    Ok(())
}
