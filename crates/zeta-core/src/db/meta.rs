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

use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::catalog::{Catalog, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout;
use crate::limits::{MAX_SCAN_BYTES, check_key_set};
use crate::lsm::Lsm;
use crate::types::IndexDef;

use super::{Db, WriterState, meta_u64_in, record_applied, validate_name};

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
        Ok(layout::group_of(self.keyspaces.get(name)?.id))
    }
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
    /// index `at` (R-PART-6). It goes to whichever of the `groups` groups
    /// holds the fewest keyspaces, lowest first, with the next id of that
    /// group's block, and never to the meta group, unless there is no other:
    /// no cluster has fewer than two, but a database on its own is one
    /// group. Idempotent for the same definition; another one with
    /// the name is `AlreadyExists`. Returns the definition.
    pub fn define_keyspace_at(
        &self,
        name: &str,
        indexes: &[IndexDef],
        changes: bool,
        groups: u32,
        at: Option<u64>,
    ) -> Result<KeyspaceDef> {
        self.is_meta()?;
        validate_keyspace(name, indexes)?;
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
        let mut count = vec![0u32; groups as usize];
        for d in dir.keyspaces.by_name.values() {
            if let Some(c) = count.get_mut(layout::group_of(d.id) as usize) {
                *c += 1;
            }
        }
        // A group whose block of ids is used up takes no more.
        let (_, id) = (u32::from(groups > 1)..groups)
            .filter_map(|r| Some((r, next_id(&dir.keyspaces, r).ok()?)))
            .min_by_key(|(r, _)| (count[*r as usize], *r))
            .ok_or(Error::LimitExceeded("keyspaces per group"))?;
        let def = KeyspaceDef::new(id, name, indexes, changes);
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
        let own = layout::group_of(def.id) == layout::META_GROUP;
        self.store.make_room()?;
        self.commit(ts, |tx| {
            tx.insert(&layout::directory_key(&def.name), &def.encode())?;
            tx.insert(
                &layout::meta_key(self.sys, DIRECTORY_VERSION),
                &version.to_be_bytes(),
            )?;
            if own {
                tx.insert(&layout::catalog_key(self.sys, &def.name), &def.encode())?;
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
            self.publish(self.catalog(), def.clone());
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
        let group = layout::group_of(self.sys);
        let cat = self.catalog();
        let mut defs: Vec<KeyspaceDef> = dir
            .keyspaces
            .by_name
            .values()
            .filter(|d| layout::group_of(d.id) == group)
            .filter(|d| cat.by_name.get(&d.name).is_none_or(|c| older(c, d)))
            .map(|d| (**d).clone())
            .collect();
        defs.sort_by_key(|d| d.id);
        let mut bytes = 0;
        let fit = defs.iter().take(MAX_INSTALL).take_while(|d| {
            let room = bytes < MAX_SCAN_BYTES;
            bytes += d.name.len() + d.indexes.iter().map(|i| 8 + i.name.len()).sum::<usize>();
            room
        });
        let fit = fit.count();
        let version = if defs.len() > fit {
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
    pub fn install_catalog_at(&self, i: &CatalogInstall, at: Option<u64>) -> Result<()> {
        let group = layout::group_of(self.sys);
        for d in &i.defs {
            if layout::group_of(d.id) != group || d.id == self.sys {
                return Err(Error::InvalidArgument(format!(
                    "keyspace {} (id {}) is not of group {group}",
                    d.name, d.id
                )));
            }
        }
        let mut w = self.lock_writer();
        let ts = w.next_ts();
        let installs = self.catalog_installs();
        let apply = i.after == installs;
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
        let defs: Vec<&KeyspaceDef> = i
            .defs
            .iter()
            .filter(|d| cat.by_name.get(&d.name).is_none_or(|c| older(c, d)))
            .collect();
        let version = self.catalog_version().max(i.version);
        self.store.make_room()?;
        self.commit(ts, |tx| {
            if apply {
                for d in &defs {
                    tx.insert(&layout::catalog_key(self.sys, &d.name), &d.encode())?;
                }
                tx.insert(
                    &layout::meta_key(self.sys, CATALOG_VERSION),
                    &version.to_be_bytes(),
                )?;
                tx.insert(
                    &layout::meta_key(self.sys, CATALOG_INSTALLS),
                    &(installs + 1).to_be_bytes(),
                )?;
            }
            record_applied(self.sys, tx, at, ts)
        })?;
        self.committed(&mut w, at, ts);
        if !apply {
            return Ok(());
        }
        self.catalog_version.store(version, Ordering::Release);
        self.catalog_installs.store(installs + 1, Ordering::Release);
        if !defs.is_empty() {
            let mut next = (*cat).clone();
            for d in defs {
                next.by_name.insert(d.name.clone(), Arc::new(d.clone()));
            }
            *self.catalog.write().expect("catalog lock poisoned") = Arc::new(next);
        }
        Ok(())
    }
}

/// Whether definition `held` is older than `new` of the same keyspace. A
/// keyspace's definition only ever gains indexes.
fn older(held: &KeyspaceDef, new: &KeyspaceDef) -> bool {
    held.indexes.len() < new.indexes.len()
}

/// The next free id in group `group`'s block.
fn next_id(keyspaces: &Catalog, group: u32) -> Result<u32> {
    let sys = layout::system_ks(group);
    let max = keyspaces
        .by_name
        .values()
        .map(|k| k.id)
        .filter(|id| layout::group_of(*id) == group)
        .max()
        .unwrap_or(sys);
    match max.checked_add(1) {
        Some(id) if layout::group_of(id) == group => Ok(id),
        _ => Err(Error::LimitExceeded("keyspaces per group")),
    }
}

/// A keyspace's name and indexes are within the limits.
pub(super) fn validate_keyspace(name: &str, indexes: &[IndexDef]) -> Result<()> {
    validate_name(name)?;
    let sizes = indexes.iter().map(|d| d.name.len());
    check_key_set("indexes per keyspace", indexes.len(), sizes)?;
    let mut names = std::collections::HashSet::new();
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
