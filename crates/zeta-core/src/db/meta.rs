//! The meta range's directory and catalog (R-PART-6, E-0144).
//!
//! Range [`layout::META_RANGE`] holds every keyspace's definition in its
//! directory, and decides there which range each keyspace lives in and
//! its id, from that range's block. A schema change commits in the meta
//! range first. Every range then installs the definitions of its own
//! keyspaces into its catalog, as a command in its own log
//! ([`Db::install_catalog_at`]), so its replicas apply writes against the
//! same definitions in the same order. Each range records the directory
//! version its catalog matches; a range behind it installs what changed
//! ([`Db::catalog_behind`]).

use super::*;
use std::sync::atomic::Ordering;

/// In the meta range: the directory's version, raised by every change.
const DIRECTORY_VERSION: &str = "directory_version";
/// In every range: the directory version its catalog matches.
const CATALOG_VERSION: &str = "catalog_version";
/// In every range: how many installs its catalog has applied.
const CATALOG_INSTALLS: &str = "catalog_installs";
/// Definitions one install carries at most, to keep its log entry small.
const MAX_INSTALL: usize = 256;

/// Definitions for a range's catalog from the meta range's directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogInstall {
    /// How many installs the range must have applied before this one.
    pub after: u64,
    /// The directory version the catalog matches once this applies.
    pub version: u64,
    pub defs: Vec<KeyspaceDef>,
}

/// Every keyspace's definition and where it lives, as the meta range
/// holds it.
#[derive(Clone, Debug, Default)]
pub struct Directory {
    pub version: u64,
    pub keyspaces: Catalog,
}

impl Directory {
    /// The range holding keyspace `name`.
    pub fn locate(&self, name: &str) -> Result<u32> {
        Ok(layout::range_of(self.keyspaces.get(name)?.id))
    }
}

/// The directory version range `sys`'s catalog matches, and how many
/// installs it has applied.
pub(super) fn load_catalog_version(sys: u32, store: &Lsm) -> Result<(u64, u64)> {
    let view = store.read();
    Ok((
        meta_u64_in(&view, sys, CATALOG_VERSION)?,
        meta_u64_in(&view, sys, CATALOG_INSTALLS)?,
    ))
}

/// The directory in `store`, if range `sys` is the meta range.
pub(super) fn load_directory(sys: u32, store: &Lsm) -> Result<Directory> {
    let mut dir = Directory::default();
    if sys != layout::system_ks(layout::META_RANGE) {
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
    /// The meta range's directory; empty in any other range.
    pub fn directory(&self) -> Arc<Directory> {
        self.directory
            .read()
            .expect("directory lock poisoned")
            .clone()
    }

    fn is_meta(&self) -> Result<()> {
        if self.sys == layout::system_ks(layout::META_RANGE) {
            Ok(())
        } else {
            Err(Error::InvalidArgument(
                "schema changes go to the meta range".into(),
            ))
        }
    }

    /// In the meta range: define keyspace `name`, as the command at log
    /// index `at` (R-PART-6). It goes to whichever of ranges `0..ranges`
    /// holds the fewest keyspaces, lowest first, with the next id of that
    /// range's block. Idempotent for the same definition; another one with
    /// the name is `AlreadyExists`. Returns the definition.
    pub fn define_keyspace_at(
        &self,
        name: &str,
        indexes: &[IndexDef],
        changes: bool,
        ranges: u32,
        at: Option<u64>,
    ) -> Result<KeyspaceDef> {
        self.is_meta()?;
        validate_keyspace(name, indexes)?;
        let mut w = self.lock_writer();
        let dir = self.directory();
        if let Some(existing) = dir.keyspaces.by_name.get(name) {
            let same = existing.changes == changes
                && existing.indexes.len() == indexes.len()
                && existing
                    .indexes
                    .iter()
                    .zip(indexes)
                    .all(|(a, b)| a.name == b.name && a.unique == b.unique);
            return if same {
                Ok((**existing).clone())
            } else {
                Err(Error::AlreadyExists(name.to_string()))
            };
        }
        if ranges == 0 || ranges > layout::MAX_RANGES {
            return Err(Error::InvalidArgument(format!("{ranges} ranges")));
        }
        // Fewest keyspaces first, so that they spread over the ranges.
        let mut count = vec![0u32; ranges as usize];
        for d in dir.keyspaces.by_name.values() {
            if let Some(c) = count.get_mut(layout::range_of(d.id) as usize) {
                *c += 1;
            }
        }
        // A range whose block of ids is used up takes no more.
        let (_, id) = (0..ranges)
            .filter_map(|r| Some((r, next_id(&dir.keyspaces, r).ok()?)))
            .min_by_key(|(r, _)| (count[*r as usize], *r))
            .ok_or(Error::LimitExceeded("keyspaces per range"))?;
        let def = KeyspaceDef {
            id,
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
        self.commit_definition(&mut w, &dir, def, at)
    }

    /// In the meta range: add index `index` to keyspace `keyspace`, as the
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
        if let Some(i) = ks.indexes.iter().find(|i| i.name == index.name) {
            return if i.unique == index.unique {
                Ok((**ks).clone())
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
        self.commit_definition(&mut w, &dir, def, at)
    }

    /// Record `def` in the directory, raising its version. The meta range's
    /// own catalog always matches the directory: a keyspace of the meta
    /// range is installed in the same commit.
    fn commit_definition(
        &self,
        w: &mut WriterState,
        dir: &Directory,
        def: KeyspaceDef,
        at: Option<u64>,
    ) -> Result<KeyspaceDef> {
        let ts = w.next_ts();
        let version = dir.version + 1;
        let own = layout::range_of(def.id) == layout::META_RANGE;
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
        w.commit_ts = ts;
        if let Some(i) = at {
            w.applied = i;
            self.written(i, ts);
        }
        self.catalog_version.store(version, Ordering::Release);
        if own {
            w.catalog_changes += 1;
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

    /// The directory version this range's catalog matches.
    pub fn catalog_version(&self) -> u64 {
        self.catalog_version.load(Ordering::Acquire)
    }

    /// The installs applied to this range's catalog so far: the next
    /// install must name this count to apply.
    pub fn catalog_installs(&self) -> u64 {
        self.catalog_installs.load(Ordering::Acquire)
    }

    /// What this range must install to match directory `dir`: the
    /// definitions of its keyspaces that its catalog lacks or holds
    /// otherwise, or `None` if it matches. Past [`MAX_INSTALL`]
    /// definitions, the version stays, so that the next install carries
    /// on.
    pub fn catalog_behind(&self, dir: &Directory) -> Result<Option<CatalogInstall>> {
        let have = self.catalog_version();
        if dir.version <= have {
            return Ok(None);
        }
        let range = layout::range_of(self.sys);
        let cat = self.catalog();
        let mut defs: Vec<KeyspaceDef> = dir
            .keyspaces
            .by_name
            .values()
            .filter(|d| layout::range_of(d.id) == range)
            .filter(|d| cat.by_name.get(&d.name).is_none_or(|c| older(c, d)))
            .map(|d| (**d).clone())
            .collect();
        defs.sort_by_key(|d| d.id);
        let version = if defs.len() > MAX_INSTALL {
            defs.truncate(MAX_INSTALL);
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

    /// Apply install `i` to this range's catalog, as the command at log
    /// index `at` (R-PART-6): its definitions, and that the catalog now
    /// matches directory version `i.version`. It applies only after as
    /// many installs as it names, and does nothing otherwise: computed
    /// before another install applied, it may hold older definitions.
    /// Each definition must be of a keyspace of this range.
    pub fn install_catalog_at(&self, i: &CatalogInstall, at: Option<u64>) -> Result<()> {
        let range = layout::range_of(self.sys);
        for d in &i.defs {
            if layout::range_of(d.id) != range || d.id == self.sys {
                return Err(Error::InvalidArgument(format!(
                    "keyspace {} (id {}) is not of range {range}",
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
        w.commit_ts = ts;
        if let Some(i) = at {
            w.applied = i;
            self.written(i, ts);
        }
        if !apply {
            return Ok(());
        }
        self.catalog_version.store(version, Ordering::Release);
        self.catalog_installs.store(installs + 1, Ordering::Release);
        if !defs.is_empty() {
            w.catalog_changes += 1;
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

/// The next free id in range `range`'s block.
fn next_id(keyspaces: &Catalog, range: u32) -> Result<u32> {
    let sys = layout::system_ks(range);
    let max = keyspaces
        .by_name
        .values()
        .map(|k| k.id)
        .filter(|id| layout::range_of(*id) == range)
        .max()
        .unwrap_or(sys);
    match max.checked_add(1) {
        Some(id) if layout::range_of(id) == range => Ok(id),
        _ => Err(Error::LimitExceeded("keyspaces per range")),
    }
}

/// A keyspace's name and indexes are within the limits.
pub(super) fn validate_keyspace(name: &str, indexes: &[IndexDef]) -> Result<()> {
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
    Ok(())
}
