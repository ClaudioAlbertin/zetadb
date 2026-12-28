//! Keyspace and index definitions (SPEC R-DATA-1, R-DATA-7).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use foldhash::fast::FixedState;

use crate::error::{Error, Result};
use crate::limits::check_indexes;
use crate::types::IndexDef;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexMeta {
    /// 1-based; 0 is the primary key.
    pub id: u16,
    pub name: String,
    pub unique: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyspaceDef {
    /// The number of its shard, which no other ever gets.
    pub id: u32,
    /// The group that owns it.
    pub group: u32,
    /// How many times it was given from one group to another.
    pub term: u32,
    /// In the directory: the group that it is on its way to, if any.
    pub moving: Option<u32>,
    /// In the directory: the group that it is to end up in, if it is not there
    /// yet. It may pass through another on its way.
    pub goal: Option<u32>,
    pub name: String,
    pub indexes: Vec<IndexMeta>,
    /// Whether the keyspace keeps a change feed (R-CDC-5).
    pub changes: bool,
    /// The indexes' positions in the order of their names, to find one by:
    /// there can be tens of thousands.
    by_name: Vec<u16>,
    /// What the replica knows of when its records expire.
    pub(crate) first_expiry: FirstExpiry,
}

/// No record of a keyspace expires before this, in milliseconds since the
/// Unix epoch (R-API-9); some may expire later than it says. It is not part of
/// the definition: replicas may differ in it.
#[derive(Debug, Default)]
pub(crate) struct FirstExpiry(AtomicU64);

impl FirstExpiry {
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Under the writer lock, by whoever looked.
    pub fn set(&self, ms: u64) {
        self.0.store(ms, Ordering::Relaxed);
    }

    /// A record that expires then was written, or may be.
    pub fn note(&self, ms: u64) {
        if ms < self.get() {
            self.0.fetch_min(ms, Ordering::Relaxed);
        }
    }
}

impl Clone for FirstExpiry {
    fn clone(&self) -> Self {
        FirstExpiry(AtomicU64::new(self.get()))
    }
}

impl PartialEq for FirstExpiry {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for FirstExpiry {}

impl KeyspaceDef {
    pub fn new(
        id: u32,
        group: u32,
        name: &str,
        indexes: &[IndexDef],
        changes: bool,
    ) -> KeyspaceDef {
        Self::from_parts(
            (id, group, 0, None, None),
            name.to_string(),
            // Invariant: no more than ids (`validate_keyspace`).
            (1..=u16::MAX)
                .zip(indexes)
                .map(|(id, d)| IndexMeta {
                    id,
                    name: d.name.clone(),
                    unique: d.unique,
                })
                .collect(),
            changes,
        )
    }

    fn from_parts(
        (id, group, term, moving, goal): (u32, u32, u32, Option<u32>, Option<u32>),
        name: String,
        indexes: Vec<IndexMeta>,
        changes: bool,
    ) -> KeyspaceDef {
        // Invariant: no more than ids, so positions fit too.
        let mut by_name: Vec<u16> = (0..=u16::MAX).take(indexes.len()).collect();
        by_name.sort_unstable_by(|a, b| {
            indexes[usize::from(*a)]
                .name
                .cmp(&indexes[usize::from(*b)].name)
        });
        KeyspaceDef {
            id,
            group,
            term,
            moving,
            goal,
            name,
            indexes,
            changes,
            by_name,
            first_expiry: FirstExpiry::default(),
        }
    }

    /// The same, owned by `group` since the shard was given for the `term`th
    /// time.
    pub(crate) fn owned_by(&self, group: u32, term: u32) -> KeyspaceDef {
        KeyspaceDef {
            group,
            term,
            moving: None,
            goal: self.goal.filter(|g| *g != group),
            // Its owner has yet to look.
            first_expiry: FirstExpiry::default(),
            ..self.clone()
        }
    }

    /// The group that it is in, or is to end up in.
    pub fn home(&self) -> u32 {
        self.goal.unwrap_or(self.group)
    }

    /// Where `name` is in `by_name`, or would be.
    fn find(&self, name: &str) -> std::result::Result<usize, usize> {
        self.by_name
            .binary_search_by(|i| self.indexes[usize::from(*i)].name.as_str().cmp(name))
    }

    /// Whether creating the keyspace this way again would change nothing.
    pub fn is_same(&self, indexes: &[IndexDef], changes: bool) -> bool {
        self.changes == changes
            && self.indexes.len() == indexes.len()
            && self
                .indexes
                .iter()
                .zip(indexes)
                .all(|(a, b)| a.name == b.name && a.unique == b.unique)
    }

    /// This definition with `index` added; `None` if it has the same index
    /// already.
    pub fn with_index(&self, index: &IndexDef) -> Result<Option<KeyspaceDef>> {
        let at = self.find(&index.name);
        if let Ok(at) = at {
            let i = &self.indexes[usize::from(self.by_name[at])];
            return if i.unique == index.unique {
                Ok(None)
            } else {
                Err(Error::AlreadyExists(index.name.clone()))
            };
        }
        let sizes = self.indexes.iter().map(|i| i.name.len());
        let sizes = sizes.chain([index.name.len()]);
        check_indexes(self.indexes.len() + 1, sizes)?;
        let mut def = self.clone();
        let (Ok(at) | Err(at)) = at;
        // Invariant: fewer than there are ids, checked above.
        def.by_name.insert(at, self.indexes.len() as u16);
        def.indexes.push(IndexMeta {
            id: self.indexes.iter().map(|i| i.id).max().unwrap_or(0) + 1,
            name: index.name.clone(),
            unique: index.unique,
        });
        Ok(Some(def))
    }

    pub fn index(&self, name: &str) -> Result<&IndexMeta> {
        match self.find(name) {
            Ok(at) => Ok(&self.indexes[usize::from(self.by_name[at])]),
            Err(_) => Err(Error::IndexNotFound(name.to_string())),
        }
    }

    pub fn index_by_id(&self, id: u16) -> Result<&IndexMeta> {
        // Ids are given out in order, and no index is ever removed.
        let i = self.indexes.get(usize::from(id).wrapping_sub(1));
        i.filter(|i| i.id == id).ok_or_else(|| {
            Error::Corruption(format!(
                "record refers to unknown index id {id} in {}",
                self.name
            ))
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut v = Vec::new();
        v.push(5u8); // format version
        v.extend_from_slice(&self.id.to_be_bytes());
        v.extend_from_slice(&self.group.to_be_bytes());
        v.extend_from_slice(&self.term.to_be_bytes());
        // No shard moves to the meta group.
        for to in [self.moving, self.goal] {
            let to = to.unwrap_or(crate::layout::META_GROUP);
            v.extend_from_slice(&to.to_be_bytes());
        }
        put_str(&mut v, &self.name);
        v.extend_from_slice(&(self.indexes.len() as u16).to_be_bytes());
        for i in &self.indexes {
            v.extend_from_slice(&i.id.to_be_bytes());
            v.push(i.unique as u8);
            put_str(&mut v, &i.name);
        }
        v.push(self.changes as u8);
        v
    }

    pub fn decode(b: &[u8]) -> Result<KeyspaceDef> {
        let mut r = Reader { b, pos: 0 };
        if r.u8()? != 5 {
            return Err(Error::Corruption(
                "unknown keyspace definition format".into(),
            ));
        }
        let id = r.u32()?;
        let group = r.u32()?;
        let term = r.u32()?;
        let some = |g: u32| Some(g).filter(|g| *g != crate::layout::META_GROUP);
        let (moving, goal) = (some(r.u32()?), some(r.u32()?));
        let name = r.str()?;
        let n = r.u16()?;
        let mut indexes = Vec::with_capacity(n as usize);
        for _ in 0..n {
            let id = r.u16()?;
            let unique = r.u8()? != 0;
            let name = r.str()?;
            indexes.push(IndexMeta { id, name, unique });
        }
        let changes = r.u8()? != 0;
        Ok(Self::from_parts(
            (id, group, term, moving, goal),
            name,
            indexes,
            changes,
        ))
    }
}

#[cfg(test)]
mod def_tests {
    use super::*;

    // spec: R-DATA-1, R-CDC-5
    #[test]
    fn a_keyspace_definition_keeps_its_change_feed_flag() {
        for changes in [false, true] {
            let index = IndexDef {
                name: "by_x".into(),
                unique: true,
            };
            let def = KeyspaceDef::new(70_000, 7, "k", &[index], changes);
            assert_eq!(KeyspaceDef::decode(&def.encode()).unwrap(), def);
            let mut def = def.owned_by(8, 3);
            assert_eq!(KeyspaceDef::decode(&def.encode()).unwrap(), def);
            (def.moving, def.goal) = (Some(9), Some(10));
            assert_eq!(KeyspaceDef::decode(&def.encode()).unwrap(), def);
        }
    }
}

fn put_str(v: &mut Vec<u8>, s: &str) {
    v.extend_from_slice(&(s.len() as u16).to_be_bytes());
    v.extend_from_slice(s.as_bytes());
}

pub(crate) struct Reader<'a> {
    pub b: &'a [u8],
    pub pos: usize,
}

impl<'a> Reader<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let s = self
            .b
            .get(self.pos..self.pos + n)
            .ok_or_else(|| Error::Corruption("truncated stored data".into()))?;
        self.pos += n;
        Ok(s)
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(
            self.take(2)?.try_into().expect("2 bytes"),
        ))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().expect("4 bytes"),
        ))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().expect("8 bytes"),
        ))
    }
    pub fn str(&mut self) -> Result<String> {
        let n = self.u16()? as usize;
        String::from_utf8(self.take(n)?.to_vec())
            .map_err(|_| Error::Corruption("invalid utf-8".into()))
    }
    pub fn rest(&mut self) -> &'a [u8] {
        let s = &self.b[self.pos..];
        self.pos = self.b.len();
        s
    }
}

/// The in-memory catalog: an immutable snapshot, replaced wholesale on change.
#[derive(Clone, Debug, Default)]
pub struct Catalog {
    pub by_name: HashMap<String, Arc<KeyspaceDef>, FixedState>,
    /// The shards that the group had once and gave to another, by id.
    pub given: BTreeMap<u32, Given>,
}

/// To whom a shard was given, and which time that was.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Given {
    pub to: u32,
    pub term: u32,
    /// The keyspace that it holds.
    pub keyspace: String,
}

impl Given {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let who = u64::from(self.to) << 32 | u64::from(self.term);
        [&who.to_be_bytes(), self.keyspace.as_bytes()].concat()
    }

    pub(crate) fn decode(b: &[u8]) -> Result<Given> {
        let bad = || Error::Corruption("bad entry of a shard given away".into());
        let (who, name) = b.split_first_chunk().ok_or_else(bad)?;
        let who = u64::from_be_bytes(*who);
        Ok(Given {
            to: (who >> 32) as u32,
            term: who as u32,
            keyspace: String::from_utf8(name.to_vec()).map_err(|_| bad())?,
        })
    }
}

impl Catalog {
    /// The keyspace with id `id`, if any.
    pub fn by_id(&self, id: u32) -> Option<&Arc<KeyspaceDef>> {
        self.by_name.values().find(|d| d.id == id)
    }

    pub fn get(&self, name: &str) -> Result<&Arc<KeyspaceDef>> {
        self.by_name
            .get(name)
            .ok_or_else(|| Error::KeyspaceNotFound(name.to_string()))
    }

    /// The number for a new shard: after all there are. None is ever removed,
    /// so none is given out again.
    pub(crate) fn next_id(&self) -> Result<u32> {
        let ids = self.by_name.values().map(|k| k.id + 1);
        match ids.fold(crate::layout::FIRST_SHARD, u32::max) {
            // The last has no number after it ([`crate::layout::span`]).
            u32::MAX => Err(Error::LimitExceeded("keyspaces")),
            id => Ok(id),
        }
    }
}
