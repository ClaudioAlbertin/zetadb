//! Keyspace and index definitions (SPEC R-DATA-1, R-DATA-7).

use std::collections::HashMap;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::limits::check_key_set;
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
    pub id: u32,
    pub name: String,
    pub indexes: Vec<IndexMeta>,
    /// Whether the keyspace keeps a change feed (R-CDC-5).
    pub changes: bool,
    /// The indexes' positions in the order of their names, to find one by:
    /// there can be tens of thousands.
    by_name: Vec<u16>,
}

impl KeyspaceDef {
    pub fn new(id: u32, name: &str, indexes: &[IndexDef], changes: bool) -> KeyspaceDef {
        Self::from_parts(
            id,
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

    fn from_parts(id: u32, name: String, indexes: Vec<IndexMeta>, changes: bool) -> KeyspaceDef {
        // Invariant: no more than ids, so positions fit too.
        let mut by_name: Vec<u16> = (0..=u16::MAX).take(indexes.len()).collect();
        by_name.sort_unstable_by(|a, b| {
            indexes[usize::from(*a)]
                .name
                .cmp(&indexes[usize::from(*b)].name)
        });
        KeyspaceDef {
            id,
            name,
            indexes,
            changes,
            by_name,
        }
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
        check_key_set("indexes per keyspace", self.indexes.len() + 1, sizes)?;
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
        v.push(2u8); // format version
        v.extend_from_slice(&self.id.to_be_bytes());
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
        // Format 2 adds the change feed flag; format 1 kept every feed off.
        let format = r.u8()?;
        if format != 1 && format != 2 {
            return Err(Error::Corruption(
                "unknown keyspace definition format".into(),
            ));
        }
        let id = r.u32()?;
        let name = r.str()?;
        let n = r.u16()?;
        let mut indexes = Vec::with_capacity(n as usize);
        for _ in 0..n {
            let id = r.u16()?;
            let unique = r.u8()? != 0;
            let name = r.str()?;
            indexes.push(IndexMeta { id, name, unique });
        }
        let changes = format == 2 && r.u8()? != 0;
        Ok(Self::from_parts(id, name, indexes, changes))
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
            let def = KeyspaceDef::new(7, "k", &[index], changes);
            assert_eq!(KeyspaceDef::decode(&def.encode()).unwrap(), def);
        }
        // Format 1, written before the flag existed, reads as off.
        let mut v1 = KeyspaceDef::new(7, "k", &[], true).encode();
        v1[0] = 1;
        v1.pop();
        assert!(!KeyspaceDef::decode(&v1).unwrap().changes);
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
    pub by_name: HashMap<String, Arc<KeyspaceDef>>,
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

    /// The id for a new keyspace in the range whose system keyspace is
    /// `sys`: the ids after `sys`, within the range's block.
    pub fn next_keyspace_id(&self, sys: u32) -> Result<u32> {
        let max = self.by_name.values().map(|k| k.id).max().unwrap_or(sys);
        match max.checked_add(1) {
            Some(id) if crate::layout::range_of(id) == crate::layout::range_of(sys) => Ok(id),
            _ => Err(Error::LimitExceeded("keyspaces per range")),
        }
    }
}
