//! The stored form of a record (value of a primary-key entry).
//!
//! Layout: format byte (1) · version u64 · key count u16 · per key
//! (index id u16 · length u16 · encoded key) · value bytes.

use crate::catalog::Reader;
use crate::error::{Error, Result};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRecord {
    pub version: u64,
    /// (index id, encoded key), sorted and unique.
    pub keys: Vec<(u16, Vec<u8>)>,
    pub value: Vec<u8>,
}

impl StoredRecord {
    pub fn encode(&self) -> Vec<u8> {
        let klen: usize = self.keys.iter().map(|(_, k)| 4 + k.len()).sum();
        let mut v = Vec::with_capacity(11 + klen + self.value.len());
        v.push(1u8);
        v.extend_from_slice(&self.version.to_be_bytes());
        v.extend_from_slice(&(self.keys.len() as u16).to_be_bytes());
        for (idx, k) in &self.keys {
            v.extend_from_slice(&idx.to_be_bytes());
            v.extend_from_slice(&(k.len() as u16).to_be_bytes());
            v.extend_from_slice(k);
        }
        v.extend_from_slice(&self.value);
        v
    }

    pub fn decode(b: &[u8]) -> Result<StoredRecord> {
        let mut r = Reader { b, pos: 0 };
        if r.u8()? != 1 {
            return Err(Error::Corruption("unknown record format".into()));
        }
        let version = r.u64()?;
        let n = r.u16()?;
        let mut keys = Vec::with_capacity(n as usize);
        for _ in 0..n {
            let idx = r.u16()?;
            let len = r.u16()? as usize;
            keys.push((idx, r.take(len)?.to_vec()));
        }
        let value = r.rest().to_vec();
        Ok(StoredRecord {
            version,
            keys,
            value,
        })
    }
}
