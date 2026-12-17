//! The stored form of a record (value of a primary-key entry).
//!
//! Layout: format byte · version u64 · key count u16 · per key
//! (index id u16 · length u16 · encoded key) · in format 2 only, eight
//! counters (i64 each) · value bytes. A record whose counters are all zero
//! is written in format 1, so records that never use counters cost
//! nothing for them.

use crate::catalog::Reader;
use crate::error::{Error, Result};
use crate::types::Counters;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRecord {
    pub version: u64,
    /// (index id, encoded key), sorted and unique.
    pub keys: Vec<(u16, Vec<u8>)>,
    pub value: Vec<u8>,
    pub counters: Counters,
}

impl StoredRecord {
    pub fn encode(&self) -> Vec<u8> {
        let klen: usize = self.keys.iter().map(|(_, k)| 4 + k.len()).sum();
        let with_counters = self.counters.iter().any(|&c| c != 0);
        let mut v = Vec::with_capacity(11 + klen + 64 + self.value.len());
        v.push(if with_counters { 2 } else { 1 });
        v.extend_from_slice(&self.version.to_be_bytes());
        v.extend_from_slice(&(self.keys.len() as u16).to_be_bytes());
        for (idx, k) in &self.keys {
            v.extend_from_slice(&idx.to_be_bytes());
            v.extend_from_slice(&(k.len() as u16).to_be_bytes());
            v.extend_from_slice(k);
        }
        if with_counters {
            for c in self.counters {
                v.extend_from_slice(&c.to_be_bytes());
            }
        }
        v.extend_from_slice(&self.value);
        v
    }

    pub fn decode(b: &[u8]) -> Result<StoredRecord> {
        let mut r = Reader { b, pos: 0 };
        let format = r.u8()?;
        if format != 1 && format != 2 {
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
        let mut counters = Counters::default();
        if format == 2 {
            for c in &mut counters {
                *c = r.u64()? as i64;
            }
        }
        let value = r.rest().to_vec();
        Ok(StoredRecord {
            version,
            keys,
            value,
            counters,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A record without counters keeps format 1, byte for byte, so
    /// existing data reads as before; one with counters round-trips in
    /// format 2.
    // spec: R-DATA-2, R-API-7
    #[test]
    fn counters_round_trip_and_cost_nothing_unused() {
        let mut r = StoredRecord {
            version: 7,
            keys: vec![(1, b"k".to_vec())],
            value: b"value".to_vec(),
            counters: Counters::default(),
        };
        let plain = r.encode();
        assert_eq!(plain[0], 1);
        assert_eq!(plain.len(), 1 + 8 + 2 + 2 + 2 + 1 + 5);
        assert_eq!(StoredRecord::decode(&plain).unwrap(), r);
        r.counters = [i64::MIN, -1, 0, 1, 0, 0, 0, i64::MAX];
        let with = r.encode();
        assert_eq!(with[0], 2);
        assert_eq!(with.len(), plain.len() + 64);
        assert_eq!(StoredRecord::decode(&with).unwrap(), r);
        assert!(StoredRecord::decode(&[3]).is_err());
        assert!(StoredRecord::decode(&with[..with.len() - 5 - 60]).is_err());
    }

    /// A record as the format-1 encoder wrote it before counters existed
    /// (R-STOR-2): it must keep reading, with all counters zero.
    // spec: R-STOR-2, R-DATA-2
    #[test]
    fn reads_records_written_before_counters() {
        let old: &[u8] = &[
            1, // format
            0, 0, 0, 0, 0, 0, 0, 42, // version
            0, 1, // one key
            0, 3, 0, 2, b'a', b'b', // index 3, "ab"
            b'h', b'i', // value
        ];
        let r = StoredRecord::decode(old).unwrap();
        assert_eq!(
            r,
            StoredRecord {
                version: 42,
                keys: vec![(3, b"ab".to_vec())],
                value: b"hi".to_vec(),
                counters: [0; 8],
            }
        );
        assert_eq!(r.encode(), old, "and it is written back unchanged");
    }
}
