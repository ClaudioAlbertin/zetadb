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
        v.push(1);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The format, byte for byte, and its refusals.
    // spec: R-STOR-2
    #[test]
    fn records_round_trip_in_format_1() {
        let bytes: &[u8] = &[
            1, // format
            0, 0, 0, 0, 0, 0, 0, 42, // version
            0, 1, // one key
            0, 3, 0, 2, b'a', b'b', // index 3, "ab"
            b'h', b'i', // value
        ];
        let r = StoredRecord::decode(bytes).unwrap();
        assert_eq!(
            r,
            StoredRecord {
                version: 42,
                keys: vec![(3, b"ab".to_vec())],
                value: b"hi".to_vec(),
            }
        );
        assert_eq!(r.encode(), bytes);
        assert!(StoredRecord::decode(&[2]).is_err(), "unknown format");
        assert!(StoredRecord::decode(&bytes[..14]).is_err(), "cut short");
    }
}
