//! The stored form of a record (value of a primary-key entry).
//!
//! Layout: format byte (1) · version u64 · key count u16 · per key
//! (index id u16 · length u16 · encoded key) · value bytes. A record that
//! expires (R-API-9) has format byte 2, and its expiry u64 after the
//! version.

use crate::catalog::Reader;
use crate::error::{Error, Result};

/// `B` holds bytes: its own, or borrowed ones, so that a record is read
/// where it is stored, and written from where it came.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRecord<B = Vec<u8>> {
    pub version: u64,
    /// (index id, encoded key), sorted and unique.
    pub keys: Vec<(u16, B)>,
    pub value: B,
    /// Milliseconds since the Unix epoch.
    pub expires_at_ms: Option<u64>,
}

impl<B: AsRef<[u8]>> StoredRecord<B> {
    pub fn encode(&self) -> Vec<u8> {
        let value = self.value.as_ref();
        let klen: usize = self.keys.iter().map(|(_, k)| 4 + k.as_ref().len()).sum();
        let mut v = Vec::with_capacity(19 + klen + value.len());
        v.push(if self.expires_at_ms.is_some() { 2 } else { 1 });
        v.extend_from_slice(&self.version.to_be_bytes());
        if let Some(t) = self.expires_at_ms {
            v.extend_from_slice(&t.to_be_bytes());
        }
        v.extend_from_slice(&(self.keys.len() as u16).to_be_bytes());
        for (idx, k) in &self.keys {
            let k = k.as_ref();
            v.extend_from_slice(&idx.to_be_bytes());
            v.extend_from_slice(&(k.len() as u16).to_be_bytes());
            v.extend_from_slice(k);
        }
        v.extend_from_slice(value);
        v
    }
}

impl StoredRecord {
    /// A stored record's version and expiry, which come first.
    fn decode_head(r: &mut Reader) -> Result<(u64, Option<u64>)> {
        let expires = match r.u8()? {
            1 => false,
            2 => true,
            _ => return Err(Error::Corruption("unknown record format".into())),
        };
        let version = r.u64()?;
        Ok((version, expires.then(|| r.u64()).transpose()?))
    }

    /// Only the record's expiry, without copying the rest.
    pub fn decode_expiry(b: &[u8]) -> Result<Option<u64>> {
        Ok(Self::decode_head(&mut Reader { b, pos: 0 })?.1)
    }

    pub fn decode(b: &[u8]) -> Result<StoredRecord> {
        let r = StoredRecord::decode_in_place(b)?;
        Ok(StoredRecord {
            version: r.version,
            keys: r.keys.iter().map(|(id, k)| (*id, k.to_vec())).collect(),
            value: r.value.to_vec(),
            expires_at_ms: r.expires_at_ms,
        })
    }

    /// As [`StoredRecord::decode`], without copying anything.
    pub fn decode_in_place(b: &[u8]) -> Result<StoredRecord<&[u8]>> {
        let mut r = Reader { b, pos: 0 };
        let (version, expires_at_ms) = Self::decode_head(&mut r)?;
        let n = r.u16()?;
        let mut keys = Vec::with_capacity(n as usize);
        for _ in 0..n {
            let idx = r.u16()?;
            let len = r.u16()? as usize;
            keys.push((idx, r.take(len)?));
        }
        let value = r.rest();
        Ok(StoredRecord {
            version,
            keys,
            value,
            expires_at_ms,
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
                expires_at_ms: None,
            }
        );
        assert_eq!(r.encode(), bytes);
        assert!(StoredRecord::decode(&[3]).is_err(), "unknown format");
        assert!(StoredRecord::decode(&bytes[..14]).is_err(), "cut short");
    }

    // spec: R-STOR-2, R-API-9
    #[test]
    fn records_that_expire_round_trip_in_format_2() {
        let bytes: &[u8] = &[
            2, // format
            0, 0, 0, 0, 0, 0, 0, 42, // version
            0, 0, 0, 0, 0, 0, 1, 2, // expiry
            0, 0, // no keys
            b'h', b'i', // value
        ];
        let r = StoredRecord::decode(bytes).unwrap();
        assert_eq!(
            r,
            StoredRecord {
                version: 42,
                keys: vec![],
                value: b"hi".to_vec(),
                expires_at_ms: Some(258),
            }
        );
        assert_eq!(StoredRecord::decode_expiry(bytes), Ok(Some(258)));
        assert_eq!(r.encode(), bytes);
        assert!(StoredRecord::decode(&bytes[..14]).is_err(), "cut short");
    }
}
