//! The answer to a scan. A page holds up to thousands of records, so each is
//! encoded straight from where it is stored, and decoded when it is taken.

use bytes::{BufMut, Bytes};
use prost::{Message, encode_length_delimiter, length_delimiter_len};
use zeta_core::tuple::ComponentRef;
use zeta_core::{Error, RecordRef, ScanItem, Tuple};

use crate::pb;

/// `ScanResponse` of the protocol, its items still encoded: in a message, bytes
/// and a message are the same.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ScanResponse {
    /// Each a `pb::ScanItem`.
    #[prost(bytes = "bytes", repeated, tag = "1")]
    pub items: Vec<Bytes>,
    #[prost(bytes = "bytes", tag = "2")]
    pub cursor: Bytes,
}

pub fn scan_item_from_pb(item: Bytes) -> Result<ScanItem, Error> {
    let i = pb::ScanItem::decode(item).map_err(|e| crate::bad(&format!("scan item: {e}")))?;
    let record = i
        .record
        .ok_or_else(|| crate::bad("scan item without record"))?;
    Ok(ScanItem {
        key: crate::tuple_from_pb(i.key)?,
        record: crate::record_from_pb(record)?,
    })
}

/// The most memory reserved for a page before its records are read.
const RESERVE: usize = 256 << 10;

/// Encodes the records of a page, one after another.
#[derive(Default)]
pub struct ScanItems {
    out: Vec<u8>,
    /// Where each ends in `out`.
    ends: Vec<usize>,
}

impl ScanItems {
    /// Add a record found under the encoded key `key`, of a page of up to `limit`.
    /// Returns how many bytes it takes.
    pub fn add(&mut self, key: &[u8], r: &RecordRef<'_>, limit: u32) -> Result<usize, Error> {
        let from = self.out.len();
        let out = &mut self.out;
        tuple(out, 1, key)?;
        message(out, 2, r.value.len() + 128, |out| {
            tuple(out, 1, r.pk)?;
            if !r.value.is_empty() {
                bytes(out, 2, r.value);
            }
            if r.version != 0 {
                out.push(3 << 3);
                varint(out, r.version);
            }
            for (index, key) in &r.keys {
                message(out, 4, key.len(), |out| {
                    if !index.is_empty() {
                        bytes(out, 1, index.as_bytes());
                    }
                    tuple(out, 2, key)
                })?;
            }
            if let Some(t) = r.expires_at_ms {
                out.push(6 << 3);
                varint(out, t);
            }
            Ok(())
        })?;
        let len = out.len() - from;
        if self.ends.is_empty() {
            // The others are likely as long.
            let all = (len + len / 8).saturating_mul(limit as usize);
            out.reserve(all.min(RESERVE));
        }
        self.ends.push(self.out.len());
        Ok(len)
    }

    pub fn into_items(self) -> Vec<Bytes> {
        let mut out = Bytes::from(self.out);
        let mut from = 0;
        let item = |end: usize| {
            let item = out.split_to(end - from);
            from = end;
            item
        };
        self.ends.into_iter().map(item).collect()
    }
}

// Every field number here is below 16, so a field's key takes a byte.
const LENGTH_DELIMITED: u8 = 2;

fn varint(out: &mut Vec<u8>, v: u64) {
    prost::encoding::encode_varint(v, out);
}

fn bytes(out: &mut Vec<u8>, field: u8, b: &[u8]) {
    out.push(field << 3 | LENGTH_DELIMITED);
    varint(out, b.len() as u64);
    out.put_slice(b);
}

/// Append a field that `body` writes the message of. Its length comes first but is
/// known last, so there is room for a length of `about`, and the message moves if
/// that was wrong.
fn message(
    out: &mut Vec<u8>,
    field: u8,
    about: usize,
    body: impl FnOnce(&mut Vec<u8>) -> Result<(), Error>,
) -> Result<(), Error> {
    out.push(field << 3 | LENGTH_DELIMITED);
    let at = out.len();
    let mut from = at + length_delimiter_len(about);
    out.resize(from, 0);
    body(out)?;
    let end = out.len();
    let len = end - from;
    let start = at + length_delimiter_len(len);
    if start != from {
        out.resize(end.max(end + start - from), 0);
        out.copy_within(from..end, start);
        from = start;
        out.truncate(from + len);
    }
    // Invariant: the slice has just the length's size.
    encode_length_delimiter(len, &mut &mut out[at..from]).expect("room for the length");
    Ok(())
}

/// Append a `pb::Tuple` field from an encoded tuple.
fn tuple(out: &mut Vec<u8>, field: u8, encoded: &[u8]) -> Result<(), Error> {
    message(out, field, encoded.len(), |out| {
        for c in Tuple::components(encoded) {
            let c = c?;
            let about = match &c {
                ComponentRef::Bytes(b) => b.len() + 6,
                ComponentRef::String(s) => s.len() + 6,
                ComponentRef::Plain(_) => 0,
            };
            message(out, 1, about, |out| {
                match c {
                    ComponentRef::Bytes(b) => bytes(out, 2, &b),
                    ComponentRef::String(s) => bytes(out, 3, s.as_bytes()),
                    ComponentRef::Plain(c) => crate::component_into_pb(c)
                        .encode(out)
                        .expect("a Vec grows as needed"),
                }
                Ok(())
            })?;
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::rng::SimRng;
    use zeta_core::{Component, IndexKey, Record};

    fn component(rng: &mut SimRng) -> Component {
        let len = *rng.choose(&[0, 1, 5, 120, 130, 700]);
        match rng.range(0, 9) {
            0 => Component::Null,
            // Bytes with zeros are escaped in the key.
            1 => Component::Bytes((0..len).map(|_| rng.range(0, 3) as u8).collect()),
            2 => Component::String((0..len).map(|_| *rng.choose(&['a', 'é', '\0'])).collect()),
            3 => Component::I64(rng.next_u64() as i64 >> rng.range(0, 64)),
            4 => Component::U64(rng.next_u64() >> rng.range(0, 64)),
            5 => Component::F64(*rng.choose(&[0.0, -0.0, 1.5, f64::INFINITY])),
            6 => Component::Bool(rng.chance(1, 2)),
            7 => Component::Uuid(rng.bytes(16).try_into().unwrap()),
            _ => Component::Timestamp(rng.next_u64() as i64 >> rng.range(0, 64)),
        }
    }

    /// A page encoded from stored records is, byte for byte, the message that the
    /// protocol's own types make of the same records.
    // spec: R-WIRE-1
    #[test]
    fn records_encode_as_the_generated_messages_do() {
        let mut rng = SimRng::new(1);
        for _ in 0..300 {
            let mut tuple = |n| Tuple((0..rng.range(0, n)).map(|_| component(&mut rng)).collect());
            let (key, pk) = (tuple(4), tuple(4));
            let keys: Vec<_> = (0..3).map(|i| (format!("by{i}"), tuple(3))).collect();
            let len = *rng.choose(&[0, 1, 100, 127, 128, 5000, 20_000]);
            let keys = keys[..rng.range(0, 4) as usize].to_vec();
            let record = Record {
                pk: pk.clone(),
                value: rng.bytes(len),
                version: rng.next_u64() >> rng.range(0, 64),
                keys: keys
                    .iter()
                    .map(|(i, k)| IndexKey::new(i, k.clone()))
                    .collect(),
                expires_at_ms: rng.chance(1, 3).then(|| rng.next_u64()),
            };
            let encoded: Vec<_> = keys.iter().map(|(i, k)| (i, k.encode())).collect();
            let stored = RecordRef {
                pk: &pk.encode(),
                value: &record.value,
                version: record.version,
                keys: encoded.iter().map(|(i, k)| (i.as_str(), &k[..])).collect(),
                expires_at_ms: record.expires_at_ms,
            };
            let mut items = ScanItems::default();
            let mut sizes = Vec::new();
            for _ in 0..3 {
                sizes.push(items.add(&key.encode(), &stored, 3).unwrap());
            }
            let items = items.into_items();
            assert_eq!(items.iter().map(Bytes::len).collect::<Vec<_>>(), sizes);
            let want = pb::ScanItem {
                key: Some(crate::tuple_to_pb(&key)),
                record: Some(crate::record_to_pb(record.clone())),
            };
            for item in items {
                assert_eq!(item, want.encode_to_vec());
                assert_eq!(
                    scan_item_from_pb(item).unwrap(),
                    ScanItem {
                        key: key.clone(),
                        record: record.clone()
                    }
                );
            }
        }
    }
}
