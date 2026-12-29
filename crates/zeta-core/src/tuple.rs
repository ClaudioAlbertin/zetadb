//! Typed tuples and their order-preserving, self-describing encoding
//! (SPEC R-DATA-4, R-DATA-5).
//!
//! Comparing two encodings with memcmp gives the same result as comparing the
//! tuples with [`Ord`]: component by component, with a tuple sorting before
//! every tuple it is a strict prefix of.
//!
//! Encoding of one component: a type tag byte, then:
//! - `Bytes`, `String`: the raw bytes with `0x00` escaped as `0x00 0xFF`,
//!   then a `0x00` terminator.
//! - `I64`, `Timestamp`: 8 bytes big-endian with the sign bit flipped.
//! - `U64`: 8 bytes big-endian.
//! - `F64`: 8 bytes big-endian of the IEEE bits, transformed so that byte order
//!   equals `f64::total_cmp`.
//! - `Uuid`: the 16 raw bytes.
//! - `Null`, `Bool`: the tag alone (false and true have distinct tags).
//!
//! All tags are `>= 0x05` and `< 0xFF`. Bytes below `0x05` are free for the
//! storage layout to use as separators (see [`crate::layout`]), and `0xFF`
//! sorts after every possible continuation of a tuple, which makes prefix
//! upper bounds easy.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;

use crate::error::{Error, Result};

pub const TAG_NULL: u8 = 0x05;
pub const TAG_BYTES: u8 = 0x10;
pub const TAG_STRING: u8 = 0x20;
pub const TAG_I64: u8 = 0x30;
pub const TAG_U64: u8 = 0x31;
pub const TAG_F64: u8 = 0x40;
pub const TAG_FALSE: u8 = 0x50;
pub const TAG_TRUE: u8 = 0x51;
pub const TAG_UUID: u8 = 0x60;
pub const TAG_TIMESTAMP: u8 = 0x70;

/// One component of a key tuple.
#[derive(Clone, Debug)]
pub enum Component {
    Null,
    Bytes(Vec<u8>),
    String(String),
    I64(i64),
    U64(u64),
    F64(f64),
    Bool(bool),
    Uuid([u8; 16]),
    /// Microseconds since the Unix epoch.
    Timestamp(i64),
}

/// A component where its encoding lies: copied only if it has escaped bytes.
#[derive(Clone, Debug)]
pub enum ComponentRef<'a> {
    Bytes(Cow<'a, [u8]>),
    String(Cow<'a, str>),
    /// Any other, which takes no memory of its own.
    Plain(Component),
}

impl From<ComponentRef<'_>> for Component {
    fn from(c: ComponentRef<'_>) -> Component {
        match c {
            ComponentRef::Bytes(b) => Component::Bytes(b.into_owned()),
            ComponentRef::String(s) => Component::String(s.into_owned()),
            ComponentRef::Plain(c) => c,
        }
    }
}

impl Component {
    fn tag(&self) -> u8 {
        match self {
            Component::Null => TAG_NULL,
            Component::Bytes(_) => TAG_BYTES,
            Component::String(_) => TAG_STRING,
            Component::I64(_) => TAG_I64,
            Component::U64(_) => TAG_U64,
            Component::F64(_) => TAG_F64,
            Component::Bool(false) => TAG_FALSE,
            Component::Bool(true) => TAG_TRUE,
            Component::Uuid(_) => TAG_UUID,
            Component::Timestamp(_) => TAG_TIMESTAMP,
        }
    }

    /// Length of the encoding without escapes: exact unless bytes or a
    /// string contain zero bytes.
    fn min_len(&self) -> usize {
        1 + match self {
            Component::Null | Component::Bool(_) => 0,
            Component::Bytes(b) => b.len() + 1,
            Component::String(s) => s.len() + 1,
            Component::I64(_) | Component::Timestamp(_) | Component::U64(_) | Component::F64(_) => {
                8
            }
            Component::Uuid(_) => 16,
        }
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        out.push(self.tag());
        match self {
            Component::Null | Component::Bool(_) => {}
            Component::Bytes(b) => encode_escaped(b, out),
            Component::String(s) => encode_escaped(s.as_bytes(), out),
            Component::I64(v) | Component::Timestamp(v) => {
                out.extend_from_slice(&((*v as u64) ^ (1 << 63)).to_be_bytes())
            }
            Component::U64(v) => out.extend_from_slice(&v.to_be_bytes()),
            Component::F64(v) => out.extend_from_slice(&f64_to_ordered(*v).to_be_bytes()),
            Component::Uuid(u) => out.extend_from_slice(u),
        }
    }
}

/// How many bytes of `data` are escaped.
fn zeros(data: &[u8]) -> usize {
    data.iter().filter(|b| **b == 0x00).count()
}

fn encode_escaped(data: &[u8], out: &mut Vec<u8>) {
    if !data.contains(&0x00) {
        out.extend_from_slice(data);
    } else {
        for &b in data {
            out.push(b);
            if b == 0x00 {
                out.push(0xFF);
            }
        }
    }
    out.push(0x00);
}

fn f64_to_ordered(v: f64) -> u64 {
    let bits = v.to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits | (1 << 63)
    }
}

fn ordered_to_f64(o: u64) -> f64 {
    let bits = if o >> 63 == 1 { o & !(1 << 63) } else { !o };
    f64::from_bits(bits)
}

impl PartialEq for Component {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Component {}

/// Equal components hash alike: of floats, those with the same bits are
/// equal.
impl std::hash::Hash for Component {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.tag().hash(h);
        match self {
            Component::Null | Component::Bool(_) => {}
            Component::Bytes(b) => b.hash(h),
            Component::String(s) => s.hash(h),
            Component::I64(v) | Component::Timestamp(v) => v.hash(h),
            Component::U64(v) => v.hash(h),
            Component::F64(v) => v.to_bits().hash(h),
            Component::Uuid(u) => u.hash(h),
        }
    }
}

impl PartialOrd for Component {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Structural order. Written independently of the encoding so that tests can
/// check the encoding against it.
impl Ord for Component {
    fn cmp(&self, other: &Self) -> Ordering {
        use Component::*;
        match (self, other) {
            (Bytes(a), Bytes(b)) => a.cmp(b),
            (String(a), String(b)) => a.as_bytes().cmp(b.as_bytes()),
            (I64(a), I64(b)) | (Timestamp(a), Timestamp(b)) => a.cmp(b),
            (U64(a), U64(b)) => a.cmp(b),
            (F64(a), F64(b)) => a.total_cmp(b),
            (Uuid(a), Uuid(b)) => a.cmp(b),
            _ => self.tag().cmp(&other.tag()),
        }
    }
}

impl fmt::Display for Component {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Component::Null => write!(f, "null"),
            Component::Bytes(b) => write!(
                f,
                "0x{}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
            Component::String(s) => write!(f, "{s:?}"),
            Component::I64(v) => write!(f, "{v}i"),
            Component::U64(v) => write!(f, "{v}u"),
            Component::F64(v) => write!(f, "{v}f"),
            Component::Bool(v) => write!(f, "{v}"),
            Component::Uuid(u) => write!(
                f,
                "uuid:{}",
                u.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
            Component::Timestamp(v) => write!(f, "ts:{v}"),
        }
    }
}

macro_rules! component_from {
    ($t:ty, $v:ident => $e:expr) => {
        impl From<$t> for Component {
            fn from($v: $t) -> Self {
                $e
            }
        }
    };
}
component_from!(u64, v => Component::U64(v));
component_from!(u32, v => Component::U64(v as u64));
component_from!(i64, v => Component::I64(v));
component_from!(i32, v => Component::I64(v as i64));
component_from!(f64, v => Component::F64(v));
component_from!(bool, v => Component::Bool(v));
component_from!(&str, v => Component::String(v.to_string()));
component_from!(String, v => Component::String(v));
component_from!(Vec<u8>, v => Component::Bytes(v));
component_from!(&[u8], v => Component::Bytes(v.to_vec()));
component_from!(uuid::Uuid, v => Component::Uuid(*v.as_bytes()));

/// A key: an ordered list of components.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tuple(pub Vec<Component>);

/// Build a tuple from values convertible into components: `tuple![1u64, "a"]`.
#[macro_export]
macro_rules! tuple {
    ($($x:expr),* $(,)?) => {
        $crate::tuple::Tuple(vec![$($crate::tuple::Component::from($x)),*])
    };
}

impl Tuple {
    pub fn new(components: Vec<Component>) -> Self {
        Tuple(components)
    }

    /// About how many bytes it takes in a message, not less.
    pub(crate) fn size(&self) -> usize {
        let component = |c: &Component| match c {
            Component::Bytes(b) => 16 + b.len(),
            Component::String(s) => 16 + s.len(),
            Component::Uuid(_) => 32,
            _ => 16,
        };
        8 + self.0.iter().map(component).sum::<usize>()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn starts_with(&self, prefix: &Tuple) -> bool {
        self.0.len() >= prefix.0.len() && self.0[..prefix.0.len()] == prefix.0[..]
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    /// Its encoded length, without the escapes that may add to it.
    pub fn min_len(&self) -> usize {
        self.0.iter().map(Component::min_len).sum()
    }

    /// How long the encoding is.
    pub fn encoded_len(&self) -> usize {
        let escapes = |c: &Component| match c {
            Component::Bytes(b) => zeros(b),
            Component::String(s) => zeros(s.as_bytes()),
            _ => 0,
        };
        self.min_len() + self.0.iter().map(escapes).sum::<usize>()
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        // Grow once: the encoding is at least this long (escapes add more).
        out.reserve(self.min_len());
        for c in &self.0 {
            c.encode_into(out);
        }
    }

    /// Decode a complete encoding.
    pub fn decode(bytes: &[u8]) -> Result<Tuple> {
        let (t, used) = Self::decode_prefix(bytes)?;
        if used != bytes.len() {
            return Err(corrupt("trailing bytes after tuple"));
        }
        Ok(t)
    }

    /// Decode components until the end of input or a byte below `0x05` at a
    /// component boundary (a layout separator). Returns the tuple and the
    /// number of bytes consumed.
    pub fn decode_prefix(bytes: &[u8]) -> Result<(Tuple, usize)> {
        let mut pos = 0;
        let mut out = Vec::new();
        while pos < bytes.len() && bytes[pos] >= TAG_NULL {
            out.push(decode_component(bytes, &mut pos)?.into());
        }
        Ok((Tuple(out), pos))
    }

    /// The components of a whole encoded tuple, without copying them.
    pub fn components(bytes: &[u8]) -> impl Iterator<Item = Result<ComponentRef<'_>>> {
        let mut pos = 0;
        std::iter::from_fn(move || {
            let c = (pos < bytes.len()).then(|| decode_component(bytes, &mut pos))?;
            if c.is_err() {
                pos = bytes.len();
            }
            Some(c)
        })
    }

    /// The length of the encoded tuple that `bytes` begins with, which ends as in
    /// [`Tuple::decode_prefix`].
    pub fn prefix_len(bytes: &[u8]) -> Result<usize> {
        let mut pos = 0;
        while pos < bytes.len() && bytes[pos] >= TAG_NULL {
            decode_component(bytes, &mut pos)?;
        }
        Ok(pos)
    }

    /// The first component of an encoding, if it is a `U64`, without
    /// decoding the rest.
    pub fn first_u64(bytes: &[u8]) -> Option<u64> {
        match bytes.split_first() {
            Some((&TAG_U64, rest)) => Some(u64::from_be_bytes(rest.get(..8)?.try_into().ok()?)),
            _ => None,
        }
    }
}

/// The component at `pos`, which must be at a component's tag.
fn decode_component<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<ComponentRef<'a>> {
    let tag = bytes[*pos];
    *pos += 1;
    let pos = &mut *pos;
    Ok(ComponentRef::Plain({
        match tag {
            TAG_NULL => Component::Null,
            TAG_FALSE => Component::Bool(false),
            TAG_TRUE => Component::Bool(true),
            TAG_BYTES => return Ok(ComponentRef::Bytes(decode_escaped(bytes, pos)?)),
            TAG_STRING => {
                let bad = "invalid utf-8 in string component";
                let s = match decode_escaped(bytes, pos)? {
                    Cow::Borrowed(b) => std::str::from_utf8(b).ok().map(Cow::Borrowed),
                    Cow::Owned(b) => String::from_utf8(b).ok().map(Cow::Owned),
                };
                return Ok(ComponentRef::String(s.ok_or_else(|| corrupt(bad))?));
            }
            TAG_I64 => Component::I64((take8(bytes, pos)? ^ (1 << 63)) as i64),
            TAG_TIMESTAMP => Component::Timestamp((take8(bytes, pos)? ^ (1 << 63)) as i64),
            TAG_U64 => Component::U64(take8(bytes, pos)?),
            TAG_F64 => Component::F64(ordered_to_f64(take8(bytes, pos)?)),
            TAG_UUID => {
                let end = *pos + 16;
                let s = bytes
                    .get(*pos..end)
                    .ok_or_else(|| corrupt("truncated uuid"))?;
                *pos = end;
                Component::Uuid(s.try_into().expect("slice of length 16"))
            }
            _ => return Err(corrupt("unknown component tag")),
        }
    }))
}

fn take8(bytes: &[u8], pos: &mut usize) -> Result<u64> {
    let s = bytes
        .get(*pos..*pos + 8)
        .ok_or_else(|| corrupt("truncated fixed-width component"))?;
    *pos += 8;
    Ok(u64::from_be_bytes(s.try_into().expect("slice of length 8")))
}

fn decode_escaped<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<Cow<'a, [u8]>> {
    let mut out = Cow::Borrowed(&[][..]);
    loop {
        let rest = &bytes[*pos..];
        let zero = rest.iter().position(|b| *b == 0x00);
        let zero = zero.ok_or_else(|| corrupt("unterminated bytes component"))?;
        *pos += zero + 1;
        if out.is_empty() {
            out = Cow::Borrowed(&rest[..zero]);
        } else {
            out.to_mut().extend_from_slice(&rest[..zero]);
        }
        if bytes.get(*pos) != Some(&0xFF) {
            return Ok(out);
        }
        out.to_mut().push(0x00);
        *pos += 1;
    }
}

fn corrupt(msg: &str) -> Error {
    Error::Corruption(format!("tuple decoding: {msg}"))
}

impl fmt::Display for Tuple {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(")?;
        for (i, c) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{c}")?;
        }
        write!(f, ")")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::SimRng;

    pub(crate) fn random_component(rng: &mut SimRng) -> Component {
        // Small domains so that equal values and shared prefixes are common.
        match rng.below(10) {
            0 => Component::Null,
            1 => Component::Bytes(
                (0..rng.below(4))
                    .map(|_| *rng.choose(&[0u8, 1, 0xFF, 7]))
                    .collect(),
            ),
            2 => Component::String(
                (0..rng.below(4))
                    .map(|_| *rng.choose(&['a', 'b', '\0', 'é']))
                    .collect(),
            ),
            3 => Component::I64(*rng.choose(&[i64::MIN, -2, -1, 0, 1, 2, i64::MAX])),
            4 => Component::U64(*rng.choose(&[0, 1, 2, u64::MAX])),
            5 => Component::F64(*rng.choose(&[
                f64::NEG_INFINITY,
                -1.5,
                -0.0,
                0.0,
                1.5,
                f64::INFINITY,
                f64::NAN,
            ])),
            6 => Component::Bool(rng.chance(1, 2)),
            7 => Component::Uuid([*rng.choose(&[0u8, 9, 0xFF]); 16]),
            8 => Component::Timestamp(*rng.choose(&[-5, 0, 5])),
            _ => Component::U64(rng.range(0, 3)),
        }
    }

    pub(crate) fn random_tuple(rng: &mut SimRng, max_len: usize) -> Tuple {
        Tuple(
            (0..rng.below(max_len + 1))
                .map(|_| random_component(rng))
                .collect(),
        )
    }

    // spec: R-DATA-5
    #[test]
    fn roundtrip_and_order_match_structural_order() {
        let mut rng = SimRng::new(1);
        for _ in 0..20_000 {
            let a = random_tuple(&mut rng, 4);
            let b = random_tuple(&mut rng, 4);
            let (ea, eb) = (a.encode(), b.encode());
            assert_eq!(a.encoded_len(), ea.len());
            assert_eq!(Tuple::decode(&ea).unwrap(), a);
            assert_eq!(ea.cmp(&eb), a.cmp(&b), "order mismatch for {a} vs {b}");
            assert_eq!(ea == eb, a == b);
            // R-DATA-6: a tuple's encoding is a byte prefix of its extensions'.
            if b.starts_with(&a) {
                assert!(eb.starts_with(&ea));
            }
        }
    }

    #[test]
    fn equal_keys_hash_alike() {
        let set: std::collections::HashSet<Tuple> = [
            tuple![1u64],
            tuple![1i64],
            tuple![1.0],
            tuple![1u64],
            tuple!["a", 2.5],
        ]
        .into();
        assert_eq!(set.len(), 4, "a type is part of a key");
        assert!(set.contains(&tuple!["a", 2.5]));
        // Zeros of either sign are different keys, as they are when encoded.
        assert!(tuple![0.0] != tuple![-0.0]);
    }

    #[test]
    fn decode_prefix_stops_at_separator() {
        let t = tuple![1u64, "x"];
        let mut enc = t.encode();
        enc.push(0x02);
        enc.extend(tuple![7u64].encode());
        let (got, used) = Tuple::decode_prefix(&enc).unwrap();
        assert_eq!(got, t);
        assert_eq!(enc[used], 0x02);
        assert_eq!(Tuple::decode(&enc[used + 1..]).unwrap(), tuple![7u64]);
    }

    #[test]
    fn rejects_garbage() {
        assert!(Tuple::decode(&[TAG_U64, 1, 2]).is_err());
        assert!(Tuple::decode(&[TAG_STRING, b'a']).is_err());
        assert!(Tuple::decode(&[0xEE]).is_err());
    }

    // spec: R-DATA-4
    #[test]
    fn uuids_convert_and_sort_by_their_bytes() {
        let early = uuid::Uuid::from_bytes([
            0x01, 0x93, 0xa1, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 9,
        ]);
        let late = uuid::Uuid::from_bytes([
            0x01, 0x93, 0xc6, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 1,
        ]);
        let t = tuple![early];
        assert_eq!(t.0, vec![Component::Uuid(*early.as_bytes())]);
        // A UUIDv7 starts with its timestamp, so later ones sort after.
        assert!(tuple![early].encode() < tuple![late].encode());
    }
}
