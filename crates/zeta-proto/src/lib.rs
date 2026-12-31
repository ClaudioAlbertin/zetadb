//! The Zeta wire protocol (SPEC R-WIRE-1): protobuf messages generated from
//! `proto/zeta/v1/zeta.proto`, framing, and conversions between
//! wire messages and core types.

use std::ops::Bound;

use bytes::{BufMut, Bytes, BytesMut};
use prost::Message;
use zeta_core::{
    BatchOp, Component, Condition, Error, Filter, IndexDef, IndexKey, KeySpan, Origin, Record,
    Target, Tuple, Txn, TxnCondition, TxnOutcome, TxnPart, WriteOp, WriteOutcome,
};

mod scan;
pub use scan::{ScanItems, scan_item_from_pb};

mod generated {
    pub mod zeta {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/zeta.v1.rs"));
            pub use crate::scan::ScanResponse;
        }
        pub mod internal {
            pub mod v1 {
                include!(concat!(env!("OUT_DIR"), "/zeta.internal.v1.rs"));
            }
        }
    }
}

/// Messages between nodes and in the replicated log.
pub use generated::zeta::internal::v1 as ipb;
/// The public API messages.
pub use generated::zeta::v1 as pb;

// ---- framing -------------------------------------------------------------

/// The longest any protobuf message can be, which every implementation of
/// it assumes: the largest frame between nodes, which trust each other, and
/// the largest response a client takes.
pub const MAX_MESSAGE_BYTES: usize = i32::MAX as usize;
/// A client that knows its region says so in one of so many requests, picked by
/// chance (R-OBS-7).
pub const REGION_ONE_IN: u32 = 16;

/// The largest request a node takes from a client, unless it allows values
/// that need more: see [`max_request_bytes`].
pub const DEFAULT_REQUEST_BYTES: usize = 10 << 20;

/// The largest request a node takes from a client if values may be
/// `max_value` bytes (SPEC §2.3): room for a write of the longest value that
/// expects another as long, and its keys.
pub const fn max_request_bytes(max_value: usize) -> usize {
    let needed = 2 * max_value + (2 << 20);
    if needed > DEFAULT_REQUEST_BYTES {
        needed
    } else {
        DEFAULT_REQUEST_BYTES
    }
}

// An append of up to 4 MiB of entries plus one more, a batch of 4 MiB and
// the request that overflowed it, is the largest message there is.
const _: () = {
    let request = max_request_bytes(zeta_core::limits::MAX_VALUE_BYTES);
    assert!(request + (16 << 20) <= MAX_MESSAGE_BYTES);
};
/// The byte before every frame: field 1 of `Stream`, length-delimited.
pub const FRAME_TAG: u8 = 0x0A;

/// Append one frame (`pb::Frame` or `ipb::NodeFrame`) to `out`, as an
/// element of the endless `Stream { repeated Frame frame = 1; }` that a
/// connection carries (R-WIRE-1).
pub fn encode_frame(out: &mut BytesMut, frame: &impl Message) {
    let len = frame.encoded_len();
    out.reserve(1 + prost::length_delimiter_len(len) + len);
    out.put_u8(FRAME_TAG);
    frame
        .encode_length_delimited(out)
        .expect("BytesMut grows as needed");
}

/// Empty a connection's write buffer for its next frames. One that a large
/// frame made grow past `keep` bytes is given back, rather than kept for as
/// long as the connection lasts.
pub fn clear_buffer(buf: &mut BytesMut, keep: usize) {
    if buf.capacity() > keep {
        *buf = BytesMut::with_capacity(64 << 10);
    } else {
        buf.clear();
    }
}

/// A frame holding `req`, sent as request `id`.
pub fn request_frame(out: &mut BytesMut, id: u64, no_forward: bool, mut req: pb::Request) {
    req.id = id;
    req.no_forward = no_forward;
    encode_frame(
        out,
        &pb::Frame {
            body: Some(pb::frame::Body::Request(req)),
        },
    );
}

/// A frame holding `resp`, the answer to request `id`.
pub fn response_frame(out: &mut BytesMut, id: u64, mut resp: pb::Response) {
    resp.id = id;
    encode_frame(
        out,
        &pb::Frame {
            body: Some(pb::frame::Body::Response(resp)),
        },
    );
}

/// A frame's prefix (its tag and length), read one byte at a time, so
/// the length can be checked against a limit before the body is read.
#[derive(Debug, Default)]
pub struct FramePrefix {
    read: u32,
    len: u64,
}

impl FramePrefix {
    /// Take the prefix's next byte: the frame's body length once the
    /// prefix is complete, or an error if it is not a frame's prefix.
    pub fn push(&mut self, b: u8) -> Result<Option<u64>, Error> {
        let n = self.read;
        self.read += 1;
        if n == 0 {
            return if b == FRAME_TAG {
                Ok(None)
            } else {
                Err(bad("frame tag"))
            };
        }
        // A u64 varint has at most ten bytes, the tenth holding only the
        // top bit, as prost requires.
        if n > 10 || (n == 10 && b > 1) {
            return Err(bad("frame length"));
        }
        self.len |= u64::from(b & 0x7f) << (7 * (n - 1));
        Ok((b & 0x80 == 0).then_some(self.len))
    }
}

// ---- core <-> wire conversions --------------------------------------------

fn bad(msg: &str) -> Error {
    Error::InvalidArgument(format!("malformed request: {msg}"))
}

pub fn tuple_to_pb(t: &Tuple) -> pb::Tuple {
    tuple_into_pb(t.clone())
}

/// As [`tuple_to_pb`], without copying what the tuple holds.
pub fn tuple_into_pb(t: Tuple) -> pb::Tuple {
    pb::Tuple {
        components: t.0.into_iter().map(component_into_pb).collect(),
    }
}

fn component_into_pb(c: Component) -> pb::Component {
    use pb::component::Kind;
    let kind = match c {
        Component::Null => Kind::Null(pb::Empty {}),
        Component::Bytes(b) => Kind::Bytes(Bytes::from(b)),
        Component::String(s) => Kind::String(s),
        Component::I64(v) => Kind::I64(v),
        Component::U64(v) => Kind::U64(v),
        Component::F64(v) => Kind::F64(v),
        Component::Bool(v) => Kind::Bool(v),
        Component::Uuid(u) => Kind::Uuid(Bytes::copy_from_slice(&u)),
        Component::Timestamp(v) => Kind::Timestamp(v),
    };
    pb::Component { kind: Some(kind) }
}

pub fn tuple_from_pb(t: Option<pb::Tuple>) -> Result<Tuple, Error> {
    use pb::component::Kind;
    let Some(t) = t else {
        return Ok(Tuple::default());
    };
    t.components
        .into_iter()
        .map(|c| {
            Ok(
                match c.kind.ok_or_else(|| bad("component without a value"))? {
                    Kind::Null(_) => Component::Null,
                    Kind::Bytes(b) => Component::Bytes(b.to_vec()),
                    Kind::String(s) => Component::String(s),
                    Kind::I64(v) => Component::I64(v),
                    Kind::U64(v) => Component::U64(v),
                    Kind::F64(v) => Component::F64(v),
                    Kind::Bool(v) => Component::Bool(v),
                    Kind::Uuid(u) => Component::Uuid(
                        u.as_ref()
                            .try_into()
                            .map_err(|_| bad("uuid must be 16 bytes"))?,
                    ),
                    Kind::Timestamp(v) => Component::Timestamp(v),
                },
            )
        })
        .collect::<Result<Vec<_>, Error>>()
        .map(Tuple)
}

pub fn keys_to_pb(keys: &[IndexKey]) -> Vec<pb::IndexKey> {
    keys.iter()
        .map(|k| pb::IndexKey {
            index: k.index.clone(),
            key: Some(tuple_to_pb(&k.key)),
        })
        .collect()
}

pub fn keys_from_pb(keys: Vec<pb::IndexKey>) -> Result<Vec<IndexKey>, Error> {
    keys.into_iter()
        .map(|k| {
            Ok(IndexKey {
                index: k.index,
                key: tuple_from_pb(k.key)?,
            })
        })
        .collect()
}

pub fn cond_to_pb(c: &Option<Condition>) -> Option<pb::Condition> {
    use pb::condition::Kind;
    c.as_ref().map(|c| pb::Condition {
        kind: Some(match c {
            Condition::VersionIs(v) => Kind::VersionIs(*v),
            Condition::ValueIs(v) => Kind::ValueIs(Bytes::copy_from_slice(v)),
            Condition::Exists => Kind::Exists(pb::Empty {}),
            Condition::NotExists => Kind::NotExists(pb::Empty {}),
        }),
    })
}

pub fn cond_from_pb(c: Option<pb::Condition>) -> Result<Option<Condition>, Error> {
    use pb::condition::Kind;
    let Some(c) = c else { return Ok(None) };
    Ok(Some(
        match c.kind.ok_or_else(|| bad("empty condition"))? {
            Kind::VersionIs(v) => Condition::VersionIs(v),
            Kind::ValueIs(v) => Condition::ValueIs(v.to_vec()),
            Kind::Exists(_) => Condition::Exists,
            Kind::NotExists(_) => Condition::NotExists,
        },
    ))
}

pub fn bound_to_pb(b: &Bound<Tuple>) -> pb::Bound {
    use pb::bound::Kind;
    pb::Bound {
        kind: Some(match b {
            Bound::Unbounded => Kind::Unbounded(pb::Empty {}),
            Bound::Included(t) => Kind::Included(tuple_to_pb(t)),
            Bound::Excluded(t) => Kind::Excluded(tuple_to_pb(t)),
        }),
    }
}

pub fn bound_from_pb(b: Option<pb::Bound>) -> Result<Bound<Tuple>, Error> {
    use pb::bound::Kind;
    Ok(match b.and_then(|b| b.kind) {
        None | Some(Kind::Unbounded(_)) => Bound::Unbounded,
        Some(Kind::Included(t)) => Bound::Included(tuple_from_pb(Some(t))?),
        Some(Kind::Excluded(t)) => Bound::Excluded(tuple_from_pb(Some(t))?),
    })
}

/// A scan's filters, or what is wrong with them.
pub fn filters_from_pb(filters: Vec<pb::Filter>) -> Result<Vec<Filter>, Error> {
    let span = |s: pb::KeySpan| {
        Ok(KeySpan {
            index: (!s.index.is_empty()).then_some(s.index),
            start: bound_from_pb(s.start)?,
            end: bound_from_pb(s.end)?,
        })
    };
    let filter = |f: pb::Filter| {
        Ok(Filter {
            any: f.any.into_iter().map(span).collect::<Result<_, Error>>()?,
            not: f.not,
        })
    };
    filters.into_iter().map(filter).collect()
}

pub fn filters_to_pb(filters: &[Filter]) -> Vec<pb::Filter> {
    let span = |s: &KeySpan| pb::KeySpan {
        index: s.index.clone().unwrap_or_default(),
        start: Some(bound_to_pb(&s.start)),
        end: Some(bound_to_pb(&s.end)),
    };
    let filter = |f: &Filter| pb::Filter {
        any: f.any.iter().map(span).collect(),
        not: f.not,
    };
    filters.iter().map(filter).collect()
}

pub fn index_defs_to_pb(defs: &[IndexDef]) -> Vec<pb::IndexDef> {
    defs.iter()
        .map(|d| pb::IndexDef {
            name: d.name.clone(),
            unique: d.unique,
        })
        .collect()
}

pub fn index_def_from_pb(d: pb::IndexDef) -> IndexDef {
    IndexDef {
        name: d.name,
        unique: d.unique,
    }
}

pub fn changes_request_to_pb(r: &zeta_core::ChangesRequest) -> pb::ChangesRequest {
    use pb::changes_request::From as F;
    use zeta_core::ChangesFrom;
    pb::ChangesRequest {
        keyspace: r.keyspace.clone(),
        start: Some(bound_to_pb(&r.start)),
        end: Some(bound_to_pb(&r.end)),
        from: Some(match &r.from {
            ChangesFrom::Beginning => F::Beginning(pb::Empty {}),
            ChangesFrom::Now => F::Now(pb::Empty {}),
            ChangesFrom::Timestamp(t) => F::Timestamp(*t),
            ChangesFrom::Cursor(c) => F::Cursor(Bytes::from(c.clone())),
        }),
        limit: r.limit,
        upto: r.upto,
        wait_ms: 0,
    }
}

/// Without how long the page may wait, which is for the server.
pub fn changes_request_from_pb(r: pb::ChangesRequest) -> Result<zeta_core::ChangesRequest, Error> {
    use pb::changes_request::From as F;
    use zeta_core::ChangesFrom;
    Ok(zeta_core::ChangesRequest {
        keyspace: r.keyspace,
        start: bound_from_pb(r.start)?,
        end: bound_from_pb(r.end)?,
        from: match r.from {
            None => {
                return Err(Error::InvalidArgument(
                    "a change feed read needs a start".into(),
                ));
            }
            Some(F::Beginning(_)) => ChangesFrom::Beginning,
            Some(F::Now(_)) => ChangesFrom::Now,
            Some(F::Timestamp(t)) => ChangesFrom::Timestamp(t),
            Some(F::Cursor(c)) => ChangesFrom::Cursor(c.to_vec()),
        },
        limit: r.limit,
        upto: r.upto,
    })
}

pub fn changes_page_to_pb(p: zeta_core::ChangesPage) -> pb::ChangesResponse {
    pb::ChangesResponse {
        changes: p
            .changes
            .into_iter()
            .map(|c| pb::ChangeEvent {
                pk: Some(tuple_to_pb(&c.pk)),
                ts: c.ts,
                record: c.record.map(record_to_pb),
                cursor: Bytes::from(c.cursor),
            })
            .collect(),
        watermark: p.watermark,
        cursor: Bytes::from(p.cursor),
        resolved: p.resolved,
    }
}

pub fn changes_page_from_pb(p: pb::ChangesResponse) -> Result<zeta_core::ChangesPage, Error> {
    Ok(zeta_core::ChangesPage {
        changes: p
            .changes
            .into_iter()
            .map(|c| {
                Ok(zeta_core::Change {
                    pk: tuple_from_pb(c.pk)?,
                    ts: c.ts,
                    record: c.record.map(record_from_pb).transpose()?,
                    cursor: c.cursor.to_vec(),
                })
            })
            .collect::<Result<_, Error>>()?,
        watermark: p.watermark,
        cursor: p.cursor.to_vec(),
        resolved: p.resolved,
    })
}

pub fn record_to_pb(r: Record) -> pb::Record {
    pb::Record {
        pk: Some(tuple_into_pb(r.pk)),
        value: Bytes::from(r.value),
        version: r.version,
        keys: r
            .keys
            .into_iter()
            .map(|k| pb::IndexKey {
                index: k.index,
                key: Some(tuple_into_pb(k.key)),
            })
            .collect(),
        expires_at_ms: r.expires_at_ms,
    }
}

pub fn record_from_pb(r: pb::Record) -> Result<Record, Error> {
    Ok(Record {
        pk: tuple_from_pb(r.pk)?,
        value: r.value.to_vec(),
        version: r.version,
        keys: keys_from_pb(r.keys)?,
        expires_at_ms: r.expires_at_ms,
    })
}

pub fn write_op_to_pb(op: &WriteOp) -> pb::request::Op {
    use pb::request::Op;
    match op {
        WriteOp::Put {
            keyspace,
            pk,
            value,
            keys,
            cond,
            ttl_ms,
        } => Op::Put(pb::PutRequest {
            keyspace: keyspace.clone(),
            pk: Some(tuple_to_pb(pk)),
            value: Bytes::copy_from_slice(value),
            replace_keys: keys.is_some(),
            keys: keys.as_deref().map(keys_to_pb).unwrap_or_default(),
            cond: cond_to_pb(cond),
            ttl_ms: *ttl_ms,
        }),
        WriteOp::AddKeys {
            keyspace,
            pk,
            keys,
            cond,
        } => Op::AddKeys(pb::AddKeysRequest {
            keyspace: keyspace.clone(),
            pk: Some(tuple_to_pb(pk)),
            keys: keys_to_pb(keys),
            cond: cond_to_pb(cond),
        }),
        WriteOp::RemoveKeys {
            keyspace,
            pk,
            keys,
            cond,
        } => Op::RemoveKeys(pb::RemoveKeysRequest {
            keyspace: keyspace.clone(),
            pk: Some(tuple_to_pb(pk)),
            keys: keys_to_pb(keys),
            cond: cond_to_pb(cond),
        }),
        WriteOp::Delete { keyspace, pk, cond } => Op::Delete(pb::DeleteRequest {
            keyspace: keyspace.clone(),
            pk: Some(tuple_to_pb(pk)),
            cond: cond_to_pb(cond),
        }),
        WriteOp::Add {
            keyspace,
            pk,
            delta,
            min,
            max,
            cond,
            ttl_ms,
        } => Op::Increment(pb::IncrementRequest {
            keyspace: keyspace.clone(),
            pk: Some(tuple_to_pb(pk)),
            delta: *delta,
            min: *min,
            max: *max,
            cond: cond_to_pb(cond),
            ttl_ms: *ttl_ms,
        }),
        WriteOp::SetTtl {
            keyspace,
            pk,
            ttl_ms,
            cond,
        } => Op::SetTtl(pb::SetTtlRequest {
            keyspace: keyspace.clone(),
            pk: Some(tuple_to_pb(pk)),
            ttl_ms: *ttl_ms,
            cond: cond_to_pb(cond),
        }),
    }
}

/// Decode a client's write request into a core operation.
pub fn write_op_from_pb(op: pb::request::Op) -> Result<WriteOp, Error> {
    use pb::request::Op;
    Ok(match op {
        Op::Put(p) => WriteOp::Put {
            keyspace: p.keyspace,
            pk: tuple_from_pb(p.pk)?,
            value: p.value.to_vec(),
            keys: if p.replace_keys {
                Some(keys_from_pb(p.keys)?)
            } else {
                None
            },
            cond: cond_from_pb(p.cond)?,
            ttl_ms: p.ttl_ms,
        },
        Op::AddKeys(a) => WriteOp::AddKeys {
            keyspace: a.keyspace,
            pk: tuple_from_pb(a.pk)?,
            keys: keys_from_pb(a.keys)?,
            cond: cond_from_pb(a.cond)?,
        },
        Op::RemoveKeys(r) => WriteOp::RemoveKeys {
            keyspace: r.keyspace,
            pk: tuple_from_pb(r.pk)?,
            keys: keys_from_pb(r.keys)?,
            cond: cond_from_pb(r.cond)?,
        },
        Op::Delete(d) => WriteOp::Delete {
            keyspace: d.keyspace,
            pk: tuple_from_pb(d.pk)?,
            cond: cond_from_pb(d.cond)?,
        },
        Op::Increment(a) => WriteOp::Add {
            keyspace: a.keyspace,
            pk: tuple_from_pb(a.pk)?,
            delta: a.delta,
            min: a.min,
            max: a.max,
            cond: cond_from_pb(a.cond)?,
            ttl_ms: a.ttl_ms,
        },
        Op::SetTtl(s) => WriteOp::SetTtl {
            keyspace: s.keyspace,
            pk: tuple_from_pb(s.pk)?,
            ttl_ms: s.ttl_ms,
            cond: cond_from_pb(s.cond)?,
        },
        _ => return Err(bad("not a write operation")),
    })
}

/// A write or a transaction sent, perhaps in a client session, as stored
/// in the log.
pub fn batch_op_to_pb(op: &BatchOp, origin: Option<Origin>) -> ipb::WriteOp {
    match op {
        BatchOp::Write(w) => log_op_from_origin_to_pb(w, origin),
        BatchOp::Txn(t) => ipb::WriteOp {
            origin: origin.map(origin_to_pb),
            op: Some(ipb::write_op::Op::Txn(txn_to_pb(t))),
        },
    }
}

/// An op of a stored batch: a write or a transaction.
pub fn batch_op_from_pb(op: ipb::WriteOp) -> Result<BatchOp, Error> {
    match op.op {
        Some(ipb::write_op::Op::Txn(t)) => Ok(BatchOp::Txn(txn_from_pb(t)?)),
        _ => log_op_from_pb(op).map(BatchOp::Write),
    }
}

/// A write operation sent in a client session, as stored in the log.
pub fn log_op_from_origin_to_pb(op: &WriteOp, origin: Option<Origin>) -> ipb::WriteOp {
    use ipb::write_op::Op as L;
    use pb::request::Op;
    ipb::WriteOp {
        origin: origin.map(origin_to_pb),
        op: Some(match write_op_to_pb(op) {
            Op::Put(p) => L::Put(p),
            Op::AddKeys(a) => L::AddKeys(a),
            Op::RemoveKeys(r) => L::RemoveKeys(r),
            Op::Delete(d) => L::Delete(d),
            Op::Increment(a) => L::Increment(a),
            Op::SetTtl(s) => L::SetTtl(s),
            _ => unreachable!("write_op_to_pb returns write operations only"),
        }),
    }
}

pub fn log_op_from_pb(op: ipb::WriteOp) -> Result<WriteOp, Error> {
    use ipb::write_op::Op as L;
    use pb::request::Op;
    write_op_from_pb(match op.op.ok_or_else(|| bad("empty log op"))? {
        L::Put(p) => Op::Put(p),
        L::AddKeys(a) => Op::AddKeys(a),
        L::RemoveKeys(r) => Op::RemoveKeys(r),
        L::Delete(d) => Op::Delete(d),
        L::Increment(a) => Op::Increment(a),
        L::SetTtl(s) => Op::SetTtl(s),
        L::Txn(_) => {
            return Err(bad("a transaction where a write was expected"));
        }
    })
}

/// The keyspace whose group a request goes to: its own, or for a
/// transaction the one of its first condition or else
/// of its first operation (R-TXN-6). `None` for a request that names no
/// keyspace, or a schema change.
pub fn request_keyspace(op: &pb::request::Op) -> Option<&str> {
    use pb::request::Op;
    Some(match op {
        Op::Put(p) => &p.keyspace,
        Op::AddKeys(p) => &p.keyspace,
        Op::RemoveKeys(p) => &p.keyspace,
        Op::Delete(p) => &p.keyspace,
        Op::Increment(p) => &p.keyspace,
        Op::SetTtl(p) => &p.keyspace,
        Op::Get(g) => &g.keyspace,
        Op::GetMany(g) => &g.keyspace,
        Op::DeleteRange(d) => &d.keyspace,
        Op::Batch(w) => return w.ops.first()?.op.as_ref().and_then(request_keyspace),
        Op::GetBy(g) => &g.keyspace,
        Op::Scan(s) => &s.keyspace,
        Op::Changes(c) => &c.keyspace,
        Op::Txn(t) => {
            return txn_keyspaces(t).next();
        }
        Op::RegisterSession(r) => &r.keyspace,
        Op::CreateKeyspace(_)
        | Op::CreateIndex(_)
        | Op::Topology(_)
        | Op::Nodes(_)
        | Op::Shards(_)
        | Op::ReadPoint(_) => return None,
    })
}

/// A write as a transaction of one operation, and a transaction as it is.
pub fn into_txn(op: pb::request::Op) -> Result<pb::TxnRequest, Error> {
    use pb::request::Op;
    use pb::txn_op::Op as T;
    let op = match op {
        Op::Txn(t) => return Ok(t),
        Op::Put(p) => T::Put(p),
        Op::AddKeys(a) => T::AddKeys(a),
        Op::RemoveKeys(r) => T::RemoveKeys(r),
        Op::Delete(d) => T::Delete(d),
        Op::Increment(a) => T::Increment(a),
        Op::SetTtl(s) => T::SetTtl(s),
        _ => return Err(bad("not a write")),
    };
    Ok(pb::TxnRequest {
        conditions: Vec::new(),
        ops: vec![pb::TxnOp { op: Some(op) }],
    })
}

/// The keyspace of each condition of a transaction, then of each operation.
pub fn txn_keyspaces(t: &pb::TxnRequest) -> impl Iterator<Item = &str> {
    use pb::txn_op::Op as T;
    let ops = t.ops.iter().filter_map(|o| {
        Some(match o.op.as_ref()? {
            T::Put(p) => p.keyspace.as_str(),
            T::AddKeys(p) => p.keyspace.as_str(),
            T::RemoveKeys(p) => p.keyspace.as_str(),
            T::Delete(p) => p.keyspace.as_str(),
            T::Increment(p) => p.keyspace.as_str(),
            T::SetTtl(p) => p.keyspace.as_str(),
        })
    });
    let conditions = t.conditions.iter().map(|c| c.keyspace.as_str());
    conditions.chain(ops)
}

/// The group a request goes to in a cluster of `groups` groups, where
/// `locate` says which group holds a keyspace, as the meta group's
/// directory does (R-PART-6): its keyspace's group. A schema change goes to the meta group, and so does
/// a request about a keyspace `locate` does not know, where the directory
/// is. A topology request goes anywhere (group 0).
pub fn request_group(
    op: &pb::request::Op,
    groups: u32,
    locate: impl Fn(&str) -> Option<u32>,
) -> u32 {
    use pb::request::Op;
    match op {
        Op::CreateKeyspace(_) | Op::CreateIndex(_) | Op::Nodes(_) | Op::Shards(_) => {
            return META_GROUP;
        }
        Op::Topology(_) => return 0,
        Op::ReadPoint(r) if r.group < groups => return r.group,
        _ => {}
    }
    request_keyspace(op)
        .and_then(locate)
        .filter(|r| *r < groups)
        .unwrap_or(META_GROUP)
}

pub use zeta_core::layout::META_GROUP;

/// A change to the meta group's table of nodes, as its log entry holds it.
pub fn node_change_to_pb(c: &zeta_core::NodeChange) -> ipb::NodeChange {
    use ipb::node_change::Kind;
    use zeta_core::NodeChange as C;
    match c {
        C::Remove(s) => ipb::NodeChange {
            kind: Kind::Remove as i32,
            slots: s.clone(),
            ..Default::default()
        },
        C::Admit(s) => ipb::NodeChange {
            kind: Kind::Admit as i32,
            slots: s.clone(),
            ..Default::default()
        },
        C::Located { slot, zone, region } => ipb::NodeChange {
            kind: Kind::Located as i32,
            slots: vec![*slot],
            zone: zone.clone(),
            region: region.clone(),
        },
    }
}

pub fn node_change_from_pb(c: ipb::NodeChange) -> Result<zeta_core::NodeChange, Error> {
    use ipb::node_change::Kind;
    use zeta_core::NodeChange as C;
    Ok(match Kind::try_from(c.kind) {
        Ok(Kind::Remove) => C::Remove(c.slots),
        Ok(Kind::Admit) => C::Admit(c.slots),
        Ok(Kind::Located) => match c.slots.as_slice() {
            [slot] => C::Located {
                slot: *slot,
                zone: c.zone,
                region: c.region,
            },
            _ => return Err(bad("where a node runs is told for one node")),
        },
        _ => return Err(bad("unknown node change")),
    })
}

pub fn placement_change_to_pb(c: &zeta_core::PlacementChange) -> ipb::PlacementChange {
    use zeta_core::Place;
    let replica = |r: &zeta_core::PlacedReplica| ipb::PlacedReplica {
        id: r.id,
        node: r.node,
    };
    let group = |(group, place): &(u32, Place)| ipb::GroupPlacement {
        group: *group,
        replicas: match place {
            Place::On(on) => on.iter().map(replica).collect(),
            Place::Done => Vec::new(),
        },
    };
    ipb::PlacementChange {
        after: c.after,
        factor: c.factor.unwrap_or(0),
        groups: c.groups.iter().map(group).collect(),
        in_use: c.in_use.unwrap_or(0),
        home: c.home.as_ref().map(|(group, regions)| pb::Home {
            group: *group,
            regions: regions.clone(),
        }),
    }
}

pub fn placement_change_from_pb(
    c: ipb::PlacementChange,
) -> Result<zeta_core::PlacementChange, Error> {
    use zeta_core::{Place, PlacedReplica};
    let group = |r: ipb::GroupPlacement| {
        let on = r.replicas.iter().map(|r| PlacedReplica {
            id: r.id,
            node: r.node,
        });
        let place = match r.replicas.is_empty() {
            true => Place::Done,
            false => Place::On(on.collect()),
        };
        (r.group, place)
    };
    Ok(zeta_core::PlacementChange {
        after: c.after,
        factor: (c.factor > 0).then_some(c.factor),
        in_use: (c.in_use > 0).then_some(c.in_use),
        groups: c.groups.into_iter().map(group).collect(),
        home: c.home.map(|h| (h.group, h.regions)),
    })
}

pub fn session_to_pb(id: u128) -> bytes::Bytes {
    bytes::Bytes::copy_from_slice(&id.to_be_bytes())
}

pub fn session_from_pb(b: &[u8]) -> Result<u128, Error> {
    b.try_into()
        .map(u128::from_be_bytes)
        .map_err(|_| Error::InvalidArgument("a session id is 16 bytes".into()))
}

pub fn origin_to_pb(o: Origin) -> ipb::Origin {
    ipb::Origin {
        shard: o.shard,
        session: session_to_pb(o.session),
        seq: o.seq,
    }
}

/// Where a client sent a request, whose session shard `shard` keeps.
pub fn sent_from_pb(o: &pb::Origin, shard: u32) -> Result<Origin, Error> {
    Ok(Origin {
        shard,
        session: session_from_pb(&o.session)?,
        seq: o.seq,
    })
}

pub fn origin_from_pb(o: Option<ipb::Origin>) -> Result<Option<Origin>, Error> {
    o.map(|o| {
        Ok(Origin {
            shard: o.shard,
            session: session_from_pb(&o.session)?,
            seq: o.seq,
        })
    })
    .transpose()
}

pub fn txn_to_pb(t: &Txn) -> pb::TxnRequest {
    use pb::request::Op;
    use pb::txn_op::Op as T;
    pb::TxnRequest {
        conditions: t
            .conditions
            .iter()
            .map(|c| pb::TxnCondition {
                keyspace: c.keyspace.clone(),
                target: Some(match &c.target {
                    Target::Pk(pk) => pb::txn_condition::Target::Pk(tuple_to_pb(pk)),
                    Target::Unique { index, key } => {
                        pb::txn_condition::Target::Unique(pb::UniqueKey {
                            index: index.clone(),
                            key: Some(tuple_to_pb(key)),
                        })
                    }
                }),
                cond: cond_to_pb(&Some(c.cond.clone())),
            })
            .collect(),
        ops: t
            .ops
            .iter()
            .map(|op| pb::TxnOp {
                op: Some(match write_op_to_pb(op) {
                    Op::Put(p) => T::Put(p),
                    Op::AddKeys(a) => T::AddKeys(a),
                    Op::RemoveKeys(r) => T::RemoveKeys(r),
                    Op::Delete(d) => T::Delete(d),
                    Op::Increment(a) => T::Increment(a),
                    Op::SetTtl(s) => T::SetTtl(s),
                    _ => unreachable!("write_op_to_pb returns write operations only"),
                }),
            })
            .collect(),
    }
}

pub fn txn_from_pb(t: pb::TxnRequest) -> Result<Txn, Error> {
    use pb::request::Op;
    use pb::txn_op::Op as T;
    let conditions = t
        .conditions
        .into_iter()
        .map(|c| {
            Ok(TxnCondition {
                keyspace: c.keyspace,
                target: match c.target.ok_or_else(|| bad("condition without a target"))? {
                    pb::txn_condition::Target::Pk(pk) => Target::Pk(tuple_from_pb(Some(pk))?),
                    pb::txn_condition::Target::Unique(u) => Target::Unique {
                        index: u.index,
                        key: tuple_from_pb(u.key)?,
                    },
                },
                cond: cond_from_pb(c.cond)?.ok_or_else(|| bad("condition without a check"))?,
            })
        })
        .collect::<Result<_, Error>>()?;
    let ops = t
        .ops
        .into_iter()
        .map(|o| {
            write_op_from_pb(match o.op.ok_or_else(|| bad("empty transaction op"))? {
                T::Put(p) => Op::Put(p),
                T::AddKeys(a) => Op::AddKeys(a),
                T::RemoveKeys(r) => Op::RemoveKeys(r),
                T::Delete(d) => Op::Delete(d),
                T::Increment(a) => Op::Increment(a),
                T::SetTtl(s) => Op::SetTtl(s),
            })
        })
        .collect::<Result<_, Error>>()?;
    Ok(Txn { conditions, ops })
}

pub fn txn_outcome_to_pb(o: TxnOutcome) -> pb::TxnResponse {
    match o {
        TxnOutcome::Committed(results) => pb::TxnResponse {
            committed: true,
            results: results.into_iter().map(write_outcome_to_pb).collect(),
            failed: Vec::new(),
        },
        TxnOutcome::Aborted(failed) => pb::TxnResponse {
            committed: false,
            results: Vec::new(),
            failed: failed
                .iter()
                .map(|(part, e)| {
                    let (is_condition, index) = match part {
                        TxnPart::Condition(i) => (true, *i),
                        TxnPart::Op(i) => (false, *i),
                    };
                    pb::TxnFailure {
                        is_condition,
                        index: index as u32,
                        error: Some(error_to_pb(e)),
                    }
                })
                .collect(),
        },
    }
}

pub fn txn_outcome_from_pb(r: pb::TxnResponse) -> Result<TxnOutcome, Error> {
    Ok(if r.committed {
        TxnOutcome::Committed(
            r.results
                .into_iter()
                .map(write_outcome_from_pb)
                .collect::<Result<_, _>>()?,
        )
    } else {
        TxnOutcome::Aborted(
            r.failed
                .into_iter()
                .map(|f| {
                    let i = f.index as usize;
                    let part = if f.is_condition {
                        TxnPart::Condition(i)
                    } else {
                        TxnPart::Op(i)
                    };
                    (
                        part,
                        f.error.map(error_from_pb).unwrap_or(Error::Unavailable(
                            "transaction failure without an error".into(),
                        )),
                    )
                })
                .collect(),
        )
    })
}

pub fn write_outcome_to_pb(o: WriteOutcome) -> pb::WriteResult {
    match o {
        WriteOutcome::Written { version } => pb::WriteResult {
            version,
            ..Default::default()
        },
        WriteOutcome::Deleted { existed } => pb::WriteResult {
            deleted: true,
            existed,
            ..Default::default()
        },
        WriteOutcome::Added { version, value } => pb::WriteResult {
            version,
            incremented: true,
            value,
            ..Default::default()
        },
    }
}

pub fn write_outcome_from_pb(w: pb::WriteResult) -> Result<WriteOutcome, Error> {
    if w.deleted && w.incremented {
        return Err(bad("a write result both deleted and incremented"));
    }
    Ok(if w.deleted {
        WriteOutcome::Deleted { existed: w.existed }
    } else if w.incremented {
        WriteOutcome::Added {
            version: w.version,
            value: w.value,
        }
    } else {
        WriteOutcome::Written { version: w.version }
    })
}

pub fn error_to_pb(e: &Error) -> pb::Error {
    use pb::ErrorCode as C;
    let (code, current_version) = match e {
        Error::KeyspaceNotFound(_) => (C::KeyspaceNotFound, None),
        Error::IndexNotFound(_) => (C::IndexNotFound, None),
        Error::AlreadyExists(_) => (C::AlreadyExists, None),
        Error::NotFound => (C::NotFound, None),
        Error::ConditionFailed { current_version } => (C::ConditionFailed, *current_version),
        Error::UniqueViolation { .. } => (C::UniqueViolation, None),
        Error::LimitExceeded(_) => (C::LimitExceeded, None),
        Error::InvalidArgument(_) => (C::InvalidArgument, None),
        Error::Overloaded { .. } => (C::Overloaded, None),
        Error::DeadlineExceeded => (C::DeadlineExceeded, None),
        Error::Unavailable(_) | Error::UnknownOutcome(_) => (C::Unavailable, None),
        Error::Storage(_) => (C::Storage, None),
        Error::Corruption(_) => (C::Corruption, None),
        Error::NotLeader { .. } => (C::NotLeader, None),
        Error::SessionExpired => (C::SessionExpired, None),
        Error::OutOfRange { .. } => (C::OutOfRange, None),
        Error::SnapshotExpired => (C::SnapshotExpired, None),
        Error::CursorExpired => (C::CursorExpired, None),
        Error::NotResolved { .. } => (C::NotResolved, None),
    };
    // The detail carried in each variant travels in `message`.
    let message = match e {
        Error::KeyspaceNotFound(s) | Error::IndexNotFound(s) | Error::AlreadyExists(s) => s.clone(),
        Error::UniqueViolation { index } => index.clone(),
        Error::LimitExceeded(what) => what.to_string(),
        Error::InvalidArgument(s)
        | Error::Unavailable(s)
        | Error::UnknownOutcome(s)
        | Error::Storage(s)
        | Error::Corruption(s) => s.clone(),
        Error::NotLeader { leader } => leader.clone().unwrap_or_default(),
        Error::NotResolved { resolved } => resolved.to_string(),
        _ => String::new(),
    };
    let value = match e {
        Error::OutOfRange { value } => Some(*value),
        _ => None,
    };
    let retry_after_ms = match e {
        Error::Overloaded { retry_after_ms } => *retry_after_ms,
        _ => None,
    };
    pb::Error {
        code: code as i32,
        message,
        current_version,
        value,
        retry_after_ms,
        group: None,
    }
}

/// Limit names travel as text; map them back to the static names the core
/// uses so errors round-trip exactly.
fn limit_name(s: &str) -> &'static str {
    zeta_core::limits::limit_name(s)
}

pub fn error_from_pb(e: pb::Error) -> Error {
    use pb::ErrorCode as C;
    let m = e.message;
    match C::try_from(e.code).unwrap_or(C::Unspecified) {
        C::KeyspaceNotFound => Error::KeyspaceNotFound(m),
        C::IndexNotFound => Error::IndexNotFound(m),
        C::AlreadyExists => Error::AlreadyExists(m),
        C::NotFound => Error::NotFound,
        C::ConditionFailed => Error::ConditionFailed {
            current_version: e.current_version,
        },
        C::UniqueViolation => Error::UniqueViolation { index: m },
        C::LimitExceeded => Error::LimitExceeded(limit_name(&m)),
        C::InvalidArgument => Error::InvalidArgument(m),
        C::Overloaded => Error::Overloaded {
            retry_after_ms: e.retry_after_ms,
        },
        C::DeadlineExceeded => Error::DeadlineExceeded,
        C::Unavailable => Error::Unavailable(m),
        C::Storage => Error::Storage(m),
        C::Corruption => Error::Corruption(m),
        C::NotLeader => Error::NotLeader {
            leader: if m.is_empty() { None } else { Some(m) },
        },
        C::SessionExpired => Error::SessionExpired,
        C::OutOfRange => match e.value {
            Some(value) => Error::OutOfRange { value },
            None => Error::Unavailable("malformed OUT_OF_RANGE error".into()),
        },
        C::SnapshotExpired => Error::SnapshotExpired,
        C::CursorExpired => Error::CursorExpired,
        C::NotResolved => match m.parse() {
            Ok(resolved) => Error::NotResolved { resolved },
            Err(_) => Error::Unavailable(format!("malformed NOT_RESOLVED error: {m}")),
        },
        C::Unspecified => Error::Unavailable(format!("unknown error code {}: {m}", e.code)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::tuple;

    #[test]
    fn tuple_roundtrip() {
        let t = Tuple(vec![
            Component::Null,
            Component::Bytes(vec![0, 1]),
            Component::String("é".into()),
            Component::I64(-3),
            Component::U64(u64::MAX),
            Component::F64(1.5),
            Component::Bool(true),
            Component::Uuid([7; 16]),
            Component::Timestamp(-1),
        ]);
        assert_eq!(tuple_from_pb(Some(tuple_to_pb(&t))).unwrap(), t);
    }

    // spec: R-DATA-2, R-API-9
    #[test]
    fn record_roundtrip() {
        for expires_at_ms in [None, Some(1_766_000_000_000)] {
            let r = Record {
                pk: tuple![1u64, "a"],
                value: vec![1, 2],
                version: 7,
                keys: vec![IndexKey::new("t", tuple![3u64])],
                expires_at_ms,
            };
            assert_eq!(record_from_pb(record_to_pb(r.clone())).unwrap(), r);
        }
    }

    // spec: R-TXN-1, R-TXN-8, R-API-9
    #[test]
    fn txn_roundtrip() {
        let txn = Txn {
            conditions: vec![
                TxnCondition {
                    keyspace: "a".into(),
                    target: Target::Pk(tuple![1u64]),
                    cond: Condition::VersionIs(7),
                },
                TxnCondition {
                    keyspace: "a".into(),
                    target: Target::Unique {
                        index: "u".into(),
                        key: tuple!["x"],
                    },
                    cond: Condition::NotExists,
                },
            ],
            ops: vec![
                WriteOp::Put {
                    keyspace: "a".into(),
                    pk: tuple![1u64],
                    value: vec![1, 2],
                    keys: Some(vec![IndexKey::new("u", tuple!["y"])]),
                    cond: Some(Condition::Exists),
                    ttl_ms: Some(60_000),
                },
                WriteOp::Put {
                    keyspace: "a".into(),
                    pk: tuple![2u64],
                    value: vec![],
                    keys: None,
                    cond: None,
                    ttl_ms: None,
                },
                WriteOp::AddKeys {
                    keyspace: "a".into(),
                    pk: tuple![1u64],
                    keys: vec![IndexKey::new("t", tuple![3u64])],
                    cond: None,
                },
                WriteOp::Add {
                    keyspace: "a".into(),
                    pk: tuple![1u64],
                    delta: -7,
                    min: Some(0),
                    max: None,
                    cond: Some(Condition::Exists),
                    ttl_ms: Some(60_000),
                },
                WriteOp::Add {
                    keyspace: "a".into(),
                    pk: tuple![2u64],
                    delta: i64::MIN,
                    min: None,
                    max: Some(i64::MAX),
                    cond: None,
                    ttl_ms: None,
                },
                WriteOp::RemoveKeys {
                    keyspace: "a".into(),
                    pk: tuple![1u64],
                    keys: vec![IndexKey::new("t", tuple![3u64])],
                    cond: Some(Condition::VersionIs(9)),
                },
                WriteOp::Delete {
                    keyspace: "a".into(),
                    pk: tuple![2u64],
                    cond: None,
                },
                WriteOp::SetTtl {
                    keyspace: "a".into(),
                    pk: tuple![1u64],
                    ttl_ms: Some(60_000),
                    cond: Some(Condition::VersionIs(9)),
                },
                WriteOp::SetTtl {
                    keyspace: "a".into(),
                    pk: tuple![2u64],
                    ttl_ms: None,
                    cond: Some(Condition::ValueIs(vec![1, 2])),
                },
            ],
        };
        assert_eq!(txn_from_pb(txn_to_pb(&txn)).unwrap(), txn);
        for o in [
            TxnOutcome::Committed(vec![
                WriteOutcome::Written { version: 3 },
                WriteOutcome::Deleted { existed: false },
                WriteOutcome::Added {
                    version: 9,
                    value: i64::MIN,
                },
            ]),
            TxnOutcome::Aborted(vec![(TxnPart::Op(1), Error::OutOfRange { value: 2 })]),
            TxnOutcome::Aborted(vec![
                (
                    TxnPart::Condition(0),
                    Error::ConditionFailed {
                        current_version: Some(4),
                    },
                ),
                (
                    TxnPart::Condition(1),
                    Error::ConditionFailed {
                        current_version: None,
                    },
                ),
            ]),
            TxnOutcome::Aborted(vec![(
                TxnPart::Op(2),
                Error::UniqueViolation { index: "u".into() },
            )]),
        ] {
            assert_eq!(
                txn_outcome_from_pb(txn_outcome_to_pb(o.clone())).unwrap(),
                o
            );
        }
    }

    #[test]
    fn errors_roundtrip() {
        for e in [
            Error::KeyspaceNotFound("k".into()),
            Error::ConditionFailed {
                current_version: Some(3),
            },
            Error::ConditionFailed {
                current_version: None,
            },
            Error::LimitExceeded("key size"),
            Error::UniqueViolation { index: "u".into() },
            Error::Overloaded {
                retry_after_ms: None,
            },
            Error::Overloaded {
                retry_after_ms: Some(40),
            },
            Error::NotLeader { leader: None },
            Error::SessionExpired,
            Error::OutOfRange { value: -5 },
            Error::NotLeader {
                leader: Some("10.0.0.1:7400".into()),
            },
            Error::SnapshotExpired,
            Error::CursorExpired,
            Error::NotResolved { resolved: u64::MAX },
        ] {
            assert_eq!(error_from_pb(error_to_pb(&e)), e);
        }
    }

    /// A connection is one protobuf `Stream { repeated Frame frame = 1; }`:
    /// frames written one after another decode as its elements.
    // spec: R-WIRE-1
    #[test]
    fn frames_form_a_protobuf_stream() {
        #[derive(Clone, PartialEq, prost::Message)]
        struct Stream {
            #[prost(message, repeated, tag = "1")]
            frame: Vec<ipb::NodeFrame>,
        }
        let req = pb::Request {
            timeout_ms: 5,
            op: Some(pb::request::Op::Get(pb::GetRequest {
                keyspace: "a".into(),
                pk: Some(tuple_to_pb(&tuple![1u64])),
            })),
            ..Default::default()
        };
        let mut out = BytesMut::new();
        request_frame(&mut out, 42, true, req.clone());
        response_frame(&mut out, 7, pb::Response::default());
        let replica = ipb::ReplicaMessage {
            group: 3,
            hlc: 1 << 56,
            kind: Some(ipb::replica_message::Kind::Raft(Bytes::from_static(b"x"))),
        };
        encode_frame(
            &mut out,
            &ipb::NodeFrame {
                body: Some(ipb::node_frame::Body::Replica(replica.clone())),
            },
        );
        let s = Stream::decode(&out[..]).unwrap();
        use ipb::node_frame::Body;
        let want_req = pb::Request {
            id: 42,
            no_forward: true,
            ..req
        };
        assert_eq!(s.frame[0].body, Some(Body::Request(want_req)));
        let want_resp = pb::Response {
            id: 7,
            ..Default::default()
        };
        assert_eq!(s.frame[1].body, Some(Body::Response(want_resp)));
        assert_eq!(s.frame[2].body, Some(Body::Replica(replica)));

        // The prefix reader finds each frame's length.
        let mut p = FramePrefix::default();
        let mut at = 0;
        let len = loop {
            if let Some(n) = p.push(out[at]).unwrap() {
                break n as usize;
            }
            at += 1;
        };
        assert!(pb::Frame::decode(&out[at + 1..at + 1 + len]).is_ok());
        assert!(FramePrefix::default().push(0x0B).is_err());
    }

    /// A length longer than a u64 varint is refused, as prost refuses it.
    // spec: R-WIRE-1
    #[test]
    fn an_overlong_frame_length_is_refused() {
        let push_all = |bytes: &[u8]| {
            let mut p = FramePrefix::default();
            let mut last = Ok(None);
            for &b in bytes {
                last = p.push(b);
                if !matches!(last, Ok(None)) {
                    break;
                }
            }
            last
        };
        let mut max = vec![FRAME_TAG];
        max.extend([0xff; 9]);
        max.push(0x01);
        assert_eq!(push_all(&max).unwrap(), Some(u64::MAX));
        let mut over = max.clone();
        *over.last_mut().unwrap() = 0x02;
        assert!(push_all(&over).is_err());
        let mut long = vec![FRAME_TAG];
        long.extend([0x80; 10]);
        assert!(push_all(&long).is_err());
    }
}
