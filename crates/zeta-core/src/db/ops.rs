//! What one operation does to records, their versions and their index
//! entries.

use std::borrow::Cow;

use crate::catalog::{Catalog, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout;
use crate::limits::{MAX_KEY_BYTES, MAX_TXN_READ_BYTES, MAX_TXN_WRITTEN_BYTES, check_key_set};
use crate::lsm::WriteView;
use crate::record::{Head, StoredRecord};
use crate::tuple::Tuple;
use crate::types::{
    Condition, IndexKey, Target, Txn, TxnCondition, TxnOutcome, TxnPart, WriteOp, WriteOutcome,
    apply_add, check_add, check_ttl, encode_number,
};

use super::changes::{ChangeAt, note_change, unnote_change};
use super::expiry::expired;

/// What a commit counts as it writes.
#[derive(Clone, Copy)]
pub(crate) struct Counters {
    /// The last version assigned.
    pub version: u64,
    /// How much later the next one is: 0 if all of a transaction's writes
    /// get one version, that of its place in the order.
    pub step: u64,
    /// No record of the group expires before this (R-API-9); some may
    /// expire later than it says.
    pub next_expiry_ms: u64,
    /// Expired records this commit deleted.
    pub expired: u64,
    /// Whether an operation came across an expired record and deleted it.
    pub met_expired: bool,
    /// Nobody holds the unique keys that are claimed, but for what this commit
    /// itself writes: no need to look.
    pub unheld: bool,
}

/// A well-formed transaction within one write. Storage errors are `Err`;
/// everything else is an outcome, and an aborted one leaves writes in `w`
/// for the caller to discard.
/// `ts`: as for [`apply`].
pub(crate) fn txn_in(
    w: &mut WriteView,
    cat: &Catalog,
    txn: &Txn,
    n: &mut Counters,
    ts: u64,
) -> Result<TxnOutcome> {
    let fatal = |e: &Error| matches!(e, Error::Storage(_) | Error::Corruption(_));
    let refused = |part| {
        let e = Error::LimitExceeded("transaction size");
        Ok(TxnOutcome::Aborted(vec![(part, e)]))
    };
    let mut failed = Vec::new();
    for (i, c) in txn.conditions.iter().enumerate() {
        if w.work().read > MAX_TXN_READ_BYTES {
            return refused(TxnPart::Condition(i));
        }
        match condition_record(w, cat, c, ts) {
            Ok(r) => {
                if !c
                    .cond
                    .holds(r.as_ref().map(|r| (r.head.version, &r.value[..])))
                {
                    let current_version = r.map(|r| r.head.version);
                    failed.push((
                        TxnPart::Condition(i),
                        Error::ConditionFailed { current_version },
                    ));
                }
            }
            Err(e) if fatal(&e) => return Err(e),
            Err(e) => failed.push((TxnPart::Condition(i), e)),
        }
    }
    if !failed.is_empty() {
        return Ok(TxnOutcome::Aborted(failed));
    }
    let mut outcomes = Vec::with_capacity(txn.ops.len());
    // What it may have written by now: the values it carries come on top.
    let mut writable = MAX_TXN_WRITTEN_BYTES;
    for (i, op) in txn.ops.iter().enumerate() {
        let work = w.work();
        if work.read > MAX_TXN_READ_BYTES || work.written > writable {
            return refused(TxnPart::Op(i));
        }
        if let WriteOp::Put { value, .. } = op {
            writable += value.len();
        }
        match apply(w, cat, op, n, ts) {
            Ok(o) => outcomes.push(o),
            Err(e) if fatal(&e) => return Err(e),
            Err(e) => return Ok(TxnOutcome::Aborted(vec![(TxnPart::Op(i), e)])),
        }
    }
    Ok(TxnOutcome::Committed(outcomes))
}

/// A stored record.
struct Stored {
    head: Head,
    /// Empty if it was not asked for: a large one takes a read of its own, which
    /// most writes do not need.
    value: Vec<u8>,
    /// The commit timestamp of its version; `None` for this commit's own.
    at: Option<u64>,
}

/// The record stored under `rkey`, with its value only if `value` says so.
fn stored(w: &WriteView, rkey: &[u8], value: bool) -> Result<Option<Stored>> {
    let found = if value {
        w.get_ts_with(rkey, |b| {
            b.map(|(at, b)| {
                let (head, value) = StoredRecord::decode(b)?.split();
                Ok(Stored { head, value, at })
            })
        })?
    } else {
        w.get_start_with(rkey, |b| {
            b.map(|(at, b, _)| {
                let (head, value) = (Head::decode(b)?, Vec::new());
                Ok(Stored { head, value, at })
            })
        })?
    };
    found.transpose()
}

/// The record a transaction condition names, as it is at `ts`, with its value
/// if the condition is about that.
fn condition_record(
    w: &WriteView,
    cat: &Catalog,
    c: &TxnCondition,
    ts: u64,
) -> Result<Option<Stored>> {
    let ks = cat.get(&c.keyspace)?;
    let pk_enc = match &c.target {
        Target::Pk(pk) => encode_key(pk)?,
        Target::Unique { index, key } => {
            let idx = ks.index(index)?;
            if !idx.unique {
                return Err(Error::InvalidArgument(format!(
                    "a condition by index needs a unique index; {index} is not unique"
                )));
            }
            let key_enc = key.encode();
            if key_enc.len() > MAX_KEY_BYTES {
                return Err(Error::LimitExceeded("key size"));
            }
            match w.get(&layout::unique_entry_key(ks.id, idx.id, &key_enc))? {
                None => return Ok(None),
                Some(pk) => pk,
            }
        }
    };
    let value = matches!(c.cond, Condition::ValueIs(_));
    match stored(w, &layout::record_key(ks.id, &pk_enc), value)? {
        Some(r) => Ok((!expired(r.head.expires_at_ms, ts)).then_some(r)),
        None if matches!(c.target, Target::Unique { .. }) => Err(Error::Corruption(
            "a unique index entry points to a missing record".into(),
        )),
        None => Ok(None),
    }
}

/// Validate and encode a primary or secondary key.
pub(super) fn encode_key(t: &Tuple) -> Result<Vec<u8>> {
    if t.is_empty() {
        return Err(Error::InvalidArgument(
            "keys need at least one component".into(),
        ));
    }
    let enc = t.encode();
    if enc.len() > MAX_KEY_BYTES {
        return Err(Error::LimitExceeded("key size"));
    }
    Ok(enc)
}

/// Index keys, sorted and free of duplicates, as a record holds them.
type KeySet = Vec<(u16, Vec<u8>)>;

fn check_keys_fit(ks: &KeyspaceDef, pk_enc: &[u8], keys: &KeySet) -> Result<()> {
    let name = |id| ks.index_by_id(id).map_or(0, |i| i.name.len());
    let sizes = keys
        .iter()
        .map(|(id, k)| name(*id) + k.len() + pk_enc.len());
    check_key_set("keys per record", keys.len(), sizes)
}

/// Validate keys and convert them into a sorted, duplicate-free key set.
fn resolve_keys(ks: &KeyspaceDef, pk_enc: &[u8], keys: &[IndexKey]) -> Result<KeySet> {
    let mut out = Vec::with_capacity(keys.len());
    for k in keys {
        out.push((ks.index(&k.index)?.id, encode_key(&k.key)?));
    }
    out.sort();
    out.dedup();
    check_keys_fit(ks, pk_enc, &out)?;
    Ok(out)
}

/// Apply one op inside a write transaction. All validation happens before
/// the first mutation, so a failed op leaves no trace, except that expired
/// records in its way may be deleted (R-API-9). `ts` is the
/// timestamp it happens at.
pub(super) fn apply(
    w: &mut WriteView,
    cat: &Catalog,
    op: &WriteOp,
    n: &mut Counters,
    ts: u64,
) -> Result<WriteOutcome> {
    let ks = cat.get(op.keyspace())?;
    let (pk, cond) = match op {
        WriteOp::Put { pk, cond, .. }
        | WriteOp::AddKeys { pk, cond, .. }
        | WriteOp::RemoveKeys { pk, cond, .. }
        | WriteOp::Delete { pk, cond, .. }
        | WriteOp::Add { pk, cond, .. }
        | WriteOp::SetTtl { pk, cond, .. } => (pk, cond),
    };
    let pk_enc = encode_key(pk)?;
    // Stateless validation.
    let request_keys = match op {
        WriteOp::Put { keys, .. } => keys
            .as_ref()
            .map(|k| resolve_keys(ks, &pk_enc, k))
            .transpose()?,
        WriteOp::AddKeys { keys, .. } | WriteOp::RemoveKeys { keys, .. } => {
            Some(resolve_keys(ks, &pk_enc, keys)?)
        }
        WriteOp::Add { min, max, .. } => {
            check_add(*min, *max)?;
            None
        }
        WriteOp::Delete { .. } | WriteOp::SetTtl { .. } => None,
    };
    if let WriteOp::Put { ttl_ms, .. }
    | WriteOp::Add { ttl_ms, .. }
    | WriteOp::SetTtl { ttl_ms, .. } = op
    {
        check_ttl(*ttl_ms)?;
    }
    // Stateful checks.
    let rkey = layout::record_key(ks.id, &pk_enc);
    // Whether it takes the value there is.
    let value = matches!(cond, Some(Condition::ValueIs(_)))
        || match op {
            WriteOp::Put { .. } | WriteOp::Delete { .. } => false,
            WriteOp::Add { .. }
            | WriteOp::SetTtl { .. }
            | WriteOp::AddKeys { .. }
            | WriteOp::RemoveKeys { .. } => true,
        };
    let (mut current, old_value, mut current_ts) = match stored(w, &rkey, value)? {
        Some(r) => (Some(r.head), r.value, Some(r.at)),
        None => (None, Vec::new(), None),
    };
    let feed_ts = ks.changes.then_some(ts);
    // An expired record is not there (R-API-9): delete it for good.
    if let Some(r) = current.take_if(|r| expired(r.expires_at_ms, ts)) {
        let at = current_ts.take().flatten();
        n.met_expired = true;
        delete_record(w, ks, &pk_enc, &r, at, feed_ts, n)?;
    }
    let current_version = current.as_ref().map(|r| r.version);
    // The change feed entry to move, and where to (R-CDC-1): the record's
    // latest state is at its version's commit timestamp, or this commit's
    // if this commit wrote it.
    let feed = feed_ts.map(|ts| ChangeAt {
        ts,
        prev: current_ts.map(|t| t.unwrap_or(ts)),
    });
    if let Some(c) = cond
        && !c.holds(current.as_ref().map(|r| (r.version, &old_value[..])))
    {
        return Err(Error::ConditionFailed { current_version });
    }
    let old_keys: KeySet = current.as_ref().map(|r| r.keys.clone()).unwrap_or_default();
    let old_expiry = current.as_ref().and_then(|r| r.expires_at_ms);
    let expiry = |ttl_ms: &Option<u64>| ttl_ms.map(|t| crate::hlc::millis(ts).saturating_add(t));
    let (new_keys, value, new_expiry) = match op {
        WriteOp::Put { value, ttl_ms, .. } => (
            request_keys.unwrap_or_else(|| old_keys.clone()),
            Cow::Borrowed(&value[..]),
            expiry(ttl_ms),
        ),
        WriteOp::Add {
            delta,
            min,
            max,
            ttl_ms,
            ..
        } => {
            let sum = apply_add(current.as_ref().map(|_| &old_value[..]), *delta, *min, *max)?;
            // Only a counter's first add starts its window.
            let new_expiry = if current.is_some() {
                old_expiry
            } else {
                expiry(ttl_ms)
            };
            if let Some(c) = &feed {
                note_change(w, ks.id, &pk_enc, c, true)?;
            }
            move_expiry(w, ks, &pk_enc, old_expiry, new_expiry, n)?;
            n.version += n.step;
            w.insert(
                &rkey,
                &StoredRecord {
                    version: n.version,
                    keys: old_keys,
                    value: encode_number(sum).to_vec(),
                    expires_at_ms: new_expiry,
                }
                .encode(),
            )?;
            return Ok(WriteOutcome::Added {
                version: n.version,
                value: sum,
            });
        }
        WriteOp::SetTtl { ttl_ms, .. } => {
            let cur = current.ok_or(Error::NotFound)?;
            let expires_at_ms = expiry(ttl_ms);
            // The same expiry again is no change, for change feeds neither.
            if expires_at_ms != old_expiry {
                if let Some(c) = &feed {
                    note_change(w, ks.id, &pk_enc, c, true)?;
                }
                move_expiry(w, ks, &pk_enc, old_expiry, expires_at_ms, n)?;
                let r = StoredRecord {
                    version: cur.version,
                    keys: old_keys,
                    value: old_value,
                    expires_at_ms,
                };
                w.insert(&rkey, &r.encode())?;
            }
            return Ok(WriteOutcome::Written {
                version: cur.version,
            });
        }
        WriteOp::AddKeys { .. } | WriteOp::RemoveKeys { .. } => {
            current.ok_or(Error::NotFound)?;
            let req = request_keys.expect("validated above");
            let mut merged: KeySet = if matches!(op, WriteOp::AddKeys { .. }) {
                old_keys.iter().chain(req.iter()).cloned().collect()
            } else {
                old_keys
                    .iter()
                    .filter(|k| req.binary_search(k).is_err())
                    .cloned()
                    .collect()
            };
            merged.sort();
            merged.dedup();
            check_keys_fit(ks, &pk_enc, &merged)?;
            (merged, Cow::Owned(old_value), old_expiry)
        }
        WriteOp::Delete { .. } => {
            let (Some(current), Some(current_ts)) = (current, current_ts) else {
                return Ok(WriteOutcome::Deleted { existed: false });
            };
            delete_record(w, ks, &pk_enc, &current, current_ts, feed_ts, n)?;
            return Ok(WriteOutcome::Deleted { existed: true });
        }
    };
    let added = new_keys
        .iter()
        .filter(|k| old_keys.binary_search(k).is_err());
    claim_unique_keys(w, ks, &pk_enc, added, ts, feed_ts, n)?;
    update_index_entries(w, ks, &pk_enc, &old_keys, &new_keys)?;
    if let Some(c) = &feed {
        note_change(w, ks.id, &pk_enc, c, true)?;
    }
    move_expiry(w, ks, &pk_enc, old_expiry, new_expiry, n)?;
    n.version += n.step;
    w.insert(
        &rkey,
        &StoredRecord {
            version: n.version,
            keys: new_keys.iter().map(|(id, k)| (*id, &k[..])).collect(),
            value: &value[..],
            expires_at_ms: new_expiry,
        }
        .encode(),
    )?;
    Ok(WriteOutcome::Written { version: n.version })
}

/// Delete a record, `current`, with its index entries. `current_ts` is the
/// commit timestamp of its version, `None` or `feed` if this commit wrote it;
/// `feed` the timestamp to record the deletion at in the change feed.
pub(super) fn delete_record(
    w: &mut WriteView,
    ks: &KeyspaceDef,
    pk_enc: &[u8],
    current: &Head,
    current_ts: Option<u64>,
    feed: Option<u64>,
    n: &mut Counters,
) -> Result<()> {
    let rkey = layout::record_key(ks.id, pk_enc);
    update_index_entries(w, ks, pk_enc, &current.keys, &Vec::new())?;
    move_expiry(w, ks, pk_enc, current.expires_at_ms, None, n)?;
    if let Some(ts) = feed {
        if current_ts.is_none_or(|t| t == ts) && !w.had(&rkey)? {
            // Created by this write and gone again: nothing changed, so
            // the feed stays as the write found it.
            unnote_change(w, ks.id, pk_enc, ts)?;
        } else {
            let prev = Some(current_ts.unwrap_or(ts));
            note_change(w, ks.id, pk_enc, &ChangeAt { ts, prev }, false)?;
        }
    }
    w.remove(&rkey)
}

/// Move the record's entry in the index of expiries (R-API-9).
fn move_expiry(
    w: &mut WriteView,
    ks: &KeyspaceDef,
    pk_enc: &[u8],
    old: Option<u64>,
    new: Option<u64>,
    n: &mut Counters,
) -> Result<()> {
    if old == new {
        return Ok(());
    }
    if let Some(t) = old {
        w.remove(&layout::expiry_key(ks.id, t, pk_enc))?;
    }
    if let Some(t) = new {
        w.insert(&layout::expiry_key(ks.id, t, pk_enc), &[])?;
        n.next_expiry_ms = n.next_expiry_ms.min(t);
        ks.first_expiry.note(t);
    }
    Ok(())
}

/// Check that no other record has any of the unique keys among `keys`. One
/// that has expired by `ts` does not count, and is deleted (R-API-9).
fn claim_unique_keys<'a>(
    w: &mut WriteView,
    ks: &KeyspaceDef,
    pk_enc: &[u8],
    keys: impl Iterator<Item = &'a (u16, Vec<u8>)>,
    ts: u64,
    feed: Option<u64>,
    n: &mut Counters,
) -> Result<()> {
    for (id, key) in keys {
        let idx = ks.index_by_id(*id)?;
        if !idx.unique {
            continue;
        }
        let entry = layout::unique_entry_key(ks.id, *id, key);
        if n.unheld && !w.wrote(&entry) {
            continue;
        }
        let Some(owner) = w.get(&entry)? else {
            continue;
        };
        if owner == pk_enc {
            continue;
        }
        let rkey = layout::record_key(ks.id, &owner);
        let held = stored(w, &rkey, false)?;
        let Some(r) = held.filter(|r| expired(r.head.expires_at_ms, ts)) else {
            return Err(Error::UniqueViolation {
                index: idx.name.clone(),
            });
        };
        n.met_expired = true;
        delete_record(w, ks, &owner, &r.head, r.at, feed, n)?;
    }
    Ok(())
}

/// Move the record's index entries from `old` to `new`.
fn update_index_entries(
    w: &mut WriteView,
    ks: &KeyspaceDef,
    pk_enc: &[u8],
    old: &KeySet,
    new: &KeySet,
) -> Result<()> {
    let added: Vec<_> = new
        .iter()
        .filter(|k| old.binary_search(k).is_err())
        .collect();
    let removed: Vec<_> = old
        .iter()
        .filter(|k| new.binary_search(k).is_err())
        .collect();
    for (id, key) in removed {
        let unique = ks.index_by_id(*id)?.unique;
        let k = if unique {
            layout::unique_entry_key(ks.id, *id, key)
        } else {
            layout::nonunique_entry_key(ks.id, *id, key, pk_enc)
        };
        w.remove(&k)?;
    }
    for (id, key) in added {
        if ks.index_by_id(*id)?.unique {
            w.insert(&layout::unique_entry_key(ks.id, *id, key), pk_enc)?;
        } else {
            w.insert(&layout::nonunique_entry_key(ks.id, *id, key, pk_enc), &[])?;
        }
    }
    Ok(())
}
