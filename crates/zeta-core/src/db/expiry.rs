//! Records that expire (R-API-9). A record is gone at every timestamp that
//! has reached its expiry ([`expired`]), which every read and write goes
//! by. Deleting it follows in the background: an entry starts by deleting
//! some of the records expired by its own commit timestamp, on every
//! replica alike, which changes no answer.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::ops::Bound;
use std::sync::Arc;

use crate::catalog::{Catalog, KeyspaceDef};
use crate::error::{Error, Result};
use crate::hlc;
use crate::layout;
use crate::limits::MAX_SCAN_BYTES;
use crate::lsm::{ReadView, WriteView};
use crate::record::StoredRecord;
use crate::types::BatchOp;

use super::order::{Due, stored};

use super::Db;
use super::ops::{Counters, delete_record};

/// Whether a record with this expiry is gone at timestamp `ts`.
pub(crate) fn expired(expires_at_ms: Option<u64>, ts: u64) -> bool {
    expires_at_ms.is_some_and(|t| t <= hlc::millis(ts))
}

/// The most expired records an entry that carries writes deletes, besides
/// one for each operation: what it creates, a later one can delete, so
/// deletion keeps up with any rate of writes (R-LAT-3).
const EXPIRE_PER_ENTRY: usize = 16;

/// The most an entry with nothing else to do deletes: as many records as a
/// batch may write.
pub(super) const EXPIRE_WHEN_IDLE: usize = crate::limits::MAX_BATCH_OPS;

/// How many expired records an entry of `ops` deletes at most.
pub(super) fn budget(ops: &[BatchOp]) -> usize {
    let carried: usize = ops
        .iter()
        .map(|op| match op {
            BatchOp::Write(_) => 1,
            BatchOp::Txn(t) => t.ops.len(),
        })
        .sum();
    EXPIRE_PER_ENTRY + carried
}

/// Delete, at the start of a commit at `ts` and before it writes anything,
/// up to `budget` of the group's records that are due, the earliest first,
/// reading at most [`MAX_SCAN_BYTES`] of them, keys included.
pub(super) fn expire(
    w: &mut WriteView,
    cat: &Catalog,
    ts: u64,
    budget: usize,
    n: &mut Counters,
) -> Result<()> {
    let now = hlc::millis(ts);
    if n.next_expiry_ms > now {
        return Ok(());
    }
    let mut due = Vec::new();
    let mut read = 0;
    let view = w.base();
    n.next_expiry_ms = visit_due(view, cat, n.next_expiry_ms, now, |t, ks, pk_enc| {
        if due.len() == budget || read >= MAX_SCAN_BYTES {
            return Ok(false);
        }
        let bad = |what: &str| Error::Corruption(format!("expiry: {what} {}/{pk_enc:02x?}", ks.id));
        let rkey = layout::record_key(ks.id, pk_enc);
        let (len, at, current) = view
            .get_ts_with(&rkey, |b| {
                b.map(|(at, b)| (b.len(), at, StoredRecord::decode(b)))
            })?
            .ok_or_else(|| bad("an entry of no record"))?;
        let current = current?;
        if current.expires_at_ms != Some(t) {
            return Err(bad("an entry of another time than its record's"));
        }
        read += len;
        due.push((ks.clone(), pk_enc.to_vec(), at, current));
        Ok(true)
    })?;
    for (def, pk_enc, at, current) in due {
        let feed = def.changes.then_some(ts);
        delete_record(w, &def, &pk_enc, &current, Some(at), feed, n)?;
        n.expired += 1;
    }
    Ok(())
}

/// How many entries of a keyspace [`visit_due`] reads at once, and about how
/// many bytes of them.
const LOOK: usize = 64;
const LOOK_BYTES: usize = 16 << 10;

/// Where [`visit_due`] is in a keyspace.
struct Look<'a> {
    ks: &'a Arc<KeyspaceDef>,
    /// Read and not yet visited.
    found: VecDeque<(u64, Vec<u8>)>,
    /// The last entry read.
    last: Option<Vec<u8>>,
    /// None that is left is before this.
    next: u64,
}

impl Look<'_> {
    fn go_on(&mut self, view: &ReadView, from: u64) -> Result<()> {
        let ks = self.ks.id;
        let first = layout::expiry_from(ks, self.next.max(from));
        let lo = match &self.last {
            Some(k) => Bound::Excluded(k.as_slice()),
            // From there, not from the index's start: that is where the
            // tombstones of all the records expired before are.
            None => Bound::Included(first.as_slice()),
        };
        let mut bytes = 0;
        let found = &mut self.found;
        scan_expiries(view, ks, lo, |t, pk_enc| {
            bytes += pk_enc.len();
            found.push_back((t, pk_enc.to_vec()));
            Ok(found.len() < LOOK && bytes < LOOK_BYTES)
        })?;
        if let Some((t, pk_enc)) = found.back() {
            self.last = Some(layout::expiry_key(ks, *t, pk_enc));
        }
        self.next = found.front().map_or(u64::MAX, |(t, _)| *t);
        Ok(())
    }
}

/// Call `f` with the group's entries of records that expire by `now`, the
/// earliest first, and at the same time by keyspace, until it returns false
/// and so leaves that one. No entry is before `from`. It looks only into the
/// keyspaces that may have the next one. Which those are may differ between
/// replicas, what it visits does not. Returns before when no record that is
/// left expires.
pub(super) fn visit_due(
    view: &ReadView,
    cat: &Catalog,
    from: u64,
    now: u64,
    mut f: impl FnMut(u64, &Arc<KeyspaceDef>, &[u8]) -> Result<bool>,
) -> Result<u64> {
    let due = cat.by_name.values().map(|ks| Look {
        ks,
        found: VecDeque::new(),
        last: None,
        next: ks.first_expiry.get(),
    });
    let mut looks: Vec<Look> = due.filter(|l| l.next <= now).collect();
    let at = |i: usize, l: &Look| Reverse((l.next, l.ks.id, i));
    let mut order: BinaryHeap<_> = looks.iter().enumerate().map(|(i, l)| at(i, l)).collect();
    while let Some(Reverse((t, _, i))) = order.pop() {
        let l = &mut looks[i];
        match l.found.pop_front() {
            // Only now is it worth to know when its first one is.
            None => l.go_on(view, from)?,
            Some((_, pk_enc)) => {
                if !f(t, l.ks, &pk_enc)? {
                    break;
                }
                // If none is left of those read, there may be more at `t`.
                l.next = l.found.front().map_or(t, |(t, _)| *t);
            }
        }
        if l.next <= now {
            order.push(at(i, l));
        }
    }
    for l in &looks {
        l.ks.first_expiry.set(l.next);
    }
    let left = cat.by_name.values().map(|ks| ks.first_expiry.get());
    Ok(left.min().unwrap_or(u64::MAX))
}

/// Call `f` with each entry of keyspace `ks`'s index of expiries from
/// `lo` on, the earliest first, until it returns false.
fn scan_expiries(
    view: &ReadView,
    ks: u32,
    lo: Bound<&[u8]>,
    mut f: impl FnMut(u64, &[u8]) -> Result<bool>,
) -> Result<()> {
    let (_, hi) = layout::prefix_range(&layout::prefix(ks, layout::EXPIRY_INDEX));
    let hi = hi.as_ref().map(Vec::as_slice);
    view.scan(lo, hi, false, |k, _| {
        let (t, pk_enc) = layout::parse_expiry_key(k)
            .ok_or_else(|| Error::Corruption("bad expiry entry".into()))?;
        f(t, pk_enc)
    })
}

/// When the first of a keyspace's records to expire at or after `from_ms`
/// does: `u64::MAX` if none does.
pub(super) fn first_of(view: &ReadView, ks: u32, from_ms: u64) -> Result<u64> {
    let mut first = u64::MAX;
    let lo = layout::expiry_from(ks, from_ms);
    scan_expiries(view, ks, Bound::Included(&lo), |t, _| {
        first = t;
        Ok(false)
    })?;
    Ok(first)
}

/// Up to `most` of a keyspace's records that expired from `from_ms` to `now`,
/// but no more than a scan may read, the earliest first.
pub(super) fn dues_of(
    view: &ReadView,
    ks: &Arc<KeyspaceDef>,
    from_ms: u64,
    now: u64,
    most: usize,
) -> Result<Vec<Due>> {
    let (mut due, mut read) = (Vec::new(), 0);
    let lo = layout::expiry_from(ks.id, from_ms);
    scan_expiries(view, ks.id, Bound::Included(&lo), |t, pk_enc| {
        if t > now || due.len() == most || read >= MAX_SCAN_BYTES {
            return Ok(false);
        }
        let d = stored(view, ks, pk_enc)?;
        let d = d.ok_or_else(|| Error::Corruption("expiry: no such record".into()))?;
        read += pk_enc.len() + d.len;
        due.push(d);
        Ok(true)
    })?;
    Ok(due)
}

/// When the first of all the group's records to expire does.
pub(super) fn first_expiry(view: &ReadView, cat: &Catalog) -> Result<u64> {
    let mut first = u64::MAX;
    for ks in cat.by_name.values() {
        let t = first_of(view, ks.id, 0)?;
        ks.first_expiry.set(t);
        first = first.min(t);
    }
    Ok(first)
}

impl Db {
    /// No record of this group expires before this, in milliseconds since
    /// the Unix epoch (R-API-9); `u64::MAX` if none does. The first may expire
    /// later than it says, until a commit at that time has looked.
    pub fn next_expiry_ms(&self) -> u64 {
        self.lock_writer().next_expiry_ms
    }

    /// Check the index of expiries against the records, reading the whole
    /// group (for tests and the simulator): each record that expires has
    /// its one entry, there are no others, and none is before
    /// [`Db::next_expiry_ms`] (R-API-9). Returns how many records with an
    /// expiry are stored, those that have expired included.
    pub fn check_expiries(&self) -> Result<usize> {
        let guard = self.lock_writer();
        let view = self.store.read();
        let mut records = std::collections::BTreeSet::new();
        self.scan_all(&view, |k, _, v| {
            if let Some((ks, pk_enc)) = layout::parse_record_key(k)
                && let Some(t) = StoredRecord::decode(v)?.expires_at_ms
            {
                records.insert((t, ks, pk_enc.to_vec()));
            }
            Ok(true)
        })?;
        let bad = |m: String| Error::Corruption(format!("expiry: {m}"));
        let mut entries = std::collections::BTreeSet::new();
        for ks in self.catalog().by_name.values() {
            let bound = guard.next_expiry_ms.max(ks.first_expiry.get());
            let lo = layout::expiry_from(ks.id, 0);
            scan_expiries(&view, ks.id, Bound::Included(&lo), |t, pk_enc| {
                entries.insert((t, ks.id, pk_enc.to_vec()));
                if t < bound {
                    let what = format!("{}/{pk_enc:02x?} expires at {t}", ks.id);
                    return Err(bad(format!("{what}, before the bound {bound}")));
                }
                Ok(true)
            })?;
        }
        if let Some(e) = records.symmetric_difference(&entries).next() {
            return Err(bad(format!("{e:02x?} is in only one of records and index")));
        }
        Ok(entries.len())
    }
}
