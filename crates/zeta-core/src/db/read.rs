//! Reads: from the latest state, and at a timestamp (R-STOR-4).

use std::ops::{Bound, Range};
use std::sync::Arc;

use crate::catalog::{Catalog, IndexMeta, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout;
use crate::layout::{PREFIX_LEN, PRIMARY_INDEX, SEP};
use crate::limits::{EMPTY_ENTRY_BYTES, MAX_KEY_BYTES, MAX_PASSED, MAX_SCAN_BYTES};
use crate::lsm::{Found, Kept, Parts, ReadView, load, whole};
use crate::record::StoredRecord;
use crate::tuple::Tuple;
use crate::types::{IndexKey, Record, RecordRef, ScanItem, ScanPage, ScanRequest};

use super::expiry::{expired, first_of};
use super::filter::Filters;
use super::ops::encode_key;
use super::{APPLIED_INDEX, COMMIT_TS, Db, HISTORY_FLOOR, PIN_MARGIN_MS, as_ref, meta_u64_in};

impl Db {
    pub fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>> {
        Ok(self.get_ts(keyspace, pk)?.0)
    }

    /// Exact lookup on a unique index.
    pub fn get_by(&self, keyspace: &str, index: &str, key: &Tuple) -> Result<Option<Record>> {
        Ok(self.get_by_ts(keyspace, index, key)?.0)
    }

    /// The commit timestamp of the latest state applied, read without
    /// waiting for the writer.
    pub fn applied_ts(&self) -> Result<u64> {
        self.commit_ts_in(&self.store.read())
    }

    /// Keep the history of snapshot `ts` for a scan that reads at it, for
    /// `scan_idle_ms` from `now` (a timestamp), and never more than
    /// `scan_max_ms` past `ts` (R-CONS-2, E-0152). Every group sharing
    /// this engine keeps it. False if it cannot: the snapshot is too old
    /// already, or too many are pinned; the scan then has only the plain
    /// history window.
    pub fn hold_snapshot(&self, ts: u64, now: u64) -> bool {
        let o = self.store.options();
        let until = now
            .saturating_add(crate::hlc::from_millis(o.scan_idle_ms))
            .min(ts.saturating_add(crate::hlc::from_millis(o.scan_max_ms)));
        until > now
            && self
                .store
                .pin(ts, until, crate::hlc::from_millis(PIN_MARGIN_MS))
    }

    /// The primary key a scan by primary key got to, from its cursor: that
    /// of the last record it returned or passed over as expired.
    pub fn scan_cursor_pk(cursor: &[u8]) -> Result<Tuple> {
        match layout::parse_record_key(split_cursor(cursor)?.1) {
            Some((_, pk_enc)) => Tuple::decode(pk_enc),
            None => Err(Error::InvalidArgument("malformed scan cursor".into())),
        }
    }

    /// The snapshot timestamp a scan cursor reads at (R-CONS-2).
    pub fn scan_cursor_ts(cursor: &[u8]) -> Result<u64> {
        Ok(split_cursor(cursor)?.0)
    }

    /// [`Db::get`], with the commit timestamp of the state read
    /// (R-CONS-4).
    pub fn get_ts(&self, keyspace: &str, pk: &Tuple) -> Result<(Option<Record>, u64)> {
        let at = self.latest()?;
        Ok((at.get(keyspace, pk)?, at.ts))
    }

    /// Many records of one keyspace, all from one state, with its commit
    /// timestamp (R-API-8). Stops after the record that brings what it
    /// read to `max_bytes`, so the result may be shorter than `pks`; it
    /// always has at least one record.
    pub fn get_many_ts(
        &self,
        keyspace: &str,
        pks: &[Tuple],
        max_bytes: usize,
    ) -> Result<(Vec<Option<Record>>, u64)> {
        let at = self.latest()?;
        Ok((at.get_many(keyspace, pks, max_bytes)?, at.ts))
    }

    /// [`Db::get_by`], with the commit timestamp of the state read
    /// (R-CONS-4).
    pub fn get_by_ts(
        &self,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<(Option<Record>, u64)> {
        let at = self.latest()?;
        Ok((at.get_by(keyspace, index, key)?, at.ts))
    }

    /// A page of a scan. Every page reads the state of the first one
    /// (R-CONS-2): its cursor carries that state's commit timestamp, and
    /// the next page reads at it ([`Db::at`]).
    pub fn scan(&self, req: &ScanRequest) -> Result<ScanPage> {
        let at = match req.cursor.as_deref() {
            None => self.latest()?,
            Some(c) => self.at(split_cursor(c)?.0)?,
        };
        at.scan(req)
    }

    /// The group's latest state.
    fn latest(&self) -> Result<At> {
        let (cat, view) = self.state();
        let ts = self.latest_ts(&view)?;
        Ok(At { cat, view, ts })
    }

    /// The group's state at commit timestamp `ts`, to read from (R-STOR-4,
    /// R-CONS-3). `NotResolved` if a change may still commit at or below
    /// `ts`, and `SnapshotExpired` if `ts` is below the history this
    /// replica keeps.
    ///
    /// The catalog is the current one: a keyspace or index created after
    /// `ts` reads as empty there.
    pub fn at(&self, ts: u64) -> Result<At> {
        let (cat, now) = self.state();
        if self.holds_nothing(&now)? {
            return Err(Error::NotResolved { resolved: 0 });
        }
        let resolved = self.commit_ts_in(&now)?;
        if ts > resolved {
            return Err(Error::NotResolved { resolved });
        }
        if ts < self.floor_in(&now)? {
            return Err(Error::SnapshotExpired);
        }
        let view = now.at(ts);
        Ok(At { cat, view, ts })
    }

    /// The latest state and the catalog that goes with it. If the catalog has a
    /// shard, the state has all of it up to the group's commit timestamp there:
    /// the group had taken it over, and had not gone on after giving it away
    /// (R-PART-8). So the catalog comes first, and must still be the same after.
    pub(super) fn state(&self) -> (Arc<Catalog>, ReadView) {
        loop {
            // Seldom changes, so this ends soon.
            let n = self.own.catalogs();
            let cat = self.catalog();
            let view = self.store.read();
            if self.own.catalogs() == n {
                return (cat, view);
            }
        }
    }

    /// The group's resolved timestamp (R-TXN-10): no change will ever
    /// commit at or below it. 0 if the node holds no replica of the group, or
    /// one that has nothing yet.
    pub fn resolved_ts(&self) -> Result<u64> {
        let view = self.store.read();
        match self.holds_nothing(&view)? {
            true => Ok(0),
            false => self.commit_ts_in(&view),
        }
    }

    /// The oldest timestamp this replica can read the group at (R-STOR-4).
    pub fn history_floor(&self) -> Result<u64> {
        self.floor_in(&self.store.read())
    }

    /// Say whether the node holds a replica of the group. Without one the
    /// database answers no read, whatever is left in it: every node has a
    /// `Db` for every group, and other threads read it at any time.
    pub fn set_held(&self, held: bool) {
        self.own.set_held(held);
    }

    pub fn held(&self) -> bool {
        self.own.held()
    }

    /// Whether the node holds no replica of the group, or one that has
    /// nothing yet in `view`: a read of it would find records missing that
    /// are not. The flag is looked at after the view was taken, so whatever
    /// is deleted or taken up around a read, one of the two says so.
    pub(super) fn holds_nothing(&self, view: &ReadView) -> Result<bool> {
        Ok(!self.own.live() || self.shared && meta_u64_in(view, self.sys, APPLIED_INDEX)? == 0)
    }

    /// The commit timestamp of the latest state, `view`, to read it.
    fn latest_ts(&self, view: &ReadView) -> Result<u64> {
        if self.holds_nothing(view)? {
            return Err(Error::NotLeader { leader: None });
        }
        self.commit_ts_in(view)
    }

    pub(super) fn commit_ts_in(&self, view: &ReadView) -> Result<u64> {
        meta_u64_in(view, self.sys, COMMIT_TS)
    }

    /// The oldest timestamp the group reads exactly at in `view`, taken
    /// just before. A flush or compaction drops a version only for a newer
    /// one of the same key at or below its horizon, so a read at `ts` is
    /// exact unless the group committed in (`ts`, horizon]: from the
    /// horizon on, or from the group's last commit if earlier (an idle or
    /// lagging group on an engine others move on). Never below the last
    /// installed snapshot's commit timestamp, under which the group holds
    /// newest versions only.
    pub(super) fn floor_in(&self, view: &ReadView) -> Result<u64> {
        // The horizon after taking the view: a flush or compaction whose
        // runs are in it raised the horizon before installing them.
        let kept = self.store.horizon().min(self.commit_ts_in(view)?);
        Ok(kept.max(meta_u64_in(view, self.sys, HISTORY_FLOOR)?))
    }
}

/// The group's state at one commit timestamp ([`Db::at`]).
pub struct At {
    pub(crate) cat: Arc<Catalog>,
    pub(crate) view: ReadView,
    pub(super) ts: u64,
}

impl At {
    /// The commit timestamp read at.
    pub fn ts(&self) -> u64 {
        self.ts
    }

    /// When the first of the records there are at this timestamp expires;
    /// `u64::MAX` if none does.
    pub fn first_expiry_ms(&self) -> Result<u64> {
        let from = crate::hlc::millis(self.ts) + 1;
        let mut first = u64::MAX;
        for ks in self.cat.by_name.values() {
            first = first.min(first_of(&self.view, ks.id, from)?);
        }
        Ok(first)
    }

    /// The record at `pk`: one that has expired by then is not there (R-API-9). The
    /// same goes for the reads below.
    pub fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>> {
        let r = read_record(&self.view, self.cat.get(keyspace)?, &encode_key(pk)?)?;
        Ok(r.filter(|r| !expired(r.expires_at_ms, self.ts)))
    }

    /// Read `pks` in order until the records read reach `max_bytes`
    /// (R-API-8).
    pub fn get_many(
        &self,
        keyspace: &str,
        pks: &[Tuple],
        max_bytes: usize,
    ) -> Result<Vec<Option<Record>>> {
        let mut out = Vec::with_capacity(pks.len().min(1 << 10));
        let mut bytes = 0;
        for pk in pks {
            if bytes >= max_bytes {
                break;
            }
            let r = read_record(&self.view, self.cat.get(keyspace)?, &encode_key(pk)?)?;
            bytes += r.as_ref().map_or(EMPTY_ENTRY_BYTES, Record::size);
            out.push(r.filter(|r| !expired(r.expires_at_ms, self.ts)));
        }
        Ok(out)
    }

    /// Exact lookup on a unique index.
    pub fn get_by(&self, keyspace: &str, index: &str, key: &Tuple) -> Result<Option<Record>> {
        let ks = self.cat.get(keyspace)?;
        let idx = ks.index(index)?;
        if !idx.unique {
            return Err(Error::InvalidArgument(format!(
                "get_by needs a unique index; {index} is not unique"
            )));
        }
        let key_enc = key.encode();
        if key_enc.len() > MAX_KEY_BYTES {
            return Err(Error::LimitExceeded("key size"));
        }
        let entry = layout::unique_entry_key(ks.id, idx.id, &key_enc);
        match self.view.get(&entry)? {
            None => Ok(None),
            Some(pk_enc) => match read_record(&self.view, ks, &pk_enc)? {
                Some(r) => Ok(Some(r).filter(|r| !expired(r.expires_at_ms, self.ts))),
                None => Err(Error::Corruption(format!(
                    "index {index} points to a missing record"
                ))),
            },
        }
    }

    /// A page of a scan ([`At::scan_each`]).
    pub fn scan(&self, req: &ScanRequest) -> Result<ScanPage> {
        let mut items = Vec::new();
        let scanned = self.scan_each(req, |key, record| {
            let item = ScanItem {
                key: Tuple::decode(key)?,
                record: record.to_record()?,
            };
            let size = item.key.size() + item.record.size();
            items.push(item);
            Ok(size)
        })?;
        Ok(ScanPage {
            items,
            ts: self.ts,
            cursor: scanned.cursor,
        })
    }

    /// Hand the records of a scan's page to `f` where they are stored, each with
    /// the encoded key that matched. `f` says how many bytes the record takes in
    /// the page, which ends at [`MAX_SCAN_BYTES`]. A cursor asked for must come from
    /// a page at the same timestamp. A page also ends after passing over
    /// [`MAX_PASSED`] records that have expired (R-API-9) or that a filter leaves
    /// out (R-API-12), so it may be short, or empty, and still have a cursor.
    pub fn scan_each(
        &self,
        req: &ScanRequest,
        mut f: impl FnMut(&[u8], &RecordRef<'_>) -> Result<usize>,
    ) -> Result<Scanned> {
        let (cat, ts) = (&self.cat, self.ts);
        let cursor = match req.cursor.as_deref() {
            None => None,
            Some(c) => match split_cursor(c)? {
                (at, key) if at == ts => Some(key),
                _ => {
                    return Err(Error::InvalidArgument(
                        "cursor from a scan at another timestamp".into(),
                    ));
                }
            },
        };
        let ks = cat.get(&req.keyspace)?;
        let idx: Option<&IndexMeta> = req.index.as_deref().map(|i| ks.index(i)).transpose()?;
        let filters = Filters::new(ks, &req.filters)?;
        if req.limit == 0 {
            return Err(Error::InvalidArgument(
                "scan limit must be at least 1".into(),
            ));
        }
        let index_id = idx.map_or(PRIMARY_INDEX, |i| i.id);
        let (mut lo, mut hi) = layout::storage_bounds(ks.id, index_id, &req.start, &req.end);
        if let Some(c) = cursor {
            if !c.starts_with(&layout::prefix(ks.id, index_id)) {
                return Err(Error::InvalidArgument(
                    "cursor does not belong to this scan".into(),
                ));
            }
            if req.reverse {
                hi = Bound::Excluded(c.to_vec());
            } else {
                lo = Bound::Excluded(c.to_vec());
            }
        }
        let mut page = Page::new(req.limit, &filters);
        let mut visit = |page: &mut Page, key: &[u8], r: &RecordRef<'_>| {
            let expired = expired(r.expires_at_ms, ts);
            if expired {
                page.pass(r.value.len());
            } else {
                page.add(f(key, r)?);
            }
            Ok(page.is_full())
        };
        let bounds = (as_ref(&lo), as_ref(&hi));
        let cursor = match idx {
            Some(idx) => self.scan_index(
                ks,
                idx,
                &filters,
                bounds,
                req.reverse,
                &mut page,
                &mut visit,
            ),
            None => self.scan_records(ks, &filters, bounds, req.reverse, &mut page, &mut visit),
        }?;
        Ok(Scanned {
            cursor,
            visited: page.returned + page.passed,
        })
    }

    /// `visit` the records within the bounds that pass the filters, until the page
    /// is full. Returns its cursor.
    fn scan_records(
        &self,
        ks: &KeyspaceDef,
        filters: &Filters,
        (lo, hi): (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        page: &mut Page,
        visit: &mut Visit<'_>,
    ) -> Result<Option<Vec<u8>>> {
        let pk = |k: &[u8]| PREFIX_LEN..k.len() - 1;
        // A value that lies apart is read only if the record passes.
        let passes = |k: &[u8], start: &[u8]| {
            let pk = &k[pk(k)];
            Ok(filters.may_pass(pk) && filters.pass(pk, start)?)
        };
        let mut last = None;
        self.view
            .scan_wanted(lo, hi, reverse, passes, |k, v, passed| {
                let full = if passed {
                    let pk = &k[pk(k)];
                    visit(page, pk, &record_at(ks, pk, v)?)?
                } else {
                    page.pass(v.0.len());
                    page.is_full()
                };
                last = full.then(|| self.cursor_at(k));
                Ok(!full)
            })?;
        Ok(last)
    }

    /// `visit` the records that the entries of an index within the bounds point to
    /// and that pass the filters, until the page is full. Returns its cursor.
    #[allow(clippy::too_many_arguments)]
    fn scan_index(
        &self,
        ks: &KeyspaceDef,
        idx: &IndexMeta,
        filters: &Filters,
        (lo, hi): (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        page: &mut Page,
        visit: &mut Visit<'_>,
    ) -> Result<Option<Vec<u8>>> {
        let mut last = None;
        let mut batch = Batch::default();
        self.view.scan_parts(lo, hi, reverse, |k, v| {
            let rest = &k[PREFIX_LEN..];
            let key_len = Tuple::prefix_len(rest)?;
            if rest.get(key_len) != Some(&SEP) {
                return Err(Error::Corruption("malformed index entry".into()));
            }
            let pk = if idx.unique {
                &whole(v)[..]
            } else {
                &rest[key_len + 1..]
            };
            if !filters.may_pass(pk) {
                batch.pass(pk.len());
                last = self.read_full(ks, &mut batch, page, visit, k)?;
                return Ok(last.is_none());
            }
            let at = layout::record_key(ks.id, pk);
            let full = self.view.get_found_with(&at, |found| match found {
                Some((_, found)) if !filters.pass(pk, found.start())? => {
                    batch.pass(found.start().len());
                    Ok(false)
                }
                // At hand: it need not wait for others, unless some are before it.
                Some((_, Found::Whole(b))) if batch.is_empty() => {
                    visit(page, &rest[..key_len], &record_at(ks, pk, (b, &[]))?)
                }
                Some((_, found)) => {
                    batch.add(k, key_len, pk, &found)?;
                    Ok(false)
                }
                None => Err(Error::Corruption(format!(
                    "index {} points to a missing record",
                    idx.name
                ))),
            })??;
            last = if full {
                Some(self.cursor_at(k))
            } else {
                self.read_full(ks, &mut batch, page, visit, k)?
            };
            Ok(last.is_none())
        })?;
        match last {
            None => self.read_batch(ks, &mut batch, page, visit),
            last => Ok(last),
        }
    }

    /// [`At::read_batch`] once the batch is full, or the page is with what was passed
    /// over up to the entry `k`.
    fn read_full(
        &self,
        ks: &KeyspaceDef,
        batch: &mut Batch,
        page: &mut Page,
        visit: &mut Visit<'_>,
        k: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        // Nothing waits, or not enough does yet.
        if batch.is_empty() && batch.passed == 0 || !batch.is_empty() && !batch.is_full(page) {
            return Ok(None);
        }
        let last = self.read_batch(ks, batch, page, visit)?;
        Ok(last.or_else(|| page.is_full().then(|| self.cursor_at(k))))
    }

    /// `visit` the records of `batch` and empty it. Returns the page's cursor if it
    /// is full with one of them.
    fn read_batch(
        &self,
        ks: &KeyspaceDef,
        batch: &mut Batch,
        page: &mut Page,
        visit: &mut Visit<'_>,
    ) -> Result<Option<Vec<u8>>> {
        load(batch.entries.iter().map(|e| &e.record));
        for e in &batch.entries {
            let (k, pk) = (&batch.buf[e.entry.clone()], &batch.buf[e.pk.clone()]);
            let key = &k[PREFIX_LEN..][..e.key_len];
            if visit(page, key, &record_at(ks, pk, e.record.parts(&batch.buf))?)? {
                // The page did visit them, though the next one does so again.
                page.passed += batch.passed;
                return Ok(Some(self.cursor_at(k)));
            }
        }
        // Last, so that a page never ends for them at a record before them: the next
        // one would pass over them again.
        page.bytes += batch.passed * page.each + batch.passed_bytes;
        page.passed += batch.passed;
        batch.clear();
        Ok(None)
    }

    /// The cursor of a page that ends at this storage key.
    fn cursor_at(&self, k: &[u8]) -> Vec<u8> {
        [&self.ts.to_be_bytes()[..], k].concat()
    }
}

/// What a scan's page came to.
pub struct Scanned {
    /// Where the next page goes on; `None` if this was the last.
    pub cursor: Option<Vec<u8>>,
    /// The records it read, returned or not.
    pub visited: usize,
}

/// Takes a record of a scan, with the key that matched, and says whether it ends the
/// page.
type Visit<'a> = dyn FnMut(&mut Page, &[u8], &RecordRef<'_>) -> Result<bool> + 'a;

/// How many records of a scan by an index are looked up before they are read.
const BATCH: usize = 64;

/// Records of a scan by an index that were looked up, but not read yet, as their
/// values lie elsewhere.
#[derive(Default)]
struct Batch {
    entries: Vec<BatchEntry>,
    /// What the entries point into.
    buf: Vec<u8>,
    /// How long the records are together.
    bytes: usize,
    /// Records passed over since the first of the entries.
    passed: usize,
    passed_bytes: usize,
}

struct BatchEntry {
    /// The index entry's storage key.
    entry: Range<usize>,
    /// How long the index key in it is.
    key_len: usize,
    pk: Range<usize>,
    record: Kept,
}

impl Batch {
    fn add(&mut self, k: &[u8], key_len: usize, pk: &[u8], found: &Found<'_>) -> Result<()> {
        let record = found.keep(&mut self.buf)?;
        let mut copy = |b: &[u8]| {
            let from = self.buf.len();
            self.buf.extend_from_slice(b);
            from..self.buf.len()
        };
        let (entry, pk) = (copy(k), copy(pk));
        self.entries.push(BatchEntry {
            entry,
            key_len,
            pk,
            record,
        });
        self.bytes += found.len();
        Ok(())
    }

    /// Count a record that is passed over after `bytes` of it were read.
    fn pass(&mut self, bytes: usize) {
        self.passed += 1;
        self.passed_bytes += bytes;
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether to read them now: enough are here, or the page may end with them.
    fn is_full(&self, page: &Page) -> bool {
        self.entries.len() >= BATCH
            || page.returned + self.entries.len() >= page.limit
            || page.passed + self.passed >= MAX_PASSED
            || page.bytes
                + self.bytes
                + (self.entries.len() + self.passed) * page.each
                + self.passed_bytes
                >= MAX_SCAN_BYTES
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.buf.clear();
        self.bytes = 0;
        self.passed = 0;
        self.passed_bytes = 0;
    }
}

/// How full a page of a scan is.
struct Page {
    limit: usize,
    returned: usize,
    bytes: usize,
    /// Records passed over: expired ones not yet deleted (R-API-9), and those that
    /// a filter leaves out (R-API-12).
    passed: usize,
    /// What each record counts for besides its bytes, so that neither small ones
    /// can be too many, nor long filters compared with too many.
    each: usize,
}

impl Page {
    fn new(limit: u32, filters: &Filters) -> Page {
        Page {
            limit: limit as usize,
            returned: 0,
            bytes: 0,
            passed: 0,
            each: EMPTY_ENTRY_BYTES + filters.size,
        }
    }

    /// Count a record that takes `bytes`.
    fn add(&mut self, bytes: usize) {
        self.bytes += self.each + bytes;
        self.returned += 1;
    }

    /// Count a record that is passed over after `bytes` of it were read.
    fn pass(&mut self, bytes: usize) {
        self.bytes += self.each + bytes;
        self.passed += 1;
    }

    /// Whether the page ends here.
    fn is_full(&self) -> bool {
        // Never at the first record if it is passed over: when a range is
        // deleted, the next page begins at the same one again.
        let nowhere_yet = self.returned == 0 && self.passed == 1;
        let large = self.bytes >= MAX_SCAN_BYTES && !nowhere_yet;
        self.returned >= self.limit || large || self.passed >= MAX_PASSED
    }
}

/// A scan cursor: the commit timestamp its scan reads at, then the last
/// storage key it visited: that of the last record it returned, or passed
/// over as expired.
fn split_cursor(c: &[u8]) -> Result<(u64, &[u8])> {
    match c.split_first_chunk::<8>() {
        Some((ts, key)) => Ok((u64::from_be_bytes(*ts), key)),
        None => Err(Error::InvalidArgument("malformed scan cursor".into())),
    }
}

pub(crate) fn read_record(
    view: &ReadView,
    ks: &KeyspaceDef,
    pk_enc: &[u8],
) -> Result<Option<Record>> {
    view.get_parts_with(&layout::record_key(ks.id, pk_enc), |b| {
        b.map(|b| record_at(ks, pk_enc, b)?.to_record()).transpose()
    })?
}

/// The record whose stored form is this, where it lies.
fn record_at<'a>(
    ks: &'a KeyspaceDef,
    pk: &'a [u8],
    (start, rest): Parts<'a>,
) -> Result<RecordRef<'a>> {
    let s = StoredRecord::decode_in_place(start)?;
    // Only the value may lie apart, and then all of it.
    let value = match rest {
        [] => s.value,
        _ if s.value.is_empty() => rest,
        _ => return Err(Error::Corruption("a value in two places".into())),
    };
    let mut keys = Vec::with_capacity(s.keys.len());
    for (id, k) in s.keys {
        keys.push((ks.index_by_id(id)?.name.as_str(), k));
    }
    keys.sort_unstable();
    Ok(RecordRef {
        pk,
        value,
        version: s.version,
        keys,
        expires_at_ms: s.expires_at_ms,
    })
}

impl RecordRef<'_> {
    pub fn to_record(&self) -> Result<Record> {
        let key = |(index, k): &(&str, &[u8])| {
            Ok(IndexKey {
                index: (*index).into(),
                key: Tuple::decode(k)?,
            })
        };
        Ok(Record {
            pk: Tuple::decode(self.pk)?,
            value: self.value.to_vec(),
            version: self.version,
            keys: self.keys.iter().map(key).collect::<Result<_>>()?,
            expires_at_ms: self.expires_at_ms,
        })
    }
}
