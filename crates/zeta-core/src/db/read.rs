//! Reads: from the latest state, where they meet the locks of cross-range
//! transactions (R-TXN-6), and at a timestamp, where they do not (R-STOR-4).

use std::ops::Bound;

use crate::catalog::{IndexMeta, KeyspaceDef};
use crate::coord::op_record;
use crate::cross::Fate;
use crate::error::{Error, Result};
use crate::layout;
use crate::layout::{PREFIX_LEN, PRIMARY_INDEX, SEP};
use crate::limits::{EMPTY_ENTRY_BYTES, MAX_KEY_BYTES, MAX_PASSED, MAX_SCAN_BYTES};
use crate::lsm::ReadView;
use crate::record::StoredRecord;
use crate::tuple::Tuple;
use crate::types::{CrossOp, HeldLock, IndexKey, Record, ScanItem, ScanPage, ScanRequest, Target};

use super::expiry::{expired, first_expiry};
use super::ops::encode_key;
use super::{APPLIED_INDEX, COMMIT_TS, Db, HISTORY_FLOOR, PIN_MARGIN_MS, as_ref, meta_u64_in};

impl Db {
    /// The lock on storage key `key` in `view`, if a cross-range transaction
    /// holds it (R-TXN-6).
    fn lock_in(&self, view: &ReadView, key: &[u8]) -> Result<Option<HeldLock>> {
        let lock = view.get(&layout::lock_key(self.sys, key))?;
        let holder = lock.map(|l| crate::cross::decode_lock(&l)).transpose()?;
        Ok(holder.map(|holder| HeldLock {
            key: key.to_vec(),
            holder,
        }))
    }

    /// Whether a read at `ts` has to wait for `lock`, held in `view`: its
    /// transaction may commit at or below `ts`. One that prepared above it
    /// commits above it.
    fn in_the_way(&self, view: &ReadView, lock: &HeldLock, ts: u64) -> Result<bool> {
        let intent = layout::xtxn_key(self.sys, layout::INTENT_INDEX, lock.holder.id);
        let prepared = view.get_with(&intent, |i| i.map(crate::cross::intent_ts))?;
        let prepared = prepared.transpose()?;
        // Invariant: an intent and its locks come and go in one commit.
        Ok(prepared.ok_or_else(|| Error::Corruption("lock without an intent".into()))? <= ts)
    }

    /// `Locked` if a lock on storage key `key` is in the way of a read at
    /// `ts` (R-TXN-6).
    fn check_lock(&self, view: &ReadView, ts: u64, key: &[u8]) -> Result<()> {
        match self.lock_in(view, key)? {
            Some(l) if self.in_the_way(view, &l, ts)? => Err(Error::Locked(l)),
            _ => Ok(()),
        }
    }

    /// The lock on storage key `key` now, if a transaction across ranges
    /// holds it (R-TXN-6).
    pub fn lock_on(&self, key: &[u8]) -> Result<Option<HeldLock>> {
        let (view, locks) = self.locks.read(&self.store);
        if !locks {
            return Ok(None);
        }
        self.lock_in(&view, key)
    }

    /// The record stored at `pk_enc` in `view`, the state at `ts`, expired
    /// or not; `Locked` if a lock in `locks` is in the way (R-TXN-6).
    fn read_unlocked(
        &self,
        view: &ReadView,
        locks: Option<&ReadView>,
        ts: u64,
        ks: &KeyspaceDef,
        pk_enc: &[u8],
    ) -> Result<Option<Record>> {
        if let Some(locks) = locks {
            self.check_lock(locks, ts, &layout::record_key(ks.id, pk_enc))?;
        }
        read_record(view, ks, pk_enc)
    }

    /// `Locked` if a lock on any key of keyspace `ks` is in the way of a
    /// read at `ts` (R-TXN-6): a scan waits for all of them.
    fn check_keyspace_locks(&self, view: &ReadView, ts: u64, ks: u32) -> Result<()> {
        let lo = layout::lock_key(self.sys, &ks.to_be_bytes());
        let hi = layout::lock_key(self.sys, &(ks + 1).to_be_bytes());
        let mut found = None;
        let prefix = layout::lock_key(self.sys, &[]).len();
        view.scan(Bound::Included(&lo), Bound::Excluded(&hi), false, |k, v| {
            let lock = HeldLock {
                key: k[prefix..].to_vec(),
                holder: crate::cross::decode_lock(v)?,
            };
            if self.in_the_way(view, &lock, ts)? {
                found = Some(lock);
            }
            Ok(found.is_none())
        })?;
        match found {
            None => Ok(()),
            Some(l) => Err(Error::Locked(l)),
        }
    }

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
    /// `scan_max_ms` past `ts` (R-CONS-2, E-0152). Every range sharing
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

    /// A lock that a prepare would meet, without a log entry to find that
    /// out (R-TXN-6): on a record that its part names, held by another
    /// transaction. `None` proves nothing: a lock may be on an index key, or
    /// on its way through the log. With it comes whom to wait for, which
    /// `ahead` says: the holder or somebody else. A lock for which that is
    /// nobody does not count.
    pub fn blocked<T>(
        &self,
        op: &CrossOp,
        ahead: impl Fn(&HeldLock) -> Option<T>,
    ) -> Result<Option<(HeldLock, T)>> {
        let CrossOp::Prepare { id: own, part, .. } = op else {
            return Ok(None);
        };
        let (view, locks) = self.locks.read(&self.store);
        if !locks {
            return Ok(None);
        }
        let cat = self.catalog();
        let conditions = part.conditions.iter().filter_map(|c| match &c.target {
            Target::Pk(pk) => Some((c.keyspace.as_str(), pk)),
            Target::Unique { .. } => None,
        });
        for (keyspace, pk) in conditions.chain(part.ops.iter().map(op_record)) {
            let Ok(ks) = cat.get(keyspace) else {
                continue; // The prepare itself says so.
            };
            let key = layout::record_key(ks.id, &pk.encode());
            if let Some(lock) = self.lock_in(&view, &key)?
                && lock.holder.id != *own
                && let Some(first) = ahead(&lock)
            {
                return Ok(Some((lock, first)));
            }
        }
        Ok(None)
    }

    /// [`Db::get`], with the commit timestamp of the state read
    /// (R-CONS-4).
    pub fn get_ts(&self, keyspace: &str, pk: &Tuple) -> Result<(Option<Record>, u64)> {
        let (view, locks) = self.locks.read(&self.store);
        let ts = self.latest_ts(&view)?;
        Ok((
            self.get_in(&view, locks.then_some(&view), ts, keyspace, pk)?,
            ts,
        ))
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
        let (view, locks) = self.locks.read(&self.store);
        let ts = self.latest_ts(&view)?;
        let r = self.get_many_in(&view, locks.then_some(&view), ts, keyspace, pks, max_bytes)?;
        Ok((r, ts))
    }

    /// [`Db::get_by`], with the commit timestamp of the state read
    /// (R-CONS-4).
    pub fn get_by_ts(
        &self,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<(Option<Record>, u64)> {
        let (view, locks) = self.locks.read(&self.store);
        let ts = self.latest_ts(&view)?;
        Ok((
            self.get_by_in(&view, locks.then_some(&view), ts, keyspace, index, key)?,
            ts,
        ))
    }

    /// A page of a scan. Every page reads the state of the first one
    /// (R-CONS-2): its cursor carries that state's commit timestamp, and
    /// the next page reads at it ([`Db::at`]).
    pub fn scan(&self, req: &ScanRequest) -> Result<ScanPage> {
        match req.cursor.as_deref() {
            None => {
                let (view, locks) = self.locks.read(&self.store);
                let ts = self.latest_ts(&view)?;
                self.scan_in(&view, locks.then_some(&view), ts, None, req)
            }
            Some(c) => {
                let (ts, key) = split_cursor(c)?;
                let at = self.at(ts)?;
                self.scan_in(&at.view, None, ts, Some(key), req)
            }
        }
    }

    /// The range's state at commit timestamp `ts`, to read from (R-STOR-4,
    /// R-CONS-3). `NotResolved` if a change may still commit at or below
    /// `ts`, and `SnapshotExpired` if `ts` is below the history this
    /// replica keeps. Its reads never meet locks: whatever commits later
    /// commits above `ts`.
    ///
    /// The catalog is the current one: a keyspace or index created after
    /// `ts` reads as empty there.
    pub fn at(&self, ts: u64) -> Result<At<'_>> {
        let now = self.store.read();
        if self.holds_nothing(&now)? {
            return Err(Error::NotResolved { resolved: 0 });
        }
        let (resolved, holder) = self.resolved_in(&now)?;
        if ts > resolved {
            // Below the last commit, only an unresolved part stands in the
            // way: wait for its transaction, as for a lock.
            if let Some(intent) = holder
                && ts <= self.commit_ts_in(&now)?
                && let Some(lock) = crate::cross::intent_lock(&now, self.sys, &intent)?
            {
                return Err(Error::Locked(lock));
            }
            return Err(Error::NotResolved { resolved });
        }
        if ts < self.floor_in(&now)? {
            return Err(Error::SnapshotExpired);
        }
        Ok(self.at_view(now.at(ts), ts))
    }

    pub(super) fn at_view(&self, view: ReadView, ts: u64) -> At<'_> {
        At {
            db: self,
            view,
            ts,
            locks: None,
        }
    }

    /// Now, for a read that met a lock and begins again as of this moment
    /// ([`Db::since`]).
    pub fn moment(&self) -> Result<Moment> {
        let view = self.store.read();
        let mut unfinished = Vec::new();
        let (lo, hi) = layout::prefix_range(&layout::prefix(self.sys, layout::INTENT_INDEX));
        view.scan(as_ref(&lo), as_ref(&hi), false, |k, _| {
            unfinished.push(intent_id(k)?);
            Ok(true)
        })?;
        Ok(Moment {
            ts: self.latest_ts(&view)?,
            unfinished,
        })
    }

    /// The state that a strong read reads which began at `moment` and had to
    /// wait for a lock (R-TXN-6). It has every write acknowledged by then.
    /// That of a transaction across ranges may still have been on its way
    /// here, as one of the unfinished ones: the state is late enough to have
    /// those that committed since. Those that still hold locks stop its
    /// reads. Transactions that prepared later do not, nor do they change
    /// what is read, so no number of them keeps a read waiting.
    pub fn since(&self, moment: &Moment) -> Result<At<'_>> {
        let now = self.store.read();
        let latest = self.latest_ts(&now)?;
        let mut ts = moment.ts;
        for id in &moment.unfinished {
            ts = match crate::cross::outcome(&now, self.sys, *id)? {
                Fate::Committed(at) => ts.max(at),
                Fate::Open | Fate::Aborted => ts,
                Fate::Forgotten => latest,
            };
        }
        if ts < self.floor_in(&now)? {
            ts = latest;
        }
        Ok(At {
            db: self,
            view: now.at(ts),
            ts,
            locks: Some(now),
        })
    }

    /// The range's resolved timestamp (R-TXN-10): no change will ever
    /// commit at or below it.
    pub fn resolved_ts(&self) -> Result<u64> {
        Ok(self.resolved_in(&self.store.read())?.0)
    }

    /// Cross-range transactions with a part prepared here that began
    /// before `older_than` (in the coordinator's milliseconds, a lock's
    /// `age`), as (anchor, id): ones whose coordinator has most likely
    /// given up, for recovery (R-TXN-6). Visits at most `visit` intents
    /// from just after transaction `after`; the second value is where the
    /// next call resumes, `None` once it reached the end.
    pub fn stale_transactions(
        &self,
        older_than: u64,
        after: Option<u128>,
        visit: usize,
    ) -> Result<StaleTransactions> {
        let view = self.store.read();
        let (lo, hi) = layout::prefix_range(&layout::prefix(self.sys, layout::INTENT_INDEX));
        let lo = match after {
            Some(id) => Bound::Excluded(layout::xtxn_key(self.sys, layout::INTENT_INDEX, id)),
            None => lo,
        };
        let (mut stale, mut seen, mut last) = (Vec::new(), 0, None);
        view.scan(as_ref(&lo), as_ref(&hi), false, |k, v| {
            if seen == visit {
                return Ok(false);
            }
            seen += 1;
            last = Some(intent_id(k)?);
            if let Some(HeldLock { holder, .. }) = crate::cross::intent_lock(&view, self.sys, v)?
                && holder.age < older_than
            {
                stale.push((holder.anchor, holder.id));
            }
            Ok(true)
        })?;
        let next = if seen == visit { last } else { None };
        Ok((stale, next))
    }

    /// The oldest timestamp this replica can read the range at (R-STOR-4).
    pub fn history_floor(&self) -> Result<u64> {
        self.floor_in(&self.store.read())
    }

    /// The last commit timestamp in `view`, or just below the lowest
    /// prepare timestamp of an unresolved part: its resolve commits at or
    /// above that. With the stored intent of that part, if one sets it. 0
    /// if the node holds no replica of the range, or one that has nothing
    /// yet: it must not answer that a record is missing.
    pub(super) fn resolved_in(&self, view: &ReadView) -> Result<(u64, Option<Vec<u8>>)> {
        if self.holds_nothing(view)? {
            return Ok((0, None));
        }
        let mut resolved = self.commit_ts_in(view)?;
        let mut holder = None;
        let (lo, hi) = layout::prefix_range(&layout::prefix(self.sys, layout::INTENT_INDEX));
        view.scan(as_ref(&lo), as_ref(&hi), false, |_, v| {
            let below = crate::cross::intent_ts(v)?.saturating_sub(1);
            if below < resolved {
                resolved = below;
                holder = Some(v.to_vec());
            }
            Ok(true)
        })?;
        Ok((resolved, holder))
    }

    /// Say whether the node holds a replica of the range. Without one the
    /// database answers no read, whatever is left in it: every node has a
    /// `Db` for every range, and other threads read it at any time.
    pub fn set_held(&self, held: bool) {
        self.held.store(held, std::sync::atomic::Ordering::Release);
    }

    pub fn held(&self) -> bool {
        self.held.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Whether the node holds no replica of the range, or one that has
    /// nothing yet in `view`: a read of it would find records missing that
    /// are not. The flag is looked at after the view was taken, so whatever
    /// is deleted or taken up around a read, one of the two says so.
    pub(super) fn holds_nothing(&self, view: &ReadView) -> Result<bool> {
        Ok(!self.held() || self.shared && meta_u64_in(view, self.sys, APPLIED_INDEX)? == 0)
    }

    /// The commit timestamp of the latest state, `view`, to read it.
    fn latest_ts(&self, view: &ReadView) -> Result<u64> {
        if self.holds_nothing(view)? {
            return Err(Error::NotLeader { leader: None });
        }
        self.commit_ts_in(view)
    }

    fn commit_ts_in(&self, view: &ReadView) -> Result<u64> {
        meta_u64_in(view, self.sys, COMMIT_TS)
    }

    /// The oldest timestamp the range reads exactly at in `view`, taken
    /// just before. A flush or compaction drops a version only for a newer
    /// one of the same key at or below its horizon, so a read at `ts` is
    /// exact unless the range committed in (`ts`, horizon]: from the
    /// horizon on, or from the range's last commit if earlier (an idle or
    /// lagging range on an engine others move on). Never below the last
    /// installed snapshot's commit timestamp, under which the range holds
    /// newest versions only.
    pub(super) fn floor_in(&self, view: &ReadView) -> Result<u64> {
        // The horizon after taking the view: a flush or compaction whose
        // runs are in it raised the horizon before installing them.
        let kept = self.store.horizon().min(self.commit_ts_in(view)?);
        Ok(kept.max(meta_u64_in(view, self.sys, HISTORY_FLOOR)?))
    }

    /// The record at `pk` in `view`, the state at commit timestamp `ts`:
    /// one that has expired by then is not there (R-API-9). The same goes
    /// for the reads below.
    pub(super) fn get_in(
        &self,
        view: &ReadView,
        locks: Option<&ReadView>,
        ts: u64,
        keyspace: &str,
        pk: &Tuple,
    ) -> Result<Option<Record>> {
        let cat = self.catalog();
        let r = self.read_unlocked(view, locks, ts, cat.get(keyspace)?, &encode_key(pk)?)?;
        Ok(r.filter(|r| !expired(r.expires_at_ms, ts)))
    }

    /// Read `pks` in order until the records read reach `max_bytes`
    /// (R-API-8).
    fn get_many_in(
        &self,
        view: &ReadView,
        locks: Option<&ReadView>,
        ts: u64,
        keyspace: &str,
        pks: &[Tuple],
        max_bytes: usize,
    ) -> Result<Vec<Option<Record>>> {
        let cat = self.catalog();
        let mut out = Vec::with_capacity(pks.len().min(1 << 10));
        let mut bytes = 0;
        for pk in pks {
            if bytes >= max_bytes {
                break;
            }
            let r = self.read_unlocked(view, locks, ts, cat.get(keyspace)?, &encode_key(pk)?)?;
            bytes += r.as_ref().map_or(EMPTY_ENTRY_BYTES, Record::size);
            out.push(r.filter(|r| !expired(r.expires_at_ms, ts)));
        }
        Ok(out)
    }

    fn get_by_in(
        &self,
        view: &ReadView,
        locks: Option<&ReadView>,
        ts: u64,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<Option<Record>> {
        let cat = self.catalog();
        let ks = cat.get(keyspace)?;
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
        if let Some(locks) = locks {
            self.check_lock(locks, ts, &entry)?;
        }
        match view.get(&entry)? {
            None => Ok(None),
            Some(pk_enc) => match self.read_unlocked(view, locks, ts, ks, &pk_enc)? {
                Some(r) => Ok(Some(r).filter(|r| !expired(r.expires_at_ms, ts))),
                None => Err(Error::Corruption(format!(
                    "index {index} points to a missing record"
                ))),
            },
        }
    }

    /// A page of `req` read in `view`, the state at commit timestamp `ts`,
    /// after `cursor` (a storage key) if set; `req.cursor` is not read. It
    /// also ends after passing over [`MAX_PASSED`] expired records, so
    /// it may be short, or empty, and still have a cursor (R-API-9).
    pub(super) fn scan_in(
        &self,
        view: &ReadView,
        locks: Option<&ReadView>,
        ts: u64,
        cursor: Option<&[u8]>,
        req: &ScanRequest,
    ) -> Result<ScanPage> {
        let cat = self.catalog();
        let ks = cat.get(&req.keyspace)?;
        let idx: Option<&IndexMeta> = req.index.as_deref().map(|i| ks.index(i)).transpose()?;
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
        if let Some(locks) = locks {
            self.check_keyspace_locks(locks, ts, ks.id)?;
        }
        let mut items = Vec::new();
        let mut bytes = 0usize;
        // Expired records passed over, not yet deleted (R-API-9).
        let mut passed = 0u32;
        // Where the scan stopped, if it did before its end.
        let mut last_key: Option<Vec<u8>> = None;
        let limit = req.limit as usize;
        view.scan(as_ref(&lo), as_ref(&hi), req.reverse, |k, v| {
            let rest = &k[PREFIX_LEN..];
            let item = match idx {
                None => {
                    let pk_enc = &rest[..rest.len() - 1];
                    let pk = Tuple::decode(pk_enc)?;
                    ScanItem {
                        key: pk.clone(),
                        record: to_record(ks, pk, v)?,
                    }
                }
                Some(i) => {
                    let (ikey, used) = Tuple::decode_prefix(rest)?;
                    if rest.get(used) != Some(&SEP) {
                        return Err(Error::Corruption("malformed index entry".into()));
                    }
                    let pk_enc = if i.unique { v } else { &rest[used + 1..] };
                    let record = read_record(view, ks, pk_enc)?.ok_or_else(|| {
                        Error::Corruption(format!("index {} points to a missing record", i.name))
                    })?;
                    ScanItem { key: ikey, record }
                }
            };
            bytes += item.key.size() + item.record.size();
            if expired(item.record.expires_at_ms, ts) {
                passed += 1;
            } else {
                items.push(item);
            }
            let full = items.len() >= limit || bytes >= MAX_SCAN_BYTES || passed >= MAX_PASSED;
            if full {
                last_key = Some(k.to_vec());
            }
            Ok(!full)
        })?;
        Ok(ScanPage {
            items,
            ts,
            cursor: last_key.map(|k| [&ts.to_be_bytes()[..], &k].concat()),
        })
    }
}

/// What [`Db::stale_transactions`] found: (anchor, id) of each abandoned
/// transaction, and the id to resume after.
pub type StaleTransactions = (Vec<(u32, u128)>, Option<u128>);

/// A moment in a range ([`Db::moment`]).
#[derive(Clone, Debug)]
pub struct Moment {
    /// The range's last commit.
    ts: u64,
    /// The transactions across ranges that held locks here.
    unfinished: Vec<u128>,
}

/// The transaction whose intent is at storage key `k`.
fn intent_id(k: &[u8]) -> Result<u128> {
    let id = k.last_chunk().copied().map(u128::from_be_bytes);
    id.ok_or_else(|| Error::Corruption("intent key".into()))
}

/// The range's state at one commit timestamp ([`Db::at`], [`Db::since`]).
pub struct At<'a> {
    db: &'a Db,
    pub(crate) view: ReadView,
    ts: u64,
    /// The latest state, if locks held there may be in the way.
    locks: Option<ReadView>,
}

impl At<'_> {
    /// The commit timestamp read at.
    pub fn ts(&self) -> u64 {
        self.ts
    }

    pub fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>> {
        self.db
            .get_in(&self.view, self.locks.as_ref(), self.ts, keyspace, pk)
    }

    /// When the first of the records there are at this timestamp expires;
    /// `u64::MAX` if none does.
    pub fn first_expiry_ms(&self) -> Result<u64> {
        first_expiry(&self.view, self.db.sys, crate::hlc::millis(self.ts) + 1)
    }

    /// [`Db::get_many_ts`] at this timestamp.
    pub fn get_many(
        &self,
        keyspace: &str,
        pks: &[Tuple],
        max_bytes: usize,
    ) -> Result<Vec<Option<Record>>> {
        self.db.get_many_in(
            &self.view,
            self.locks.as_ref(),
            self.ts,
            keyspace,
            pks,
            max_bytes,
        )
    }

    /// Exact lookup on a unique index.
    pub fn get_by(&self, keyspace: &str, index: &str, key: &Tuple) -> Result<Option<Record>> {
        self.db.get_by_in(
            &self.view,
            self.locks.as_ref(),
            self.ts,
            keyspace,
            index,
            key,
        )
    }

    /// A page of a scan at this timestamp; a cursor must come from a
    /// page at the same one.
    pub fn scan(&self, req: &ScanRequest) -> Result<ScanPage> {
        let key = match req.cursor.as_deref() {
            None => None,
            Some(c) => match split_cursor(c)? {
                (ts, key) if ts == self.ts => Some(key),
                _ => {
                    return Err(Error::InvalidArgument(
                        "cursor from a scan at another timestamp".into(),
                    ));
                }
            },
        };
        self.db
            .scan_in(&self.view, self.locks.as_ref(), self.ts, key, req)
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
    view.get_with(&layout::record_key(ks.id, pk_enc), |b| {
        b.map(|b| to_record(ks, Tuple::decode(pk_enc)?, b))
            .transpose()
    })?
}

/// The record whose stored form is `b`, which is copied only into it.
fn to_record(ks: &KeyspaceDef, pk: Tuple, b: &[u8]) -> Result<Record> {
    let s = StoredRecord::decode_in_place(b)?;
    let mut keys = Vec::with_capacity(s.keys.len());
    for (id, k) in s.keys {
        keys.push((&ks.index_by_id(id)?.name, k));
    }
    keys.sort();
    let keys = keys
        .into_iter()
        .map(|(index, k)| {
            Ok(IndexKey {
                index: index.clone(),
                key: Tuple::decode(k)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Record {
        pk,
        value: s.value.to_vec(),
        version: s.version,
        keys,
        expires_at_ms: s.expires_at_ms,
    })
}
