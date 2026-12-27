//! What an ordered group (`zeta_replica::order`, which a server uses only if
//! told to) needs of the engine: to run a transaction as of its place
//! in the order, whatever ran before it with a later place.
//!
//! Every change is written at a timestamp that all replicas agree on, however
//! they come to it: a transaction's at its place, which it also has as its
//! records' version, and the deletion of an expired record at the moment it
//! expired. The commit timestamp of the group is where nothing can change any
//! more. Whatever ran above it is stored and not yet to be read
//! ([`Db::at`]), except by a leader that knows better ([`Db::as_of`]).

use std::ops::Bound;

use crate::error::{Error, Result};
use crate::layout;
use crate::limits::MAX_SCAN_BYTES;
use crate::lsm::{ReadView, WriteView, Writes};
use crate::record::StoredRecord;
use crate::session::{self, Admission, Remembered};
use crate::tuple::Tuple;
use crate::types::{Origin, Txn, TxnOutcome};

use super::expiry::{EXPIRE_WHEN_IDLE, expired, first_expiry, scan_expiries};
use super::ops::{Counters, delete_record, encode_key, txn_in};
use super::{At, Db, ORDERED, SESSION_CLOCK, WriterState, record_applied};

/// An expired record that is still stored.
struct Due {
    ks: u32,
    pk_enc: Vec<u8>,
    /// The commit timestamp of its version.
    at: u64,
    /// How large it is as stored.
    len: usize,
    record: StoredRecord,
}

impl Due {
    /// Where its deletion goes.
    fn expiry(&self) -> u64 {
        crate::hlc::from_millis(self.record.expires_at_ms.unwrap_or(0))
    }
}

/// A caller's row of [`Db::order_rows`], and what it is now.
pub type OrderRow = (Vec<u8>, Option<Vec<u8>>);

/// What a transaction that works out would write ([`Db::try_at`]).
pub struct Tried {
    ts: u64,
    writes: Writes,
    /// When the first of its records expires, `u64::MAX` if none does.
    next_expiry_ms: u64,
}

impl Tried {
    /// About how much memory it takes.
    pub fn bytes(&self) -> usize {
        self.writes.bytes()
    }
}

impl Db {
    /// From here on the group's changes go through [`Db::run_at`] and its
    /// commit timestamp through [`Db::settle`], as the command at log index
    /// `at`. Every place must be above the commit timestamp now. Not while a
    /// record is stored that expired before that, as it can no longer be
    /// deleted at the moment it expired, nor while a transaction holds locks:
    /// whether it was begun.
    pub fn begin_order(&self, at: Option<u64>) -> Result<bool> {
        let mut g = self.lock_writer();
        let ts = g.commit_ts;
        // Not `next_expiry_ms`, which replicas may differ in.
        let first = first_expiry(&self.store.read(), self.sys, 0)?;
        if first <= crate::hlc::millis(ts) || g.locks > 0 {
            drop(g);
            self.write_batch_at(&[], at)?;
            return Ok(false);
        }
        self.store.make_room()?;
        self.commit(ts, |w| {
            w.insert(&layout::meta_key(self.sys, ORDERED), &1u64.to_be_bytes())?;
            record_applied(self.sys, w, at, ts)
        })?;
        g.ordered = true;
        self.committed(&mut g, at, ts);
        Ok(true)
    }

    /// Whether [`Db::begin_order`] was applied.
    pub fn ordered(&self) -> bool {
        self.lock_writer().ordered
    }

    /// The rows that [`Db::settle`] left.
    pub fn order_rows(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let prefix = layout::order_key(self.sys, &[]);
        let (lo, hi) = layout::prefix_range(&prefix);
        let mut rows = Vec::new();
        self.store
            .read()
            .scan(super::as_ref(&lo), super::as_ref(&hi), false, |k, v| {
                rows.push((k[prefix.len()..].to_vec(), v.to_vec()));
                Ok(true)
            })?;
        Ok(rows)
    }

    /// What `txn` would do as of `ts`. If it works out, also what it would
    /// write, for [`Db::run_all`] to do so without working it out again. Not
    /// if it came across a record that has expired: that has to be deleted
    /// at the moment it expired, which [`Db::run_at`] sees to.
    pub fn try_at(&self, ts: u64, txn: &Txn) -> Result<(TxnOutcome, Option<Tried>)> {
        let g = self.lock_writer();
        let mut n = Counters {
            next_expiry_ms: u64::MAX,
            ..placed(&g, ts)
        };
        let (outcome, writes) = self.store.try_out(|w| {
            w.read_as_of(ts);
            txn_in(w, &self.catalog(), txn, &mut n, ts, true)
        })?;
        let whole = matches!(outcome, TxnOutcome::Committed(_)) && !n.met_expired;
        let tried = whole.then_some(Tried {
            ts,
            writes,
            next_expiry_ms: n.next_expiry_ms,
        });
        Ok((outcome, tried))
    }

    /// Run `txn` as of `ts`, above the commit timestamp. It committed when
    /// tried, and whatever ran since changed none of what it depends on.
    /// `records`, by keyspace and primary key, are those it names and those
    /// that hold a unique key it names.
    pub fn run_at<'a>(
        &self,
        ts: u64,
        txn: &Txn,
        records: impl Iterator<Item = (&'a str, &'a Tuple)>,
    ) -> Result<()> {
        let mut g = self.lock_writer();
        assert!(ts > g.commit_ts, "nothing changes at {ts} any more");
        let cat = self.catalog();
        self.store.make_room()?;
        // Those that have expired go first, so that they are gone from the
        // moment they expired on, not from this transaction on.
        let view = self.store.read().at(ts);
        let mut due = Vec::new();
        for (keyspace, pk) in records {
            // One that names nothing there is does not commit.
            let (Ok(ks), Ok(pk_enc)) = (cat.get(keyspace), encode_key(pk)) else {
                continue;
            };
            let found = stored(&view, ks.id, pk_enc)?;
            due.extend(found.filter(|d| expired(d.record.expires_at_ms, ts)));
        }
        self.delete_due(&mut g, &due)?;
        let mut n = placed(&g, ts);
        let settled = g.commit_ts;
        self.commit(ts, |w| {
            w.read_as_of(ts);
            match txn_in(w, &cat, txn, &mut n, ts, true)? {
                TxnOutcome::Committed(_) => {}
                TxnOutcome::Aborted(why) => {
                    let m = format!("a transaction no longer works out at {ts}: {why:?}");
                    return Err(Error::Corruption(m));
                }
            }
            w.write_ts(Some(settled));
            crate::feed::count_markers(w, self.sys)
        })?;
        g.next_expiry_ms = n.next_expiry_ms;
        Ok(())
    }

    /// Decide and run transactions that nobody else has a say in, each at its
    /// timestamp as [`Db::try_at`] and [`Db::run_at`] would, in one commit,
    /// and keep the replies to those that a session sent. No two may name the
    /// same record, or the later one would replace the version of the other,
    /// and none may name a unique key. `None`, with nothing done, if a record
    /// may have expired by then, which takes more care.
    ///
    /// Those `tried` before, and decided since, are written along with them.
    /// None of them may share a record or a unique key with another one here,
    /// and whatever ran since they were tried changed none of what they depend
    /// on.
    pub fn run_all(
        &self,
        all: &[(u64, &Txn, Option<Origin>)],
        tried: &[Tried],
    ) -> Result<Option<Vec<TxnOutcome>>> {
        let mut g = self.lock_writer();
        let last = all.iter().map(|(ts, ..)| *ts).max().unwrap_or(0);
        let settled = g.commit_ts;
        if !all.is_empty() && g.next_expiry_ms <= crate::hlc::millis(last) {
            return Ok(None);
        }
        let places = all.iter().map(|(ts, ..)| *ts);
        let mut places = places.chain(tried.iter().map(|t| t.ts));
        assert!(
            places.all(|ts| ts > settled),
            "nothing changes in the settled past"
        );
        let last = tried.iter().map(|t| t.ts).fold(last, u64::max);
        let cat = self.catalog();
        self.store.make_room()?;
        let mut next = g.next_expiry_ms;
        let outcomes = self.commit(last.max(settled), |w| {
            let mut outcomes = Vec::with_capacity(all.len());
            for t in tried {
                w.write_ts(Some(t.ts));
                w.adopt(&t.writes);
                next = next.min(t.next_expiry_ms);
            }
            for (ts, txn, origin) in all {
                w.read_as_of(*ts);
                w.write_ts(Some(*ts));
                let mut n = Counters {
                    next_expiry_ms: next,
                    ..placed(&g, *ts)
                };
                let sp = w.savepoint();
                let outcome = txn_in(w, &cat, txn, &mut n, *ts, true)?;
                match outcome {
                    TxnOutcome::Committed(_) => {
                        w.release(sp);
                        next = n.next_expiry_ms;
                    }
                    TxnOutcome::Aborted(_) => w.rollback(sp),
                }
                w.write_ts(Some(settled));
                if let Some(o) = origin.filter(|o| g.sessions.contains(o.session)) {
                    self.remember_in(w, o, &outcome)?;
                }
                outcomes.push(outcome);
            }
            // The last one here need not have the highest place, and those
            // before it may have changed markers above its own.
            w.read_as_of(last);
            w.write_ts(Some(settled));
            crate::feed::count_markers(w, self.sys)?;
            Ok(outcomes)
        })?;
        g.next_expiry_ms = next;
        Ok(Some(outcomes))
    }

    /// Delete expired records, each at the moment it expired: nothing before
    /// that can still concern it.
    fn delete_due(&self, g: &mut WriterState, due: &[Due]) -> Result<()> {
        let Some(last) = due.iter().map(Due::expiry).max() else {
            return Ok(());
        };
        let cat = self.catalog();
        let mut n = g.counters();
        let settled = g.commit_ts;
        assert!(due.iter().all(|d| d.expiry() > settled), "expired unseen");
        self.commit(last, |w| {
            for d in due {
                let ks = cat
                    .by_id(d.ks)
                    .ok_or_else(|| Error::Corruption("expiry: no such keyspace".into()))?;
                w.write_ts(Some(d.expiry()));
                let feed = ks.changes.then_some(d.expiry());
                delete_record(w, ks, &d.pk_enc, &d.record, Some(d.at), feed, &mut n)?;
            }
            w.write_ts(Some(settled));
            crate::feed::count_markers(w, self.sys)
        })?;
        self.count_expired(due.len() as u64);
        Ok(())
    }

    /// Record the caller's rows that changed and, if it is one, the log entry
    /// `at`, and move the commit timestamp up to `resolved`, at and below
    /// which nothing will run any more. It stops before the first record that
    /// has expired and is still stored: some are deleted now, the rest next
    /// time.
    pub fn settle(&self, rows: &[OrderRow], resolved: u64, at: Option<u64>) -> Result<()> {
        let mut g = self.lock_writer();
        assert!(g.ordered, "an ordered group");
        self.store.make_room()?;
        let now = crate::hlc::millis(resolved);
        if g.next_expiry_ms <= now {
            let (mut found, mut next) = (Vec::new(), u64::MAX);
            let view = self.store.read();
            scan_expiries(&view, self.sys, g.next_expiry_ms, |t, ks, pk_enc| {
                if t > now || found.len() == EXPIRE_WHEN_IDLE {
                    next = t;
                    return Ok(false);
                }
                found.push((t, ks, pk_enc.to_vec()));
                Ok(true)
            })?;
            let mut due = Vec::with_capacity(found.len());
            let mut read = 0;
            for (t, ks, pk_enc) in found {
                if read >= MAX_SCAN_BYTES {
                    next = t;
                    break;
                }
                let d = stored(&view, ks, pk_enc)?;
                let d = d.ok_or_else(|| Error::Corruption("expiry: no such record".into()))?;
                read += d.pk_enc.len() + d.len;
                due.push(d);
            }
            self.delete_due(&mut g, &due)?;
            g.next_expiry_ms = next;
        }
        let prev = g.commit_ts;
        let unseen = crate::hlc::from_millis(g.next_expiry_ms).saturating_sub(1);
        let ts = resolved.min(unseen).max(prev);
        if at.is_none() && rows.is_empty() && ts == prev {
            return Ok(());
        }
        let cat = self.catalog();
        let mut left = g.purge_behind;
        self.commit(ts, |w| {
            for (k, v) in rows {
                let k = layout::order_key(self.sys, k);
                match v {
                    Some(v) => w.insert(&k, v)?,
                    None => w.remove(&k)?,
                }
            }
            if ts > prev {
                let least = 2 * EXPIRE_WHEN_IDLE;
                left = self.tend_markers(w, &cat, (prev, ts), least, left)?;
            }
            record_applied(self.sys, w, at, ts)
        })?;
        g.purge_behind = left;
        self.committed(&mut g, at, ts);
        Ok(())
    }

    /// The record that has key `key` of a unique index as of `ts`, expired or
    /// not.
    pub fn holder_at(
        &self,
        ts: u64,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<Option<Tuple>> {
        let cat = self.catalog();
        // What does not exist nobody holds.
        let Ok(ks) = cat.get(keyspace) else {
            return Ok(None);
        };
        let Ok(idx) = ks.index(index) else {
            return Ok(None);
        };
        let entry = layout::unique_entry_key(ks.id, idx.id, &key.encode());
        let pk = self.store.read().at(ts).get(&entry)?;
        pk.map(|pk| Tuple::decode(&pk)).transpose()
    }

    /// The state at `ts`, which may be above the commit timestamp. The caller
    /// knows that all the transactions on what it reads have run up to there.
    pub fn as_of(&self, ts: u64) -> Result<At<'_>> {
        let view = self.store.read();
        if self.holds_nothing(&view)? {
            return Err(Error::NotLeader { leader: None });
        }
        if ts < self.floor_in(&view)? {
            return Err(Error::SnapshotExpired);
        }
        Ok(self.at_view(view.at(ts), ts))
    }

    pub fn knows_session(&self, id: u128) -> bool {
        self.lock_writer().sessions.contains(id)
    }

    /// The highest number of a session's requests that has a reply.
    pub fn newest_reply(&self, session: u128) -> Result<Option<u64>> {
        let mut newest = None;
        let ends = [0, u16::MAX].map(|slot| layout::reply_key(self.sys, session, slot));
        let [lo, hi] = [&ends[0][..], &ends[1][..]].map(Bound::Included);
        self.store.read().scan(lo, hi, false, |_, v| {
            let seq = Tuple::first_u64(v).ok_or_else(|| Error::Corruption("a reply".into()))?;
            newest = newest.max(Some(seq));
            Ok(true)
        })?;
        Ok(newest)
    }

    /// What a request sent in a session gets instead of being run (R-API-6),
    /// if it is not to be run.
    pub fn replied(&self, o: Origin) -> Result<Option<Result<TxnOutcome>>> {
        let known = self.lock_writer().sessions.contains(o.session);
        let key = layout::reply_key(self.sys, o.session, session::slot(o.seq));
        let view = self.store.read();
        Ok(
            match view.get_with(&key, |slot| session::admit(known, o, slot))?? {
                Admission::Execute => None,
                Admission::Answer(Remembered::Txn(r)) => Some(r),
                Admission::Answer(_) => Some(Err(super::write::reused())),
                Admission::Refuse(e) => Some(Err(e)),
            },
        )
    }

    /// Requests of these sessions are in the log now, in this order.
    pub fn touch_sessions(&self, ids: &[u128]) -> Result<()> {
        let mut g = self.lock_writer();
        let known = ids.iter().filter(|id| g.sessions.contains(**id));
        let first = g.sessions.clock + 1;
        let known: Vec<(u64, u128)> = (first..).zip(known.copied()).collect();
        let Some((last, _)) = known.last().copied() else {
            return Ok(());
        };
        self.commit(g.commit_ts, |w| {
            for (clock, id) in &known {
                let header = session::encode_header(*clock);
                w.insert(&layout::session_key(self.sys, *id), &header)?;
            }
            let key = layout::meta_key(self.sys, SESSION_CLOCK);
            w.insert(&key, &last.to_be_bytes())
        })?;
        g.sessions.clock = last;
        for (clock, id) in known {
            g.sessions.touch(id, clock);
        }
        Ok(())
    }

    /// Keep the reply to a request for its retries, unless the slot has that
    /// of a later one: requests of a session may finish in any order.
    pub fn remember(&self, o: Origin, outcome: &TxnOutcome) -> Result<()> {
        let g = self.lock_writer();
        if !g.sessions.contains(o.session) {
            return Ok(());
        }
        self.commit(g.commit_ts, |w| self.remember_in(w, o, outcome))
    }

    fn remember_in(&self, w: &mut WriteView, o: Origin, outcome: &TxnOutcome) -> Result<()> {
        let key = layout::reply_key(self.sys, o.session, session::slot(o.seq));
        let has = w.get_with(&key, |slot| slot.and_then(Tuple::first_u64))?;
        if has.is_some_and(|seq| seq > o.seq) {
            return Ok(());
        }
        let reply = Remembered::Txn(Ok(outcome.clone()));
        w.insert(&key, &session::encode_reply(o.seq, &reply))
    }
}

/// What a transaction at `ts` counts on from: its place is its version.
fn placed(g: &WriterState, ts: u64) -> Counters {
    Counters {
        version: ts,
        step: 0,
        ..g.counters()
    }
}

fn stored(view: &ReadView, ks: u32, pk_enc: Vec<u8>) -> Result<Option<Due>> {
    let found = view.get_ts_with(&layout::record_key(ks, &pk_enc), |b| {
        b.map(|(at, b)| StoredRecord::decode(b).map(|record| (at, b.len(), record)))
    })?;
    Ok(found.transpose()?.map(|(at, len, record)| Due {
        ks,
        pk_enc,
        at,
        len,
        record,
    }))
}
