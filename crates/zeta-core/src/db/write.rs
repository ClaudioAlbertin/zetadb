//! Applying log entries: batches of writes and transactions, client
//! sessions, and entries that only move the clock.

use std::ops::Bound;

use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::limits::MAX_SESSIONS;
use crate::lsm::{Savepoint, WriteView};
use crate::session::{Admission, Remembered, Sessions};
use crate::types::{
    BatchOp, BatchResult, CrossOp, CrossOutcome, Origin, Txn, TxnOutcome, WriteOp, WriteOutcome,
};
use crate::{layout, session};

use super::expiry::{EXPIRE_WHEN_IDLE, budget, expire};
use super::ops::{Counters, apply, txn_in};
use super::{Db, LAST_VERSION, SESSION_CLOCK, record_applied};

impl Db {
    /// Apply `ops` in order in one durable commit. Each op succeeds or fails
    /// on its own and sees the effects of earlier ops in the batch. The outer
    /// `Err` means the commit itself failed and nothing was applied.
    pub fn write_batch(&self, ops: &[WriteOp]) -> Result<Vec<Result<WriteOutcome>>> {
        self.write_batch_at(ops, None)
    }

    /// [`Db::write_batch`] as the command at replicated log index `at`.
    pub fn write_batch_at(
        &self,
        ops: &[WriteOp],
        at: Option<u64>,
    ) -> Result<Vec<Result<WriteOutcome>>> {
        self.write_batch_from_at(ops, &[], at)
    }

    /// [`Db::write_batch_at`] for requests sent in client sessions
    /// (R-API-6): `origins` holds one entry per op, or none at all. An op in
    /// a session is executed once; a retry gets the reply it had.
    pub fn write_batch_from_at(
        &self,
        ops: &[WriteOp],
        origins: &[Option<Origin>],
        at: Option<u64>,
    ) -> Result<Vec<Result<WriteOutcome>>> {
        let ops: Vec<_> = ops.iter().cloned().map(BatchOp::Write).collect();
        Ok(self
            .apply_batch_from_at(&ops, origins, at)?
            .into_iter()
            .map(|r| match r {
                BatchResult::Write(r) => r,
                BatchResult::Txn(_) | BatchResult::Cross(_) => {
                    unreachable!("a write's result is a write's")
                }
            })
            .collect())
    }

    /// Apply a transaction (R-TXN-1) in one durable commit: if every
    /// condition holds, its operations in order, all or nothing. The outer
    /// `Err` means the commit itself failed.
    pub fn write_txn(&self, txn: &Txn) -> Result<TxnOutcome> {
        self.write_txn_at(txn, None)?
    }

    /// [`Db::write_txn`] as the command at replicated log index `at`. The
    /// outer error is a storage failure; the inner result is the request's.
    /// A transaction that is aborted, or malformed (empty), still records
    /// `at`.
    pub fn write_txn_at(&self, txn: &Txn, at: Option<u64>) -> Result<Result<TxnOutcome>> {
        self.write_txn_from_at(txn, None, at)
    }

    /// [`Db::write_txn_at`] for a transaction sent in a client session
    /// (R-API-6): executed once; a retry gets the reply it had.
    pub fn write_txn_from_at(
        &self,
        txn: &Txn,
        origin: Option<Origin>,
        at: Option<u64>,
    ) -> Result<Result<TxnOutcome>> {
        let ops = [BatchOp::Txn(txn.clone())];
        match self.apply_batch_from_at(&ops, &[origin], at)?.pop() {
            Some(BatchResult::Txn(r)) => Ok(r),
            _ => unreachable!("one transaction's result"),
        }
    }

    /// Apply writes and transactions in order, in one durable commit, as
    /// the command at replicated log index `at` (R-TXN-1, R-REPL-3). Each
    /// succeeds or fails on its own and sees the effects of those before
    /// it; a transaction is all or nothing. `origins` holds one entry per
    /// op, or none at all: an op in a client session is executed once, and
    /// a retry gets the reply it had (R-API-6). The outer `Err` means the
    /// commit itself failed and nothing was applied.
    pub fn apply_batch_from_at(
        &self,
        ops: &[BatchOp],
        origins: &[Option<Origin>],
        at: Option<u64>,
    ) -> Result<Vec<BatchResult>> {
        assert!(
            origins.is_empty() || origins.len() == ops.len(),
            "one origin per op, or none"
        );
        let mut guard = self.lock_writer();
        if guard.ordered && !ops.is_empty() {
            // An ordered group runs its transactions at their places. These
            // were on their way when it began to.
            drop(guard);
            self.apply_batch_from_at(&[], &[], at)?;
            let e = || Error::InvalidArgument("the group is ordered".into());
            let refused = ops.iter().map(|op| match op {
                BatchOp::Write(_) => BatchResult::Write(Err(e())),
                BatchOp::Txn(_) => BatchResult::Txn(Err(e())),
                BatchOp::Cross(_) => BatchResult::Cross(Err(e())),
            });
            return Ok(refused.collect());
        }
        // A batch of nothing only records an applied index (a new leader's
        // empty entries, which replicas record when they like): it commits
        // nothing, so it keeps the commit timestamp. A committing resolve
        // writes its part at the transaction's commit timestamp, so the
        // entry commits at or above it (R-TXN-10).
        let first = if ops.is_empty() {
            guard.commit_ts
        } else {
            guard.next_ts()
        };
        let ts = ops.iter().fold(first, |t, op| match op {
            BatchOp::Cross(CrossOp::Resolve {
                commit: true, ts, ..
            }) => t.max(*ts),
            _ => t,
        });
        let cat = self.catalog();
        let prev = guard.commit_ts;
        let mut batch = Batch {
            sys: self.sys,
            cat: &cat,
            ts,
            n: guard.counters(),
            locks: guard.locks,
            clock: guard.sessions.clock,
            touched: Vec::new(),
        };
        self.store.make_room()?;
        let mut left = guard.purge_behind;
        let results = self.commit(ts, |w| {
            if !ops.is_empty() {
                let locks = batch.locks > 0;
                expire(w, self.sys, &cat, ts, budget(ops), locks, &mut batch.n)?;
            }
            let mut results = Vec::with_capacity(ops.len());
            for (i, op) in ops.iter().enumerate() {
                let origin = origins.get(i).copied().flatten();
                let admission = batch.admit(w, &guard.sessions, origin)?;
                results.push(match op {
                    BatchOp::Write(op) => BatchResult::Write(match admission {
                        Admission::Execute => batch.write(w, op, origin)?,
                        Admission::Answer(Remembered::Write(r)) => r,
                        Admission::Answer(_) => Err(reused()),
                        Admission::Refuse(e) => Err(e),
                    }),
                    BatchOp::Txn(txn) => BatchResult::Txn(match admission {
                        Admission::Execute => batch.txn(w, txn, origin)?,
                        Admission::Answer(Remembered::Txn(r)) => r,
                        Admission::Answer(_) => Err(reused()),
                        Admission::Refuse(e) => Err(e),
                    }),
                    BatchOp::Cross(op) => BatchResult::Cross(match admission {
                        Admission::Execute => batch.cross(w, op)?,
                        Admission::Answer(_) => Err(reused()),
                        Admission::Refuse(e) => Err(e),
                    }),
                });
            }
            if batch.n.version != guard.last_version {
                w.insert(
                    &layout::meta_key(self.sys, LAST_VERSION),
                    &batch.n.version.to_be_bytes(),
                )?;
            }
            if batch.clock != guard.sessions.clock {
                w.insert(
                    &layout::meta_key(self.sys, SESSION_CLOCK),
                    &batch.clock.to_be_bytes(),
                )?;
            }
            // A batch of nothing must change nothing: only some replicas
            // commit it.
            if !ops.is_empty() {
                left = self.tend_markers(w, &cat, (prev, ts), 2 * budget(&[]), left)?;
            }
            record_applied(self.sys, w, at, ts)?;
            // Last before the commit, which is all that follows.
            self.locks.before(batch.locks);
            Ok(results)
        })?;
        guard.count(&batch.n);
        self.count_expired(batch.n.expired);
        guard.purge_behind = left;
        guard.sessions.clock = batch.clock;
        guard.locks = batch.locks;
        self.locks.after(batch.locks);
        for (id, at) in batch.touched {
            guard.sessions.touch(id, at);
        }
        self.committed(&mut guard, at, ts);
        Ok(results)
    }

    /// Apply an entry that carries nothing but a commit timestamp, as the
    /// command at log index `at`: an idle range's leader proposes one so
    /// that the range's resolved timestamp keeps up (R-TXN-10), or to delete
    /// expired records that are left (R-API-9).
    pub fn advance_at(&self, at: Option<u64>) -> Result<()> {
        let mut guard = self.lock_writer();
        let ts = guard.next_ts();
        let prev = guard.commit_ts;
        let cat = self.catalog();
        self.store.make_room()?;
        let mut n = guard.counters();
        let locks = guard.locks > 0;
        let mut left = false;
        self.commit(ts, |w| {
            expire(w, self.sys, &cat, ts, EXPIRE_WHEN_IDLE, locks, &mut n)?;
            let least = 2 * EXPIRE_WHEN_IDLE;
            left = self.tend_markers(w, &cat, (prev, ts), least, guard.purge_behind)?;
            record_applied(self.sys, w, at, ts)
        })?;
        guard.purge_behind = left;
        guard.count(&n);
        self.count_expired(n.expired);
        self.committed(&mut guard, at, ts);
        Ok(())
    }

    /// Register a client session (R-API-6), as the command at log index
    /// `at`. Registering a known session only marks it used. When the table
    /// is full, the session used least recently is evicted with its replies.
    pub fn register_session_at(&self, id: u128, at: Option<u64>) -> Result<()> {
        let mut guard = self.lock_writer();
        let ts = guard.next_ts();
        let clock = guard.sessions.clock + 1;
        let evict = if !guard.sessions.contains(id) && guard.sessions.len() >= MAX_SESSIONS {
            guard.sessions.oldest()
        } else {
            None
        };
        self.store.make_room()?;
        self.commit(ts, |w| {
            if let Some(old) = evict {
                w.remove(&layout::session_key(self.sys, old))?;
                let (lo, hi) = (
                    layout::reply_key(self.sys, old, 0),
                    layout::reply_key(self.sys, old, u16::MAX),
                );
                let mut slots = Vec::new();
                w.base()
                    .scan(Bound::Included(&lo), Bound::Included(&hi), false, |k, _| {
                        slots.push(k.to_vec());
                        Ok(true)
                    })?;
                for k in slots {
                    w.remove(&k)?;
                }
            }
            w.insert(
                &layout::session_key(self.sys, id),
                &session::encode_header(clock),
            )?;
            w.insert(
                &layout::meta_key(self.sys, SESSION_CLOCK),
                &clock.to_be_bytes(),
            )?;
            record_applied(self.sys, w, at, ts)
        })?;
        if let Some(old) = evict {
            guard.sessions.remove(old);
        }
        guard.sessions.clock = clock;
        guard.sessions.touch(id, clock);
        self.committed(&mut guard, at, ts);
        Ok(())
    }

    /// How many client sessions are registered.
    pub fn sessions(&self) -> usize {
        self.lock_writer().sessions.len()
    }

    /// How often a session was registered or used: the more recently one was,
    /// the later it is forgotten.
    pub fn session_clock(&self) -> u64 {
        self.lock_writer().sessions.clock
    }

    /// Convenience: one op in its own commit.
    pub fn write(&self, op: WriteOp) -> Result<WriteOutcome> {
        self.write_batch(std::slice::from_ref(&op))?
            .pop()
            .expect("one result per op")
    }
}

pub(super) fn fatal(e: &Error) -> bool {
    matches!(e, Error::Storage(_) | Error::Corruption(_))
}

/// A batch being applied in one commit. What it counts becomes the
/// range's once the commit is through.
struct Batch<'a> {
    sys: u32,
    cat: &'a Catalog,
    /// The commit's timestamp.
    ts: u64,
    /// Versions assigned, and when the next record expires.
    n: Counters,
    /// Keys locked by cross-range transactions (R-TXN-6).
    locks: u64,
    /// The session clock.
    clock: u64,
    /// The sessions used, and the clock at each use.
    touched: Vec<(u128, u64)>,
}

impl Batch<'_> {
    /// Whether to execute a request from `origin`, or what to answer it
    /// (R-API-6). Outside a session, everything is executed.
    fn admit(
        &mut self,
        w: &mut WriteView,
        sessions: &Sessions,
        origin: Option<Origin>,
    ) -> Result<Admission> {
        let Some(o) = origin else {
            return Ok(Admission::Execute);
        };
        if !sessions.contains(o.session) {
            return Ok(Admission::Refuse(Error::SessionExpired));
        }
        self.clock += 1;
        self.touched.push((o.session, self.clock));
        w.insert(
            &layout::session_key(self.sys, o.session),
            &session::encode_header(self.clock),
        )?;
        let key = layout::reply_key(self.sys, o.session, session::slot(o.seq));
        w.get_with(&key, |slot| session::admit(true, o, slot))?
    }

    /// Keep the reply to a request sent in a session, for its retries. One
    /// that met a lock has not run yet, so it has none.
    fn remember(&self, w: &mut WriteView, origin: Option<Origin>, r: Remembered) -> Result<()> {
        let locked = matches!(
            r,
            Remembered::Write(Err(Error::Locked(_))) | Remembered::Txn(Err(Error::Locked(_)))
        );
        match origin {
            Some(o) if !locked => w.insert(
                &layout::reply_key(self.sys, o.session, session::slot(o.seq)),
                &session::encode_reply(o.seq, &r),
            ),
            _ => Ok(()),
        }
    }

    /// The outer error is a storage error, which poisons the whole batch:
    /// nothing is committed. The same goes for the methods below.
    pub(super) fn write(
        &mut self,
        w: &mut WriteView,
        op: &WriteOp,
        origin: Option<Origin>,
    ) -> Result<Result<WriteOutcome>> {
        let r = if self.locks > 0 {
            self.unless_locked(w, Result::is_ok, |b, w| {
                apply(w, b.cat, op, &mut b.n, b.ts, true)
            })?
        } else {
            storage_error_out(apply(w, self.cat, op, &mut self.n, self.ts, true))?
        };
        if origin.is_some() {
            self.remember(w, origin, Remembered::Write(r.clone()))?;
        }
        Ok(r)
    }

    fn txn(
        &mut self,
        w: &mut WriteView,
        txn: &Txn,
        origin: Option<Origin>,
    ) -> Result<Result<TxnOutcome>> {
        let committed = |r: &Result<TxnOutcome>| matches!(r, Ok(TxnOutcome::Committed(_)));
        let r = match crate::model::check_txn(txn) {
            Err(e) => Err(e),
            Ok(()) if self.locks > 0 => self.unless_locked(w, committed, |b, w| {
                txn_in(w, b.cat, txn, &mut b.n, b.ts, true)
            })?,
            Ok(()) => {
                let before = self.n.version;
                let sp = w.savepoint();
                let r = Ok(txn_in(w, self.cat, txn, &mut self.n, self.ts, true)?);
                self.keep_if(w, sp, before, committed(&r));
                r
            }
        };
        if origin.is_some() {
            self.remember(w, origin, Remembered::Txn(r.clone()))?;
        }
        Ok(r)
    }

    fn cross(&mut self, w: &mut WriteView, op: &CrossOp) -> Result<Result<CrossOutcome>> {
        storage_error_out(crate::cross::apply(
            w,
            self.sys,
            self.cat,
            op,
            self.ts,
            &mut self.n,
            &mut self.locks,
        ))
    }

    /// Run `f` while cross-range transactions hold locks (R-TXN-6). If it
    /// touched a locked key it is undone and its result is `Locked`.
    /// Otherwise it is kept if `keep` says so, and undone if not.
    fn unless_locked<T>(
        &mut self,
        w: &mut WriteView,
        keep: impl Fn(&Result<T>) -> bool,
        f: impl FnOnce(&mut Self, &mut WriteView) -> Result<T>,
    ) -> Result<Result<T>> {
        let before = self.n.version;
        w.track_reads();
        let sp = w.savepoint();
        let r = f(self, w);
        let reads = w.take_reads();
        let r = match storage_error_out(r) {
            Ok(r) => r,
            Err(e) => {
                w.rollback(sp);
                return Err(e);
            }
        };
        let written = w.written();
        let keys = reads
            .iter()
            .map(Vec::as_slice)
            .chain(written.iter().map(|(k, _)| &k[..]))
            .filter(|k| crate::cross::is_user(self.sys, k));
        if let Some(l) = crate::cross::first_lock(w, self.sys, keys, None)? {
            self.keep_if(w, sp, before, false);
            return Ok(Err(Error::Locked(l)));
        }
        self.keep_if(w, sp, before, keep(&r));
        Ok(r)
    }

    /// Keep what was written since savepoint `sp`, or undo it and the
    /// versions it took since `before`.
    fn keep_if(&mut self, w: &mut WriteView, sp: Savepoint, before: u64, keep: bool) {
        if keep {
            w.release(sp);
        } else {
            w.rollback(sp);
            self.n.version = before;
        }
    }
}

/// An operation's result, with a storage error taken out of it.
fn storage_error_out<T>(r: Result<T>) -> Result<Result<T>> {
    match r {
        Err(e) if fatal(&e) => Err(e),
        r => Ok(r),
    }
}

pub(super) fn reused() -> Error {
    Error::InvalidArgument("sequence number already used by another kind of request".into())
}
