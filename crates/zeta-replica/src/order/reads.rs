//! Strong reads of an ordered group away from its thread.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::SeqCst};

use zeta_core::hlc;

use super::{Named, Names, line::keys};

/// Enough for the records of all transactions that may wait to share few.
const COUNTERS: usize = 1 << 18;

/// What a request needs to know to read without asking the group's thread.
/// It follows [`super::Group::read_at`] and [`super::Group::readable`]: take
/// a timestamp at or below which nothing gets a place any more, and see
/// that nothing with an earlier one is on its way to these records.
pub struct Reads {
    /// Odd while this replica leads. It changes with every start and end.
    term: AtomicU64,
    /// Above every time given out, logged, heard of or read at.
    clock: AtomicU64,
    /// The log lets a leader give out times up to this one, so a later
    /// leader begins above it.
    reserved: AtomicU64,
    /// How many transactions have a time and have not finished, by the
    /// records they name. Several records share a counter.
    busy: Box<[AtomicU32]>,
    /// Those that may change records they do not name.
    anywhere: AtomicU32,
}

impl Default for Reads {
    fn default() -> Self {
        Reads {
            term: AtomicU64::new(0),
            clock: AtomicU64::new(0),
            reserved: AtomicU64::new(0),
            busy: (0..COUNTERS).map(|_| AtomicU32::new(0)).collect(),
            anywhere: AtomicU32::new(0),
        }
    }
}

impl Reads {
    /// A timestamp as of which the engine has everything about these
    /// records that a client can know of. `None` if that takes the group's
    /// thread to say. The caller makes sure that this replica led during the
    /// call, as for every strong read (R-CONS-1).
    pub fn read_at(&self, now_ms: u64, names: &Names) -> Option<u64> {
        let term = self.term.load(SeqCst);
        if term.is_multiple_of(2) || names.iter().any(|n| n.index.is_some()) {
            return None;
        }
        let now = hlc::from_millis(now_ms);
        let ts = (self.clock.load(SeqCst) + 1).max(now);
        // Checked before the clock moves, which would do no good then.
        if ts > self.reserved.load(SeqCst) {
            return None;
        }
        // From here on, whoever is not counted yet gets a later place.
        self.clock.fetch_max(ts, SeqCst);
        let free = |n: &AtomicU32| n.load(SeqCst) == 0;
        let all = keys(names);
        let clear = free(&self.anywhere) && all.iter().all(|k| free(self.counter(*k)));
        // The counts of one that leads no more mean nothing.
        (clear && self.term.load(SeqCst) == term).then_some(ts)
    }

    fn counter(&self, key: u64) -> &AtomicU32 {
        &self.busy[key as usize % COUNTERS]
    }

    pub(super) fn clock(&self) -> u64 {
        self.clock.load(SeqCst)
    }

    pub(super) fn raise(&self, ts: u64) {
        self.clock.fetch_max(ts, SeqCst);
    }

    /// Move the clock to what `next` makes of it, if it gives a time.
    pub(super) fn tick(&self, next: impl Fn(u64) -> Option<u64>) -> Option<u64> {
        let mut now = self.clock();
        loop {
            let to = next(now)?;
            match self.clock.compare_exchange_weak(now, to, SeqCst, SeqCst) {
                Ok(_) => return Some(to),
                Err(moved) => now = moved,
            }
        }
    }

    pub(super) fn reserve(&self, ts: u64) {
        self.reserved.fetch_max(ts, SeqCst);
    }

    /// Everything that has not finished is counted.
    pub(super) fn lead(&self) {
        assert!(!self.leads(), "it leads already");
        self.term.fetch_add(1, SeqCst);
    }

    /// Call before any [`Busy`] goes that has not finished.
    pub(super) fn follow(&self) {
        if self.leads() {
            self.term.fetch_add(1, SeqCst);
        }
    }

    fn leads(&self) -> bool {
        !self.term.load(SeqCst).is_multiple_of(2)
    }
}

/// While this exists, no read passes the transaction it stands for. Make it
/// before the transaction gets its time, and drop it after the engine has
/// what it did.
#[derive(Default)]
pub(super) struct Busy(Option<(Arc<Reads>, Arc<[u64]>, bool)>);

impl Busy {
    pub fn new(reads: &Arc<Reads>, named: &Named) -> Busy {
        let anywhere = named.unique.is_some();
        for k in named.keys.iter() {
            reads.counter(*k).fetch_add(1, SeqCst);
        }
        reads.anywhere.fetch_add(anywhere.into(), SeqCst);
        Busy(Some((reads.clone(), named.keys.clone(), anywhere)))
    }
}

/// A copy is of a queue that nobody reads from.
impl Clone for Busy {
    fn clone(&self) -> Self {
        Busy(None)
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        let Some((reads, keys, anywhere)) = self.0.take() else {
            return;
        };
        for k in keys.iter() {
            reads.counter(*k).fetch_sub(1, SeqCst);
        }
        reads.anywhere.fetch_sub(anywhere.into(), SeqCst);
    }
}
