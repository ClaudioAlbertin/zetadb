//! Strong reads of an ordered group away from its thread.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::SeqCst};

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
    /// The log index of the last entry that may have changed something.
    index: AtomicU64,
    /// Whether outcomes were left for the next tick to log since somebody last
    /// asked.
    untold: AtomicBool,
    /// How many transactions have a time and have not finished, by the
    /// records they name. Several records share a counter.
    busy: Box<[AtomicU32]>,
    /// Those of them that may change records they do not name.
    anywhere: AtomicU32,
    /// All of them.
    open: AtomicU32,
}

impl Default for Reads {
    fn default() -> Self {
        Reads {
            term: AtomicU64::new(0),
            clock: AtomicU64::new(0),
            reserved: AtomicU64::new(0),
            index: AtomicU64::new(0),
            untold: AtomicBool::new(false),
            busy: (0..COUNTERS).map(|_| AtomicU32::new(0)).collect(),
            anywhere: AtomicU32::new(0),
            open: AtomicU32::new(0),
        }
    }
}

impl Reads {
    /// A timestamp as of which the engine has everything about these
    /// records that a client can know of, or about all records. `None` if that
    /// takes the group's thread to say. The caller makes sure that this replica
    /// led during the call, as for every strong read (R-CONS-1).
    /// `records`: the [`super::key`] of each. Which record a key of an index
    /// belongs to may be up to any other, so those take all.
    pub fn read_at(&self, now_ms: u64, records: Option<&[u64]>) -> Option<u64> {
        let term = self.term.load(SeqCst);
        if term.is_multiple_of(2) {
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
        let clear = match records {
            Some(all) => free(&self.anywhere) && all.iter().all(|k| free(self.counter(*k))),
            None => free(&self.open),
        };
        // The counts of one that leads no more mean nothing.
        (clear && self.term.load(SeqCst) == term).then_some(ts)
    }

    /// The same for what has these names.
    pub fn read_named(&self, now_ms: u64, names: &Names) -> Option<u64> {
        let records = names.iter().all(|n| n.index.is_none());
        let keys = records.then(|| keys(names));
        self.read_at(now_ms, keys.as_deref())
    }

    fn counter(&self, key: u64) -> &AtomicU32 {
        &self.busy[key as usize % COUNTERS]
    }

    /// Above every timestamp given out, logged, heard of or read at.
    pub fn clock(&self) -> u64 {
        self.clock.load(SeqCst)
    }

    /// What another replica has to apply to have all that a read may see: ask
    /// once the read has its timestamp.
    pub fn index(&self) -> u64 {
        self.index.load(SeqCst)
    }

    /// Whether other replicas may have to wait for outcomes that this one has
    /// not logged yet: call [`super::Group::tell`] then. True once for each time
    /// that some are left.
    pub fn untold(&self) -> bool {
        self.untold.load(SeqCst) && self.untold.swap(false, SeqCst)
    }

    pub(super) fn leave_untold(&self) {
        self.untold.store(true, SeqCst);
    }

    /// Call before the entry at `index` changes anything.
    pub(crate) fn reach(&self, index: u64) {
        self.index.fetch_max(index, SeqCst);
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
        self.reserved.store(ts, SeqCst);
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
        let anywhere = named.unique;
        reads.open.fetch_add(1, SeqCst);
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
        reads.open.fetch_sub(1, SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::super::Name;
    use super::*;
    use zeta_core::tuple;

    /// Requests read while the group's thread gives out times and runs
    /// transactions: whatever has a place at or below a read's timestamp has
    /// run by then.
    // spec: R-CONS-1
    #[test]
    fn a_read_on_another_thread_misses_nothing() {
        const ALL: u64 = 100_000;
        let names: Names = [Name {
            keyspace: "k".into(),
            index: None,
            key: tuple![1u64],
        }]
        .into();
        let named = Named {
            keys: keys(&names).into(),
            unique: false,
            exists: false,
        };
        let reads = Arc::new(Reads::default());
        reads.reserve(u64::MAX);
        reads.lead();
        let ran = AtomicU64::new(0);
        let (places, seen) = std::thread::scope(|s| {
            let readers: Vec<_> = (0..4)
                .map(|i| {
                    // Some read this record, some all.
                    let keys = (i % 2 == 0).then_some(&*named.keys);
                    let (reads, ran) = (&reads, &ran);
                    s.spawn(move || {
                        let mut seen = Vec::new();
                        while ran.load(SeqCst) < ALL {
                            if let Some(ts) = reads.read_at(0, keys) {
                                seen.push((ts, ran.load(SeqCst)));
                            }
                        }
                        seen
                    })
                })
                .collect();
            let mut places = Vec::new();
            // Long enough for reads to meet every moment of it.
            let pause = |n: u64| (0..n % 200).for_each(|_| std::hint::spin_loop());
            for i in 0..ALL {
                let busy = Busy::new(&reads, &named);
                places.push(reads.tick(|now| Some(now + 1)).unwrap());
                pause(i * 7);
                ran.fetch_add(1, SeqCst);
                drop(busy);
                pause(i * 13);
            }
            let seen: Vec<_> = readers
                .into_iter()
                .flat_map(|r| r.join().unwrap())
                .collect();
            (places, seen)
        });
        assert!(!seen.is_empty());
        for (ts, ran) in seen {
            let next = places.get(ran as usize);
            assert!(next.is_none_or(|p| *p > ts), "{ts} misses {next:?}");
        }
    }
}
