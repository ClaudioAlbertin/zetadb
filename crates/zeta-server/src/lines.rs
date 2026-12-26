//! The lines that requests wait in at a range's leader, one for each key
//! that a transaction across ranges holds locked (R-TXN-6). When it lets
//! go, the first in line goes next, and the others wait behind that one.
//!
//! A line only saves tries that would meet the lock. The lock itself is in
//! the range's state, and each prepare checks it there, so a line may be
//! wrong, as after a leader change or when a newcomer was faster. Nobody
//! waits in one for long, and each place belongs to a request that the node
//! has in hand.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;

use tokio::sync::oneshot;
use zeta_core::{HeldLock, Holder};

/// Where a transaction stands in line, the lesser first. One that holds locks
/// elsewhere goes before those that hold none, as others may wait for it.
/// Among these the youngest goes first, so each waits only for younger ones,
/// and no two for each other (wait-die).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Place {
    /// It may hold locks elsewhere.
    Holding(Reverse<Holder>),
    /// It holds none: the oldest goes first.
    Idle(Holder),
}

impl Place {
    fn holder(self) -> Holder {
        match self {
            Place::Holding(Reverse(h)) | Place::Idle(h) => h,
        }
    }
}

/// A storage key of a range.
type Key = (u32, Vec<u8>);

#[derive(Default)]
pub(crate) struct Lines(Mutex<Inner>);

#[derive(Default)]
struct Inner {
    /// Never empty ones.
    lines: HashMap<Key, Line>,
    /// The lines behind each transaction, by range.
    behind: HashMap<(u32, u128), Vec<Vec<u8>>>,
    /// Transactions whose locks are about to go, by range.
    going: HashSet<(u32, u128)>,
    /// Tells waiters apart, as a request may come twice.
    tickets: u64,
}

struct Line {
    /// Whom it waits for: the lock's holder, or who is next.
    ahead: Holder,
    waiting: BTreeMap<(Place, u64), oneshot::Sender<()>>,
}

/// A place in line, given up when dropped.
pub(crate) struct Waiter<'a> {
    lines: &'a Lines,
    key: Key,
    place: (Place, u64),
    turn: oneshot::Receiver<()>,
}

/// A transaction that others may come to wait for in a range. When dropped,
/// it holds nothing there, and they go on.
pub(crate) struct Ahead<'a>(&'a Lines, (u32, u128));

/// While it exists, a transaction is about to let go of its locks.
pub(crate) struct Going<'a>(&'a Lines, (u32, u128));

impl Lines {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // Invariant: no code panics while holding this lock.
        self.0.lock().expect("lines lock poisoned")
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        let inner = self.lock();
        inner.lines.is_empty() && inner.behind.is_empty() && inner.going.is_empty()
    }

    /// Wait in `range` for `lock`.
    pub(crate) fn join(&self, range: u32, lock: &HeldLock, place: Place) -> Waiter<'_> {
        let (tx, turn) = oneshot::channel();
        let key = (range, lock.key.clone());
        let mut inner = self.lock();
        inner.tickets += 1;
        let place = (place, inner.tickets);
        let going = inner.going.contains(&(range, lock.holder.id));
        let line = inner.lines.entry(key.clone()).or_insert_with(|| Line {
            ahead: lock.holder,
            waiting: BTreeMap::new(),
        });
        let new = line.waiting.is_empty();
        let before = line.ahead;
        // A newcomer may have taken the lock before who was next.
        if !going {
            line.ahead = lock.holder;
        }
        let ahead = line.ahead;
        // Those that have to give way to it look again.
        while let Some(first) = line.waiting.first_entry()
            && matches!(first.key().0, Place::Holding(Reverse(h)) if ahead < h)
        {
            let _ = first.remove().send(());
        }
        line.waiting.insert(place, tx);
        if new || before != ahead {
            inner.leave(range, before.id, &key.1);
            inner.follow(range, ahead.id, key.1.clone());
        }
        drop(inner);
        Waiter {
            lines: self,
            key,
            place,
            turn,
        }
    }

    /// Whom transaction `me` has to wait for because of `lock`. If its holder
    /// is about to let go, that is who is next, if anyone.
    pub(crate) fn whom_to_wait_for(&self, range: u32, lock: &HeldLock, me: u128) -> Option<Holder> {
        let inner = self.lock();
        if !inner.going.contains(&(range, lock.holder.id)) {
            return Some(lock.holder);
        }
        let ahead = inner.lines.get(&(range, lock.key.clone()))?.ahead;
        (ahead.id != me).then_some(ahead)
    }

    /// Transaction `id` holds nothing in `range` any more: the first in each
    /// line behind it goes on.
    pub(crate) fn release(&self, range: u32, id: u128) {
        self.lock().release(range, id);
    }

    /// Have those behind transaction `id` in `range` go on when it has ended
    /// there without a lock.
    pub(crate) fn ahead(&self, range: u32, id: u128) -> Ahead<'_> {
        Ahead(self, (range, id))
    }

    /// The entry that releases the locks of `id` in `range` is on its way to
    /// the log, so whatever goes there after it does not meet them.
    pub(crate) fn go(&self, range: u32, id: u128) -> Going<'_> {
        let mut inner = self.lock();
        inner.going.insert((range, id));
        inner.release(range, id);
        Going(self, (range, id))
    }
}

impl Ahead<'_> {
    /// It holds locks now, or soon will.
    pub(crate) fn stay(self) {
        std::mem::forget(self);
    }
}

impl Drop for Ahead<'_> {
    fn drop(&mut self) {
        self.0.release(self.1.0, self.1.1);
    }
}

impl Drop for Going<'_> {
    fn drop(&mut self) {
        let mut inner = self.0.lock();
        inner.going.remove(&self.1);
        // Who joined since.
        inner.release(self.1.0, self.1.1);
    }
}

impl Inner {
    fn release(&mut self, range: u32, id: u128) {
        for key in self.behind.remove(&(range, id)).unwrap_or_default() {
            let key = (range, key);
            let Some(line) = self.lines.get_mut(&key) else {
                continue;
            };
            let Some(((next, _), turn)) = line.waiting.pop_first() else {
                continue;
            };
            let _ = turn.send(());
            line.ahead = next.holder();
            if line.waiting.is_empty() {
                self.lines.remove(&key);
            } else {
                self.follow(range, next.holder().id, key.1);
            }
        }
    }

    fn follow(&mut self, range: u32, id: u128, key: Vec<u8>) {
        self.behind.entry((range, id)).or_default().push(key);
    }

    fn leave(&mut self, range: u32, id: u128, key: &[u8]) {
        if let Some(keys) = self.behind.get_mut(&(range, id)) {
            keys.retain(|k| k != key);
            if keys.is_empty() {
                self.behind.remove(&(range, id));
            }
        }
    }
}

impl Waiter<'_> {
    pub(crate) async fn turn(&mut self) {
        let _ = (&mut self.turn).await;
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        let mut inner = self.lines.lock();
        let Some(line) = inner.lines.get_mut(&self.key) else {
            return;
        };
        line.waiting.remove(&self.place);
        if line.waiting.is_empty() {
            let ahead = line.ahead.id;
            inner.lines.remove(&self.key);
            inner.leave(self.key.0, ahead, &self.key.1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_next(w: &mut Waiter) -> bool {
        w.turn.try_recv().is_ok()
    }

    /// Transaction `id`, as old as its id says.
    fn txn(id: u128) -> Holder {
        Holder {
            age: id as u64,
            id,
            anchor: 0,
        }
    }

    fn lock(key: &str, id: u128) -> HeldLock {
        HeldLock {
            key: key.into(),
            holder: txn(id),
        }
    }

    fn idle(id: u128) -> Place {
        Place::Idle(txn(id))
    }

    fn holding(id: u128) -> Place {
        Place::Holding(Reverse(txn(id)))
    }

    /// The oldest in line goes next, whoever came first, and the others wait
    /// behind it. Lines of other keys and other ranges do not move.
    // spec: R-TXN-6
    #[test]
    fn the_oldest_in_line_goes_next() {
        let lines = Lines::default();
        let mut young = lines.join(1, &lock("k", 9), idle(3));
        let mut old = lines.join(1, &lock("k", 9), idle(1));
        let mut middle = lines.join(1, &lock("k", 9), idle(2));
        let mut other_key = lines.join(1, &lock("l", 8), idle(4));
        let mut other_range = lines.join(2, &lock("k", 9), idle(5));

        lines.release(1, 9);
        assert!(is_next(&mut old));
        assert!(!is_next(&mut young) && !is_next(&mut middle));
        assert!(!is_next(&mut other_key) && !is_next(&mut other_range));

        // Who has left is not next.
        drop((old, middle));
        lines.release(1, 9);
        assert!(!is_next(&mut young), "it waits behind the oldest now");
        drop(lines.ahead(1, 1));
        assert!(is_next(&mut young));
        drop((young, other_key, other_range));
        assert!(lines.is_empty());
    }

    /// Whoever may hold locks elsewhere goes before those who hold none, and
    /// only ever waits for younger ones, so there is no circle.
    // spec: R-TXN-6
    #[test]
    fn who_holds_locks_goes_first_and_waits_only_for_younger_ones() {
        let lines = Lines::default();
        let mut idler = lines.join(1, &lock("k", 9), idle(1));
        let mut older = lines.join(1, &lock("k", 9), holding(2));
        let mut younger = lines.join(1, &lock("k", 9), holding(5));
        lines.release(1, 9);
        assert!(is_next(&mut younger));
        lines.release(1, 5);
        assert!(is_next(&mut older) && !is_next(&mut idler));
        lines.release(1, 2);
        assert!(is_next(&mut idler));
        drop((idler, older, younger));

        // An older newcomer took the lock: who may hold some gives way.
        let mut waits = lines.join(1, &lock("k", 9), holding(5));
        let mut idler = lines.join(1, &lock("k", 3), idle(4));
        assert!(is_next(&mut waits) && !is_next(&mut idler));
        drop((waits, idler));
        assert!(lines.is_empty());
    }

    /// A line follows a newcomer that took the lock before who was next.
    // spec: R-TXN-6
    #[test]
    fn a_line_follows_the_lock() {
        let lines = Lines::default();
        let mut w = lines.join(1, &lock("k", 7), idle(1));
        let mut x = lines.join(1, &lock("k", 9), idle(2));
        lines.release(1, 7);
        assert!(!is_next(&mut w));
        lines.release(1, 9);
        assert!(is_next(&mut w) && !is_next(&mut x));
        // The same request twice: each has its own place.
        let again = lines.join(1, &lock("k", 1), idle(2));
        drop(again);
        lines.release(1, 1);
        assert!(is_next(&mut x));
        drop((w, x));
        assert!(lines.is_empty());
    }

    /// Once its holder is on its way out, a lock stops only those who are
    /// not next, and they wait for who is.
    // spec: R-TXN-6
    #[test]
    fn who_is_next_goes_before_the_lock_is_gone() {
        let lines = Lines::default();
        let whom = |me| {
            let ahead = lines.whom_to_wait_for(1, &lock("k", 7), me);
            ahead.map(|h| h.id)
        };
        assert_eq!(whom(1), Some(7));
        let mut w = lines.join(1, &lock("k", 7), idle(1));
        let mut x = lines.join(1, &lock("k", 7), idle(2));
        let going = lines.go(1, 7);
        assert!(is_next(&mut w) && !is_next(&mut x));
        assert_eq!((whom(1), whom(2), whom(3)), (None, Some(1), Some(1)));
        // Who joins now waits behind who is next, not behind the holder.
        let mut y = lines.join(1, &lock("k", 7), idle(4));
        lines.release(1, 1);
        assert!(is_next(&mut x) && !is_next(&mut y));
        lines.release(1, 2);
        assert!(is_next(&mut y));
        drop(y);
        drop(x);
        assert_eq!(whom(3), None, "nobody waits");
        let mut late = lines.join(1, &lock("k", 7), idle(3));
        assert!(!is_next(&mut late));
        drop(going);
        assert!(is_next(&mut late));
        assert_eq!(whom(1), Some(7));
        drop((w, late));
        assert!(lines.is_empty());
    }
}
