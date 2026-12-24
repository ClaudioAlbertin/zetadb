//! Hybrid logical clocks (R-TXN-7, R-TXN-10).
//!
//! A timestamp is a `u64`: wall-clock milliseconds in the high 48 bits and a
//! logical counter in the low 16. A node keeps one clock for all its ranges.
//! Its physical time is read through a function the caller supplies (the
//! server the system clock, the simulator its own), so the clock is as
//! deterministic as that function (R-EXEC-3).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Bits of a timestamp that count logical ticks.
pub const LOGICAL_BITS: u32 = 16;

/// How far ahead of this node's physical clock a timestamp from another
/// node may be (R-TXN-7): further ahead, it is refused, so that one bad
/// clock cannot drag the cluster's clocks forward.
pub const MAX_CLOCK_JUMP_MS: u64 = 500;

/// The timestamp at the start of wall-clock millisecond `ms`, or the last
/// there is.
pub fn from_millis(ms: u64) -> u64 {
    ms.min(u64::MAX >> LOGICAL_BITS) << LOGICAL_BITS
}

/// The wall-clock millisecond of timestamp `ts`.
pub fn millis(ts: u64) -> u64 {
    ts >> LOGICAL_BITS
}

/// A source of wall-clock milliseconds.
pub type Physical = Arc<dyn Fn() -> u64 + Send + Sync>;

/// A node's hybrid logical clock. Shared by reference between its ranges.
pub struct Hlc {
    last: AtomicU64,
    physical: Physical,
}

impl std::fmt::Debug for Hlc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Hlc({})", self.last.load(Ordering::Relaxed))
    }
}

impl Hlc {
    pub fn new(physical: Physical) -> Hlc {
        Hlc {
            last: AtomicU64::new(0),
            physical,
        }
    }

    /// A clock for tests and single uses: physical time always 0, so its
    /// timestamps only count.
    pub fn logical() -> Hlc {
        Hlc::new(Arc::new(|| 0))
    }

    /// A new timestamp, above every one this clock gave or observed.
    pub fn now(&self) -> u64 {
        let wall = from_millis((self.physical)());
        let mut last = self.last.load(Ordering::Relaxed);
        loop {
            // Saturating: a clock driven to the end stays there rather
            // than wrap below every timestamp it gave.
            let next = wall.max(last.saturating_add(1));
            match self
                .last
                .compare_exchange_weak(last, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => return next,
                Err(seen) => last = seen,
            }
        }
    }

    /// The physical clock now, as a timestamp with no logical part.
    pub fn wall(&self) -> u64 {
        from_millis((self.physical)())
    }

    /// The latest timestamp given or observed, without advancing.
    pub fn peek(&self) -> u64 {
        self.last.load(Ordering::Acquire)
    }

    /// Move the clock up to `ts`, a timestamp this node must not give out
    /// again (a commit it applied).
    pub fn observe(&self, ts: u64) {
        self.last.fetch_max(ts, Ordering::AcqRel);
    }

    /// Observe a timestamp another node sent, unless it is more than
    /// [`MAX_CLOCK_JUMP_MS`] ahead of this node's physical clock: then it
    /// is refused, and the caller drops the message (R-TXN-7).
    pub fn receive(&self, ts: u64) -> Result<(), u64> {
        let limit = from_millis((self.physical)() + MAX_CLOCK_JUMP_MS);
        if ts > limit {
            return Err(millis(ts).saturating_sub(millis(limit) - MAX_CLOCK_JUMP_MS));
        }
        self.observe(ts);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    fn clock() -> (Arc<AtomicU64>, Hlc) {
        let wall = Arc::new(AtomicU64::new(1_000));
        let w = wall.clone();
        (wall, Hlc::new(Arc::new(move || w.load(Ordering::Relaxed))))
    }

    // spec: R-TXN-7, R-TXN-10
    #[test]
    fn timestamps_increase_and_follow_the_wall_clock() {
        let (wall, h) = clock();
        let a = h.now();
        assert_eq!(a, from_millis(1_000));
        let b = h.now();
        assert_eq!(b, a + 1, "same millisecond: the logical part counts");
        wall.store(1_005, Ordering::Relaxed);
        assert_eq!(h.now(), from_millis(1_005));
        // The wall clock steps back: timestamps still increase.
        wall.store(900, Ordering::Relaxed);
        assert_eq!(h.now(), from_millis(1_005) + 1);
    }

    // spec: R-TXN-7
    #[test]
    fn a_timestamp_too_far_ahead_is_refused() {
        let (_, h) = clock();
        assert!(h.receive(from_millis(1_400)).is_ok());
        assert_eq!(h.peek(), from_millis(1_400));
        assert!(
            h.now() > from_millis(1_400),
            "observed: later ones are above"
        );
        assert_eq!(h.receive(from_millis(1_600)), Err(600));
        assert!(h.peek() < from_millis(1_600), "refused: not observed");
    }
}
