//! Write pacing (R-LAT-4): admit writes no faster than the engine absorbs
//! them, slowing smoothly as its debt grows instead of stopping at a hard
//! limit.
//!
//! The pacer is deterministic: its answers depend only on the debts, times
//! and write sizes it has been given, so it runs the same under the
//! simulator. The caller owns the clock and the waiting: it asks how long a
//! write must wait, up to a limit, and waits. A write that would wait past
//! the limit is refused and reserves nothing, so refused writes never slow
//! the ones that follow.
//!
//! The admitted rate adapts as RocksDB's delayed writes do (E-0071): below
//! the soft limit writes are not paced at all. Past it, pacing starts a
//! little below the rate writes were arriving at; then every adjustment
//! period the rate falls while the debt grows and rises while it shrinks.
//!
//! Every connection shares one pacer, as every group shares the engine whose
//! debt it follows. No write ever waits for another in it (R-EXEC-1, E-0292):
//! a write reads the rate and takes its turn with atomic operations, and only
//! what changes the rate, about once per adjustment period while writes keep coming, is behind a lock,
//! which a write that finds it taken passes by.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, TryLockError};

/// How far behind storage is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Debt {
    /// How full the memtable being written is, in percent.
    pub active_percent: usize,
    /// Frozen memtables waiting for a flush, and the most allowed before a
    /// writer flushes one itself.
    pub frozen: usize,
    pub max_frozen: usize,
    /// Runs in level 0.
    pub l0_runs: usize,
    /// Log writes acknowledged but not yet fsynced, and the most allowed
    /// before the log writer stops (`--ack memory`, E-0188; both 0 when
    /// every acknowledged write is fsynced first).
    pub log_unsynced: usize,
    pub max_log_unsynced: usize,
}

/// Level-0 runs at which pacing starts: twice the most that level 0
/// gathers before a compaction, below the hard stall.
const L0_SLOW: usize = 2 * super::L0_RUNS;
/// How often the rate is adjusted.
const PERIOD_NS: u64 = 100_000_000;
/// The shortest stretch of writes whose rate pacing may start from.
const MIN_SAMPLE_NS: u64 = PERIOD_NS / 10;
/// Factors by which the rate falls while debt grows, and rises while it
/// shrinks.
const SLOWER: f64 = 0.8;
const FASTER: f64 = 1.25;
/// The rate pacing starts at, as a share of the rate writes arrived at.
const START: f64 = 0.8;
/// The admitted rate never falls below this, so writes always progress.
const MIN_RATE: f64 = (1 << 20) as f64;

impl Debt {
    /// 1.0 at the soft limit; more beyond it.
    pub fn pressure(&self) -> f64 {
        let l0 = self.l0_runs as f64 / L0_SLOW as f64;
        let frozen = self.frozen as f64 / self.max_frozen.max(1) as f64;
        // Pacing starts with the log half its bound behind the disk.
        let log = if self.max_log_unsynced == 0 {
            0.0
        } else {
            2.0 * self.log_unsynced as f64 / self.max_log_unsynced as f64
        };
        l0.max(frozen).max(log)
    }
}

#[derive(Debug, Default)]
pub struct Pacer {
    /// Bytes per second while pacing, as the bits of an `f64`; 0 when not.
    /// Changed only while holding `control`.
    rate: AtomicU64,
    /// When the next write may start, in nanoseconds.
    next: AtomicU64,
    /// Bytes admitted since `Control::window_start`.
    window_bytes: AtomicU64,
    /// When `control` next has something to do, if the debt stays on the
    /// same side of the soft limit.
    due: AtomicU64,
    /// Only ever tried, never waited for.
    control: Mutex<Control>,
}

/// What decides the rate.
#[derive(Debug, Default)]
struct Control {
    /// The pressure at the last adjustment, and when that was.
    pressure: f64,
    adjusted: u64,
    /// The rate writes were admitted at over the last full period, if one
    /// has been measured since the last idle gap.
    arrived: Option<f64>,
    window_start: u64,
}

impl Pacer {
    pub fn new() -> Pacer {
        Pacer::default()
    }

    /// The bytes per second being admitted, if pacing.
    pub fn rate(&self) -> Option<f64> {
        // Acquire: whoever sees that pacing started sees where `next` starts.
        match self.rate.load(Ordering::Acquire) {
            0 => None,
            bits => Some(f64::from_bits(bits)),
        }
    }

    /// Admit a write of `bytes` at time `now` (nanoseconds, from any fixed
    /// origin), given the engine's debt. Returns how many nanoseconds the
    /// write must wait before it goes ahead, or `None` if that would be more
    /// than `max_wait`: then the write is refused and nothing is reserved
    /// for it. Admitted writes are spaced in the order they are admitted.
    pub fn admit(&self, now: u64, bytes: u64, debt: Debt, max_wait: u64) -> Option<u64> {
        let pressure = debt.pressure();
        let behind = pressure >= 1.0;
        if behind != self.rate().is_some() || now >= self.due.load(Ordering::Relaxed) {
            match self.control.try_lock() {
                Ok(mut c) => self.adjust(&mut c, now, pressure),
                // Another write is at it: this one goes by the rate it finds.
                Err(TryLockError::WouldBlock) => {}
                // Invariant: no code panics while holding this lock.
                Err(TryLockError::Poisoned(_)) => panic!("pacer lock poisoned"),
            }
        }
        let wait = match self.rate() {
            Some(rate) if behind => self.take_turn(now, bytes, rate, max_wait)?,
            _ => 0,
        };
        self.window_bytes.fetch_add(bytes, Ordering::Relaxed);
        Some(wait)
    }

    /// Start or stop pacing, or change the rate, as the debt and the time
    /// ask for.
    fn adjust(&self, c: &mut Control, now: u64, pressure: f64) {
        let elapsed = now.saturating_sub(c.window_start);
        if elapsed >= PERIOD_NS {
            let bytes = self.window_bytes.swap(0, Ordering::Relaxed);
            // A window much longer than a period spans an idle gap, whose
            // average says nothing about the current rate.
            c.arrived = (elapsed < 2 * PERIOD_NS).then(|| bytes as f64 * 1e9 / elapsed as f64);
            c.window_start = now;
        }
        let rate = if pressure < 1.0 {
            None
        } else if let Some(r) = self.rate() {
            Some(if now.saturating_sub(c.adjusted) < PERIOD_NS {
                r
            } else {
                let factor = if pressure > c.pressure {
                    SLOWER
                } else if pressure < c.pressure {
                    FASTER
                } else {
                    1.0
                };
                c.adjusted = now;
                c.pressure = pressure;
                r * factor
            })
        } else {
            // Start below the measured rate. With none (just started, or
            // after a pause), use what this window has seen once it is long
            // enough to say; until then admit writes unpaced, as the
            // engine's hard limits still bound the debt.
            let so_far = now.saturating_sub(c.window_start);
            let seen = self.window_bytes.load(Ordering::Relaxed);
            let measured = c.arrived.or_else(|| {
                (so_far >= MIN_SAMPLE_NS && seen > 0).then(|| seen as f64 * 1e9 / so_far as f64)
            });
            measured.map(|arrived| {
                c.adjusted = now;
                c.pressure = pressure;
                self.next.store(now, Ordering::Relaxed);
                arrived * START
            })
        };
        let mut due = c.window_start.saturating_add(PERIOD_NS);
        if rate.is_some() {
            due = due.min(c.adjusted.saturating_add(PERIOD_NS));
        }
        self.due.store(due, Ordering::Relaxed);
        // Never 0, which means not pacing: the floor is above it.
        let bits = rate.map_or(0, |r| r.max(MIN_RATE).to_bits());
        self.rate.store(bits, Ordering::Release);
    }

    /// Reserve the next `bytes` at `rate`, unless their turn is more than
    /// `max_wait` away. Returns how long until it comes.
    fn take_turn(&self, now: u64, bytes: u64, rate: f64, max_wait: u64) -> Option<u64> {
        let cost = (bytes as f64 * 1e9 / rate) as u64;
        // One that fails means another write took its turn meanwhile.
        let taken = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                let start = next.max(now);
                (start - now <= max_wait).then(|| start.saturating_add(cost))
            });
        taken.ok().map(|next| next.saturating_sub(now))
    }

    /// How long a write arriving at `now` would wait, in nanoseconds: the
    /// retry hint for one refused (R-LAT-2).
    pub fn backlog(&self, now: u64) -> u64 {
        match self.rate() {
            Some(_) => self.next.load(Ordering::Relaxed).saturating_sub(now),
            None => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    /// A debt whose pressure is `eighths` / 8 (the tests were written when
    /// pacing started at 8 level-0 runs).
    fn debt(eighths: usize) -> Debt {
        Debt {
            frozen: 0,
            max_frozen: 4,
            l0_runs: eighths * L0_SLOW / 8,
            ..Debt::default()
        }
    }

    /// A refused write's hint is the wait it would have had.
    // spec: R-LAT-2, R-LAT-4
    #[test]
    fn a_refusal_knows_the_wait() {
        let p = Pacer::new();
        for i in 0..200 {
            p.admit(i * MS, 100_000, debt(4), 0);
        }
        let now = 200 * MS;
        let mut refused = None;
        for i in 0..10_000 {
            let t = now + i * 10_000;
            if p.admit(t, 100_000, debt(8), 5 * MS).is_none() {
                refused = Some(t);
                break;
            }
        }
        let t = refused.expect("a write was refused");
        let wait = p.backlog(t);
        assert!(wait > 5 * MS, "the hint {wait} ns exceeds the allowed wait");
        assert_eq!(p.backlog(t + wait), 0, "the backlog drains by then");
    }

    // spec: R-LAT-4
    #[test]
    fn no_pacing_below_the_soft_limit() {
        let p = Pacer::new();
        for i in 0..1000 {
            assert_eq!(p.admit(i * MS, 1 << 20, debt(7), 0), Some(0));
        }
        assert_eq!(p.rate(), None);
    }

    /// Past the soft limit, the rate starts below what was arriving, falls
    /// while debt grows, holds while it holds, rises as it shrinks, and
    /// pacing stops below the limit again.
    // spec: R-LAT-4
    #[test]
    fn the_rate_follows_the_debt() {
        let p = Pacer::new();
        // 100 MB/s arriving: 100 KB every millisecond.
        let mut t = 0;
        let mut step = |p: &Pacer, l0| {
            t += MS;
            p.admit(t, 100_000, debt(l0), u64::MAX).expect("no limit")
        };
        for _ in 0..300 {
            step(&p, 4);
        }
        step(&p, 8);
        let start = p.rate().expect("pacing");
        assert!((start - 80e6).abs() < 1e6, "{start}");
        for l0 in 9..12 {
            for _ in 0..100 {
                step(&p, l0);
            }
        }
        let lower = p.rate().unwrap();
        assert!(lower < start * 0.6, "{start} -> {lower}");
        for _ in 0..300 {
            step(&p, 11);
        }
        assert_eq!(p.rate(), Some(lower));
        for l0 in (8..11).rev() {
            for _ in 0..100 {
                step(&p, l0);
            }
        }
        assert!(p.rate().unwrap() > lower);
        step(&p, 7);
        assert_eq!(p.rate(), None);
    }

    /// While pacing, writes are spaced so that the bytes admitted match the
    /// rate, however fast they arrive.
    // spec: R-LAT-4
    #[test]
    fn writes_are_spaced_at_the_rate() {
        let p = Pacer::new();
        for i in 0..200 {
            p.admit(i * MS, 100_000, debt(4), 0);
        }
        let now = 200 * MS;
        let mut last = 0;
        for _ in 0..100 {
            last = p.admit(now, 100_000, debt(8), u64::MAX).expect("no limit");
        }
        let rate = p.rate().unwrap();
        let expected = (99.0 * 100_000.0 * 1e9 / rate) as u64;
        assert!(last.abs_diff(expected) < MS, "{last} vs {expected}");
    }

    /// The rate never falls below a floor, so writes keep going however
    /// long the debt grows.
    // spec: R-LAT-4
    #[test]
    fn the_rate_has_a_floor() {
        let p = Pacer::new();
        for i in 0..10_000u64 {
            p.admit(i * MS, 1000, debt(8 + i as usize / 100), u64::MAX);
        }
        assert_eq!(p.rate(), Some(MIN_RATE));
    }

    /// With `--ack memory`, a log whose fsyncs fall behind is debt: pacing
    /// starts with it half its bound behind, well before the log writer
    /// stops at the bound (E-0188).
    // spec: R-LAT-4
    #[test]
    fn a_log_behind_its_fsyncs_is_debt() {
        let lag = |n| Debt {
            max_frozen: 4,
            log_unsynced: n,
            max_log_unsynced: 1024,
            ..Debt::default()
        };
        assert_eq!(lag(0).pressure(), 0.0);
        assert_eq!(lag(512).pressure(), 1.0);
        assert_eq!(lag(1024).pressure(), 2.0);
        let p = Pacer::new();
        for i in 0..200 {
            p.admit(i * MS, 1000, lag(800), u64::MAX);
        }
        assert!(p.rate().is_some(), "a log behind its fsyncs paces writes");
        // Without the separate fsyncs there is no such debt.
        assert_eq!(
            Debt {
                max_frozen: 4,
                ..Debt::default()
            }
            .pressure(),
            0.0
        );
    }

    /// Frozen memtables at their limit count as debt too.
    // spec: R-LAT-4
    #[test]
    fn frozen_memtables_are_debt() {
        let d = Debt {
            frozen: 4,
            max_frozen: 4,
            l0_runs: 0,
            ..Debt::default()
        };
        assert_eq!(d.pressure(), 1.0);
        let p = Pacer::new();
        for i in 0..200 {
            p.admit(i * MS, 1000, d, u64::MAX);
        }
        assert!(p.rate().is_some());
    }

    /// A refused write reserves nothing: under overload, the writes that
    /// fit keep being admitted at the rate, however many are refused.
    // spec: R-LAT-4, R-LAT-2
    #[test]
    fn refused_writes_reserve_nothing() {
        let p = Pacer::new();
        for i in 0..200 {
            p.admit(i * MS, 100_000, debt(4), 0);
        }
        let now = 200 * MS;
        assert_eq!(p.admit(now, 100_000, debt(8), 0), Some(0));
        let rate = p.rate().unwrap();
        let gap = (100_000.0 * 1e9 / rate) as u64;
        // Ten times the rate arrives; each write may wait up to 5 gaps.
        let (mut admitted, mut refused) = (0u64, 0u64);
        let mut t = now;
        for _ in 0..10_000 {
            t += gap / 10;
            match p.admit(t, 100_000, debt(8), 5 * gap) {
                Some(w) => {
                    assert!(w <= 5 * gap);
                    admitted += 1;
                }
                None => refused += 1,
            }
        }
        // Over 1000 gaps, about 1000 writes fit (the rate may rise or fall
        // a little between adjustments; the debt here holds still).
        assert!((990..=1010).contains(&admitted), "{admitted} admitted");
        assert_eq!(admitted + refused, 10_000);
    }

    /// Starting past the soft limit (a restart with level-0 runs on disk)
    /// or after an idle gap does not drop the rate to the floor: pacing
    /// starts from the writes it sees.
    // spec: R-LAT-4
    #[test]
    fn a_cold_start_paces_from_what_arrives() {
        for start in [0, 10_000 * MS] {
            let p = Pacer::new();
            if start > 0 {
                // Busy, then idle for ten seconds.
                for i in 0..200 {
                    p.admit(i * MS, 100_000, debt(4), 0);
                }
            }
            // 100 MB/s arriving, already past the soft limit.
            for i in 0..50 {
                p.admit(start + i * MS, 100_000, debt(8), u64::MAX);
            }
            let r = p.rate().expect("pacing");
            assert!((60e6..=100e6).contains(&r), "start {start}: rate {r}");
        }
    }

    /// A write never waits for another in the pacer: while one adjusts the
    /// rate, however long it takes, others are admitted at the rate they
    /// find, and what they should have adjusted is caught up later.
    // spec: R-LAT-4, R-EXEC-1
    #[test]
    fn a_busy_adjustment_holds_nobody_up() {
        let p = Pacer::new();
        for i in 0..200 {
            p.admit(i * MS, 100_000, debt(4), 0);
        }
        {
            let _busy = p.control.lock().unwrap();
            assert_eq!(p.admit(200 * MS, 100_000, debt(8), 0), Some(0));
            assert_eq!(p.rate(), None, "nobody could start pacing");
        }
        assert_eq!(p.admit(200 * MS, 100_000, debt(8), 0), Some(0));
        let rate = p.rate().expect("pacing");
        {
            let _busy = p.control.lock().unwrap();
            // Overdue, and the debt grew: still the old rate, and spaced.
            let now = 400 * MS;
            assert_eq!(p.admit(now, 100_000, debt(9), 0), Some(0));
            let gap = p.admit(now, 100_000, debt(9), u64::MAX).unwrap();
            assert_eq!(gap, (100_000.0 * 1e9 / rate) as u64);
            // Below the limit nothing waits, even before pacing is stopped.
            assert_eq!(p.admit(now, 100_000, debt(7), 0), Some(0));
        }
        p.admit(401 * MS, 100_000, debt(9), u64::MAX);
        assert!(p.rate().unwrap() < rate);
        p.admit(402 * MS, 100_000, debt(7), 0);
        assert_eq!(p.rate(), None);
    }

    /// Writes admitted at once from several threads each get a turn of their
    /// own, none lost and none given twice, and refused ones take none.
    // spec: R-LAT-4, R-EXEC-1
    #[test]
    fn threads_share_the_rate_exactly() {
        const THREADS: u64 = 4;
        const EACH: u64 = 2000;
        let p = Pacer::new();
        for i in 0..200 {
            p.admit(i * MS, 100_000, debt(4), 0);
        }
        let now = 200 * MS;
        assert_eq!(p.admit(now, 1000, debt(8), 0), Some(0));
        let gap = (1000.0 * 1e9 / p.rate().unwrap()) as u64;
        // Turns for half of the writes.
        let most = THREADS * EACH / 2;
        let mut waits: Vec<u64> = std::thread::scope(|s| {
            let admit = || {
                (0..EACH)
                    .filter_map(|_| p.admit(now, 1000, debt(8), most * gap))
                    .collect::<Vec<_>>()
            };
            let threads: Vec<_> = (0..THREADS).map(|_| s.spawn(admit)).collect();
            let done = threads.into_iter().flat_map(|t| t.join().unwrap());
            done.collect()
        });
        waits.sort_unstable();
        let turns: Vec<u64> = (1..=most).map(|i| i * gap).collect();
        assert_eq!(waits, turns);
        assert_eq!(p.backlog(now), (most + 1) * gap);
    }
}
