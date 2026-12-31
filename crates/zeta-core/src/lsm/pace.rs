//! Write pacing (R-LAT-4): admit writes no faster than the engine absorbs
//! them, slowing smoothly as its debt grows instead of stopping at a hard
//! limit.
//!
//! The pacer is deterministic: its answers depend only on the debts, times
//! and write sizes it has been given, so it runs the same under the
//! simulator. The caller owns the clock and the waiting.
//!
//! While storage is behind, writes go ahead at the rate of the last ten
//! seconds, times what is left before the hard limit over what is used of it.
//! So a small debt hardly holds anybody back, a debt half way to the limit
//! keeps the rate as it is, and one near it lets hardly anything through
//! (E-0345). What storage can absorb need not be known: it is the rate at which
//! the debt stays where it is.
//!
//! Writes stand in line by their bytes, not by times: a write's [`Turn`] comes
//! when all bytes before it have gone ahead, and how fast that is follows the debt
//! while it waits. So the writes in line slow down too when storage falls further
//! behind, and none waits on once it has caught up. A write that would wait
//! too long is refused and takes no place, so refused writes never slow the
//! ones that follow.
//!
//! Every connection shares one pacer, as every group shares the engine whose
//! debt it follows. No write ever waits for another in it (R-EXEC-1, E-0292):
//! a write reads the recent rate and takes its turn with atomic operations, and
//! only measuring that rate, about once in [`PERIOD_NS`] while writes keep
//! coming, is behind a lock, which a write that finds it taken passes by.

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

/// How often the rate of the writes is measured, and a write in line should ask
/// again whether its turn has come.
pub const PERIOD_NS: u64 = 100_000_000;
/// The time that the recent rate is an average over: longer than most merges,
/// so that the rate does not follow each of them.
const RECENT_NS: f64 = 10e9;
/// How far ahead of the rate writes may go, so that those which come together
/// do not wait for each other while there is room for all of them.
const AHEAD_NS: f64 = PERIOD_NS as f64;
/// The admitted rate never falls below this, so writes always progress.
const MIN_RATE: f64 = (1 << 20) as f64;

/// How far `used` is from `start`, where storage is behind, to `limit`, where
/// writes stop.
fn part(used: f64, start: f64, limit: f64) -> f64 {
    ((used - start) / (limit - start)).max(0.0)
}

impl Debt {
    /// 0 while storage keeps up, 1 at the hard limit where writes stop.
    pub fn pressure(&self) -> f64 {
        // Counted in memtables, the one being written by how full it is, so that the
        // pressure rises evenly instead of by a whole memtable at once.
        let memtables = self.frozen as f64 + self.active_percent.min(100) as f64 / 100.0;
        // One is always being written. The limit is one more than may be frozen.
        let frozen = part(memtables, 1.0, self.max_frozen.max(1) as f64 + 1.0);
        // Each memtable becomes a run. Behind is what calls for a compaction.
        let l0 = part(
            self.l0_runs as f64 + memtables,
            super::L0_RUNS as f64,
            super::L0_STALL as f64,
        );
        // With the log more than half its bound behind the disk.
        let log = match self.max_log_unsynced as f64 {
            0.0 => 0.0,
            max => part(self.log_unsynced as f64, max / 2.0, max),
        };
        l0.max(frozen).max(log)
    }
}

#[derive(Debug, Default)]
pub struct Pacer {
    /// The recent rate in bytes per second, as the bits of an `f64`; 0 until
    /// measured. Changed only while holding `measured`.
    recent: AtomicU64,
    /// The bytes that have taken a place in line so far, how many of them may
    /// have gone ahead by now, and until when that is counted, in nanoseconds.
    taken: AtomicU64,
    gone: AtomicU64,
    counted: AtomicU64,
    /// Bytes admitted since the last measurement, and when the next is due.
    bytes: AtomicU64,
    due: AtomicU64,
    /// Only ever tried, never waited for.
    measured: Mutex<Average>,
}

/// An average over about [`RECENT_NS`], or over all time while that is less.
#[derive(Debug, Default)]
struct Average {
    /// When it was last added to, once it was.
    at: Option<u64>,
    sum: f64,
    weight: f64,
}

/// A write's place in line.
#[derive(Debug)]
pub struct Turn {
    /// The bytes before it, of all that ever stood in line.
    place: u64,
    bytes: u64,
}

impl Pacer {
    pub fn new() -> Pacer {
        Pacer::default()
    }

    /// Admit a write of `bytes` at time `now` (nanoseconds, from any fixed
    /// origin), given the engine's debt. It goes ahead at once, or takes a
    /// place in line. If it would wait there for more than `max_wait`, as far as
    /// can be told, it is refused with that time.
    pub fn admit(
        &self,
        now: u64,
        bytes: u64,
        debt: Debt,
        max_wait: u64,
    ) -> Result<Option<Turn>, u64> {
        if now >= self.due.load(Ordering::Relaxed) {
            match self.measured.try_lock() {
                Ok(mut avg) => self.measure(&mut avg, now),
                // Another write is at it: this one goes by the rate it finds.
                Err(TryLockError::WouldBlock) => {}
                // Invariant: no code panics while holding this lock.
                Err(TryLockError::Poisoned(_)) => panic!("pacer lock poisoned"),
            }
        }
        let mut turn = None;
        if let Some(rate) = self.move_up(now, debt) {
            // One that fails means another write took its place meanwhile.
            let place = self
                .taken
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |taken| {
                    (self.until(taken, rate) <= max_wait).then_some(taken + bytes)
                })
                .map_err(|taken| self.until(taken, rate))?;
            turn = (self.until(place, rate) > 0).then_some(Turn { place, bytes });
        }
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        Ok(turn)
    }

    /// How long until this turn comes if the debt stays as it is now, in
    /// nanoseconds; 0 once it has.
    pub fn wait(&self, now: u64, turn: &Turn, debt: Debt) -> u64 {
        let rate = self.move_up(now, debt);
        rate.map_or(0, |rate| self.until(turn.place, rate))
    }

    /// Leave the line. The others move up by as much, also those before it, who
    /// have less time to wait then. Its bytes count for no rate.
    pub fn give_up(&self, turn: Turn) {
        self.gone.fetch_add(turn.bytes, Ordering::Relaxed);
        let less = |bytes: u64| bytes.saturating_sub(turn.bytes);
        self.bytes
            .update(Ordering::Relaxed, Ordering::Relaxed, less);
    }

    /// The bytes per second to let through at `debt`, unless there is no need
    /// to hold writes back or no rate to go by yet.
    fn rate(&self, debt: Debt) -> Option<f64> {
        let used = debt.pressure();
        let recent = f64::from_bits(self.recent.load(Ordering::Relaxed));
        (used > 0.0 && recent > 0.0).then(|| (recent * (1.0 - used) / used).max(MIN_RATE))
    }

    /// Let through what may go ahead by `now`, and return the rate, if any.
    fn move_up(&self, now: u64, debt: Debt) -> Option<f64> {
        let Some(rate) = self.rate(debt) else {
            let all = self.taken.load(Ordering::Relaxed);
            self.gone.fetch_max(all, Ordering::Relaxed);
            return None;
        };
        // What nobody took is kept for those who come together, but no more than
        // for a short time at the present rate, however fast it was before.
        let most = (rate * AHEAD_NS / 1e9) as u64;
        let since = self.counted.load(Ordering::Relaxed);
        let bytes = (now.saturating_sub(since) as f64 * rate / 1e9) as u64;
        if bytes == 0 {
            return Some(rate);
        }
        // Only the time of whole bytes is over, or many short times would add up to
        // less than they are.
        let until = match bytes < most {
            true => since + (bytes as f64 * 1e9 / rate) as u64,
            false => now,
        };
        // Whoever moves the time on also counts its bytes, so none count twice.
        let counted =
            self.counted
                .compare_exchange(since, until, Ordering::Relaxed, Ordering::Relaxed);
        if counted.is_ok() {
            let end = self.taken.load(Ordering::Relaxed) + most;
            let go = |gone: u64| (gone + bytes.min(most)).min(end);
            self.gone.update(Ordering::Relaxed, Ordering::Relaxed, go);
        }
        Some(rate)
    }

    /// How long until the bytes before `place` have gone ahead at `rate`.
    fn until(&self, place: u64, rate: f64) -> u64 {
        let before = place.saturating_sub(self.gone.load(Ordering::Relaxed));
        (before as f64 * 1e9 / rate).ceil() as u64
    }

    /// Bring the recent rate up to `now`.
    fn measure(&self, avg: &mut Average, now: u64) {
        let since = avg.at.map(|at| now.saturating_sub(at));
        if since.is_some_and(|t| t < PERIOD_NS) {
            return;
        }
        avg.at = Some(now);
        self.due
            .store(now.saturating_add(PERIOD_NS), Ordering::Relaxed);
        let bytes = self.bytes.swap(0, Ordering::Relaxed) as f64;
        // The first only says when to start counting.
        let Some(t) = since else { return };
        let keep = RECENT_NS / (RECENT_NS + t as f64);
        avg.sum = avg.sum * keep + bytes * 1e9 / t as f64 * (1.0 - keep);
        avg.weight = avg.weight * keep + (1.0 - keep);
        let recent = avg.sum / avg.weight;
        self.recent.store(recent.to_bits(), Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lsm::{L0_RUNS, L0_STALL};

    const MS: u64 = 1_000_000;

    /// A debt so many quarters of the way to the hard limit.
    fn debt(quarters: usize) -> Debt {
        let runs = L0_RUNS + quarters * (L0_STALL - L0_RUNS) / 4;
        Debt {
            max_frozen: 4,
            l0_runs: runs,
            ..Debt::default()
        }
    }

    /// One that has seen `mb` MB/s for ten seconds, and the time.
    fn after(mb: u64) -> (Pacer, u64) {
        let p = Pacer::new();
        for i in 0..10_000 {
            assert!(p.admit(i * MS, mb * 1000, debt(0), 0).unwrap().is_none());
        }
        (p, 10_000 * MS)
    }

    /// Each kind of debt counts from where storage is behind to where writes
    /// stop, and the worst decides.
    // spec: R-LAT-4
    #[test]
    fn pressure_is_how_near_the_hard_limit_is() {
        let none = Debt {
            max_frozen: 4,
            max_log_unsynced: 1024,
            ..Debt::default()
        };
        let near = |d: Debt, p: f64| assert!((d.pressure() - p).abs() < 1e-9, "{d:?}");
        near(none, 0.0);
        near(
            Debt {
                active_percent: 100,
                ..none
            },
            0.0,
        );
        near(
            Debt {
                l0_runs: L0_RUNS,
                ..none
            },
            0.0,
        );
        near(
            Debt {
                l0_runs: L0_STALL,
                ..none
            },
            1.0,
        );
        // The memtable being written counts by how full it is, also past that.
        near(
            Debt {
                frozen: 1,
                active_percent: 50,
                ..none
            },
            0.125,
        );
        near(
            Debt {
                frozen: 4,
                active_percent: 100,
                ..none
            },
            1.0,
        );
        near(
            Debt {
                frozen: 4,
                active_percent: 300,
                ..none
            },
            1.0,
        );
        let runs = Debt {
            l0_runs: 22,
            frozen: 1,
            active_percent: 100,
            ..none
        };
        near(runs, 0.5);
        // With `--ack memory`, a log whose fsyncs fall behind (E-0188).
        near(
            Debt {
                log_unsynced: 512,
                ..none
            },
            0.0,
        );
        near(
            Debt {
                log_unsynced: 768,
                ..none
            },
            0.5,
        );
        near(
            Debt {
                log_unsynced: 1024,
                ..none
            },
            1.0,
        );
        near(
            Debt {
                log_unsynced: 9,
                max_log_unsynced: 0,
                ..none
            },
            0.0,
        );
    }

    /// The more of the way to the limit is used, the fewer writes are let
    /// through: at half, as many as lately.
    // spec: R-LAT-4
    #[test]
    fn the_rate_falls_as_the_limit_comes_nearer() {
        let (p, _) = after(100);
        let near = |rate: Option<f64>, mb: f64| {
            let rate = rate.expect("paced") / 1e6;
            assert!((rate - mb).abs() < mb / 100.0, "{rate} for {mb}");
        };
        assert_eq!(p.rate(debt(0)), None);
        near(p.rate(debt(1)), 300.0);
        near(p.rate(debt(2)), 100.0);
        near(p.rate(debt(3)), 33.3);
        // Never nothing, also past the limit.
        assert_eq!(p.rate(debt(4)), Some(MIN_RATE));
        assert_eq!(p.rate(debt(5)), Some(MIN_RATE));
    }

    /// The rate is that of the last ten seconds, not of one of them, and not of
    /// what came long before.
    // spec: R-LAT-4
    #[test]
    fn recent_is_about_ten_seconds() {
        let (p, start) = after(100);
        let mb = |p: &Pacer| p.rate(debt(2)).unwrap() / 1e6;
        for i in 0..1000 {
            p.admit(start + i * MS, 0, debt(0), 0).unwrap();
        }
        assert!((80.0..95.0).contains(&mb(&p)), "{}", mb(&p));
        // A pause counts, although nobody asks meanwhile.
        p.admit(start + 60_000 * MS, 0, debt(0), 0).unwrap();
        assert!((5.0..20.0).contains(&mb(&p)), "{}", mb(&p));
    }

    /// How long a write of `bytes` waits at `now`, however long that is.
    fn waits(p: &Pacer, now: u64, bytes: u64, debt: Debt) -> u64 {
        let turn = p.admit(now, bytes, debt, u64::MAX).expect("no limit");
        turn.map_or(0, |t| p.wait(now, &t, debt))
    }

    /// While pacing, the bytes that go ahead match the rate, however fast
    /// writes arrive. A few that come together do not wait for each other.
    // spec: R-LAT-4
    #[test]
    fn writes_are_spaced_at_the_rate() {
        let (p, now) = after(100);
        let mut last = 0;
        for _ in 0..100 {
            assert_eq!(last, 0, "all of them fit into what may go ahead");
            last = waits(&p, now, 100_000, debt(2));
        }
        for _ in 0..100 {
            last = waits(&p, now, 100_000, debt(2));
        }
        let due = 199.0 * 100_000.0 * 1e9 / p.rate(debt(2)).unwrap() - AHEAD_NS;
        assert!(last.abs_diff(due as u64) < MS, "{last} vs {due}");
    }

    /// Asking often, or seldom, does not change how fast writes go ahead.
    // spec: R-LAT-4
    #[test]
    fn turns_come_at_the_rate_however_often_one_asks() {
        for step in [100, 7_919, 3 * MS, 50 * MS] {
            let (p, now) = after(100);
            waits(&p, now, 20_000_000, debt(2));
            let turn = p.admit(now, 1, debt(2), u64::MAX).unwrap().unwrap();
            let wait = p.wait(now, &turn, debt(2));
            let mut asked = (0..).map(|i| i * step);
            let came = asked.find(|t| p.wait(now + t, &turn, debt(2)) == 0);
            let off = came.unwrap().abs_diff(wait);
            assert!(
                off < step + wait / 100,
                "asked every {step} ns: {off} ns off"
            );
        }
    }

    /// Those in line go by the debt of the moment, not by that of when they
    /// came: they slow down as storage falls further behind, and one bad
    /// moment, or one large write, holds nobody back once it has caught up.
    // spec: R-LAT-4
    #[test]
    fn those_in_line_follow_the_debt() {
        let (p, now) = after(100);
        waits(&p, now, 60_000_000, debt(2));
        let turn = p.admit(now, 1, debt(2), u64::MAX).unwrap().unwrap();
        let near = |wait: u64, ms: u64| assert!(wait.abs_diff(ms * MS) < 2 * MS, "{wait} for {ms}");
        near(p.wait(now, &turn, debt(2)), 500);
        near(p.wait(now + 100 * MS, &turn, debt(2)), 400);
        near(p.wait(now + 100 * MS, &turn, debt(3)), 1200);
        near(p.wait(now + 100 * MS, &turn, debt(1)), 133);
        assert!(p.wait(now + 100 * MS, &turn, debt(4)) > 30_000 * MS);
        assert_eq!(p.wait(now + 100 * MS, &turn, debt(0)), 0);
        assert_eq!(waits(&p, now + 100 * MS, 1, debt(2)), 0, "nobody is left");
    }

    /// What may go ahead of the rate is counted at the present one, however
    /// much there was while storage was hardly behind.
    // spec: R-LAT-4
    #[test]
    fn nothing_is_saved_up_for_worse_times() {
        let (p, now) = after(100);
        let slightly = Debt {
            frozen: 1,
            active_percent: 1,
            max_frozen: 4,
            ..Debt::default()
        };
        for i in 0..1000 {
            assert_eq!(waits(&p, now + i * MS, 1, slightly), 0);
        }
        let later = now + 1000 * MS;
        let through = (0..1000).filter(|_| waits(&p, later, 100_000, debt(2)) == 0);
        // A tenth of a second of 91 MB/s, the recent rate by now.
        let through = through.count();
        assert!((85..105).contains(&through), "{through} went ahead at once");
    }

    /// A refused write is told how long the wait would have been.
    // spec: R-LAT-2, R-LAT-4
    #[test]
    fn a_refusal_knows_the_wait() {
        let (p, now) = after(100);
        let refused = (0..10_000)
            .map(|i| now + i * 10_000)
            .find_map(|t| Some((t, p.admit(t, 100_000, debt(2), 5 * MS).err()?)));
        let (t, wait) = refused.expect("a write was refused");
        assert!(wait > 5 * MS, "the hint {wait} ns exceeds the allowed wait");
        assert_eq!(
            waits(&p, t + wait, 1, debt(2)),
            0,
            "the line is gone by then"
        );
    }

    /// A refused write takes no place, and one that gives up leaves its own:
    /// under overload, the writes that fit keep going ahead at the rate, however
    /// many are refused.
    // spec: R-LAT-4, R-LAT-2
    #[test]
    fn refused_writes_take_no_place() {
        for giving_up in [false, true] {
            let (p, now) = after(100);
            // What may go ahead is taken.
            while waits(&p, now, 100_000, debt(2)) == 0 {}
            // Ten times the rate arrives; each write may wait up to 5 ms.
            let (mut ahead, mut refused) = (0u64, 0u64);
            let mut line = std::collections::VecDeque::new();
            for i in 1..=10_000 {
                let t = now + i * MS / 10;
                match p.admit(t, 100_000, debt(2), 5 * MS) {
                    Ok(None) => ahead += 1,
                    // Every other one goes away again.
                    Ok(Some(turn)) if giving_up && i % 2 == 0 => p.give_up(turn),
                    Ok(Some(turn)) => line.push_back(turn),
                    Err(_) => refused += 1,
                }
                while line.front().is_some_and(|w| p.wait(t, w, debt(2)) == 0) {
                    line.pop_front();
                    ahead += 1;
                }
            }
            // 100 MB/s for a second, as before.
            assert!((980..=1020).contains(&ahead), "{ahead} went ahead");
            assert!(refused > 7_500, "{refused} refused");
        }
    }

    /// A node that starts with level-0 runs on disk goes by the writes it
    /// sees, from the first measurement on, instead of by the floor.
    // spec: R-LAT-4
    #[test]
    fn a_cold_start_paces_from_what_arrives() {
        let p = Pacer::new();
        for i in 0..100 {
            assert_eq!(waits(&p, i * MS, 100_000, debt(2)), 0);
        }
        waits(&p, 100 * MS, 100_000, debt(2));
        let r = p.rate(debt(2)).expect("pacing");
        assert!((95e6..=105e6).contains(&r), "{r}");
    }

    /// A write never waits for another in the pacer: while one measures,
    /// however long it takes, others are admitted at the rate they find.
    // spec: R-LAT-4, R-EXEC-1
    #[test]
    fn a_busy_measurement_holds_nobody_up() {
        let (p, now) = after(100);
        let rate = p.rate(debt(2)).unwrap();
        let later = now + 5_000 * MS;
        {
            let _busy = p.measured.lock().unwrap();
            assert_eq!(waits(&p, later, 20_000_000, debt(2)), 0);
            let wait = waits(&p, later, 1_000_000, debt(2));
            let due = 20e6 * 1e9 / rate - AHEAD_NS;
            assert!(wait.abs_diff(due as u64) < MS, "{wait}");
            assert_eq!(waits(&p, later, 100_000, debt(0)), 0);
        }
        waits(&p, later, 0, debt(0));
        assert!(p.rate(debt(2)).unwrap() < rate, "caught up");
    }

    /// Writes admitted at once from several threads each get a place of their
    /// own, none lost and none given twice, and refused ones take none.
    // spec: R-LAT-4, R-EXEC-1
    #[test]
    fn threads_share_the_rate_exactly() {
        const THREADS: u64 = 4;
        const EACH: u64 = 2000;
        let (p, now) = after(100);
        // Take all that may go ahead at once.
        waits(&p, now, 100_000_000, debt(2));
        let first = p.taken.load(Ordering::Relaxed);
        // Places for half of the writes.
        let most = THREADS * EACH / 2;
        let last = p.until(first + (most - 1) * 1000, p.rate(debt(2)).unwrap());
        let mut places: Vec<u64> = std::thread::scope(|s| {
            let admit = || {
                (0..EACH)
                    .filter_map(|_| p.admit(now, 1000, debt(2), last).ok()?)
                    .map(|turn| turn.place)
                    .collect::<Vec<_>>()
            };
            let threads: Vec<_> = (0..THREADS).map(|_| s.spawn(admit)).collect();
            let done = threads.into_iter().flat_map(|t| t.join().unwrap());
            done.collect()
        });
        places.sort_unstable();
        let all: Vec<u64> = (0..most).map(|i| first + i * 1000).collect();
        assert_eq!(places, all);
    }
}
