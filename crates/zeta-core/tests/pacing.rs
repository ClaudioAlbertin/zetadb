//! Write pacing against the storage engine it paces, under the simulator:
//! real flushes and compactions, on a disk whose bandwidth is virtual, like
//! the time. Writes arrive for a minute, and storage falls behind.
//!
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many
//! seeds.

mod common;

use std::collections::VecDeque;
use std::sync::Arc;

use zeta_core::lsm::pace::Pacer;
use zeta_core::lsm::{Compaction, L0_STALL, Lsm, LsmOptions, Work};
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;

const MS: u64 = 1_000_000;
/// Every size is this many times smaller than in a node with the default
/// settings, which the pacer is not told: its slowest rate is not to scale.
const SCALE: u64 = 64;
const VALUE: usize = 480;
/// The deadline of every write.
const TIMEOUT: u64 = 500 * MS;

/// What became of the writes of one run.
#[derive(Debug, Default)]
struct Outcome {
    /// Milliseconds in which a hard limit of the engine kept writes waiting.
    stalled_ms: u64,
    most_runs: usize,
    most_frozen: usize,
    /// Bytes written in each second.
    written: Vec<u64>,
    refused: u64,
    paced: u64,
}

/// A compaction in progress, and the bytes it still has to write.
type Merging<'a> = Option<(Compaction<'a>, u64)>;

fn start(engine: &Lsm) -> Merging<'_> {
    let c = engine.start_compaction().unwrap()?;
    let bytes = c.input_bytes();
    Some((c, bytes))
}

/// Write up to `share` bytes of a compaction, and install it with the last.
fn advance(merging: &mut Merging<'_>, share: u64) {
    if let Some((c, left)) = merging.take() {
        if left > share {
            *merging = Some((c, left - share));
        } else {
            c.finish().unwrap();
        }
    }
}

/// About `per_ms` writes arrive each millisecond, for `seconds`, at a disk
/// that writes `disk_per_ms` bytes meanwhile.
fn overload(seed: u64, per_ms: u64, disk_per_ms: u64, seconds: u64, pacing: bool) -> Outcome {
    let mut rng = SimRng::new(seed);
    let opts = LsmOptions {
        memtable_bytes: (64 << 20) / SCALE as usize,
        cache_bytes: 1 << 20,
        ..LsmOptions::default()
    };
    let engine = Lsm::open(Arc::new(SimVfs::new()), "db", opts).unwrap();
    let pacer = Pacer::new();
    let mut out = Outcome::default();
    // Admitted writes in the order of their turns, and when each comes.
    let mut waiting: VecDeque<u64> = VecDeque::new();
    // As in the server, a thread is always free to flush while another
    // compacts. The writer compacts as well once it meets the limit of
    // level 0 (`Lsm::make_room`), and waits for it.
    let mut flushing: Option<u64> = None;
    let mut merging = None;
    let mut writers = None;
    let mut tag = 0;
    for ms in 0..seconds * 1000 {
        let now = ms * MS;
        if ms % 1000 == 0 {
            out.written.push(0);
        }
        if flushing.is_none() && engine.frozen() > 0 {
            flushing = Some(engine.memtable_bytes() as u64);
        }
        if merging.is_none() && writers.is_none() {
            merging = start(&engine);
        }
        // They share the disk evenly.
        let jobs = [flushing.is_some(), merging.is_some(), writers.is_some()];
        let share = disk_per_ms / jobs.iter().filter(|j| **j).count().max(1) as u64;
        if let Some(left) = flushing {
            flushing = left.checked_sub(share).filter(|left| *left > 0);
            if flushing.is_none() {
                assert_eq!(engine.background_step().unwrap(), Some(Work::Flush));
            }
        }
        advance(&mut merging, share);
        advance(&mut writers, share);

        // Between half and one and a half times as many, at random.
        for _ in 0..rng.range(per_ms / 2, per_ms * 3 / 2 + 1) {
            let wait = match pacing {
                true => pacer.admit(now, SCALE * VALUE as u64, engine.debt(), TIMEOUT / 2),
                false => Some(0),
            };
            match wait {
                Some(w) => {
                    assert!(w <= TIMEOUT / 2, "seed {seed}: no time left to commit");
                    out.paced += (w > 0) as u64;
                    waiting.push_back(now + w);
                }
                None => out.refused += 1,
            }
        }
        let debt = engine.debt();
        out.most_runs = out.most_runs.max(debt.l0_runs);
        out.most_frozen = out.most_frozen.max(debt.frozen);
        if debt.l0_runs >= L0_STALL && writers.is_none() {
            // None if a compaction in progress has the runs: writes go on.
            writers = start(&engine);
        }
        if writers.is_some() || debt.frozen > debt.max_frozen {
            out.stalled_ms += 1;
            continue;
        }
        // What is due becomes one log entry.
        let due = waiting.iter().take_while(|at| **at <= now).count();
        if due == 0 {
            continue;
        }
        tag += 1;
        let write = engine.write_at(tag, |w| {
            for _ in waiting.drain(..due) {
                let key = rng.range(0, 1 << 40).to_be_bytes();
                w.insert(&key, &[7; VALUE])?;
            }
            Ok(())
        });
        write.unwrap();
        *out.written.last_mut().unwrap() += (due * VALUE) as u64;
        if engine.active_bytes() >= engine.memtable_bytes() {
            engine.freeze(tag);
        }
    }
    out
}

/// When writes make storage fall behind, for a minute, pacing keeps the debt
/// below the limits where writes stop: some go through in every second. The
/// same writes unpaced meet those limits and stand still for seconds.
///
/// This holds for the loads below, not for any: with twice as many writes,
/// they reach the limits even when paced (issue #150).
// spec: R-LAT-4, R-LAT-2
#[test]
fn pacing_keeps_the_debt_below_the_hard_limits() {
    // Writes, and what the disk takes, per millisecond: at full size about
    // 180 and 240 MB/s of writes, on disks of 0.5 and 1 GB/s.
    let paced = |seed, per_ms, disk| {
        let o = overload(seed, per_ms, disk, 60, true);
        let why = format!("seed {seed}, {per_ms} writes/ms: {o:?}");
        assert_eq!(o.stalled_ms, 0, "{why}");
        assert!(o.most_runs < L0_STALL, "{why}");
        assert!(o.most_frozen <= LsmOptions::default().max_frozen, "{why}");
        assert!(o.written.iter().all(|w| *w > 0), "{why}");
        assert!(o.paced > 0 && o.refused > 0, "{why}");
    };
    let unpaced = |seed, per_ms, disk| {
        let o = overload(seed, per_ms, disk, 60, false);
        let why = format!("seed {seed}, {per_ms} writes/ms unpaced: {o:?}");
        assert!(o.stalled_ms > 1000, "too few writes to tell: {why}");
    };
    for seed in common::seeds(1) {
        std::thread::scope(|s| {
            for (per_ms, disk) in [(6, 8 << 10), (8, 16 << 10)] {
                s.spawn(move || paced(seed, per_ms, disk));
                s.spawn(move || unpaced(seed, per_ms, disk));
            }
        });
    }
}
