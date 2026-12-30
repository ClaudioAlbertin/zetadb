//! Write pacing against the storage engine it paces, under the simulator:
//! real flushes and compactions, on a disk whose bandwidth is virtual, like
//! the time. Writes arrive for a minute, and storage falls behind.
//!
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many
//! seeds.

mod common;

use std::sync::Arc;

use zeta_core::lsm::pace::{PERIOD_NS, Pacer, Turn};
use zeta_core::lsm::{Compaction, L0_STALL, Lsm, LsmOptions, Work};
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;

const MS: u64 = 1_000_000;
/// Every size is this many times smaller than in a node with the default
/// settings, which the pacer is not told: its slowest rate is not to scale.
const SCALE: u64 = 64;
const VALUE: usize = 480;
/// Writes wait in line for half of their time at most: that of a client in a
/// hurry, that of one with the default deadline, or either at random.
const WAITS: [&[u64]; 3] = [&[250 * MS], &[2_500 * MS], &[250 * MS, 2_500 * MS]];
/// The most bytes in line, as in a server (`Admission`).
const MAX_WAITING: usize = (256 << 20) / SCALE as usize;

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

/// A write in line: when it asks again, and until when it waits.
struct InLine {
    turn: Turn,
    asks: u64,
    until: u64,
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
/// that writes `disk_per_ms` bytes meanwhile. They are paced if they have
/// `waits`, the times that they may wait.
fn overload(seed: u64, per_ms: u64, disk_per_ms: u64, seconds: u64, waits: &[u64]) -> Outcome {
    let mut rng = SimRng::new(seed);
    let opts = LsmOptions {
        memtable_bytes: (64 << 20) / SCALE as usize,
        cache_bytes: 1 << 20,
        ..LsmOptions::default()
    };
    let engine = Lsm::open(Arc::new(SimVfs::new()), "db", opts).unwrap();
    let pacer = Pacer::new();
    let mut out = Outcome::default();
    let mut line: Vec<InLine> = Vec::new();
    // Writes that may go ahead.
    let mut due = 0;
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
            if waits.is_empty() {
                due += 1;
                continue;
            }
            let max_wait = *rng.choose(waits);
            if (line.len() + 1) * VALUE > MAX_WAITING {
                out.refused += 1;
                continue;
            }
            match pacer.admit(now, SCALE * VALUE as u64, engine.debt(), max_wait) {
                Ok(None) => due += 1,
                Ok(Some(turn)) => line.push(InLine {
                    turn,
                    asks: now,
                    until: now + max_wait,
                }),
                Err(_) => out.refused += 1,
            }
        }
        for mut w in std::mem::take(&mut line) {
            if w.asks <= now {
                let wait = pacer.wait(now, &w.turn, engine.debt());
                if wait == 0 {
                    due += 1;
                    out.paced += 1;
                    continue;
                }
                if w.until <= now {
                    pacer.give_up(w.turn);
                    out.refused += 1;
                    continue;
                }
                w.asks = (now + wait.min(PERIOD_NS)).min(w.until);
            }
            line.push(w);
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
        if due == 0 {
            continue;
        }
        tag += 1;
        let write = engine.write_at(tag, |w| {
            for _ in 0..due {
                let key = rng.range(0, 1 << 40).to_be_bytes();
                w.insert(&key, &[7; VALUE])?;
            }
            Ok(())
        });
        write.unwrap();
        *out.written.last_mut().unwrap() += (due * VALUE) as u64;
        due = 0;
        if engine.active_bytes() >= engine.memtable_bytes() {
            engine.freeze(tag);
        }
    }
    out
}

/// When writes make storage fall behind, for a minute, pacing keeps the debt
/// below the limits where writes stop: some go through in every second. If they
/// may wait for long, a merge that is late can still stop them for a moment. The
/// same writes unpaced meet those limits and stand still for seconds.
// spec: R-LAT-4, R-LAT-2
#[test]
fn pacing_keeps_the_debt_below_the_hard_limits() {
    let paced = |seed, per_ms, disk, waits: &[u64]| {
        let o = overload(seed, per_ms, disk, 60, waits);
        let why = format!("seed {seed}, {per_ms} writes/ms, {waits:?} ns: {o:?}");
        let moment = if waits == WAITS[0] { 0 } else { 100 };
        assert!(o.stalled_ms <= moment, "{why}");
        assert!(o.most_runs < L0_STALL, "{why}");
        let most_frozen = LsmOptions::default().max_frozen;
        assert!(o.most_frozen <= most_frozen || moment > 0, "{why}");
        assert!(o.written.iter().all(|w| *w > 0), "{why}");
        assert!(o.paced > 0 && o.refused > 0, "{why}");
    };
    let unpaced = |seed, per_ms, disk| {
        let o = overload(seed, per_ms, disk, 60, &[]);
        let why = format!("seed {seed}, {per_ms} writes/ms unpaced: {o:?}");
        assert!(o.stalled_ms > 1000, "too few writes to tell: {why}");
    };
    // Writes, and what the disk takes, per millisecond: at full size about
    // 180 to 720 MB/s of writes, on disks of 0.5 and 1 GB/s.
    let loads = [
        (6, 8 << 10),
        (12, 8 << 10),
        (8, 16 << 10),
        (16, 16 << 10),
        (24, 16 << 10),
    ];
    for seed in common::seeds(1) {
        std::thread::scope(|s| {
            for (per_ms, disk) in loads {
                for waits in WAITS {
                    s.spawn(move || paced(seed, per_ms, disk, waits));
                }
                s.spawn(move || unpaced(seed, per_ms, disk));
            }
        });
    }
}
