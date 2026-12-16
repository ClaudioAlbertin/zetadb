//! Crash consistency on a simulated disk (SPEC R-VER-5): crash at arbitrary
//! points, including in the middle of a commit, and check that every
//! acknowledged write survives and that the recovered state is exactly the
//! state after some prefix of the attempted batches.

mod common;

use common::*;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::simdisk::SimDisk;
use zeta_core::*;

// spec: R-VER-5, R-STOR-3
#[test]
fn recovers_to_a_committed_prefix() {
    let mut total = Stats::default();
    for seed in seeds(200) {
        let s = run(seed, 60);
        total.crashes += s.crashes;
        total.failed_commits += s.failed_commits;
        total.failed_landed += s.failed_landed;
    }
    eprintln!("crash test: {total:?}");
    assert!(total.failed_commits > 0, "no commit was interrupted");
}

#[derive(Debug, Default)]
struct Stats {
    crashes: u64,
    /// Commits interrupted by an injected I/O failure.
    failed_commits: u64,
    /// Interrupted commits whose batch nevertheless survived the crash.
    failed_landed: u64,
}

fn open(disk: SimDisk, quick_repair: bool) -> Db {
    Db::open_sim(
        disk,
        DbOptions {
            cache_bytes: 1 << 20,
            quick_repair,
            ..DbOptions::default()
        },
    )
    .expect("database must open after a crash")
}

fn run(seed: u64, rounds: usize) -> Stats {
    let mut stats = Stats::default();
    let mut rng = SimRng::new(seed);
    let quick_repair = rng.chance(1, 2);
    let mut disk = SimDisk::new();
    let mut db = open(disk.clone(), quick_repair);
    let mut model = Model::new();
    setup(&db, &mut model);
    let mut crashes = 0;
    for round in 0..rounds {
        let ctx = format!("seed {seed} round {round} (quick_repair={quick_repair})");
        let ops: Vec<WriteOp> = (0..rng.range(1, 8)).map(|_| write_op(&mut rng)).collect();
        let armed = rng.chance(1, 3);
        if armed {
            disk.arm_failure(rng.range(0, 40));
        }
        let mut after = model.clone();
        let want: Vec<_> = ops.iter().map(|op| after.apply(op)).collect();
        let committed = match db.write_batch(&ops) {
            Ok(got) => {
                for ((op, g), w) in ops.iter().zip(&got).zip(&want) {
                    assert!(same(g, w), "{ctx}: {op:?}\n engine: {g:?}\n model:  {w:?}");
                }
                true
            }
            Err(_) => {
                assert!(armed, "{ctx}: commit failed without injected failure");
                stats.failed_commits += 1;
                false
            }
        };
        if committed {
            model = after.clone();
        }
        if armed || rng.chance(1, 10) {
            // Crash: keep the durable image plus a random subset of
            // unsynced writes, then recover.
            crashes += 1;
            let image = disk.crash_image(&mut rng);
            drop(db);
            disk = SimDisk::from_image(image);
            db = open(disk.clone(), quick_repair);
            if committed {
                // An acknowledged batch must survive.
                assert_same_state(
                    &db,
                    &model,
                    &format!("{ctx}: after crash, acknowledged batch"),
                );
            } else {
                // An unacknowledged batch may or may not have landed, but
                // atomically.
                let before_ok = state_diff(&db, &model).is_none();
                if !before_ok {
                    assert_same_state(
                        &db,
                        &after,
                        &format!(
                            "{ctx}: after crash, state is neither before nor after the failed batch"
                        ),
                    );
                    model = after;
                    stats.failed_landed += 1;
                }
            }
        }
    }
    assert!(
        crashes > 0 || rounds < 10,
        "seed {seed}: no crash was exercised"
    );
    stats.crashes = crashes;
    stats
}
