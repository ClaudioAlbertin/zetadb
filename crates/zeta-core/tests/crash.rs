//! Crash recovery of the replicated state machine's database (SPEC R-VER-5,
//! E-0034, E-0042): every batch carries the log index it applies. Crash at
//! arbitrary points, including in the middle of flushes and merges, and
//! check that the database comes back holding exactly the state as of its
//! applied index, and that replaying the log from there gives the same
//! results as the first time.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use common::*;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

// spec: R-VER-5, R-STOR-3, R-API-9
#[test]
fn recovers_to_the_applied_index_and_replays() {
    let mut total = Stats::default();
    for seed in seeds(100) {
        let s = run(seed, 300);
        total.crashes += s.crashes;
        total.failures += s.failures;
        total.replayed += s.replayed;
    }
    eprintln!("crash test: {total:?}");
    assert!(total.failures > 0 && total.replayed > 0);
}

#[derive(Debug, Default)]
struct Stats {
    crashes: u64,
    /// Background work interrupted by an injected I/O failure.
    failures: u64,
    /// Log entries replayed after crashes.
    replayed: u64,
}

fn options() -> DbOptions {
    DbOptions {
        memtable_bytes: 4 << 10,
        max_frozen: 2,
        size_ratio: 3,
        cache_bytes: 64 << 10,
        ..DbOptions::default()
    }
}

fn open(vfs: &SimVfs, ctx: &str) -> Db {
    Db::open(Arc::new(vfs.clone()), "state", options())
        .unwrap_or_else(|e| panic!("{ctx}: database must open after a crash: {e}"))
}

fn run(seed: u64, rounds: u64) -> Stats {
    let mut stats = Stats::default();
    let mut rng = SimRng::new(seed);
    let mut exp = Expiring::new(seed);
    let mut vfs = SimVfs::new();
    let mut db = open(&vfs, "start");
    // The "log": each index's stamp and batch, and the model after
    // applying it.
    let mut log: BTreeMap<u64, (u64, Vec<WriteOp>)> = BTreeMap::new();
    let mut after: BTreeMap<u64, Model> = BTreeMap::from([(0, Model::new())]);
    let mut model = Model::new();
    // Index 1 creates the schema.
    let create_schema = |db: &Db, model: &mut Model| {
        for (name, idx) in schema() {
            db.create_keyspace_at(name, &idx, true, Some(1)).unwrap();
            model.create_keyspace(name, &idx).unwrap();
        }
    };
    create_schema(&db, &mut model);
    after.insert(1, model.clone());
    for index in 2..rounds {
        let ctx = format!("seed {seed} index {index}");
        let ops: Vec<_> = (0..rng.range(1, 8))
            .map(|_| exp.op(write_op(&mut rng)))
            .collect();
        let stamp = exp.stamp();
        db.stamp_next(stamp);
        let got = db.write_batch_at(&ops, Some(index)).unwrap();
        model.begin_entry(db.commit_ts());
        let want: Vec<_> = ops.iter().map(|op| model.apply(op)).collect();
        for ((op, g), w) in ops.iter().zip(&got).zip(&want) {
            assert!(same(g, w), "{ctx}: {op:?}\n engine: {g:?}\n model:  {w:?}");
        }
        log.insert(index, (stamp, ops));
        after.insert(index, model.clone());
        if rng.chance(1, 10) {
            db.checkpoint().unwrap();
        }
        let crash = if rng.chance(1, 12) {
            // Background work cut short by an I/O failure, then the crash
            // that follows a storage error.
            vfs.arm_failure_all(rng.range(0, 20));
            for _ in 0..rng.range(1, 4) {
                if db.background_work().is_err() {
                    stats.failures += 1;
                    break;
                }
            }
            true
        } else {
            if rng.chance(1, 3) {
                db.background_work().unwrap();
            }
            rng.chance(1, 40)
        };
        if crash {
            stats.crashes += 1;
            drop(db);
            vfs = vfs.crash(&mut rng);
            db = open(&vfs, &ctx);
            // Exactly the state as of the recovered applied index...
            let applied = db.applied_index();
            assert!(
                applied <= index,
                "{ctx}: applied {applied} is in the future"
            );
            model = after
                .get(&applied)
                .unwrap_or_else(|| panic!("{ctx}: recovered at unknown index {applied}"))
                .clone();
            assert_same_state(&db, &model, &format!("{ctx}: after crash at {applied}"));
            assert_eq!(
                db.last_version(),
                model.last_version(),
                "{ctx}: version clock"
            );
            // ...and replaying the log from there reproduces every result.
            if applied == 0 {
                create_schema(&db, &mut model);
            }
            for (i, (stamp, ops)) in log.range(applied + 1..).take_while(|(i, _)| **i <= index) {
                db.stamp_next(*stamp);
                let got = db.write_batch_at(ops, Some(*i)).unwrap();
                model.begin_entry(db.commit_ts());
                let want: Vec<_> = ops.iter().map(|op| model.apply(op)).collect();
                for (g, w) in got.iter().zip(&want) {
                    assert!(
                        same(g, w),
                        "{ctx}: replay of {i}\n engine: {g:?}\n model: {w:?}"
                    );
                }
                assert_eq!(
                    model.last_version(),
                    after[i].last_version(),
                    "{ctx}: replay of {i}"
                );
                stats.replayed += 1;
            }
            assert_same_state(&db, &after[&index], &format!("{ctx}: after replay"));
        }
    }
    stats
}
