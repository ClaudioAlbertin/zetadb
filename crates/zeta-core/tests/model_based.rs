//! Randomized model-based tests (SPEC R-VER-1): random operation sequences
//! against the engine and the reference model must give identical results.

mod common;

use common::*;
use std::sync::Arc;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;

use zeta_core::vfs::SimVfs;
use zeta_core::*;

// spec: R-VER-1, R-API-1, R-API-2, R-DATA-2..10, R-DATA-6, R-TXN-1, R-TXN-4, R-TXN-8
#[test]
fn engine_matches_model() {
    for seed in seeds(200) {
        run(seed, 400);
    }
}

fn run(seed: u64, steps: usize) {
    let mut rng = SimRng::new(seed);
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    let mut model = Model::new();
    setup(&db, &mut model);
    let mut step = 0;
    while step < steps {
        step += 1;
        let ctx = format!("seed {seed} step {step}");
        match rng.below(23) {
            0 => {
                // Indexes can be added at any time and start empty.
                let def = IndexDef::new("late", rng.chance(1, 4));
                let ks = keyspace(&mut rng);
                let a = db.create_index(&ks, &def);
                let b = model.create_index(&ks, &def);
                assert!(same(&a, &b), "{ctx}: create_index {a:?} vs {b:?}");
            }
            1..=9 => {
                let ops: Vec<WriteOp> = (0..rng.range(1, 6)).map(|_| write_op(&mut rng)).collect();
                let got = db.write_batch(&ops).unwrap();
                for (op, g) in ops.iter().zip(&got) {
                    let want = model.apply(op);
                    assert!(
                        same(g, &want),
                        "{ctx}: {op:?}\n engine: {g:?}\n model:  {want:?}"
                    );
                }
            }
            10..=12 => {
                let (ks, pk) = (keyspace(&mut rng), pk(&mut rng));
                let (a, b) = (db.get(&ks, &pk), model.get(&ks, &pk));
                assert!(
                    same(&a, &b),
                    "{ctx}: get {ks} {pk}\n engine: {a:?}\n model:  {b:?}"
                );
            }
            13..=14 => {
                let ks = keyspace(&mut rng);
                let idx = rng.choose(&["uniq", "by_t", "nope"]).to_string();
                let key = small_tuple(&mut rng, 0, 2);
                let (a, b) = (db.get_by(&ks, &idx, &key), model.get_by(&ks, &idx, &key));
                assert!(
                    same(&a, &b),
                    "{ctx}: get_by {idx} {key}\n engine: {a:?}\n model:  {b:?}"
                );
            }
            20..=22 => {
                let t = txn(&mut rng);
                let a = db.write_txn(&t);
                let b = model.apply_txn(&t);
                assert!(
                    same_txn(&a, &b),
                    "{ctx}: txn {t:?}\n engine: {a:?}\n model:  {b:?}"
                );
            }
            _ => {
                let req = scan_request(&mut rng);
                let want = model.scan_all(&req);
                // A single page is a prefix of the full result.
                let page = db.scan(&req).map(|p| p.items);
                let want_page = want
                    .clone()
                    .map(|w| w.into_iter().take(req.limit as usize).collect::<Vec<_>>());
                assert!(
                    same(&page, &want_page),
                    "{ctx}: scan page {req:?}\n engine: {page:?}\n model:  {want_page:?}"
                );
                // Paging through gives exactly the full result.
                let all = scan_paged(&db, &req);
                assert!(
                    same(&all, &want),
                    "{ctx}: paged scan {req:?}\n engine: {all:?}\n model:  {want:?}"
                );
            }
        }
    }
    assert_same_state(&db, &model, &format!("seed {seed} end"));
}

#[test]
fn reopen_preserves_everything() {
    let vfs = SimVfs::new();
    let mut model = Model::new();
    let mut rng = SimRng::new(99);
    {
        let db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
        setup(&db, &mut model);
        for _ in 0..200 {
            let op = write_op(&mut rng);
            let (a, b) = (db.write(op.clone()), model.apply(&op));
            assert!(same(&a, &b));
        }
        // Durable only once flushed: a replicated node replays the log for
        // the rest.
        db.checkpoint().unwrap();
        while db.background_work().unwrap() {}
    }
    let db = Db::open(Arc::new(vfs), "state", DbOptions::default()).unwrap();
    assert_same_state(&db, &model, "after reopen");
    // Versions continue from where they were.
    let op = WriteOp::Put {
        keyspace: "b".into(),
        pk: tuple![1u64],
        value: vec![],
        keys: None,
        cond: None,
    };
    assert!(same(&db.write(op.clone()), &model.apply(&op)));
}
