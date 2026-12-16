//! Model-based test of the log-structured engine (E-0042): random commits,
//! aborted commits, freezes, background work, snapshot installs and
//! crashes, checked against an in-memory map.
//!
//! After a crash the engine must hold exactly the state as of its durable
//! tag; the test then continues from there, as Raft would by replaying.
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many
//! seeds.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use zeta_core::lsm::{Lsm, LsmOptions, ReadView};
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::{Error, Result};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// The key under which each commit records its tag, as `Db` records the
/// applied index.
const TAG_KEY: &[u8] = b"\xfftag";

fn seeds(n: u64) -> Vec<u64> {
    let scale: u64 = std::env::var("ZETA_TEST_SCALE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    match std::env::var("ZETA_SEED").ok().and_then(|s| s.parse().ok()) {
        Some(s) => vec![s],
        None => (0..n * scale).collect(),
    }
}

fn options(rng: &mut SimRng) -> LsmOptions {
    LsmOptions {
        memtable_bytes: rng.range(512, 16 << 10) as usize,
        max_frozen: rng.range(1, 4) as usize,
        size_ratio: rng.range(2, 5),
    }
}

fn key(rng: &mut SimRng) -> Vec<u8> {
    // A small key space, so keys are overwritten and deleted often.
    let n = rng.range(0, 300);
    let mut k = format!("k{n:04}").into_bytes();
    if rng.chance(1, 10) {
        let n = rng.range(1, 40) as usize;
        k.extend(rng.bytes(n));
    }
    k
}

fn value(rng: &mut SimRng) -> Vec<u8> {
    let len = if rng.chance(1, 50) {
        rng.range(4096, 9000)
    } else {
        rng.range(0, 200)
    };
    rng.bytes(len as usize)
}

fn bound(rng: &mut SimRng) -> Bound<Vec<u8>> {
    match rng.range(0, 3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(key(rng)),
        _ => Bound::Excluded(key(rng)),
    }
}

fn as_ref(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    b.as_ref().map(|v| v.as_slice())
}

fn check_view(ctx: &str, view: &ReadView, model: &Model, rng: &mut SimRng) {
    for _ in 0..5 {
        let k = key(rng);
        assert_eq!(
            view.get(&k).unwrap(),
            model.get(&k).cloned(),
            "{ctx}: get {k:?}"
        );
    }
    let (lo, hi) = (bound(rng), bound(rng));
    let reverse = rng.chance(1, 2);
    let limit = rng.range(1, 400) as usize;
    let mut got = Vec::new();
    view.scan(as_ref(&lo), as_ref(&hi), reverse, |k, v| {
        got.push((k.to_vec(), v.to_vec()));
        Ok(got.len() < limit)
    })
    .unwrap();
    let empty = match (&lo, &hi) {
        (Bound::Included(a), Bound::Included(b)) => a > b,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => {
            a >= b
        }
        _ => false,
    };
    let range = model.range::<[u8], _>(if empty {
        (Bound::Excluded(&[0u8][..]), Bound::Included(&[0u8][..]))
    } else {
        (as_ref(&lo), as_ref(&hi))
    });
    let want: Vec<_> = if reverse {
        range
            .rev()
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    } else {
        range
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    };
    assert_eq!(
        got, want,
        "{ctx}: scan {lo:?}..{hi:?} reverse={reverse} limit={limit}"
    );
}

fn full(view: &ReadView) -> Model {
    let mut m = Model::new();
    view.scan(Bound::Unbounded, Bound::Unbounded, false, |k, v| {
        m.insert(k.to_vec(), v.to_vec());
        Ok(true)
    })
    .unwrap();
    m
}

fn run(seed: u64) {
    let mut rng = SimRng::new(seed);
    let mut vfs = SimVfs::new();
    let opts = options(&mut rng);
    let ctx = |step: usize| format!("seed {seed} step {step} ({opts:?})");
    let mut lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts.clone()).unwrap();
    let mut model = Model::new();
    let mut tag = 0u64;
    // The model as of each tag the engine might come back at after a crash.
    let mut at_tag: BTreeMap<u64, Model> = BTreeMap::from([(0, Model::new())]);
    // Open read views, with the model they must keep seeing.
    let mut views: Vec<(ReadView, Model)> = Vec::new();
    let (mut crashes, mut flushes) = (0, 0);
    for step in 0..3000 {
        match rng.range(0, 100) {
            0..60 => {
                let n = rng.range(1, 12);
                let abort = rng.chance(1, 20);
                let mut next = model.clone();
                let r: Result<()> = lsm.write(|w| {
                    for _ in 0..n {
                        let k = key(&mut rng);
                        if rng.chance(1, 3) {
                            w.remove(&k)?;
                            next.remove(&k);
                        } else {
                            let v = value(&mut rng);
                            w.insert(&k, &v)?;
                            next.insert(k.clone(), v);
                        }
                        // Reads see the commit's own writes.
                        assert_eq!(w.get(&k).unwrap(), next.get(&k).cloned());
                    }
                    if abort {
                        return Err(Error::InvalidArgument("abort".into()));
                    }
                    let t = (tag + 1).to_be_bytes();
                    w.insert(TAG_KEY, &t)?;
                    next.insert(TAG_KEY.to_vec(), t.to_vec());
                    Ok(())
                });
                if abort {
                    assert!(r.is_err());
                } else {
                    r.unwrap();
                    tag += 1;
                    model = next;
                    if lsm.active_bytes() >= lsm.memtable_bytes() {
                        lsm.freeze(tag).unwrap();
                        at_tag.insert(tag, model.clone());
                    }
                }
            }
            60..65 => {
                lsm.freeze(tag).unwrap();
                at_tag.insert(tag, model.clone());
            }
            65..80 => {
                if lsm.background_work().unwrap() {
                    flushes += 1;
                }
            }
            80..88 => check_view(&ctx(step), &lsm.read(), &model, &mut rng),
            88..92 => {
                if views.len() < 4 {
                    views.push((lsm.read(), model.clone()));
                }
            }
            92..95 => {
                if let Some(i) = (!views.is_empty()).then(|| rng.below(views.len())) {
                    let (view, m) = views.swap_remove(i);
                    check_view(&format!("{} (old view)", ctx(step)), &view, &m, &mut rng);
                    assert_eq!(full(&view), m, "{}: old view", ctx(step));
                }
            }
            95..97 => {
                // Install a snapshot: a fresh state at a new tag.
                tag += 1;
                let mut next = Model::new();
                for _ in 0..rng.range(0, 100) {
                    next.insert(key(&mut rng), value(&mut rng));
                }
                next.insert(TAG_KEY.to_vec(), tag.to_be_bytes().to_vec());
                lsm.replace_all(tag, |w| {
                    for (k, v) in &next {
                        w.insert(k, v)?;
                    }
                    Ok(())
                })
                .unwrap();
                assert_eq!(lsm.durable_tag(), tag);
                model = next;
                at_tag.insert(tag, model.clone());
            }
            _ => {
                // Crash: come back at the durable tag, exactly.
                crashes += 1;
                let durable = lsm.durable_tag();
                views.clear();
                drop(lsm);
                vfs = vfs.crash(&mut rng);
                lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts.clone()).unwrap();
                assert_eq!(lsm.durable_tag(), durable, "{}: durable tag", ctx(step));
                let want = at_tag
                    .get(&durable)
                    .unwrap_or_else(|| panic!("{}: no model at tag {durable}", ctx(step)))
                    .clone();
                assert_eq!(full(&lsm.read()), want, "{}: state after crash", ctx(step));
                model = want;
                tag = durable;
                at_tag.retain(|t, _| *t <= durable);
            }
        }
        if step % 500 == 0 {
            assert_eq!(full(&lsm.read()), model, "{}: full state", ctx(step));
        }
        // Background work keeps up: runs stay few.
        let (frozen, runs, _) = lsm.shape();
        assert!(frozen <= opts.max_frozen, "{}: {frozen} frozen", ctx(step));
        assert!(runs <= 14, "{}: {runs} runs", ctx(step));
    }
    while lsm.background_work().unwrap() {}
    assert_eq!(full(&lsm.read()), model, "{}: final state", ctx(3000));
    assert!(seed > 0 || crashes + flushes > 0);
}

// spec: R-STOR-1, R-HA-1 (state after a crash is exactly a prefix that the
// log can complete)
#[test]
fn lsm_matches_model_through_crashes() {
    for seed in seeds(40) {
        run(seed);
    }
}

/// Merging leaves one run per size tier and drops deleted keys at the
/// bottom.
#[test]
fn merges_bound_runs_and_drop_tombstones() {
    let vfs = SimVfs::new();
    let opts = LsmOptions {
        memtable_bytes: 1 << 10,
        max_frozen: 2,
        size_ratio: 4,
    };
    let lsm = Lsm::open(Arc::new(vfs.clone()), "s", opts).unwrap();
    for round in 0..200u64 {
        lsm.write(|w| {
            for i in 0..20u64 {
                w.insert(&(i * 7 % 50).to_be_bytes(), &round.to_be_bytes())?;
            }
            w.remove(&(round % 50).to_be_bytes())
        })
        .unwrap();
        lsm.freeze(round + 1).unwrap();
        while lsm.background_work().unwrap() {}
    }
    let (frozen, runs, entries) = lsm.shape();
    assert_eq!(frozen, 0);
    assert!(runs <= 6, "{runs} runs");
    // 50 live keys at most, plus what newer runs still shadow.
    assert!(
        entries <= 50 * runs as u64,
        "{entries} entries in {runs} runs"
    );
    assert_eq!(lsm.durable_tag(), 200);
}
