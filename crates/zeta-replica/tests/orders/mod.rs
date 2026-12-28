//! What the simulations of ordered groups share.

use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::*;

pub fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|s| s.parse().ok())
}

pub fn seeds(n: u64) -> Vec<u64> {
    let base = env("ZETA_SEED_BASE").unwrap_or(0);
    let count = n * env("ZETA_TEST_SCALE").unwrap_or(1);
    env("ZETA_SEED").map_or_else(|| (base..base + count).collect(), |s| vec![s])
}

/// Each group has one.
pub fn keyspace(group: u32) -> String {
    format!("k{group}")
}

/// Its indexes.
pub fn indexes() -> [IndexDef; 2] {
    [IndexDef::new("u", true), IndexDef::new("n", false)]
}

/// Everything in a model, to compare.
pub fn dump(m: &Model, group: u32) -> Vec<Record> {
    let req = ScanRequest::prefix(keyspace(group), None, Tuple::default(), 1);
    let items = m.scan_all(&req).unwrap().into_iter();
    items.map(|i| i.record).collect()
}

/// A random part on group `group`'s few records.
pub fn part(rng: &mut SimRng, group: u32) -> Txn {
    let ks = keyspace(group);
    let pk = |rng: &mut SimRng| tuple![rng.range(0, 3)];
    let keys = |rng: &mut SimRng| {
        let mut keys = Vec::new();
        if rng.chance(1, 2) {
            keys.push(IndexKey::new("u", tuple![rng.range(0, 3)]));
        }
        if rng.chance(1, 4) {
            keys.push(IndexKey::new("n", tuple![rng.range(0, 2)]));
        }
        keys
    };
    let ttl = |rng: &mut SimRng| rng.chance(1, 4).then(|| rng.range(1, 200));
    let mut t = Txn::default();
    if rng.chance(1, 6) {
        let target = if rng.chance(1, 2) {
            Target::Pk(pk(rng))
        } else {
            Target::Unique {
                index: "u".into(),
                key: tuple![rng.range(0, 2)],
            }
        };
        let cond = match rng.below(3) {
            0 => Condition::NotExists,
            1 => Condition::ValueIs(encode_number(rng.range(0, 4) as i64).to_vec()),
            _ => Condition::Exists,
        };
        t.conditions.push(TxnCondition {
            keyspace: ks.clone(),
            target,
            cond,
        });
    }
    for _ in 0..rng.range(1, 3) {
        let (keyspace, pk) = (ks.clone(), pk(rng));
        let exists = rng.chance(1, 6).then_some(Condition::Exists);
        t.ops.push(match rng.below(12) {
            0..=4 => WriteOp::Add {
                keyspace,
                pk,
                delta: rng.range(0, 7) as i64 - 3,
                min: rng.chance(1, 2).then_some(0),
                max: None,
                cond: exists,
                ttl_ms: ttl(rng),
            },
            5..=7 => WriteOp::Put {
                keyspace,
                pk,
                value: encode_number(rng.range(0, 6) as i64).to_vec(),
                keys: rng.chance(3, 4).then(|| keys(rng)),
                cond: rng.chance(1, 4).then_some(Condition::NotExists),
                ttl_ms: ttl(rng),
            },
            8 => WriteOp::AddKeys {
                keyspace,
                pk,
                keys: keys(rng),
                cond: None,
            },
            9 => WriteOp::RemoveKeys {
                keyspace,
                pk,
                keys: keys(rng),
                cond: None,
            },
            10 => WriteOp::SetTtl {
                keyspace,
                pk,
                ttl_ms: ttl(rng),
                cond: None,
            },
            _ => WriteOp::Delete {
                keyspace,
                pk,
                cond: None,
            },
        });
    }
    t
}
