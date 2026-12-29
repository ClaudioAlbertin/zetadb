//! Shared support for the randomized tests: operation generators, result
//! comparison and full-state comparison between the engine and the model.

#![allow(dead_code)]

use std::ops::Bound;
use std::sync::Arc;

use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::{SimVfs, VfsFile};
use zeta_core::*;

/// Multiplier for iteration counts. 1 in the quick tier; the full tier sets
/// `ZETA_TEST_SCALE` (SPEC §10.1).
pub fn scale() -> u64 {
    std::env::var("ZETA_TEST_SCALE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1)
}

/// Seeds to run: `ZETA_SEED` pins a single seed for reproduction.
pub fn seeds(n: u64) -> Vec<u64> {
    match std::env::var("ZETA_SEED").ok().and_then(|s| s.parse().ok()) {
        Some(s) => vec![s],
        None => (seed_base()..seed_base() + n * scale()).collect(),
    }
}

/// As [`seeds`], plus `found`: seeds the extended tier's fuzzing once
/// failed on, kept in the fixed set (R-VER-2).
pub fn seeds_with(n: u64, found: &[u64]) -> Vec<u64> {
    let mut s = seeds(n);
    if std::env::var("ZETA_SEED").is_err() {
        s.extend_from_slice(found);
    }
    s
}

/// Where the seeds start: `ZETA_SEED_BASE`, 0 by default. The extended
/// tier sets it to run seeds no other run has (SPEC §10.1, R-VER-2).
pub fn seed_base() -> u64 {
    std::env::var("ZETA_SEED_BASE")
        .map_or(0, |s| s.parse().expect("ZETA_SEED_BASE is a seed number"))
}

pub fn schema() -> Vec<(&'static str, Vec<IndexDef>)> {
    vec![
        (
            "a",
            vec![IndexDef::new("by_t", false), IndexDef::new("uniq", true)],
        ),
        ("b", vec![]),
    ]
}

/// Creates the schema; keyspace "b" keeps no change feed (R-CDC-5).
pub fn setup(db: &Db, model: &mut Model) {
    for (name, idx) in schema() {
        db.create_keyspace_at(name, &idx, name != "b", None)
            .unwrap();
        model.create_keyspace(name, &idx).unwrap();
    }
}

fn small_component(rng: &mut SimRng) -> Component {
    match rng.below(4) {
        0 => Component::U64(rng.range(0, 6)),
        1 => Component::String(rng.choose(&["a", "b", "ab", ""]).to_string()),
        2 => Component::I64(rng.range(0, 5) as i64 - 2),
        _ => Component::Bytes(vec![0; rng.below(2)]),
    }
}

pub fn small_tuple(rng: &mut SimRng, min: usize, max: usize) -> Tuple {
    let n = rng.range(min as u64, max as u64 + 1) as usize;
    Tuple((0..n).map(|_| small_component(rng)).collect())
}

pub fn keyspace(rng: &mut SimRng) -> String {
    rng.choose(&["a", "a", "a", "b", "missing"]).to_string()
}

pub fn pk(rng: &mut SimRng) -> Tuple {
    if rng.chance(1, 100) {
        Tuple::default()
    } else {
        small_tuple(rng, 1, 2)
    }
}

pub fn index_keys(rng: &mut SimRng) -> Vec<IndexKey> {
    (0..rng.below(4))
        .map(|_| {
            let idx = rng
                .choose(&["by_t", "by_t", "uniq", "late", "nope"])
                .to_string();
            let min = if rng.chance(1, 50) { 0 } else { 1 };
            IndexKey::new(idx, small_tuple(rng, min, 2))
        })
        .collect()
}

pub fn cond(rng: &mut SimRng) -> Option<Condition> {
    match rng.below(8) {
        0 => Some(Condition::Exists),
        1 => Some(Condition::NotExists),
        2 => Some(Condition::VersionIs(rng.range(0, 40))),
        _ => None,
    }
}

pub fn value(rng: &mut SimRng) -> Vec<u8> {
    if rng.chance(1, 1000) {
        // Kept in a blob file, and far from filling a page, whose limit in
        // bytes the model does not know.
        vec![7; 5000]
    } else if rng.chance(1, 4) {
        // A number, so an `add` can work on what a `put` wrote (R-API-7).
        zeta_core::encode_number(rng.range(0, 21) as i64 - 10).to_vec()
    } else {
        let n = rng.below(48);
        let mut v = rng.bytes(n);
        if n >= 45 {
            // Large enough for a blob file (R-STOR-3).
            v.resize(600, 7);
        }
        v
    }
}

pub fn write_op(rng: &mut SimRng) -> WriteOp {
    let keyspace = keyspace(rng);
    let pk = pk(rng);
    let cond = cond(rng);
    match rng.below(13) {
        10..=12 => {
            let (delta, min, max) = add(rng);
            WriteOp::Add {
                keyspace,
                pk,
                delta,
                min,
                max,
                cond,
                ttl_ms: None,
            }
        }
        0..=3 => WriteOp::Put {
            keyspace,
            pk,
            value: value(rng),
            keys: rng.chance(2, 3).then(|| index_keys(rng)),
            cond,
            ttl_ms: None,
        },
        4..=5 => WriteOp::AddKeys {
            keyspace,
            pk,
            keys: index_keys(rng),
            cond,
        },
        6..=7 => WriteOp::RemoveKeys {
            keyspace,
            pk,
            keys: index_keys(rng),
            cond,
        },
        _ => WriteOp::Delete { keyspace, pk, cond },
    }
}

/// Gives writes a time to live (R-API-9), and the time that passes between
/// them, and has some depend on a record's value (R-API-1). It draws from a
/// generator of its own, so that a seed found before there was either still
/// draws the same operations, before these changes to them.
pub struct Expiring {
    rng: SimRng,
    ms: u64,
    /// What each record's last put wrote, if it went through, for
    /// conditions that hold.
    values: std::collections::BTreeMap<(String, Tuple), Vec<u8>>,
}

impl Expiring {
    pub fn new(seed: u64) -> Expiring {
        Expiring {
            rng: SimRng::new(seed ^ 0x7474_6c00),
            ms: 1_000_000,
            values: Default::default(),
        }
    }

    /// The stamp of the next log entry, a little after the last one's, or
    /// now and then so long after that more has expired than the entry may
    /// delete.
    pub fn stamp(&mut self) -> u64 {
        self.ms += match self.rng.below(50) {
            0 => 2_000,
            _ => self.rng.range(0, 100),
        };
        zeta_core::hlc::from_millis(self.ms)
    }

    pub fn op(&mut self, op: WriteOp) -> WriteOp {
        let mut op = self.with_ttl(op);
        let keyspace = op.keyspace().to_string();
        let (WriteOp::Put { pk, cond, .. }
        | WriteOp::AddKeys { pk, cond, .. }
        | WriteOp::RemoveKeys { pk, cond, .. }
        | WriteOp::Delete { pk, cond, .. }
        | WriteOp::Add { pk, cond, .. }
        | WriteOp::SetTtl { pk, cond, .. }) = &mut op;
        let record = (keyspace, pk.clone());
        if self.rng.chance(1, 8)
            && let Some(v) = self.values.get(&record)
        {
            *cond = Some(Condition::ValueIs(v.clone()));
        }
        if let WriteOp::Put { value, .. } = &op {
            self.values.insert(record, value.clone());
        }
        op
    }

    /// Has a condition ask for a record's value: mostly the one last put,
    /// sometimes none.
    fn value_is(&mut self, c: &mut TxnCondition) {
        let v = match self.rng.below(20) {
            0..=3 => vec![],
            _ if self.values.is_empty() => vec![],
            _ => {
                let i = self.rng.below(self.values.len());
                let ((keyspace, pk), v) = self.values.iter().nth(i).expect("i is below its length");
                c.keyspace = keyspace.clone();
                c.target = Target::Pk(pk.clone());
                v.clone()
            }
        };
        c.cond = Condition::ValueIs(v);
    }

    /// `op`, one time in three with a time to live, or now and then a
    /// change of its record's time to live instead (R-API-10).
    fn with_ttl(&mut self, mut op: WriteOp) -> WriteOp {
        if self.rng.chance(1, 8) {
            return WriteOp::SetTtl {
                keyspace: op.keyspace().into(),
                ttl_ms: self.rng.chance(3, 4).then(|| self.ttl()),
                cond: cond(&mut self.rng),
                pk: match op {
                    WriteOp::Put { pk, .. }
                    | WriteOp::AddKeys { pk, .. }
                    | WriteOp::RemoveKeys { pk, .. }
                    | WriteOp::Delete { pk, .. }
                    | WriteOp::Add { pk, .. }
                    | WriteOp::SetTtl { pk, .. } => pk,
                },
            };
        }
        if let WriteOp::Put { ttl_ms, .. } | WriteOp::Add { ttl_ms, .. } = &mut op
            && self.rng.chance(1, 3)
        {
            *ttl_ms = Some(self.ttl());
        }
        op
    }

    /// Mostly one that ends during the test, rarely one that is refused
    /// (R-DATA-8).
    fn ttl(&mut self) -> u64 {
        match self.rng.below(60) {
            0 => 0,
            1 => u64::MAX,
            _ => self.rng.range(1, 2_000),
        }
    }

    pub fn ops(&mut self, ops: Vec<WriteOp>) -> Vec<WriteOp> {
        let mut ops: Vec<_> = ops.into_iter().map(|op| self.op(op)).collect();
        if self.rng.chance(1, 10) {
            ops.extend(burst());
        }
        ops
    }

    pub fn txn(&mut self, mut t: Txn) -> Txn {
        t.ops = t.ops.into_iter().map(|op| self.op(op)).collect();
        for c in &mut t.conditions {
            if self.rng.chance(1, 4) {
                self.value_is(c);
            }
        }
        t
    }
}

/// Many writes of records that expire at once,
/// before all others: while entries are busy deleting them, others stay
/// stored past their expiry.
pub fn burst() -> impl Iterator<Item = WriteOp> {
    (0..256u64).map(|i| WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple!["burst", i],
        value: vec![],
        keys: None,
        cond: None,
        ttl_ms: Some(1),
    })
}

/// An `add`'s amount and bounds (R-API-7): mostly small, now and then
/// near the ends of the 64-bit range, and sometimes bounds that cannot hold.
pub fn add(rng: &mut SimRng) -> (i64, Option<i64>, Option<i64>) {
    let delta = match rng.below(20) {
        0 => i64::MAX - rng.below(3) as i64,
        1 => i64::MIN + rng.below(3) as i64,
        _ => rng.range(0, 21) as i64 - 10,
    };
    let bound = |rng: &mut SimRng| rng.chance(1, 3).then(|| rng.range(0, 31) as i64 - 15);
    (delta, bound(rng), bound(rng))
}

pub fn bound(rng: &mut SimRng) -> Bound<Tuple> {
    match rng.below(3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(small_tuple(rng, 0, 2)),
        _ => Bound::Excluded(small_tuple(rng, 0, 2)),
    }
}

/// From where to where: half the time a prefix, which finds more.
fn bounds(rng: &mut SimRng) -> (Bound<Tuple>, Bound<Tuple>) {
    if rng.chance(1, 2) {
        let p = small_tuple(rng, 0, 1);
        (Bound::Included(p.clone()), Bound::Included(p))
    } else {
        (bound(rng), bound(rng))
    }
}

/// None as often as not, else up to three filters (R-API-12).
fn filters(rng: &mut SimRng) -> Vec<Filter> {
    let n = if rng.chance(1, 2) { 0 } else { rng.range(1, 4) };
    let span = |rng: &mut SimRng| {
        let index = match rng.below(40) {
            0..=9 => None,
            10..=28 => Some("by_t"),
            29..=38 => Some("uniq"),
            _ => Some(*rng.choose(&["late", "nope"])),
        };
        let (start, end) = bounds(rng);
        KeySpan {
            index: index.map(Into::into),
            start,
            end,
        }
    };
    (0..n)
        .map(|_| {
            let none = rng.chance(1, 100);
            let n = if none { 0 } else { rng.range(1, 3) };
            Filter {
                any: (0..n).map(|_| span(rng)).collect(),
                not: rng.chance(1, 4),
            }
        })
        .collect()
}

pub fn scan_request(rng: &mut SimRng) -> ScanRequest {
    let index = match rng.below(4) {
        0 => None,
        1 => Some("by_t".to_string()),
        2 => Some("uniq".to_string()),
        _ => Some(rng.choose(&["late", "nope"]).to_string()),
    };
    let (start, end) = if rng.chance(1, 3) {
        let p = small_tuple(rng, 0, 2);
        (Bound::Included(p.clone()), Bound::Included(p))
    } else {
        (bound(rng), bound(rng))
    };
    ScanRequest {
        keyspace: keyspace(rng),
        index,
        start,
        end,
        reverse: rng.chance(1, 2),
        limit: if rng.chance(1, 50) {
            0
        } else {
            rng.range(1, 6) as u32
        },
        cursor: None,
        filters: filters(rng),
    }
}

/// Results must be identical, except that the free-text detail of some
/// errors may differ.
pub fn same<T: PartialEq + std::fmt::Debug>(a: &Result<T>, b: &Result<T>) -> bool {
    match (a, b) {
        (Ok(x), Ok(y)) => x == y,
        (Err(Error::InvalidArgument(_)), Err(Error::InvalidArgument(_))) => true,
        (Err(Error::Unavailable(_)), Err(Error::Unavailable(_))) => true,
        (Err(Error::UniqueViolation { .. }), Err(Error::UniqueViolation { .. })) => true,
        (Err(x), Err(y)) => x == y,
        _ => false,
    }
}

/// A random transaction: up to 4 conditions on any record, by primary key
/// or unique key, and up to 6 operations, sometimes none.
pub fn txn(rng: &mut SimRng) -> Txn {
    let conditions = (0..rng.below(5))
        .map(|_| TxnCondition {
            keyspace: keyspace(rng),
            target: if rng.chance(3, 4) {
                Target::Pk(pk(rng))
            } else {
                Target::Unique {
                    index: rng.choose(&["uniq", "by_t", "nope"]).to_string(),
                    key: small_tuple(rng, 0, 2),
                }
            },
            cond: cond(rng).unwrap_or(Condition::Exists),
        })
        .collect::<Vec<_>>();
    // Now and then a large one.
    let n = if rng.chance(1, 40) { 300 } else { rng.below(7) };
    let ops = (0..n).map(|_| write_op(rng)).collect();
    Txn { conditions, ops }
}

/// Transaction outcomes must be identical, except for the free-text detail
/// of errors (see [`same`]).
pub fn same_txn(a: &Result<TxnOutcome>, b: &Result<TxnOutcome>) -> bool {
    match (a, b) {
        (Ok(TxnOutcome::Aborted(x)), Ok(TxnOutcome::Aborted(y))) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|((p, e), (q, f))| p == q && same::<()>(&Err(e.clone()), &Err(f.clone())))
        }
        (Ok(x), Ok(y)) => x == y,
        (Err(_), Err(_)) => same::<()>(&a.clone().map(|_| ()), &b.clone().map(|_| ())),
        _ => false,
    }
}

/// Scan through the engine page by page and return everything.
pub fn scan_paged(db: &Db, req: &ScanRequest) -> Result<Vec<ScanItem>> {
    scan_paged_with(|r| db.scan(r), req)
}

/// Every page of a scan made by `scan`.
pub fn scan_paged_with(
    scan: impl Fn(&ScanRequest) -> Result<ScanPage>,
    req: &ScanRequest,
) -> Result<Vec<ScanItem>> {
    let mut req = req.clone();
    let mut out = Vec::new();
    loop {
        let page = scan(&req)?;
        assert!(
            page.items.len() <= req.limit as usize,
            "page larger than limit"
        );
        out.extend(page.items);
        match page.cursor {
            None => return Ok(out),
            Some(c) => req.cursor = Some(c),
        }
    }
}

/// Compare every keyspace and index, and the version counter, of the engine
/// with the model. Returns a description of the first difference.
pub fn state_diff(db: &Db, model: &Model) -> Option<String> {
    if db.last_version() != model.last_version() {
        return Some(format!(
            "last version: engine {} model {}",
            db.last_version(),
            model.last_version()
        ));
    }
    if let Err(e) = db.check_changes().and_then(|()| db.check_expiries()) {
        return Some(e.to_string());
    }
    records_diff(|r| db.scan(r), model)
}

/// Compare every keyspace and index read by `scan` with the model.
pub fn records_diff(
    scan: impl Fn(&ScanRequest) -> Result<ScanPage>,
    model: &Model,
) -> Option<String> {
    for ks in model.keyspace_names() {
        let mut indexes: Vec<Option<String>> = vec![None];
        indexes.extend(model.indexes(&ks).into_iter().map(|i| Some(i.name)));
        for index in indexes {
            let req = ScanRequest {
                keyspace: ks.clone(),
                index: index.clone(),
                start: Bound::Unbounded,
                end: Bound::Unbounded,
                reverse: false,
                limit: 7,
                cursor: None,
                filters: vec![],
            };
            let got = scan_paged_with(&scan, &req);
            let want = model.scan_all(&req);
            if !same(&got, &want) {
                return Some(format!(
                    "state differs in {ks}/{index:?}\n engine: {got:?}\n model:  {want:?}"
                ));
            }
        }
    }
    None
}

pub fn assert_same_state(db: &Db, model: &Model, ctx: &str) {
    if let Some(d) = state_diff(db, model) {
        panic!("{ctx}: {d}");
    }
}

/// Counts the reads of blob files through a wrapped directory.
pub struct CountingVfs {
    pub inner: SimVfs,
    pub blob_reads: Arc<std::sync::atomic::AtomicU64>,
}

struct CountingFile {
    inner: VfsFile,
    reads: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl zeta_core::vfs::File for CountingFile {
    fn len(&self) -> std::io::Result<u64> {
        self.inner.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        if let Some(r) = &self.reads {
            r.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.inner.read(offset, out)
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> std::io::Result<()> {
        self.inner.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        self.inner.write(offset, data)
    }
}

impl zeta_core::vfs::Vfs for CountingVfs {
    fn open(&self, name: &str) -> std::io::Result<VfsFile> {
        let inner = self.inner.open(name)?;
        let reads = name.ends_with(".blob").then(|| self.blob_reads.clone());
        Ok(VfsFile(Arc::new(CountingFile { inner, reads })))
    }
    fn remove(&self, name: &str) -> std::io::Result<()> {
        self.inner.remove(name)
    }
    fn list(&self) -> std::io::Result<Vec<String>> {
        self.inner.list()
    }
    fn sync_dir(&self) -> std::io::Result<()> {
        self.inner.sync_dir()
    }
}
