//! Closed-loop load generator for the standard workloads (SPEC §4.1).
//!
//! `zeta-bench --target zeta --addr HOST:PORT[,HOST:PORT...] [options]`
//! `zeta-bench --target postgres --pg "host=.. user=.. dbname=.." [options]`
//! `zeta-bench --target redis --redis redis://HOST:6379 [options]`
//! `zeta-bench --target sqlite --sqlite PATH [options]` (in-process)
//! `zeta-bench --target tikv --pd HOST:2379 [options]` (transactional API)
//! `zeta-bench --target fdb --fdb PATH/fdb.cluster [options]` (needs `--features fdb`)
//!
//! Dataset: `records` rows with a 1 KiB random value, a non-unique tenant key
//! (100 records per tenant) and a unique external id. Workloads:
//! W1 point read, W2 insert with 2 secondary keys, W3 value update,
//! W4 100-record index range scan, W5 mixed (70% W1, 20% W3, 5% W2, 5% W4).
//! W7 ledger transfer (Zeta and Postgres only): move a random amount
//! between two of `records` accounts and record the transfer, all or
//! nothing, never overdrawing; afterwards the money in all accounts must
//! add up to what it started as. W7z is W7 with both accounts drawn from
//! a Zipf distribution (theta 0.99), so a few accounts are hot.
//!
//! `--concurrency` clients each wait for their replies; with `--inflight K`
//! each keeps K requests outstanding on its own connection handle (Zeta's
//! client and tokio-postgres pipeline them), as an application with a few
//! connections and many concurrent requests does.
//!
//! Note: a closed loop understates tail latency under overload (coordinated
//! omission). Good enough to compare two systems under the same driver.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use zeta_client::Client;
use zeta_core::rng::SimRng;
use zeta_core::{
    Condition, CounterChange, IndexDef, IndexKey, ScanRequest, Txn, TxnOutcome, TxnPart, WriteOp,
    tuple,
};

const PER_TENANT: u64 = 100;
const KS: &str = "bench";
/// Zeta only: how many keyspaces the dataset is spread over (`--keyspaces`),
/// so that a cluster of several ranges spreads its load (R-PART-5).
static KEYSPACES: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

/// The keyspace holding tenant `t`: `bench` with one keyspace, otherwise
/// `bench{t mod keyspaces}`, so a tenant's scan stays in one keyspace.
fn ks(tenant: u64) -> String {
    match KEYSPACES.get().copied().unwrap_or(1) {
        1 => KS.to_string(),
        n => format!("{KS}{}", tenant % n),
    }
}
/// W7: account id → balance in counter `BALANCE` (R-API-7), with an empty
/// value; transfer id → debit account, credit account and amount.
const ACCOUNTS: &str = "accounts";
const TRANSFERS: &str = "transfers";
const OPENING_BALANCE: u64 = 1_000_000;
const BALANCE: u32 = 0;

#[derive(Clone)]
struct Opts {
    target: String,
    /// Zeta node addresses (any subset of the cluster).
    addrs: Vec<String>,
    pg: String,
    redis: String,
    /// After each Redis write, wait until it is in the append-only file on
    /// this many nodes: the primary and this many replicas (WAITAOF).
    redis_waitaof: Option<(u32, u32)>,
    sqlite: String,
    pd: String,
    fdb: String,
    workloads: Vec<String>,
    duration: Duration,
    warmup: Duration,
    concurrency: usize,
    /// Requests each client keeps outstanding on its own connection
    /// handle: 1 is a client that waits for each reply.
    inflight: usize,
    connections: usize,
    keyspaces: u64,
    records: u64,
    value_size: usize,
    load: bool,
    out: Option<String>,
    label: String,
}

fn parse() -> Opts {
    let mut o = Opts {
        target: "zeta".into(),
        addrs: vec!["127.0.0.1:7400".into()],
        pg: "host=127.0.0.1 user=postgres password=postgres dbname=postgres".into(),
        redis: "redis://127.0.0.1:6379".into(),
        redis_waitaof: None,
        sqlite: "bench.sqlite".into(),
        pd: "127.0.0.1:2379".into(),
        fdb: "/etc/foundationdb/fdb.cluster".into(),
        workloads: vec![
            "w1".into(),
            "w2".into(),
            "w3".into(),
            "w4".into(),
            "w5".into(),
        ],
        duration: Duration::from_secs(30),
        warmup: Duration::from_secs(5),
        concurrency: 64,
        inflight: 1,
        connections: 8,
        keyspaces: 1,
        records: 100_000,
        value_size: 1024,
        load: true,
        out: None,
        label: String::new(),
    };
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut v = || args.next().unwrap_or_else(|| panic!("{a} needs a value"));
        match a.as_str() {
            "--target" => o.target = v(),
            "--addr" => o.addrs = v().split(',').map(str::to_string).collect(),
            "--pg" => o.pg = v(),
            "--redis" => o.redis = v(),
            "--redis-waitaof" => {
                let v = v();
                let (l, r) = v.split_once(',').expect("--redis-waitaof LOCAL,REPLICAS");
                o.redis_waitaof = Some((l.parse().expect("local"), r.parse().expect("replicas")));
            }
            "--sqlite" => o.sqlite = v(),
            "--pd" => o.pd = v(),
            "--fdb" => o.fdb = v(),
            "--workload" => o.workloads = v().split(',').map(str::to_string).collect(),
            "--duration" => o.duration = Duration::from_secs(v().parse().expect("--duration")),
            "--warmup" => o.warmup = Duration::from_secs(v().parse().expect("--warmup")),
            "--concurrency" => o.concurrency = v().parse().expect("--concurrency"),
            "--inflight" => o.inflight = v().parse().expect("--inflight"),
            "--connections" => o.connections = v().parse().expect("--connections"),
            "--records" => o.records = v().parse().expect("--records"),
            "--keyspaces" => o.keyspaces = v().parse().expect("--keyspaces"),
            "--value-size" => o.value_size = v().parse().expect("--value-size"),
            "--no-load" => o.load = false,
            "--out" => o.out = Some(v()),
            "--label" => o.label = v(),
            _ => panic!("unknown argument {a}"),
        }
    }
    o
}

enum Op {
    Read(u64),
    Insert(u64),
    Update(u64),
    Scan(u64),
    Transfer {
        id: u64,
        debit: u64,
        credit: u64,
        amount: u64,
    },
}

/// The transfer record: debit, credit, amount.
fn transfer_value(debit: u64, credit: u64, amount: u64) -> Vec<u8> {
    [debit, credit, amount]
        .iter()
        .flat_map(|v| v.to_be_bytes())
        .collect()
}

/// A W7 transfer on Zeta: one transaction of two checked adds and the
/// transfer record (R-API-7). The debit may not go below zero; if it
/// would, the transaction aborts and nothing changes, which is a valid
/// outcome. No read and no version condition, so concurrent transfers on
/// the same account never conflict and nothing is retried: one round trip.
async fn zeta_transfer(
    c: &Client,
    id: u64,
    debit: u64,
    credit: u64,
    amount: u64,
) -> Result<(), String> {
    let amount = amount as i64;
    let add = |pk: u64, change: CounterChange| WriteOp::Add {
        keyspace: ACCOUNTS.into(),
        pk: tuple![pk],
        changes: vec![change],
        cond: None,
    };
    let txn = Txn {
        conditions: vec![],
        ops: vec![
            add(debit, CounterChange::new(BALANCE, -amount).min(0)),
            add(credit, CounterChange::new(BALANCE, amount)),
            WriteOp::Put {
                keyspace: TRANSFERS.into(),
                pk: tuple![id],
                value: transfer_value(debit, credit, amount as u64),
                keys: None,
                cond: Some(Condition::NotExists),
            },
        ],
    };
    match c.txn(&txn).await.map_err(|e| e.to_string())? {
        TxnOutcome::Committed(_) => Ok(()),
        // Insufficient funds.
        TxnOutcome::Aborted(failed)
            if matches!(
                failed.as_slice(),
                [(TxnPart::Op(0), zeta_core::Error::OutOfRange { .. })]
            ) =>
        {
            Ok(())
        }
        TxnOutcome::Aborted(failed) => Err(format!("transfer {id} failed: {failed:?}")),
    }
}

/// Zipf's exponent for W7z: YCSB's default, under which the hottest of
/// 200,000 accounts takes about 8% of the draws.
const ZIPF_THETA: f64 = 0.99;

/// An account drawn from a Zipf distribution over `0..n`, account 0 the
/// hottest. The cumulative weights are computed once per `n`.
fn zipf(rng: &mut SimRng, n: u64) -> u64 {
    static CDF: std::sync::OnceLock<Vec<f64>> = std::sync::OnceLock::new();
    let cdf = CDF.get_or_init(|| {
        let mut acc = 0.0;
        let mut cdf: Vec<f64> = (0..n)
            .map(|i| {
                acc += 1.0 / ((i + 1) as f64).powf(ZIPF_THETA);
                acc
            })
            .collect();
        for c in &mut cdf {
            *c /= acc;
        }
        cdf
    });
    assert_eq!(cdf.len() as u64, n, "one account count per run");
    let u = rng.below(1 << 53) as f64 / (1u64 << 53) as f64;
    cdf.partition_point(|&c| c < u).min(cdf.len() - 1) as u64
}

fn pick(w: &str, rng: &mut SimRng, records: u64, next_id: &AtomicU64) -> Op {
    let w = if w == "w5" {
        match rng.below(100) {
            0..=69 => "w1",
            70..=89 => "w3",
            90..=94 => "w2",
            _ => "w4",
        }
    } else {
        w
    };
    match w {
        "w1" => Op::Read(rng.range(0, records)),
        "w2" => Op::Insert(next_id.fetch_add(1, Ordering::Relaxed)),
        "w3" => Op::Update(rng.range(0, records)),
        "w4" => Op::Scan(rng.range(0, records / PER_TENANT)),
        "w7" | "w7z" => {
            let (debit, credit) = if w == "w7z" {
                // Hot accounts: both ends drawn from a Zipf distribution,
                // as payments to and from popular merchants are.
                let debit = zipf(rng, records);
                let mut credit = zipf(rng, records);
                while credit == debit {
                    credit = zipf(rng, records);
                }
                (debit, credit)
            } else {
                let debit = rng.range(0, records);
                (debit, (debit + rng.range(1, records)) % records)
            };
            Op::Transfer {
                id: next_id.fetch_add(1, Ordering::Relaxed),
                debit,
                credit,
                amount: rng.range(1, 101),
            }
        }
        _ => panic!("unknown workload {w}"),
    }
}

/// One connection's worth of operations against a target.
enum Driver {
    Zeta(Client),
    Pg(Arc<tokio_postgres::Client>, Arc<PgStatements>),
    Redis(
        redis::aio::MultiplexedConnection,
        Arc<RedisScripts>,
        Option<(u32, u32)>,
    ),
    Sqlite(Arc<std::sync::Mutex<rusqlite::Connection>>),
    Tikv(Arc<tikv_client::TransactionClient>),
    Fdb(Arc<fdb::Db>),
}

/// TiKV keys: `r{id}` → version (8 bytes) ‖ value; `t{tenant}{id}` → empty;
/// `e{ext}` → id. Integers are big-endian, so ranges sort numerically. Each
/// write is one optimistic transaction, as TiDB would issue it.
mod tk {
    pub fn rec(id: u64) -> Vec<u8> {
        let mut k = b"r".to_vec();
        k.extend_from_slice(&id.to_be_bytes());
        k
    }
    pub fn tenant(t: u64, id: u64) -> Vec<u8> {
        let mut k = b"t".to_vec();
        k.extend_from_slice(&t.to_be_bytes());
        k.extend_from_slice(&id.to_be_bytes());
        k
    }
    pub fn ext(id: u64) -> Vec<u8> {
        format!("eext-{id}").into_bytes()
    }
}

/// FoundationDB keys: `r{id}` → version (8 bytes) ‖ value; `t{tenant}{id}` →
/// empty; `eext-{id}` → id (the same layout as the TiKV target, so the
/// stores hold the same bytes). Every operation is one transaction retried by
/// the client library's own retry loop, as FoundationDB applications are
/// meant to be written: records and both index entries are written in the
/// same transaction, so a commit is serializable and, once acknowledged,
/// fsynced by the transaction log. A read is a snapshot read in a fresh
/// transaction (one read-version round trip); W4 reads the index range, then
/// issues all point reads at once.
#[cfg(feature = "fdb")]
mod fdb {
    use super::{Op, PER_TENANT, tk};
    use foundationdb::options::{DatabaseOption, StreamingMode};
    use foundationdb::{Database, FdbBindingError, KeySelector, RangeOption};

    pub struct Db(Database);

    impl Db {
        pub fn open(cluster_file: &str) -> Db {
            let db = Database::from_path(cluster_file).expect("open foundationdb");
            // Without a timeout the client retries an unreachable cluster
            // forever; a transaction also cannot run past 5 s server-side.
            db.set_option(DatabaseOption::TransactionTimeout(10_000))
                .expect("transaction timeout");
            Db(db)
        }

        /// Start from an empty database.
        pub async fn clear(&self) {
            self.0
                .run(|trx, _| async move {
                    trx.clear_range(b"", b"\xff");
                    Ok::<_, FdbBindingError>(())
                })
                .await
                .expect("clear foundationdb");
        }

        pub async fn run(&self, op: &Op, value: Vec<u8>) -> Result<(), String> {
            let r: Result<(), FdbBindingError> = match *op {
                Op::Read(id) => {
                    async {
                        let trx = self.0.create_trx()?;
                        let v = trx.get(&tk::rec(id), true).await?;
                        assert!(v.is_some(), "missing {id}");
                        Ok(())
                    }
                    .await
                }
                Op::Insert(id) => {
                    self.0
                        .run(|trx, _| {
                            let value = &value;
                            async move {
                                let (rec, ext) = (tk::rec(id), tk::ext(id));
                                // Unique keys: read them (adding read conflict
                                // ranges) before writing, like an INSERT does.
                                let (a, b) = (trx.get(&rec, false), trx.get(&ext, false));
                                let (a, b) = (a.await?, b.await?);
                                assert!(a.is_none() && b.is_none(), "duplicate {id}");
                                let mut v = 1u64.to_be_bytes().to_vec();
                                v.extend_from_slice(value);
                                trx.set(&rec, &v);
                                trx.set(&ext, &id.to_be_bytes());
                                trx.set(&tk::tenant(id / PER_TENANT, id), b"");
                                Ok::<_, FdbBindingError>(())
                            }
                        })
                        .await
                }
                Op::Update(id) => {
                    self.0
                        .run(|trx, _| {
                            let value = &value;
                            async move {
                                let rec = tk::rec(id);
                                let old = trx.get(&rec, false).await?.expect("record exists");
                                let ver = u64::from_be_bytes(old[..8].try_into().expect("8 bytes"));
                                let mut v = (ver + 1).to_be_bytes().to_vec();
                                v.extend_from_slice(value);
                                trx.set(&rec, &v);
                                Ok::<_, FdbBindingError>(())
                            }
                        })
                        .await
                }
                Op::Scan(tenant) => {
                    async {
                        let trx = self.0.create_trx()?;
                        let (begin, end) = (tk::tenant(tenant, 0), tk::tenant(tenant + 1, 0));
                        let mut opt = RangeOption::from((
                            KeySelector::first_greater_or_equal(&begin[..]),
                            KeySelector::first_greater_or_equal(&end[..]),
                        ));
                        opt.limit = Some(PER_TENANT as usize);
                        opt.mode = StreamingMode::Exact;
                        let kvs = trx.get_range(&opt, 1, true).await?;
                        // Start every point read before waiting for any.
                        let reads: Vec<_> = kvs
                            .iter()
                            .map(|kv| {
                                let id = u64::from_be_bytes(
                                    kv.key()[9..17].try_into().expect("8 bytes"),
                                );
                                trx.get(&tk::rec(id), true)
                            })
                            .collect();
                        for r in reads {
                            assert!(r.await?.is_some(), "dangling index entry");
                        }
                        Ok(())
                    }
                    .await
                }
                Op::Transfer { .. } => unreachable!("W7 runs only on zeta and postgres"),
            };
            r.map_err(|e| e.to_string())
        }
    }
}

#[cfg(not(feature = "fdb"))]
mod fdb {
    use super::Op;

    pub struct Db;

    impl Db {
        pub fn open(_: &str) -> Db {
            panic!("zeta-bench was built without the `fdb` feature");
        }
        pub async fn clear(&self) {}
        pub async fn run(&self, _: &Op, _: Vec<u8>) -> Result<(), String> {
            unreachable!()
        }
    }
}

/// Redis has no secondary indexes: a record is a hash `r:{id}` (val, ver),
/// the tenant index a sorted set `t:{tenant}`, the unique index a key
/// `e:{ext}`. Each operation is one server-side script, so it is atomic and
/// takes one round trip, like the other systems.
struct RedisScripts {
    insert: redis::Script,
    update: redis::Script,
    scan: redis::Script,
}

impl RedisScripts {
    fn new() -> Self {
        RedisScripts {
            // KEYS: record, ext key, tenant set. ARGV: id, value.
            insert: redis::Script::new(
                "if redis.call('EXISTS', KEYS[1]) == 1 then return redis.error_reply('exists') end
                 if redis.call('SET', KEYS[2], ARGV[1], 'NX') == false then return redis.error_reply('dup ext') end
                 redis.call('HSET', KEYS[1], 'val', ARGV[2], 'ver', 1)
                 redis.call('ZADD', KEYS[3], ARGV[1], ARGV[1])
                 return 1",
            ),
            update: redis::Script::new(
                "if redis.call('EXISTS', KEYS[1]) == 0 then return redis.error_reply('missing') end
                 redis.call('HSET', KEYS[1], 'val', ARGV[1])
                 return redis.call('HINCRBY', KEYS[1], 'ver', 1)",
            ),
            // KEYS: tenant set. Returns up to 100 records in id order.
            scan: redis::Script::new(
                "local ids = redis.call('ZRANGE', KEYS[1], 0, 99)
                 local out = {}
                 for i, id in ipairs(ids) do out[i] = redis.call('HGETALL', 'r:' .. id) end
                 return out",
            ),
        }
    }
}

struct PgStatements {
    read: tokio_postgres::Statement,
    insert: tokio_postgres::Statement,
    update: tokio_postgres::Statement,
    scan: tokio_postgres::Statement,
    transfer: tokio_postgres::Statement,
}

impl Driver {
    async fn run(&self, op: &Op, value: Vec<u8>) -> Result<(), String> {
        match self {
            Driver::Zeta(c) => match *op {
                Op::Read(id) => c
                    .get(&ks(id / PER_TENANT), &tuple![id])
                    .await
                    .map(|r| assert!(r.is_some(), "missing {id}")),
                Op::Insert(id) => c
                    .write(&WriteOp::Put {
                        keyspace: ks(id / PER_TENANT),
                        pk: tuple![id],
                        value,
                        keys: Some(vec![
                            IndexKey::new("by_tenant", tuple![id / PER_TENANT]),
                            IndexKey::new("by_ext", tuple![format!("ext-{id}")]),
                        ]),
                        cond: Some(Condition::NotExists),
                    })
                    .await
                    .map(|_| ()),
                Op::Update(id) => c
                    .put(&ks(id / PER_TENANT), tuple![id], value)
                    .await
                    .map(|_| ()),
                Op::Scan(t) => c
                    .scan(&ScanRequest::prefix(
                        ks(t),
                        Some("by_tenant"),
                        tuple![t],
                        100,
                    ))
                    .await
                    .map(|_| ()),
                Op::Transfer {
                    id,
                    debit,
                    credit,
                    amount,
                } => {
                    return zeta_transfer(c, id, debit, credit, amount).await;
                }
            }
            .map_err(|e| e.to_string()),
            Driver::Pg(c, s) => match *op {
                Op::Read(id) => c.query_one(&s.read, &[&(id as i64)]).await.map(|_| ()),
                Op::Insert(id) => c
                    .execute(
                        &s.insert,
                        &[
                            &(id as i64),
                            &((id / PER_TENANT) as i64),
                            &format!("ext-{id}"),
                            &value,
                        ],
                    )
                    .await
                    .map(|_| ()),
                Op::Update(id) => c
                    .execute(&s.update, &[&(id as i64), &value])
                    .await
                    .map(|_| ()),
                Op::Scan(t) => c.query(&s.scan, &[&(t as i64)]).await.map(|_| ()),
                Op::Transfer {
                    id,
                    debit,
                    credit,
                    amount,
                } => match c
                    .execute(
                        &s.transfer,
                        &[
                            &(debit as i64),
                            &(credit as i64),
                            &(amount as i64),
                            &(id as i64),
                        ],
                    )
                    .await
                {
                    Ok(_) => Ok(()),
                    // Insufficient funds: a valid outcome that changes nothing.
                    Err(e)
                        if e.code() == Some(&tokio_postgres::error::SqlState::CHECK_VIOLATION) =>
                    {
                        Ok(())
                    }
                    Err(e) => Err(e),
                },
            }
            .map_err(|e| e.to_string()),
            Driver::Redis(c, s, waitaof) => {
                let mut c = c.clone();
                let r = match *op {
                    Op::Read(id) => redis::cmd("HGETALL")
                        .arg(format!("r:{id}"))
                        .query_async::<Vec<Vec<u8>>>(&mut c)
                        .await
                        .map(|r| assert!(!r.is_empty(), "missing {id}")),
                    Op::Insert(id) => s
                        .insert
                        .key(format!("r:{id}"))
                        .key(format!("e:ext-{id}"))
                        .key(format!("t:{}", id / PER_TENANT))
                        .arg(id)
                        .arg(value)
                        .invoke_async::<i64>(&mut c)
                        .await
                        .map(|_| ()),
                    Op::Update(id) => s
                        .update
                        .key(format!("r:{id}"))
                        .arg(value)
                        .invoke_async::<i64>(&mut c)
                        .await
                        .map(|_| ()),
                    Op::Scan(t) => s
                        .scan
                        .key(format!("t:{t}"))
                        .invoke_async::<Vec<Vec<Vec<u8>>>>(&mut c)
                        .await
                        .map(|_| ()),
                    Op::Transfer { .. } => unreachable!("W7 runs only on zeta and postgres"),
                }
                .map_err(|e| e.to_string());
                // A write counts once it is durable on enough nodes. This
                // connection serves one client at a time, so WAITAOF waits
                // for exactly this write.
                match (r, waitaof, op) {
                    (Ok(()), Some((local, replicas)), Op::Insert(_) | Op::Update(_)) => {
                        redis::cmd("WAITAOF")
                            .arg(*local)
                            .arg(*replicas)
                            .arg(5000)
                            .query_async::<(u32, u32)>(&mut c)
                            .await
                            .map_err(|e| e.to_string())
                            .and_then(|(l, r)| {
                                if l >= *local && r >= *replicas {
                                    Ok(())
                                } else {
                                    Err(format!("WAITAOF: {l} local, {r} replicas"))
                                }
                            })
                    }
                    (r, ..) => r,
                }
            }
            Driver::Tikv(c) => {
                use tikv_client::TransactionOptions;
                let r: Result<(), tikv_client::Error> = async {
                    match *op {
                        Op::Read(id) => {
                            let ts = c.current_timestamp().await?;
                            let mut s = c.snapshot(ts, TransactionOptions::new_optimistic());
                            assert!(s.get(tk::rec(id)).await?.is_some(), "missing {id}");
                        }
                        Op::Insert(id) => {
                            let mut t = c.begin_optimistic().await?;
                            let mut v = 1u64.to_be_bytes().to_vec();
                            v.extend_from_slice(&value);
                            t.insert(tk::rec(id), v).await?;
                            t.insert(tk::ext(id), id.to_be_bytes().to_vec()).await?;
                            t.put(tk::tenant(id / PER_TENANT, id), Vec::new()).await?;
                            t.commit().await?;
                        }
                        Op::Update(id) => {
                            let mut t = c.begin_optimistic().await?;
                            let old = t.get(tk::rec(id)).await?.expect("record exists");
                            let ver = u64::from_be_bytes(old[..8].try_into().expect("8 bytes"));
                            let mut v = (ver + 1).to_be_bytes().to_vec();
                            v.extend_from_slice(&value);
                            t.put(tk::rec(id), v).await?;
                            t.commit().await?;
                        }
                        Op::Scan(tenant) => {
                            let ts = c.current_timestamp().await?;
                            let mut s = c.snapshot(ts, TransactionOptions::new_optimistic());
                            let ids: Vec<_> = s
                                .scan_keys(tk::tenant(tenant, 0)..tk::tenant(tenant + 1, 0), 100)
                                .await?
                                .map(|k| {
                                    let k: Vec<u8> = k.into();
                                    tk::rec(u64::from_be_bytes(
                                        k[9..17].try_into().expect("8 bytes"),
                                    ))
                                })
                                .collect();
                            let _ = s.batch_get(ids).await?.count();
                        }
                        Op::Transfer { .. } => unreachable!("W7 runs only on zeta and postgres"),
                    }
                    Ok(())
                }
                .await;
                r.map_err(|e| e.to_string())
            }
            Driver::Fdb(db) => db.run(op, value).await,
            Driver::Sqlite(c) => {
                let (c, id_or_t) = (
                    c.clone(),
                    match *op {
                        Op::Read(i) | Op::Insert(i) | Op::Update(i) | Op::Scan(i) => i as i64,
                        Op::Transfer { .. } => unreachable!("W7 runs only on zeta and postgres"),
                    },
                );
                let kind = match op {
                    Op::Read(_) => 0,
                    Op::Insert(_) => 1,
                    Op::Update(_) => 2,
                    Op::Scan(_) => 3,
                    Op::Transfer { .. } => unreachable!("W7 runs only on zeta and postgres"),
                };
                tokio::task::spawn_blocking(move || {
                    let c = c.lock().expect("sqlite lock");
                    match kind {
                        0 => c
                            .prepare_cached("SELECT id, tenant, ext, version, value FROM bench WHERE id = ?1")?
                            .query_row([id_or_t], |r| r.get::<_, Vec<u8>>(4))
                            .map(|_| ()),
                        1 => c
                            .prepare_cached("INSERT INTO bench (id, tenant, ext, version, value) VALUES (?1, ?2, ?3, 1, ?4)")?
                            .execute(rusqlite::params![
                                id_or_t,
                                id_or_t / PER_TENANT as i64,
                                format!("ext-{id_or_t}"),
                                value
                            ])
                            .map(|_| ()),
                        2 => c
                            .prepare_cached("UPDATE bench SET value = ?2, version = version + 1 WHERE id = ?1")?
                            .execute(rusqlite::params![id_or_t, value])
                            .map(|_| ()),
                        _ => {
                            let mut s = c.prepare_cached(
                                "SELECT id, tenant, ext, version, value FROM bench WHERE tenant = ?1 ORDER BY id LIMIT 100",
                            )?;
                            let mut rows = s.query([id_or_t])?;
                            while rows.next()?.is_some() {}
                            Ok(())
                        }
                    }
                })
                .await
                .expect("sqlite task")
                .map_err(|e| e.to_string())
            }
        }
    }
}

fn open_sqlite(o: &Opts) -> rusqlite::Connection {
    let c = rusqlite::Connection::open(&o.sqlite).expect("open sqlite");
    // Durable like the others: WAL, fsync on every commit.
    c.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=60000; PRAGMA cache_size=-262144;",
    )
    .expect("sqlite pragmas");
    c
}

async fn connect_pg(o: &Opts) -> Driver {
    let (client, conn) = tokio_postgres::connect(&o.pg, tokio_postgres::NoTls)
        .await
        .expect("connect to postgres");
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            eprintln!("postgres connection error: {e}");
        }
    });
    let s = PgStatements {
        read: client.prepare("SELECT id, tenant, ext, version, value FROM bench WHERE id = $1").await.unwrap(),
        insert: client
            .prepare("INSERT INTO bench (id, tenant, ext, version, value) VALUES ($1, $2, $3, 1, $4)")
            .await
            .unwrap(),
        update: client.prepare("UPDATE bench SET value = $2, version = version + 1 WHERE id = $1").await.unwrap(),
        scan: client
            .prepare("SELECT id, tenant, ext, version, value FROM bench WHERE tenant = $1 ORDER BY id LIMIT 100")
            .await
            .unwrap(),
        // One round trip. Both rows are locked in index order, so opposite
        // transfers cannot deadlock; the CHECK constraint refuses an
        // overdraft, which aborts the whole statement.
        transfer: client
            .prepare(
                "WITH u AS (UPDATE accounts SET balance = balance + CASE WHEN id = $1 THEN -$3::bigint ELSE $3::bigint END
                            WHERE id IN ($1, $2) RETURNING id)
                 INSERT INTO transfers (id, debit, credit, amount)
                 SELECT $4, $1, $2, $3 WHERE (SELECT count(*) FROM u) = 2",
            )
            .await
            .unwrap(),
    };
    Driver::Pg(Arc::new(client), Arc::new(s))
}

async fn drivers(o: &Opts) -> Vec<Driver> {
    if o.target == "zeta" {
        let mut v = Vec::new();
        for _ in 0..o.connections {
            v.push(Driver::Zeta(
                Client::connect_cluster(&o.addrs)
                    .await
                    .expect("connect to zeta")
                    .with_timeout(Duration::from_secs(10)),
            ));
        }
        v
    } else if o.target == "redis" {
        let client = redis::Client::open(o.redis.as_str()).expect("redis url");
        let scripts = Arc::new(RedisScripts::new());
        let mut v = Vec::new();
        for _ in 0..o.connections {
            // The client's own 500 ms response timeout would fail writes
            // that WAITAOF holds for fsyncs on two nodes; allow what the
            // latency histogram can record.
            let cfg = redis::AsyncConnectionConfig::new()
                .set_response_timeout(Some(Duration::from_secs(60)));
            let c = client
                .get_multiplexed_async_connection_with_config(&cfg)
                .await
                .expect("connect to redis");
            v.push(Driver::Redis(c, scripts.clone(), o.redis_waitaof));
        }
        v
    } else if o.target == "tikv" {
        // The client multiplexes; share one per connection slot.
        let mut v = Vec::new();
        for _ in 0..o.connections {
            let c = tikv_client::TransactionClient::new(vec![o.pd.clone()])
                .await
                .expect("connect to tikv");
            v.push(Driver::Tikv(Arc::new(c)));
        }
        v
    } else if o.target == "fdb" {
        // The client library has one network thread and multiplexes every
        // transaction over it; each handle opens its own cluster connection.
        (0..o.connections)
            .map(|_| Driver::Fdb(Arc::new(fdb::Db::open(&o.fdb))))
            .collect()
    } else if o.target == "sqlite" {
        // One connection per concurrent request; SQLite serializes writers.
        (0..o.concurrency)
            .map(|_| Driver::Sqlite(Arc::new(std::sync::Mutex::new(open_sqlite(o)))))
            .collect()
    } else {
        // Postgres needs a connection per concurrent request.
        let mut v = Vec::new();
        for _ in 0..o.concurrency {
            v.push(connect_pg(o).await);
        }
        v
    }
}

async fn setup(o: &Opts) {
    if o.target == "zeta" {
        let c = Client::connect_cluster(&o.addrs).await.expect("connect");
        for t in 0..o.keyspaces {
            c.create_keyspace(
                &ks(t),
                &[
                    IndexDef::new("by_tenant", false),
                    IndexDef::new("by_ext", true),
                ],
            )
            .await
            .expect("create keyspace");
        }
        c.create_keyspace(ACCOUNTS, &[])
            .await
            .expect("create keyspace");
        c.create_keyspace(TRANSFERS, &[])
            .await
            .expect("create keyspace");
    } else if o.target == "redis" {
        let client = redis::Client::open(o.redis.as_str()).expect("redis url");
        let mut c = client
            .get_multiplexed_async_connection()
            .await
            .expect("connect to redis");
        redis::cmd("FLUSHALL")
            .query_async::<()>(&mut c)
            .await
            .expect("flush redis");
    } else if o.target == "tikv" {
        // A fresh store needs no schema.
    } else if o.target == "fdb" {
        fdb::Db::open(&o.fdb).clear().await;
    } else if o.target == "sqlite" {
        let _ = std::fs::remove_file(&o.sqlite);
        open_sqlite(o)
            .execute_batch(
                "CREATE TABLE bench (id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, ext TEXT NOT NULL UNIQUE,
                                     version INTEGER NOT NULL, value BLOB NOT NULL);
                 CREATE INDEX bench_tenant ON bench (tenant, id);",
            )
            .expect("create sqlite table");
    } else {
        let (client, conn) = tokio_postgres::connect(&o.pg, tokio_postgres::NoTls)
            .await
            .expect("connect to postgres");
        tokio::spawn(conn);
        client
            .batch_execute(
                "DROP TABLE IF EXISTS bench, accounts, transfers;
                 CREATE TABLE bench (id bigint PRIMARY KEY, tenant bigint NOT NULL, ext text NOT NULL UNIQUE,
                                     version bigint NOT NULL, value bytea NOT NULL);
                 CREATE INDEX bench_tenant ON bench (tenant, id);
                 CREATE TABLE accounts (id bigint PRIMARY KEY, balance bigint NOT NULL CHECK (balance >= 0));
                 CREATE TABLE transfers (id bigint PRIMARY KEY, debit bigint NOT NULL, credit bigint NOT NULL,
                                         amount bigint NOT NULL);",
            )
            .await
            .expect("create table");
    }
}

async fn load(o: &Opts, drivers: &Arc<Vec<Driver>>) {
    let t0 = Instant::now();
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for i in 0..o.concurrency {
        let (d, next, o) = (drivers.clone(), next.clone(), o.clone());
        tasks.push(tokio::spawn(async move {
            let mut rng = SimRng::new(i as u64 + 1000);
            let d = &d[i % d.len()];
            loop {
                let id = next.fetch_add(1, Ordering::Relaxed);
                if id >= o.records {
                    break;
                }
                d.run(&Op::Insert(id), rng.bytes(o.value_size))
                    .await
                    .expect("load insert");
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    eprintln!(
        "loaded {} records in {:.1}s",
        o.records,
        t0.elapsed().as_secs_f64()
    );
}

/// W7: open `records` accounts, each with the same balance.
async fn load_accounts(o: &Opts) {
    let t0 = Instant::now();
    if o.target == "zeta" {
        let c = Client::connect_cluster(&o.addrs).await.expect("connect");
        let next = Arc::new(AtomicU64::new(0));
        let mut tasks = Vec::new();
        for _ in 0..o.concurrency.min(16) {
            let (c, next, records) = (c.clone(), next.clone(), o.records);
            tasks.push(tokio::spawn(async move {
                loop {
                    // One transaction per 125 accounts, two operations
                    // each, under the limit of 256.
                    let from = next.fetch_add(125, Ordering::Relaxed);
                    if from >= records {
                        break;
                    }
                    let ops = (from..(from + 125).min(records))
                        .flat_map(|id| {
                            [
                                WriteOp::Put {
                                    keyspace: ACCOUNTS.into(),
                                    pk: tuple![id],
                                    value: Vec::new(),
                                    keys: None,
                                    cond: Some(Condition::NotExists),
                                },
                                WriteOp::Add {
                                    keyspace: ACCOUNTS.into(),
                                    pk: tuple![id],
                                    changes: vec![CounterChange::new(
                                        BALANCE,
                                        OPENING_BALANCE as i64,
                                    )],
                                    cond: None,
                                },
                            ]
                        })
                        .collect();
                    let txn = Txn {
                        conditions: vec![],
                        ops,
                    };
                    match c.txn(&txn).await.expect("load accounts") {
                        TxnOutcome::Committed(_) => {}
                        TxnOutcome::Aborted(f) => panic!("loading accounts failed: {f:?}"),
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
    } else {
        let (client, conn) = tokio_postgres::connect(&o.pg, tokio_postgres::NoTls)
            .await
            .expect("connect to postgres");
        tokio::spawn(conn);
        client
            .execute(
                "INSERT INTO accounts SELECT g, $2::bigint FROM generate_series(0::bigint, $1::bigint - 1) g",
                &[&(o.records as i64), &(OPENING_BALANCE as i64)],
            )
            .await
            .expect("load accounts");
        client
            .batch_execute("ANALYZE accounts")
            .await
            .expect("analyze");
    }
    eprintln!(
        "opened {} accounts in {:.1}s",
        o.records,
        t0.elapsed().as_secs_f64()
    );
}

/// W7: no money was made or lost, and every transfer was recorded once.
async fn check_ledger(o: &Opts) {
    let (mut total, mut accounts) = (0u128, 0u64);
    let transfers = if o.target == "zeta" {
        let c = Client::connect_cluster(&o.addrs).await.expect("connect");
        let all = |ks: &str| ScanRequest {
            keyspace: ks.into(),
            index: None,
            start: std::ops::Bound::Unbounded,
            end: std::ops::Bound::Unbounded,
            reverse: false,
            limit: 1000,
            cursor: None,
        };
        let mut req = all(ACCOUNTS);
        loop {
            let page = c.scan(&req).await.expect("scan accounts");
            for item in &page.items {
                total += u128::try_from(item.record.counters[BALANCE as usize])
                    .expect("a balance never goes below zero");
                accounts += 1;
            }
            match page.cursor {
                Some(cur) => req.cursor = Some(cur),
                None => break,
            }
        }
        let mut req = all(TRANSFERS);
        let mut n = 0u64;
        loop {
            let page = c.scan(&req).await.expect("scan transfers");
            n += page.items.len() as u64;
            match page.cursor {
                Some(cur) => req.cursor = Some(cur),
                None => break,
            }
        }
        n
    } else {
        let (client, conn) = tokio_postgres::connect(&o.pg, tokio_postgres::NoTls)
            .await
            .expect("connect to postgres");
        tokio::spawn(conn);
        let row = client
            .query_one("SELECT sum(balance)::bigint, count(*) FROM accounts", &[])
            .await
            .expect("sum balances");
        total = row.get::<_, i64>(0) as u128;
        accounts = row.get::<_, i64>(1) as u64;
        let row = client
            .query_one("SELECT count(*) FROM transfers", &[])
            .await
            .expect("count transfers");
        row.get::<_, i64>(0) as u64
    };
    let want = o.records as u128 * OPENING_BALANCE as u128;
    assert_eq!(accounts, o.records, "accounts lost or made");
    assert_eq!(total, want, "money lost or made");
    eprintln!(
        "ledger: {accounts} accounts hold {total} as they should; {transfers} transfers recorded"
    );
}

async fn run_workload(o: &Opts, w: &str, drivers: &Arc<Vec<Driver>>, next_id: &Arc<AtomicU64>) {
    let start = Instant::now();
    let measure_from = start + o.warmup;
    let end = measure_from + o.duration;
    let mut tasks = Vec::new();
    // Each client's outstanding requests are loops of their own on the
    // client's connection handle, which pipelines them.
    for i in 0..o.concurrency * o.inflight {
        let client = i / o.inflight;
        let (d, next_id, w, o) = (drivers.clone(), next_id.clone(), w.to_string(), o.clone());
        tasks.push(tokio::spawn(async move {
            let mut rng = SimRng::new(i as u64 * 7919 + w.len() as u64);
            let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
            let mut errors = 0u64;
            let d = &d[client % d.len()];
            loop {
                let now = Instant::now();
                if now >= end {
                    break;
                }
                let op = pick(&w, &mut rng, o.records, &next_id);
                let value = if matches!(op, Op::Insert(_) | Op::Update(_)) {
                    rng.bytes(o.value_size)
                } else {
                    Vec::new()
                };
                let t = Instant::now();
                let r = d.run(&op, value).await;
                if t >= measure_from {
                    match r {
                        Ok(()) => hist.record(t.elapsed().as_micros().max(1) as u64).unwrap(),
                        Err(e) => {
                            if errors < 3 {
                                eprintln!("error: {e}");
                            }
                            errors += 1;
                        }
                    }
                }
            }
            (hist, errors)
        }));
    }
    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
    let mut errors = 0;
    for t in tasks {
        let (h, e) = t.await.unwrap();
        hist.add(h).unwrap();
        errors += e;
    }
    let secs = o.duration.as_secs_f64();
    let ops = hist.len() as f64 / secs;
    let q = |p: f64| hist.value_at_quantile(p) as f64 / 1000.0;
    let inflight = if o.inflight > 1 {
        format!(" x{}", o.inflight)
    } else {
        String::new()
    };
    println!(
        "{:<9} {:<4}{inflight} {:>10.0} ops/s   p50 {:>7.2}ms  p95 {:>7.2}ms  p99 {:>7.2}ms  p99.9 {:>7.2}ms  max {:>7.2}ms  errors {}",
        o.target,
        w,
        ops,
        q(0.5),
        q(0.95),
        q(0.99),
        q(0.999),
        hist.max() as f64 / 1000.0,
        errors
    );
    if let Some(path) = &o.out {
        use std::io::Write;
        let line = format!(
            "{{\"label\":\"{}\",\"target\":\"{}\",\"workload\":\"{}\",\"concurrency\":{},\"inflight\":{},\"records\":{},\"duration_s\":{},\"ops_per_s\":{:.0},\"p50_ms\":{:.3},\"p95_ms\":{:.3},\"p99_ms\":{:.3},\"p999_ms\":{:.3},\"max_ms\":{:.3},\"errors\":{}}}\n",
            o.label,
            o.target,
            w,
            o.concurrency,
            o.inflight,
            o.records,
            secs,
            ops,
            q(0.5),
            q(0.95),
            q(0.99),
            q(0.999),
            hist.max() as f64 / 1000.0,
            errors
        );
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .and_then(|mut f| f.write_all(line.as_bytes()))
            .expect("write results");
    }
}

fn main() {
    let o = parse();
    assert!(o.keyspaces >= 1, "--keyspaces is at least 1");
    assert!(
        o.keyspaces == 1 || o.target == "zeta",
        "--keyspaces applies to zeta only"
    );
    KEYSPACES.set(o.keyspaces).expect("set once");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        if o.load {
            setup(&o).await;
        }
        let drivers = Arc::new(drivers(&o).await);
        let ledger = o.workloads.iter().any(|w| w == "w7" || w == "w7z");
        assert!(
            !ledger || o.target == "zeta" || o.target == "postgres",
            "W7 runs only on zeta and postgres"
        );
        if o.load {
            load(&o, &drivers).await;
            if ledger {
                load_accounts(&o).await;
            }
        }
        let next_id = Arc::new(AtomicU64::new(o.records + 1_000_000_000));
        for w in &o.workloads {
            run_workload(&o, w, &drivers, &next_id).await;
            if w == "w7" || w == "w7z" {
                check_ledger(&o).await;
            }
        }
    });
}
