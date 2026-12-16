//! Closed-loop load generator for the standard workloads (SPEC §4.1).
//!
//! `zeta-bench --target zeta --addr HOST:PORT [options]`
//! `zeta-bench --target postgres --pg "host=.. user=.. dbname=.." [options]`
//!
//! Dataset: `records` rows with a 1 KiB random value, a non-unique tenant key
//! (100 records per tenant) and a unique external id. Workloads:
//! W1 point read, W2 insert with 2 secondary keys, W3 value update,
//! W4 100-record index range scan, W5 mixed (70% W1, 20% W3, 5% W2, 5% W4).
//!
//! Note: a closed loop understates tail latency under overload (coordinated
//! omission). Good enough to compare two systems under the same driver.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use zeta_client::Client;
use zeta_core::rng::SimRng;
use zeta_core::{Condition, IndexDef, IndexKey, ScanRequest, WriteOp, tuple};

const PER_TENANT: u64 = 100;
const KS: &str = "bench";

#[derive(Clone)]
struct Opts {
    target: String,
    addr: SocketAddr,
    pg: String,
    workloads: Vec<String>,
    duration: Duration,
    warmup: Duration,
    concurrency: usize,
    connections: usize,
    records: u64,
    value_size: usize,
    load: bool,
    out: Option<String>,
    label: String,
}

fn parse() -> Opts {
    let mut o = Opts {
        target: "zeta".into(),
        addr: "127.0.0.1:7400".parse().unwrap(),
        pg: "host=127.0.0.1 user=postgres password=postgres dbname=postgres".into(),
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
        connections: 8,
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
            "--addr" => o.addr = v().parse().expect("--addr"),
            "--pg" => o.pg = v(),
            "--workload" => o.workloads = v().split(',').map(str::to_string).collect(),
            "--duration" => o.duration = Duration::from_secs(v().parse().expect("--duration")),
            "--warmup" => o.warmup = Duration::from_secs(v().parse().expect("--warmup")),
            "--concurrency" => o.concurrency = v().parse().expect("--concurrency"),
            "--connections" => o.connections = v().parse().expect("--connections"),
            "--records" => o.records = v().parse().expect("--records"),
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
        _ => panic!("unknown workload {w}"),
    }
}

/// One connection's worth of operations against a target.
enum Driver {
    Zeta(Client),
    Pg(Arc<tokio_postgres::Client>, Arc<PgStatements>),
}

struct PgStatements {
    read: tokio_postgres::Statement,
    insert: tokio_postgres::Statement,
    update: tokio_postgres::Statement,
    scan: tokio_postgres::Statement,
}

impl Driver {
    async fn run(&self, op: &Op, value: Vec<u8>) -> Result<(), String> {
        match self {
            Driver::Zeta(c) => match *op {
                Op::Read(id) => c
                    .get(KS, &tuple![id])
                    .await
                    .map(|r| assert!(r.is_some(), "missing {id}")),
                Op::Insert(id) => c
                    .write(&WriteOp::Put {
                        keyspace: KS.into(),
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
                Op::Update(id) => c.put(KS, tuple![id], value).await.map(|_| ()),
                Op::Scan(t) => c
                    .scan(&ScanRequest::prefix(KS, Some("by_tenant"), tuple![t], 100))
                    .await
                    .map(|_| ()),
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
            }
            .map_err(|e| e.to_string()),
        }
    }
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
    };
    Driver::Pg(Arc::new(client), Arc::new(s))
}

async fn drivers(o: &Opts) -> Vec<Driver> {
    if o.target == "zeta" {
        let mut v = Vec::new();
        for _ in 0..o.connections {
            v.push(Driver::Zeta(
                Client::connect(o.addr)
                    .await
                    .expect("connect to zeta")
                    .with_timeout(Duration::from_secs(10)),
            ));
        }
        v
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
        let c = Client::connect(o.addr).await.expect("connect");
        c.create_keyspace(
            KS,
            &[
                IndexDef::new("by_tenant", false),
                IndexDef::new("by_ext", true),
            ],
        )
        .await
        .expect("create keyspace");
    } else {
        let (client, conn) = tokio_postgres::connect(&o.pg, tokio_postgres::NoTls)
            .await
            .expect("connect to postgres");
        tokio::spawn(conn);
        client
            .batch_execute(
                "DROP TABLE IF EXISTS bench;
                 CREATE TABLE bench (id bigint PRIMARY KEY, tenant bigint NOT NULL, ext text NOT NULL UNIQUE,
                                     version bigint NOT NULL, value bytea NOT NULL);
                 CREATE INDEX bench_tenant ON bench (tenant, id);",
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

async fn run_workload(o: &Opts, w: &str, drivers: &Arc<Vec<Driver>>, next_id: &Arc<AtomicU64>) {
    let start = Instant::now();
    let measure_from = start + o.warmup;
    let end = measure_from + o.duration;
    let mut tasks = Vec::new();
    for i in 0..o.concurrency {
        let (d, next_id, w, o) = (drivers.clone(), next_id.clone(), w.to_string(), o.clone());
        tasks.push(tokio::spawn(async move {
            let mut rng = SimRng::new(i as u64 * 7919 + w.len() as u64);
            let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
            let mut errors = 0u64;
            let d = &d[i % d.len()];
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
    println!(
        "{:<9} {:<4} {:>10.0} ops/s   p50 {:>7.2}ms  p99 {:>7.2}ms  p99.9 {:>7.2}ms  p99.99 {:>7.2}ms  max {:>7.2}ms  errors {}",
        o.target,
        w,
        ops,
        q(0.5),
        q(0.99),
        q(0.999),
        q(0.9999),
        hist.max() as f64 / 1000.0,
        errors
    );
    if let Some(path) = &o.out {
        use std::io::Write;
        let line = format!(
            "{{\"label\":\"{}\",\"target\":\"{}\",\"workload\":\"{}\",\"concurrency\":{},\"records\":{},\"duration_s\":{},\"ops_per_s\":{:.0},\"p50_ms\":{:.3},\"p99_ms\":{:.3},\"p999_ms\":{:.3},\"p9999_ms\":{:.3},\"max_ms\":{:.3},\"errors\":{}}}\n",
            o.label,
            o.target,
            w,
            o.concurrency,
            o.records,
            secs,
            ops,
            q(0.5),
            q(0.99),
            q(0.999),
            q(0.9999),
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
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        if o.load {
            setup(&o).await;
        }
        let drivers = Arc::new(drivers(&o).await);
        if o.load {
            load(&o, &drivers).await;
        }
        let next_id = Arc::new(AtomicU64::new(o.records + 1_000_000_000));
        for w in &o.workloads {
            run_workload(&o, w, &drivers, &next_id).await;
        }
    });
}
