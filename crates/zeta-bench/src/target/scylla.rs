//! ScyllaDB, through its own Rust driver, which sends each request to a
//! replica's owning core. Reads and writes are at consistency QUORUM, and
//! lightweight transactions' Paxos rounds at SERIAL; `--url` lists the
//! nodes.
//!
//! A record is a row of `bench (tenant, id, ext, version, value)`,
//! partitioned by tenant and clustered by id, the shape such stores are
//! modelled in: W4 reads one partition in id order, and a point read names
//! the tenant, which is `id / PER_TENANT`. The unique index is the table
//! `ext (ext PRIMARY KEY, id)`. ScyllaDB has no transactions across
//! partitions, so an insert writes its two rows side by side, not all or
//! nothing.
//!
//! `--write-style` says how W2 and W3 write:
//!
//! - `lwt` (default): lightweight transactions, Paxos on one partition,
//!   ScyllaDB's way to check and write in one step. An insert writes both
//!   rows `IF NOT EXISTS`, so a duplicate id or ext is refused as on the
//!   other targets. An update reads the version and writes the new value
//!   and version `IF version =` the one read, tried again if another update
//!   came between.
//! - `plain`: ordinary writes, where the last write wins. An insert
//!   overwrites whatever is there, and an update sets the value without
//!   reading or bumping the version. ScyllaDB's common and fastest path,
//!   with weaker guarantees than the other targets give.
//!
//! W7 and W8 change several partitions, which ScyllaDB cannot do all or
//! nothing, so they run as sagas in the client, the way applications build
//! them on such stores. Every balance, stock level and credit is the static
//! column `v` of its own partition, and each step of a saga is one LWT on
//! one partition: a batch that sets `v` from the value it read, `IF v =`
//! that value, and adds a marker row (saga id, step). A step whose outcome
//! is unknown (a timeout) is settled by reading its marker at SERIAL, which
//! first completes any Paxos round still open on the partition, so no step
//! applies twice. Once a saga's first step has applied, the rest is tried
//! until it applies, for up to two minutes, and the run stops if it cannot:
//! a saga is never left half done. The markers are never removed, as an
//! application would after a while; they cost the hottest partitions
//! some size, not reads, which take the first row.
//!
//! - W7: debit the payer (refused if it would overdraw), credit the payee,
//!   then record the transfer: 2 LWTs, 2 reads before them and a write.
//! - W8: read the prices, charge the customer, then take each line's
//!   stock in item order. If an item runs short, the stock already taken
//!   and the charge are given back, each its own LWT. Then the order and
//!   its lines are written as one batch to the order's partition.
//!
//! Between steps, another client can see a transfer or an order half done,
//! and a client that dies part way leaves one half done: an application
//! would need a sweeper to finish or undo sagas found incomplete. The
//! benchmark never kills its client, and checks after each run that the
//! money and the shop add up.
//!
//! A write is acknowledged once a quorum of replicas has it in their commit
//! log, which the benchmark scripts sync before acknowledging
//! (`commitlog_sync: batch`; ScyllaDB's default syncs every 10 s). A QUORUM
//! read sees every acknowledged write, but is not linearizable with an LWT
//! still in progress (that takes a SERIAL read).

use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use scylla::client::PoolSize;
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::response::PagingState;
use scylla::response::query_result::QueryResult;
use scylla::statement::batch::{Batch, BatchType};
use scylla::statement::prepared::PreparedStatement;
use scylla::statement::{Consistency, SerialConsistency};
use scylla::value::{CqlValue, Row};

use super::{Ledger, MAX_ATTEMPTS, Shop, Target};
use crate::cli::Config;
use crate::workload::{
    CUSTOMERS, ITEMS, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT, price,
};

pub struct Scylla {
    s: Arc<Session>,
    lwt: bool,
    read: PreparedStatement,
    scan: PreparedStatement,
    insert: PreparedStatement,
    insert_ext: PreparedStatement,
    update: PreparedStatement,
    accounts: Cells,
    stock: Cells,
    credit: Cells,
    transfer: PreparedStatement,
    prices: PreparedStatement,
    price: PreparedStatement,
    line: PreparedStatement,
    retries: AtomicU64,
}

/// A table of numbers that sagas change, one partition each: the number
/// in static column `v`, and a marker row per saga step applied.
struct Cells {
    get: PreparedStatement,
    /// Set `v` from the value read, and mark the step.
    step: Batch,
    /// Whether a step is marked, read at SERIAL.
    marked: PreparedStatement,
    open: PreparedStatement,
    table: &'static str,
}

const CELL_TABLES: [&str; 3] = ["account", "stock", "credit"];

/// The replication factor: one per node given, up to three.
fn replicas(cfg: &Config) -> usize {
    nodes(cfg).len().min(3)
}

fn nodes(cfg: &Config) -> Vec<&str> {
    cfg.url.split(',').map(str::trim).collect()
}

async fn session(cfg: &Config, per_host: usize) -> Session {
    // The driver's own 12 s timeout would fail writes that queue behind a
    // slow commit log sync; allow what the latency histogram can record.
    let profile = ExecutionProfile::builder()
        .consistency(Consistency::Quorum)
        .serial_consistency(Some(SerialConsistency::Serial))
        .request_timeout(Some(Duration::from_secs(60)))
        .build();
    SessionBuilder::new()
        .known_nodes(nodes(cfg))
        .default_execution_profile_handle(profile.into_handle())
        .pool_size(PoolSize::PerHost(
            NonZeroUsize::new(per_host.max(1)).expect("at least 1"),
        ))
        .build()
        .await
        .expect("connect to scylla")
}

async fn prepare(s: &Session, q: &str) -> PreparedStatement {
    s.prepare(q).await.unwrap_or_else(|e| panic!("{q}: {e}"))
}

/// Whether an LWT's result says it was applied.
fn applied(r: QueryResult) -> Result<bool, String> {
    let row: Row = r
        .into_rows_result()
        .map_err(|e| e.to_string())?
        .single_row()
        .map_err(|e| e.to_string())?;
    Ok(matches!(
        row.columns.first(),
        Some(Some(CqlValue::Boolean(true)))
    ))
}

/// The `i`th column of a row, a bigint.
fn int(row: &Row, i: usize) -> i64 {
    match row.columns.get(i) {
        Some(Some(CqlValue::BigInt(n))) => *n,
        c => panic!("column {i} is not a bigint: {c:?}"),
    }
}

impl Cells {
    async fn new(s: &Session, table: &'static str) -> Self {
        let set = prepare(
            s,
            &format!("UPDATE zeta.{table} SET v = ? WHERE id = ? IF v = ?"),
        )
        .await;
        let mark = prepare(
            s,
            &format!("INSERT INTO zeta.{table} (id, op, step) VALUES (?, ?, ?)"),
        )
        .await;
        let mut step = Batch::new(BatchType::Logged);
        step.append_statement(set);
        step.append_statement(mark);
        let mut marked = prepare(
            s,
            &format!("SELECT op FROM zeta.{table} WHERE id = ? AND op = ? AND step = ?"),
        )
        .await;
        marked.set_consistency(Consistency::Serial);
        Cells {
            get: prepare(
                s,
                &format!("SELECT v FROM zeta.{table} WHERE id = ? LIMIT 1"),
            )
            .await,
            step,
            marked,
            open: prepare(
                s,
                &format!("INSERT INTO zeta.{table} (id, v) VALUES (?, ?)"),
            )
            .await,
            table,
        }
    }
}

/// How long a saga keeps trying to settle or finish a step. Past it,
/// ScyllaDB has failed it for that long, and the run stops rather than
/// leave a saga half done.
const SETTLE: Duration = Duration::from_secs(120);

/// Try `f` until it succeeds, pausing between tries, for up to [`SETTLE`].
async fn persist<F: Future<Output = Result<(), String>>>(
    what: impl Fn() -> String,
    f: impl Fn() -> F,
) {
    let deadline = Instant::now() + SETTLE;
    let mut pause = Duration::from_millis(10);
    loop {
        match f().await {
            Ok(()) => return,
            Err(e) => assert!(Instant::now() < deadline, "{}: {e}", what()),
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(1));
    }
}

impl Scylla {
    /// Add `delta` to cell `id` as step `step` of saga `op`. False if that
    /// would take it below zero, which changes nothing. An error means the
    /// step surely did not apply, so a saga may stop there.
    async fn change(
        &self,
        c: &Cells,
        id: i64,
        delta: i64,
        op: i64,
        step: i32,
    ) -> Result<bool, String> {
        let err = |e: &dyn std::fmt::Display| format!("{} {id}: {e}", c.table);
        for attempt in 1..=MAX_ATTEMPTS {
            let (v,): (Option<i64>,) = self
                .s
                .execute_unpaged(&c.get, (id,))
                .await
                .map_err(|e| err(&e))?
                .into_rows_result()
                .map_err(|e| err(&e))?
                .single_row()
                .map_err(|e| err(&e))?;
            let v = v.ok_or_else(|| err(&"no value"))?;
            if v + delta < 0 {
                return Ok(false);
            }
            let r = self
                .s
                .batch(&c.step, ((v + delta, id, v), (id, op, step)))
                .await;
            // Not applied means another saga changed the cell first; any
            // error leaves the outcome open until the marker settles it.
            let done = match r.map_err(|e| err(&e)).and_then(applied) {
                Ok(applied) => applied,
                Err(_) => self.settle(c, id, op, step).await,
            };
            if done {
                return Ok(true);
            }
            if attempt < MAX_ATTEMPTS {
                self.retries.fetch_add(1, Ordering::Relaxed);
            }
        }
        Err(err(&format!("lost {MAX_ATTEMPTS} races")))
    }

    /// Whether step `step` of saga `op` applied to cell `id`, by its marker,
    /// read at SERIAL so that a Paxos round still open on the partition
    /// completes first. Asks until it knows.
    async fn settle(&self, c: &Cells, id: i64, op: i64, step: i32) -> bool {
        let deadline = Instant::now() + SETTLE;
        let mut pause = Duration::from_millis(10);
        loop {
            let r = self
                .s
                .execute_unpaged(&c.marked, (id, op, step))
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r.into_rows_result().map_err(|e| e.to_string()));
            match r {
                Ok(rows) => return rows.rows_num() > 0,
                Err(e) => assert!(
                    Instant::now() < deadline,
                    "{} {id}: cannot settle step {step} of saga {op}: {e}",
                    c.table
                ),
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(1));
        }
    }

    /// A step that must apply once its saga has begun: a credit, or giving
    /// back what an order took.
    async fn finish(&self, c: &Cells, id: i64, delta: i64, op: i64, step: i32) {
        assert!(delta > 0, "only adding is sure to apply");
        persist(
            || format!("{} {id}: step {step} of saga {op}", c.table),
            || async {
                let applied = self.change(c, id, delta, op, step).await?;
                assert!(applied, "adding never takes a cell below zero");
                Ok(())
            },
        )
        .await;
    }

    /// Write `row(i)` with `ps` for every `i` below `n`, many at once.
    async fn fill(&self, ps: &PreparedStatement, n: u64, row: fn(u64) -> (i64, i64)) {
        const WORKERS: u64 = 64;
        let mut set = tokio::task::JoinSet::new();
        for w in 0..WORKERS {
            let (s, ps) = (self.s.clone(), ps.clone());
            set.spawn(async move {
                for i in (w..n).step_by(WORKERS as usize) {
                    s.execute_unpaged(&ps, row(i)).await.expect("load scylla");
                }
            });
        }
        while let Some(r) = set.join_next().await {
            r.expect("a loading task");
        }
    }

    /// Every row `q` selects, page by page.
    async fn each_row(&self, q: &str, mut f: impl FnMut(&Row)) {
        let ps = prepare(&self.s, q).await;
        let mut paging = PagingState::start();
        loop {
            let (r, next) = self
                .s
                .execute_single_page(&ps, (), paging)
                .await
                .unwrap_or_else(|e| panic!("{q}: {e}"));
            let rows = r.into_rows_result().expect("a scan returns rows");
            for row in rows.rows::<Row>().expect("rows") {
                f(&row.expect("a row"));
            }
            match next.into_paging_control_flow() {
                ControlFlow::Break(()) => break,
                ControlFlow::Continue(s) => paging = s,
            }
        }
    }

    /// The cells of `table`: how many, and their sum.
    async fn cells(&self, table: &str) -> (u64, u128) {
        let (mut n, mut sum) = (0, 0u128);
        self.each_row(&format!("SELECT DISTINCT id, v FROM zeta.{table}"), |r| {
            n += 1;
            sum += u128::try_from(int(r, 1)).expect("cells never go below zero");
        })
        .await;
        (n, sum)
    }

    async fn transfer(&self, id: u64, debit: u64, credit: u64, amount: u64) -> Result<(), String> {
        let (op, a) = (id as i64, amount as i64);
        if !self.change(&self.accounts, debit as i64, -a, op, 0).await? {
            return Ok(()); // insufficient funds: a valid outcome
        }
        // Begun: from here the saga finishes.
        self.finish(&self.accounts, credit as i64, a, op, 1).await;
        let row = (op, debit as i64, credit as i64, a);
        persist(
            || format!("record transfer {id}"),
            || async {
                self.s
                    .execute_unpaged(&self.transfer, row)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            },
        )
        .await;
        Ok(())
    }

    async fn order(&self, id: u64, customer: u64, lines: &[(u64, u64)]) -> Result<(), String> {
        let op = id as i64;
        let items: Vec<i64> = lines.iter().map(|&(i, _)| i as i64).collect();
        let mut prices = HashMap::new();
        let r = self
            .s
            .execute_unpaged(&self.prices, (&items,))
            .await
            .map_err(|e| e.to_string())?
            .into_rows_result()
            .map_err(|e| e.to_string())?;
        for row in r.rows::<(i64, i64)>().map_err(|e| e.to_string())? {
            let (item, p) = row.map_err(|e| e.to_string())?;
            prices.insert(item, p);
        }
        let price_of = |item: u64| {
            prices
                .get(&(item as i64))
                .copied()
                .ok_or(format!("no price for {item}"))
        };
        let mut total = 0;
        for &(item, qty) in lines {
            total += price_of(item)? * qty as i64;
        }
        let customer = customer as i64;
        if !self.change(&self.credit, customer, -total, op, 0).await? {
            return Ok(()); // declined: not enough credit
        }
        // Begun: from here the saga finishes, placing the order or giving
        // back what it took.
        for (n, &(item, qty)) in lines.iter().enumerate() {
            let taken = self
                .change(&self.stock, item as i64, -(qty as i64), op, 0)
                .await;
            if taken != Ok(true) {
                // Declined: out of stock, or lost every race for it.
                for &(item, qty) in &lines[..n] {
                    self.finish(&self.stock, item as i64, qty as i64, op, 1)
                        .await;
                }
                self.finish(&self.credit, customer, total, op, 1).await;
                return taken.map(|_| ());
            }
        }
        let mut batch = Batch::new(BatchType::Unlogged);
        let mut values = Vec::with_capacity(lines.len());
        for &(item, qty) in lines {
            batch.append_statement(self.line.clone());
            values.push((
                op,
                item as i64,
                qty as i64,
                price_of(item)?,
                customer,
                total,
            ));
        }
        persist(
            || format!("write order {id}"),
            || async {
                self.s
                    .batch(&batch, &values)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            },
        )
        .await;
        Ok(())
    }
}

impl Target for Scylla {
    const LEDGER: bool = true;

    async fn setup(cfg: &Config) {
        let s = session(cfg, 1).await;
        let mut ddl = vec![
            "DROP KEYSPACE IF EXISTS zeta".to_string(),
            format!(
                "CREATE KEYSPACE zeta WITH replication = \
                 {{'class': 'NetworkTopologyStrategy', 'replication_factor': {}}}",
                replicas(cfg)
            ),
            "CREATE TABLE zeta.bench (tenant bigint, id bigint, ext text, version bigint, \
             value blob, PRIMARY KEY (tenant, id))"
                .to_string(),
            "CREATE TABLE zeta.ext (ext text PRIMARY KEY, id bigint)".to_string(),
            "CREATE TABLE zeta.transfers (id bigint PRIMARY KEY, debit bigint, credit bigint, \
             amount bigint)"
                .to_string(),
            "CREATE TABLE zeta.price (item bigint PRIMARY KEY, price bigint)".to_string(),
            "CREATE TABLE zeta.orders (id bigint, item bigint, qty bigint, price bigint, \
             customer bigint static, total bigint static, PRIMARY KEY (id, item))"
                .to_string(),
        ];
        for t in CELL_TABLES {
            ddl.push(format!(
                "CREATE TABLE zeta.{t} (id bigint, v bigint static, op bigint, step int, \
                 PRIMARY KEY (id, op, step))"
            ));
        }
        for q in ddl {
            s.query_unpaged(q.as_str(), ())
                .await
                .unwrap_or_else(|e| panic!("{q}: {e}"));
        }
    }

    async fn open(cfg: &Config) -> Self {
        // One session holds the connections, spread over the nodes and
        // their cores; every client shares it.
        let s = session(cfg, cfg.connections / nodes(cfg).len()).await;
        let lwt = cfg.write_style.as_deref() != Some("plain");
        let (insert, insert_ext, update) = if lwt {
            (
                "INSERT INTO zeta.bench (tenant, id, ext, version, value) VALUES (?, ?, ?, 1, ?) \
                 IF NOT EXISTS",
                "INSERT INTO zeta.ext (ext, id) VALUES (?, ?) IF NOT EXISTS",
                "UPDATE zeta.bench SET value = ?, version = ? WHERE tenant = ? AND id = ? \
                 IF version = ?",
            )
        } else {
            (
                "INSERT INTO zeta.bench (tenant, id, ext, version, value) VALUES (?, ?, ?, 1, ?)",
                "INSERT INTO zeta.ext (ext, id) VALUES (?, ?)",
                "UPDATE zeta.bench SET value = ? WHERE tenant = ? AND id = ?",
            )
        };
        Scylla {
            lwt,
            read: prepare(
                &s,
                "SELECT version, value FROM zeta.bench WHERE tenant = ? AND id = ?",
            )
            .await,
            scan: prepare(
                &s,
                "SELECT id, version, value FROM zeta.bench WHERE tenant = ? LIMIT 100",
            )
            .await,
            insert: prepare(&s, insert).await,
            insert_ext: prepare(&s, insert_ext).await,
            update: prepare(&s, update).await,
            accounts: Cells::new(&s, "account").await,
            stock: Cells::new(&s, "stock").await,
            credit: Cells::new(&s, "credit").await,
            transfer: prepare(
                &s,
                "INSERT INTO zeta.transfers (id, debit, credit, amount) VALUES (?, ?, ?, ?)",
            )
            .await,
            prices: prepare(&s, "SELECT item, price FROM zeta.price WHERE item IN ?").await,
            price: prepare(&s, "INSERT INTO zeta.price (item, price) VALUES (?, ?)").await,
            line: prepare(
                &s,
                "INSERT INTO zeta.orders (id, item, qty, price, customer, total) \
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .await,
            retries: AtomicU64::new(0),
            s: Arc::new(s),
        }
    }

    async fn run(&self, _client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        let err = |e: &dyn std::fmt::Display| e.to_string();
        match *op {
            Op::Read(id) => {
                let r = self
                    .s
                    .execute_unpaged(&self.read, ((id / PER_TENANT) as i64, id as i64))
                    .await
                    .map_err(|e| err(&e))?
                    .into_rows_result()
                    .map_err(|e| err(&e))?;
                if r.rows_num() == 0 {
                    return Err(format!("missing {id}"));
                }
                Ok(())
            }
            Op::Insert(id) => {
                let ext = format!("ext-{id}");
                let (rec, idx) = tokio::join!(
                    self.s.execute_unpaged(
                        &self.insert,
                        ((id / PER_TENANT) as i64, id as i64, &ext, &value),
                    ),
                    self.s.execute_unpaged(&self.insert_ext, (&ext, id as i64)),
                );
                let (rec, idx) = (rec.map_err(|e| err(&e))?, idx.map_err(|e| err(&e))?);
                if self.lwt && !applied(rec)? {
                    return Err(format!("{id} exists"));
                }
                if self.lwt && !applied(idx)? {
                    return Err(format!("{ext} exists"));
                }
                Ok(())
            }
            Op::Update(id) => {
                let key = ((id / PER_TENANT) as i64, id as i64);
                if !self.lwt {
                    return self
                        .s
                        .execute_unpaged(&self.update, (&value, key.0, key.1))
                        .await
                        .map(|_| ())
                        .map_err(|e| err(&e));
                }
                for attempt in 1..=MAX_ATTEMPTS {
                    let (version, _): (i64, Vec<u8>) = self
                        .s
                        .execute_unpaged(&self.read, key)
                        .await
                        .map_err(|e| err(&e))?
                        .into_rows_result()
                        .map_err(|e| err(&e))?
                        .single_row()
                        .map_err(|e| err(&e))?;
                    let r = self
                        .s
                        .execute_unpaged(&self.update, (&value, version + 1, key.0, key.1, version))
                        .await
                        .map_err(|e| err(&e))?;
                    if applied(r)? {
                        return Ok(());
                    }
                    if attempt < MAX_ATTEMPTS {
                        self.retries.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(format!("update of {id} lost {MAX_ATTEMPTS} races"))
            }
            Op::Scan(t) => self
                .s
                .execute_unpaged(&self.scan, (t as i64,))
                .await
                .map(|_| ())
                .map_err(|e| err(&e)),
            Op::Transfer {
                id,
                debit,
                credit,
                amount,
            } => self.transfer(id, debit, credit, amount).await,
            Op::Updates { .. } => unreachable!("scylla does not run W3b or W3s"),
            Op::Order {
                id,
                customer,
                ref lines,
            } => self.order(id, customer, lines).await,
        }
    }

    async fn open_accounts(&self, records: u64) {
        self.fill(&self.accounts.open, records, |i| {
            (i as i64, OPENING_BALANCE as i64)
        })
        .await;
    }

    async fn ledger(&self) -> Ledger {
        let (accounts, total) = self.cells("account").await;
        let mut transfers = 0;
        self.each_row("SELECT id FROM zeta.transfers", |_| transfers += 1)
            .await;
        Ledger {
            accounts,
            total,
            transfers,
        }
    }

    async fn open_shop(&self) {
        self.fill(&self.price, ITEMS, |i| (i as i64, price(i) as i64))
            .await;
        self.fill(&self.stock.open, ITEMS, |i| {
            (i as i64, OPENING_STOCK as i64)
        })
        .await;
        self.fill(&self.credit.open, CUSTOMERS, |i| {
            (i as i64, OPENING_CREDIT as i64)
        })
        .await;
    }

    async fn shop(&self) -> Shop {
        let mut shop = Shop {
            stock: self.cells("stock").await.1,
            credit: self.cells("credit").await.1,
            ..Shop::default()
        };
        // An order's rows are its lines, each carrying the order's total;
        // a partition's rows come together.
        let mut last = None;
        self.each_row("SELECT id, qty, price, total FROM zeta.orders", |r| {
            let (id, qty, price) = (int(r, 0), int(r, 1) as u128, int(r, 2) as u128);
            if last != Some(id) {
                last = Some(id);
                shop.orders += 1;
                shop.billed += int(r, 3) as u128;
            }
            shop.ordered += qty;
            shop.lines_value += qty * price;
        })
        .await;
        shop
    }

    fn retries(&self) -> u64 {
        self.retries.load(Ordering::Relaxed)
    }
}
