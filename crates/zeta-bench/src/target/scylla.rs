//! ScyllaDB, through its own Rust driver, which sends each request to a
//! replica's owning core. `--url` lists the nodes. Reads and writes wait for
//! a majority of the replicas (QUORUM), and a write is in their commit logs
//! by then (the scripts set `commitlog_sync: batch`).
//!
//! ScyllaDB can check and write in one step (`IF ...`, a lightweight
//! transaction), but only within one partition: all rows with one partition
//! key. Each record, account, item and customer is a partition of its own.
//!
//! - W1 reads a record by key. W4 finds a tenant's records with ScyllaDB's own
//!   index on `tenant`, in no particular order.
//! - W9 does the same and has ScyllaDB leave out the tasks in another status
//!   (`ALLOW FILTERING`).
//! - W2 claims the unique external id with `IF NOT EXISTS`, then writes the
//!   record. W3 is one `UPDATE ... IF EXISTS`.
//! - W7 and W8 change several partitions, which ScyllaDB cannot do at once.
//!   So the client first saves the transfer or order as started, then changes
//!   one balance or stock level after another, each only if enough is there,
//!   and last marks it done. If something runs out, it puts back what it took
//!   and marks the transfer or order declined.
//!
//! With each change goes a receipt in the same partition. When clients compete
//! for an amount, ScyllaDB often answers that it does not know whether a
//! change was made, and the client then looks for its receipt. With them, a
//! program could also finish what a crashed client had started; the benchmark
//! has no such program. If ScyllaDB still does not say after a minute, the
//! money or the stock may no longer add up, and the run does not count.
//!
//! What is weaker than on the other targets: other clients can see a transfer
//! or an order half done; the index may be a moment behind; a client that dies
//! during an insert leaves an external id claimed without its record; and an
//! update raises no version number.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use scylla::client::PoolSize;
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::policies::timestamp_generator::MonotonicTimestampGenerator;
use scylla::response::PagingState;
use scylla::response::query_result::{QueryResult, QueryRowsResult};
use scylla::serialize::row::SerializeRow;
use scylla::statement::Consistency;
use scylla::statement::batch::{Batch, BatchType};
use scylla::statement::prepared::PreparedStatement;
use scylla::value::{CqlValue, Row};
use zeta_core::rng::SimRng;

use super::{Ledger, Shop, TIMEOUT, Target};
use crate::cli::Config;
use crate::workload::{
    CUSTOMERS, ITEMS, MATCHES, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT,
    STATUSES, price, scan_records,
};

pub struct Scylla {
    s: Arc<Session>,
    read: PreparedStatement,
    scan: PreparedStatement,
    add_task: PreparedStatement,
    tasks: PreparedStatement,
    claim: PreparedStatement,
    insert: PreparedStatement,
    update: PreparedStatement,
    accounts: Amounts,
    stock: Amounts,
    credit: Amounts,
    start_transfer: PreparedStatement,
    end_transfer: PreparedStatement,
    prices: PreparedStatement,
    price: PreparedStatement,
    start_order: PreparedStatement,
    end_order: PreparedStatement,
    retries: AtomicU64,
}

/// A table of amounts, one partition each: the amount in the static column
/// `v`, which a partition has once, and a row per receipt.
struct Amounts {
    get: PreparedStatement,
    /// Set `v` if it is still what was read, and leave a receipt.
    change: Batch,
    receipt: PreparedStatement,
    open: PreparedStatement,
}

fn nodes(cfg: &Config) -> Vec<&str> {
    cfg.url.split(',').map(str::trim).collect()
}

async fn session(cfg: &Config, per_host: usize) -> Session {
    let profile = ExecutionProfile::builder()
        .consistency(Consistency::Quorum)
        .request_timeout(Some(TIMEOUT))
        .build();
    SessionBuilder::new()
        .known_nodes(nodes(cfg))
        .default_execution_profile_handle(profile.into_handle())
        // The last write wins by its time. With each node's own clock, a
        // transfer's "done" could lose to its earlier "started".
        .timestamp_generator(Arc::new(MonotonicTimestampGenerator::new()))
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

/// Whether the condition of a statement held, so that it was applied.
fn applied(r: QueryResult) -> Result<bool, String> {
    let row: Row = r
        .into_rows_result()
        .map_err(|e| e.to_string())?
        .first_row()
        .map_err(|e| e.to_string())?;
    match row.columns.first() {
        Some(Some(CqlValue::Boolean(applied))) => Ok(*applied),
        c => Err(format!("not the result of a condition: {c:?}")),
    }
}

/// The `i`th column of a row, a bigint.
fn int(row: &Row, i: usize) -> i64 {
    match row.columns.get(i) {
        Some(Some(CqlValue::BigInt(n))) => *n,
        c => panic!("column {i} is not a bigint: {c:?}"),
    }
}

/// Whether the `i`th column of a row, a transfer's or an order's state, is
/// done.
fn done(row: &Row, i: usize) -> bool {
    matches!(row.columns.get(i), Some(Some(CqlValue::Text(s))) if s == "done")
}

impl Amounts {
    async fn new(s: &Session, table: &str) -> Self {
        let mut change = Batch::new(BatchType::Unlogged);
        for q in [
            format!("UPDATE zeta.{table} SET v = ? WHERE id = ? IF v = ?"),
            format!("INSERT INTO zeta.{table} (id, op, change) VALUES (?, ?, ?)"),
        ] {
            change.append_statement(prepare(s, &q).await);
        }
        let get = format!("SELECT v FROM zeta.{table} WHERE id = ? LIMIT 1");
        let open = format!("INSERT INTO zeta.{table} (id, v) VALUES (?, ?)");
        let receipt = format!("SELECT op FROM zeta.{table} WHERE id = ? AND op = ? AND change = ?");
        let mut receipt = prepare(s, &receipt).await;
        // Settles a change still under way, so that the answer is final.
        receipt.set_consistency(Consistency::LocalSerial);
        Amounts {
            get: prepare(s, &get).await,
            change,
            receipt,
            open: prepare(s, &open).await,
        }
    }
}

/// The pauses between tries: random, and longer each time, so that clients
/// get out of each other's way. They end with an error after [`TIMEOUT`].
struct Pauses {
    rng: SimRng,
    longest_ms: u64,
    deadline: Instant,
}

impl Pauses {
    fn new(seed: u64) -> Self {
        Pauses {
            rng: SimRng::new(seed),
            longest_ms: 1,
            deadline: Instant::now() + TIMEOUT,
        }
    }

    async fn next(&mut self, error: Option<String>) -> Result<(), String> {
        if Instant::now() > self.deadline {
            return Err(error.unwrap_or("others were always faster".into()));
        }
        let ms = self.rng.range(0, self.longest_ms + 1);
        tokio::time::sleep(Duration::from_millis(ms)).await;
        self.longest_ms = (self.longest_ms * 2).min(1024);
        Ok(())
    }
}

impl Scylla {
    async fn execute(
        &self,
        ps: &PreparedStatement,
        values: impl SerializeRow,
    ) -> Result<QueryResult, String> {
        self.s
            .execute_unpaged(ps, values)
            .await
            .map_err(|e| e.to_string())
    }

    async fn rows(
        &self,
        ps: &PreparedStatement,
        values: impl SerializeRow,
    ) -> Result<QueryRowsResult, String> {
        let r = self.execute(ps, values).await?;
        r.into_rows_result().map_err(|e| e.to_string())
    }

    /// Change amount `id` by `by` for transfer or order `op`. False, and
    /// nothing changed, if that would take it below zero.
    async fn change(&self, a: &Amounts, id: i64, by: i64, op: i64) -> Result<bool, String> {
        let mut pauses = Pauses::new((op ^ id) as u64);
        let mut unsure = false;
        loop {
            // An error leaves open whether the change was made.
            let made = if unsure {
                self.rows(&a.receipt, (id, op, by))
                    .await
                    .map(|r| r.rows_num() > 0)
            } else {
                let (v,): (i64,) = self
                    .rows(&a.get, (id,))
                    .await?
                    .single_row()
                    .map_err(|e| e.to_string())?;
                if v + by < 0 {
                    return Ok(false);
                }
                let r = self.s.batch(&a.change, ((v + by, id, v), (id, op, by)));
                r.await.map_err(|e| e.to_string()).and_then(applied)
            };
            if made == Ok(true) {
                return Ok(true);
            }
            // Not made: another client was first.
            unsure = made.is_err();
            self.retries.fetch_add(1, Ordering::Relaxed);
            pauses.next(made.err()).await?;
        }
    }

    /// W4 or W9: how many rows `ps` returns for a tenant. Tried again when ScyllaDB
    /// refuses it, as it does with reads once its queue is full; the wait counts as
    /// latency.
    async fn scan(
        &self,
        ps: &PreparedStatement,
        tenant: i64,
        values: impl SerializeRow + Copy,
    ) -> Result<usize, String> {
        let mut pauses = Pauses::new(tenant as u64);
        loop {
            match self.rows(ps, values).await {
                Ok(r) => return Ok(r.rows_num()),
                Err(e) => pauses.next(Some(e)).await?,
            }
            self.retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// W3. Tried again when ScyllaDB does not know whether it was made, as
    /// making it twice changes nothing.
    async fn update(&self, id: i64, value: &[u8]) -> Result<(), String> {
        let mut pauses = Pauses::new(id as u64);
        loop {
            match self
                .execute(&self.update, (value, id))
                .await
                .and_then(applied)
            {
                Ok(true) => return Ok(()),
                Ok(false) => return Err(format!("missing {id}")),
                Err(e) => pauses.next(Some(e)).await?,
            }
            self.retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Make all of `changes`, one after another, for transfer or order `op`.
    /// If one is not made, undo those before it. False if it would have
    /// taken an amount below zero.
    async fn change_all(&self, op: i64, changes: &[(&Amounts, i64, i64)]) -> Result<bool, String> {
        for (n, &(a, id, by)) in changes.iter().enumerate() {
            let made = self.change(a, id, by, op).await;
            if made != Ok(true) {
                for &(a, id, by) in &changes[..n] {
                    if !self.change(a, id, -by, op).await? {
                        return Err(format!("{id}: cannot undo {by}"));
                    }
                }
                return made;
            }
        }
        Ok(true)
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

    /// The amounts in `table`: how many, and their sum.
    async fn sum(&self, table: &str) -> (u64, u128) {
        let (mut n, mut sum) = (0, 0u128);
        self.each_row(&format!("SELECT DISTINCT id, v FROM zeta.{table}"), |r| {
            n += 1;
            sum += u128::try_from(int(r, 1)).expect("no amount goes below zero");
        })
        .await;
        (n, sum)
    }

    async fn transfer(&self, id: i64, debit: i64, credit: i64, amount: i64) -> Result<(), String> {
        self.execute(&self.start_transfer, (id, debit, credit, amount))
            .await?;
        let changes = [
            (&self.accounts, debit, -amount),
            (&self.accounts, credit, amount),
        ];
        let state = match self.change_all(id, &changes).await? {
            true => "done",
            false => "declined", // insufficient funds: a valid outcome
        };
        self.execute(&self.end_transfer, (state, id)).await?;
        Ok(())
    }

    async fn order(&self, id: i64, customer: i64, lines: &[(u64, u64)]) -> Result<(), String> {
        let items: Vec<i64> = lines.iter().map(|&(i, _)| i as i64).collect();
        let r = self.rows(&self.prices, (&items,)).await?;
        let prices: HashMap<i64, i64> = r
            .rows()
            .map_err(|e| e.to_string())?
            .collect::<Result<_, _>>()
            .map_err(|e| e.to_string())?;
        // Item, quantity and price of each line. Invariant: open_shop listed
        // every item.
        let lines: Vec<(i64, i64, i64)> = lines
            .iter()
            .map(|&(i, qty)| (i as i64, qty as i64, prices[&(i as i64)]))
            .collect();
        let total = lines
            .iter()
            .map(|&(_, qty, price)| qty * price)
            .sum::<i64>();

        // The order and its lines are one partition, written as one.
        let mut start = Batch::new(BatchType::Unlogged);
        let mut rows = Vec::with_capacity(lines.len());
        for &(item, qty, price) in &lines {
            start.append_statement(self.start_order.clone());
            rows.push((id, customer, total, item, qty, price));
        }
        self.s
            .batch(&start, &rows)
            .await
            .map_err(|e| e.to_string())?;

        let mut changes = vec![(&self.credit, customer, -total)];
        changes.extend(
            lines
                .iter()
                .map(|&(item, qty, _)| (&self.stock, item, -qty)),
        );
        let state = match self.change_all(id, &changes).await? {
            true => "done",
            false => "declined", // too little credit or stock: a valid outcome
        };
        self.execute(&self.end_order, (state, id)).await?;
        Ok(())
    }
}

impl Target for Scylla {
    async fn setup(cfg: &Config) {
        let s = session(cfg, 1).await;
        let mut ddl = vec![
            "DROP KEYSPACE IF EXISTS zeta".to_string(),
            // A copy on each node, up to three.
            format!(
                "CREATE KEYSPACE zeta WITH replication = \
                 {{'class': 'NetworkTopologyStrategy', 'replication_factor': {}}}",
                nodes(cfg).len().min(3)
            ),
            "CREATE TABLE zeta.bench (id bigint PRIMARY KEY, tenant bigint, ext text, value blob)"
                .to_string(),
            "CREATE INDEX ON zeta.bench (tenant)".to_string(),
            "CREATE TABLE zeta.task (id bigint PRIMARY KEY, tenant bigint, status bigint, value blob)"
                .to_string(),
            "CREATE INDEX ON zeta.task (tenant)".to_string(),
            "CREATE TABLE zeta.ext (ext text PRIMARY KEY, id bigint)".to_string(),
            "CREATE TABLE zeta.transfers (id bigint PRIMARY KEY, debit bigint, credit bigint, \
             amount bigint, state text)"
                .to_string(),
            "CREATE TABLE zeta.price (item bigint PRIMARY KEY, price bigint)".to_string(),
            "CREATE TABLE zeta.orders (id bigint, customer bigint static, total bigint static, \
             state text static, item bigint, qty bigint, price bigint, PRIMARY KEY (id, item))"
                .to_string(),
        ];
        for t in ["account", "stock", "credit"] {
            ddl.push(format!(
                "CREATE TABLE zeta.{t} (id bigint, v bigint static, op bigint, change bigint, \
                 PRIMARY KEY (id, op, change))"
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
        let s = session(cfg, cfg.connections.div_ceil(nodes(cfg).len())).await;
        let scan = format!(
            "SELECT id, value FROM zeta.bench WHERE tenant = ? LIMIT {}",
            scan_records(cfg.value_size)
        );
        Scylla {
            read: prepare(&s, "SELECT value FROM zeta.bench WHERE id = ?").await,
            scan: prepare(&s, &scan).await,
            add_task: prepare(
                &s,
                "INSERT INTO zeta.task (id, tenant, status, value) VALUES (?, ?, ?, ?)",
            )
            .await,
            tasks: prepare(
                &s,
                "SELECT id, value FROM zeta.task WHERE tenant = ? AND status = ? ALLOW FILTERING",
            )
            .await,
            claim: prepare(
                &s,
                "INSERT INTO zeta.ext (ext, id) VALUES (?, ?) IF NOT EXISTS",
            )
            .await,
            insert: prepare(
                &s,
                "INSERT INTO zeta.bench (id, tenant, ext, value) VALUES (?, ?, ?, ?)",
            )
            .await,
            update: prepare(&s, "UPDATE zeta.bench SET value = ? WHERE id = ? IF EXISTS").await,
            accounts: Amounts::new(&s, "account").await,
            stock: Amounts::new(&s, "stock").await,
            credit: Amounts::new(&s, "credit").await,
            start_transfer: prepare(
                &s,
                "INSERT INTO zeta.transfers (id, debit, credit, amount, state) \
                 VALUES (?, ?, ?, ?, 'started')",
            )
            .await,
            end_transfer: prepare(&s, "UPDATE zeta.transfers SET state = ? WHERE id = ?").await,
            prices: prepare(&s, "SELECT item, price FROM zeta.price WHERE item IN ?").await,
            price: prepare(&s, "INSERT INTO zeta.price (item, price) VALUES (?, ?)").await,
            start_order: prepare(
                &s,
                "INSERT INTO zeta.orders (id, customer, total, state, item, qty, price) \
                 VALUES (?, ?, ?, 'started', ?, ?, ?)",
            )
            .await,
            end_order: prepare(&s, "UPDATE zeta.orders SET state = ? WHERE id = ?").await,
            retries: AtomicU64::new(0),
            s: Arc::new(s),
        }
    }

    async fn run(&self, _client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        match *op {
            Op::Read(id) => match self.rows(&self.read, (id as i64,)).await?.rows_num() {
                0 => Err(format!("missing {id}")),
                _ => Ok(()),
            },
            Op::Insert(id) => {
                let ext = format!("ext-{id}");
                let (tenant, id) = ((id / PER_TENANT) as i64, id as i64);
                if !applied(self.execute(&self.claim, (&ext, id)).await?)? {
                    return Err(format!("{ext} exists"));
                }
                self.execute(&self.insert, (id, tenant, &ext, &value))
                    .await
                    .map(|_| ())
            }
            Op::Update(id) => self.update(id as i64, &value).await,
            Op::Scan(t) => match self.scan(&self.scan, t as i64, (t as i64,)).await? {
                0 => Err(format!("tenant {t} has no records")),
                _ => Ok(()),
            },
            Op::AddTask(id) => {
                let (tenant, status) = ((id / PER_TENANT) as i64, (id % STATUSES) as i64);
                self.execute(&self.add_task, (id as i64, tenant, status, &value))
                    .await
                    .map(|_| ())
            }
            Op::Tasks { tenant, status } => {
                let (tenant, status) = (tenant as i64, status as i64);
                match self.scan(&self.tasks, tenant, (tenant, status)).await? {
                    MATCHES => Ok(()),
                    n => Err(format!("tenant {tenant}: {n} tasks")),
                }
            }
            Op::Transfer {
                id,
                debit,
                credit,
                amount,
            } => {
                self.transfer(id as i64, debit as i64, credit as i64, amount as i64)
                    .await
            }
            Op::Order {
                id,
                customer,
                ref lines,
            } => self.order(id as i64, customer as i64, lines).await,
        }
    }

    async fn open_accounts(&self, records: u64) {
        self.fill(&self.accounts.open, records, |i| {
            (i as i64, OPENING_BALANCE as i64)
        })
        .await;
    }

    async fn ledger(&self) -> Ledger {
        let (accounts, total) = self.sum("account").await;
        let mut transfers = 0;
        self.each_row("SELECT state FROM zeta.transfers", |r| {
            transfers += u64::from(done(r, 0));
        })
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
            stock: self.sum("stock").await.1,
            credit: self.sum("credit").await.1,
            ..Shop::default()
        };
        // A row per line, each with the order's total and state. A
        // partition's rows come together.
        let mut last = None;
        self.each_row(
            "SELECT id, qty, price, total, state FROM zeta.orders",
            |r| {
                if !done(r, 4) {
                    return;
                }
                let (id, qty, price) = (int(r, 0), int(r, 1) as u128, int(r, 2) as u128);
                if last != Some(id) {
                    last = Some(id);
                    shop.orders += 1;
                    shop.billed += int(r, 3) as u128;
                }
                shop.ordered += qty;
                shop.lines_value += qty * price;
            },
        )
        .await;
        shop
    }

    fn retries(&self) -> u64 {
        self.retries.load(Ordering::Relaxed)
    }
}
