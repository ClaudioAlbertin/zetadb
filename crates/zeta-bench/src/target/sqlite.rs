//! SQLite, in process through rusqlite: `--url` is the database file.
//!
//! The Postgres target's `bench` table. Durable like the others: WAL mode
//! with `synchronous=FULL`, so a commit returns once fsynced. SQLite
//! serializes writers; each client has its own connection, and each call
//! runs on tokio's blocking threads. No W7.
//!
//! W8 uses the Postgres target's shop tables. An order is a transaction
//! begun IMMEDIATE, which takes the database's one write lock at once, so
//! orders run one at a time and never conflict; it reads, checks and
//! writes in process, with no round trips.

use std::sync::{Arc, Mutex};

use rusqlite::{Connection, TransactionBehavior};

use super::{Shop, Target};
use crate::cli::Config;
use crate::workload::{CUSTOMERS, ITEMS, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT, price};

pub struct Sqlite {
    conns: Vec<Arc<Mutex<Connection>>>,
}

fn connect(cfg: &Config) -> Connection {
    let c = Connection::open(&cfg.url).expect("open sqlite");
    c.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=60000; PRAGMA cache_size=-262144;",
    )
    .expect("sqlite pragmas");
    c
}

impl Target for Sqlite {
    async fn setup(cfg: &Config) {
        // A file left from an earlier run is replaced; none is fine too.
        let _ = std::fs::remove_file(&cfg.url);
        connect(cfg)
            .execute_batch(
                "CREATE TABLE bench (id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, ext TEXT NOT NULL UNIQUE,
                                     version INTEGER NOT NULL, value BLOB NOT NULL);
                 CREATE INDEX bench_tenant ON bench (tenant, id);
                 CREATE TABLE item (id INTEGER PRIMARY KEY, price INTEGER NOT NULL);
                 CREATE TABLE stock (item INTEGER PRIMARY KEY, qty INTEGER NOT NULL CHECK (qty >= 0));
                 CREATE TABLE customer (id INTEGER PRIMARY KEY, credit INTEGER NOT NULL CHECK (credit >= 0));
                 CREATE TABLE orders (id INTEGER PRIMARY KEY, customer INTEGER NOT NULL, total INTEGER NOT NULL);
                 CREATE TABLE order_line (order_id INTEGER NOT NULL, item INTEGER NOT NULL, qty INTEGER NOT NULL,
                                          price INTEGER NOT NULL, PRIMARY KEY (order_id, item));",
            )
            .expect("create sqlite table");
    }

    async fn open(cfg: &Config) -> Self {
        Sqlite {
            conns: (0..cfg.connections)
                .map(|_| Arc::new(Mutex::new(connect(cfg))))
                .collect(),
        }
    }

    async fn run(&self, client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        let c = self.conns[client % self.conns.len()].clone();
        let op = op.clone();
        tokio::task::spawn_blocking(move || -> rusqlite::Result<()> {
            let mut c = c.lock().expect("sqlite lock");
            match op {
                Op::Read(id) => c
                    .prepare_cached("SELECT id, tenant, ext, version, value FROM bench WHERE id = ?1")?
                    .query_row([id as i64], |r| r.get::<_, Vec<u8>>(4))
                    .map(|_| ()),
                Op::Insert(id) => c
                    .prepare_cached(
                        "INSERT INTO bench (id, tenant, ext, version, value) VALUES (?1, ?2, ?3, 1, ?4)",
                    )?
                    .execute(rusqlite::params![
                        id as i64,
                        (id / PER_TENANT) as i64,
                        format!("ext-{id}"),
                        value
                    ])
                    .map(|_| ()),
                Op::Update(id) => c
                    .prepare_cached("UPDATE bench SET value = ?2, version = version + 1 WHERE id = ?1")?
                    .execute(rusqlite::params![id as i64, value])
                    .map(|_| ()),
                Op::Scan(t) => {
                    let mut s = c.prepare_cached(
                        "SELECT id, tenant, ext, version, value FROM bench WHERE tenant = ?1 ORDER BY id LIMIT 100",
                    )?;
                    let mut rows = s.query([t as i64])?;
                    while rows.next()?.is_some() {}
                    Ok(())
                }
                Op::Updates { .. } => unreachable!("sqlite does not run W3b or W3s"),
                Op::Transfer { .. } => unreachable!("sqlite does not run W7"),
                Op::Order {
                    id,
                    customer,
                    lines,
                } => order(&mut c, id, customer, &lines),
            }
        })
        .await
        .expect("a sqlite task panicked")
        .map_err(|e| e.to_string())
    }

    async fn open_shop(&self) {
        let c = self.conns[0].clone();
        tokio::task::spawn_blocking(move || {
            let mut c = c.lock().expect("sqlite lock");
            let tx = c.transaction().expect("begin");
            for i in 0..ITEMS {
                tx.execute(
                    "INSERT INTO item VALUES (?1, ?2)",
                    [i as i64, price(i) as i64],
                )
                .expect("list an item");
                tx.execute(
                    "INSERT INTO stock VALUES (?1, ?2)",
                    [i as i64, OPENING_STOCK as i64],
                )
                .expect("stock an item");
            }
            for i in 0..CUSTOMERS {
                tx.execute(
                    "INSERT INTO customer VALUES (?1, ?2)",
                    [i as i64, OPENING_CREDIT as i64],
                )
                .expect("add a customer");
            }
            tx.commit().expect("open the shop");
        })
        .await
        .expect("the shop task panicked");
    }

    async fn shop(&self) -> Shop {
        let c = self.conns[0].clone();
        tokio::task::spawn_blocking(move || {
            let c = c.lock().expect("sqlite lock");
            c.query_row(
                "SELECT (SELECT sum(qty) FROM stock), (SELECT sum(credit) FROM customer), (SELECT count(*) FROM orders),
                        (SELECT coalesce(sum(total), 0) FROM orders), (SELECT coalesce(sum(qty), 0) FROM order_line),
                        (SELECT coalesce(sum(qty * price), 0) FROM order_line)",
                [],
                |r| {
                    let n = |i| r.get::<_, i64>(i).map(|v| v as u128);
                    Ok(Shop {
                        stock: n(0)?,
                        credit: n(1)?,
                        orders: n(2)? as u64,
                        billed: n(3)?,
                        ordered: n(4)?,
                        lines_value: n(5)?,
                    })
                },
            )
            .expect("sum the shop")
        })
        .await
        .expect("the shop task panicked")
    }
}

/// A W8 order. Dropping the transaction without committing rolls it back.
fn order(c: &mut Connection, id: u64, customer: u64, lines: &[(u64, u64)]) -> rusqlite::Result<()> {
    let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let credit: i64 = tx
        .prepare_cached("SELECT credit FROM customer WHERE id = ?1")?
        .query_row([customer as i64], |r| r.get(0))?;
    let mut prices = Vec::with_capacity(lines.len());
    let mut total = 0i64;
    for &(item, qty) in lines {
        let (left, unit): (i64, i64) = tx
            .prepare_cached(
                "SELECT s.qty, i.price FROM stock s JOIN item i ON i.id = s.item WHERE s.item = ?1",
            )?
            .query_row([item as i64], |r| Ok((r.get(0)?, r.get(1)?)))?;
        if left < qty as i64 {
            // Out of stock: a valid outcome that changes nothing.
            return Ok(());
        }
        total += unit * qty as i64;
        prices.push(unit);
    }
    if total > credit {
        // Not enough credit, likewise.
        return Ok(());
    }
    for (&(item, qty), unit) in lines.iter().zip(prices) {
        tx.prepare_cached("UPDATE stock SET qty = qty - ?2 WHERE item = ?1")?
            .execute([item as i64, qty as i64])?;
        tx.prepare_cached(
            "INSERT INTO order_line (order_id, item, qty, price) VALUES (?1, ?2, ?3, ?4)",
        )?
        .execute([id as i64, item as i64, qty as i64, unit])?;
    }
    tx.prepare_cached("UPDATE customer SET credit = credit - ?2 WHERE id = ?1")?
        .execute([customer as i64, total])?;
    tx.prepare_cached("INSERT INTO orders (id, customer, total) VALUES (?1, ?2, ?3)")?
        .execute([id as i64, customer as i64, total])?;
    tx.commit()
}
