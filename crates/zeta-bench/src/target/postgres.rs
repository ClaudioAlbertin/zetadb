//! Postgres, through tokio-postgres with prepared statements.
//!
//! Table `bench (id, tenant, ext UNIQUE, version, value)` with an index
//! on `(tenant, id)`; W7 adds `accounts` (with `CHECK (balance >= 0)`) and
//! `transfers`. A write is acknowledged once committed, durable on the
//! nodes `synchronous_commit` and the standbys' settings require (the
//! benchmark scripts set those up). Postgres needs a connection per
//! concurrent request; a client's `--inflight` requests pipeline on it.
//!
//! W8 keeps the shop in `item`, `stock`, `customer`, `orders` and
//! `order_line`, and places an order the way `--order-style` says:
//!
//! - `lock` (default): an interactive transaction at READ COMMITTED, as
//!   most applications write it. Lock the customer, then read and lock the
//!   items' stock in item order (`SELECT ... FOR UPDATE`), check them in
//!   the application, take each line's stock, charge the customer, insert
//!   the order and its lines, commit: 7 round trips plus one per line,
//!   with the rows locked throughout.
//! - `serializable`: the same statements without `FOR UPDATE`, at
//!   SERIALIZABLE, tried again when Postgres refuses to serialize them.
//! - `advisory`: an advisory lock per customer and item, taken in one
//!   statement in a fixed order, in place of the row locks.
//! - `procedure`: one call to a PL/pgSQL function doing the same work in
//!   the server: one round trip, the best Postgres can do, though few
//!   applications keep their logic there.
//!
//! An interactive transaction needs its connection to itself, so a
//! client's `--inflight` orders take turns on it, as on a pool.

use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::Mutex;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, NoTls, Statement};

use super::{Ledger, MAX_ATTEMPTS, Shop, Target};
use crate::cli::Config;
use crate::workload::{
    CUSTOMERS, ITEMS, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT, price,
};

pub struct Postgres {
    conns: Vec<Conn>,
    style: Style,
    retries: AtomicU64,
}

struct Conn {
    c: Client,
    s: Statements,
    /// Held for the length of a W8 transaction.
    txn: Mutex<()>,
}

#[derive(Clone, Copy, PartialEq)]
enum Style {
    Lock,
    Serializable,
    Advisory,
    Procedure,
}

struct Statements {
    read: Statement,
    insert: Statement,
    update: Statement,
    scan: Statement,
    transfer: Statement,
    customer: Statement,
    customer_lock: Statement,
    stock: Statement,
    stock_lock: Statement,
    advisory: Statement,
    take: Statement,
    charge: Statement,
    order: Statement,
    lines: Statement,
    place: Statement,
}

async fn connect(cfg: &Config) -> Client {
    let (client, conn) = tokio_postgres::connect(&cfg.url, NoTls)
        .await
        .expect("connect to postgres");
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            eprintln!("postgres connection error: {e}");
        }
    });
    client
}

async fn prepare(c: &Client, sql: &str) -> Statement {
    c.prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("prepare {sql}: {e}"))
}

impl Target for Postgres {
    const LEDGER: bool = true;

    async fn setup(cfg: &Config) {
        connect(cfg)
            .await
            .batch_execute(
                "DROP TABLE IF EXISTS bench, accounts, transfers;
                 CREATE TABLE bench (id bigint PRIMARY KEY, tenant bigint NOT NULL, ext text NOT NULL UNIQUE,
                                     version bigint NOT NULL, value bytea NOT NULL);
                 CREATE INDEX bench_tenant ON bench (tenant, id);
                 CREATE TABLE accounts (id bigint PRIMARY KEY, balance bigint NOT NULL CHECK (balance >= 0));
                 CREATE TABLE transfers (id bigint PRIMARY KEY, debit bigint NOT NULL, credit bigint NOT NULL,
                                         amount bigint NOT NULL);
                 DROP TABLE IF EXISTS item, stock, customer, orders, order_line;
                 CREATE TABLE item (id bigint PRIMARY KEY, price bigint NOT NULL);
                 CREATE TABLE stock (item bigint PRIMARY KEY, qty bigint NOT NULL CHECK (qty >= 0));
                 CREATE TABLE customer (id bigint PRIMARY KEY, credit bigint NOT NULL CHECK (credit >= 0));
                 CREATE TABLE orders (id bigint PRIMARY KEY, customer bigint NOT NULL, total bigint NOT NULL);
                 CREATE TABLE order_line (order_id bigint NOT NULL, item bigint NOT NULL, qty bigint NOT NULL,
                                          price bigint NOT NULL, PRIMARY KEY (order_id, item));
                 CREATE OR REPLACE FUNCTION place_order(o bigint, cust bigint, items bigint[], qtys bigint[])
                 RETURNS boolean LANGUAGE plpgsql AS $$
                 DECLARE
                   credit_left bigint;
                   short bigint;
                   amount bigint;
                 BEGIN
                   SELECT credit INTO credit_left FROM customer WHERE id = cust FOR UPDATE;
                   PERFORM 1 FROM stock WHERE item = ANY(items) ORDER BY item FOR UPDATE;
                   SELECT count(*) FILTER (WHERE s.qty < t.q), coalesce(sum(t.q * i.price), 0)::bigint
                     INTO short, amount
                     FROM unnest(items, qtys) AS t(it, q) JOIN stock s ON s.item = t.it JOIN item i ON i.id = t.it;
                   IF short > 0 OR amount > credit_left THEN RETURN false; END IF;
                   UPDATE stock s SET qty = s.qty - t.q FROM unnest(items, qtys) AS t(it, q) WHERE s.item = t.it;
                   UPDATE customer SET credit = credit - amount WHERE id = cust;
                   INSERT INTO orders VALUES (o, cust, amount);
                   INSERT INTO order_line
                     SELECT o, t.it, t.q, i.price FROM unnest(items, qtys) AS t(it, q) JOIN item i ON i.id = t.it;
                   RETURN true;
                 END $$;",
            )
            .await
            .expect("create tables");
    }

    async fn open(cfg: &Config) -> Self {
        let mut conns = Vec::new();
        for _ in 0..cfg.concurrency {
            let c = connect(cfg).await;
            let s = Statements {
                read: prepare(&c, "SELECT id, tenant, ext, version, value FROM bench WHERE id = $1").await,
                insert: prepare(
                    &c,
                    "INSERT INTO bench (id, tenant, ext, version, value) VALUES ($1, $2, $3, 1, $4)",
                )
                .await,
                update: prepare(&c, "UPDATE bench SET value = $2, version = version + 1 WHERE id = $1").await,
                scan: prepare(
                    &c,
                    "SELECT id, tenant, ext, version, value FROM bench WHERE tenant = $1 ORDER BY id LIMIT 100",
                )
                .await,
                // One round trip. Both rows are locked in index order, so
                // opposite transfers cannot deadlock; the CHECK constraint
                // refuses an overdraft, which aborts the whole statement.
                transfer: prepare(
                    &c,
                    "WITH u AS (UPDATE accounts SET balance = balance + CASE WHEN id = $1 THEN -$3::bigint ELSE $3::bigint END
                                WHERE id IN ($1, $2) RETURNING id)
                     INSERT INTO transfers (id, debit, credit, amount)
                     SELECT $4, $1, $2, $3 WHERE (SELECT count(*) FROM u) = 2",
                )
                .await,
                customer: prepare(&c, "SELECT credit FROM customer WHERE id = $1").await,
                customer_lock: prepare(&c, "SELECT credit FROM customer WHERE id = $1 FOR UPDATE").await,
                stock: prepare(
                    &c,
                    "SELECT s.item, s.qty, i.price FROM stock s JOIN item i ON i.id = s.item
                     WHERE s.item = ANY($1) ORDER BY s.item",
                )
                .await,
                stock_lock: prepare(
                    &c,
                    "SELECT s.item, s.qty, i.price FROM stock s JOIN item i ON i.id = s.item
                     WHERE s.item = ANY($1) ORDER BY s.item FOR UPDATE OF s",
                )
                .await,
                // The keys come sorted; the subquery keeps them in that
                // order, so every order locks in one global order.
                advisory: prepare(
                    &c,
                    "SELECT pg_advisory_xact_lock(k) FROM (SELECT k FROM unnest($1::bigint[]) k ORDER BY k) s",
                )
                .await,
                take: prepare(&c, "UPDATE stock SET qty = qty - $2 WHERE item = $1").await,
                charge: prepare(&c, "UPDATE customer SET credit = credit - $2 WHERE id = $1").await,
                order: prepare(&c, "INSERT INTO orders (id, customer, total) VALUES ($1, $2, $3)").await,
                lines: prepare(
                    &c,
                    "INSERT INTO order_line (order_id, item, qty, price)
                     SELECT $1, i, q, p FROM unnest($2::bigint[], $3::bigint[], $4::bigint[]) AS t(i, q, p)",
                )
                .await,
                place: prepare(&c, "SELECT place_order($1, $2, $3, $4)").await,
            };
            conns.push(Conn {
                c,
                s,
                txn: Mutex::new(()),
            });
        }
        let style = match cfg.order_style.as_deref() {
            None | Some("lock") => Style::Lock,
            Some("serializable") => Style::Serializable,
            Some("advisory") => Style::Advisory,
            // Invariant: cli accepts only the styles postgres has.
            Some("procedure") => Style::Procedure,
            Some(s) => unreachable!("--order-style {s}"),
        };
        Postgres {
            conns,
            style,
            retries: AtomicU64::new(0),
        }
    }

    async fn run(&self, client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        let conn = &self.conns[client % self.conns.len()];
        let (c, s) = (&conn.c, &conn.s);
        if let Op::Order {
            id,
            customer,
            ref lines,
        } = *op
        {
            let _turn = conn.txn.lock().await;
            return self.order(conn, id, customer, lines).await;
        }
        match *op {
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
                // Insufficient funds: a valid outcome that changes nothing.
                Err(e) if e.code() == Some(&SqlState::CHECK_VIOLATION) => Ok(()),
                r => r.map(|_| ()),
            },
            Op::Order { .. } => unreachable!("orders are placed above"),
        }
        .map_err(|e| e.to_string())
    }

    async fn open_accounts(&self, records: u64) {
        let c = &self.conns[0].c;
        c.execute(
            "INSERT INTO accounts SELECT g, $2::bigint FROM generate_series(0::bigint, $1::bigint - 1) g",
            &[&(records as i64), &(OPENING_BALANCE as i64)],
        )
        .await
        .expect("load accounts");
        c.batch_execute("ANALYZE accounts").await.expect("analyze");
    }

    async fn ledger(&self) -> Ledger {
        let c = &self.conns[0].c;
        let row = c
            .query_one("SELECT sum(balance)::bigint, count(*) FROM accounts", &[])
            .await
            .expect("sum balances");
        let transfers = c
            .query_one("SELECT count(*) FROM transfers", &[])
            .await
            .expect("count transfers")
            .get::<_, i64>(0);
        Ledger {
            total: u128::try_from(row.get::<_, i64>(0)).expect("balances never go below zero"),
            accounts: row.get::<_, i64>(1) as u64,
            transfers: transfers as u64,
        }
    }

    async fn open_shop(&self) {
        let c = &self.conns[0].c;
        let (items, prices): (Vec<i64>, Vec<i64>) =
            (0..ITEMS).map(|i| (i as i64, price(i) as i64)).unzip();
        c.execute(
            "INSERT INTO item SELECT * FROM unnest($1::bigint[], $2::bigint[])",
            &[&items, &prices],
        )
        .await
        .expect("list items");
        c.execute(
            "INSERT INTO stock SELECT g, $2::bigint FROM generate_series(0::bigint, $1::bigint - 1) g",
            &[&(ITEMS as i64), &(OPENING_STOCK as i64)],
        )
        .await
        .expect("stock items");
        c.execute(
            "INSERT INTO customer SELECT g, $2::bigint FROM generate_series(0::bigint, $1::bigint - 1) g",
            &[&(CUSTOMERS as i64), &(OPENING_CREDIT as i64)],
        )
        .await
        .expect("add customers");
        c.batch_execute("ANALYZE item, stock, customer")
            .await
            .expect("analyze");
    }

    async fn shop(&self) -> Shop {
        let row = self.conns[0]
            .c
            .query_one(
                "SELECT (SELECT sum(qty) FROM stock)::bigint, (SELECT sum(credit) FROM customer)::bigint,
                        (SELECT count(*) FROM orders), (SELECT coalesce(sum(total), 0) FROM orders)::bigint,
                        (SELECT coalesce(sum(qty), 0) FROM order_line)::bigint,
                        (SELECT coalesce(sum(qty * price), 0) FROM order_line)::bigint",
                &[],
            )
            .await
            .expect("sum the shop");
        let n = |i| u128::try_from(row.get::<_, i64>(i)).expect("no sum goes below zero");
        Shop {
            stock: n(0),
            credit: n(1),
            orders: n(2) as u64,
            billed: n(3),
            ordered: n(4),
            lines_value: n(5),
        }
    }

    fn retries(&self) -> u64 {
        self.retries.load(Ordering::Relaxed)
    }
}

impl Postgres {
    /// W8, tried again after a serialization failure or a deadlock, up to
    /// [`MAX_ATTEMPTS`] times. Locks are always taken in one order, so a
    /// deadlock should not happen; SERIALIZABLE refuses often.
    async fn order(
        &self,
        conn: &Conn,
        id: u64,
        customer: u64,
        lines: &[(u64, u64)],
    ) -> Result<(), String> {
        let items: Vec<i64> = lines.iter().map(|&(i, _)| i as i64).collect();
        let qtys: Vec<i64> = lines.iter().map(|&(_, q)| q as i64).collect();
        if self.style == Style::Procedure {
            // Placed or declined (false), both valid outcomes.
            return conn
                .c
                .query_one(
                    &conn.s.place,
                    &[&(id as i64), &(customer as i64), &items, &qtys],
                )
                .await
                .map(|_| ())
                .map_err(|e| e.to_string());
        }
        for attempt in 1..=MAX_ATTEMPTS {
            match self
                .try_order(conn, id, customer, lines, &items, &qtys)
                .await
            {
                Ok(()) => return Ok(()),
                Err(e) => {
                    // The transaction is aborted; end it before the next.
                    conn.c
                        .batch_execute("ROLLBACK")
                        .await
                        .map_err(|e| e.to_string())?;
                    let again = matches!(
                        e.code(),
                        Some(&SqlState::T_R_SERIALIZATION_FAILURE)
                            | Some(&SqlState::T_R_DEADLOCK_DETECTED)
                    );
                    if !again || attempt == MAX_ATTEMPTS {
                        return Err(format!("order {id}: {e}"));
                    }
                    self.retries.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        unreachable!("the last attempt returns")
    }

    async fn try_order(
        &self,
        conn: &Conn,
        id: u64,
        customer: u64,
        lines: &[(u64, u64)],
        items: &[i64],
        qtys: &[i64],
    ) -> Result<(), tokio_postgres::Error> {
        let (c, s) = (&conn.c, &conn.s);
        let cust = customer as i64;
        let (credit_stmt, stock_stmt) = match self.style {
            Style::Lock => {
                c.batch_execute("BEGIN").await?;
                (&s.customer_lock, &s.stock_lock)
            }
            Style::Serializable => {
                c.batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
                    .await?;
                (&s.customer, &s.stock)
            }
            Style::Advisory => {
                c.batch_execute("BEGIN").await?;
                // Customers and items in one key space: (kind << 32) | id,
                // so the customer comes first, then the items in order.
                let keys: Vec<i64> = std::iter::once((1i64 << 32) | cust)
                    .chain(items.iter().map(|&i| (2i64 << 32) | i))
                    .collect();
                c.execute(&s.advisory, &[&keys]).await?;
                (&s.customer, &s.stock)
            }
            Style::Procedure => unreachable!("placed in one call"),
        };
        let credit: i64 = c.query_one(credit_stmt, &[&cust]).await?.get(0);
        let stock = c.query(stock_stmt, &[&items]).await?;
        assert_eq!(stock.len(), lines.len(), "every item is listed");
        let mut total = 0i64;
        let mut prices = Vec::with_capacity(lines.len());
        for (row, &(_, qty)) in stock.iter().zip(lines) {
            let (left, p): (i64, i64) = (row.get(1), row.get(2));
            if left < qty as i64 {
                // Out of stock: a valid outcome that changes nothing.
                c.batch_execute("ROLLBACK").await?;
                return Ok(());
            }
            total += p * qty as i64;
            prices.push(p);
        }
        if total > credit {
            // Not enough credit, likewise.
            c.batch_execute("ROLLBACK").await?;
            return Ok(());
        }
        for &(item, qty) in lines {
            c.execute(&s.take, &[&(item as i64), &(qty as i64)]).await?;
        }
        c.execute(&s.charge, &[&cust, &total]).await?;
        c.execute(&s.order, &[&(id as i64), &cust, &total]).await?;
        c.execute(&s.lines, &[&(id as i64), &items, &qtys, &prices])
            .await?;
        c.batch_execute("COMMIT").await
    }
}
