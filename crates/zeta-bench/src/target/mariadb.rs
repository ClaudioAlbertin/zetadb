//! MariaDB, through mysql_async, with the tables in the storage engine
//! `--maria-engine` names: InnoDB (a B-tree, the default) or RocksDB
//! (MyRocks, an LSM tree).
//!
//! The Postgres target's schema in MariaDB's types. A W7 transfer is one
//! call to a stored procedure, one round trip as Postgres's single
//! statement is. A write is acknowledged once committed; how durable that
//! is depends on the server's settings (the benchmark scripts flush the log
//! on every commit). The protocol has no pipelining, so the connection
//! pool holds one connection per request that may be out, all opened
//! before the run. A connection keeps its prepared statements: the pool's
//! default would reset it each time it is handed back, clearing them, and
//! make every request prepare its statement again.
//!
//! W8 places an order as the Postgres target's `lock` style does: an
//! interactive transaction that locks the customer and the items' stock
//! (`SELECT ... FOR UPDATE`, in item order), checks them in the
//! application and writes; 8 round trips plus one per line. MariaDB has
//! no `FOR UPDATE OF`, so the prices are read in a statement of their
//! own: joined, the lock would cover the item rows too, and every order
//! for a hot item would queue on its price.
//! `--order-style procedure` does the same in a stored procedure, one
//! round trip. A deadlock is tried again. No foreign keys: MyRocks has
//! none, and the other targets neither.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use mysql_async::prelude::*;
use mysql_async::{Conn, Pool, PoolConstraints, PoolOpts, Row, Value};

use super::{Ledger, MAX_ATTEMPTS, Shop, Target};
use crate::cli::Config;
use crate::workload::{
    CUSTOMERS, ITEMS, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT, price,
};

/// MariaDB's ER_CONSTRAINT_FAILED: a CHECK constraint refused a row.
const CONSTRAINT_FAILED: u16 = 4025;

/// ER_LOCK_DEADLOCK: the transaction was rolled back to break a deadlock.
const DEADLOCK: u16 = 1213;

pub struct MariaDb {
    pool: Pool,
    procedure: bool,
    retries: AtomicU64,
}

fn pool(cfg: &Config, conns: usize) -> Pool {
    let opts = mysql_async::Opts::from_url(&cfg.url).expect("--url is a mysql:// URL");
    let conns = conns.max(1);
    // Invariant: min == max ≥ 1, so the constraints are valid.
    let limits = PoolConstraints::new(conns, conns).expect("min ≤ max");
    Pool::new(
        mysql_async::OptsBuilder::from_opts(opts).pool_opts(
            PoolOpts::default()
                .with_constraints(limits)
                .with_reset_connection(false)
                // Idle connections stay open for the whole run.
                .with_inactive_connection_ttl(Duration::from_secs(24 * 3600)),
        ),
    )
}

impl Target for MariaDb {
    const LEDGER: bool = true;

    /// The tables, in the engine named, and the transfer procedure. Both
    /// accounts are locked in key order, so opposite transfers cannot
    /// deadlock; the CHECK constraint refuses an overdraft, and the
    /// handler then rolls the whole transfer back.
    async fn setup(cfg: &Config) {
        let mut c = pool(cfg, 1).get_conn().await.expect("connect to mariadb");
        let engine = &cfg.maria_engine;
        // MyRocks is a plugin; the server may not have loaded it.
        if engine.eq_ignore_ascii_case("rocksdb")
            && c.query_first::<String, _>(
                "SELECT engine FROM information_schema.engines WHERE engine = 'ROCKSDB'",
            )
            .await
            .expect("list engines")
            .is_none()
        {
            c.query_drop("INSTALL SONAME 'ha_rocksdb'")
                .await
                .expect("install MyRocks");
        }
        let statements = [
            "DROP PROCEDURE IF EXISTS transfer".to_string(),
            "DROP TABLE IF EXISTS bench, accounts, transfers".to_string(),
            "DROP PROCEDURE IF EXISTS place_order".to_string(),
            "DROP TABLE IF EXISTS item, stock, customer, orders, order_line".to_string(),
            format!("CREATE TABLE item (id BIGINT PRIMARY KEY, price BIGINT NOT NULL) ENGINE={engine}"),
            format!(
                "CREATE TABLE stock (item BIGINT PRIMARY KEY, qty BIGINT NOT NULL CHECK (qty >= 0)) ENGINE={engine}"
            ),
            format!(
                "CREATE TABLE customer (id BIGINT PRIMARY KEY, credit BIGINT NOT NULL CHECK (credit >= 0))
                     ENGINE={engine}"
            ),
            format!(
                "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL, total BIGINT NOT NULL)
                     ENGINE={engine}"
            ),
            format!(
                "CREATE TABLE order_line (order_id BIGINT NOT NULL, item BIGINT NOT NULL, qty BIGINT NOT NULL,
                     price BIGINT NOT NULL, PRIMARY KEY (order_id, item)) ENGINE={engine}"
            ),
            // The lines come as JSON, [[item, qty], ...] sorted by item.
            // Local names differ from every column name: MariaDB would
            // read a column's name as the variable.
            "CREATE PROCEDURE place_order(o BIGINT, cust BIGINT, ls TEXT)
             BEGIN
               DECLARE credit_left, cost, have, unit, it, q BIGINT DEFAULT 0;
               DECLARE n, k INT DEFAULT 0;
               DECLARE enough BOOLEAN DEFAULT TRUE;
               DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN ROLLBACK; RESIGNAL; END;
               START TRANSACTION;
               SELECT credit INTO credit_left FROM customer WHERE id = cust FOR UPDATE;
               SET n = JSON_LENGTH(ls);
               WHILE k < n DO
                 SET it = JSON_VALUE(ls, CONCAT('$[', k, '][0]')), q = JSON_VALUE(ls, CONCAT('$[', k, '][1]'));
                 SELECT qty INTO have FROM stock WHERE item = it FOR UPDATE;
                 SELECT price INTO unit FROM item WHERE id = it;
                 IF have < q THEN SET enough = FALSE; END IF;
                 SET cost = cost + unit * q, k = k + 1;
               END WHILE;
               IF NOT enough OR cost > credit_left THEN
                 ROLLBACK;
               ELSE
                 SET k = 0;
                 WHILE k < n DO
                   SET it = JSON_VALUE(ls, CONCAT('$[', k, '][0]')), q = JSON_VALUE(ls, CONCAT('$[', k, '][1]'));
                   UPDATE stock SET qty = qty - q WHERE item = it;
                   INSERT INTO order_line (order_id, item, qty, price)
                     SELECT o, it, q, price FROM item WHERE id = it;
                   SET k = k + 1;
                 END WHILE;
                 UPDATE customer SET credit = credit - cost WHERE id = cust;
                 INSERT INTO orders (id, customer, total) VALUES (o, cust, cost);
                 COMMIT;
               END IF;
             END"
            .to_string(),
            // ext is binary: MyRocks indexes only binary collations by default.
            format!(
                "CREATE TABLE bench (id BIGINT PRIMARY KEY, tenant BIGINT NOT NULL,
                     ext VARBINARY(32) NOT NULL UNIQUE, version BIGINT NOT NULL, value MEDIUMBLOB NOT NULL,
                     INDEX bench_tenant (tenant, id)) ENGINE={engine}"
            ),
            format!(
                "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL CHECK (balance >= 0))
                     ENGINE={engine}"
            ),
            format!(
                "CREATE TABLE transfers (id BIGINT PRIMARY KEY, debit BIGINT NOT NULL, credit BIGINT NOT NULL,
                     amount BIGINT NOT NULL) ENGINE={engine}"
            ),
            "CREATE PROCEDURE transfer(d BIGINT, c BIGINT, a BIGINT, t BIGINT)
             BEGIN
               DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN ROLLBACK; RESIGNAL; END;
               START TRANSACTION;
               UPDATE accounts SET balance = balance + IF(id = d, -a, a) WHERE id IN (d, c) ORDER BY id;
               IF ROW_COUNT() = 2 THEN
                 INSERT INTO transfers (id, debit, credit, amount) VALUES (t, d, c, a);
               END IF;
               COMMIT;
             END"
            .to_string(),
        ];
        for s in statements {
            c.query_drop(s).await.expect("create the schema");
        }
    }

    async fn open(cfg: &Config) -> Self {
        let conns = cfg.concurrency * cfg.inflight;
        let pool = pool(cfg, conns);
        // Open every connection now, so the measured runs never wait for
        // one; they go back to the pool when dropped.
        let mut held = Vec::with_capacity(conns);
        for _ in 0..conns {
            held.push(pool.get_conn().await.expect("connect to mariadb"));
        }
        drop(held);
        MariaDb {
            pool,
            procedure: cfg.order_style.as_deref() == Some("procedure"),
            retries: AtomicU64::new(0),
        }
    }

    async fn run(&self, _client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        let mut c = self.pool.get_conn().await.map_err(|e| e.to_string())?;
        if let Op::Order {
            id,
            customer,
            ref lines,
        } = *op
        {
            return self.order(&mut c, id, customer, lines).await;
        }
        match *op {
            Op::Read(id) => c
                .exec_first::<Row, _, _>(
                    "SELECT id, tenant, ext, version, value FROM bench WHERE id = ?",
                    (id as i64,),
                )
                .await
                .map(|r| assert!(r.is_some(), "missing {id}")),
            Op::Insert(id) => {
                c.exec_drop(
                    "INSERT INTO bench (id, tenant, ext, version, value) VALUES (?, ?, ?, 1, ?)",
                    (id as i64, (id / PER_TENANT) as i64, format!("ext-{id}"), value),
                )
                .await
            }
            Op::Update(id) => {
                c.exec_drop(
                    "UPDATE bench SET value = ?, version = version + 1 WHERE id = ?",
                    (value, id as i64),
                )
                .await
            }
            Op::Scan(t) => c
                .exec::<Row, _, _>(
                    "SELECT id, tenant, ext, version, value FROM bench WHERE tenant = ? ORDER BY id LIMIT 100",
                    (t as i64,),
                )
                .await
                .map(|_| ()),
            Op::Transfer {
                id,
                debit,
                credit,
                amount,
            } => match c
                .exec_drop(
                    "CALL transfer(?, ?, ?, ?)",
                    (debit as i64, credit as i64, amount as i64, id as i64),
                )
                .await
            {
                // Insufficient funds: a valid outcome that changes nothing.
                Err(mysql_async::Error::Server(e)) if e.code == CONSTRAINT_FAILED => Ok(()),
                r => r,
            },
            Op::Order { .. } => unreachable!("orders are placed above"),
        }
        .map_err(|e| e.to_string())
    }

    /// The accounts come from MariaDB's sequence engine.
    async fn open_accounts(&self, records: u64) {
        let mut c = self.pool.get_conn().await.expect("connect to mariadb");
        c.query_drop(format!(
            "INSERT INTO accounts SELECT seq, {OPENING_BALANCE} FROM seq_0_to_{}",
            records - 1
        ))
        .await
        .expect("load accounts");
        c.query_drop("ANALYZE TABLE accounts")
            .await
            .expect("analyze");
    }

    async fn ledger(&self) -> Ledger {
        let mut c = self.pool.get_conn().await.expect("connect to mariadb");
        let (total, accounts) = c
            .query_first::<(i64, i64), _>(
                "SELECT CAST(SUM(balance) AS SIGNED), COUNT(*) FROM accounts",
            )
            .await
            .expect("sum balances")
            .expect("an aggregate returns one row");
        let transfers = c
            .query_first::<i64, _>("SELECT COUNT(*) FROM transfers")
            .await
            .expect("count transfers")
            .expect("an aggregate returns one row");
        Ledger {
            total: u128::try_from(total).expect("balances never go below zero"),
            accounts: accounts as u64,
            transfers: transfers as u64,
        }
    }

    async fn open_shop(&self) {
        let mut c = self.pool.get_conn().await.expect("connect to mariadb");
        let items: Vec<String> = (0..ITEMS).map(|i| format!("({i},{})", price(i))).collect();
        for s in [
            format!("INSERT INTO item (id, price) VALUES {}", items.join(",")),
            format!(
                "INSERT INTO stock SELECT seq, {OPENING_STOCK} FROM seq_0_to_{}",
                ITEMS - 1
            ),
            format!(
                "INSERT INTO customer SELECT seq, {OPENING_CREDIT} FROM seq_0_to_{}",
                CUSTOMERS - 1
            ),
            "ANALYZE TABLE item, stock, customer".to_string(),
        ] {
            c.query_drop(s).await.expect("open the shop");
        }
    }

    async fn shop(&self) -> Shop {
        let mut c = self.pool.get_conn().await.expect("connect to mariadb");
        let row: Row = c
            .query_first(
                "SELECT (SELECT CAST(SUM(qty) AS SIGNED) FROM stock), (SELECT CAST(SUM(credit) AS SIGNED) FROM customer),
                        (SELECT COUNT(*) FROM orders), (SELECT CAST(COALESCE(SUM(total), 0) AS SIGNED) FROM orders),
                        (SELECT CAST(COALESCE(SUM(qty), 0) AS SIGNED) FROM order_line),
                        (SELECT CAST(COALESCE(SUM(qty * price), 0) AS SIGNED) FROM order_line)",
            )
            .await
            .expect("sum the shop")
            .expect("one row");
        let n = |i| {
            let v: i64 = row.get(i).expect("a number");
            u128::try_from(v).expect("no sum goes below zero")
        };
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

impl MariaDb {
    /// W8, tried again after a deadlock, up to [`MAX_ATTEMPTS`] times.
    async fn order(
        &self,
        c: &mut Conn,
        id: u64,
        customer: u64,
        lines: &[(u64, u64)],
    ) -> Result<(), String> {
        for attempt in 1..=MAX_ATTEMPTS {
            let tried = if self.procedure {
                let ls: Vec<String> = lines.iter().map(|(i, q)| format!("[{i},{q}]")).collect();
                c.exec_drop(
                    "CALL place_order(?, ?, ?)",
                    (id as i64, customer as i64, format!("[{}]", ls.join(","))),
                )
                .await
            } else {
                try_order(c, id, customer, lines).await
            };
            match tried {
                Ok(()) => return Ok(()),
                Err(e) => {
                    // The connection goes back to the pool as it is, so no
                    // transaction may stay open on it.
                    c.query_drop("ROLLBACK").await.map_err(|e| e.to_string())?;
                    let deadlock =
                        matches!(&e, mysql_async::Error::Server(s) if s.code == DEADLOCK);
                    if !deadlock || attempt == MAX_ATTEMPTS {
                        return Err(format!("order {id}: {e}"));
                    }
                    self.retries.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        unreachable!("the last attempt returns")
    }
}

/// One attempt at a W8 order, as an interactive transaction.
async fn try_order(
    c: &mut Conn,
    id: u64,
    customer: u64,
    lines: &[(u64, u64)],
) -> Result<(), mysql_async::Error> {
    let cust = customer as i64;
    let marks = vec!["?"; lines.len()].join(",");
    let items: Vec<Value> = lines.iter().map(|&(i, _)| Value::from(i as i64)).collect();
    c.query_drop("START TRANSACTION").await?;
    let credit: Option<i64> = c
        .exec_first(
            "SELECT credit FROM customer WHERE id = ? FOR UPDATE",
            (cust,),
        )
        .await?;
    let credit = credit.expect("every customer exists");
    let stock: Vec<(i64, i64)> = c
        .exec(
            format!("SELECT item, qty FROM stock WHERE item IN ({marks}) ORDER BY item FOR UPDATE"),
            items.clone(),
        )
        .await?;
    let prices: Vec<(i64, i64)> = c
        .exec(
            format!("SELECT id, price FROM item WHERE id IN ({marks}) ORDER BY id"),
            items,
        )
        .await?;
    assert_eq!(stock.len(), lines.len(), "every item is stocked");
    assert_eq!(prices.len(), lines.len(), "every item is priced");
    let mut total = 0i64;
    for ((&(_, left), &(_, unit)), &(_, qty)) in stock.iter().zip(&prices).zip(lines) {
        total += unit * qty as i64;
        if left < qty as i64 {
            // Out of stock: a valid outcome that changes nothing.
            return c.query_drop("ROLLBACK").await;
        }
    }
    if total > credit {
        // Not enough credit, likewise.
        return c.query_drop("ROLLBACK").await;
    }
    for &(item, qty) in lines {
        c.exec_drop(
            "UPDATE stock SET qty = qty - ? WHERE item = ?",
            (qty as i64, item as i64),
        )
        .await?;
    }
    c.exec_drop(
        "UPDATE customer SET credit = credit - ? WHERE id = ?",
        (total, cust),
    )
    .await?;
    c.exec_drop(
        "INSERT INTO orders (id, customer, total) VALUES (?, ?, ?)",
        (id as i64, cust, total),
    )
    .await?;
    let rows = vec!["(?, ?, ?, ?)"; lines.len()].join(",");
    let params: Vec<Value> = prices
        .iter()
        .zip(lines)
        .flat_map(|(&(item, unit), &(_, qty))| [id as i64, item, qty as i64, unit].map(Value::from))
        .collect();
    c.exec_drop(
        format!("INSERT INTO order_line (order_id, item, qty, price) VALUES {rows}"),
        params,
    )
    .await?;
    c.query_drop("COMMIT").await
}
