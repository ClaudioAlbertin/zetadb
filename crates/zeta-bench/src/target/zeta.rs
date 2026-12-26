//! Zeta, through its own client.
//!
//! Records live in keyspace `bench` (or `bench0`..`bench{n-1}` with
//! `--keyspaces n`, a tenant's records all in one, so a cluster of several
//! ranges spreads the load, R-PART-5), keyed by id, with a non-unique
//! `by_tenant` index and a unique `by_ext` index. W7 keeps balances in
//! `accounts` and transfers in `transfers`. A write is acknowledged once a
//! majority of the range's replicas has it on disk.
//!
//! W8 keeps prices in `items`, stock in `stock`, credit in `customers`
//! (both numbers that `add` changes) and orders in `orders` and
//! `order_lines`. An order reads its items' prices (`get_many`, no
//! condition: prices are not what orders change), then sends one
//! transaction: take each line's stock, `add(-qty, min 0)`; charge the
//! customer, `add(-total, min 0)`; and write the order and its lines. If
//! a stock or the credit would go below zero, it aborts and changes
//! nothing, a declined order. Two round trips, nothing locked, nothing
//! retried.

use std::future::IntoFuture;
use std::time::Duration;

use tokio::task::JoinSet;
use zeta_client::{
    BatchOp, Client, Error, Op as Write, TxnPart, decode_number, encode_number, key,
};

use super::{Ledger, Shop, Target, kv};
use crate::cli::Config;
use crate::workload::{
    CUSTOMERS, ITEMS, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT, price,
};

const KS: &str = "bench";
const ACCOUNTS: &str = "accounts";
const TRANSFERS: &str = "transfers";
const ITEMS_KS: &str = "items";
const STOCK: &str = "stock";
const CUSTOMERS_KS: &str = "customers";
const ORDERS: &str = "orders";
const LINES: &str = "order_lines";

pub struct Zeta {
    clients: Vec<Client>,
    keyspaces: u64,
}

/// The keyspace holding tenant `t`.
fn ks(keyspaces: u64, tenant: u64) -> String {
    match keyspaces {
        1 => KS.to_string(),
        n => format!("{KS}{}", tenant % n),
    }
}

fn addrs(cfg: &Config) -> Vec<String> {
    cfg.url.split(',').map(str::to_string).collect()
}

impl Target for Zeta {
    const LEDGER: bool = true;
    const BATCHES: bool = true;

    async fn setup(cfg: &Config) {
        let c = Client::connect(addrs(cfg)).await.expect("connect to zeta");
        for t in 0..cfg.keyspaces {
            c.create_keyspace(ks(cfg.keyspaces, t))
                .index("by_tenant")
                .unique_index("by_ext")
                .await
                .expect("create keyspace");
        }
        for name in [
            ACCOUNTS,
            TRANSFERS,
            ITEMS_KS,
            STOCK,
            CUSTOMERS_KS,
            ORDERS,
            LINES,
        ] {
            c.create_keyspace(name).await.expect("create keyspace");
        }
    }

    async fn open(cfg: &Config) -> Self {
        let mut clients = Vec::new();
        for _ in 0..cfg.connections {
            clients.push(
                Client::connect(addrs(cfg))
                    .await
                    .expect("connect to zeta")
                    .with_timeout(Duration::from_secs(10)),
            );
        }
        Zeta {
            clients,
            keyspaces: cfg.keyspaces,
        }
    }

    async fn run(&self, client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        let c = &self.clients[client % self.clients.len()];
        let space = |tenant| ks(self.keyspaces, tenant);
        match *op {
            Op::Read(id) => c
                .get(space(id / PER_TENANT), key![id])
                .await
                .map(|r| assert!(r.is_some(), "missing {id}")),
            Op::Insert(id) => c
                .insert(space(id / PER_TENANT), key![id], value)
                .index_key("by_tenant", key![id / PER_TENANT])
                .index_key("by_ext", key![format!("ext-{id}")])
                .await
                .map(|_| ()),
            Op::Update(id) => c
                .update(space(id / PER_TENANT), key![id], value)
                .await
                .map(|_| ()),
            Op::Updates { ref ids, batch } => {
                // Invariant: `value` holds one value for each id.
                let size = value.len() / ids.len();
                let writes = ids.iter().enumerate().map(|(i, &id)| {
                    let v = &value[i * size..(i + 1) * size];
                    (space(id / PER_TENANT), key![id], v)
                });
                if batch {
                    let ops = writes.map(|(ks, pk, v)| Write::update(ks, pk, v));
                    let results = c.batch().ops(ops).await;
                    results.into_iter().try_for_each(|r| r.map(|_| ()))
                } else {
                    // A task for each, as in an application that serves
                    // many users.
                    let mut out: JoinSet<_> = writes
                        .map(|(ks, pk, v)| c.update(ks, pk, v).into_future())
                        .collect();
                    let mut all = Ok(());
                    while let Some(r) = out.join_next().await {
                        all = all.and(r.expect("a write panicked").map(|_| ()));
                    }
                    all
                }
            }
            Op::Scan(t) => c
                .scan(space(t))
                .index_prefix("by_tenant", key![t])
                .limit(100)
                .page(None)
                .await
                .map(|_| ()),
            Op::Transfer {
                id,
                debit,
                credit,
                amount,
            } => return transfer(c, id, debit, credit, amount).await,
            Op::Order {
                id,
                customer,
                ref lines,
            } => return order(c, id, customer, lines).await,
        }
        .map_err(|e| e.to_string())
    }

    async fn open_accounts(&self, records: u64) {
        // One transaction per 125 accounts, a small part of what a request holds,
        // 16 at a time.
        const PER_TXN: u64 = 125;
        let next = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut tasks = Vec::new();
        for i in 0..16 {
            let (c, next) = (self.clients[i % self.clients.len()].clone(), next.clone());
            tasks.push(tokio::spawn(async move {
                loop {
                    let from = next.fetch_add(PER_TXN, std::sync::atomic::Ordering::Relaxed);
                    if from >= records {
                        break;
                    }
                    let mut txn = c.txn();
                    for id in from..(from + PER_TXN).min(records) {
                        let balance = encode_number(OPENING_BALANCE as i64);
                        txn = txn.op(Write::insert(ACCOUNTS, key![id], balance));
                    }
                    txn.await.expect("load accounts");
                }
            }));
        }
        for t in tasks {
            t.await.expect("an account-loading task panicked");
        }
    }

    async fn ledger(&self) -> Ledger {
        let c = &self.clients[0];
        let (mut total, mut accounts, mut transfers) = (0u128, 0u64, 0u64);
        each(c, ACCOUNTS, |v| {
            total += number(v);
            accounts += 1;
        })
        .await;
        each(c, TRANSFERS, |_| transfers += 1).await;
        Ledger {
            accounts,
            total,
            transfers,
        }
    }

    async fn open_shop(&self) {
        let put = |ks: &str, pk: u64, value: Vec<u8>| Write::insert(ks, key![pk], value);
        let int = |n: u64| encode_number(n as i64).to_vec();
        let ops = (0..ITEMS)
            .flat_map(|i| {
                [
                    put(ITEMS_KS, i, int(price(i))),
                    put(STOCK, i, int(OPENING_STOCK)),
                ]
            })
            .chain((0..CUSTOMERS).map(|i| put(CUSTOMERS_KS, i, int(OPENING_CREDIT))));
        let ops: Vec<BatchOp> = ops.map(BatchOp::from).collect();
        for part in ops.chunks(1000) {
            for r in self.clients[0].batch().ops(part.iter().cloned()).await {
                r.expect("open the shop");
            }
        }
    }

    async fn shop(&self) -> Shop {
        let c = &self.clients[0];
        let mut shop = Shop::default();
        each(c, STOCK, |v| shop.stock += number(v)).await;
        each(c, CUSTOMERS_KS, |v| shop.credit += number(v)).await;
        each(c, ORDERS, |v| {
            shop.orders += 1;
            shop.billed += kv::num(v, 1) as u128;
        })
        .await;
        each(c, LINES, |v| {
            shop.ordered += kv::num(v, 0) as u128;
            shop.lines_value += (kv::num(v, 0) * kv::num(v, 1)) as u128;
        })
        .await;
        shop
    }
}

/// Every record of keyspace `ks`, to `f` with its value.
async fn each(c: &Client, ks: &str, mut f: impl FnMut(&[u8])) {
    let mut all = c.scan(ks);
    while let Some(item) = all
        .next()
        .await
        .unwrap_or_else(|e| panic!("scan {ks}: {e}"))
    {
        f(&item.record.value);
    }
}

/// A balance, stock or credit, which never goes below zero.
fn number(v: &[u8]) -> u128 {
    let n = decode_number(v).expect("a number");
    u128::try_from(n).expect("never below zero")
}

/// A W8 order: read the prices, then one transaction of checked adds and
/// puts (R-API-7, R-TXN-8).
async fn order(c: &Client, id: u64, customer: u64, lines: &[(u64, u64)]) -> Result<(), String> {
    let pks: Vec<_> = lines.iter().map(|&(i, _)| key![i]).collect();
    let prices = c
        .get_many(ITEMS_KS, &pks)
        .await
        .map_err(|e| e.to_string())?;
    let mut txn = c.txn();
    let mut total = 0u64;
    for (&(item, qty), p) in lines.iter().zip(prices) {
        // Invariant: open_shop listed every item, and prices never change.
        let unit = decode_number(&p.expect("every item is listed").value).expect("a price") as u64;
        total += unit * qty;
        txn = txn
            .op(Write::increment(STOCK, key![item], -(qty as i64)).min(0))
            .op(Write::insert(LINES, key![id, item], kv::nums(&[qty, unit])));
    }
    let txn = txn
        .op(Write::increment(CUSTOMERS_KS, key![customer], -(total as i64)).min(0))
        .op(Write::insert(
            ORDERS,
            key![id],
            kv::nums(&[customer, total]),
        ));
    // A resend after an unknown outcome cannot apply the order twice: the
    // order's put requires it not to exist, so a second application aborts.
    match txn.await {
        Ok(_) => Ok(()),
        // Declined, for want of stock or credit or both: every failed part
        // is a checked add that would have gone below zero.
        Err(Error::Aborted(failed))
            if !failed.is_empty()
                && failed.iter().all(|f| {
                    matches!(f.part, TxnPart::Op(_)) && matches!(f.error, Error::OutOfRange { .. })
                }) =>
        {
            Ok(())
        }
        Err(e) => Err(format!("order {id} failed: {e}")),
    }
}

/// A W7 transfer: one transaction of two checked adds and the transfer
/// record (R-API-7). The debit may not go below zero; if it would, the
/// transaction aborts and nothing changes, which is a valid outcome. No
/// read and no version condition, so concurrent transfers on the same
/// account never conflict and nothing is retried: one round trip.
async fn transfer(c: &Client, id: u64, debit: u64, credit: u64, amount: u64) -> Result<(), String> {
    let delta = amount as i64;
    let record: Vec<u8> = [debit, credit, amount]
        .iter()
        .flat_map(|v| v.to_be_bytes())
        .collect();
    let txn = c
        .txn()
        .op(Write::increment(ACCOUNTS, key![debit], -delta).min(0))
        .op(Write::increment(ACCOUNTS, key![credit], delta))
        .op(Write::insert(TRANSFERS, key![id], record));
    match txn.await {
        Ok(_) => Ok(()),
        // Insufficient funds.
        Err(Error::Aborted(failed))
            if matches!(failed.as_slice(), [f] if f.part == TxnPart::Op(0)
                && matches!(f.error, Error::OutOfRange { .. })) =>
        {
            Ok(())
        }
        Err(e) => Err(format!("transfer {id} failed: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The batches the server has answered, from its metrics.
    async fn batches(admin: std::net::SocketAddr) -> u64 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(admin).await.unwrap();
        s.write_all(b"GET /metrics HTTP/1.1\r\nHost: zeta\r\n\r\n")
            .await
            .unwrap();
        let mut page = String::new();
        s.read_to_string(&mut page).await.unwrap();
        let count = "zeta_request_duration_seconds_count{op=\"batch\"} ";
        let line = page.lines().find_map(|l| l.strip_prefix(count));
        // The line is not there before the first batch.
        line.map_or(0, |n| n.parse().unwrap())
    }

    /// W3b and W3s write every record they name, each with its own value,
    /// and fail if one of their writes does. Only W3b sends batches.
    // spec: R-API-8
    #[tokio::test(flavor = "multi_thread")]
    async fn updates_reach_every_record_in_a_batch_and_side_by_side() {
        let data = std::env::temp_dir().join(format!("zeta-bench-updates-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&data);
        let server = zeta_server::Server::start(zeta_server::Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            admin: Some("127.0.0.1:0".parse().unwrap()),
            data: data.clone(),
            ranges: 2,
            ..Default::default()
        })
        .await
        .unwrap();
        let flags = format!(
            "--target zeta --url {} --connections 1 --keyspaces 2",
            server.addr
        );
        let args: Vec<String> = flags.split(' ').map(str::to_string).collect();
        let cfg = crate::cli::parse(&args).unwrap();
        Zeta::setup(&cfg).await;
        let t = Zeta::open(&cfg).await;
        // Two tenants, so both keyspaces.
        let ids: Vec<u64> = (PER_TENANT - 5..PER_TENANT + 5).collect();
        for &id in &ids {
            t.run(0, &Op::Insert(id), vec![0; 3]).await.unwrap();
        }
        for (batch, salt) in [(true, 1u8), (false, 101)] {
            let value: Vec<u8> = (0..10).flat_map(|i| [i + salt; 3]).collect();
            let ids = ids.clone();
            let before = batches(server.admin_addr.unwrap()).await;
            t.run(0, &Op::Updates { ids, batch }, value).await.unwrap();
            let sent = batches(server.admin_addr.unwrap()).await - before;
            assert_eq!(sent > 0, batch, "{sent} batches");
            for i in 0..10 {
                let id = PER_TENANT - 5 + i;
                let r = t.clients[0].get(ks(2, id / PER_TENANT), key![id]).await;
                assert_eq!(r.unwrap().unwrap().value, [i as u8 + salt; 3]);
            }
            let missing = Op::Updates {
                ids: vec![PER_TENANT, 9_999],
                batch,
            };
            assert!(t.run(0, &missing, vec![7; 6]).await.is_err());
        }
        drop(server);
        let _ = std::fs::remove_dir_all(&data);
    }
}
