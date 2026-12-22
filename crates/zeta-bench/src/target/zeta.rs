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

use std::time::Duration;

use zeta_client::Client;
use zeta_core::{
    Condition, IndexDef, IndexKey, ScanRequest, Txn, TxnOutcome, TxnPart, WriteOp, decode_number,
    encode_number, tuple,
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

    async fn setup(cfg: &Config) {
        let c = Client::connect_cluster(&addrs(cfg))
            .await
            .expect("connect to zeta");
        for t in 0..cfg.keyspaces {
            c.create_keyspace(
                &ks(cfg.keyspaces, t),
                &[
                    IndexDef::new("by_tenant", false),
                    IndexDef::new("by_ext", true),
                ],
            )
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
            c.create_keyspace(name, &[]).await.expect("create keyspace");
        }
    }

    async fn open(cfg: &Config) -> Self {
        let mut clients = Vec::new();
        for _ in 0..cfg.connections {
            clients.push(
                Client::connect_cluster(&addrs(cfg))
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
                .get(&space(id / PER_TENANT), &tuple![id])
                .await
                .map(|r| assert!(r.is_some(), "missing {id}")),
            Op::Insert(id) => c
                .write(&WriteOp::Put {
                    keyspace: space(id / PER_TENANT),
                    pk: tuple![id],
                    value,
                    keys: Some(vec![
                        IndexKey::new("by_tenant", tuple![id / PER_TENANT]),
                        IndexKey::new("by_ext", tuple![format!("ext-{id}")]),
                    ]),
                    cond: Some(Condition::NotExists),
                    ttl_ms: None,
                })
                .await
                .map(|_| ()),
            Op::Update(id) => c
                .put(&space(id / PER_TENANT), tuple![id], value)
                .await
                .map(|_| ()),
            Op::Scan(t) => c
                .scan(&ScanRequest::prefix(
                    space(t),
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
        // One transaction per 125 accounts, under the limit of 256 parts,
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
                    let ops = (from..(from + PER_TXN).min(records))
                        .map(|id| WriteOp::Put {
                            keyspace: ACCOUNTS.into(),
                            pk: tuple![id],
                            value: encode_number(OPENING_BALANCE as i64).to_vec(),
                            keys: None,
                            cond: Some(Condition::NotExists),
                            ttl_ms: None,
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
        let put = |ks: &str, pk: u64, value: Vec<u8>| WriteOp::Put {
            keyspace: ks.into(),
            pk: tuple![pk],
            value,
            keys: None,
            cond: Some(Condition::NotExists),
            ttl_ms: None,
        };
        let int = |n: u64| encode_number(n as i64).to_vec();
        let ops = (0..ITEMS)
            .flat_map(|i| {
                [
                    put(ITEMS_KS, i, int(price(i))),
                    put(STOCK, i, int(OPENING_STOCK)),
                ]
            })
            .chain((0..CUSTOMERS).map(|i| put(CUSTOMERS_KS, i, int(OPENING_CREDIT))));
        self.clients[0].load(ops).await.expect("open the shop");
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

/// Every record of keyspace `ks`, in pages, to `f` with its value.
async fn each(c: &Client, ks: &str, mut f: impl FnMut(&[u8])) {
    let mut req = ScanRequest {
        keyspace: ks.into(),
        index: None,
        start: std::ops::Bound::Unbounded,
        end: std::ops::Bound::Unbounded,
        reverse: false,
        limit: 1000,
        cursor: None,
    };
    loop {
        let page = c
            .scan(&req)
            .await
            .unwrap_or_else(|e| panic!("scan {ks}: {e}"));
        for item in &page.items {
            f(&item.record.value);
        }
        match page.cursor {
            Some(cur) => req.cursor = Some(cur),
            None => break,
        }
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
    let pks: Vec<_> = lines.iter().map(|&(i, _)| tuple![i]).collect();
    let prices = c
        .get_many(ITEMS_KS, &pks)
        .await
        .map_err(|e| e.to_string())?;
    let mut ops = Vec::with_capacity(2 * lines.len() + 2);
    let mut total = 0u64;
    for (&(item, qty), p) in lines.iter().zip(prices) {
        // Invariant: open_shop listed every item, and prices never change.
        let unit = decode_number(&p.expect("every item is listed").value).expect("a price") as u64;
        total += unit * qty;
        ops.push(WriteOp::Add {
            keyspace: STOCK.into(),
            pk: tuple![item],
            delta: -(qty as i64),
            min: Some(0),
            max: None,
            cond: None,
            ttl_ms: None,
        });
        ops.push(WriteOp::Put {
            keyspace: LINES.into(),
            pk: tuple![id, item],
            value: kv::nums(&[qty, unit]),
            keys: None,
            cond: Some(Condition::NotExists),
            ttl_ms: None,
        });
    }
    ops.push(WriteOp::Add {
        keyspace: CUSTOMERS_KS.into(),
        pk: tuple![customer],
        delta: -(total as i64),
        min: Some(0),
        max: None,
        cond: None,
        ttl_ms: None,
    });
    ops.push(WriteOp::Put {
        keyspace: ORDERS.into(),
        pk: tuple![id],
        value: kv::nums(&[customer, total]),
        keys: None,
        cond: Some(Condition::NotExists),
        ttl_ms: None,
    });
    let txn = Txn {
        conditions: vec![],
        ops,
    };
    // A resend after an unknown outcome cannot apply the order twice: the
    // order's put requires it not to exist, so a second application aborts.
    match c.txn(&txn).await.map_err(|e| e.to_string())? {
        TxnOutcome::Committed(_) => Ok(()),
        // Declined, for want of stock or credit or both: every failed part
        // is a checked add that would have gone below zero.
        TxnOutcome::Aborted(failed)
            if !failed.is_empty()
                && failed.iter().all(|f| {
                    matches!(f, (TxnPart::Op(_), zeta_core::Error::OutOfRange { .. }))
                }) =>
        {
            Ok(())
        }
        TxnOutcome::Aborted(failed) => Err(format!("order {id} failed: {failed:?}")),
    }
}

/// A W7 transfer: one transaction of two checked adds and the transfer
/// record (R-API-7). The debit may not go below zero; if it would, the
/// transaction aborts and nothing changes, which is a valid outcome. No
/// read and no version condition, so concurrent transfers on the same
/// account never conflict and nothing is retried: one round trip.
async fn transfer(c: &Client, id: u64, debit: u64, credit: u64, amount: u64) -> Result<(), String> {
    let delta = amount as i64;
    let add = |pk: u64, delta: i64, min: Option<i64>| WriteOp::Add {
        keyspace: ACCOUNTS.into(),
        pk: tuple![pk],
        delta,
        min,
        max: None,
        cond: None,
        ttl_ms: None,
    };
    let record: Vec<u8> = [debit, credit, amount]
        .iter()
        .flat_map(|v| v.to_be_bytes())
        .collect();
    let txn = Txn {
        conditions: vec![],
        ops: vec![
            add(debit, -delta, Some(0)),
            add(credit, delta, None),
            WriteOp::Put {
                keyspace: TRANSFERS.into(),
                pk: tuple![id],
                value: record,
                keys: None,
                cond: Some(Condition::NotExists),
                ttl_ms: None,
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
