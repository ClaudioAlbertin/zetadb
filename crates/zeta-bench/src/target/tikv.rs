//! TiKV, through its transactional API, as TiDB uses it: `--url` is a PD
//! address.
//!
//! Keys as in [`super::kv`]. A read is a snapshot read at a fresh
//! timestamp; W2 and W3 are optimistic transactions writing the record and
//! its index entries, acknowledged once committed through Raft (TiKV
//! syncs its Raft log on every write by default).
//!
//! W7 and W8 are pessimistic transactions, TiDB's default. A transfer locks
//! both accounts as it reads them, checks, writes and commits. An order: lock the customer and
//! the items' stock as it reads them (`get_for_update`, so a concurrent
//! order waits rather than conflicts), read the prices, check, write and
//! commit: about 5 round trips to TiKV and PD. A deadlock or conflict is
//! tried again. The shop's keys are in [`super::kv`].

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tikv_client::{
    CheckLevel, Key, KvPair, Snapshot, Transaction, TransactionClient, TransactionOptions,
};

use super::{Ledger, MAX_ATTEMPTS, Shop, TIMEOUT, Target, kv};
use crate::cli::Config;
use crate::workload::{
    CUSTOMERS, ITEMS, MATCHES, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT,
    STATUSES, price, scan_records,
};

pub struct Tikv {
    clients: Vec<Arc<TransactionClient>>,
    /// Records a W4 reads.
    scan: u32,
    retries: AtomicU64,
}

impl Target for Tikv {
    /// A fresh store needs no schema.
    async fn setup(_: &Config) {}

    async fn open(cfg: &Config) -> Self {
        // A client multiplexes its requests over one connection to each
        // store, and has one more to the placement driver.
        let config = tikv_client::Config::default().with_timeout(TIMEOUT);
        let mut clients = Vec::new();
        for _ in 0..cfg.clients() {
            clients.push(Arc::new(
                TransactionClient::new_with_config(vec![cfg.url.clone()], config.clone())
                    .await
                    .expect("connect to tikv"),
            ));
        }
        Tikv {
            clients,
            scan: scan_records(cfg.value_size) as u32,
            retries: AtomicU64::new(0),
        }
    }

    async fn run(&self, client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        let c = &self.clients[client % self.clients.len()];
        if let Op::Transfer { .. } | Op::Order { .. } = op {
            return self.transact(c, op).await;
        }
        let r: Result<(), tikv_client::Error> = async {
            match *op {
                Op::Read(id) => {
                    let ts = c.current_timestamp().await?;
                    let mut s = c.snapshot(ts, TransactionOptions::new_optimistic());
                    assert!(s.get(kv::rec(id)).await?.is_some(), "missing {id}");
                }
                Op::Insert(id) => {
                    let mut t = c.begin_optimistic().await?;
                    t.insert(kv::rec(id), kv::versioned(1, &value)).await?;
                    t.insert(kv::ext(id), id.to_be_bytes().to_vec()).await?;
                    t.put(kv::tenant(id / PER_TENANT, id), Vec::new()).await?;
                    t.commit().await?;
                }
                Op::Update(id) => {
                    let mut attempt = 1;
                    while let Err(e) = try_update(c, id, &value).await {
                        if !conflict(&e) || attempt == MAX_ATTEMPTS {
                            return Err(e);
                        }
                        attempt += 1;
                        self.retries.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Op::Scan(tenant) => {
                    let ts = c.current_timestamp().await?;
                    let mut s = c.snapshot(ts, TransactionOptions::new_optimistic());
                    let ids: Vec<_> = s
                        .scan_keys(kv::tenant(tenant, 0)..kv::tenant(tenant + 1, 0), self.scan)
                        .await?
                        .map(|k| {
                            let k: Vec<u8> = k.into();
                            kv::rec(kv::tenant_id(&k))
                        })
                        .collect();
                    let _ = s.batch_get(ids).await?.count();
                }
                Op::AddTask(id) => {
                    let mut t = c.begin_optimistic().await?;
                    t.insert(kv::task(id), value.clone()).await?;
                    let status = kv::nums(&[id % STATUSES]);
                    t.put(kv::task_of(id / PER_TENANT, id), status).await?;
                    t.commit().await?;
                }
                Op::Tasks { tenant, status } => {
                    let ts = c.current_timestamp().await?;
                    let mut s = c.snapshot(ts, TransactionOptions::new_optimistic());
                    let of = kv::task_of(tenant, 0)..kv::task_of(tenant + 1, 0);
                    let ids: Vec<_> = s
                        .scan(of, PER_TENANT as u32)
                        .await?
                        .filter(|p| kv::num(&p.1, 0) == status)
                        .map(|p| {
                            let k: Vec<u8> = p.0.into();
                            kv::task(kv::tenant_id(&k))
                        })
                        .collect();
                    let n = s.batch_get(ids).await?.count();
                    assert_eq!(n, MATCHES, "tenant {tenant}");
                }
                Op::Transfer { .. } | Op::Order { .. } => unreachable!("run above"),
            }
            Ok(())
        }
        .await;
        r.map_err(|e| e.to_string())
    }

    async fn open_accounts(&self, records: u64) {
        let balance = kv::nums(&[OPENING_BALANCE]);
        self.fill(
            (0..records)
                .map(|i| (kv::account(i), balance.clone()))
                .collect(),
        )
        .await;
    }

    async fn ledger(&self) -> Ledger {
        let mut s = self.now().await;
        let mut l = Ledger {
            accounts: 0,
            total: 0,
            transfers: 0,
        };
        each(&mut s, b'a', |v| {
            l.accounts += 1;
            l.total += kv::num(v, 0) as u128;
        })
        .await;
        each(&mut s, b'x', |_| l.transfers += 1).await;
        l
    }

    async fn open_shop(&self) {
        let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for i in 0..ITEMS {
            pairs.push((kv::price(i), kv::nums(&[price(i)])));
            pairs.push((kv::stock(i), kv::nums(&[OPENING_STOCK])));
        }
        for i in 0..CUSTOMERS {
            pairs.push((kv::customer(i), kv::nums(&[OPENING_CREDIT])));
        }
        self.fill(pairs).await;
    }

    async fn shop(&self) -> Shop {
        let mut s = self.now().await;
        let mut shop = Shop::default();
        each(&mut s, b's', |v| shop.stock += kv::num(v, 0) as u128).await;
        each(&mut s, b'c', |v| shop.credit += kv::num(v, 0) as u128).await;
        each(&mut s, b'o', |v| {
            shop.orders += 1;
            shop.billed += kv::num(v, 1) as u128;
        })
        .await;
        each(&mut s, b'l', |v| {
            shop.ordered += kv::num(v, 0) as u128;
            shop.lines_value += (kv::num(v, 0) * kv::num(v, 1)) as u128;
        })
        .await;
        shop
    }

    fn retries(&self) -> u64 {
        self.retries.load(Ordering::Relaxed)
    }
}

/// The value of every key starting with `prefix`, in pages, to `f`.
async fn each(s: &mut Snapshot, prefix: u8, mut f: impl FnMut(&[u8])) {
    const PAGE: u32 = 10_000;
    let mut from = vec![prefix];
    loop {
        let mut n = 0;
        let mut last = Vec::new();
        for p in s
            .scan(from.clone()..vec![prefix + 1], PAGE)
            .await
            .expect("scan")
        {
            f(&p.1);
            last = p.0.into();
            n += 1;
        }
        if n < PAGE {
            break;
        }
        last.push(0);
        from = last;
    }
}

impl Tikv {
    /// Write `pairs`, a thousand per transaction.
    async fn fill(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>) {
        for chunk in pairs.chunks(1000) {
            let mut t = self.clients[0].begin_optimistic().await.expect("begin");
            for (k, v) in chunk {
                t.put(k.clone(), v.clone()).await.expect("load tikv");
            }
            t.commit().await.expect("load tikv");
        }
    }

    /// Everything as it is now.
    async fn now(&self) -> Snapshot {
        let c = &self.clients[0];
        let ts = c.current_timestamp().await.expect("a timestamp");
        c.snapshot(ts, TransactionOptions::new_optimistic())
    }

    /// W7 or W8, tried again after a deadlock or a write conflict, up to
    /// [`MAX_ATTEMPTS`] times.
    async fn transact(&self, c: &TransactionClient, op: &Op) -> Result<(), String> {
        for attempt in 1..=MAX_ATTEMPTS {
            // A transaction that cannot be rolled back is left to its
            // locks' TTL, with a warning, rather than a panic on drop.
            let opts = TransactionOptions::new_pessimistic().drop_check(CheckLevel::Warn);
            let mut t = c
                .begin_with_options(opts)
                .await
                .map_err(|e| e.to_string())?;
            let r = match *op {
                Op::Transfer {
                    id,
                    debit,
                    credit,
                    amount,
                } => try_transfer(&mut t, id, debit, credit, amount).await,
                Op::Order {
                    id,
                    customer,
                    ref lines,
                } => try_order(&mut t, id, customer, lines).await,
                _ => unreachable!("only transfers and orders"),
            };
            match r {
                Ok(()) => return Ok(()),
                Err(e) => {
                    // An active transaction must not be dropped; its locks
                    // would otherwise wait for their TTL.
                    let _ = t.rollback().await;
                    if !conflict(&e) || attempt == MAX_ATTEMPTS {
                        return Err(e.to_string());
                    }
                    self.retries.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        unreachable!("the last attempt returns")
    }
}

/// Whether a transaction failed only because of another, and may be tried
/// again: a conflict, a deadlock, waiting too long for its locks (the client
/// gives up after 10 tries), or being rolled back once its own locks expired.
/// The client's error types name it only in their text.
fn conflict(e: &tikv_client::Error) -> bool {
    let text = format!("{e:?}");
    [
        "Deadlock",
        "WriteConflict",
        "ResolveLockError",
        "TxnNotFound",
    ]
    .iter()
    .any(|e| text.contains(e))
}

/// One attempt at a W3 update.
#[allow(clippy::result_large_err)]
async fn try_update(c: &TransactionClient, id: u64, value: &[u8]) -> tikv_client::Result<()> {
    let mut t = c.begin_optimistic().await?;
    let old = t.get(kv::rec(id)).await?.expect("record exists");
    t.put(kv::rec(id), kv::versioned(kv::version(&old) + 1, value))
        .await?;
    t.commit().await.map(|_| ())
}

fn by_key(pairs: Vec<KvPair>) -> HashMap<Key, Vec<u8>> {
    pairs.into_iter().map(|p| (p.0, p.1)).collect()
}

/// One attempt at a W7 transfer. A declined one rolls back.
#[allow(clippy::result_large_err)]
async fn try_transfer(
    t: &mut Transaction,
    id: u64,
    debit: u64,
    credit: u64,
    amount: u64,
) -> tikv_client::Result<()> {
    let (from, to) = (kv::account(debit), kv::account(credit));
    let held = by_key(t.batch_get_for_update([from.clone(), to.clone()]).await?);
    let balance = |k: &Vec<u8>| kv::num(&held[&Key::from(k.clone())], 0);
    let (has, gets) = (balance(&from), balance(&to));
    if has < amount {
        // Insufficient funds: a valid outcome that changes nothing.
        return t.rollback().await;
    }
    t.put(from, kv::nums(&[has - amount])).await?;
    t.put(to, kv::nums(&[gets + amount])).await?;
    t.put(kv::transfer(id), kv::nums(&[debit, credit, amount]))
        .await?;
    t.commit().await.map(|_| ())
}

/// One attempt at a W8 order. A declined order rolls back. The client's
/// error type is large, but this runs once per order, not per byte.
#[allow(clippy::result_large_err)]
async fn try_order(
    t: &mut Transaction,
    id: u64,
    customer: u64,
    lines: &[(u64, u64)],
) -> tikv_client::Result<()> {
    let credit = t
        .get_for_update(kv::customer(customer))
        .await?
        .map(|v| kv::num(&v, 0))
        .expect("every customer exists");
    // Collected first: an iterator borrowing `lines` makes the future not Send.
    let keys: Vec<Vec<u8>> = lines.iter().map(|&(i, _)| kv::stock(i)).collect();
    let stock = by_key(t.batch_get_for_update(keys).await?);
    let keys: Vec<Vec<u8>> = lines.iter().map(|&(i, _)| kv::price(i)).collect();
    let prices = by_key(t.batch_get(keys).await?.collect());
    let mut total = 0;
    let mut rows = Vec::with_capacity(lines.len());
    for &(item, qty) in lines {
        let left = kv::num(&stock[&Key::from(kv::stock(item))], 0);
        let unit = kv::num(&prices[&Key::from(kv::price(item))], 0);
        if left < qty {
            // Out of stock: a valid outcome that changes nothing.
            return t.rollback().await;
        }
        total += unit * qty;
        rows.push((item, qty, unit, left));
    }
    if total > credit {
        // Not enough credit, likewise.
        return t.rollback().await;
    }
    for (item, qty, unit, left) in rows {
        t.put(kv::stock(item), kv::nums(&[left - qty])).await?;
        t.put(kv::line(id, item), kv::nums(&[qty, unit])).await?;
    }
    t.put(kv::customer(customer), kv::nums(&[credit - total]))
        .await?;
    t.put(kv::order(id), kv::nums(&[customer, total])).await?;
    t.commit().await.map(|_| ())
}
