//! Zeta, through its own client.
//!
//! Records live in keyspace `bench` (or `bench0`..`bench{n-1}` with
//! `--keyspaces n`, a tenant's records all in one, so a cluster of several
//! groups spreads the load, R-PART-5), keyed by id, with a non-unique
//! `by_tenant` index and a unique `by_ext` index. W7 keeps balances in
//! `accounts` and transfers in `transfers`. A write is acknowledged once a
//! majority of the group's replicas has it on disk.
//!
//! W9 keeps tasks in `tasks`, with an index `by_tenant` and one `by_status`. It
//! scans the first and filters on the second (R-API-12).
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

use zeta_client::{
    BatchOp, Client, Error, Op as Write, TxnPart, decode_number, encode_number, index_prefix, key,
};

use super::{Ledger, Shop, TIMEOUT, Target, kv};
use crate::cli::{Config, Placement};
use crate::workload::{
    CUSTOMERS, ITEMS, MATCHES, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT,
    STATUSES, price, scan_records,
};

const KS: &str = "bench";
const TASKS: &str = "tasks";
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
    ledgers: Option<Ledgers>,
    /// Records a W4 reads.
    scan: usize,
}

/// W7 over several ledgers, each placed on purpose (`--placement`). Every
/// placement spreads the ledgers over the groups alike and runs the same
/// kind of transfers, so that only what a transfer crosses differs. An
/// account belongs to ledger `id % n`, and to one of its two halves in turn.
#[derive(Clone, Copy)]
struct Ledgers {
    n: u64,
    placement: Placement,
}

impl Ledgers {
    /// The accounts of a transfer drawn as `debit` and `credit`: the credit
    /// moves to the debit's ledger, and with `Split` to its other half.
    fn accounts(self, debit: u64, credit: u64) -> (u64, u64) {
        let (row, mut other) = (debit / self.n, credit / self.n);
        let same_half = row % 2 == other % 2;
        if row == other || (self.placement == Placement::Split && same_half) {
            other ^= 1;
        }
        (debit, other * self.n + debit % self.n)
    }

    /// The keyspace of account `id`.
    fn accounts_ks(self, id: u64) -> String {
        match self.placement {
            Placement::Split => format!("{ACCOUNTS}{}half{}", id % self.n, id / self.n % 2),
            _ => format!("{ACCOUNTS}{}", id % self.n),
        }
    }

    /// The keyspace of the transfers that debit account `id`.
    fn transfers_ks(self, id: u64) -> String {
        match self.placement {
            Placement::Split => format!("{TRANSFERS}{}half{}", id % self.n, id / self.n % 2),
            _ => format!("{TRANSFERS}{}", id % self.n),
        }
    }

    /// Every keyspace, with the one of `groups` groups it belongs in.
    fn keyspaces(self, groups: u64) -> Vec<(String, u64)> {
        let mut all = Vec::new();
        for l in 0..self.n {
            let (here, next) = (l % groups, (l + 1) % groups);
            let halves = [(l, here), (l + self.n, next)];
            match self.placement {
                Placement::Together => {
                    all.push((self.accounts_ks(l), here));
                    all.push((self.transfers_ks(l), here));
                }
                Placement::Apart => {
                    all.push((self.accounts_ks(l), here));
                    all.push((self.transfers_ks(l), next));
                }
                Placement::Split => {
                    for (id, group) in halves {
                        all.push((self.accounts_ks(id), group));
                        all.push((self.transfers_ks(id), group));
                    }
                }
            }
        }
        all
    }

    /// Create the keyspaces in an empty cluster of `groups` groups. A new
    /// one goes to the group with the fewest, the lowest first (R-PART-6),
    /// so an empty keyspace takes each turn that none of these wants.
    async fn create(self, c: &Client, groups: u64) {
        for name in in_order(self.keyspaces(groups), groups) {
            c.create_keyspace(name).await.expect("create keyspace");
        }
    }
}

/// The order in which to create `keyspaces`, each given with its group, so
/// that they land there: with fillers where a group has none left to take.
fn in_order(mut keyspaces: Vec<(String, u64)>, groups: u64) -> Vec<String> {
    let mut order = Vec::new();
    while !keyspaces.is_empty() {
        for group in 0..groups {
            match keyspaces.iter().position(|k| k.1 == group) {
                Some(i) => order.push(keyspaces.remove(i).0),
                None => order.push(format!("filler{}", order.len())),
            }
        }
    }
    order
}

/// The keyspace holding tenant `t`.
fn ks(keyspaces: u64, tenant: u64) -> String {
    match keyspaces {
        1 => KS.to_string(),
        n => format!("{KS}{}", tenant % n),
    }
}

/// The ledgers of `--placement`, if given.
fn ledgers(cfg: &Config) -> Option<Ledgers> {
    cfg.placement.map(|placement| Ledgers {
        n: cfg.ledgers,
        placement,
    })
}

fn addrs(cfg: &Config) -> Vec<String> {
    cfg.url.split(',').map(str::to_string).collect()
}

impl Target for Zeta {
    async fn setup(cfg: &Config) {
        let c = Client::connect(addrs(cfg)).await.expect("connect to zeta");
        if let Some(l) = ledgers(cfg) {
            return l.create(&c, cfg.groups).await;
        }
        for t in 0..cfg.keyspaces {
            c.create_keyspace(ks(cfg.keyspaces, t))
                .index("by_tenant")
                .unique_index("by_ext")
                .await
                .expect("create keyspace");
        }
        c.create_keyspace(TASKS)
            .index("by_tenant")
            .index("by_status")
            .await
            .expect("create keyspace");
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
        for _ in 0..cfg.clients() {
            clients.push(
                Client::connect(addrs(cfg))
                    .await
                    .expect("connect to zeta")
                    .with_timeout(TIMEOUT),
            );
        }
        Zeta {
            clients,
            keyspaces: cfg.keyspaces,
            ledgers: ledgers(cfg),
            scan: scan_records(cfg.value_size) as usize,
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
            Op::Scan(t) => c
                .scan(space(t))
                .index_prefix("by_tenant", key![t])
                .limit(self.scan)
                .page(None)
                .await
                .map(|_| ()),
            Op::AddTask(id) => c
                .insert(TASKS, key![id], value)
                .index_key("by_tenant", key![id / PER_TENANT])
                .index_key("by_status", key![id % STATUSES])
                .await
                .map(|_| ()),
            Op::Tasks { tenant, status } => c
                .scan(TASKS)
                .index_prefix("by_tenant", key![tenant])
                .filter(index_prefix("by_status", key![status]))
                .page(None)
                .await
                .map(|p| assert_eq!(p.items.len(), MATCHES, "tenant {tenant}")),
            Op::Transfer {
                id,
                debit,
                credit,
                amount,
            } => {
                let ((debit, credit), from, to, record) = match self.ledgers {
                    None => (
                        (debit, credit),
                        ACCOUNTS.into(),
                        ACCOUNTS.into(),
                        TRANSFERS.into(),
                    ),
                    Some(l) => {
                        let (d, c) = l.accounts(debit, credit);
                        (
                            (d, c),
                            l.accounts_ks(d),
                            l.accounts_ks(c),
                            l.transfers_ks(d),
                        )
                    }
                };
                return transfer(c, [from, to, record], id, debit, credit, amount).await;
            }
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
        let ledgers = self.ledgers;
        let mut tasks = Vec::new();
        for i in 0..16 {
            let (c, next) = (self.clients[i % self.clients.len()].clone(), next.clone());
            tasks.push(tokio::spawn(async move {
                loop {
                    let from = next.fetch_add(PER_TXN, std::sync::atomic::Ordering::Relaxed);
                    if from >= records {
                        break;
                    }
                    if let Some(l) = ledgers {
                        // A batch, as these lie in several groups.
                        let ids = from..(from + PER_TXN).min(records);
                        let ops = ids.map(|id| {
                            let balance = encode_number(OPENING_BALANCE as i64);
                            BatchOp::from(Write::insert(l.accounts_ks(id), key![id], balance))
                        });
                        for r in c.batch().ops(ops).await {
                            r.expect("load accounts");
                        }
                        continue;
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
        let (of_accounts, of_transfers) = match self.ledgers {
            None => (vec![ACCOUNTS.to_string()], vec![TRANSFERS.to_string()]),
            Some(l) => l
                .keyspaces(1)
                .into_iter()
                .map(|(name, _)| name)
                .partition(|name| name.starts_with(ACCOUNTS)),
        };
        for ks in &of_accounts {
            each(c, ks, |v| {
                total += number(v);
                accounts += 1;
            })
            .await;
        }
        for ks in &of_transfers {
            each(c, ks, |_| transfers += 1).await;
        }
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
async fn transfer(
    c: &Client,
    [from, to, transfers]: [String; 3],
    id: u64,
    debit: u64,
    credit: u64,
    amount: u64,
) -> Result<(), String> {
    let delta = amount as i64;
    let record: Vec<u8> = [debit, credit, amount]
        .iter()
        .flat_map(|v| v.to_be_bytes())
        .collect();
    let txn = c
        .txn()
        .op(Write::increment(from, key![debit], -delta).min(0))
        .op(Write::increment(to, key![credit], delta))
        .op(Write::insert(transfers, key![id], record));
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

    const N: u64 = 12;
    const RECORDS: u64 = 240;

    /// What the server does with new keyspaces (R-PART-6): each to the
    /// group with the fewest, the lowest first.
    fn placed(order: &[String], groups: u64) -> std::collections::HashMap<String, u64> {
        let mut count = vec![0u64; groups as usize];
        let mut at = std::collections::HashMap::new();
        for name in order {
            let group = (0..groups).min_by_key(|&r| (count[r as usize], r)).unwrap();
            count[group as usize] += 1;
            at.insert(name.clone(), group);
        }
        at
    }

    #[test]
    fn each_placement_crosses_what_it_says() {
        for groups in [1, 2, 3, 6, 12] {
            for placement in [Placement::Together, Placement::Apart, Placement::Split] {
                let l = Ledgers { n: N, placement };
                let at = placed(&in_order(l.keyspaces(groups), groups), groups);
                for (debit, credit) in (0..RECORDS).flat_map(|d| (0..RECORDS).map(move |c| (d, c)))
                {
                    let (d, c) = l.accounts(debit, credit);
                    assert!(d != c && c < RECORDS && d % N == c % N, "{debit} {credit}");
                    let from = at[&l.accounts_ks(d)];
                    let (to, record) = (at[&l.accounts_ks(c)], at[&l.transfers_ks(d)]);
                    let one = groups == 1;
                    assert_eq!(from == to, one || placement != Placement::Split);
                    assert_eq!(from == record, one || placement != Placement::Apart);
                }
            }
        }
    }
}
