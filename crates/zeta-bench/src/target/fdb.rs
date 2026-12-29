//! FoundationDB, through its client library (built only with
//! `--features fdb`, since it links `libfdb_c`): `--url` is a cluster file.
//!
//! Keys as in [`super::kv`]. Every operation is one transaction retried by
//! the client library's own retry loop, as FoundationDB applications are
//! meant to be written: a record and both its index entries are written in
//! one transaction, so a commit is serializable and, once acknowledged,
//! fsynced by the transaction log. A read is a snapshot read in a fresh
//! transaction (one read-version round trip); W4 reads the index range,
//! then issues all point reads at once.
//!
//! W7 and W8 are optimistic transactions in the same retry loop. A transfer
//! reads both balances at once, checks and writes. An order: read the
//! customer's credit and every item's stock and price at once, check,
//! write. FoundationDB takes no locks; a concurrent order that changed a
//! stock it read makes the commit fail, and the loop runs it again. Two
//! round trips plus the commit. The shop's keys are in [`super::kv`].

use std::sync::atomic::{AtomicU64, Ordering};

use foundationdb::options::{DatabaseOption, StreamingMode};
use foundationdb::{Database, FdbBindingError, KeySelector, RangeOption};

use super::{Ledger, Shop, TIMEOUT, Target, kv};
use crate::cli::Config;
use crate::workload::{
    CUSTOMERS, ITEMS, MATCHES, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT,
    STATUSES, price, scan_records,
};

pub struct Fdb {
    dbs: Vec<Database>,
    /// Records a W4 reads.
    scan: usize,
    retries: AtomicU64,
}

fn open_db(cfg: &Config) -> Database {
    let db = Database::from_path(&cfg.url).expect("open foundationdb");
    // Without a timeout the client retries an unreachable cluster forever;
    // a transaction also cannot run past 5 s server-side.
    db.set_option(DatabaseOption::TransactionTimeout(
        TIMEOUT.as_millis() as i64
    ))
    .expect("transaction timeout");
    db
}

impl Target for Fdb {
    /// Start from an empty database.
    async fn setup(cfg: &Config) {
        open_db(cfg)
            .run(|trx, _| async move {
                trx.clear_range(b"", b"\xff");
                Ok::<_, FdbBindingError>(())
            })
            .await
            .expect("clear foundationdb");
    }

    async fn open(cfg: &Config) -> Self {
        // The client library has one network thread and multiplexes every
        // transaction over it. The handles may share its connections, whatever
        // their number: the result holds how many there were.
        Fdb {
            dbs: (0..cfg.connections).map(|_| open_db(cfg)).collect(),
            scan: scan_records(cfg.value_size) as usize,
            retries: AtomicU64::new(0),
        }
    }

    async fn run(&self, client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        let db = &self.dbs[client % self.dbs.len()];
        let r: Result<(), FdbBindingError> = match *op {
            Op::Read(id) => {
                async {
                    let trx = db.create_trx()?;
                    let v = trx.get(&kv::rec(id), true).await?;
                    assert!(v.is_some(), "missing {id}");
                    Ok(())
                }
                .await
            }
            Op::Insert(id) => {
                db.run(|trx, _| {
                    let value = &value;
                    async move {
                        let (rec, ext) = (kv::rec(id), kv::ext(id));
                        // Unique keys: read them (adding read conflict
                        // ranges) before writing, like an INSERT does.
                        let (a, b) = (trx.get(&rec, false), trx.get(&ext, false));
                        let (a, b) = (a.await?, b.await?);
                        assert!(a.is_none() && b.is_none(), "duplicate {id}");
                        trx.set(&rec, &kv::versioned(1, value));
                        trx.set(&ext, &id.to_be_bytes());
                        trx.set(&kv::tenant(id / PER_TENANT, id), b"");
                        Ok::<_, FdbBindingError>(())
                    }
                })
                .await
            }
            Op::Update(id) => {
                db.run(|trx, _| {
                    let value = &value;
                    async move {
                        let rec = kv::rec(id);
                        let old = trx.get(&rec, false).await?.expect("record exists");
                        trx.set(&rec, &kv::versioned(kv::version(&old) + 1, value));
                        Ok::<_, FdbBindingError>(())
                    }
                })
                .await
            }
            Op::Scan(tenant) => {
                async {
                    let trx = db.create_trx()?;
                    let (begin, end) = (kv::tenant(tenant, 0), kv::tenant(tenant + 1, 0));
                    let mut opt = RangeOption::from((
                        KeySelector::first_greater_or_equal(&begin[..]),
                        KeySelector::first_greater_or_equal(&end[..]),
                    ));
                    opt.limit = Some(self.scan);
                    opt.mode = StreamingMode::Exact;
                    let kvs = trx.get_range(&opt, 1, true).await?;
                    // Start every point read before waiting for any.
                    let reads: Vec<_> = kvs
                        .iter()
                        .map(|e| trx.get(&kv::rec(kv::tenant_id(e.key())), true))
                        .collect();
                    for r in reads {
                        assert!(r.await?.is_some(), "dangling index entry");
                    }
                    Ok(())
                }
                .await
            }
            Op::AddTask(id) => {
                db.run(|trx, _| {
                    let value = &value;
                    async move {
                        trx.set(&kv::task(id), value);
                        let status = kv::nums(&[id % STATUSES]);
                        trx.set(&kv::task_of(id / PER_TENANT, id), &status);
                        Ok::<_, FdbBindingError>(())
                    }
                })
                .await
            }
            Op::Tasks { tenant, status } => {
                async {
                    let trx = db.create_trx()?;
                    let (begin, end) = (kv::task_of(tenant, 0), kv::task_of(tenant + 1, 0));
                    let mut opt = RangeOption::from((
                        KeySelector::first_greater_or_equal(&begin[..]),
                        KeySelector::first_greater_or_equal(&end[..]),
                    ));
                    opt.limit = Some(PER_TENANT as usize);
                    opt.mode = StreamingMode::Exact;
                    let kvs = trx.get_range(&opt, 1, true).await?;
                    let reads: Vec<_> = kvs
                        .iter()
                        .filter(|e| kv::num(e.value(), 0) == status)
                        .map(|e| trx.get(&kv::task(kv::tenant_id(e.key())), true))
                        .collect();
                    assert_eq!(reads.len(), MATCHES, "tenant {tenant}");
                    for r in reads {
                        assert!(r.await?.is_some(), "dangling index entry");
                    }
                    Ok(())
                }
                .await
            }
            Op::Transfer {
                id,
                debit,
                credit,
                amount,
            } => {
                let tries = AtomicU64::new(0);
                let r = db
                    .run(|trx, maybe_committed| {
                        tries.fetch_add(1, Ordering::Relaxed);
                        async move {
                            // As for an order, below.
                            if maybe_committed.into()
                                && trx.get(&kv::transfer(id), false).await?.is_some()
                            {
                                return Ok(());
                            }
                            let (from, to) = (kv::account(debit), kv::account(credit));
                            let (has, gets) = (trx.get(&from, false), trx.get(&to, false));
                            // Invariant: open_accounts wrote every account.
                            let has = kv::num(&has.await?.expect("every account exists"), 0);
                            let gets = kv::num(&gets.await?.expect("every account exists"), 0);
                            if has < amount {
                                // Insufficient funds: a valid outcome that
                                // changes nothing.
                                return Ok(());
                            }
                            trx.set(&from, &kv::nums(&[has - amount]));
                            trx.set(&to, &kv::nums(&[gets + amount]));
                            trx.set(&kv::transfer(id), &kv::nums(&[debit, credit, amount]));
                            Ok::<_, FdbBindingError>(())
                        }
                    })
                    .await;
                self.retried(&tries);
                r
            }
            Op::Order {
                id,
                customer,
                ref lines,
            } => {
                let tries = AtomicU64::new(0);
                let r = db
                    .run(|trx, maybe_committed| {
                        tries.fetch_add(1, Ordering::Relaxed);
                        async move {
                            // After an unknown commit outcome `run` tries
                            // again; the order is then placed only if the
                            // earlier attempt did not commit it, or stock
                            // and credit would be taken twice.
                            if maybe_committed.into()
                                && trx.get(&kv::order(id), false).await?.is_some()
                            {
                                return Ok(());
                            }
                            let credit = trx.get(&kv::customer(customer), false);
                            let stock: Vec<_> = lines
                                .iter()
                                .map(|&(i, _)| trx.get(&kv::stock(i), false))
                                .collect();
                            let prices: Vec<_> = lines
                                .iter()
                                .map(|&(i, _)| trx.get(&kv::price(i), false))
                                .collect();
                            // Invariant: open_shop wrote every customer and item.
                            let credit = kv::num(&credit.await?.expect("every customer exists"), 0);
                            let mut total = 0;
                            let mut rows = Vec::with_capacity(lines.len());
                            for ((&(item, qty), s), p) in lines.iter().zip(stock).zip(prices) {
                                let left = kv::num(&s.await?.expect("every item is stocked"), 0);
                                let unit = kv::num(&p.await?.expect("every item has a price"), 0);
                                if left < qty {
                                    // Out of stock: a valid outcome that
                                    // changes nothing.
                                    return Ok(());
                                }
                                total += unit * qty;
                                rows.push((item, qty, unit, left));
                            }
                            if total > credit {
                                // Not enough credit, likewise.
                                return Ok(());
                            }
                            for (item, qty, unit, left) in rows {
                                trx.set(&kv::stock(item), &kv::nums(&[left - qty]));
                                trx.set(&kv::line(id, item), &kv::nums(&[qty, unit]));
                            }
                            trx.set(&kv::customer(customer), &kv::nums(&[credit - total]));
                            trx.set(&kv::order(id), &kv::nums(&[customer, total]));
                            Ok::<_, FdbBindingError>(())
                        }
                    })
                    .await;
                self.retried(&tries);
                r
            }
        };
        r.map_err(|e| e.to_string())
    }

    async fn open_accounts(&self, records: u64) {
        let balance = kv::nums(&[OPENING_BALANCE]);
        let accounts = (0..records).map(|i| (kv::account(i), balance.clone()));
        self.fill(&accounts.collect::<Vec<_>>()).await;
    }

    async fn ledger(&self) -> Ledger {
        let mut l = Ledger {
            accounts: 0,
            total: 0,
            transfers: 0,
        };
        self.each(b'a', |v| {
            l.accounts += 1;
            l.total += kv::num(v, 0) as u128;
        })
        .await;
        self.each(b'x', |_| l.transfers += 1).await;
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
        self.fill(&pairs).await;
    }

    async fn shop(&self) -> Shop {
        let mut shop = Shop::default();
        self.each(b's', |v| shop.stock += kv::num(v, 0) as u128)
            .await;
        self.each(b'c', |v| shop.credit += kv::num(v, 0) as u128)
            .await;
        self.each(b'o', |v| {
            shop.orders += 1;
            shop.billed += kv::num(v, 1) as u128;
        })
        .await;
        self.each(b'l', |v| {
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

impl Fdb {
    /// Count a transaction's tries after the first.
    fn retried(&self, tries: &AtomicU64) {
        let again = tries.load(Ordering::Relaxed).saturating_sub(1);
        self.retries.fetch_add(again, Ordering::Relaxed);
    }

    /// Write `pairs`, a thousand per transaction.
    async fn fill(&self, pairs: &[(Vec<u8>, Vec<u8>)]) {
        for chunk in pairs.chunks(1000) {
            self.dbs[0]
                .run(|trx, _| async move {
                    for (k, v) in chunk {
                        trx.set(k, v);
                    }
                    Ok::<_, FdbBindingError>(())
                })
                .await
                .expect("load foundationdb");
        }
    }

    /// The value of every key starting with `prefix` to `f`, one
    /// transaction per page: a transaction lives at most 5 s.
    async fn each(&self, prefix: u8, mut f: impl FnMut(&[u8])) {
        const PAGE: usize = 10_000;
        let (mut from, end) = (vec![prefix], [prefix + 1]);
        loop {
            let page = {
                let trx = self.dbs[0].create_trx().expect("a transaction");
                let mut opt = RangeOption::from((
                    KeySelector::first_greater_or_equal(&from[..]),
                    KeySelector::first_greater_or_equal(&end[..]),
                ));
                opt.limit = Some(PAGE);
                opt.mode = StreamingMode::WantAll;
                trx.get_range(&opt, 1, true).await.expect("read a page")
            };
            page.iter().for_each(|e| f(e.value()));
            // WantAll may return fewer than asked for: only an empty page
            // is surely the end.
            let Some(last) = page.iter().last() else {
                break;
            };
            from = last.key().to_vec();
            from.push(0);
        }
    }
}
