//! The dataset and the standard workloads (SPEC §4.1).
//!
//! The dataset is `records` records with a random value of `value_size`
//! bytes (1 KiB by default), a non-unique tenant key ([`PER_TENANT`]
//! records per tenant) and a unique external id, `ext-{id}`. W7 adds
//! `records` accounts, each opening with [`OPENING_BALANCE`]. W8 adds a
//! shop: [`ITEMS`] items with a fixed [`price`], each with its own stock
//! record, and [`CUSTOMERS`] customers with a credit; orders and their
//! lines are written as they are placed.

use std::fmt;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use zeta_core::rng::SimRng;

/// Records per tenant. W4 reads one tenant's records through the tenant
/// index.
pub const PER_TENANT: u64 = 100;

/// W7: the balance every account opens with.
pub const OPENING_BALANCE: u64 = 1_000_000;

/// W8: the items on sale.
pub const ITEMS: u64 = 10_000;

/// W8: the customers who order.
pub const CUSTOMERS: u64 = 10_000;

/// W8: every item's stock at the start; enough that orders rarely run out.
pub const OPENING_STOCK: u64 = 1_000_000_000;

/// W8: every customer's credit at the start, in cents.
pub const OPENING_CREDIT: u64 = 1_000_000_000_000;

/// W8: lines per order, at most.
pub const MAX_LINES: usize = 5;

/// W8: an item's price in cents, fixed for the run.
pub fn price(item: u64) -> u64 {
    100 + item.wrapping_mul(7919) % 9_900
}

/// Zipf's exponent for W7z: YCSB's default, under which the hottest of
/// 200,000 accounts takes about 8% of the draws.
const ZIPF_THETA: f64 = 0.99;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workload {
    /// Point read by primary key.
    W1,
    /// Insert with two secondary keys, one of them unique.
    W2,
    /// Update a value, keys unchanged.
    W3,
    /// `--batch-size` updates as in W3, sent as one batch. A request is the
    /// whole batch, answered once all its writes are.
    W3b,
    /// The same updates as W3b, each a request of its own, all sent at once.
    /// Not a standard workload, and neither is W3b: the two together show
    /// what a batch saves (E-0237).
    W3s,
    /// Read one tenant's 100 records through the tenant index.
    W4,
    /// 70% W1, 20% W3, 5% W2, 5% W4.
    W5,
    /// Ledger transfer between two accounts drawn uniformly: debit one,
    /// credit the other and record the transfer, all or nothing, never
    /// overdrawing. Afterwards the balances must add up to what they
    /// started as.
    W7,
    /// W7 with both accounts drawn from a Zipf distribution, so a few
    /// accounts are hot.
    W7z,
    /// Place an order, as a shop does: read the prices of 1 to 5 items
    /// (drawn from a Zipf distribution, so a few sell much more), check
    /// their stock and the customer's credit, take the stock, charge the
    /// customer and record the order and its lines, all or nothing. A
    /// simplified TPC-C New-Order. Each database runs it the way an
    /// application on it would; afterwards the stock taken must equal the
    /// quantities ordered, and the credit spent the order totals.
    W8,
}

impl Workload {
    pub fn parse(s: &str) -> Result<Workload, String> {
        Ok(match s {
            "w1" => Workload::W1,
            "w2" => Workload::W2,
            "w3" => Workload::W3,
            "w3b" => Workload::W3b,
            "w3s" => Workload::W3s,
            "w4" => Workload::W4,
            "w5" => Workload::W5,
            "w7" => Workload::W7,
            "w7z" => Workload::W7z,
            "w8" => Workload::W8,
            _ => {
                return Err(format!(
                    "unknown workload {s}: expected w1-w5, w3b, w3s, w7, w7z or w8"
                ));
            }
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Workload::W1 => "w1",
            Workload::W2 => "w2",
            Workload::W3 => "w3",
            Workload::W3b => "w3b",
            Workload::W3s => "w3s",
            Workload::W4 => "w4",
            Workload::W5 => "w5",
            Workload::W7 => "w7",
            Workload::W7z => "w7z",
            Workload::W8 => "w8",
        }
    }

    /// Transfers between accounts, which only targets that can apply them
    /// all or nothing run.
    pub fn is_ledger(self) -> bool {
        matches!(self, Workload::W7 | Workload::W7z)
    }

    /// Many writes per request, which only targets with batches run.
    pub fn is_batched(self) -> bool {
        matches!(self, Workload::W3b | Workload::W3s)
    }
}

impl fmt::Display for Workload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// One request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Read(u64),
    Insert(u64),
    Update(u64),
    /// Update each of these records, independently: in one batch, or else
    /// side by side. The same record may be there twice.
    Updates {
        ids: Vec<u64>,
        batch: bool,
    },
    /// Read a tenant's records.
    Scan(u64),
    Transfer {
        id: u64,
        debit: u64,
        credit: u64,
        amount: u64,
    },
    /// W8: order `lines` (item, quantity), sorted by item with no item
    /// twice, for `customer`.
    Order {
        id: u64,
        customer: u64,
        lines: Vec<(u64, u64)>,
    },
}

impl Op {
    /// How many values the request carries to write.
    pub fn values(&self) -> usize {
        match self {
            Op::Insert(_) | Op::Update(_) => 1,
            Op::Updates { ids, .. } => ids.len(),
            Op::Read(_) | Op::Scan(_) | Op::Transfer { .. } | Op::Order { .. } => 0,
        }
    }
}

/// The next request of workload `w`. New records and transfers take their
/// ids from `next_id`. W3b and W3s make `batch_size` writes, the same ones
/// given the same `rng`.
pub fn pick(
    w: Workload,
    rng: &mut SimRng,
    records: u64,
    batch_size: usize,
    next_id: &AtomicU64,
) -> Op {
    match w {
        Workload::W1 => Op::Read(rng.range(0, records)),
        Workload::W2 => Op::Insert(next_id.fetch_add(1, Ordering::Relaxed)),
        Workload::W3 => Op::Update(rng.range(0, records)),
        Workload::W3b | Workload::W3s => Op::Updates {
            ids: (0..batch_size).map(|_| rng.range(0, records)).collect(),
            batch: w == Workload::W3b,
        },
        Workload::W4 => Op::Scan(rng.range(0, records / PER_TENANT)),
        Workload::W5 => {
            let w = match rng.below(100) {
                0..=69 => Workload::W1,
                70..=89 => Workload::W3,
                90..=94 => Workload::W2,
                _ => Workload::W4,
            };
            pick(w, rng, records, batch_size, next_id)
        }
        Workload::W7 | Workload::W7z => {
            let (debit, credit) = if w == Workload::W7z {
                // Hot accounts: both ends drawn from a Zipf distribution,
                // as payments to and from popular merchants are.
                static CDF: OnceLock<Vec<f64>> = OnceLock::new();
                let debit = zipf(rng, records, &CDF);
                let mut credit = zipf(rng, records, &CDF);
                while credit == debit {
                    credit = zipf(rng, records, &CDF);
                }
                (debit, credit)
            } else {
                let debit = rng.range(0, records);
                (debit, (debit + rng.range(1, records)) % records)
            };
            Op::Transfer {
                id: next_id.fetch_add(1, Ordering::Relaxed),
                debit,
                credit,
                amount: rng.range(1, 101),
            }
        }
        Workload::W8 => {
            static CDF: OnceLock<Vec<f64>> = OnceLock::new();
            let n = 1 + rng.below(MAX_LINES);
            let mut lines: Vec<(u64, u64)> = Vec::with_capacity(n);
            // Bounded: the Zipf draw reaches every item, so n distinct
            // ones turn up.
            while lines.len() < n {
                let item = zipf(rng, ITEMS, &CDF);
                if !lines.iter().any(|&(i, _)| i == item) {
                    lines.push((item, rng.range(1, 4)));
                }
            }
            // Every database locks or writes the items in this order, so
            // concurrent orders cannot deadlock.
            lines.sort_unstable();
            Op::Order {
                id: next_id.fetch_add(1, Ordering::Relaxed),
                customer: rng.range(0, CUSTOMERS),
                lines,
            }
        }
    }
}

/// A draw from a Zipf distribution over `0..n`, 0 the most likely. The
/// cumulative weights are computed once, into `cdf`; each caller keeps its
/// own, for one `n`.
fn zipf(rng: &mut SimRng, n: u64, cdf: &OnceLock<Vec<f64>>) -> u64 {
    let cdf = cdf.get_or_init(|| {
        let mut acc = 0.0;
        let mut cdf: Vec<f64> = (0..n)
            .map(|i| {
                acc += 1.0 / ((i + 1) as f64).powf(ZIPF_THETA);
                acc
            })
            .collect();
        for c in &mut cdf {
            *c /= acc;
        }
        cdf
    });
    assert_eq!(cdf.len() as u64, n, "one n per distribution");
    let u = rng.below(1 << 53) as f64 / (1u64 << 53) as f64;
    cdf.partition_point(|&c| c < u).min(cdf.len() - 1) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workloads_parse_and_print() {
        for name in [
            "w1", "w2", "w3", "w3b", "w3s", "w4", "w5", "w7", "w7z", "w8",
        ] {
            assert_eq!(Workload::parse(name).unwrap().name(), name);
        }
        assert!(Workload::parse("w6").is_err());
    }

    #[test]
    fn mixed_workload_follows_its_shares() {
        let (mut rng, next) = (SimRng::new(1), AtomicU64::new(1_000));
        let mut counts = [0u32; 4];
        for _ in 0..10_000 {
            match pick(Workload::W5, &mut rng, 1_000, 1, &next) {
                Op::Read(_) => counts[0] += 1,
                Op::Update(_) => counts[1] += 1,
                Op::Insert(_) => counts[2] += 1,
                Op::Scan(_) => counts[3] += 1,
                Op::Updates { .. } | Op::Transfer { .. } | Op::Order { .. } => {
                    panic!("W5 is W1-W4 only")
                }
            }
        }
        let share = |c: u32| f64::from(c) / 10_000.0;
        assert!((share(counts[0]) - 0.70).abs() < 0.02, "{counts:?}");
        assert!((share(counts[1]) - 0.20).abs() < 0.02, "{counts:?}");
        assert!((share(counts[2]) - 0.05).abs() < 0.01, "{counts:?}");
        assert!((share(counts[3]) - 0.05).abs() < 0.01, "{counts:?}");
    }

    /// Otherwise W3b and W3s would not compare the same writes.
    #[test]
    fn batched_and_side_by_side_writes_are_the_same() {
        let next = AtomicU64::new(0);
        let draw = |w| {
            let mut rng = SimRng::new(4);
            [(); 3].map(|()| match pick(w, &mut rng, 1_000, 100, &next) {
                Op::Updates { ids, batch } => {
                    assert_eq!(batch, w == Workload::W3b);
                    assert!(ids.len() == 100 && ids.iter().all(|&id| id < 1_000));
                    ids
                }
                op => panic!("{op:?}"),
            })
        };
        assert_eq!(draw(Workload::W3b), draw(Workload::W3s));
    }

    #[test]
    fn transfers_move_money_between_two_different_accounts() {
        let (mut rng, next) = (SimRng::new(2), AtomicU64::new(0));
        for _ in 0..1_000 {
            let Op::Transfer {
                debit,
                credit,
                amount,
                ..
            } = pick(Workload::W7, &mut rng, 50, 1, &next)
            else {
                panic!("W7 is transfers only")
            };
            assert!(debit != credit && debit < 50 && credit < 50);
            assert!((1..=100).contains(&amount));
        }
    }
}

#[cfg(test)]
mod order_tests {
    use super::*;

    #[test]
    fn orders_have_distinct_sorted_items_and_hot_ones() {
        let (mut rng, next) = (SimRng::new(3), AtomicU64::new(0));
        let mut hottest = 0;
        for _ in 0..2_000 {
            let Op::Order {
                customer, lines, ..
            } = pick(Workload::W8, &mut rng, 1, 1, &next)
            else {
                panic!("W8 is orders only")
            };
            assert!(customer < CUSTOMERS);
            assert!((1..=MAX_LINES).contains(&lines.len()));
            assert!(lines.windows(2).all(|w| w[0].0 < w[1].0), "{lines:?}");
            assert!(
                lines
                    .iter()
                    .all(|&(i, q)| i < ITEMS && (1..=3).contains(&q))
            );
            hottest += lines.iter().filter(|&&(i, _)| i == 0).count();
        }
        // Item 0 is in several percent of the orders, not 1 in 10,000.
        assert!(hottest > 100, "item 0 ordered {hottest} times");
    }
}
