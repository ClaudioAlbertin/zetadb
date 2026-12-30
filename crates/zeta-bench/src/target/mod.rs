//! The databases under test, one module each, behind [`Target`].
//!
//! Every target stores the same dataset in its own natural shape (a table,
//! a keyspace, hashes, ordered keys) and serves the same operations
//! ([`Op`]). Each module's header says how, and what a write's
//! acknowledgement promises there.

use std::future::Future;
use std::time::Duration;

use crate::cli::Config;
use crate::workload::Op;

#[cfg(feature = "fdb")]
pub mod fdb;
pub mod mariadb;
pub mod postgres;
pub mod redis;
pub mod scylla;
pub mod tikv;
pub mod zeta;

/// A database the benchmark can drive.
pub trait Target: Send + Sync + Sized + 'static {
    /// Start from an empty database holding the benchmark's schema.
    fn setup(cfg: &Config) -> impl Future<Output = ()> + Send;

    /// Open `cfg.connections` connections, over all the target's nodes. A
    /// request for client `i` goes on connection `i`, which has up to
    /// `cfg.inflight` requests out at a time; where one client of the
    /// target connects to several nodes, `cfg.clients()` share them.
    fn open(cfg: &Config) -> impl Future<Output = Self> + Send;

    /// Run `op` for client `client`. `value` is the value an insert or
    /// update writes, empty otherwise. An insufficient-funds transfer is a
    /// valid outcome, not an error.
    fn run(
        &self,
        client: usize,
        op: &Op,
        value: Vec<u8>,
    ) -> impl Future<Output = Result<(), String>> + Send;

    /// W7: open `records` accounts, each with the opening balance.
    fn open_accounts(&self, records: u64) -> impl Future<Output = ()> + Send;

    /// W7: what the accounts hold, to check that no money was made or lost.
    fn ledger(&self) -> impl Future<Output = Ledger> + Send;

    /// W8: list the items with their prices and stock, and give every
    /// customer their credit. `setup` has created the shop, empty.
    fn open_shop(&self) -> impl Future<Output = ()> + Send;

    /// W8: what the shop holds, to check it against the orders.
    fn shop(&self) -> impl Future<Output = Shop> + Send;

    /// Transactions tried again so far, after a conflict, a deadlock or a
    /// serialization failure.
    fn retries(&self) -> u64 {
        0
    }
}

/// How long a request may take where a client library has a limit of its
/// own: the same for all, and long enough that a stalled target shows as
/// latency and not as errors.
pub const TIMEOUT: Duration = Duration::from_secs(60);

/// The most times a transaction is tried before it counts as an error.
pub const MAX_ATTEMPTS: u32 = 100;

/// The state of the W7 accounts.
pub struct Ledger {
    pub accounts: u64,
    pub total: u128,
    pub transfers: u64,
}

/// The state of the W8 shop.
#[derive(Debug, Default)]
pub struct Shop {
    /// Stock left, over every item.
    pub stock: u128,
    /// Credit left, over every customer.
    pub credit: u128,
    pub orders: u64,
    /// The orders' totals, summed.
    pub billed: u128,
    /// The order lines' quantities, summed.
    pub ordered: u128,
    /// The order lines' quantities times their prices, summed.
    pub lines_value: u128,
}

impl Shop {
    /// What does not add up: every unit of stock taken is on an order line,
    /// every cent of credit spent is on an order, and an order's total is
    /// what its lines cost.
    pub fn check(&self) -> Result<(), String> {
        use crate::workload::{CUSTOMERS, ITEMS, OPENING_CREDIT, OPENING_STOCK};
        let stocked = (ITEMS * OPENING_STOCK) as u128;
        let credit = (CUSTOMERS * OPENING_CREDIT) as u128;
        if self.stock + self.ordered != stocked {
            return Err(format!(
                "stock taken {} but ordered {}",
                stocked - self.stock.min(stocked),
                self.ordered
            ));
        }
        if self.credit + self.billed != credit {
            return Err(format!(
                "credit spent {} but billed {}",
                credit - self.credit.min(credit),
                self.billed
            ));
        }
        if self.billed != self.lines_value {
            return Err(format!(
                "billed {} for lines worth {}",
                self.billed, self.lines_value
            ));
        }
        Ok(())
    }
}

/// Keys for the ordered key-value stores, which have no tables or indexes
/// (TiKV, FoundationDB): `r{id}` → version (8 bytes) ‖ value;
/// `t{tenant}{id}` → empty, the tenant index; `eext-{id}` → id, the
/// unique index. A W9 task is `k{id}` → value, and `u{tenant}{id}` → its status, so
/// that a client reads only the tasks that match. Integers are big-endian, so ranges sort numerically, and
/// both stores hold the same bytes.
pub mod kv {
    pub fn rec(id: u64) -> Vec<u8> {
        let mut k = b"r".to_vec();
        k.extend_from_slice(&id.to_be_bytes());
        k
    }

    pub fn tenant(t: u64, id: u64) -> Vec<u8> {
        let mut k = b"t".to_vec();
        k.extend_from_slice(&t.to_be_bytes());
        k.extend_from_slice(&id.to_be_bytes());
        k
    }

    /// The record id in a tenant index key.
    pub fn tenant_id(k: &[u8]) -> u64 {
        // Invariant: tenant index keys are a letter ‖ tenant (8) ‖ id (8).
        u64::from_be_bytes(k[9..17].try_into().expect("a tenant index key"))
    }

    pub fn task(id: u64) -> Vec<u8> {
        key(b'k', &[id])
    }

    /// Laid out as [`tenant`], so [`tenant_id`] reads it too.
    pub fn task_of(tenant: u64, id: u64) -> Vec<u8> {
        key(b'u', &[tenant, id])
    }

    pub fn ext(id: u64) -> Vec<u8> {
        format!("eext-{id}").into_bytes()
    }

    /// A record's value with its version in front.
    pub fn versioned(version: u64, value: &[u8]) -> Vec<u8> {
        let mut v = version.to_be_bytes().to_vec();
        v.extend_from_slice(value);
        v
    }

    /// W7: an account (its balance) and a transfer (debit ‖ credit ‖ amount).
    pub fn account(a: u64) -> Vec<u8> {
        key(b'a', &[a])
    }

    pub fn transfer(id: u64) -> Vec<u8> {
        key(b'x', &[id])
    }

    /// W8: an item's price, an item's stock, a customer's credit, an order
    /// (customer ‖ total) and an order line (quantity ‖ price), each a
    /// big-endian u64 or two.
    pub fn price(item: u64) -> Vec<u8> {
        key(b'p', &[item])
    }

    pub fn stock(item: u64) -> Vec<u8> {
        key(b's', &[item])
    }

    pub fn customer(c: u64) -> Vec<u8> {
        key(b'c', &[c])
    }

    pub fn order(id: u64) -> Vec<u8> {
        key(b'o', &[id])
    }

    pub fn line(id: u64, item: u64) -> Vec<u8> {
        key(b'l', &[id, item])
    }

    fn key(prefix: u8, parts: &[u64]) -> Vec<u8> {
        let mut k = vec![prefix];
        for p in parts {
            k.extend_from_slice(&p.to_be_bytes());
        }
        k
    }

    /// Numbers as the W7 and W8 records hold them.
    pub fn nums(ns: &[u64]) -> Vec<u8> {
        ns.iter().flat_map(|n| n.to_be_bytes()).collect()
    }

    /// The `i`th number of a W7 or W8 record.
    pub fn num(v: &[u8], i: usize) -> u64 {
        // Invariant: these records are whole big-endian u64s, written by nums.
        u64::from_be_bytes(v[i * 8..i * 8 + 8].try_into().expect("a whole number"))
    }

    /// The version in front of a stored record.
    pub fn version(stored: &[u8]) -> u64 {
        // Invariant: every stored record starts with its 8-byte version.
        u64::from_be_bytes(stored[..8].try_into().expect("a versioned record"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workload::{CUSTOMERS, ITEMS, OPENING_CREDIT, OPENING_STOCK};

    /// One order: 2 units at 5.
    fn shop() -> Shop {
        Shop {
            stock: u128::from(ITEMS * OPENING_STOCK) - 2,
            credit: u128::from(CUSTOMERS * OPENING_CREDIT) - 10,
            orders: 1,
            billed: 10,
            ordered: 2,
            lines_value: 10,
        }
    }

    #[test]
    fn a_shop_adds_up_only_if_nothing_is_lost_or_made() {
        shop().check().unwrap();
        for wrong in [
            Shop {
                stock: shop().stock + 1,
                ..shop()
            },
            Shop {
                stock: shop().stock - 1,
                ..shop()
            },
            Shop {
                credit: shop().credit + 1,
                ..shop()
            },
            Shop {
                credit: shop().credit - 1,
                ..shop()
            },
            Shop {
                lines_value: 9,
                ..shop()
            },
        ] {
            assert!(wrong.check().is_err(), "{wrong:?}");
        }
    }
}
