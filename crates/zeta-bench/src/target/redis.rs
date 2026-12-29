//! Redis, through redis-rs on multiplexed connections.
//!
//! Redis has no secondary indexes: a record is a hash `r:{id}` (val, ver),
//! the tenant index a sorted set `t:{tenant}`, the unique index a key
//! `e:{ext}`. Each operation is one server-side script, so it is atomic and
//! takes one round trip, like the other systems. A write is acknowledged
//! once in the append-only file (the scripts set `appendfsync always`).
//!
//! W9's tasks are hashes `k:{id}` (val, status), with a sorted set `u:{tenant}`
//! of a tenant's. The script asks each for its status, and reads those that match.
//!
//! W7 and W8 are Lua scripts too, Redis's own way to run logic atomically. A
//! transfer checks the payer's balance `a:{id}`, then moves the money and
//! writes the transfer as a hash `x:{id}`. An order reads
//! the customer's credit `c:{id}`, each item's stock `s:{item}` and price
//! `p:{item}`, checks them, and only then takes the stock, charges the
//! customer and writes the order as a hash `o:{id}` (customer, total, and
//! `q{item}`, `p{item}` per line). A script that fails part way is not
//! rolled back, so it writes nothing until every check has passed. One
//! round trip; the server runs one script at a time.

use std::collections::HashMap;

use redis::aio::MultiplexedConnection;
use redis::{AsyncConnectionConfig, Script};

use super::{Ledger, Shop, TIMEOUT, Target};
use crate::cli::Config;
use crate::workload::{
    CUSTOMERS, ITEMS, MATCHES, OPENING_BALANCE, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT,
    STATUSES, price, scan_records,
};

pub struct Redis {
    conns: Vec<MultiplexedConnection>,
    insert: Script,
    update: Script,
    scan: Script,
    add_task: Script,
    tasks: Script,
    transfer: Script,
    order: Script,
    /// The W7 accounts.
    accounts: u64,
}

impl Target for Redis {
    async fn setup(cfg: &Config) {
        let client = redis::Client::open(cfg.url.as_str()).expect("--url is a redis:// URL");
        let mut c = client
            .get_multiplexed_async_connection()
            .await
            .expect("connect to redis");
        redis::cmd("FLUSHALL")
            .query_async::<()>(&mut c)
            .await
            .expect("flush redis");
    }

    async fn open(cfg: &Config) -> Self {
        let client = redis::Client::open(cfg.url.as_str()).expect("--url is a redis:// URL");
        let mut conns = Vec::new();
        for _ in 0..cfg.connections {
            // The client's own 500 ms response timeout would fail writes
            // that queue behind a slow fsync; allow what the latency
            // histogram can record.
            let opts = AsyncConnectionConfig::new().set_response_timeout(Some(TIMEOUT));
            conns.push(
                client
                    .get_multiplexed_async_connection_with_config(&opts)
                    .await
                    .expect("connect to redis"),
            );
        }
        Redis {
            conns,
            accounts: cfg.records,
            // KEYS: record, ext key, tenant set. ARGV: id, value.
            insert: Script::new(
                "if redis.call('EXISTS', KEYS[1]) == 1 then return redis.error_reply('exists') end
                 if redis.call('SET', KEYS[2], ARGV[1], 'NX') == false then return redis.error_reply('dup ext') end
                 redis.call('HSET', KEYS[1], 'val', ARGV[2], 'ver', 1)
                 redis.call('ZADD', KEYS[3], ARGV[1], ARGV[1])
                 return 1",
            ),
            update: Script::new(
                "if redis.call('EXISTS', KEYS[1]) == 0 then return redis.error_reply('missing') end
                 redis.call('HSET', KEYS[1], 'val', ARGV[1])
                 return redis.call('HINCRBY', KEYS[1], 'ver', 1)",
            ),
            // KEYS: tenant set. Returns its first records in id order.
            scan: Script::new(&format!(
                "local ids = redis.call('ZRANGE', KEYS[1], 0, {})
                 local out = {{}}
                 for i, id in ipairs(ids) do out[i] = redis.call('HGETALL', 'r:' .. id) end
                 return out",
                scan_records(cfg.value_size) - 1
            )),
            // KEYS: task, tenant set. ARGV: id, status, value.
            add_task: Script::new(
                "redis.call('HSET', KEYS[1], 'status', ARGV[2], 'val', ARGV[3])
                 return redis.call('ZADD', KEYS[2], ARGV[1], ARGV[1])",
            ),
            // KEYS: tenant set. ARGV: status.
            tasks: Script::new(
                "local out = {}
                 for _, id in ipairs(redis.call('ZRANGE', KEYS[1], 0, -1)) do
                   if redis.call('HGET', 'k:' .. id, 'status') == ARGV[1] then
                     table.insert(out, redis.call('HGETALL', 'k:' .. id))
                   end
                 end
                 return out",
            ),
            // KEYS: payer, payee, transfer. ARGV: amount, payer, payee.
            // Returns 1 if made, 0 if declined.
            transfer: Script::new(
                "if tonumber(redis.call('GET', KEYS[1])) < tonumber(ARGV[1]) then return 0 end
                 redis.call('DECRBY', KEYS[1], ARGV[1])
                 redis.call('INCRBY', KEYS[2], ARGV[1])
                 redis.call('HSET', KEYS[3], 'debit', ARGV[2], 'credit', ARGV[3], 'amount', ARGV[1])
                 return 1",
            ),
            // KEYS: customer, the n stock keys, the n price keys, order.
            // ARGV: n, the n quantities, customer, the n items. Returns 1
            // if placed, 0 if declined.
            order: Script::new(
                "local n = tonumber(ARGV[1])
                 local credit = tonumber(redis.call('GET', KEYS[1]))
                 local total, prices = 0, {}
                 for i = 1, n do
                   local q = tonumber(ARGV[1 + i])
                   if tonumber(redis.call('GET', KEYS[1 + i])) < q then return 0 end
                   prices[i] = tonumber(redis.call('GET', KEYS[1 + n + i]))
                   total = total + prices[i] * q
                 end
                 if total > credit then return 0 end
                 local order = {'customer', ARGV[2 + n], 'total', total}
                 for i = 1, n do
                   local q, item = ARGV[1 + i], ARGV[2 + n + i]
                   redis.call('DECRBY', KEYS[1 + i], q)
                   table.insert(order, 'q' .. item)
                   table.insert(order, q)
                   table.insert(order, 'p' .. item)
                   table.insert(order, prices[i])
                 end
                 redis.call('DECRBY', KEYS[1], total)
                 redis.call('HSET', KEYS[2 + 2 * n], unpack(order))
                 return 1",
            ),
        }
    }

    async fn run(&self, client: usize, op: &Op, value: Vec<u8>) -> Result<(), String> {
        let mut c = self.conns[client % self.conns.len()].clone();
        match *op {
            Op::Read(id) => redis::cmd("HGETALL")
                .arg(format!("r:{id}"))
                .query_async::<Vec<Vec<u8>>>(&mut c)
                .await
                .map(|r| assert!(!r.is_empty(), "missing {id}")),
            Op::Insert(id) => self
                .insert
                .key(format!("r:{id}"))
                .key(format!("e:ext-{id}"))
                .key(format!("t:{}", id / PER_TENANT))
                .arg(id)
                .arg(value)
                .invoke_async::<i64>(&mut c)
                .await
                .map(|_| ()),
            Op::Update(id) => self
                .update
                .key(format!("r:{id}"))
                .arg(value)
                .invoke_async::<i64>(&mut c)
                .await
                .map(|_| ()),
            Op::Scan(t) => self
                .scan
                .key(format!("t:{t}"))
                .invoke_async::<Vec<Vec<Vec<u8>>>>(&mut c)
                .await
                .map(|_| ()),
            Op::AddTask(id) => self
                .add_task
                .key(format!("k:{id}"))
                .key(format!("u:{}", id / PER_TENANT))
                .arg(id)
                .arg(id % STATUSES)
                .arg(value)
                .invoke_async::<i64>(&mut c)
                .await
                .map(|_| ()),
            Op::Tasks { tenant, status } => self
                .tasks
                .key(format!("u:{tenant}"))
                .arg(status)
                .invoke_async::<Vec<Vec<Vec<u8>>>>(&mut c)
                .await
                .map(|r| assert_eq!(r.len(), MATCHES, "tenant {tenant}")),
            // Made (1) or declined (0), both valid outcomes.
            Op::Transfer {
                id,
                debit,
                credit,
                amount,
            } => self
                .transfer
                .key(format!("a:{debit}"))
                .key(format!("a:{credit}"))
                .key(format!("x:{id}"))
                .arg(amount)
                .arg(debit)
                .arg(credit)
                .invoke_async::<i64>(&mut c)
                .await
                .map(|_| ()),
            Op::Order {
                id,
                customer,
                ref lines,
            } => {
                let mut call = self.order.key(format!("c:{customer}"));
                for &(item, _) in lines {
                    call.key(format!("s:{item}"));
                }
                for &(item, _) in lines {
                    call.key(format!("p:{item}"));
                }
                call.key(format!("o:{id}")).arg(lines.len());
                for &(_, qty) in lines {
                    call.arg(qty);
                }
                call.arg(customer);
                for &(item, _) in lines {
                    call.arg(item);
                }
                // Placed (1) or declined (0), both valid outcomes.
                call.invoke_async::<i64>(&mut c).await.map(|_| ())
            }
        }
        .map_err(|e| e.to_string())
    }

    async fn open_accounts(&self, records: u64) {
        self.set(records, |i| (format!("a:{i}"), OPENING_BALANCE))
            .await;
    }

    async fn ledger(&self) -> Ledger {
        let (mut cursor, mut transfers) = (0, 0);
        loop {
            let (next, keys) = self.keys(cursor, "x:*").await;
            transfers += keys.len() as u64;
            if next == 0 {
                break;
            }
            cursor = next;
        }
        Ledger {
            accounts: self.accounts,
            total: self.sum("a", self.accounts).await,
            transfers,
        }
    }

    async fn open_shop(&self) {
        self.set(ITEMS, |i| (format!("p:{i}"), price(i))).await;
        self.set(ITEMS, |i| (format!("s:{i}"), OPENING_STOCK)).await;
        self.set(CUSTOMERS, |i| (format!("c:{i}"), OPENING_CREDIT))
            .await;
    }

    async fn shop(&self) -> Shop {
        let mut c = self.conns[0].clone();
        let mut shop = Shop {
            stock: self.sum("s", ITEMS).await,
            credit: self.sum("c", CUSTOMERS).await,
            ..Shop::default()
        };
        let mut cursor = 0;
        loop {
            let (next, keys) = self.keys(cursor, "o:*").await;
            let mut pipe = redis::pipe();
            for k in &keys {
                pipe.cmd("HGETALL").arg(k);
            }
            let orders: Vec<HashMap<String, u64>> =
                pipe.query_async(&mut c).await.expect("read orders");
            for o in orders {
                shop.orders += 1;
                shop.billed += o["total"] as u128;
                for (field, &qty) in &o {
                    if let Some(item) = field.strip_prefix('q') {
                        shop.ordered += qty as u128;
                        shop.lines_value += qty as u128 * o[&format!("p{item}")] as u128;
                    }
                }
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        shop
    }
}

impl Redis {
    /// Set `n` keys to numbers, a thousand per request.
    async fn set(&self, n: u64, pair: impl Fn(u64) -> (String, u64)) {
        let mut c = self.conns[0].clone();
        for from in (0..n).step_by(1000) {
            let pairs: Vec<_> = (from..(from + 1000).min(n)).map(&pair).collect();
            redis::cmd("MSET")
                .arg(pairs)
                .query_async::<()>(&mut c)
                .await
                .expect("load redis");
        }
    }

    /// The sum of the numbers at `{prefix}:0` to `{prefix}:{n - 1}`. Panics
    /// if one is missing.
    async fn sum(&self, prefix: &str, n: u64) -> u128 {
        let mut c = self.conns[0].clone();
        let mut sum = 0;
        for from in (0..n).step_by(1000) {
            let keys: Vec<String> = (from..(from + 1000).min(n))
                .map(|i| format!("{prefix}:{i}"))
                .collect();
            let vals: Vec<u64> = redis::cmd("MGET")
                .arg(keys)
                .query_async(&mut c)
                .await
                .expect("read numbers");
            sum += vals.iter().map(|&v| v as u128).sum::<u128>();
        }
        sum
    }

    /// Some of the keys that match a pattern, and where to go on: 0 at the
    /// end.
    async fn keys(&self, cursor: u64, pattern: &str) -> (u64, Vec<String>) {
        redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(pattern)
            .arg("COUNT")
            .arg(1000)
            .query_async(&mut self.conns[0].clone())
            .await
            .expect("list keys")
    }
}
