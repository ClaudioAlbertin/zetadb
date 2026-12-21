//! Redis, through redis-rs on multiplexed connections.
//!
//! Redis has no secondary indexes: a record is a hash `r:{id}` (val, ver),
//! the tenant index a sorted set `t:{tenant}`, the unique index a key
//! `e:{ext}`. Each operation is one server-side script, so it is atomic and
//! takes one round trip, like the other systems. A write is acknowledged
//! once in the append-only file (the scripts set `appendfsync always`);
//! with `--redis-waitaof L,R` the client then waits until it is in the
//! file on L local and R replica nodes too. No W7: Redis cannot refuse an
//! overdraft and roll back the rest of a transfer.
//!
//! W8 is a Lua script, Redis's own way to run logic atomically: it reads
//! the customer's credit `c:{id}`, each item's stock `s:{item}` and price
//! `p:{item}`, checks them, and only then takes the stock, charges the
//! customer and writes the order as a hash `o:{id}` (customer, total, and
//! `q{item}`, `p{item}` per line). A script that fails part way is not
//! rolled back, so it writes nothing until every check has passed. One
//! round trip; the server runs one script at a time.

use std::collections::HashMap;
use std::time::Duration;

use redis::aio::MultiplexedConnection;
use redis::{AsyncConnectionConfig, Script};

use super::{Shop, Target};
use crate::cli::Config;
use crate::workload::{CUSTOMERS, ITEMS, OPENING_CREDIT, OPENING_STOCK, Op, PER_TENANT, price};

pub struct Redis {
    conns: Vec<MultiplexedConnection>,
    insert: Script,
    update: Script,
    scan: Script,
    order: Script,
    waitaof: Option<(u32, u32)>,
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
            // that WAITAOF holds for fsyncs on two nodes; allow what the
            // latency histogram can record.
            let opts =
                AsyncConnectionConfig::new().set_response_timeout(Some(Duration::from_secs(60)));
            conns.push(
                client
                    .get_multiplexed_async_connection_with_config(&opts)
                    .await
                    .expect("connect to redis"),
            );
        }
        Redis {
            conns,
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
            // KEYS: tenant set. Returns up to 100 records in id order.
            scan: Script::new(
                "local ids = redis.call('ZRANGE', KEYS[1], 0, 99)
                 local out = {}
                 for i, id in ipairs(ids) do out[i] = redis.call('HGETALL', 'r:' .. id) end
                 return out",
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
            waitaof: cfg.redis_waitaof,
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
            Op::Transfer { .. } => unreachable!("redis does not run W7"),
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
        .map_err(|e| e.to_string())?;
        // A write counts once it is durable on enough nodes. WAITAOF waits
        // for every write this connection sent before it, this one included.
        match (self.waitaof, op) {
            (Some((local, replicas)), Op::Insert(_) | Op::Update(_) | Op::Order { .. }) => {
                let (l, rep) = redis::cmd("WAITAOF")
                    .arg(local)
                    .arg(replicas)
                    .arg(5000)
                    .query_async::<(u32, u32)>(&mut c)
                    .await
                    .map_err(|e| e.to_string())?;
                if l >= local && rep >= replicas {
                    Ok(())
                } else {
                    Err(format!("WAITAOF: {l} local, {rep} replicas"))
                }
            }
            _ => Ok(()),
        }
    }

    async fn open_shop(&self) {
        let mut c = self.conns[0].clone();
        let mset = |pairs: Vec<(String, u64)>| redis::cmd("MSET").arg(pairs).clone();
        for from in (0..ITEMS).step_by(1000) {
            let to = (from + 1000).min(ITEMS);
            let items = (from..to).flat_map(|i| {
                [
                    (format!("p:{i}"), price(i)),
                    (format!("s:{i}"), OPENING_STOCK),
                ]
            });
            mset(items.collect())
                .query_async::<()>(&mut c)
                .await
                .expect("list items");
        }
        for from in (0..CUSTOMERS).step_by(1000) {
            let to = (from + 1000).min(CUSTOMERS);
            let customers = (from..to).map(|i| (format!("c:{i}"), OPENING_CREDIT));
            mset(customers.collect())
                .query_async::<()>(&mut c)
                .await
                .expect("add customers");
        }
    }

    async fn shop(&self) -> Shop {
        let mut c = self.conns[0].clone();
        let mut shop = Shop::default();
        for (prefix, n) in [("s", ITEMS), ("c", CUSTOMERS)] {
            for from in (0..n).step_by(1000) {
                let keys: Vec<String> = (from..(from + 1000).min(n))
                    .map(|i| format!("{prefix}:{i}"))
                    .collect();
                let vals: Vec<u64> = redis::cmd("MGET")
                    .arg(keys)
                    .query_async(&mut c)
                    .await
                    .expect("read the shop");
                let sum: u128 = vals.iter().map(|&v| v as u128).sum();
                match prefix {
                    "s" => shop.stock += sum,
                    _ => shop.credit += sum,
                }
            }
        }
        let mut cursor = 0u64;
        loop {
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg("o:*")
                .arg("COUNT")
                .arg(1000)
                .query_async(&mut c)
                .await
                .expect("list orders");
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
