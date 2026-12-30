//! Command-line options.

use std::time::Duration;

use crate::workload::Workload;

pub const HELP: &str = "\
Load generator for the standard workloads (SPEC §4.1).

USAGE:
    zeta-bench --target TARGET [--url URL] [options]
    zeta-bench report FILE...      summarize results files as tables

TARGETS (and what --url is for each, with its default):
    zeta       comma-separated node addresses          127.0.0.1:7400
    postgres   a libpq connection string               host=127.0.0.1 user=postgres password=postgres dbname=postgres
    mariadb    a mysql:// URL                          mysql://root:mariadb@127.0.0.1:3306/zeta
    redis      a redis:// URL                          redis://127.0.0.1:6379
    scylla     comma-separated node addresses          127.0.0.1:9042
    tikv       a PD address                            127.0.0.1:2379
    fdb        a cluster file (needs --features fdb)   /etc/foundationdb/fdb.cluster

MODES (how load is offered; the default is a closed loop):
    (none)            each of the --connections x --inflight requests out is
                      followed by the next as soon as it is answered.
                      The way to compare databases. While a target stalls,
                      it is sent nothing, so its latencies understate what
                      an application would see (coordinated omission).
    --rate N          N requests per second, sent on schedule whatever the
                      answers; latency counts from when each was due. For
                      tests of one target: steadiness, overload, failover.

OPTIONS:
    --workload LIST     w1,w2,w3,w4,w5,w7,w7z,w8,w9 (default w1,w2,w3,w4,w5)
    --duration S        measured seconds per run (default 60)
    --warmup S          unmeasured seconds before each (default 3)
    --connections N     connections to the target, over all its nodes
                        (default 32)
    --nodes N           zeta, tikv: the nodes that hold the data (default 1).
                        A client connects to each, so fewer clients are
                        opened, and share the same requests. Not counted: what
                        a client opens only to find the data (a Zeta node, or
                        TiKV's placement driver)
    --inflight K        requests each connection keeps out at once (default
                        1, as from a pool). Zeta, Redis, TiKV and
                        FoundationDB multiplex them on the connection;
                        Postgres pipelines single statements, while a
                        transaction has the connection to itself; MariaDB
                        runs one at a time. Connections x K is
                        the most requests out at once
    --records N         records, W7 accounts and W9 tasks (default 200000)
    --value-size B      value bytes (default 1024). From 16384 on, W4 reads 10
                        records rather than 100
    --no-load           use the data already there
    --out FILE          append one JSON object per result to FILE
    --label TEXT        a name for this setup in the results
    --build TEXT        the build measured, noted in each result
    --usage NAME=DIR    also record the CPU time, memory and disk traffic of the
                        database container NAME, whose cgroup (v2) is at DIR,
                        and the CPU time of the load generator's own container.
                        Once for each container
    --keyspaces N       zeta: spread the records over N keyspaces (default 1)
    --placement P       zeta: W7 and W7z over several ledgers instead of one,
                        each placed on purpose, to measure what crossing
                        groups costs (only W7 and W7z then run):
                        together: a ledger's accounts and transfers in one
                        group, so that no transfer crosses;
                        apart: its transfers in the next group;
                        split: half of its accounts in the next group, each
                        transfer going from one half to the other and
                        recorded with the debit
    --groups N          zeta: the groups of the cluster (its own --groups),
                        which --placement places the keyspaces in
    --ledgers N         zeta: ledgers with --placement (default 12)
    --order-style S     postgres, mariadb: how W8 places an order.
                        lock (default): an interactive transaction that
                        locks the rows it changes (SELECT ... FOR UPDATE);
                        serializable (postgres): no locks, SERIALIZABLE,
                        retried when it fails; advisory (postgres): an
                        advisory lock per customer and item instead
";

/// W8's ways of placing an order, and the targets that have each.
const ORDER_STYLES: [(&str, &[&str]); 3] = [
    ("lock", &["postgres", "mariadb"]),
    ("serializable", &["postgres"]),
    ("advisory", &["postgres"]),
];

/// The highest `--rate`: far above what one load generator can send.
const MAX_RATE: f64 = 10_000_000.0;

/// How load is offered.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mode {
    /// `connections × inflight` requests out, each followed by the next
    /// once it is answered.
    Closed,
    /// Requests sent at this many per second, on schedule (open loop).
    Rate(f64),
}

/// Where W7 over several ledgers keeps each of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    /// Accounts and transfers in one group.
    Together,
    /// Transfers in another group than the accounts.
    Apart,
    /// The two accounts of a transfer in different groups.
    Split,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub target: String,
    pub url: String,
    pub workloads: Vec<Workload>,
    pub mode: Mode,
    pub duration: Duration,
    pub warmup: Duration,
    /// Connections to the target, over all its nodes.
    pub connections: usize,
    /// The nodes that every client of the target connects to.
    pub nodes: usize,
    /// Requests each connection keeps out at once.
    pub inflight: usize,
    pub records: u64,
    pub value_size: usize,
    pub load: bool,
    pub out: Option<String>,
    pub label: String,
    /// `--build`, if given.
    pub build: Option<String>,
    /// The database containers to watch: their names and cgroup directories.
    pub usage: Vec<(String, String)>,
    pub keyspaces: u64,
    /// `--placement`, if given.
    pub placement: Option<Placement>,
    pub groups: u64,
    pub ledgers: u64,
    /// `--order-style`, if given.
    pub order_style: Option<String>,
}

/// The targets, and the default `--url` of each.
const TARGETS: [(&str, &str); 7] = [
    ("zeta", "127.0.0.1:7400"),
    (
        "postgres",
        "host=127.0.0.1 user=postgres password=postgres dbname=postgres",
    ),
    ("mariadb", "mysql://root:mariadb@127.0.0.1:3306/zeta"),
    ("redis", "redis://127.0.0.1:6379"),
    ("scylla", "127.0.0.1:9042"),
    ("tikv", "127.0.0.1:2379"),
    ("fdb", "/etc/foundationdb/fdb.cluster"),
];

impl Config {
    /// The clients to open of a target whose every client keeps one
    /// connection to each of `nodes`: as many as have `connections`
    /// together, rounded up.
    pub fn clients(&self) -> usize {
        self.connections.div_ceil(self.nodes)
    }
}

pub fn parse(args: &[String]) -> Result<Config, String> {
    let mut c = Config {
        target: String::new(),
        url: String::new(),
        workloads: [
            Workload::W1,
            Workload::W2,
            Workload::W3,
            Workload::W4,
            Workload::W5,
        ]
        .to_vec(),
        mode: Mode::Closed,
        duration: Duration::from_secs(60),
        warmup: Duration::from_secs(3),
        connections: 32,
        nodes: 1,
        inflight: 1,
        records: 200_000,
        value_size: 1024,
        load: true,
        out: None,
        label: String::new(),
        build: None,
        usage: Vec::new(),
        keyspaces: 1,
        placement: None,
        groups: 1,
        ledgers: 12,
        order_style: None,
    };
    let mut rate = None;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let mut v = || {
            it.next()
                .map(String::as_str)
                .ok_or_else(|| format!("{a} needs a value"))
        };
        match a.as_str() {
            "--help" | "-h" => return Err(String::new()),
            "--target" => c.target = v()?.to_string(),
            "--url" => c.url = v()?.to_string(),
            "--workload" => {
                c.workloads = v()?
                    .split(',')
                    .map(Workload::parse)
                    .collect::<Result<_, _>>()?
            }
            "--rate" => {
                let r = positive(a, v()?)?;
                if r > MAX_RATE {
                    return Err(format!("--rate is at most {MAX_RATE}"));
                }
                rate = Some(r)
            }
            "--duration" => c.duration = Duration::from_secs(number(a, v()?)?),
            "--warmup" => c.warmup = Duration::from_secs(number(a, v()?)?),
            "--connections" => c.connections = number(a, v()?)?,
            "--nodes" => c.nodes = number(a, v()?)?,
            "--inflight" => c.inflight = number(a, v()?)?,
            "--records" => c.records = number(a, v()?)?,
            "--value-size" => c.value_size = number(a, v()?)?,
            "--no-load" => c.load = false,
            "--out" => c.out = Some(v()?.to_string()),
            "--label" => c.label = v()?.to_string(),
            "--build" => c.build = Some(v()?.to_string()),
            "--usage" => {
                let (name, dir) = v()?.split_once('=').ok_or("--usage takes NAME=DIR")?;
                c.usage.push((name.to_string(), dir.to_string()));
            }
            "--keyspaces" => c.keyspaces = number(a, v()?)?,
            "--placement" => {
                c.placement = Some(match v()? {
                    "together" => Placement::Together,
                    "apart" => Placement::Apart,
                    "split" => Placement::Split,
                    p => return Err(format!("unknown --placement {p}")),
                })
            }
            "--groups" => c.groups = number(a, v()?)?,
            "--ledgers" => c.ledgers = number(a, v()?)?,
            "--order-style" => c.order_style = Some(v()?.to_string()),
            _ => return Err(format!("unknown argument {a}")),
        }
    }
    let Some((_, url)) = TARGETS.iter().find(|(t, _)| *t == c.target) else {
        return Err(format!("--target must be one of {}", names()));
    };
    if c.url.is_empty() {
        c.url = url.to_string();
    }
    c.mode = rate.map_or(Mode::Closed, Mode::Rate);
    for (name, n) in [
        ("--connections", c.connections as u64),
        ("--nodes", c.nodes as u64),
        ("--inflight", c.inflight as u64),
        ("--records", c.records),
        ("--keyspaces", c.keyspaces),
        ("--groups", c.groups),
        ("--ledgers", c.ledgers),
    ] {
        if n == 0 {
            return Err(format!("{name} must be at least 1"));
        }
    }
    if c.keyspaces > 1 && c.target != "zeta" {
        return Err("--keyspaces applies to zeta only".into());
    }
    if c.placement.is_some() {
        if c.target != "zeta" {
            return Err("--placement applies to zeta only".into());
        }
        if c.workloads.iter().any(|w| !w.is_ledger()) {
            return Err("--placement runs only w7 and w7z".into());
        }
        // So that every account has a counterpart in the other half.
        if !c.records.is_multiple_of(2 * c.ledgers) {
            return Err("--records must be a multiple of twice --ledgers".into());
        }
    }
    if c.nodes > 1 && c.target != "zeta" && c.target != "tikv" {
        return Err("--nodes applies to zeta and tikv only".into());
    }
    if let Some(style) = &c.order_style {
        match ORDER_STYLES.iter().find(|(s, _)| s == style) {
            None => return Err(format!("unknown --order-style {style}")),
            Some((_, targets)) if !targets.contains(&c.target.as_str()) => {
                return Err(format!("{} has no --order-style {style}", c.target));
            }
            Some(_) => {}
        }
    }
    Ok(c)
}

fn names() -> String {
    TARGETS.map(|(t, _)| t).join(", ")
}

fn number<T: std::str::FromStr>(flag: &str, v: &str) -> Result<T, String> {
    v.parse()
        .map_err(|_| format!("{flag} takes a number, not {v:?}"))
}

fn positive(flag: &str, v: &str) -> Result<f64, String> {
    match v.parse::<f64>() {
        Ok(x) if x > 0.0 && x.is_finite() => Ok(x),
        _ => Err(format!("{flag} takes a positive number, not {v:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn picks_the_mode() {
        assert_eq!(parse(&args("--target zeta")).unwrap().mode, Mode::Closed);
        assert_eq!(
            parse(&args("--target zeta --rate 5000")).unwrap().mode,
            Mode::Rate(5000.0)
        );
        assert!(parse(&args("--target zeta --rate 0")).is_err());
    }

    // spec: R-PERF-5
    #[test]
    fn connections_are_counted_over_all_nodes() {
        let clients = |s: &str| parse(&args(s)).unwrap().clients();
        assert_eq!(clients("--target zeta"), 32);
        assert_eq!(clients("--target zeta --nodes 3"), 11);
        assert_eq!(clients("--target tikv --nodes 3 --connections 2"), 1);
        assert!(parse(&args("--target zeta --nodes 0")).is_err());
        assert!(parse(&args("--target postgres --nodes 3")).is_err());
    }

    #[test]
    fn each_target_has_a_default_url() {
        let c = parse(&args("--target postgres")).unwrap();
        assert!(c.url.starts_with("host="));
        let c = parse(&args("--target zeta --url a:1,b:2")).unwrap();
        assert_eq!(c.url, "a:1,b:2");
        assert!(parse(&args("--target oracle")).is_err());
    }

    #[test]
    fn refuses_options_that_do_not_apply() {
        assert!(parse(&args("--target postgres --keyspaces 4")).is_err());
        assert!(parse(&args("--target mariadb --order-style serializable")).is_err());
        assert!(parse(&args("--target zeta --order-style lock")).is_err());
        assert!(parse(&args("--target postgres --order-style advisory")).is_ok());
        assert!(parse(&args("--target zeta --connections 0")).is_err());
        assert!(parse(&args("--target zeta --inflight 0")).is_err());
        assert!(parse(&args("--target zeta --workload w6")).is_err());
        assert!(parse(&args("--target zeta --usage zeta-n1")).is_err());
        let placed = "--target zeta --workload w7 --records 2400 --placement split";
        assert!(parse(&args(placed)).is_ok());
        assert!(parse(&args("--target zeta --records 2400 --placement split")).is_err());
        assert!(parse(&args(&format!("{placed} --records 2500"))).is_err());
        assert!(parse(&args(&format!("{placed} --ledgers 0"))).is_err());
    }
}
