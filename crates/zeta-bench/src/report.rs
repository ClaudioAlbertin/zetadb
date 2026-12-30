//! Results: a line on stdout per run, one JSON object per line in
//! `--out`, and `zeta-bench report`, which turns results files into
//! tables.

use std::collections::BTreeMap;
use std::io::Write;
use std::time::SystemTime;

use hdrhistogram::Histogram;
use serde_json::{Value, json};

use crate::cli::Config;
use crate::usage::Window;
use crate::workload::Workload;

/// What one run measured.
pub struct Sample {
    /// Latencies of the requests that succeeded, in microseconds.
    pub hist: Histogram<u64>,
    /// Requests that failed, `unsent` included.
    pub errors: u64,
    /// Latencies of the requests that failed with an answer, in
    /// microseconds: a refusal should be fast (R-LAT-2).
    pub error_hist: Histogram<u64>,
    /// The seconds the measured requests took: the measured window, or
    /// longer if the target finished them after it.
    pub secs: f64,
    /// Open loop: the rate offered, in requests per second.
    pub offered: Option<f64>,
    /// Open loop: measured requests the target fell too far behind to be
    /// sent, or to answer, before the run's time limit.
    pub unsent: u64,
    /// Open loop: how late, at most, the load generator handed out a
    /// request, in ms. More than a fraction of a millisecond means the
    /// load generator, not the target, limited the run.
    pub late_ms: f64,
    /// Open loop: the longest a request waited for a free slot (one of
    /// connections × in-flight), in ms: the target was slower than the
    /// rate, or the slots too few for it.
    pub wait_ms: f64,
}

impl Sample {
    /// An empty latency histogram: 1 µs to 60 s, 3 significant digits.
    pub fn histogram() -> Histogram<u64> {
        // Invariant: these bounds are valid (low ≥ 1, high ≥ 2 × low).
        Histogram::new_with_bounds(1, 60_000_000, 3).expect("valid histogram bounds")
    }

    pub fn ops_per_s(&self) -> f64 {
        self.hist.len() as f64 / self.secs
    }

    /// The latency at quantile `q`, in ms.
    pub fn ms(&self, q: f64) -> f64 {
        self.hist.value_at_quantile(q) as f64 / 1000.0
    }
}

/// Print a run and append it to `--out`. `tcp` holds the connections
/// counted to each address, `used` what the containers did meanwhile.
pub fn record(
    cfg: &Config,
    w: Workload,
    s: &Sample,
    tcp: Option<Vec<usize>>,
    used: Option<Window>,
) {
    let mode = if s.offered.is_some() {
        "rate"
    } else {
        "closed"
    };
    let offered = s.offered.map(|r| format!(" of {r:.0}")).unwrap_or_default();
    println!(
        "{:<9} {:<4} {:<8} {:>9.0}{offered} ops/s  p50 {:>7.2}ms  p99 {:>7.2}ms  p99.9 {:>7.2}ms  max {:>7.2}ms  errors {}{}",
        cfg.target,
        w.name(),
        mode,
        s.ops_per_s(),
        s.ms(0.5),
        s.ms(0.99),
        s.ms(0.999),
        s.hist.max() as f64 / 1000.0,
        s.errors,
        match (s.unsent, s.wait_ms > 1.0, s.late_ms > 1.0) {
            (0, false, false) => String::new(),
            _ => format!(
                "  (unsent {}, waited for a slot up to {:.1}ms, generator up to {:.1}ms late)",
                s.unsent, s.wait_ms, s.late_ms
            ),
        },
    );
    let line = json!({
        "date": date(SystemTime::now()),
        "label": cfg.label,
        "target": cfg.target,
        "workload": w.name(),
        "mode": mode,
        "connections": cfg.connections,
        "inflight": cfg.inflight,
        "value_size": cfg.value_size,
        "records": cfg.records,
        "duration_s": s.secs,
        "window_s": cfg.duration.as_secs(),
        "ops_per_s": round(s.ops_per_s(), 0),
        "offered_ops_per_s": s.offered.map(|r| round(r, 0)),
        "p50_ms": round(s.ms(0.5), 3),
        "p95_ms": round(s.ms(0.95), 3),
        "p99_ms": round(s.ms(0.99), 3),
        "p999_ms": round(s.ms(0.999), 3),
        "max_ms": round(s.hist.max() as f64 / 1000.0, 3),
        "errors": s.errors,
        "error_p99_ms": (!s.error_hist.is_empty())
            .then(|| round(s.error_hist.value_at_quantile(0.99) as f64 / 1000.0, 3)),
        "unsent": s.unsent,
        "slot_wait_ms": round(s.wait_ms, 3),
        "generator_late_ms": round(s.late_ms, 3),
        "tcp_connections": tcp.as_ref().map(|t| t.iter().sum::<usize>()),
        "tcp_per_address": tcp,
        "usage": used.map(|u| u.json()),
    });
    append(cfg, line);
}

/// Append one JSON object to `--out`, if given, with the `--build` it
/// belongs to.
fn append(cfg: &Config, mut line: Value) {
    if let Some(build) = &cfg.build {
        line["build"] = json!(build);
    }
    if let Some(path) = &cfg.out {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .and_then(|mut f| writeln!(f, "{line}"))
            .expect("write results");
    }
}

fn round(x: f64, digits: i32) -> f64 {
    let m = 10f64.powi(digits);
    (x * m).round() / m
}

/// The day of `t`, UTC, as 2026-12-31.
fn date(t: SystemTime) -> String {
    let secs = t
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("the clock is past 1970")
        .as_secs();
    // Days since 0000-03-01, in eras of 400 years: counted from March, a
    // leap day is the last of its year (Howard Hinnant's civil_from_days).
    let days = secs / 86_400 + 719_468;
    let (era, of_era) = (days / 146_097, days % 146_097);
    let year = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let from_march = (5 * of_year + 2) / 153;
    let day = of_year - (153 * from_march + 2) / 5 + 1;
    let month = (from_march + 2) % 12 + 1;
    let year = era * 400 + year + u64::from(month <= 2);
    format!("{year}-{month:02}-{day:02}")
}

/// A byte count as the value-size column shows it: 128B, 1KiB, 16KiB.
fn bytes(n: u64) -> String {
    match n {
        n if n >= 1024 && n.is_multiple_of(1024) => format!("{}KiB", n / 1024),
        n => format!("{n}B"),
    }
}

/// The most of a run's requests that may fail for its result to count.
const MAX_ERROR_SHARE: f64 = 0.001;

/// The rounds of one row of a table: what was measured the same way.
#[derive(Default)]
struct Rounds {
    ops: Vec<f64>,
    p50: Vec<f64>,
    p99: Vec<f64>,
    p999: Vec<f64>,
    /// The connections counted to each address, in the round with the most.
    tcp: Vec<u64>,
    /// The day of the last round.
    date: String,
    /// The largest share of requests that failed in a round.
    failed: Option<f64>,
    usage: Usage,
}

/// What the containers used in each round, for the second table.
#[derive(Default)]
struct Usage {
    /// Cores in use, of all database nodes together.
    cores: Vec<f64>,
    /// Those of the node that used the most.
    busiest: Vec<f64>,
    generator: Vec<f64>,
    /// CPU time of all database nodes for each operation, in microseconds.
    cpu_us: Vec<f64>,
    /// Of the node that held the most, in MiB.
    memory: Vec<f64>,
    cached: Vec<f64>,
    /// Of all database nodes, in KiB for each operation.
    written: Vec<f64>,
    read: Vec<f64>,
    /// In MiB a second.
    written_rate: Vec<f64>,
}

impl Usage {
    /// The columns, by name.
    fn columns(&self) -> [(&'static str, &[f64]); 9] {
        [
            ("cores", &self.cores),
            ("busiest", &self.busiest),
            ("client", &self.generator),
            ("CPU us/op", &self.cpu_us),
            ("memory MiB", &self.memory),
            ("cached MiB", &self.cached),
            ("written KiB/op", &self.written),
            ("read KiB/op", &self.read),
            ("written MiB/s", &self.written_rate),
        ]
    }

    /// Add a round's, if it was recorded: `ops` a second.
    fn add(&mut self, v: &Value, ops: f64) {
        let (Some(secs), Some(nodes)) = (v["secs"].as_f64(), v["nodes"].as_array()) else {
            return;
        };
        let of = |k: &str| {
            nodes
                .iter()
                .filter_map(|n| n[k].as_f64())
                .collect::<Vec<_>>()
        };
        let sum = |k: &str| of(k).iter().sum::<f64>();
        let most = |k: &str| of(k).into_iter().fold(0.0, f64::max);
        self.cores.push(sum("cpu_us") / 1e6 / secs);
        self.busiest.push(most("cpu_us") / 1e6 / secs);
        self.generator
            .extend(v["generator_cpu_us"].as_f64().map(|us| us / 1e6 / secs));
        self.memory.push(most("memory_bytes") / MIB);
        self.cached.push(most("cached_bytes") / MIB);
        self.written_rate.push(sum("written_bytes") / MIB / secs);
        if ops > 0.0 {
            self.cpu_us.push(sum("cpu_us") / secs / ops);
            self.written
                .push(sum("written_bytes") / 1024.0 / secs / ops);
            self.read.push(sum("read_bytes") / 1024.0 / secs / ops);
        }
    }
}

const MIB: f64 = 1024.0 * 1024.0;

impl Rounds {
    fn add(&mut self, v: &Value) {
        for (k, to) in [
            ("ops_per_s", &mut self.ops),
            ("p50_ms", &mut self.p50),
            ("p99_ms", &mut self.p99),
            ("p999_ms", &mut self.p999),
        ] {
            to.extend(v[k].as_f64());
        }
        let tcp: Vec<u64> = v["tcp_per_address"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_u64).collect())
            .unwrap_or_default();
        if tcp.iter().sum::<u64>() > self.tcp.iter().sum() {
            self.tcp = tcp;
        }
        self.date = self
            .date
            .clone()
            .max(v["date"].as_str().unwrap_or("").to_string());
        self.usage
            .add(&v["usage"], v["ops_per_s"].as_f64().unwrap_or(0.0));
        if let Some(errors) = v["errors"].as_f64() {
            let served =
                v["ops_per_s"].as_f64().unwrap_or(0.0) * v["duration_s"].as_f64().unwrap_or(0.0);
            // Neither answers nor errors: nothing was served.
            let share = if errors + served > 0.0 {
                errors / (errors + served)
            } else {
                1.0
            };
            self.failed = Some(self.failed.map_or(share, |f| f.max(share)));
        }
    }

    /// The connections as the table shows them: 32+32 to two addresses.
    fn connections(&self) -> String {
        if self.tcp.is_empty() {
            return "-".into();
        }
        let each: Vec<String> = self.tcp.iter().map(u64::to_string).collect();
        each.join("+")
    }

    /// The failed share as the table shows it, marked if the result does
    /// not count.
    fn failures(&self) -> String {
        match self.failed {
            None => "-".into(),
            Some(0.0) => "0".into(),
            Some(f) if f > MAX_ERROR_SHARE => format!("{:.2}% !", f * 100.0),
            Some(f) => format!("{:.3}%", f * 100.0),
        }
    }
}

/// The median, the lowest and the highest; `None` of nothing.
fn spread(of: &[f64]) -> Option<(f64, f64, f64)> {
    let mut s = of.to_vec();
    s.sort_unstable_by(f64::total_cmp);
    let (&low, &high) = (s.first()?, s.last()?);
    let n = s.len();
    Some(((s[(n - 1) / 2] + s[n / 2]) / 2.0, low, high))
}

fn median(of: &[f64]) -> String {
    spread(of).map_or("-".into(), |(m, _, _)| format!("{}", round(m, 3)))
}

fn range(of: &[f64]) -> String {
    match spread(of) {
        Some((_, low, high)) if of.len() > 1 => format!("{low}-{high}"),
        _ => "-".into(),
    }
}

/// `zeta-bench report FILE...`: one table per workload and load, one row
/// per setup and build with the median and the range of its rounds.
pub fn summarize(files: &[String]) -> Result<(), String> {
    if files.is_empty() {
        return Err("report needs at least one results file".into());
    }
    let mut rows = Vec::new();
    for f in files {
        let text = std::fs::read_to_string(f).map_err(|e| format!("{f}: {e}"))?;
        for (i, l) in text
            .lines()
            .enumerate()
            .filter(|(_, l)| !l.trim().is_empty())
        {
            rows.push(serde_json::from_str(l).map_err(|e| format!("{f}:{}: {e}", i + 1))?);
        }
    }
    print!("{}", tables(&rows));
    Ok(())
}

/// What each setup used, as a table of its own; nothing if none recorded it.
fn usage_table(table: &[(String, Rounds)]) -> String {
    let mut out = String::new();
    for (setup, r) in table.iter().filter(|(_, r)| !r.usage.cores.is_empty()) {
        let columns = r.usage.columns();
        if out.is_empty() {
            out = format!("  {:<30}", "resources");
            for (name, _) in columns {
                out += &format!(" {name:>14}");
            }
            out += "\n";
        }
        out += &format!("  {setup:<30}");
        for (_, of) in columns {
            let shown = spread(of).map_or("-".into(), |(m, _, _)| match m {
                m if m >= 100.0 => format!("{m:.0}"),
                m => format!("{m:.2}"),
            });
            out += &format!(" {shown:>14}");
        }
        out += "\n";
    }
    out
}

/// The results as tables, in the order in which their rows first appear.
fn tables(results: &[Value]) -> String {
    // Results before 2026-12-26 may come from a search for the rate that a
    // target sustains: their numbers are not those of a load named here.
    let (searched, results): (Vec<&Value>, Vec<&Value>) = results
        .iter()
        .partition(|v| v["mode"] == "slo-step" || v["mode"] == "rated");
    let mut builds: Vec<&str> = results.iter().filter_map(|v| v["build"].as_str()).collect();
    builds.sort_unstable();
    builds.dedup();
    let mut by_load: BTreeMap<(String, String), Vec<(String, Rounds)>> = BTreeMap::new();
    for v in &results {
        let n = |k: &str| v[k].as_u64().map_or("?".to_string(), |n| n.to_string());
        let mut load = format!(
            "{} connections x {} in flight, {} values, {} records, {} s",
            n("connections"),
            n("inflight"),
            // Results from before value sizes were recorded used 1 KiB.
            bytes(v["value_size"].as_u64().unwrap_or(1024)),
            n("records"),
            // Older results hold only the time a run took.
            v["window_s"]
                .as_u64()
                .or_else(|| v["duration_s"].as_f64().map(|s| s.round() as u64))
                .map_or("?".to_string(), |n| n.to_string()),
        );
        if let Some(rate) = v["offered_ops_per_s"].as_f64() {
            load += &format!(", {rate} ops/s offered");
        }
        let mut setup = match v["label"].as_str() {
            Some(l) if !l.is_empty() => l.to_string(),
            _ => v["target"].as_str().unwrap_or("?").to_string(),
        };
        if builds.len() > 1
            && let Some(b) = v["build"].as_str()
            && let Some(i) = builds.iter().position(|x| *x == b)
        {
            setup += &format!(" [{}]", i + 1);
        }
        let w = v["workload"].as_str().unwrap_or("?").to_string();
        let table = by_load.entry((w, load)).or_default();
        let i = table
            .iter()
            .position(|(s, _)| *s == setup)
            .unwrap_or_else(|| {
                table.push((setup, Rounds::default()));
                table.len() - 1
            });
        table[i].1.add(v);
    }
    let mut out = String::new();
    for ((w, load), table) in by_load {
        out += &format!("\n{w}: {load}\n");
        out += &format!(
            "  {:<30} {:>6} {:>12} {:>9} {:>17} {:>8} {:>8} {:>17} {:>9} {:>9}  {}\n",
            "setup",
            "rounds",
            "conns",
            "ops/s",
            "range",
            "p50 ms",
            "p99 ms",
            "range",
            "p99.9 ms",
            "failed",
            "date"
        );
        for (setup, r) in &table {
            out += &format!(
                "  {:<30} {:>6} {:>12} {:>9} {:>17} {:>8} {:>8} {:>17} {:>9} {:>9}  {}\n",
                setup,
                r.ops.len(),
                r.connections(),
                median(&r.ops),
                range(&r.ops),
                median(&r.p50),
                median(&r.p99),
                range(&r.p99),
                median(&r.p999),
                r.failures(),
                r.date,
            );
        }
        out += &usage_table(&table);
    }
    if results.iter().any(|v| v["usage"].is_object()) {
        out += "\nCores, CPU time and disk traffic are of all database nodes together, `busiest`\n\
                and memory of the node with the most. Memory is what the programs held, buffers\n\
                they share included; `cached` are files that the kernel kept besides, and would\n\
                give up. `client`: the cores that the load generator used.\n";
    }
    out += "\nEach value is the median of the rounds, `failed` the worst of them.\n\
            conns: the TCP connections counted during the run, by address.\n\
            !: more than 0.1% of the requests failed, so the result does not count.\n\
            Latencies include waiting in line, but not the requests that a stalled\n\
            database kept the clients from sending.\n";
    let stepwise = |v: &&Value| {
        v["target"] == "scylla" && matches!(v["workload"].as_str(), Some("w7" | "w7z" | "w8"))
    };
    if results.iter().any(stepwise) {
        out += "ScyllaDB has no transactions across records: it runs w7 and w8 step by step,\n\
                and others can see one half done.\n";
    }
    let picks =
        |v: &&Value| matches!(v["target"].as_str(), Some("tikv" | "fdb")) && v["workload"] == "w9";
    if results.iter().any(picks) {
        out += "TiKV and FoundationDB do not filter: in w9 their client picks the tasks by index\n\
                entries that hold the status, and reads only those that match.\n";
    }
    if builds.len() > 1 {
        for (i, b) in builds.iter().enumerate() {
            out += &format!("[{}]: {b}\n", i + 1);
        }
    }
    if !searched.is_empty() {
        out += &format!(
            "Left out: {} results of the former search for a rated capacity.\n",
            searched.len()
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn every_result_names_the_build() {
        let out = std::env::temp_dir().join(format!("zeta-bench-{}.jsonl", std::process::id()));
        let _ = std::fs::remove_file(&out);
        let args = |build: &[&str]| -> Vec<String> {
            ["--target", "zeta", "--out", out.to_str().unwrap()]
                .iter()
                .chain(build)
                .map(|a| a.to_string())
                .collect()
        };
        let sample = Sample {
            hist: Sample::histogram(),
            errors: 0,
            error_hist: Sample::histogram(),
            secs: 1.0,
            offered: None,
            unsent: 0,
            late_ms: 0.0,
            wait_ms: 0.0,
        };
        let cfg = crate::cli::parse(&args(&["--build", "a b"])).unwrap();
        let used = Window {
            secs: 1.0,
            nodes: vec![crate::usage::Usage {
                node: "zeta-n1".into(),
                cpu_us: 5,
                memory: 6,
                cached: 7,
                written: 8,
                read: 9,
            }],
            generator_cpu_us: 10,
        };
        record(&cfg, Workload::W1, &sample, Some(vec![2, 1]), Some(used));
        let cfg = crate::cli::parse(&args(&[])).unwrap();
        record(&cfg, Workload::W1, &sample, None, None);

        let text = std::fs::read_to_string(&out).unwrap();
        std::fs::remove_file(&out).unwrap();
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(
            (&lines[0]["build"], &lines[1]["build"]),
            (&json!("a b"), &Value::Null)
        );
        assert_eq!(lines[0]["tcp_connections"], 3);
        assert_eq!(lines[0]["tcp_per_address"], json!([2, 1]));
        assert_eq!(lines[0]["usage"]["nodes"][0]["written_bytes"], 8);
        assert_eq!(lines[1]["tcp_connections"], Value::Null);
        assert_eq!(lines[1]["usage"], Value::Null);
    }

    fn result(label: &str, build: &str, ops: u64, errors: u64) -> Value {
        json!({
            "label": label, "workload": "w1", "mode": "closed", "build": build,
            "connections": 32, "inflight": 64, "value_size": 128, "duration_s": 10.0,
            "records": 100, "date": "2026-12-26",
            "ops_per_s": ops, "p50_ms": 1.0, "p99_ms": 2.0, "p999_ms": 3.0, "errors": errors,
        })
    }

    /// The columns of `label`'s row, after its name.
    fn row(table: &str, label: &str) -> Vec<String> {
        let line = table
            .lines()
            .find_map(|l| l.trim_start().strip_prefix(label))
            .unwrap_or_else(|| panic!("no row {label} in {table}"));
        line.split_whitespace().map(str::to_string).collect()
    }

    /// The last word before the date.
    fn failed(table: &str, label: &str) -> String {
        row(table, label).into_iter().rev().nth(1).unwrap()
    }

    #[test]
    fn dates_are_calendar_days() {
        let day = |d: u64| date(SystemTime::UNIX_EPOCH + Duration::from_secs(d * 86_400));
        assert_eq!(day(0), "1970-01-01");
        assert_eq!(day(11_016), "2000-02-29");
        assert_eq!(day(20_453), "2025-12-31");
        assert_eq!(day(20_454), "2026-01-01");
    }

    // spec: R-PERF-5
    #[test]
    fn a_shorter_run_is_not_another_round() {
        let mut short = result("a", "x", 1, 0);
        short["window_s"] = json!(2);
        let t = tables(&[result("a", "x", 1, 0), short]);
        assert_eq!(t.matches("w1: ").count(), 2, "{t}");
    }

    // spec: R-PERF-5
    #[test]
    fn a_database_without_transactions_is_marked() {
        let mut v = result("a", "x", 1, 0);
        v["workload"] = json!("w7");
        assert!(!tables(&[v.clone()]).contains("step by step"));
        v["target"] = json!("scylla");
        assert!(tables(&[v]).contains("step by step"));
    }

    // spec: R-PERF-5
    #[test]
    fn a_database_that_does_not_filter_is_marked() {
        let mut v = result("a", "x", 1, 0);
        v["workload"] = json!("w9");
        assert!(!tables(&[v.clone()]).contains("do not filter"));
        v["target"] = json!("tikv");
        assert!(tables(&[v]).contains("do not filter"));
    }

    // spec: R-PERF-5
    #[test]
    fn rows_show_their_date_and_connections() {
        let mut v = result("a", "x", 1, 0);
        v["tcp_per_address"] = json!([32, 11]);
        let row = row(&tables(&[v]), "a ");
        assert_eq!(
            (row[1].as_str(), row.last().unwrap().as_str()),
            ("32+11", "2026-12-26")
        );
    }

    // spec: R-PERF-5
    #[test]
    fn rounds_become_a_median_and_a_range() {
        let t = tables(&[
            result("a", "x", 300, 0),
            result("b", "x", 50, 0),
            result("a", "x", 100, 0),
            result("a", "x", 120, 0),
        ]);
        assert!(
            t.contains("w1: 32 connections x 64 in flight, 128B values, 100 records, 10 s"),
            "{t}"
        );
        assert_eq!(row(&t, "a ")[..4], ["3", "-", "120", "100-300"]);
        assert_eq!(row(&t, "b ")[..4], ["1", "-", "50", "-"]);
    }

    // spec: R-PERF-5
    #[test]
    fn a_round_with_too_many_failures_marks_the_result() {
        // Of 1,000 requests a round, 1 and then 2 fail.
        let t = tables(&[result("a", "x", 100, 1), result("b", "x", 100, 2)]);
        assert_eq!(failed(&t, "a "), "0.100%");
        assert_eq!(failed(&t, "b "), "!");
        // No request served, and none failed.
        let t = tables(&[result("a", "x", 0, 0)]);
        assert_eq!(failed(&t, "a "), "!");
    }

    // spec: R-PERF-5
    #[test]
    fn a_second_table_shows_what_the_nodes_used() {
        let node = |cpu: u64, mib: u64| {
            json!({
                "node": "n", "cpu_us": cpu, "memory_bytes": mib << 20, "cached_bytes": 0,
                "written_bytes": 1u64 << 20, "read_bytes": 0,
            })
        };
        let mut v = result("a", "x", 1000, 0);
        // Two seconds: 3 s of CPU time on one node, 1 s on the other.
        v["usage"] = json!({
            "secs": 2.0, "generator_cpu_us": 1_000_000,
            "nodes": [node(3_000_000, 100), node(1_000_000, 700)],
        });
        let t = tables(&[v, result("b", "x", 1000, 0)]);
        let (_, resources) = t.split_once("resources").unwrap();
        assert_eq!(
            row(resources, "a "),
            [
                "2.00", "1.50", "0.50", "2000", "700", "0.00", "1.02", "0.00", "1.00"
            ]
        );
        // b has none recorded.
        assert!(!resources.contains("  b "), "{t}");
        assert!(!tables(&[result("b", "x", 1, 0)]).contains("resources"));
    }

    #[test]
    fn builds_have_rows_of_their_own() {
        let t = tables(&[result("a", "x", 1, 0), result("a", "y", 2, 0)]);
        assert_eq!(row(&t, "a [1]")[2], "1");
        assert_eq!(row(&t, "a [2]")[2], "2");
        assert!(t.contains("[2]: y"), "{t}");
    }

    #[test]
    fn results_of_the_former_search_are_left_out() {
        let mut old = result("a", "x", 1, 0);
        old["mode"] = json!("rated");
        let t = tables(&[old]);
        assert!(
            !t.contains("w1") && t.contains("Left out: 1 results"),
            "{t}"
        );
    }
}
