//! Results: a line on stdout per run, one JSON object per line in
//! `--out`, and `zeta-bench report`, which turns results files into
//! tables.

use std::collections::BTreeMap;
use std::io::Write;

use hdrhistogram::Histogram;
use serde_json::{Value, json};

use crate::cli::Config;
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

    /// The share of requests that failed.
    pub fn error_rate(&self) -> f64 {
        let all = self.hist.len() + self.errors;
        if all == 0 {
            0.0
        } else {
            self.errors as f64 / all as f64
        }
    }
}

/// Print a run and append it to `--out`. `mode` says what kind of run it
/// was (closed, rate, slo-step, rated); `extra` adds fields.
pub fn record(cfg: &Config, w: Workload, mode: &str, s: &Sample, extra: Value) {
    let digits = rate_digits(w) as usize;
    let offered = s
        .offered
        .map(|r| format!(" of {r:.digits$}"))
        .unwrap_or_default();
    println!(
        "{:<9} {:<4} {:<8} {:>9.digits$}{offered} ops/s  p50 {:>7.2}ms  p99 {:>7.2}ms  p99.9 {:>7.2}ms  max {:>7.2}ms  errors {}{}",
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
    let mut line = json!({
        "label": cfg.label,
        "target": cfg.target,
        "workload": w.name(),
        "mode": mode,
        "connections": cfg.connections,
        "inflight": cfg.inflight,
        "value_size": cfg.value_size,
        "batch_size": w.is_batched().then_some(cfg.batch_size),
        "records": cfg.records,
        "duration_s": s.secs,
        "ops_per_s": round(s.ops_per_s(), rate_digits(w)),
        "offered_ops_per_s": s.offered.map(|r| round(r, rate_digits(w))),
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
    });
    if let (Value::Object(line), Value::Object(extra)) = (&mut line, extra) {
        line.extend(extra);
    }
    append(cfg, line);
}

/// Append one JSON object to `--out`, if given, with the `--build` it
/// belongs to.
pub fn append(cfg: &Config, mut line: Value) {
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

/// The decimals a rate of `w` is shown with: a request of many writes is
/// slow enough for its rate to need one.
pub fn rate_digits(w: Workload) -> i32 {
    if w.is_batched() { 1 } else { 0 }
}

pub fn round(x: f64, digits: i32) -> f64 {
    let m = 10f64.powi(digits);
    (x * m).round() / m
}

/// A byte count as the value-size column shows it: 128B, 1KiB, 16KiB.
fn bytes(n: u64) -> String {
    match n {
        n if n >= 1024 && n.is_multiple_of(1024) => format!("{}KiB", n / 1024),
        n => format!("{n}B"),
    }
}

/// `zeta-bench report FILE...`: one table per workload, one row per setup
/// and mode. Search steps are left out; a `rated` row shows the rated
/// capacity and the latency at 80% of it.
pub fn summarize(files: &[String]) -> Result<(), String> {
    if files.is_empty() {
        return Err("report needs at least one results file".into());
    }
    let mut by_workload: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for f in files {
        let text = std::fs::read_to_string(f).map_err(|e| format!("{f}: {e}"))?;
        for (i, l) in text
            .lines()
            .enumerate()
            .filter(|(_, l)| !l.trim().is_empty())
        {
            let v: Value = serde_json::from_str(l).map_err(|e| format!("{f}:{}: {e}", i + 1))?;
            if v["mode"] == "slo-step" {
                continue;
            }
            let w = v["workload"].as_str().unwrap_or("?").to_string();
            by_workload.entry(w).or_default().push(v);
        }
    }
    let num = |v: &Value, k: &str| v[k].as_f64().map_or("-".to_string(), |x| format!("{x}"));
    for (w, rows) in by_workload {
        println!("\n{w}");
        println!(
            "  {:<28} {:>6} {:<7} {:>10} {:>9} {:>9} {:>9} {:>7}",
            "setup", "value", "mode", "ops/s", "p50 ms", "p99 ms", "p99.9 ms", "errors"
        );
        for v in rows {
            let setup = match v["label"].as_str() {
                Some(l) if !l.is_empty() => l.to_string(),
                _ => v["target"].as_str().unwrap_or("?").to_string(),
            };
            // W3b and W3s: the writes per request, which ops/s counts.
            let setup = match v["batch_size"].as_u64() {
                Some(n) => format!("{setup} x{n}"),
                None => setup,
            };
            let mode = v["mode"].as_str().unwrap_or("closed");
            let ops = if mode == "rated" {
                num(&v, "rated_ops_per_s")
            } else {
                num(&v, "ops_per_s")
            };
            // Results from before value sizes were recorded used 1 KiB.
            let value = bytes(v["value_size"].as_u64().unwrap_or(1024));
            println!(
                "  {:<28} {:>6} {:<7} {:>10} {:>9} {:>9} {:>9} {:>7}",
                setup,
                value,
                mode,
                ops,
                num(&v, "p50_ms"),
                num(&v, "p99_ms"),
                num(&v, "p999_ms"),
                num(&v, "errors"),
            );
        }
    }
    println!("\nrated: ops/s is the rated capacity; the latencies are at 80% of it.");
    Ok(())
}

#[cfg(test)]
mod tests {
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
        record(&cfg, Workload::W1, "closed", &sample, json!({}));
        append(&cfg, json!({ "mode": "rated" }));
        let cfg = crate::cli::parse(&args(&[])).unwrap();
        record(&cfg, Workload::W1, "closed", &sample, json!({}));

        let text = std::fs::read_to_string(&out).unwrap();
        std::fs::remove_file(&out).unwrap();
        let builds: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap()["build"].clone())
            .collect();
        assert_eq!(builds, [json!("a b"), json!("a b"), Value::Null]);
    }
}
