//! Rated capacity: the highest rate at which a target's p99 latency stays
//! within a target (`--slo-p99`), and its latency at 80% of that rate, the
//! load at which SPEC R-LAT-1 requires the latency targets to hold.
//!
//! The search starts from the closed loop's throughput, the most the
//! target serves over `--connections`. A rate that passes is doubled until
//! one fails; then the gap between the highest pass and the lowest
//! failure is halved until it is within 10% of the failure. After the
//! closed loop and after each failed step, the target is left idle for as
//! long as that overload lasted: otherwise the next step pays for the
//! background work (flushes, compaction, a backlog of retries) the
//! overload left behind, and the capacity found depends on the order of
//! the steps (E-0198).

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use serde_json::json;

use crate::cli::Config;
use crate::driver;
use crate::report::{self, Sample};
use crate::target::Target;
use crate::workload::Workload;

/// A step passes when its p99 is within the target and at most this share
/// of its requests failed.
pub const MAX_ERROR_RATE: f64 = 0.001;

/// The search stops once the highest pass is within this share of the
/// lowest failure.
const PRECISION: f64 = 0.1;

/// At most this many open-loop steps per workload.
const MAX_STEPS: usize = 10;

/// What the search knows: the highest rate that passed, the lowest that
/// failed.
#[derive(Debug, Default)]
struct Search {
    pass: f64,
    fail: Option<f64>,
}

impl Search {
    /// The next rate to try, or `None` once the answer is precise enough.
    /// `seed` is the closed loop's throughput.
    fn next(&self, seed: f64) -> Option<f64> {
        match self.fail {
            None if self.pass == 0.0 => Some(seed),
            None => Some(self.pass * 2.0),
            Some(f) if f - self.pass <= PRECISION * f => None,
            Some(f) => Some((self.pass + f) / 2.0),
        }
    }

    fn record(&mut self, rate: f64, passed: bool) {
        if passed {
            self.pass = self.pass.max(rate);
        } else {
            self.fail = Some(self.fail.map_or(rate, |f| f.min(rate)));
        }
    }
}

/// Leave the target idle for as long as a step lasted, so that it can
/// finish what an overload left it before the next step.
async fn settle(cfg: &Config) {
    tokio::time::sleep(cfg.warmup + cfg.duration).await;
}

fn passes(s: &Sample, p99_ms: f64) -> bool {
    !s.hist.is_empty() && s.ms(0.99) <= p99_ms && s.error_rate() <= MAX_ERROR_RATE
}

/// Find workload `w`'s rated capacity on `t` and measure the latency at
/// 80% of it. Every step is reported; the last line, mode `rated`, holds
/// the capacity and the latencies at 80%.
pub async fn rated<T: Target>(
    t: &Arc<T>,
    cfg: &Config,
    w: Workload,
    next_id: &Arc<AtomicU64>,
    p99_ms: f64,
) {
    let peak = driver::closed(t, cfg, w, next_id).await;
    report::record(cfg, w, "closed", &peak, json!({}));
    settle(cfg).await;
    let seed = peak.ops_per_s().max(1.0);
    let mut search = Search::default();
    for _ in 0..MAX_STEPS {
        let Some(rate) = search.next(seed) else { break };
        let s = driver::open(t, cfg, w, next_id, rate).await;
        let passed = passes(&s, p99_ms);
        report::record(
            cfg,
            w,
            "slo-step",
            &s,
            json!({ "slo_p99_ms": p99_ms, "passed": passed }),
        );
        search.record(rate, passed);
        if !passed {
            settle(cfg).await;
        }
    }
    if search.pass == 0.0 {
        println!(
            "{:<9} {:<4} rated: no rate tried kept p99 within {p99_ms}ms",
            cfg.target,
            w.name()
        );
        report::append(
            cfg,
            json!({
                "label": cfg.label, "target": cfg.target, "workload": w.name(),
                "batch_size": w.is_batched().then_some(cfg.batch_size),
                "mode": "rated", "slo_p99_ms": p99_ms, "rated_ops_per_s": 0,
            }),
        );
        return;
    }
    let digits = report::rate_digits(w);
    let at = driver::open(t, cfg, w, next_id, search.pass * 0.8).await;
    report::record(
        cfg,
        w,
        "rated",
        &at,
        json!({
            "slo_p99_ms": p99_ms,
            "rated_ops_per_s": report::round(search.pass, digits),
            "rated_is_lower_bound": search.fail.is_none(),
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Search a target that passes up to `capacity`, from `seed`.
    fn search(capacity: f64, seed: f64) -> (Search, usize) {
        let mut s = Search::default();
        let mut steps = 0;
        while let Some(rate) = s.next(seed) {
            assert!(steps < MAX_STEPS, "too many steps: {s:?}");
            s.record(rate, rate <= capacity);
            steps += 1;
        }
        (s, steps)
    }

    // spec: R-PERF-5
    #[test]
    fn finds_a_capacity_below_the_closed_loop_peak() {
        let (s, steps) = search(7_000.0, 10_000.0);
        assert!(
            s.pass <= 7_000.0 && s.pass >= 7_000.0 * (1.0 - PRECISION),
            "{s:?}"
        );
        assert!(steps <= 6, "{steps} steps");
    }

    // spec: R-PERF-5
    #[test]
    fn finds_a_capacity_above_the_closed_loop_peak() {
        // A closed loop with too few clients understates the peak.
        let (s, _) = search(35_000.0, 10_000.0);
        assert!(
            s.pass <= 35_000.0 && s.pass >= 35_000.0 * (1.0 - PRECISION),
            "{s:?}"
        );
    }

    // spec: R-PERF-5
    #[test]
    fn a_target_that_never_passes_rates_zero() {
        let mut s = Search::default();
        for _ in 0..MAX_STEPS {
            let Some(rate) = s.next(1_000.0) else { break };
            s.record(rate, false);
        }
        assert_eq!(s.pass, 0.0);
    }
}
