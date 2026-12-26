//! Offering load: filling the dataset, the closed loop and the open loop.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use zeta_core::rng::SimRng;

use crate::cli::Config;
use crate::report::Sample;
use crate::target::Target;
use crate::workload::{Op, Workload, pick};

/// Errors printed per run; the rest are only counted.
const ERRORS_SHOWN: u64 = 3;

/// The open loop's pacer sleeps until this long before a request is due,
/// then spins: a sleeping thread wakes tens of microseconds late, and
/// tokio's timer about a millisecond late, which would be charged to the
/// target.
const SPIN: Duration = Duration::from_micros(100);

/// Requests the pacer may hand out before the dispatcher takes them.
const PACER_QUEUE: usize = 1024;

/// Insert the `records` records, one per connection at a time.
pub async fn fill<T: Target>(t: &Arc<T>, cfg: &Config) {
    let t0 = Instant::now();
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for client in 0..cfg.connections {
        let (t, next, cfg) = (t.clone(), next.clone(), cfg.clone());
        tasks.push(tokio::spawn(async move {
            let mut rng = SimRng::new(client as u64 + 1000);
            loop {
                let id = next.fetch_add(1, Ordering::Relaxed);
                if id >= cfg.records {
                    break;
                }
                t.run(client, &Op::Insert(id), rng.bytes(cfg.value_size))
                    .await
                    .unwrap_or_else(|e| panic!("loading record {id}: {e}"));
            }
        }));
    }
    for task in tasks {
        task.await.expect("a loading task panicked");
    }
    eprintln!(
        "loaded {} records in {:.1}s",
        cfg.records,
        t0.elapsed().as_secs_f64()
    );
}

/// What one client, or one slot, measured.
struct Tally {
    ok: Histogram<u64>,
    failed: Histogram<u64>,
    /// When its last measured request finished.
    last: Option<Instant>,
}

impl Tally {
    fn new() -> Tally {
        Tally {
            ok: Sample::histogram(),
            failed: Sample::histogram(),
            last: None,
        }
    }

    /// One request's outcome. Failures keep their latency too, so a fast
    /// refusal (R-LAT-2) can be told from a slow one.
    fn add(&mut self, r: Result<(), String>, took: Duration, done: Instant, shown: &AtomicU64) {
        let us = took.as_micros().max(1) as u64;
        // Latencies past the histogram's 60 s are recorded as 60 s.
        match r {
            Ok(()) => self.ok.saturating_record(us),
            Err(e) => {
                if shown.fetch_add(1, Ordering::Relaxed) < ERRORS_SHOWN {
                    eprintln!("error: {e}");
                }
                self.failed.saturating_record(us);
            }
        }
        self.last = self.last.max(Some(done));
    }

    fn merge(&mut self, other: &Tally) {
        self.ok
            .add(&other.ok)
            .expect("histograms with the same bounds add");
        self.failed
            .add(&other.failed)
            .expect("histograms with the same bounds add");
        self.last = self.last.max(other.last);
    }
}

/// The closed loop: each of a connection's `inflight` requests is
/// followed by the next as soon as it is answered. Its throughput is the
/// most the target serves with that many requests out; its latencies leave out the requests a stalled target kept the clients
/// from sending (coordinated omission).
pub async fn closed<T: Target>(
    t: &Arc<T>,
    cfg: &Config,
    w: Workload,
    next_id: &Arc<AtomicU64>,
) -> Sample {
    let measure_from = Instant::now() + cfg.warmup;
    let end = measure_from + cfg.duration;
    let shown = Arc::new(AtomicU64::new(0));
    // One tally per connection, shared by its requests: a tally per
    // request out would take memory in proportion to --inflight.
    let tallies: Arc<Vec<Mutex<Tally>>> = Arc::new(
        (0..cfg.connections)
            .map(|_| Mutex::new(Tally::new()))
            .collect(),
    );
    let mut tasks = Vec::new();
    for i in 0..cfg.connections * cfg.inflight {
        let client = i / cfg.inflight;
        let (t, next_id, cfg, shown, tallies) = (
            t.clone(),
            next_id.clone(),
            cfg.clone(),
            shown.clone(),
            tallies.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let mut rng = SimRng::new(i as u64 * 7919 + w.name().len() as u64);
            while Instant::now() < end {
                let op = pick(w, &mut rng, cfg.records, cfg.batch_size, &next_id);
                let value = value_for(&op, &mut rng, cfg.value_size);
                let sent = Instant::now();
                let r = t.run(client, &op, value).await;
                if sent >= measure_from {
                    let done = Instant::now();
                    tallies[client]
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .add(r, done - sent, done, &shown);
                }
            }
        }));
    }
    for task in tasks {
        task.await.expect("a client task panicked");
    }
    let mut all = Tally::new();
    for tally in tallies.iter() {
        all.merge(&tally.lock().unwrap_or_else(PoisonError::into_inner));
    }
    Sample {
        errors: all.failed.len(),
        hist: all.ok,
        error_hist: all.failed,
        secs: cfg.duration.as_secs_f64(),
        offered: None,
        unsent: 0,
        late_ms: 0.0,
        wait_ms: 0.0,
    }
}

/// A request's slot and permit, given back when the request ends, even
/// by a panic: the slot first, so that a permit never comes back before
/// its slot.
struct Held {
    slot: usize,
    free: Arc<Mutex<Vec<usize>>>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Drop for Held {
    fn drop(&mut self) {
        self.free
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(self.slot);
        self.permit.take();
    }
}

/// How long a fixed-rate run may overrun its measured window, and then
/// how long it waits for the requests still out: a quarter of the
/// measured time, at least a second. A target that falls further behind
/// fails the run instead of stretching it.
fn grace(cfg: &Config) -> Duration {
    (cfg.duration / 4).max(Duration::from_secs(1))
}

/// How long the requests still out after a fixed-rate run's grace period
/// may take to finish before the target is taken to hang.
const SETTLE: Duration = Duration::from_secs(60);

/// The open loop: requests fall due at `rate` per second, evenly spaced,
/// and are sent when due whatever happened to earlier ones. A request's
/// latency counts from when it fell due, so time spent waiting behind a
/// stalled target counts too. At most `inflight` requests per connection
/// are out at once; when all are, the next waits, and its wait counts.
///
/// The run ends at most [`grace`] after its measured window, and waits as
/// long again for the requests still out. Measured requests not sent by
/// then, or not answered, count as failures (`unsent`).
pub async fn open<T: Target>(
    t: &Arc<T>,
    cfg: &Config,
    w: Workload,
    next_id: &Arc<AtomicU64>,
    rate: f64,
) -> Sample {
    assert!(rate > 0.0 && rate.is_finite(), "a rate is positive");
    // Slot `i` runs its requests on connection `i / inflight`.
    let slots = cfg.connections * cfg.inflight;
    // A moment for the pacer thread to start before the first request.
    let start = Instant::now() + Duration::from_millis(10);
    let measure_from = start + cfg.warmup;
    let end = measure_from + cfg.duration;
    let deadline = end + grace(cfg);
    // Request k falls due at start + k / rate; k counts from 0.
    let due_at = move |k: u64| start + Duration::from_secs_f64(k as f64 / rate);
    let first_after = |offset: Duration| (offset.as_secs_f64() * rate).ceil() as u64;
    let (measured_from_k, end_k) = (
        first_after(cfg.warmup),
        first_after(cfg.warmup + cfg.duration),
    );

    // The pacer, a thread of its own so that requests leave on time.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<u64>(PACER_QUEUE);
    let pacer = std::thread::spawn(move || {
        for k in 0..end_k {
            let due = due_at(k);
            let now = Instant::now();
            if due > now + SPIN {
                std::thread::sleep(due - now - SPIN);
            }
            while Instant::now() < due {
                std::hint::spin_loop();
            }
            if tx.blocking_send(k).is_err() {
                // The dispatcher stopped: the run hit its deadline.
                break;
            }
        }
    });

    let permits = Arc::new(Semaphore::new(slots));
    // The slots not in use.
    let free = Arc::new(Mutex::new((0..slots).rev().collect::<Vec<_>>()));
    // One tally per connection, shared by its slots: a tally per slot
    // would take memory in proportion to --inflight.
    let tallies: Arc<Vec<Mutex<Tally>>> = Arc::new(
        (0..cfg.connections)
            .map(|_| Mutex::new(Tally::new()))
            .collect(),
    );
    let shown = Arc::new(AtomicU64::new(0));
    let mut rng = SimRng::new(rate.to_bits() ^ w.name().len() as u64);
    let (mut late, mut wait) = (Duration::ZERO, Duration::ZERO);
    // The first request not yet sent.
    let mut next = 0u64;
    loop {
        let k = match tokio::time::timeout_at(deadline.into(), rx.recv()).await {
            Ok(Some(k)) => k,
            // The pacer handed out every request, or the run hit its deadline.
            Ok(None) | Err(_) => break,
        };
        let due = due_at(k);
        let handed = Instant::now();
        let Ok(permit) =
            tokio::time::timeout_at(deadline.into(), permits.clone().acquire_owned()).await
        else {
            break;
        };
        let permit = permit.expect("the semaphore is never closed");
        next = k + 1;
        let measured = k >= measured_from_k;
        if measured {
            // How late the pacer was, and how long a free slot took.
            late = late.max(handed.saturating_duration_since(due));
            wait = wait.max(handed.elapsed());
        }
        // Invariant: a permit is held for every slot taken, so a permit
        // guarantees a free slot.
        let slot = free
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .expect("a free slot");
        let held = Held {
            slot,
            free: free.clone(),
            permit: Some(permit),
        };
        let op = pick(w, &mut rng, cfg.records, cfg.batch_size, next_id);
        let value = value_for(&op, &mut rng, cfg.value_size);
        let (t, tallies, shown) = (t.clone(), tallies.clone(), shown.clone());
        let client = slot / cfg.inflight;
        tokio::spawn(async move {
            let r = t.run(client, &op, value).await;
            if measured {
                let done = Instant::now();
                tallies[client]
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .add(r, done - due, done, &shown);
            }
            drop(held);
        });
    }
    // Stop the pacer, if it is still handing out requests.
    drop(rx);
    pacer.join().expect("the pacer thread panicked");
    let unsent = end_k.saturating_sub(next.max(measured_from_k));
    // Wait for the requests still out, as long again.
    let drained = tokio::time::timeout_at(
        (deadline + grace(cfg)).into(),
        permits.acquire_many(slots as u32),
    )
    .await;
    let unanswered = match drained {
        Ok(_) => 0,
        // Any request still out has fallen due long before; whether it
        // was measured is not known, so it counts as a measured failure.
        Err(_) => (slots - permits.available_permits()) as u64,
    };
    let mut all = Tally::new();
    for tally in tallies.iter() {
        all.merge(&tally.lock().unwrap_or_else(PoisonError::into_inner));
    }
    // Throughput over the time the measured requests actually took: a
    // target slower than the rate finishes them after the window.
    let secs = all.last.map_or(0.0, |last| {
        last.saturating_duration_since(measure_from).as_secs_f64()
    });
    // The requests still out are counted already; let them finish, unseen,
    // before the next run or a check of the data starts beside them.
    if unanswered > 0
        && tokio::time::timeout(SETTLE, permits.acquire_many(slots as u32))
            .await
            .is_err()
    {
        eprintln!(
            "{} requests still unanswered {} s after the run: the target hangs",
            slots - permits.available_permits(),
            SETTLE.as_secs()
        );
        std::process::exit(1);
    }
    Sample {
        errors: all.failed.len() + unsent + unanswered,
        hist: all.ok,
        error_hist: all.failed,
        secs: secs.max(cfg.duration.as_secs_f64()),
        offered: Some(rate),
        unsent: unsent + unanswered,
        late_ms: late.as_secs_f64() * 1000.0,
        wait_ms: wait.as_secs_f64() * 1000.0,
    }
}

/// The values `op` writes, `size` bytes each, one after another.
fn value_for(op: &Op, rng: &mut SimRng, size: usize) -> Vec<u8> {
    match op.values() {
        0 => Vec::new(),
        n => rng.bytes(n * size),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli;

    /// A target that answers after `delay`, and holds every request that
    /// arrives before `stalled_until` until then.
    struct Fake {
        delay: Duration,
        stalled_until: Option<Instant>,
    }

    impl Target for Fake {
        async fn setup(_: &Config) {}

        async fn open(_: &Config) -> Self {
            unreachable!("tests build the fake directly")
        }

        async fn run(&self, _: usize, _: &Op, _: Vec<u8>) -> Result<(), String> {
            if let Some(until) = self.stalled_until {
                tokio::time::sleep_until(until.into()).await;
            }
            tokio::time::sleep(self.delay).await;
            Ok(())
        }

        async fn open_shop(&self) {}

        async fn shop(&self) -> crate::target::Shop {
            crate::target::Shop::default()
        }
    }

    fn config(flags: &str) -> Config {
        let args: Vec<String> = format!("--target zeta --warmup 0 {flags}")
            .split_whitespace()
            .map(str::to_string)
            .collect();
        cli::parse(&args).unwrap()
    }

    async fn at_rate(fake: Fake, flags: &str, rate: f64) -> (Sample, Duration) {
        let t0 = Instant::now();
        let s = open(
            &Arc::new(fake),
            &config(flags),
            Workload::W1,
            &Arc::new(AtomicU64::new(0)),
            rate,
        )
        .await;
        (s, t0.elapsed())
    }

    /// At a rate the target keeps up with, every request is answered and
    /// the throughput is the rate.
    // spec: R-PERF-5
    #[tokio::test(flavor = "multi_thread")]
    async fn a_target_that_keeps_up_serves_the_rate() {
        let fake = Fake {
            delay: Duration::ZERO,
            stalled_until: None,
        };
        let (s, _) = at_rate(fake, "--duration 2", 500.0).await;
        assert_eq!(s.errors, 0);
        assert!(
            (s.ops_per_s() - 500.0).abs() < 25.0,
            "{} ops/s",
            s.ops_per_s()
        );
        assert!(s.ms(0.5) < 5.0, "p50 {} ms", s.ms(0.5));
    }

    /// A stall shows in the tail: the requests that fell due during it
    /// count the time they waited, though the clients could not send
    /// them (coordinated omission).
    // spec: R-PERF-5
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stall_counts_for_every_request_due_during_it() {
        let fake = Fake {
            delay: Duration::ZERO,
            stalled_until: Some(Instant::now() + Duration::from_millis(300)),
        };
        let (s, _) = at_rate(fake, "--duration 2", 500.0).await;
        assert_eq!(s.errors, 0);
        // About 150 of the 1,000 requests fell due during the stall, so
        // more than 1% waited over 100 ms.
        assert!(s.ms(0.99) >= 100.0, "p99 {} ms", s.ms(0.99));
    }

    /// A target far slower than the rate fails the run within its time
    /// limit instead of stretching it.
    // spec: R-PERF-5
    #[tokio::test(flavor = "multi_thread")]
    async fn an_overloaded_run_ends_on_time_and_fails() {
        // 4 slots of 50 ms: 80 requests per second at most.
        let fake = Fake {
            delay: Duration::from_millis(50),
            stalled_until: None,
        };
        let (s, took) = at_rate(fake, "--duration 1 --connections 4", 1_000.0).await;
        assert!(took < Duration::from_secs(4), "took {took:?}");
        assert!(s.unsent > 500, "{} unsent", s.unsent);
        assert!(s.error_rate() > 0.5, "error rate {}", s.error_rate());
    }

    /// Requests in flight per connection multiply the requests out: the
    /// same 4 connections of 50 ms with 64 out on each keep up with a
    /// rate that 4 with one out each could not.
    // spec: R-PERF-5
    #[tokio::test(flavor = "multi_thread")]
    async fn requests_in_flight_multiply_the_connections() {
        let fake = Fake {
            delay: Duration::from_millis(50),
            stalled_until: None,
        };
        let (s, _) = at_rate(fake, "--duration 1 --connections 4 --inflight 64", 1_000.0).await;
        assert_eq!(s.errors, 0);
        assert!(s.ms(0.99) < 100.0, "p99 {} ms", s.ms(0.99));
    }

    /// The closed loop keeps connections × in-flight requests out: 4 × 8
    /// requests of 50 ms serve about 640 a second.
    // spec: R-PERF-5
    #[tokio::test(flavor = "multi_thread")]
    async fn the_closed_loop_keeps_every_request_in_flight_out() {
        let fake = Fake {
            delay: Duration::from_millis(50),
            stalled_until: None,
        };
        let s = closed(
            &Arc::new(fake),
            &config("--duration 1 --connections 4 --inflight 8"),
            Workload::W1,
            &Arc::new(AtomicU64::new(0)),
        )
        .await;
        assert!(
            (500.0..700.0).contains(&s.ops_per_s()),
            "{} ops/s",
            s.ops_per_s()
        );
    }
}
