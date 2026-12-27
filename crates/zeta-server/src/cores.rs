//! Threads that help a replica thread with a large batch of an ordered group
//! (R-PERF-4). All the node's ranges share them.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{JoinHandle, Thread};

use zeta_core::workers::{Piece, Workers};

/// The most cores that work for one range at once: it gains little from more
/// (E-0307).
const WIDTH: usize = 4;

/// How often to look whether the others are done before going to sleep: they
/// mostly are within microseconds.
const SPINS: usize = 200;

/// What one caller wants done.
struct Batch {
    /// Those that nobody has begun.
    pieces: Mutex<Vec<Piece>>,
    /// How many are not done.
    left: AtomicUsize,
    caller: Thread,
}

impl Batch {
    /// Do pieces until all are begun.
    fn help(&self) {
        loop {
            // Invariant: nothing panics while holding this lock.
            let piece = self.pieces.lock().expect("pieces lock poisoned").pop();
            let Some(piece) = piece else { break };
            piece();
            // The caller sees what the piece did once it sees this.
            if self.left.fetch_sub(1, Ordering::AcqRel) == 1 {
                self.caller.unpark();
            }
        }
    }
}

#[derive(Default)]
struct Queue {
    /// At most one for each replica thread.
    batches: VecDeque<Arc<Batch>>,
    stop: bool,
}

#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    more: Condvar,
}

impl Shared {
    fn lend_a_hand(&self) {
        // Invariant: nothing panics while holding this lock.
        let mut q = self.queue.lock().expect("batch queue lock poisoned");
        while !q.stop {
            let Some(b) = q.batches.front().cloned() else {
                q = self.more.wait(q).expect("batch queue lock poisoned");
                continue;
            };
            drop(q);
            b.help();
            q = self.queue.lock().expect("batch queue lock poisoned");
            q.batches.retain(|o| !Arc::ptr_eq(o, &b));
        }
    }
}

pub(crate) struct Cores {
    shared: Arc<Shared>,
    width: usize,
    threads: Vec<JoinHandle<()>>,
}

impl Cores {
    /// Half the cores help, as the network needs the others. `None` on a
    /// machine that is too small for that.
    pub(crate) fn start() -> Option<Cores> {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        (cores >= 4).then(|| Cores::of(cores / 2))
    }

    fn of(threads: usize) -> Cores {
        let shared = Arc::<Shared>::default();
        let start = |i| {
            let shared = shared.clone();
            let run = move || {
                let run = std::panic::AssertUnwindSafe(|| shared.lend_a_hand());
                if std::panic::catch_unwind(run).is_err() {
                    // As on the replica thread itself (R-IMPL-3).
                    std::process::abort();
                }
            };
            let name = format!("zeta-apply-{i}");
            // The callers do without those that do not start.
            let started = std::thread::Builder::new().name(name).spawn(run);
            started
                .inspect_err(
                    |e| tracing::error!(error = %e, "could not start a thread for batches"),
                )
                .ok()
        };
        let threads: Vec<_> = (0..threads).filter_map(start).collect();
        Cores {
            shared: shared.clone(),
            width: (threads.len() + 1).min(WIDTH),
            threads,
        }
    }
}

impl Workers for Cores {
    fn width(&self) -> usize {
        self.width
    }

    /// The caller does whatever no other thread has begun, so one that wakes
    /// late, or is busy with another range, holds nothing up.
    fn run(&self, all: Vec<Piece>) {
        let helpers = all.len().saturating_sub(1);
        let batch = Arc::new(Batch {
            left: AtomicUsize::new(all.len()),
            pieces: Mutex::new(all),
            caller: std::thread::current(),
        });
        // Invariant: as in `lend_a_hand`.
        let mut q = self.shared.queue.lock().expect("batch queue lock poisoned");
        q.batches.push_back(batch.clone());
        drop(q);
        for _ in 0..helpers {
            self.shared.more.notify_one();
        }
        batch.help();
        let mut q = self.shared.queue.lock().expect("batch queue lock poisoned");
        q.batches.retain(|b| !Arc::ptr_eq(b, &batch));
        drop(q);
        let mut spins = 0;
        while batch.left.load(Ordering::Acquire) > 0 {
            if spins < SPINS {
                spins += 1;
                std::hint::spin_loop();
            } else {
                std::thread::park();
            }
        }
    }
}

impl Drop for Cores {
    fn drop(&mut self) {
        if let Ok(mut q) = self.shared.queue.lock() {
            q.stop = true;
        }
        self.shared.more.notify_all();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-PERF-4
    #[test]
    fn all_pieces_are_done_when_it_returns() {
        for threads in [0, 1, 5] {
            let cores = Cores::of(threads);
            std::thread::scope(|s| {
                for _ in 0..3 {
                    s.spawn(|| {
                        for n in 0..2_000 {
                            let done = Arc::new(AtomicUsize::new(0));
                            let piece = |_| {
                                let done = done.clone();
                                let piece: Piece = Box::new(move || {
                                    done.fetch_add(1, Ordering::Relaxed);
                                });
                                piece
                            };
                            cores.run((0..n % 7).map(piece).collect());
                            assert_eq!(done.load(Ordering::Relaxed), n % 7);
                        }
                    });
                }
            });
        }
    }
}
