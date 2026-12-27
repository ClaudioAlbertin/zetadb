//! Several cores for the work of one range (R-PERF-4). This crate starts no
//! threads (R-EXEC-3): whoever opens the engine says what runs the pieces,
//! and a simulation runs them in any order.

use std::sync::{Arc, Mutex};

/// A piece of work, which waits for no other.
pub type Piece = Box<dyn FnOnce() + Send>;

pub trait Workers: Send + Sync {
    /// The most pieces that run at once.
    fn width(&self) -> usize;
    /// How many transactions make a piece worth handing over.
    fn least(&self) -> usize {
        16
    }
    /// Run all of these, at once or in any order, and return when they are
    /// done.
    fn run(&self, all: Vec<Piece>);
}

/// The caller's own core.
pub struct Caller;

impl Workers for Caller {
    fn width(&self) -> usize {
        1
    }

    fn run(&self, all: Vec<Piece>) {
        for piece in all {
            piece();
        }
    }
}

/// What each of these returns, in order.
pub(crate) fn each<T: Send + 'static>(
    workers: &dyn Workers,
    all: Vec<impl FnOnce() -> T + Send + 'static>,
) -> Vec<T> {
    if all.len() < 2 {
        return all.into_iter().map(|f| f()).collect();
    }
    let out: Arc<Vec<Mutex<Option<T>>>> = Arc::new(all.iter().map(|_| Mutex::new(None)).collect());
    let pieces = all.into_iter().enumerate().map(|(i, f)| {
        let out = out.clone();
        let piece: Piece = Box::new(move || {
            let t = f();
            // Invariant: nothing panics while holding this lock.
            *out[i].lock().expect("result lock poisoned") = Some(t);
        });
        piece
    });
    workers.run(pieces.collect());
    let take = |o: &Mutex<Option<T>>| {
        // Invariants: as above, and `run` returns once all are done.
        let t = o.lock().expect("result lock poisoned").take();
        t.expect("it has run")
    };
    out.iter().map(take).collect()
}
