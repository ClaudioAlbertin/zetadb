//! The log-writer thread (E-0048): makes the Raft log's writes durable
//! while the replica thread goes on. Whatever queues up during one fsync
//! shares the next one.

use std::io;
use std::sync::mpsc as smpsc;
use std::sync::{Arc, Condvar, Mutex};

use zeta_replica::log::{LogJob, LogWriter};

/// Jobs waiting for the thread. A full queue blocks the replica thread:
/// it cannot get further ahead of the disk than this.
const QUEUE: usize = 1024;
/// At most this many jobs share one fsync.
const MAX_BATCH: usize = 256;

pub struct ThreadWriter {
    tx: smpsc::SyncSender<LogJob>,
    shared: Arc<Shared>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    cv: Condvar,
}

#[derive(Default)]
struct State {
    submitted: u64,
    done: u64,
    failed: Option<String>,
}

impl ThreadWriter {
    /// Start the thread. `wake` is called after each batch is durable.
    pub fn spawn(wake: impl Fn() + Send + 'static) -> io::Result<Arc<ThreadWriter>> {
        let (tx, rx) = smpsc::sync_channel::<LogJob>(QUEUE);
        let shared = Arc::new(Shared::default());
        let s = shared.clone();
        std::thread::Builder::new()
            .name("zeta-log".into())
            .spawn(move || run(rx, &s, wake))?;
        Ok(Arc::new(ThreadWriter { tx, shared }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.shared.state.lock().expect("log writer lock poisoned")
    }
}

fn run(rx: smpsc::Receiver<LogJob>, shared: &Shared, wake: impl Fn()) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    while let Ok(first) = rx.recv() {
        batch.push(first);
        while batch.len() < MAX_BATCH {
            match rx.try_recv() {
                Ok(j) => batch.push(j),
                Err(_) => break,
            }
        }
        let result = write_batch(&batch);
        let last = batch.last().map_or(0, |j| j.number);
        batch.clear();
        {
            let mut st = shared.state.lock().expect("log writer lock poisoned");
            match result {
                Ok(()) => st.done = last,
                Err(e) => st.failed = Some(e.to_string()),
            }
        }
        shared.cv.notify_all();
        wake();
    }
}

/// Write every job, then sync each file once (jobs are in order, and a
/// new segment is started only once the previous one is durable).
fn write_batch(batch: &[LogJob]) -> io::Result<()> {
    for j in batch {
        j.write()?;
    }
    for (i, j) in batch.iter().enumerate() {
        let next_differs = batch
            .get(i + 1)
            .is_none_or(|n| !Arc::ptr_eq(&n.file.0, &j.file.0));
        if next_differs {
            j.file.sync_data()?;
        }
    }
    Ok(())
}

impl LogWriter for ThreadWriter {
    fn submit(&self, job: LogJob) -> io::Result<()> {
        {
            let mut st = self.lock();
            if let Some(e) = &st.failed {
                return Err(io::Error::other(e.clone()));
            }
            st.submitted = job.number;
        }
        self.tx
            .send(job)
            .map_err(|_| io::Error::other("the log writer stopped"))
    }

    fn wait_all(&self) -> io::Result<()> {
        let mut st = self.lock();
        while st.done < st.submitted && st.failed.is_none() {
            st = self.shared.cv.wait(st).expect("log writer lock poisoned");
        }
        match &st.failed {
            Some(e) => Err(io::Error::other(e.clone())),
            None => Ok(()),
        }
    }

    fn completed(&self) -> io::Result<u64> {
        let st = self.lock();
        match &st.failed {
            Some(e) => Err(io::Error::other(e.clone())),
            None => Ok(st.done),
        }
    }
}
