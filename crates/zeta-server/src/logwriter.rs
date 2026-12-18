//! The log-writer thread (E-0048): makes the Raft log's writes durable
//! while the replica thread goes on. Whatever queues up during one fsync
//! shares the next one.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc as smpsc;
use std::sync::{Arc, Condvar, Mutex};

use zeta_replica::log::{LogJob, LogWriter};

/// Jobs waiting for the thread. A full queue blocks the replica thread:
/// it cannot get further ahead of the disk than this.
const QUEUE: usize = 1024;
/// At most this many jobs share one fsync.
const MAX_BATCH: usize = 256;

pub struct ThreadWriter {
    tx: Option<smpsc::SyncSender<LogJob>>,
    shared: Arc<Shared>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    cv: Condvar,
    /// Set when the writer is dropped: queued jobs are abandoned, as in a
    /// crash (nothing waits for them any more).
    stop: AtomicBool,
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
        let thread = std::thread::Builder::new()
            .name("zeta-log".into())
            .spawn(move || {
                let r = std::panic::AssertUnwindSafe(|| run(rx, &s, wake));
                if std::panic::catch_unwind(r).is_err() {
                    // The log's durability is unknown: fatal (R-IMPL-3).
                    std::process::abort();
                }
            })?;
        Ok(Arc::new(ThreadWriter {
            tx: Some(tx),
            shared,
            thread: Some(thread),
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.shared.state.lock().expect("log writer lock poisoned")
    }
}

fn run(rx: smpsc::Receiver<LogJob>, shared: &Shared, wake: impl Fn()) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    while let Ok(first) = rx.recv() {
        if shared.stop.load(Ordering::Acquire) {
            return;
        }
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
        let failed = result.is_err();
        {
            let mut st = shared.state.lock().expect("log writer lock poisoned");
            match result {
                Ok(()) => st.done = last,
                Err(e) => st.failed = Some(e.to_string()),
            }
        }
        shared.cv.notify_all();
        wake();
        if failed {
            // Nothing after a failed write may land: the log is unusable.
            return;
        }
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
        let stopped = || io::Error::other("the log writer stopped");
        self.tx
            .as_ref()
            .ok_or_else(stopped)?
            .send(job)
            .map_err(|_| stopped())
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

impl Drop for ThreadWriter {
    /// Abandon queued jobs and wait for the thread, so that nothing is
    /// written after the replica that owns the log is gone (a reopened log
    /// must not see late writes).
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::Release);
        self.tx = None;
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::vfs::{SimVfs, Vfs};

    fn job(file: &zeta_core::vfs::VfsFile, number: u64, offset: u64, data: &[u8]) -> LogJob {
        LogJob {
            number,
            file: file.clone(),
            offset,
            data: data.to_vec(),
            zeros: 0,
        }
    }

    #[test]
    fn jobs_become_durable_in_order() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        vfs.sync_dir().unwrap();
        let w = ThreadWriter::spawn(|| {}).unwrap();
        for i in 0..100u64 {
            w.submit(job(&file, i + 1, i * 4, &(i as u32).to_le_bytes()))
                .unwrap();
        }
        w.wait_all().unwrap();
        assert_eq!(w.completed().unwrap(), 100);
        // Everything is durable: a crash keeps it all.
        let file = vfs
            .crash(&mut zeta_core::rng::SimRng::new(1))
            .open("log")
            .unwrap();
        let mut buf = vec![0; 400];
        file.read(0, &mut buf).unwrap();
        for i in 0..100u32 {
            let at = i as usize * 4;
            assert_eq!(u32::from_le_bytes(buf[at..at + 4].try_into().unwrap()), i);
        }
    }

    #[test]
    fn a_failure_stops_everything_after_it() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        let w = ThreadWriter::spawn(|| {}).unwrap();
        w.submit(job(&file, 1, 0, b"ok")).unwrap();
        w.wait_all().unwrap();
        vfs.arm_failure(0);
        w.submit(job(&file, 2, 2, b"no")).unwrap();
        assert!(w.wait_all().is_err());
        assert!(w.completed().is_err());
        assert!(w.submit(job(&file, 3, 4, b"no")).is_err());
    }

    #[test]
    fn dropping_the_writer_joins_its_thread() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        let w = ThreadWriter::spawn(|| {}).unwrap();
        for i in 0..50u64 {
            w.submit(job(&file, i + 1, i, b"x")).unwrap();
        }
        drop(w);
        // Nothing writes after the drop: the length no longer changes.
        let len = file.len().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(file.len().unwrap(), len);
    }
}
