//! The log-writer thread (E-0048): makes the Raft log's writes durable
//! while the replica thread goes on. Whatever queues up during one fsync
//! shares the next one.
//!
//! With `Ack::Memory` (E-0185) a second thread does the
//! fsyncs: the writer reports each batch as written as soon as it is in
//! the page cache, and the syncer makes everything written so far durable,
//! one fsync after another. The writer stays at most [`MAX_UNSYNCED`] jobs
//! ahead of the disk.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc as smpsc;
use std::sync::{Arc, Condvar, Mutex};

use zeta_core::vfs::VfsFile;
use zeta_replica::log::{LogJob, LogWriter};

/// Jobs waiting for the thread. A full queue blocks the replica thread:
/// it cannot get further ahead of the disk than this.
const QUEUE: usize = 1024;
/// At most this many jobs share one fsync.
const MAX_BATCH: usize = 256;
/// How long a peak of the log's lag counts for write pacing: the pacer's
/// adjustment period.
const PEAK_WINDOW: std::time::Duration = std::time::Duration::from_millis(100);
/// With a separate syncer, the most jobs written but not yet durable: the
/// bound on what a machine's power loss can take from this node's log.
const MAX_UNSYNCED: u64 = 1024;

pub struct ThreadWriter {
    tx: Option<smpsc::SyncSender<LogJob>>,
    shared: Arc<Shared>,
    threads: Vec<std::thread::JoinHandle<()>>,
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
    /// Written to the file, durable or not.
    written: u64,
    done: u64,
    failed: Option<String>,
    /// With a syncer: the files written since its last fsync, each with
    /// the last job written to it, in order. At most one per segment.
    to_sync: Vec<(u64, VfsFile)>,
    /// With a syncer: the highest lag seen in the current and the last
    /// [`PEAK_WINDOW`], so that pacing sees a steady figure rather than
    /// the sawtooth each fsync makes.
    peak: [u64; 2],
    peak_since: Option<std::time::Instant>,
}

impl State {
    /// Fold `lag` into the windowed peak, moving to a new window once the
    /// current one has lasted [`PEAK_WINDOW`].
    fn note_peak(&mut self, lag: u64) {
        let now = std::time::Instant::now();
        match self.peak_since {
            Some(t) if now.duration_since(t) < PEAK_WINDOW => {}
            Some(t) if now.duration_since(t) < 2 * PEAK_WINDOW => {
                self.peak = [self.peak[1], 0];
                self.peak_since = Some(now);
            }
            _ => {
                self.peak = [0, 0];
                self.peak_since = Some(now);
            }
        }
        self.peak[1] = self.peak[1].max(lag);
    }
}

impl ThreadWriter {
    /// Jobs written but not yet durable: how far the disk lags.
    pub fn unsynced(&self) -> u64 {
        let st = self.lock();
        st.written.saturating_sub(st.done)
    }

    /// Start the thread. `wake` is called after each batch is durable,
    /// and, with `sync_apart`, also after each is written: a second thread
    /// then does the fsyncs.
    pub fn spawn(
        sync_apart: bool,
        wake: impl Fn() + Send + Sync + 'static,
    ) -> io::Result<Arc<ThreadWriter>> {
        let (tx, rx) = smpsc::sync_channel::<LogJob>(QUEUE);
        let shared = Arc::new(Shared::default());
        let wake = Arc::new(wake);
        let fatal = |f: Box<dyn FnOnce() + Send>| {
            move || {
                let r = std::panic::AssertUnwindSafe(f);
                if std::panic::catch_unwind(r).is_err() {
                    // The log's durability is unknown: fatal (R-IMPL-3).
                    std::process::abort();
                }
            }
        };
        let mut threads = Vec::with_capacity(2);
        let (s, w) = (shared.clone(), wake.clone());
        let write: Box<dyn FnOnce() + Send> = if sync_apart {
            Box::new(move || write_only(rx, &s, &*w))
        } else {
            Box::new(move || run(rx, &s, &*w))
        };
        threads.push(
            std::thread::Builder::new()
                .name("zeta-log".into())
                .spawn(fatal(write))?,
        );
        if sync_apart {
            let (s, w) = (shared.clone(), wake);
            threads.push(
                std::thread::Builder::new()
                    .name("zeta-log-sync".into())
                    .spawn(fatal(Box::new(move || sync_only(&s, &*w))))?,
            );
        }
        Ok(Arc::new(ThreadWriter {
            tx: Some(tx),
            shared,
            threads,
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.shared.state.lock().expect("log writer lock poisoned")
    }
}

fn run(rx: smpsc::Receiver<LogJob>, shared: &Shared, wake: &dyn Fn()) {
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
                Ok(()) => (st.written, st.done) = (last, last),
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

/// With a syncer: write each batch and report it written, staying at
/// most [`MAX_UNSYNCED`] jobs ahead of the fsyncs.
fn write_only(rx: smpsc::Receiver<LogJob>, shared: &Shared, wake: &dyn Fn()) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    while let Ok(first) = rx.recv() {
        let room = {
            let mut st = shared.state.lock().expect("log writer lock poisoned");
            while st.written >= st.done + MAX_UNSYNCED
                && st.failed.is_none()
                && !shared.stop.load(Ordering::Acquire)
            {
                st = shared.cv.wait(st).expect("log writer lock poisoned");
            }
            if st.failed.is_some() || shared.stop.load(Ordering::Acquire) {
                return;
            }
            (st.done + MAX_UNSYNCED - st.written) as usize
        };
        batch.push(first);
        while batch.len() < MAX_BATCH.min(room) {
            match rx.try_recv() {
                Ok(j) => batch.push(j),
                Err(_) => break,
            }
        }
        let result = batch.iter().try_for_each(|j| j.write());
        {
            let mut st = shared.state.lock().expect("log writer lock poisoned");
            match result {
                Ok(()) => {
                    for j in &batch {
                        match st.to_sync.last_mut() {
                            Some((n, f)) if Arc::ptr_eq(&f.0, &j.file.0) => *n = j.number,
                            _ => st.to_sync.push((j.number, j.file.clone())),
                        }
                    }
                    st.written = batch.last().map_or(st.written, |j| j.number);
                    let lag = st.written.saturating_sub(st.done);
                    st.note_peak(lag);
                }
                Err(e) => st.failed = Some(e.to_string()),
            }
        }
        batch.clear();
        shared.cv.notify_all();
        wake();
    }
}

/// With a syncer: fsync whatever has been written, one fsync after
/// another, until stopped.
fn sync_only(shared: &Shared, wake: &dyn Fn()) {
    loop {
        let files = {
            let mut st = shared.state.lock().expect("log writer lock poisoned");
            while st.to_sync.is_empty()
                && st.failed.is_none()
                && !shared.stop.load(Ordering::Acquire)
            {
                st = shared.cv.wait(st).expect("log writer lock poisoned");
            }
            if st.failed.is_some() || shared.stop.load(Ordering::Acquire) {
                return;
            }
            std::mem::take(&mut st.to_sync)
        };
        let mut result = Ok(());
        let mut last = 0;
        for (n, f) in &files {
            result = f.sync_data();
            if result.is_err() {
                break;
            }
            last = *n;
        }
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

    fn lag(&self) -> (u64, u64) {
        if self.threads.len() > 1 {
            let mut st = self.lock();
            let now = st.written.saturating_sub(st.done);
            st.note_peak(now);
            (st.peak[0].max(st.peak[1]), MAX_UNSYNCED)
        } else {
            (0, 0)
        }
    }

    fn written(&self) -> io::Result<u64> {
        let st = self.lock();
        match &st.failed {
            Some(e) => Err(io::Error::other(e.clone())),
            None => Ok(st.written),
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
        {
            // Hold the lock, so a thread about to wait sees the stop.
            let _st = self.lock();
            self.shared.cv.notify_all();
        }
        for t in self.threads.drain(..) {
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
        let w = ThreadWriter::spawn(false, || {}).unwrap();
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

    // spec: R-STOR-3 (E-0185)
    #[test]
    fn a_syncer_apart_reports_writes_then_makes_them_durable() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        vfs.sync_dir().unwrap();
        let w = ThreadWriter::spawn(true, || {}).unwrap();
        for i in 0..100u64 {
            w.submit(job(&file, i + 1, i * 4, &(i as u32).to_le_bytes()))
                .unwrap();
            assert!(w.written().unwrap() >= w.completed().unwrap());
        }
        w.wait_all().unwrap();
        assert_eq!(w.completed().unwrap(), 100);
        assert_eq!(w.written().unwrap(), 100);
        // Its lag, debt for write pacing (R-LAT-4), is held at its recent
        // peak, and gone once synced for two windows.
        assert!(w.lag().0 <= MAX_UNSYNCED);
        std::thread::sleep(2 * PEAK_WINDOW);
        assert_eq!(w.lag(), (0, MAX_UNSYNCED));
        assert_eq!(ThreadWriter::spawn(false, || {}).unwrap().lag(), (0, 0));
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
        drop(w);
    }

    #[test]
    fn a_failure_stops_everything_after_it() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        let w = ThreadWriter::spawn(false, || {}).unwrap();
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
        let w = ThreadWriter::spawn(false, || {}).unwrap();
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
