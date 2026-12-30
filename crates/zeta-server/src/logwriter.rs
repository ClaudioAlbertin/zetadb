//! The log-writer thread (E-0048): makes the Raft log's writes durable
//! while the replica thread goes on. Whatever queues up during one fsync
//! shares the next one.
//!
//! With `Ack::Memory` (E-0185, E-0189) a job counts for acknowledgements
//! as soon as it is submitted, while it is only in this process's memory.
//! The thread still writes and fsyncs it as soon as it can; the queue's
//! bound, [`QUEUE`], bounds how far the disk can fall behind.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc as smpsc;
use std::sync::{Arc, Condvar, Mutex};

use zeta_replica::log::{LogJob, LogWriter};

use crate::logs::Limiter;

/// Jobs waiting for the thread. A full queue blocks the replica thread:
/// it cannot get further ahead of the disk than this.
const QUEUE: usize = 1024;
/// At most this many jobs share one fsync.
const MAX_BATCH: usize = 256;
/// A write and fsync of the log that takes this long is worth a line: a
/// disk at its limit, or a failing one.
const SLOW: std::time::Duration = std::time::Duration::from_millis(500);
/// How long a peak of the log's lag counts for write pacing: longer than most
/// fsyncs, each of which makes it jump.
const PEAK_WINDOW: std::time::Duration = std::time::Duration::from_millis(100);

pub struct ThreadWriter {
    tx: Option<smpsc::SyncSender<LogJob>>,
    shared: Arc<Shared>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// `Ack::Memory`: jobs count as written once submitted.
    in_memory: bool,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    cv: Condvar,
    /// `State::done`, and whether a write failed, to be read without the
    /// lock: every replica thread asks on every pass. Sequentially
    /// consistent, as [`Awaited`] needs.
    done: AtomicU64,
    failed: AtomicBool,
    /// Set when the writer is dropped: queued jobs are abandoned, as in a
    /// crash (nothing waits for them any more).
    stop: AtomicBool,
}

/// The log job a replica thread waits for, by which the writer knows whom to
/// wake. The thread names the job and then asks whether it is durable; the
/// writer publishes that a job is durable and then looks at what is awaited.
/// One of the two therefore sees the other, and no wake-up is lost.
pub struct Awaited(AtomicU64);

impl Awaited {
    const NOTHING: u64 = u64::MAX;

    pub fn set(&self, job: Option<u64>) {
        self.0.store(job.unwrap_or(Self::NOTHING), Ordering::SeqCst);
    }

    /// Whether the thread waits for a job up to `done`.
    pub fn reached(&self, done: u64) -> bool {
        self.0.load(Ordering::SeqCst) <= done
    }
}

impl Default for Awaited {
    fn default() -> Awaited {
        Awaited(AtomicU64::new(Self::NOTHING))
    }
}

#[derive(Default)]
struct State {
    submitted: u64,
    done: u64,
    /// Bytes of records in all jobs submitted, and in those durable.
    submitted_bytes: u64,
    done_bytes: u64,
    failed: Option<String>,
    /// `Ack::Memory`: the highest lag seen in the current and the last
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
    /// With `Ack::Memory`, bytes of records that count as written but are
    /// not yet durable; 0 otherwise.
    pub fn unsynced_bytes(&self) -> u64 {
        if !self.in_memory {
            return 0;
        }
        let st = self.lock();
        st.submitted_bytes.saturating_sub(st.done_bytes)
    }

    /// Start the thread. `wake` is called after each batch is durable, with
    /// the number of its last job, or with `u64::MAX` when writing failed.
    /// With `in_memory`, jobs count as written as soon as they are
    /// submitted (`Ack::Memory`).
    pub fn spawn(
        in_memory: bool,
        wake: impl Fn(u64) + Send + Sync + 'static,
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
        let s = shared.clone();
        let thread = std::thread::Builder::new()
            .name("zeta-log".into())
            .spawn(fatal(Box::new(move || run(rx, &s, &*wake))))?;
        Ok(Arc::new(ThreadWriter {
            tx: Some(tx),
            shared,
            thread: Some(thread),
            in_memory,
        }))
    }

    /// Wait until the job that `job` names is durable.
    fn wait_until(&self, job: impl Fn(&State) -> u64) -> io::Result<()> {
        let mut st = self.lock();
        while st.done < job(&st) && st.failed.is_none() {
            st = self.shared.cv.wait(st).expect("log writer lock poisoned");
        }
        match &st.failed {
            Some(e) => Err(io::Error::other(e.clone())),
            None => Ok(()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.shared.state.lock().expect("log writer lock poisoned")
    }
}

fn run(rx: smpsc::Receiver<LogJob>, shared: &Shared, wake: &dyn Fn(u64)) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    let slow = Limiter::every(10);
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
        let start = std::time::Instant::now();
        let result = write_batch(&batch);
        let took = start.elapsed();
        if took >= SLOW
            && let Some(skipped) = slow.allow()
        {
            tracing::warn!(
                ms = took.as_millis() as u64,
                skipped,
                "the log's disk is slow: writes wait for it"
            );
        }
        let last = batch.last().map_or(0, |j| j.number);
        let bytes: u64 = batch.iter().map(|j| j.data.len() as u64).sum();
        batch.clear();
        let failed = result.is_err();
        {
            let mut st = shared.state.lock().expect("log writer lock poisoned");
            match result {
                Ok(()) => {
                    st.done = last;
                    st.done_bytes += bytes;
                    shared.done.store(last, Ordering::SeqCst);
                }
                Err(e) => {
                    st.failed = Some(e.to_string());
                    shared.failed.store(true, Ordering::SeqCst);
                }
            }
        }
        shared.cv.notify_all();
        wake(if failed { u64::MAX } else { last });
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
            st.submitted_bytes += job.data.len() as u64;
            if self.in_memory {
                let lag = st.submitted.saturating_sub(st.done);
                st.note_peak(lag);
            }
        }
        let stopped = || io::Error::other("the log writer stopped");
        self.tx
            .as_ref()
            .ok_or_else(stopped)?
            .send(job)
            .map_err(|_| stopped())
    }

    fn wait_all(&self) -> io::Result<()> {
        self.wait_until(|st| st.submitted)
    }

    fn wait_for(&self, job: u64) -> io::Result<()> {
        self.wait_until(|_| job)
    }

    fn completed(&self) -> io::Result<u64> {
        if !self.shared.failed.load(Ordering::SeqCst) {
            return Ok(self.shared.done.load(Ordering::SeqCst));
        }
        let st = self.lock();
        match &st.failed {
            Some(e) => Err(io::Error::other(e.clone())),
            None => Ok(st.done),
        }
    }

    fn lag(&self) -> (u64, u64) {
        if self.in_memory {
            let mut st = self.lock();
            let now = st.submitted.saturating_sub(st.done);
            st.note_peak(now);
            (st.peak[0].max(st.peak[1]), QUEUE as u64)
        } else {
            (0, 0)
        }
    }

    fn written(&self) -> io::Result<u64> {
        let st = self.lock();
        match &st.failed {
            Some(e) => Err(io::Error::other(e.clone())),
            None if self.in_memory => Ok(st.submitted),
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
        {
            // Hold the lock, so a thread about to wait sees the stop.
            let _st = self.lock();
            self.shared.cv.notify_all();
        }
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
            zeros: 0..0,
        }
    }

    #[test]
    fn jobs_become_durable_in_order() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        vfs.sync_dir().unwrap();
        let w = ThreadWriter::spawn(false, |_| {}).unwrap();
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

    // spec: R-STOR-3 (E-0189)
    #[test]
    fn an_in_memory_writer_counts_jobs_at_once_then_makes_them_durable() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        vfs.sync_dir().unwrap();
        let w = ThreadWriter::spawn(true, |_| {}).unwrap();
        for i in 0..100u64 {
            w.submit(job(&file, i + 1, i * 4, &(i as u32).to_le_bytes()))
                .unwrap();
            // Counted for acknowledgements before it reaches the file.
            assert_eq!(w.written().unwrap(), i + 1);
        }
        w.wait_all().unwrap();
        assert_eq!(w.completed().unwrap(), 100);
        assert_eq!(w.written().unwrap(), 100);
        assert_eq!(w.unsynced_bytes(), 0);
        // Its lag, debt for write pacing (R-LAT-4), is held at its recent
        // peak, and gone once synced for two windows.
        assert!(w.lag().0 <= 100);
        std::thread::sleep(2 * PEAK_WINDOW);
        assert_eq!(w.lag(), (0, QUEUE as u64));
        assert_eq!(ThreadWriter::spawn(false, |_| {}).unwrap().lag(), (0, 0));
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

    /// A thread that names the job it waits for, then asks whether it is
    /// durable, and sleeps only if it is not, always finds out: without the
    /// writer's wake-up it would sleep until the timeout here, as a replica
    /// thread would until its next tick.
    #[test]
    fn a_thread_that_waits_for_a_job_is_woken() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        let (waits, others) = (Arc::new(Awaited::default()), Awaited::default());
        let (tx, rx) = smpsc::channel();
        let seen = waits.clone();
        let w = ThreadWriter::spawn(false, move |done| {
            assert!(
                !others.reached(done),
                "woke a thread that waits for nothing"
            );
            if seen.reached(done) {
                let _ = tx.send(());
            }
        })
        .unwrap();
        for i in 1..=5000u64 {
            w.submit(job(&file, i, i, b"x")).unwrap();
            waits.set(Some(i));
            while w.completed().unwrap() < i {
                rx.recv_timeout(std::time::Duration::from_secs(10))
                    .expect("a wake-up was lost");
            }
            waits.set(None);
        }
    }

    /// Waiting for one job ends although others keep coming.
    #[test]
    fn waiting_for_a_job_does_not_wait_for_later_ones() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        // The writer stops after its first batch until told to go on.
        let (go, held) = smpsc::channel::<()>();
        let held = Mutex::new(held);
        let w = ThreadWriter::spawn(false, move |_| {
            let _ = held.lock().unwrap().recv();
        })
        .unwrap();
        w.submit(job(&file, 1, 0, b"x")).unwrap();
        w.wait_for(1).unwrap();
        w.submit(job(&file, 2, 1, b"x")).unwrap();
        w.wait_for(1).unwrap();
        assert_eq!(w.completed().unwrap(), 1);
        drop(go);
        w.wait_for(2).unwrap();
        assert_eq!(w.completed().unwrap(), 2);
    }

    #[test]
    fn a_failure_stops_everything_after_it() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        // It wakes every thread, those that wait for nothing too.
        let (idle, woken) = (Awaited::default(), Arc::new(AtomicBool::new(false)));
        let w = {
            let woken = woken.clone();
            let wake = move |done| woken.store(idle.reached(done), Ordering::SeqCst);
            ThreadWriter::spawn(false, wake).unwrap()
        };
        w.submit(job(&file, 1, 0, b"ok")).unwrap();
        w.wait_all().unwrap();
        vfs.arm_failure(0);
        w.submit(job(&file, 2, 2, b"no")).unwrap();
        assert!(w.wait_all().is_err());
        assert!(w.wait_for(2).is_err());
        assert!(w.completed().is_err());
        assert!(w.submit(job(&file, 3, 4, b"no")).is_err());
        drop(w);
        assert!(woken.load(Ordering::SeqCst));
    }

    #[test]
    fn dropping_the_writer_joins_its_thread() {
        let vfs = SimVfs::new();
        let file = vfs.open("log").unwrap();
        let w = ThreadWriter::spawn(false, |_| {}).unwrap();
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
