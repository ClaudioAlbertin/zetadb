//! Benchmark-only prototypes of the Raft log's durable write path.
//!
//! A closed loop of `clients`, each with one record waiting to be durable,
//! stands in for the replica thread's group commit. Modes:
//!
//! - `buffered`: today's log (E-0048): buffered `pwrite`, a 1 MiB zero
//!   runway written ahead of the data, then `fdatasync`; one sync at a time;
//!   64 MiB segments, rotated with a directory sync.
//! - `direct-tail`: O_DIRECT into a pre-zeroed 64 MiB ring, each write
//!   page-aligned and made durable with `RWF_DSYNC`; the last partial page
//!   is written again with the next batch. One write at a time.
//! - `direct-pad`: as `direct-tail`, but each batch starts on a fresh page
//!   (no page is ever written twice; padding costs space).
//! - `direct-pipe`: as `direct-pad`, with up to `depth` durable writes in
//!   flight on separate threads; a batch is committed once every earlier
//!   batch is (the log's durable prefix).
//!
//! `interfere` MB/s of buffered writes with an fdatasync every 32 MiB, to
//! new files with the old one deleted, stand in for flushes and compaction
//! on the same file system (E-0105).

use std::collections::{BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, IoSlice};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use rustix::io::ReadWriteFlags;

const PAGE: usize = 4096;
const RING: u64 = 64 << 20;
const SEGMENT: u64 = 64 << 20;
const RUNWAY: u64 = 1 << 20;
const MAX_BATCH: usize = 1 << 20;
const HEADER: usize = 16;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Mode {
    Buffered,
    DirectTail,
    DirectPad,
    DirectPipe,
}

struct Args {
    mode: Mode,
    dir: PathBuf,
    secs: f64,
    clients: usize,
    rate: f64,
    record: usize,
    depth: usize,
    interfere_mbps: u64,
    limit: u64,
    device: String,
}

fn parse() -> Args {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 10 {
        eprintln!(
            "usage: logwrite <buffered|direct-tail|direct-pad|direct-pipe> <dir> <secs> \
             <clients> <records/s, 0 = closed loop> <record bytes> <depth> <interfere MB/s> <write limit bytes> [device]"
        );
        std::process::exit(2);
    }
    let mode = match a[1].as_str() {
        "buffered" => Mode::Buffered,
        "direct-tail" => Mode::DirectTail,
        "direct-pad" => Mode::DirectPad,
        "direct-pipe" => Mode::DirectPipe,
        m => panic!("unknown mode {m}"),
    };
    Args {
        mode,
        dir: PathBuf::from(&a[2]),
        secs: a[3].parse().expect("secs"),
        clients: a[4].parse().expect("clients"),
        rate: a[5].parse().expect("rate"),
        record: a[6].parse().expect("record"),
        depth: a[7].parse().expect("depth"),
        interfere_mbps: a[8].parse().expect("interfere"),
        limit: a[9].parse().expect("limit"),
        device: a.get(10).cloned().unwrap_or_else(|| "vdb".into()),
    }
}

/// A page-aligned buffer for O_DIRECT, without unsafe code: a larger
/// vector, used from its first aligned byte.
struct Aligned {
    v: Vec<u8>,
    off: usize,
    cap: usize,
}

impl Aligned {
    fn new(cap: usize) -> Aligned {
        let v = vec![0u8; cap + PAGE];
        let off = v.as_ptr().align_offset(PAGE);
        assert!(off < PAGE);
        Aligned { v, off, cap }
    }
    fn buf(&mut self) -> &mut [u8] {
        &mut self.v[self.off..self.off + self.cap]
    }
    fn slice(&self, len: usize) -> &[u8] {
        &self.v[self.off..self.off + len]
    }
}

/// Clients waiting for their record to be durable, oldest first.
struct Load {
    pending: VecDeque<Instant>,
    seq: u64,
    payload: Vec<u8>,
    hist: Histogram<u64>,
    commits: u64,
    writes: u64,
    payload_bytes: u64,
    started: Instant,
    measuring: bool,
    /// Open loop: records per second, Poisson arrivals; 0 = closed loop.
    rate: f64,
    next_arrival: Instant,
    rng: u64,
    overloaded: bool,
}

/// Open-loop arrivals beyond this many waiting mean the mode cannot keep up.
const MAX_PENDING: usize = 200_000;

impl Load {
    fn new(clients: usize, rate: f64, record: usize) -> Load {
        let now = Instant::now();
        let clients = if rate > 0.0 { 0 } else { clients };
        let payload = (0..record).map(|i| (i * 131 + 7) as u8).collect();
        Load {
            pending: (0..clients).map(|_| now).collect(),
            seq: 0,
            payload,
            hist: Histogram::new_with_bounds(1, 60_000_000, 3).expect("histogram"),
            commits: 0,
            writes: 0,
            payload_bytes: 0,
            started: now,
            measuring: false,
            rate,
            next_arrival: now,
            rng: 0x9e37_79b9_7f4a_7c15,
            overloaded: false,
        }
    }

    /// Queue every arrival due by now, each timed from when it was due.
    fn arrive(&mut self) {
        if self.rate <= 0.0 {
            return;
        }
        let now = Instant::now();
        while self.next_arrival <= now {
            self.pending.push_back(self.next_arrival);
            self.rng ^= self.rng << 13;
            self.rng ^= self.rng >> 7;
            self.rng ^= self.rng << 17;
            let u = ((self.rng >> 11) as f64 + 1.0) / (1u64 << 53) as f64;
            self.next_arrival += Duration::from_secs_f64(-u.ln() / self.rate);
        }
        if self.pending.len() > MAX_PENDING {
            self.overloaded = true;
        }
    }

    /// With nothing waiting, wait for the next arrival (spinning when it
    /// is close, as a sleep would overshoot).
    fn idle(&mut self) {
        while self.pending.is_empty() && self.rate > 0.0 {
            let now = Instant::now();
            if self.next_arrival <= now {
                self.arrive();
                return;
            }
            let wait = self.next_arrival - now;
            if wait > Duration::from_micros(200) {
                std::thread::sleep(wait - Duration::from_micros(100));
            } else {
                std::hint::spin_loop();
            }
        }
    }

    /// Encode waiting records into `out` from `at`; returns the end and the
    /// clients' submit times.
    fn encode(&mut self, out: &mut [u8], mut at: usize) -> (usize, Vec<Instant>) {
        let mut taken = Vec::new();
        let rec = HEADER + self.payload.len();
        while at + rec <= out.len().min(MAX_BATCH) {
            let Some(t) = self.pending.pop_front() else { break };
            self.seq += 1;
            let crc = crc32c::crc32c_append(crc32c::crc32c(&self.seq.to_le_bytes()), &self.payload);
            out[at..at + 4].copy_from_slice(&(self.payload.len() as u32).to_le_bytes());
            out[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
            out[at + 8..at + 16].copy_from_slice(&self.seq.to_le_bytes());
            out[at + 16..at + rec].copy_from_slice(&self.payload);
            at += rec;
            taken.push(t);
        }
        (at, taken)
    }

    /// Records durable: each client sends its next one at once.
    fn complete(&mut self, batch: Vec<Instant>) {
        let now = Instant::now();
        if self.measuring {
            self.writes += 1;
            for t in &batch {
                let us = now.duration_since(*t).as_micros().max(1) as u64;
                self.hist.saturating_record(us);
                self.commits += 1;
                self.payload_bytes += self.payload.len() as u64;
            }
        }
        if self.rate <= 0.0 {
            for _ in batch {
                self.pending.push_back(now);
            }
        }
    }
}

fn io_write_bytes(path: &str) -> u64 {
    let s = fs::read_to_string(path).unwrap_or_default();
    s.lines()
        .find_map(|l| l.strip_prefix("write_bytes: "))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
}

fn device_bytes(dev: &str) -> u64 {
    let s = fs::read_to_string(format!("/sys/block/{dev}/stat")).unwrap_or_default();
    let f: Vec<u64> = s.split_whitespace().filter_map(|x| x.parse().ok()).collect();
    f.get(6).copied().unwrap_or(0) * 512
}

fn device_ios(dev: &str) -> (u64, u64) {
    let s = fs::read_to_string(format!("/sys/block/{dev}/stat")).unwrap_or_default();
    let f: Vec<u64> = s.split_whitespace().filter_map(|x| x.parse().ok()).collect();
    // writes completed, flushes completed (kernel 5.5+)
    (f.get(4).copied().unwrap_or(0), f.get(15).copied().unwrap_or(0))
}

fn open_direct(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .custom_flags(libc::O_DIRECT)
        .open(path)
}

/// A pre-zeroed ring, so that durable writes overwrite allocated blocks and
/// need no file-system metadata (production would recycle segments).
fn ring(dir: &Path) -> io::Result<File> {
    if let Some(dev) = raw_device(dir) {
        // A raw block device: nothing to allocate.
        return OpenOptions::new().read(true).write(true).custom_flags(libc::O_DIRECT).open(dev);
    }
    let f = open_direct(&dir.join("ring.log"))?;
    let mut z = Aligned::new(1 << 20);
    let mut off = 0;
    while off < RING {
        f.write_all_at(z.buf(), off)?;
        off += 1 << 20;
    }
    f.sync_all()?;
    File::open(dir)?.sync_all()?;
    Ok(f)
}

/// `dir` names a block device (`/dev/...`): the log is written to it raw.
fn raw_device(dir: &Path) -> Option<&Path> {
    dir.starts_with("/dev").then_some(dir)
}

fn ring_path(dir: &Path) -> PathBuf {
    raw_device(dir).map_or_else(|| dir.join("ring.log"), Path::to_path_buf)
}

fn dsync_write(f: &File, data: &[u8], off: u64) -> io::Result<()> {
    let n = rustix::io::pwritev2(f, &[IoSlice::new(data)], off, ReadWriteFlags::DSYNC)?;
    if n != data.len() {
        return Err(io::Error::other("short write"));
    }
    Ok(())
}

fn round_up(n: usize) -> usize {
    n.div_ceil(PAGE) * PAGE
}

/// Background writes standing in for flushes and compaction.
fn interfere(dir: PathBuf, mbps: u64, stop: Arc<AtomicBool>, bytes: Arc<AtomicU64>) {
    let chunk = vec![0x5au8; 1 << 20];
    let mut n = 0u64;
    let start = Instant::now();
    let mut written = 0u64;
    let mut prev: Option<PathBuf> = None;
    while !stop.load(Ordering::Relaxed) {
        let path = dir.join(format!("bg-{n}"));
        let Ok(f) = File::create(&path) else { return };
        for i in 0..32u64 {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let due = Duration::from_secs_f64(written as f64 / (mbps as f64 * 1e6));
            if let Some(w) = due.checked_sub(start.elapsed()) {
                std::thread::sleep(w);
            }
            if f.write_all_at(&chunk, i << 20).is_err() {
                return;
            }
            written += 1 << 20;
        }
        let _ = f.sync_data();
        if let Some(p) = prev.take() {
            let _ = fs::remove_file(p);
        }
        prev = Some(path);
        n += 1;
    }
    bytes.store(io_write_bytes("/proc/thread-self/io"), Ordering::Relaxed);
}

struct Limits {
    deadline: Instant,
    warm: Instant,
    limit: u64,
    dev: String,
    dev0: u64,
    last_check: Instant,
    over: bool,
}

impl Limits {
    /// Whether to go on; starts measuring after the warm-up.
    fn tick(&mut self, load: &mut Load) -> bool {
        let now = Instant::now();
        if !load.measuring && now >= self.warm {
            load.measuring = true;
            load.started = now;
        }
        load.arrive();
        if load.overloaded {
            return false;
        }
        if now.duration_since(self.last_check) > Duration::from_millis(50) {
            self.last_check = now;
            if device_bytes(&self.dev).saturating_sub(self.dev0) > self.limit {
                self.over = true;
                return false;
            }
        }
        now < self.deadline
    }
}

fn run_buffered(dir: &Path, load: &mut Load, lim: &mut Limits) -> io::Result<()> {
    let mut id = 1u64;
    let mut f = File::create(dir.join(format!("seg-{id}")))?;
    let (mut len, mut zeroed) = (0u64, 0u64);
    let mut data = vec![0u8; MAX_BATCH];
    let zeros = vec![0u8; RUNWAY as usize];
    while lim.tick(load) {
        if load.pending.is_empty() {
            load.idle();
            continue;
        }
        let (n, batch) = load.encode(&mut data, 0);
        f.write_all_at(&data[..n], len)?;
        let end = len + n as u64;
        if end + RUNWAY / 2 > zeroed {
            f.write_all_at(&zeros, end)?;
            zeroed = end + RUNWAY;
        }
        f.sync_data()?;
        len = end;
        load.complete(batch);
        if len >= SEGMENT {
            id += 1;
            f = File::create(dir.join(format!("seg-{id}")))?;
            File::open(dir)?.sync_all()?;
            let _ = fs::remove_file(dir.join(format!("seg-{}", id - 2)));
            (len, zeroed) = (0, 0);
        }
    }
    Ok(())
}

struct Job {
    n: u64,
    buf: Aligned,
    len: usize,
    off: u64,
}

fn main() -> io::Result<()> {
    let a = parse();
    if raw_device(&a.dir).is_none() {
        fs::create_dir_all(&a.dir)?;
    }
    // Background writes go to BG_DIR if given (a file system beside a raw
    // log), else beside the log.
    let bg_dir = std::env::var("BG_DIR").map(PathBuf::from).unwrap_or_else(|_| a.dir.join("bg"));
    fs::create_dir_all(&bg_dir)?;
    // The whole virtual disk, under any file system or loop device.
    let disk = std::env::var("DISK").unwrap_or_else(|_| "vdb".into());
    let disk0 = device_bytes(&disk);
    let disk_ios0 = device_ios(&disk);
    let mut load = Load::new(a.clients, a.rate, a.record);
    let stop = Arc::new(AtomicBool::new(false));
    let bg_bytes = Arc::new(AtomicU64::new(0));
    let now = Instant::now();
    let mut lim = Limits {
        deadline: now,
        warm: now,
        limit: a.limit,
        dev: a.device.clone(),
        dev0: device_bytes(&a.device),
        last_check: now,
        over: false,
    };
    // The ring is zeroed before the clock starts.
    let set_times = |lim: &mut Limits| {
        let now = Instant::now();
        lim.warm = now + Duration::from_secs(1);
        lim.deadline = lim.warm + Duration::from_secs_f64(a.secs);
    };
    let bg = if a.interfere_mbps > 0 {
        let (d, s, b, m) = (bg_dir.clone(), stop.clone(), bg_bytes.clone(), a.interfere_mbps);
        Some(std::thread::spawn(move || interfere(d, m, s, b)))
    } else {
        None
    };
    let proc0;
    let ios0;
    let res = match a.mode {
        Mode::Buffered => {
            set_times(&mut lim);
            proc0 = io_write_bytes("/proc/self/io");
            ios0 = device_ios(&a.device);
            run_buffered(&a.dir, &mut load, &mut lim)
        }
        Mode::DirectTail | Mode::DirectPad => {
            let f = ring(&a.dir)?;
            drop(f);
            set_times(&mut lim);
            proc0 = io_write_bytes("/proc/self/io");
            ios0 = device_ios(&a.device);
            lim.dev0 = device_bytes(&a.device);
            run_serial(&a.dir, &mut load, &mut lim, a.mode == Mode::DirectTail)
        }
        Mode::DirectPipe => {
            let f = ring(&a.dir)?;
            drop(f);
            set_times(&mut lim);
            proc0 = io_write_bytes("/proc/self/io");
            ios0 = device_ios(&a.device);
            lim.dev0 = device_bytes(&a.device);
            run_pipe(&a.dir, &mut load, &mut lim, a.depth)
        }
    };
    let elapsed = load.started.elapsed().as_secs_f64();
    let overloaded = load.overloaded;
    let dev = device_bytes(&a.device).saturating_sub(lim.dev0);
    let ios1 = device_ios(&a.device);
    let disk_bytes = device_bytes(&disk).saturating_sub(disk0);
    let disk_ios1 = device_ios(&disk);
    let proc = io_write_bytes("/proc/self/io").saturating_sub(proc0);
    stop.store(true, Ordering::Relaxed);
    if let Some(t) = bg {
        let _ = t.join();
    }
    let bg = bg_bytes.load(Ordering::Relaxed);
    let log_bytes = proc.saturating_sub(bg);
    let h = &load.hist;
    let pb = load.payload_bytes.max(1) as f64;
    println!(
        "{{\"mode\":\"{:?}\",\"clients\":{},\"rate\":{},\"record\":{},\"depth\":{},\"interfere_mbps\":{},\
         \"secs\":{:.2},\"commits\":{},\"commits_per_s\":{:.0},\"writes\":{},\"records_per_write\":{:.2},\
         \"payload_mb\":{:.1},\"log_write_bytes\":{},\"log_write_amp\":{:.2},\"bg_write_bytes\":{},\
         \"device_write_bytes\":{},\"device_writes\":{},\"device_flushes\":{},\"disk_write_bytes\":{},\"disk_writes\":{},\"disk_flushes\":{},\
         \"p50_us\":{},\"p90_us\":{},\"p99_us\":{},\"p999_us\":{},\"max_us\":{},\"over_limit\":{},\"overloaded\":{},\"error\":{}}}",
        a.mode,
        a.clients,
        a.rate,
        a.record,
        a.depth,
        a.interfere_mbps,
        elapsed,
        load.commits,
        load.commits as f64 / elapsed,
        load.writes,
        load.commits as f64 / load.writes.max(1) as f64,
        pb / 1e6,
        log_bytes,
        log_bytes as f64 / pb,
        bg,
        dev,
        ios1.0.saturating_sub(ios0.0),
        ios1.1.saturating_sub(ios0.1),
        disk_bytes,
        disk_ios1.0.saturating_sub(disk_ios0.0),
        disk_ios1.1.saturating_sub(disk_ios0.1),
        h.value_at_quantile(0.5),
        h.value_at_quantile(0.9),
        h.value_at_quantile(0.99),
        h.value_at_quantile(0.999),
        h.max(),
        lim.over,
        overloaded,
        match &res {
            Ok(()) => "null".to_string(),
            Err(e) => format!("\"{e}\""),
        }
    );
    let _ = fs::remove_dir_all(&bg_dir);
    if raw_device(&a.dir).is_none() {
        let _ = fs::remove_dir_all(&a.dir);
    }
    Ok(())
}

fn run_serial(dir: &Path, load: &mut Load, lim: &mut Limits, tail: bool) -> io::Result<()> {
    let f = OpenOptions::new().write(true).custom_flags(libc::O_DIRECT).open(ring_path(dir))?;
    serial_loop(&f, load, lim, tail)
}

fn serial_loop(f: &File, load: &mut Load, lim: &mut Limits, tail: bool) -> io::Result<()> {
    let mut buf = Aligned::new(MAX_BATCH + PAGE);
    let mut pos = 0u64;
    while lim.tick(load) {
        if load.pending.is_empty() {
            load.idle();
            continue;
        }
        let mut keep = if tail { (pos % PAGE as u64) as usize } else { 0 };
        let mut start = pos - keep as u64;
        if start + (MAX_BATCH + PAGE) as u64 > RING {
            // Wrap: start the ring again with an empty tail.
            (start, keep) = (0, 0);
        }
        let (end, batch) = load.encode(buf.buf(), keep);
        let len = round_up(end);
        buf.buf()[end..len].fill(0);
        dsync_write(f, buf.slice(len), start)?;
        load.complete(batch);
        if tail {
            pos = start + end as u64;
            let last = end / PAGE * PAGE;
            buf.buf().copy_within(last..end, 0);
        } else {
            pos = start + len as u64;
        }
    }
    Ok(())
}

fn run_pipe(dir: &Path, load: &mut Load, lim: &mut Limits, depth: usize) -> io::Result<()> {
    let f = Arc::new(OpenOptions::new().write(true).custom_flags(libc::O_DIRECT).open(ring_path(dir))?);
    pipe_loop(f, load, lim, depth)
}

fn pipe_loop(f: Arc<File>, load: &mut Load, lim: &mut Limits, depth: usize) -> io::Result<()> {
    let (jtx, jrx) = mpsc::channel::<Job>();
    let jrx = Arc::new(Mutex::new(jrx));
    let (dtx, drx) = mpsc::channel::<(Job, io::Result<()>)>();
    let mut threads = Vec::new();
    for _ in 0..depth {
        let (f, jrx, dtx) = (f.clone(), jrx.clone(), dtx.clone());
        threads.push(std::thread::spawn(move || loop {
            let job = match jrx.lock().expect("lock").recv() {
                Ok(j) => j,
                Err(_) => return,
            };
            let r = dsync_write(&f, job.buf.slice(job.len), job.off);
            if dtx.send((job, r)).is_err() {
                return;
            }
        }));
    }
    let mut free: Vec<Aligned> = (0..depth).map(|_| Aligned::new(MAX_BATCH + PAGE)).collect();
    let mut batches: VecDeque<(u64, Vec<Instant>)> = VecDeque::new();
    let mut done: BTreeSet<u64> = BTreeSet::new();
    let (mut next, mut committed, mut pos) = (1u64, 0u64, 0u64);
    let mut in_flight = 0;
    let mut running = true;
    while running || in_flight > 0 {
        running = running && lim.tick(load);
        while running && in_flight < depth && !load.pending.is_empty() {
            let mut buf = free.pop().expect("a free buffer per slot");
            let (end, batch) = load.encode(buf.buf(), 0);
            let len = round_up(end);
            buf.buf()[end..len].fill(0);
            if pos + len as u64 > RING {
                pos = 0;
            }
            jtx.send(Job { n: next, buf, len, off: pos }).expect("workers alive");
            batches.push_back((next, batch));
            pos += len as u64;
            next += 1;
            in_flight += 1;
        }
        if in_flight == 0 {
            if running {
                load.idle();
            }
            continue;
        }
        let got = if in_flight < depth && running {
            let wait = load.next_arrival.saturating_duration_since(Instant::now());
            match drx.recv_timeout(wait) {
                Ok(x) => Some(x),
                Err(mpsc::RecvTimeoutError::Timeout) => None,
                Err(e) => panic!("workers gone: {e}"),
            }
        } else {
            Some(drx.recv().expect("workers alive"))
        };
        let Some((job, r)) = got else { continue };
        r?;
        in_flight -= 1;
        done.insert(job.n);
        free.push(job.buf);
        while done.remove(&(committed + 1)) {
            committed += 1;
            let (n, batch) = batches.pop_front().expect("batch in order");
            assert_eq!(n, committed);
            load.complete(batch);
        }
    }
    drop(jtx);
    for t in threads {
        let _ = t.join();
    }
    Ok(())
}
