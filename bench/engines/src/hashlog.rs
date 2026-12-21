//! A log-structured store with every key in memory: Bitcask's design,
//! with the in-memory index ordered so that it scans. Values are appended
//! to segment files and never rewritten in place; an ordered map holds
//! each key's place; a background thread rewrites segments that are at
//! least half garbage. A point read is one read of the value and a write
//! one append, at the cost of memory for every key. It is here to measure
//! that corner of the design space against the trees, not as a candidate
//! engine as it stands.

use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

/// Segments are closed at this size.
const SEGMENT: u64 = 64 << 20;
/// A closed segment whose live bytes fall to this share is rewritten.
const GARBAGE: f64 = 0.5;

#[derive(Clone, Copy, PartialEq, Eq)]
struct Loc {
    seg: u32,
    /// Offset of the record's value, and its length.
    off: u64,
    len: u32,
}

struct Writer {
    seg: u32,
    file: Arc<File>,
    len: u64,
    buf: Vec<u8>,
}

#[derive(Default)]
struct Space {
    /// Live and total value bytes per segment.
    bytes: HashMap<u32, (u64, u64)>,
}

struct Inner {
    dir: PathBuf,
    index: RwLock<BTreeMap<Vec<u8>, Loc>>,
    segs: RwLock<HashMap<u32, Arc<File>>>,
    w: Mutex<Writer>,
    space: Mutex<Space>,
    /// Set while the collector is rewriting a segment.
    busy: AtomicBool,
}

pub struct HashLog {
    inner: Arc<Inner>,
    stop: Arc<AtomicBool>,
    gc: Mutex<Option<std::thread::JoinHandle<()>>>,
}

fn seg_path(dir: &Path, seg: u32) -> PathBuf {
    dir.join(format!("{seg:08}.log"))
}

fn open_seg(dir: &Path, seg: u32) -> Arc<File> {
    Arc::new(
        OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(seg_path(dir, seg))
            .unwrap(),
    )
}

impl Inner {
    /// Append records, returning each value's place. The caller updates the
    /// index.
    fn append(&self, kvs: &[(&[u8], &[u8])]) -> Vec<Loc> {
        let mut w = self.w.lock().unwrap();
        let mut locs = Vec::with_capacity(kvs.len());
        for (k, v) in kvs {
            if w.len + w.buf.len() as u64 >= SEGMENT {
                self.flush(&mut w);
                let seg = w.seg + 1;
                let file = open_seg(&self.dir, seg);
                self.segs.write().unwrap().insert(seg, file.clone());
                *w = Writer {
                    seg,
                    file,
                    len: 0,
                    buf: std::mem::take(&mut w.buf),
                };
            }
            w.buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
            w.buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
            w.buf.extend_from_slice(k);
            let off = w.len + w.buf.len() as u64;
            w.buf.extend_from_slice(v);
            locs.push(Loc {
                seg: w.seg,
                off,
                len: v.len() as u32,
            });
        }
        // Written before the index points to them, so readers find them.
        self.flush(&mut w);
        let mut space = self.space.lock().unwrap();
        for l in &locs {
            let e = space.bytes.entry(l.seg).or_default();
            e.0 += l.len as u64;
            e.1 += l.len as u64;
        }
        locs
    }

    fn flush(&self, w: &mut Writer) {
        if !w.buf.is_empty() {
            w.file.write_all_at(&w.buf, w.len).unwrap();
            w.len += w.buf.len() as u64;
            w.buf.clear();
        }
    }

    /// Point the index at new places; `expect` (for the collector) only
    /// moves keys still at their old place.
    fn install(&self, keys: &[&[u8]], locs: &[Loc], expect: Option<&[Loc]>) {
        let mut dead: Vec<Loc> = Vec::new();
        {
            let mut index = self.index.write().unwrap();
            for (i, (k, l)) in keys.iter().zip(locs).enumerate() {
                match expect {
                    Some(old) => match index.get_mut(*k) {
                        Some(cur) if *cur == old[i] => {
                            dead.push(*cur);
                            *cur = *l;
                        }
                        // Overwritten meanwhile: the copy is garbage.
                        _ => dead.push(*l),
                    },
                    None => {
                        if let Some(old) = index.insert(k.to_vec(), *l) {
                            dead.push(old);
                        }
                    }
                }
            }
        }
        let mut space = self.space.lock().unwrap();
        for d in dead {
            if let Some(e) = space.bytes.get_mut(&d.seg) {
                e.0 -= d.len as u64;
            }
        }
    }

    fn read(&self, l: Loc, file: &File, out: &mut Vec<u8>) {
        out.resize(l.len as usize, 0);
        file.read_exact_at(out, l.off).unwrap();
    }

    /// Rewrite one closed segment that is mostly garbage; false if none.
    fn collect(&self) -> bool {
        let active = self.w.lock().unwrap().seg;
        let victim = {
            let space = self.space.lock().unwrap();
            space
                .bytes
                .iter()
                .filter(|(s, (live, total))| {
                    **s != active && (*live as f64) <= GARBAGE * *total as f64
                })
                .min_by_key(|(_, (live, _))| *live)
                .map(|(s, _)| *s)
        };
        let Some(seg) = victim else { return false };
        self.busy.store(true, Ordering::Release);
        let file = self.segs.read().unwrap()[&seg].clone();
        let len = file.metadata().unwrap().len();
        let mut data = vec![0u8; len as usize];
        file.read_exact_at(&mut data, 0).unwrap();
        // Live records, found by asking the index whether it points here.
        let mut keys: Vec<&[u8]> = Vec::new();
        let mut vals: Vec<&[u8]> = Vec::new();
        let mut old: Vec<Loc> = Vec::new();
        {
            let index = self.index.read().unwrap();
            let mut p = 0usize;
            while p + 8 <= data.len() {
                let kl = u32::from_le_bytes(data[p..p + 4].try_into().unwrap()) as usize;
                let vl = u32::from_le_bytes(data[p + 4..p + 8].try_into().unwrap()) as usize;
                let k = &data[p + 8..p + 8 + kl];
                let off = (p + 8 + kl) as u64;
                let l = Loc {
                    seg,
                    off,
                    len: vl as u32,
                };
                if index.get(k) == Some(&l) {
                    keys.push(k);
                    vals.push(&data[off as usize..off as usize + vl]);
                    old.push(l);
                }
                p = off as usize + vl;
            }
        }
        for ((k, v), o) in keys.chunks(100).zip(vals.chunks(100)).zip(old.chunks(100)) {
            let kvs: Vec<(&[u8], &[u8])> = k.iter().copied().zip(v.iter().copied()).collect();
            let locs = self.append(&kvs);
            self.install(k, &locs, Some(o));
        }
        // Readers take the file while they hold the index's read lock, and
        // the index no longer points here.
        self.segs.write().unwrap().remove(&seg);
        self.space.lock().unwrap().bytes.remove(&seg);
        let _ = std::fs::remove_file(seg_path(&self.dir, seg));
        self.busy.store(false, Ordering::Release);
        true
    }
}

impl HashLog {
    pub fn open(dir: &Path) -> HashLog {
        let file = open_seg(dir, 0);
        let mut segs = HashMap::new();
        segs.insert(0, file.clone());
        let inner = Arc::new(Inner {
            dir: dir.to_path_buf(),
            index: RwLock::new(BTreeMap::new()),
            segs: RwLock::new(segs),
            w: Mutex::new(Writer {
                seg: 0,
                file,
                len: 0,
                buf: Vec::with_capacity(1 << 20),
            }),
            space: Mutex::new(Space::default()),
            busy: AtomicBool::new(false),
        });
        let stop = Arc::new(AtomicBool::new(false));
        let gc = {
            let (inner, stop) = (inner.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    if !inner.collect() {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            })
        };
        HashLog {
            inner,
            stop,
            gc: Mutex::new(Some(gc)),
        }
    }

    pub fn write_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]) {
        let pairs: Vec<(&[u8], &[u8])> = kvs.iter().map(|(k, v)| (&k[..], &v[..])).collect();
        let locs = self.inner.append(&pairs);
        let keys: Vec<&[u8]> = kvs.iter().map(|(k, _)| &k[..]).collect();
        self.inner.install(&keys, &locs, None);
    }

    pub fn get(&self, key: &[u8]) -> bool {
        let found = {
            let index = self.inner.index.read().unwrap();
            index
                .get(key)
                .map(|l| (*l, self.inner.segs.read().unwrap()[&l.seg].clone()))
        };
        match found {
            Some((l, f)) => {
                let mut v = Vec::new();
                self.inner.read(l, &f, &mut v);
                true
            }
            None => false,
        }
    }

    pub fn scan(&self, lo: &[u8], n: usize) -> usize {
        let places: Vec<(Loc, Arc<File>)> = {
            let index = self.inner.index.read().unwrap();
            let segs = self.inner.segs.read().unwrap();
            index
                .range(lo.to_vec()..)
                .take(n)
                .map(|(_, l)| (*l, segs[&l.seg].clone()))
                .collect()
        };
        let mut v = Vec::new();
        for (l, f) in &places {
            self.inner.read(*l, f, &mut v);
        }
        places.len()
    }

    pub fn settle(&self) {
        let mut quiet = 0;
        while quiet < 5 {
            let idle = !self.inner.busy.load(Ordering::Acquire);
            quiet = if idle { quiet + 1 } else { 0 };
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn shape(&self) -> String {
        let s = self.inner.space.lock().unwrap();
        let (live, total) = s
            .bytes
            .values()
            .fold((0, 0), |a, (l, t)| (a.0 + l, a.1 + t));
        format!(
            "   {} segments, {} MiB live of {} MiB, {} keys in memory",
            s.bytes.len(),
            live >> 20,
            total >> 20,
            self.inner.index.read().unwrap().len()
        )
    }
}

impl Drop for HashLog {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.gc.lock().unwrap().take() {
            h.join().unwrap();
        }
    }
}
