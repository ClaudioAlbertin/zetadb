//! What a run costs: the CPU time, memory and disk traffic of every
//! database container and of the load generator's own, over the measured
//! window. All of it is counted by the kernel for each container (cgroup
//! v2), so it is the same measure for every database (R-PERF-5).

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::cli::Config;

/// The load generator's own cgroup, as a container sees it.
const OWN: &str = "/sys/fs/cgroup";
/// How often memory is read. The kernel keeps only the peak since a
/// container started, which loading the data may have set.
const SAMPLE_EVERY: Duration = Duration::from_secs(1);

/// What one database container used during the measured window.
#[derive(Debug, PartialEq)]
pub struct Usage {
    pub node: String,
    pub cpu_us: u64,
    /// The most memory it held at once, without `cached`.
    pub memory: u64,
    /// The most that the kernel held of its files at once, which it gives
    /// up when a program needs the memory.
    pub cached: u64,
    pub written: u64,
    pub read: u64,
}

/// What all containers used.
pub struct Window {
    pub secs: f64,
    pub nodes: Vec<Usage>,
    pub generator_cpu_us: u64,
}

impl Window {
    /// The fields of a result.
    pub fn json(&self) -> Value {
        let nodes: Vec<Value> = self
            .nodes
            .iter()
            .map(|u| {
                json!({
                    "node": u.node,
                    "cpu_us": u.cpu_us,
                    "memory_bytes": u.memory,
                    "cached_bytes": u.cached,
                    "written_bytes": u.written,
                    "read_bytes": u.read,
                })
            })
            .collect();
        json!({ "secs": self.secs, "nodes": nodes, "generator_cpu_us": self.generator_cpu_us })
    }
}

/// Watch the containers named with `--usage` over the measured window.
/// `None` if none is, or if one cannot be read, which is said on stderr.
pub async fn during(cfg: &Config) -> Option<Window> {
    if cfg.usage.is_empty() {
        return None;
    }
    match watch(cfg, Path::new(OWN)).await {
        Ok(w) => Some(w),
        Err(e) => {
            eprintln!("no CPU, memory and disk use recorded: {e}");
            None
        }
    }
}

/// `own` is the load generator's own cgroup.
async fn watch(cfg: &Config, own: &Path) -> Result<Window, String> {
    tokio::time::sleep(cfg.warmup).await;
    let from = Instant::now();
    let own0 = cpu(own)?;
    let before = cfg
        .usage
        .iter()
        .map(|(_, dir)| Ok((cpu(Path::new(dir))?, disk(Path::new(dir))?)))
        .collect::<Result<Vec<_>, String>>()?;
    let mut most = vec![(0, 0); cfg.usage.len()];
    loop {
        for ((_, dir), most) in cfg.usage.iter().zip(&mut most) {
            let (memory, cached) = memory(Path::new(dir))?;
            *most = (most.0.max(memory), most.1.max(cached));
        }
        let left = cfg.duration.saturating_sub(from.elapsed());
        if left.is_zero() {
            break;
        }
        tokio::time::sleep(left.min(SAMPLE_EVERY)).await;
    }
    let mut nodes = Vec::new();
    for (((node, dir), (cpu0, disk0)), (memory, cached)) in cfg.usage.iter().zip(before).zip(most) {
        let dir = Path::new(dir);
        let (read, written) = busiest(&disk0, &disk(dir)?);
        nodes.push(Usage {
            node: node.clone(),
            cpu_us: cpu(dir)?.saturating_sub(cpu0),
            memory,
            cached,
            written,
            read,
        });
    }
    Ok(Window {
        secs: from.elapsed().as_secs_f64(),
        nodes,
        generator_cpu_us: cpu(own)?.saturating_sub(own0),
    })
}

fn text(dir: &Path, file: &str) -> Result<String, String> {
    let path = dir.join(file);
    std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))
}

/// The value of `key` in a file of `key value` lines.
fn field(text: &str, key: &str) -> Option<u64> {
    text.lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(' '))
        .and_then(|v| v.trim().parse().ok())
}

/// The CPU time used so far, in microseconds.
fn cpu(dir: &Path) -> Result<u64, String> {
    field(&text(dir, "cpu.stat")?, "usage_usec").ok_or(format!("{}: no CPU time", dir.display()))
}

/// The memory in use now: held by the programs, and cached files. Memory
/// that processes share, such as Postgres's buffers, is counted with the
/// files by the kernel, but is the programs'.
fn memory(dir: &Path) -> Result<(u64, u64), String> {
    let all = text(dir, "memory.current")?;
    let stat = text(dir, "memory.stat")?;
    let (Ok(all), Some(file), Some(shared)) = (
        all.trim().parse::<u64>(),
        field(&stat, "file"),
        field(&stat, "shmem"),
    ) else {
        return Err(format!("{}: no memory use", dir.display()));
    };
    let cached = file.saturating_sub(shared);
    Ok((all.saturating_sub(cached), cached))
}

/// The bytes read and written so far, by device.
type Disk = BTreeMap<String, (u64, u64)>;

fn disk(dir: &Path) -> Result<Disk, String> {
    Ok(devices(&text(dir, "io.stat")?))
}

/// The lines of `io.stat`: `259:1 rbytes=1 wbytes=2 rios=3 ...`. A
/// container that has not touched a disk has none.
fn devices(stat: &str) -> Disk {
    let mut all = Disk::new();
    for line in stat.lines() {
        let mut words = line.split_whitespace();
        let Some(device) = words.next() else { continue };
        let (mut read, mut written) = (0, 0);
        for w in words {
            match w.split_once('=') {
                Some(("rbytes", n)) => read = n.parse().unwrap_or(0),
                Some(("wbytes", n)) => written = n.parse().unwrap_or(0),
                _ => {}
            }
        }
        all.insert(device.to_string(), (read, written));
    }
    all
}

/// What the busiest device read and wrote in between. Not the sum: a disk
/// under encryption or a volume manager counts the same bytes again.
fn busiest(before: &Disk, after: &Disk) -> (u64, u64) {
    after
        .iter()
        .map(|(device, &(read, written))| {
            let (r, w) = before.get(device).copied().unwrap_or_default();
            (read.saturating_sub(r), written.saturating_sub(w))
        })
        .max_by_key(|(read, written)| read + written)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-PERF-5
    #[test]
    fn shared_memory_is_the_programs_and_cached_files_are_not() {
        let dir = std::env::temp_dir().join(format!("zeta-bench-usage-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let put = |f: &str, s: &str| std::fs::write(dir.join(f), s).unwrap();
        put("memory.current", "1000\n");
        // `file_mapped` must not be taken for `file`.
        put(
            "memory.stat",
            "anon 300\nfile_mapped 7\nfile 600\nshmem 250\n",
        );
        put("cpu.stat", "usage_usec 5074\nuser_usec 415\n");
        assert_eq!(memory(&dir), Ok((650, 350)));
        assert_eq!(cpu(&dir), Ok(5074));
        put("memory.stat", "anon 300\n");
        assert!(memory(&dir).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(cpu(&dir).is_err());
    }

    // spec: R-PERF-5
    #[tokio::test]
    async fn only_the_measured_window_counts() {
        let dir = std::env::temp_dir().join(format!("zeta-bench-window-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let put = |cpu: u64, memory: u64, written: u64| {
            let write = |f: &str, s: String| std::fs::write(dir.join(f), s).unwrap();
            write("cpu.stat", format!("usage_usec {cpu}\n"));
            write("memory.current", format!("{memory}\n"));
            write("memory.stat", "file 0\nshmem 0\n".into());
            write("io.stat", format!("259:1 rbytes=0 wbytes={written}\n"));
        };
        let node = format!("n={}", dir.display());
        let args = ["--target", "zeta", "--usage", &node].map(String::from);
        let mut cfg = crate::cli::parse(&args).unwrap();
        cfg.warmup = Duration::from_millis(400);
        cfg.duration = Duration::from_millis(800);
        put(1, 9000, 1);
        let counters = async {
            // Loading and warming up, then the measured window.
            tokio::time::sleep(Duration::from_millis(100)).await;
            put(100, 700, 1000);
            tokio::time::sleep(Duration::from_millis(600)).await;
            put(150, 500, 1300);
        };
        let (window, ()) = tokio::join!(watch(&cfg, &dir), counters);
        std::fs::remove_dir_all(&dir).unwrap();
        let window = window.unwrap();
        assert!(window.secs >= 0.8);
        assert_eq!(window.generator_cpu_us, 50);
        let want = Usage {
            node: "n".into(),
            cpu_us: 50,
            memory: 700,
            cached: 0,
            written: 300,
            read: 0,
        };
        assert_eq!(window.nodes, [want]);
    }

    // spec: R-PERF-5
    #[test]
    fn a_disk_under_another_is_counted_once() {
        let before = devices("259:1 rbytes=10 wbytes=20 rios=1 wios=2 dbytes=0 dios=0\n");
        let after = devices(
            "259:1 rbytes=15 wbytes=120 rios=1 wios=2 dbytes=0 dios=0\n\
             253:0 rbytes=5 wbytes=90 rios=1 wios=2\n",
        );
        assert_eq!(busiest(&before, &after), (5, 100));
        assert_eq!(busiest(&after, &after), (0, 0));
        assert_eq!(busiest(&devices(""), &devices("")), (0, 0));
    }
}
