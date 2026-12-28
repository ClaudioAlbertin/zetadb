//! The node's directories: checks that they belong together and to this
//! node, and the record of a clean stop.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use zeta_core::Error;

use crate::config::Config;
use crate::join::NODE_FILE;
use crate::{logwriter, unavailable};

/// `Ack::Memory` (E-0189): a graceful stop waits for the log to be
/// durable, then leaves a `CLEAN` file, so that the next start need not
/// treat the log as possibly missing what it acknowledged.
pub(crate) struct CleanStop {
    pub(crate) recovery: Arc<Recovery>,
    pub(crate) log: Arc<logwriter::ThreadWriter>,
    pub(crate) dir: PathBuf,
}

/// Whether `dir` holds a file whose name starts with `prefix`.
fn holds(dir: &std::path::Path, prefix: &str) -> bool {
    std::fs::read_dir(dir).is_ok_and(|d| {
        d.flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with(prefix))
    })
}

/// With the log in a directory of its own, refuse to start on two
/// directories that do not belong together: a log left behind in the data
/// directory (`--log-dir` added to an existing node), or state with no log
/// or a log with no state (a lost, empty or wrong volume). A node started
/// on either would forget its votes or acknowledged writes (E-0094).
pub(crate) fn check_log_dir(cfg: &Config) -> Result<(), Error> {
    let Some(log_dir) = &cfg.log_dir else {
        return Ok(());
    };
    let same = |a: &std::path::Path, b: &std::path::Path| {
        a == b
            || a.canonicalize()
                .ok()
                .is_some_and(|a| b.canonicalize().ok() == Some(a))
    };
    if same(log_dir, &cfg.data) {
        return Ok(());
    }
    let refuse = |why: String| {
        Err(Error::InvalidArgument(format!(
            "{why}; the data directory {} and the log directory {} must be used \
             together (a node that never held data may start over with both empty)",
            cfg.data.display(),
            log_dir.display()
        )))
    };
    if holds(&cfg.data, "raft-") {
        return refuse(
            "the data directory holds log segments (raft-*.log): move them to the log directory"
                .into(),
        );
    }
    match (holds(&cfg.data, "state-"), holds(log_dir, "raft-")) {
        (true, false) => refuse("the data directory has state but the log directory no log".into()),
        (false, true) => {
            refuse("the log directory has a log but the data directory no state".into())
        }
        _ => Ok(()),
    }
}

/// With the log apart, mark both directories with one random store id
/// when they are new, and refuse two that carry different ones: each
/// holds a valid store, but of different nodes or clusters, and the state
/// would be replayed against another node's log.
pub(crate) fn pair_log_dir(cfg: &Config) -> Result<(), Error> {
    let Some(log_dir) = &cfg.log_dir else {
        return Ok(());
    };
    let read = |dir: &std::path::Path| -> Result<Option<String>, Error> {
        match std::fs::read_to_string(dir.join("STORE")) {
            Ok(s) => Ok(Some(s.trim().to_string())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(unavailable(e)),
        }
    };
    let (data, log) = (read(&cfg.data)?, read(log_dir)?);
    let id = match (&data, &log) {
        (Some(d), Some(l)) if d == l => return Ok(()),
        (Some(d), Some(l)) => {
            return Err(Error::InvalidArgument(format!(
                "the data directory {} belongs to store {d} and the log directory {} to store {l}: \
                 they are not one node's",
                cfg.data.display(),
                log_dir.display()
            )));
        }
        // One side marked: the other is new (check_log_dir refused state
        // without a log and a log without state).
        (Some(id), None) | (None, Some(id)) => id.clone(),
        (None, None) => {
            use std::hash::BuildHasher;
            let r = std::collections::hash_map::RandomState::new().hash_one(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos()),
            );
            format!("{r:016x}")
        }
    };
    if data.is_none() {
        write_file(&cfg.data, "STORE", &format!("{id}\n"))?;
    }
    if log.is_none() {
        write_file(log_dir, "STORE", &format!("{id}\n"))?;
    }
    Ok(())
}

/// Refuse to start on data written with another number of groups: the
/// keyspaces would map to other groups. The count is kept in the data
/// directory's `GROUPS` file, written before any data is. Settings that name no
/// count take that one; on a node that is still to found or join a cluster they
/// stay without, until it knows ([`identity`](crate::join::identity)).
pub(crate) fn check_groups(cfg: &mut Config) -> Result<(), Error> {
    // Until then, it may be started again with other settings.
    let settled = has_data(cfg) || cfg.data.join(NODE_FILE).exists();
    let path = cfg.data.join("GROUPS");
    let existing = match std::fs::read_to_string(&path) {
        Ok(s) => Some(s.trim().parse::<u32>().map_err(|_| {
            Error::Corruption(format!("{} does not hold a group count", path.display()))
        })?),
        // Data, if any log segment or engine file is there. Anything else
        // (`lost+found` on a fresh volume, a `GROUPS.tmp` from a crash
        // during the first start) is not.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // One that has only recorded what it founds goes by its settings.
            if has_data(cfg) || settled && cfg.groups == 0 {
                return Err(Error::Corruption(format!(
                    "{} holds data but no GROUPS file, which says how many groups it has",
                    cfg.data.display()
                )));
            }
            None
        }
        Err(e) => return Err(unavailable(e)),
    };
    match existing {
        Some(n) if settled && cfg.groups == 0 => {
            cfg.groups = n;
            Ok(())
        }
        _ if cfg.groups == 0 => Ok(()),
        Some(n) if n != cfg.groups && settled => Err(Error::InvalidArgument(format!(
            "the data in {} has {n} groups, not {}",
            cfg.data.display(),
            cfg.groups
        ))),
        Some(n) if n == cfg.groups => Ok(()),
        _ => {
            use std::io::Write;
            std::fs::create_dir_all(&cfg.data).map_err(unavailable)?;
            let tmp = cfg.data.join("GROUPS.tmp");
            let mut f = std::fs::File::create(&tmp).map_err(unavailable)?;
            writeln!(f, "{}", cfg.groups).map_err(unavailable)?;
            f.sync_all().map_err(unavailable)?;
            std::fs::rename(&tmp, &path).map_err(unavailable)?;
            std::fs::File::open(&cfg.data)
                .and_then(|d| d.sync_all())
                .map_err(unavailable)
        }
    }
}

/// Whether the data or log directory holds data already: a log segment or
/// an engine file.
pub(crate) fn has_data(cfg: &Config) -> bool {
    std::iter::once(&cfg.data).chain(&cfg.log_dir).any(|dir| {
        std::fs::read_dir(dir).is_ok_and(|d| {
            d.flatten().any(|e| {
                let n = e.file_name();
                let n = n.to_string_lossy();
                n.starts_with("raft-") || n.starts_with("state-")
            })
        })
    })
}

/// In a node's data directory once the node learns it was removed from
/// the cluster (R-REPL-4b): it then refuses to start with that data. The
/// removal may not be durable in its state yet, and nothing reaches a
/// removed node to tell it again.
pub(crate) const REMOVED_FILE: &str = "REMOVED";

pub(crate) fn removed_error(slot: u64) -> Error {
    Error::InvalidArgument(format!(
        "node {slot} was removed from the cluster; to bring it back, admit it \
         and start it with empty data"
    ))
}

/// Whether this node may have lost log entries it acknowledged
/// (`Ack::Memory`, E-0189): those may have been only in the process's
/// memory, so any start that does not follow a clean stop may have lost
/// some. A clean stop leaves a `CLEAN` file in the data directory, which
/// is removed, durably, before anything else is acknowledged. A node on
/// new data has nothing to forget.
///
/// The returned [`Recovery`] counts the replicas still recovering; a
/// clean stop before they all have leaves no `CLEAN` file, so the next
/// start is still treated as forgetful.
pub(crate) fn forgetful(cfg: &Config) -> Result<(bool, Arc<Recovery>), Error> {
    let clean = cfg.data.join("CLEAN");
    let was_clean = match std::fs::remove_file(&clean) {
        Ok(()) => {
            std::fs::File::open(&cfg.data)
                .and_then(|d| d.sync_all())
                .map_err(unavailable)?;
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(unavailable(e)),
    };
    let forgetful = has_data(cfg) && !was_clean;
    let recovering = if forgetful {
        u64::from(cfg.all_groups())
    } else {
        0
    };
    if forgetful {
        tracing::warn!(
            "this node did not stop cleanly, so it may lack writes it acknowledged: \
             not ready until it has them from the leaders"
        );
    }
    Ok((
        forgetful,
        Arc::new(Recovery {
            recovering: AtomicU64::new(recovering),
        }),
    ))
}

/// How many of the node's replicas are still recovering from a start
/// that did not follow a clean stop.
pub(crate) struct Recovery {
    pub(crate) recovering: AtomicU64,
}

impl Recovery {
    /// Whether a group is still recovering.
    pub(crate) fn any(&self) -> bool {
        self.recovering.load(Ordering::Acquire) > 0
    }

    pub(crate) fn recovered(&self) {
        let before = self
            .recovering
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
        if before == Ok(1) {
            tracing::info!("recovered from the unclean stop");
        }
    }
}

impl CleanStop {
    /// After the replica threads have stopped: wait for the log to be
    /// durable, then record the clean stop, unless a replica was still
    /// recovering. Bounded: a disk that does not answer leaves no record,
    /// and the next start is treated as forgetful, which is safe.
    pub(crate) async fn finish(&self) {
        if self.recovery.any() {
            return;
        }
        let log = self.log.clone();
        let synced = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || zeta_replica::log::LogWriter::wait_all(&*log)),
        )
        .await;
        if !matches!(synced, Ok(Ok(Ok(())))) {
            tracing::warn!("the log did not become durable in time; the next start will recover");
            return;
        }
        if let Err(e) = write_file(&self.dir, "CLEAN", "") {
            tracing::warn!(error = %e, "cannot record the clean stop");
        }
    }
}

/// Write `name` in `dir` durably, replacing it at once.
pub(crate) fn write_file(dir: &std::path::Path, name: &str, contents: &str) -> Result<(), Error> {
    use std::io::Write;
    std::fs::create_dir_all(dir).map_err(unavailable)?;
    let tmp = dir.join(format!("{name}.tmp"));
    let mut f = std::fs::File::create(&tmp).map_err(unavailable)?;
    f.write_all(contents.as_bytes()).map_err(unavailable)?;
    f.sync_all().map_err(unavailable)?;
    std::fs::rename(&tmp, dir.join(name)).map_err(unavailable)?;
    std::fs::File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(unavailable)
}
