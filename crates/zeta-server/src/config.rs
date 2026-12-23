//! What a node is started with: its settings, and how the command line
//! and a StatefulSet give them.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use zeta_core::limits::{DEFAULT_MAX_VALUE_BYTES, MAX_VALUE_BYTES};
use zeta_core::{DbOptions, Error, layout};
use zeta_proto::MAX_FRAME_BODY;
use zeta_replica::membership::slot_of;
use zeta_replica::{Ack, Tuning};

use crate::net::MAX_PEER_FRAME;

/// A node's settings.
#[derive(Clone, Debug)]
pub struct Config {
    /// This node's id, 1-based, unique in the group.
    pub id: u64,
    pub listen: SocketAddr,
    /// Every voter's id and address (clients and peers use the same
    /// address), including this node. Empty: a single-node group.
    pub peers: BTreeMap<u64, String>,
    /// Directory for the Raft log and the state machine.
    pub data: PathBuf,
    /// Directory for the Raft log instead, if set: a volume of its own
    /// keeps the state machine's background writes from slowing the log's
    /// fsyncs (E-0094). Must stay with its data directory.
    pub log_dir: Option<PathBuf>,
    pub db: DbOptions,
    /// Capacity of the replica thread's input queue, and the most client
    /// requests a node works on at once, on any path (R-LAT-2).
    pub input_queue: usize,
    /// Most write operations, and bytes, proposed in one log entry.
    pub max_batch: usize,
    pub max_batch_bytes: usize,
    pub max_inflight_per_conn: usize,
    /// Client connections served at once (R-LAT-2); peers' do not count.
    /// Not a setting operators see; tests shrink it.
    pub max_client_conns: usize,
    /// Deadline for requests that do not set one.
    pub default_timeout: Duration,
    /// Raft tick. Elections take 10 to 20 ticks.
    pub tick: Duration,
    /// Internal sizes (not configuration, R-K8S-4): tests shrink them to
    /// exercise checkpoints and snapshots.
    pub tuning: Tuning,
    /// The cluster's ranges, the same on every node and fixed when the
    /// cluster is created: a node refuses to start on data written with
    /// another count. Provisional: splits (M4) replace it.
    pub ranges: u32,
    /// Replica threads: 0 (the default) for one per core, up to one per
    /// range (R-PERF-4). Not a setting operators see; tests fix it.
    pub replica_threads: u32,
    /// Where the admin endpoint listens (R-WIRE-3): health, readiness,
    /// metrics and status. `None`: no endpoint.
    pub admin: Option<SocketAddr>,
    /// Whether a keyspace created without saying keeps a change feed
    /// (R-CDC-5). The cluster's setting: give every node the same.
    pub changes: bool,
    /// The zone this node runs in (R-K8S-3), if known: see [`zone`].
    pub zone: Option<String>,
    /// How long change feeds keep delete markers (R-CDC-5); `None` for
    /// the default day. Each log entry carries its leader's value, so
    /// nodes may differ while it is being changed.
    pub cdc_retention: Option<Duration>,
    /// The longest value a request may write or compare with (R-DATA-8), up
    /// to [`MAX_VALUE_BYTES`]. The node that runs the request checks it, so
    /// give every node the same.
    pub max_value_bytes: usize,
    /// When a write counts as held by a replica (E-0185, E-0189): durable
    /// on disk (the default), or in process memory with `Ack::Memory`,
    /// for the whole node. Provisional: the
    /// proposal makes it a keyspace's choice.
    pub ack: Ack,
}

impl Config {
    /// Every founding slot: the peers', or this node's own when alone.
    pub(crate) fn slots(&self) -> Vec<u64> {
        if self.peers.is_empty() {
            vec![self.id]
        } else {
            self.peers.keys().copied().collect()
        }
    }

    /// Refuse settings a node cannot run with.
    pub(crate) fn check(&self) -> Result<(), Error> {
        if self
            .cdc_retention
            .is_some_and(|r| r < Duration::from_secs(60))
        {
            return Err(Error::InvalidArgument(
                "the change feed retention must be at least a minute".into(),
            ));
        }
        if !(1..=MAX_VALUE_BYTES).contains(&self.max_value_bytes) {
            return Err(Error::InvalidArgument(format!(
                "the maximum value size must be at most {} MiB, and not zero",
                MAX_VALUE_BYTES >> 20
            )));
        }
        // The largest frame this node sends must fit what its peers accept:
        // an append of up to `max_msg_bytes` of entries plus one more entry
        // (a batch, plus the request that overflowed it), or a snapshot
        // chunk plus one record.
        let append = self.tuning.max_msg_bytes as usize + self.max_batch_bytes + MAX_FRAME_BODY;
        let chunk = self.tuning.snapshot_chunk_bytes + MAX_FRAME_BODY;
        if append.max(chunk) + (1 << 20) > MAX_PEER_FRAME {
            return Err(Error::InvalidArgument(format!(
                "peer frames of up to {} bytes would exceed the {MAX_PEER_FRAME}-byte limit",
                append.max(chunk)
            )));
        }
        if self.ranges == 0 || self.ranges > layout::MAX_RANGES {
            return Err(Error::InvalidArgument(format!(
                "a cluster has 1 to {} ranges",
                layout::MAX_RANGES
            )));
        }
        let slots = self.slots();
        if !slots.contains(&self.id) || slots.iter().any(|&s| s == 0 || s != slot_of(s)) {
            return Err(Error::InvalidArgument(format!(
                "node id {} is not among the peers (1 to {})",
                self.id,
                slot_of(u64::MAX)
            )));
        }
        Ok(())
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            id: 1,
            listen: "127.0.0.1:7400".parse().expect("valid address"),
            peers: BTreeMap::new(),
            data: PathBuf::from("zeta-data"),
            log_dir: None,
            db: DbOptions::default(),
            input_queue: 16384,
            max_batch: 1024,
            max_batch_bytes: 4 << 20,
            max_inflight_per_conn: 1024,
            max_client_conns: 4096,
            default_timeout: Duration::from_secs(5),
            tick: Duration::from_millis(100),
            tuning: Tuning::default(),
            ranges: 1,
            replica_threads: 0,
            admin: None,
            changes: true,
            zone: None,
            cdc_retention: None,
            max_value_bytes: DEFAULT_MAX_VALUE_BYTES,
            ack: Ack::Disk,
        }
    }
}

/// A StatefulSet member's id and its peers (R-K8S-2): pod `<set>-<n>` is
/// node `n + 1`, and the cluster is pods `<set>-0` to `<set>-<size - 1>`,
/// each at `<pod>.<service>:<port>` through the headless Service's DNS.
/// Every member derives the same voters from the StatefulSet's name and
/// size alone, so no partial view of the cluster can form a second one.
pub fn stateful_set_peers(
    pod: &str,
    service: &str,
    size: u32,
    port: u16,
) -> Result<(u64, BTreeMap<u64, String>), String> {
    let (set, ordinal) = pod
        .rsplit_once('-')
        .ok_or_else(|| format!("pod name {pod:?} does not end in -<ordinal>"))?;
    let ordinal: u32 = ordinal
        .parse()
        .map_err(|_| format!("pod name {pod:?} does not end in -<ordinal>"))?;
    if set.is_empty() || service.is_empty() {
        return Err("a StatefulSet member needs its set's name and its Service".into());
    }
    if size == 0 {
        return Err("the cluster size must be at least 1".into());
    }
    if ordinal >= size {
        return Err(format!(
            "pod {pod} is beyond the cluster's {size} members: a cluster cannot grow \
             after it was created until membership changes exist"
        ));
    }
    let peers = (0..size)
        .map(|i| (u64::from(i) + 1, format!("{set}-{i}.{service}:{port}")))
        .collect();
    Ok((u64::from(ordinal) + 1, peers))
}

/// The change feed retention, in milliseconds, for `--cdc-retention`; 0
/// for the default day (R-CDC-5).
pub(crate) fn retention_ms(r: Option<Duration>) -> u64 {
    r.map_or(0, |d| d.as_millis().clamp(1, u64::MAX as u128) as u64)
}

/// Parse a duration such as `90m`, `24h`, `7d` or `3600s`.
pub fn parse_duration(s: &str) -> Option<Duration> {
    let split = s.find(|c: char| !c.is_ascii_digit())?;
    let (n, unit) = s.split_at(split);
    let n: u64 = n.parse().ok()?;
    let secs = match unit {
        "s" => n,
        "m" => n.checked_mul(60)?,
        "h" => n.checked_mul(3600)?,
        "d" => n.checked_mul(86_400)?,
        _ => return None,
    };
    Some(Duration::from_secs(secs))
}

/// Parse a size such as `512KiB` or `2MiB`; `2Mi`, as Kubernetes writes
/// it, is the same.
pub fn parse_size(s: &str) -> Option<usize> {
    let s = s.strip_suffix('B').unwrap_or(s);
    let (n, unit) = match s.strip_suffix("Ki") {
        Some(n) => (n, 1 << 10),
        None => (s.strip_suffix("Mi")?, 1 << 20),
    };
    // `parse` alone would take a sign.
    if !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    n.parse::<usize>().ok()?.checked_mul(unit)
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-K8S-2
    #[test]
    fn stateful_set_members_derive_the_same_voters() {
        let (id, peers) = super::stateful_set_peers("zeta-2", "zeta-peers", 3, 7400).unwrap();
        assert_eq!(id, 3);
        assert_eq!(
            peers.into_iter().collect::<Vec<_>>(),
            vec![
                (1, "zeta-0.zeta-peers:7400".to_string()),
                (2, "zeta-1.zeta-peers:7400".to_string()),
                (3, "zeta-2.zeta-peers:7400".to_string()),
            ]
        );
        // A set name with dashes keeps them.
        let (id, peers) = super::stateful_set_peers("my-db-0", "svc", 1, 1).unwrap();
        assert_eq!((id, peers[&1].as_str()), (1, "my-db-0.svc:1"));
        // A pod beyond the size the cluster was created with is refused.
        assert!(super::stateful_set_peers("zeta-3", "zeta-peers", 3, 7400).is_err());
        assert!(super::stateful_set_peers("zeta", "zeta-peers", 3, 7400).is_err());
        assert!(super::stateful_set_peers("zeta-x", "zeta-peers", 3, 7400).is_err());
        assert!(super::stateful_set_peers("zeta-0", "zeta-peers", 0, 7400).is_err());
    }

    #[test]
    fn parses_durations_and_sizes() {
        assert_eq!(parse_duration("90m"), Some(Duration::from_secs(5400)));
        assert_eq!(parse_duration("24h"), Some(Duration::from_secs(86_400)));
        assert_eq!(parse_duration("7d"), Some(Duration::from_secs(604_800)));
        assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
        for bad in ["", "h", "10", "10x", "1.5h", "-1h"] {
            assert_eq!(parse_duration(bad), None, "{bad}");
        }
        assert_eq!(parse_size("512KiB"), Some(512 << 10));
        assert_eq!(parse_size("2MiB"), Some(2 << 20));
        assert_eq!(parse_size("2Mi"), Some(2 << 20));
        for bad in [
            "", "MiB", "10", "2MB", "2M", "1.5MiB", "-1MiB", "+1MiB", "1B",
        ] {
            assert_eq!(parse_size(bad), None, "{bad}");
        }
        assert_eq!(retention_ms(None), 0);
        assert_eq!(retention_ms(Some(Duration::from_secs(60))), 60_000);
    }
}
