//! What a node is started with: its settings, and how the command line
//! and a StatefulSet give them.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use zeta_core::limits::{
    DEFAULT_MAX_KEY_BYTES, DEFAULT_MAX_VALUE_BYTES, MAX_KEY_BYTES, MAX_VALUE_BYTES,
};
use zeta_core::{DbOptions, Error};
use zeta_replica::membership::slot_of;
use zeta_replica::order::MAX_GROUPS;
use zeta_replica::{Ack, Tuning};

use crate::export;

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
    pub max_inflight_per_conn: usize,
    /// Client connections served at once (R-LAT-2); peers' do not count.
    pub max_client_conns: usize,
    /// Most bytes of client requests waiting in the input queue or the
    /// pacer, unless that holds too few ([`Config::request_budget`]).
    pub max_queued_bytes: usize,
    /// Change feed pages read at once (R-CDC-6).
    pub max_feed_reads: usize,
    /// Raft tick. Elections take 10 to 20 ticks.
    pub tick: Duration,
    /// Internal sizes, of which only `max_log_bytes` is a setting: tests
    /// shrink them to exercise checkpoints and snapshots.
    pub tuning: Tuning,
    /// The groups that keyspaces are spread over, besides the meta group. The
    /// cluster is founded with it: give every founder the same. 0 is as many
    /// as nodes that found it (E-0322). Later the table of placements holds it
    /// (R-PART-5).
    pub groups: u32,
    /// How many nodes hold a replica of each group (R-HA-1), or all nodes
    /// if there are fewer. The cluster is founded with it: give every node
    /// the same. Later the table of placements holds it (R-PART-7).
    pub replication_factor: usize,
    /// Replica threads: 0 (the default) for one per core (R-PERF-4). Not a
    /// setting operators see; tests fix it.
    pub replica_threads: u32,
    /// Where the admin endpoint listens (R-WIRE-3): health, readiness,
    /// metrics and status. `None`: no endpoint.
    pub admin: Option<SocketAddr>,
    /// Whether a keyspace created without saying keeps a change feed
    /// (R-CDC-5). The cluster's setting: give every node the same.
    pub changes: bool,
    /// The zone this node runs in (R-K8S-3), if known: see [`zone`].
    pub zone: Option<String>,
    /// The region this node runs in, likewise.
    pub region: Option<String>,
    /// How long change feeds keep delete markers (R-CDC-5), and about how
    /// much all of them may take on the node: whichever is less. With
    /// neither, a day; with a size alone, no time. Each log entry carries
    /// what its leader made of them, so nodes may differ while they are
    /// being changed.
    pub cdc_retention: Option<Duration>,
    pub cdc_retention_bytes: Option<u64>,
    /// The longest key a request may store, primary or index, as encoded
    /// (R-DATA-8), up to [`MAX_KEY_BYTES`]. Checked like the next one.
    pub max_key_bytes: usize,
    /// The longest value a request may write or compare with (R-DATA-8), up
    /// to [`MAX_VALUE_BYTES`]. The node that runs the request checks it, so
    /// give every node the same. The sizes of requests and of the budgets
    /// they wait in follow from it.
    pub max_value_bytes: usize,
    /// When a write counts as held by a replica (E-0185, E-0189): durable
    /// on disk (the default), or in process memory with `Ack::Memory`,
    /// for the whole node. Provisional: the
    /// proposal makes it a keyspace's choice.
    pub ack: Ack,
    /// The OpenTelemetry collector to send traces to (R-OBS-6), such as
    /// `http://collector:4318`; none by default.
    pub trace_collector: Option<String>,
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

    /// The largest request this node takes from a client.
    pub(crate) fn max_request_bytes(&self) -> usize {
        zeta_proto::max_request_bytes(self.max_value_bytes)
    }

    /// The most requests on the node that wait for a change feed to have
    /// something (R-CDC-6). Each holds a place among those that its connection and the
    /// node may have in hand: half of them stay free for others, whichever
    /// connections these came on.
    pub(crate) fn max_feed_waits(&self) -> usize {
        self.max_inflight_per_conn.min(self.input_queue) / 2
    }

    /// Room for some of the largest requests in a budget of `bytes` that
    /// all of them share.
    pub(crate) fn request_budget(&self, bytes: usize) -> usize {
        bytes.max(2 * self.max_request_bytes())
    }

    /// Collect up to `bytes` of writes in memory before writing them out as
    /// sorted files. A group's checkpoints would write them out earlier, so
    /// they wait as long.
    pub fn set_write_buffer(&mut self, bytes: usize) {
        self.db.memtable_bytes = bytes;
        self.tuning.checkpoint_bytes = bytes as u64;
    }

    /// The longest change feeds keep delete markers, in milliseconds.
    pub(crate) fn retention_ms(&self) -> u64 {
        match (self.cdc_retention, self.cdc_retention_bytes) {
            (Some(d), _) => d.as_millis().try_into().unwrap_or(u64::MAX),
            (None, Some(_)) => u64::MAX,
            (None, None) => zeta_core::CDC_RETENTION_MS,
        }
    }

    /// Every group of a cluster that this node founds: the meta group (group 0,
    /// R-PART-6) and those that keyspaces are spread over.
    pub(crate) fn founding_groups(&self) -> u32 {
        match self.groups {
            0 => (self.peers.len() as u32).clamp(1, MAX_GROUPS - 1) + 1,
            n => n + 1,
        }
    }

    /// Refuse settings a node cannot run with.
    pub(crate) fn check(&self) -> Result<(), Error> {
        let counts = [
            self.input_queue,
            self.max_inflight_per_conn,
            self.max_client_conns,
            self.max_feed_reads,
        ];
        if counts.contains(&0) {
            return Err(Error::InvalidArgument(
                "a node must take at least one connection, request and change feed page".into(),
            ));
        }
        // A snapshot this close to the end of the history cannot be held.
        if self.db.history_ms < 2 * zeta_core::db::PIN_MARGIN_MS {
            return Err(Error::InvalidArgument(
                "the history must be kept for at least 10 seconds".into(),
            ));
        }
        if self.db.scan_idle_ms == 0 || self.db.scan_max_ms < self.db.scan_idle_ms {
            return Err(Error::InvalidArgument(
                "a scan may take at least as long as it may be idle, and not zero".into(),
            ));
        }
        if self
            .cdc_retention
            .is_some_and(|r| r < Duration::from_secs(60))
        {
            return Err(Error::InvalidArgument(
                "the change feed retention must be at least a minute".into(),
            ));
        }
        if !(1..=MAX_KEY_BYTES).contains(&self.max_key_bytes) {
            return Err(Error::InvalidArgument(format!(
                "the maximum key size must be at most {MAX_KEY_BYTES} bytes, and not zero"
            )));
        }
        if !(1..=MAX_VALUE_BYTES).contains(&self.max_value_bytes) {
            return Err(Error::InvalidArgument(format!(
                "the maximum value size must be at most {} MiB, and not zero",
                MAX_VALUE_BYTES >> 20
            )));
        }
        if self.groups >= MAX_GROUPS {
            return Err(Error::InvalidArgument(format!(
                "a cluster has 1 to {} groups",
                MAX_GROUPS - 1
            )));
        }
        if let Some(c) = &self.trace_collector
            && let Err(why) = export::endpoint(c)
        {
            return Err(Error::InvalidArgument(format!(
                "the trace collector's address is wrong: {why}"
            )));
        }
        if self.replication_factor == 0 {
            return Err(Error::InvalidArgument(
                "the replication factor is at least 1".into(),
            ));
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
            max_inflight_per_conn: 1024,
            max_client_conns: 4096,
            max_queued_bytes: 256 << 20,
            max_feed_reads: 4,
            tick: Duration::from_millis(100),
            tuning: Tuning::default(),
            groups: 0,
            replication_factor: 3,
            replica_threads: 0,
            admin: None,
            changes: true,
            zone: None,
            region: None,
            cdc_retention: None,
            cdc_retention_bytes: None,
            max_key_bytes: DEFAULT_MAX_KEY_BYTES,
            max_value_bytes: DEFAULT_MAX_VALUE_BYTES,
            ack: Ack::Disk,
            trace_collector: None,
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

/// Parse a size such as `512B`, `64KiB`, `2MiB` or `1GiB`; `2Mi`, as
/// Kubernetes writes it, is the same.
pub fn parse_size(s: &str) -> Option<usize> {
    let split = s.find(|c: char| !c.is_ascii_digit())?;
    let (n, unit) = s.split_at(split);
    let unit = match unit {
        "B" => 1,
        "Ki" | "KiB" => 1 << 10,
        "Mi" | "MiB" => 1 << 20,
        "Gi" | "GiB" => 1 << 30,
        "Ti" | "TiB" => 1 << 40,
        _ => return None,
    };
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
        assert_eq!(parse_size("65535B"), Some(65_535));
        assert_eq!(parse_size("512KiB"), Some(512 << 10));
        assert_eq!(parse_size("2MiB"), Some(2 << 20));
        assert_eq!(parse_size("2Mi"), Some(2 << 20));
        assert_eq!(parse_size("1GiB"), Some(1 << 30));
        assert_eq!(parse_size("3Ti"), Some(3 << 40));
        for bad in [
            "", "MiB", "10", "2MB", "2M", "1.5MiB", "-1MiB", "+1MiB", "+1B", "B",
        ] {
            assert_eq!(parse_size(bad), None, "{bad}");
        }
        let retention = |time: Option<u64>, bytes| {
            Config {
                cdc_retention: time.map(Duration::from_secs),
                cdc_retention_bytes: bytes,
                ..Config::default()
            }
            .retention_ms()
        };
        assert_eq!(retention(None, None), zeta_core::CDC_RETENTION_MS);
        assert_eq!(retention(Some(60), None), 60_000);
        assert_eq!(retention(Some(60), Some(1)), 60_000);
        assert_eq!(retention(None, Some(1)), u64::MAX);
    }

    // spec: R-K8S-4, R-PART-5
    #[test]
    fn settings_that_contradict_each_other_are_refused() {
        let with = |f: &dyn Fn(&mut Config)| {
            let mut c = Config::default();
            f(&mut c);
            c.check()
        };
        assert_eq!(with(&|_| ()), Ok(()));
        // The meta group comes on top (R-PART-5, R-PART-6), beside one for each
        // founder unless told otherwise.
        let founded = |peers: u64, groups| {
            let peers = (1..=peers).map(|id| (id, String::new())).collect();
            let c = Config {
                peers,
                groups,
                ..Config::default()
            };
            c.founding_groups()
        };
        assert_eq!([founded(0, 0), founded(1, 0), founded(5, 0)], [2, 2, 6]);
        assert_eq!(founded(3, 12), 13);
        assert_eq!(with(&|c| c.groups = MAX_GROUPS - 1), Ok(()));
        let refused: [&dyn Fn(&mut Config); 8] = [
            &|c| c.groups = MAX_GROUPS,
            &|c| c.max_client_conns = 0,
            &|c| c.input_queue = 0,
            &|c| c.max_inflight_per_conn = 0,
            &|c| c.max_feed_reads = 0,
            &|c| c.db.history_ms = 9_999,
            &|c| c.db.scan_idle_ms = 0,
            &|c| c.db.scan_max_ms = 59_999,
        ];
        for (i, f) in refused.iter().enumerate() {
            assert!(with(f).is_err(), "{i}");
        }
    }
}
