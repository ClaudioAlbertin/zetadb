//! The node's periodic background tasks.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use zeta_core::layout;
use zeta_proto::{ipb, pb};

use crate::ctx::Ctx;
use crate::datadir::{REMOVED_FILE, write_file};
use crate::join::probe_all;
use crate::logs::Limiter;
use crate::request::run;

/// How often a node looks at how much its change feeds' deletions take.
const DELETIONS_CHECK_EVERY: Duration = Duration::from_secs(5);

/// What is kept whatever the size: a consumer needs some time to read.
const LEAST_RETENTION_MS: u64 = 60_000;

/// Keep change feeds' delete markers within `--cdc-retention-size`
/// (R-CDC-5): while all those on this node take more, its leaders propose
/// as short a retention as leaves the newest that fit. A replica goes by
/// what its leader's node finds, which may hold other groups (T-119).
pub(crate) async fn limit_deletions(ctx: Arc<Ctx>) {
    let configured = ctx.cfg.retention_ms();
    let mut said = false;
    loop {
        let c = ctx.clone();
        // There may be a row for each minute of the retention.
        let sizes = tokio::task::spawn_blocking(move || deletion_sizes(&c)).await;
        let Ok(sizes) = sizes else { return };
        let now = zeta_core::hlc::millis(ctx.hlc.peek().max(ctx.hlc.wall()));
        let oldest = sizes.keys().next().map_or(0, |m| {
            now.saturating_sub(m.saturating_mul(zeta_core::MINUTE_MS)) / 1000
        });
        ctx.deletion_age.store(oldest, Ordering::Relaxed);
        ctx.deletion_bytes
            .store(sizes.values().sum(), Ordering::Relaxed);
        let fits = ctx
            .cfg
            .cdc_retention_bytes
            .map_or(u64::MAX, |most| fitting_ms(&sizes, most, now));
        // From then on it happens again whenever a minute more is over.
        if fits < configured && !said {
            said = true;
            tracing::info!("change feeds have reached their size: the oldest deletions go");
        }
        ctx.cdc_retention
            .store(configured.min(fits), Ordering::Relaxed);
        tokio::time::sleep(DELETIONS_CHECK_EVERY).await;
    }
}

/// How much the deletions of each minute take, in all of the node's groups.
fn deletion_sizes(ctx: &Ctx) -> BTreeMap<u64, u64> {
    let mut sizes = BTreeMap::<u64, u64>::new();
    for db in ctx.dbs.iter() {
        match db.marker_sizes() {
            Ok(s) => s
                .into_iter()
                .for_each(|(m, n)| *sizes.entry(m).or_default() += n),
            Err(e) => {
                static LOG: Limiter = Limiter::every(10);
                if let Some(skipped) = LOG.allow() {
                    tracing::warn!(error = %e, skipped, "cannot tell how much deletions take");
                }
            }
        }
    }
    sizes
}

/// How long to keep deletions at time `now` so that they take at most
/// `most` bytes: `sizes` has how much those of each minute take.
fn fitting_ms(sizes: &BTreeMap<u64, u64>, most: u64, now: u64) -> u64 {
    let mut total = 0u64;
    for (minute, n) in sizes.iter().rev() {
        total = total.saturating_add(*n);
        if total > most {
            // That minute goes, whole.
            let from = (minute + 1) * zeta_core::MINUTE_MS;
            return now.saturating_sub(from).max(LEAST_RETENTION_MS);
        }
    }
    u64::MAX
}

/// How often a node asks its peers whether it was removed.
const REMOVAL_CHECK_EVERY: Duration = Duration::from_secs(10);

/// Ask every peer, now and then, whether this node is out of the cluster for
/// good (R-REPL-4b). Only the meta group's leader says so. Told it is, the node
/// says nothing to the others any more, marks its data, and stops being ready.
pub(crate) async fn check_removed(ctx: Arc<Ctx>) {
    let ask = ipb::PeerProbe {
        slot: ctx.cfg.id,
        id: ctx.id,
        joining: false,
        addr: String::new(),
    };
    loop {
        // Those that joined later may be the only ones left.
        let mut addrs = ctx.cfg.peers.clone();
        addrs.extend(ctx.book.snapshot().into_iter().map(|(s, (a, _))| (s, a)));
        addrs.remove(&ctx.cfg.id);
        let addrs: Vec<String> = addrs.into_values().collect();
        let told = probe_all(&addrs, &ask)
            .await
            .into_iter()
            .flatten()
            .any(|r| r.removed);
        if told && !ctx.removed.load(Ordering::Acquire) {
            tracing::warn!("the meta group's leader says this node was removed from the cluster");
            // Silent first: nothing may count on data that is marked. If the
            // node stops before that, it asks again when it starts.
            ctx.removed.store(true, Ordering::Release);
            if let Err(e) = write_file(&ctx.cfg.data, REMOVED_FILE, "removed from the cluster\n") {
                tracing::error!(error = %e, "cannot mark the data as removed");
            }
            return;
        }
        // Sooner if it is only a matter of leaving the meta group.
        let soon = ctx.is_out(ctx.cfg.id);
        tokio::time::sleep(if soon {
            Duration::from_secs(1)
        } else {
            REMOVAL_CHECK_EVERY
        })
        .await;
    }
}

/// How often a node checks that the table of nodes says where it runs.
const LOCATION_REPORT_EVERY: Duration = Duration::from_secs(10);

/// Report this node's zone and region, as far as it knows them, to the table
/// of nodes (R-K8S-3, R-HA-5) whenever the table does not have them, so that a
/// zone's nodes are known even once they are down.
pub(crate) async fn report_location(ctx: Arc<Ctx>) {
    let zone = ctx.cfg.zone.clone().unwrap_or_default();
    let region = ctx.cfg.region.clone().unwrap_or_default();
    let mut pause = Duration::from_secs(1);
    loop {
        let held = ctx.dbs[layout::META_GROUP as usize]
            .nodes()
            .get(&ctx.cfg.id)
            .cloned()
            .unwrap_or_default();
        let known = |mine: &String, held: &String| mine.is_empty() || mine == held;
        if known(&zone, &held.zone) && known(&region, &held.region) {
            pause = LOCATION_REPORT_EVERY;
        } else {
            let req = pb::Request {
                id: 0,
                no_forward: false,
                op: Some(pb::request::Op::Nodes(pb::NodesRequest {
                    action: pb::nodes_request::Action::Located as i32,
                    slots: vec![ctx.cfg.id],
                    zone: zone.clone(),
                    region: region.clone(),
                    ..Default::default()
                })),
                ..Default::default()
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            // Until the cluster has formed, this fails: try again soon.
            if run(&ctx, req, false, deadline).await.is_ok() {
                pause = LOCATION_REPORT_EVERY;
            }
        }
        tokio::time::sleep(pause).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-CDC-5
    #[test]
    fn deletions_are_kept_as_long_as_they_fit() {
        let sizes = BTreeMap::from([(10, 100), (12, 50), (13, 50)]);
        let now = 14 * 60_000 + 500;
        assert_eq!(fitting_ms(&sizes, 200, now), u64::MAX);
        // The oldest minute does not fit: from the end of it on.
        assert_eq!(fitting_ms(&sizes, 199, now), 3 * 60_000 + 500);
        assert_eq!(fitting_ms(&sizes, 100, now), 3 * 60_000 + 500);
        assert_eq!(fitting_ms(&sizes, 99, now), 60_000 + 500);
        // The last minute is kept, whatever it takes.
        assert_eq!(fitting_ms(&sizes, 10, now), 60_000);
        assert_eq!(fitting_ms(&BTreeMap::new(), 0, now), u64::MAX);
    }
}
