//! The node's periodic background tasks.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use zeta_core::layout;
use zeta_proto::{ipb, pb};

use crate::config::retention_ms;
use crate::ctx::Ctx;
use crate::datadir::{REMOVED_FILE, write_file};
use crate::join::probe_all;
use crate::request::run;

/// Below this share of free space on the data volume, change feeds keep
/// delete markers for at most [`CDC_SHORT_RETENTION`] (R-CDC-5).
const CDC_DISK_LOW: f64 = 0.10;

const CDC_SHORT_RETENTION: Duration = Duration::from_secs(3600);

/// The share of the data volume that is free, if it can be read.
fn free_share(dir: &std::path::Path) -> Option<f64> {
    let s = rustix::fs::statvfs(dir).ok()?;
    (s.f_blocks > 0).then(|| s.f_bavail as f64 / s.f_blocks as f64)
}

/// Keep change feeds' delete markers within the disk (R-CDC-5): every ten
/// seconds, while less than [`CDC_DISK_LOW`] of the data volume is free,
/// this node's leaders propose a retention of at most an hour, so every
/// replica purges older markers; the configured one otherwise.
pub(crate) async fn cdc_disk_budget(ctx: Arc<Ctx>) {
    let configured = retention_ms(ctx.cfg.cdc_retention);
    let short = CDC_SHORT_RETENTION.as_millis() as u64;
    let mut low = false;
    loop {
        let now_low = free_share(&ctx.cfg.data).is_some_and(|f| f < CDC_DISK_LOW);
        if now_low != low {
            low = now_low;
            if low {
                tracing::warn!(
                    "the data volume is nearly full: change feeds keep deletions for an hour"
                );
            } else {
                tracing::info!("the data volume has room again: change feed retention restored");
            }
        }
        let ms = if low {
            match configured {
                0 => short,
                c => c.min(short),
            }
        } else {
            configured
        };
        ctx.cdc_retention.store(ms, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
}

/// How often a node asks its peers whether it was removed.
const REMOVAL_CHECK_EVERY: Duration = Duration::from_secs(10);

/// Ask every peer, now and then, whether this node was removed from the
/// cluster (R-REPL-4b). Only the meta range's leader says so. Told it was,
/// the node marks its data, as it does when it applies its removal
/// itself, and stops being ready.
pub(crate) async fn check_removed(ctx: Arc<Ctx>) {
    let ask = ipb::PeerProbe {
        slot: ctx.cfg.id,
        id: ctx.id,
        joining: false,
        ranges: ctx.cfg.ranges,
        addr: String::new(),
    };
    let addrs: Vec<String> = ctx
        .cfg
        .peers
        .iter()
        .filter(|(slot, _)| **slot != ctx.cfg.id)
        .map(|(_, a)| a.clone())
        .collect();
    loop {
        let told = probe_all(&addrs, &ask)
            .await
            .into_iter()
            .flatten()
            .any(|r| r.removed);
        if told && !ctx.removed.load(Ordering::Acquire) {
            tracing::warn!("the meta range's leader says this node was removed from the cluster");
            // The data first: once readiness says so, the node may be
            // stopped, and it must not start on this data again.
            if let Err(e) = write_file(&ctx.cfg.data, REMOVED_FILE, "removed from the cluster\n") {
                tracing::error!(error = %e, "cannot mark the data as removed");
            }
            ctx.removed.store(true, Ordering::Release);
            return;
        }
        tokio::time::sleep(REMOVAL_CHECK_EVERY).await;
    }
}

/// How often a node checks that the table of nodes has its zone.
const ZONE_REPORT_EVERY: Duration = Duration::from_secs(10);

/// Report this node's zone to the table of nodes (R-K8S-3, R-HA-5)
/// whenever the table does not have it, so that a zone's nodes are known
/// even once they are down.
pub(crate) async fn report_zone(ctx: Arc<Ctx>, zone: String) {
    let mut pause = Duration::from_secs(1);
    loop {
        let held = ctx.dbs[layout::META_RANGE as usize]
            .nodes()
            .get(&ctx.cfg.id)
            .map(|n| n.zone.clone());
        if held.as_deref() == Some(zone.as_str()) {
            pause = ZONE_REPORT_EVERY;
        } else {
            let req = pb::Request {
                id: 0,
                no_forward: false,
                op: Some(pb::request::Op::Nodes(pb::NodesRequest {
                    action: pb::nodes_request::Action::Zone as i32,
                    slots: vec![ctx.cfg.id],
                    zone: zone.clone(),
                })),
                ..Default::default()
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            // Until the cluster has formed, this fails: try again soon.
            if run(&ctx, req, false, deadline).await.is_ok() {
                pause = ZONE_REPORT_EVERY;
            }
        }
        tokio::time::sleep(pause).await;
    }
}
