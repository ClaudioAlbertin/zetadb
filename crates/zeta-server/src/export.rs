//! Sends traces to an OpenTelemetry collector (R-OBS-6). OpenTelemetry's own
//! crates queue the spans, batch them and send them, from a thread of their
//! own; what is here decides which requests to export and makes spans of
//! them.
//!
//! The node that a client sent a request to exports all of its trace: what
//! another node did for it came back with the answer. So one node decides
//! which requests to export, once it knows how long they took, and the
//! clocks of the nodes need not agree. What it exports: those whose client
//! records the trace, slow ones, and a few others each second. Not those
//! whose client does not record it.
//!
//! Requests never wait for it. A trace that finds the queue full is dropped, as
//! is a batch that the collector does not take, and both are counted.

use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use opentelemetry::trace::{
    SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState,
};
use opentelemetry::{InstrumentationScope, KeyValue};
use opentelemetry_http::{HttpClient, HttpError, Request, Response};
use opentelemetry_otlp::{Protocol, WithExportConfig as _, WithHttpConfig as _};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{
    BatchConfigBuilder, BatchSpanProcessor, SpanData, SpanEvents, SpanExporter, SpanLinks,
    SpanProcessor as _,
};

use crate::config::Config;
use crate::ctx::Ctx;
use crate::logs::Outage;
use crate::metrics;
use crate::trace::{Finished, Span, random, target};

/// How many spans may be queued or on their way, and how many are sent at
/// once.
const QUEUE: usize = 16 << 10;
const BATCH: usize = 1 << 10;
/// How long a span waits for others to be sent with it.
const GATHER: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(5);
/// How many requests a second are exported that no client asked for: slow
/// ones, enough to see what they have in common, and others, to compare them
/// with.
const SLOW_PER_SECOND: u64 = 50;
const OTHERS_PER_SECOND: u64 = 5;

/// Why spans are dropped, the `reason` label.
pub(crate) const DROPPED: [&str; 2] = ["queue_full", "collector"];

pub(crate) struct Exporter {
    queue: BatchSpanProcessor,
    node: u64,
    scope: InstrumentationScope,
    slow: PerSecond,
    others: PerSecond,
    counts: Arc<Counts>,
}

#[derive(Debug, Default)]
struct Counts {
    /// Spans queued or on their way to the collector.
    waiting: AtomicU64,
    /// Those dropped as too many were.
    queue_full: AtomicU64,
    /// Those that the collector took, and those it did not.
    exported: AtomicU64,
    failed: AtomicU64,
}

impl Exporter {
    /// Export to the collector at `url`, as [`endpoint`] made it.
    pub(crate) fn start(url: &str, cfg: &Config) -> Result<Exporter, String> {
        let node = cfg.id;
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(TIMEOUT))
            .http_status_as_error(false)
            .build();
        let to = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_http_client(Http(agent.into()))
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(url)
            .with_timeout(TIMEOUT)
            .build()
            .map_err(|e| e.to_string())?;
        let counts = Arc::new(Counts::default());
        let batches = BatchConfigBuilder::default()
            .with_max_queue_size(QUEUE)
            .with_max_export_batch_size(BATCH)
            .with_scheduled_delay(GATHER)
            .build();
        let mut queue = BatchSpanProcessor::builder(Counted {
            to,
            url: url.to_string(),
            counts: counts.clone(),
            outage: Outage::every(10),
        })
        .with_batch_config(batches)
        .build();
        let mut about = vec![
            KeyValue::new("service.name", "zeta"),
            KeyValue::new("service.instance.id", node.to_string()),
            KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
        ];
        for (key, place) in [
            ("cloud.availability_zone", &cfg.zone),
            ("cloud.region", &cfg.region),
        ] {
            about.extend(place.clone().map(|p| KeyValue::new(key, p)));
        }
        queue.set_resource(&Resource::builder_empty().with_attributes(about).build());
        Ok(Exporter {
            queue,
            node,
            scope: InstrumentationScope::builder("zeta").build(),
            slow: PerSecond::new(SLOW_PER_SECOND),
            others: PerSecond::new(OTHERS_PER_SECOND),
            counts,
        })
    }

    /// A client's request has ended: export it if it is one to export.
    /// `raw` is the frame it came in, `code` the error it was answered with.
    pub(crate) fn offer(
        &self,
        ctx: &Ctx,
        from: SocketAddr,
        op: usize,
        raw: &Bytes,
        code: Option<i32>,
        r: &Finished,
    ) {
        let wanted = match r.trace.sampled {
            Some(asked) => asked,
            None if r.slow() => self.slow.take(),
            None => self.others.take(),
        };
        if !wanted {
            return;
        }
        let n = r.spans.count() as u64 + 1;
        let waiting = self.counts.waiting.fetch_add(n, Ordering::Relaxed);
        if waiting + n > QUEUE as u64 {
            self.counts.waiting.fetch_sub(n, Ordering::Relaxed);
            self.counts.queue_full.fetch_add(n, Ordering::Relaxed);
            return;
        }
        let (keyspace, group) = target(ctx, raw);
        let op = metrics::OPS[op.min(metrics::INVALID)];
        let mut about = vec![
            KeyValue::new("db.system.name", "zeta"),
            KeyValue::new("db.operation.name", op),
            KeyValue::new("network.peer.address", from.ip().to_string()),
            KeyValue::new("network.peer.port", i64::from(from.port())),
            node_id(self.node),
        ];
        let name = match &keyspace {
            Some(k) => Cow::from(format!("{op} {k}")),
            None => Cow::from(op),
        };
        about.extend(keyspace.map(|k| KeyValue::new("db.collection.name", k)));
        about.extend(group.map(group_id));
        let error = code.map(metrics::code_name);
        about.extend(error.map(|e| KeyValue::new("error.type", e)));
        let silent = r.unanswered.map(i64::from);
        about.extend(silent.map(|r| KeyValue::new("zeta.no_answer_from_group", r)));
        if r.spans.left_out > 0 {
            about.push(KeyValue::new(
                "zeta.spans_left_out",
                r.spans.left_out as i64,
            ));
        }
        let out = Out {
            to: self,
            trace: TraceId::from(r.trace.id),
            now: (Instant::now(), SystemTime::now()),
        };
        let mut span = out.span(r.trace.parent, name, r.began, r.took());
        let id = span.span_context.span_id();
        span.parent_span_is_remote = true;
        span.span_kind = SpanKind::Server;
        span.attributes = about;
        if let Some(e) = error.filter(|e| !EXPECTED.contains(e)) {
            span.status = Status::error(e);
        }
        for s in &r.spans.list {
            out.send_all(id, s);
        }
        out.send(span);
    }

    /// Send what is queued and stop, before the node does; not for long.
    pub(crate) fn stop(&self) {
        let _ = self.queue.shutdown_with_timeout(Duration::from_secs(2));
    }

    pub(crate) fn exported(&self) -> u64 {
        self.counts.exported.load(Ordering::Relaxed)
    }

    /// Spans dropped, in the order of [`DROPPED`].
    pub(crate) fn dropped(&self) -> [u64; 2] {
        [&self.counts.queue_full, &self.counts.failed].map(|n| n.load(Ordering::Relaxed))
    }
}

fn node_id(node: u64) -> KeyValue {
    KeyValue::new("zeta.node", node as i64)
}

fn group_id(group: u32) -> KeyValue {
    KeyValue::new("zeta.group", i64::from(group))
}

/// One request's trace on its way to the queue.
struct Out<'a> {
    to: &'a Exporter,
    trace: TraceId,
    /// What this node's clocks showed at one moment.
    now: (Instant, SystemTime),
}

impl Out<'_> {
    /// A span within `parent`, 0 if within none.
    fn span(
        &self,
        parent: impl Into<SpanId>,
        name: Cow<'static, str>,
        start: Instant,
        took: Duration,
    ) -> SpanData {
        let (now, clock) = self.now;
        let start_time = clock
            .checked_sub(now.saturating_duration_since(start))
            .unwrap_or(clock);
        SpanData {
            span_context: SpanContext::new(
                self.trace,
                SpanId::from(random()),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            ),
            parent_span_id: parent.into(),
            parent_span_is_remote: false,
            span_kind: SpanKind::Internal,
            name,
            start_time,
            end_time: start_time + took,
            attributes: Vec::new(),
            dropped_attributes_count: 0,
            events: SpanEvents::default(),
            links: SpanLinks::default(),
            status: Status::Unset,
            instrumentation_scope: self.to.scope.clone(),
        }
    }

    fn send(&self, span: SpanData) {
        self.to.queue.on_end(span);
    }

    /// Send `s` and what is within it.
    fn send_all(&self, parent: SpanId, s: &Span) {
        let mut span = self.span(parent, s.name.clone(), s.start, s.took);
        if s.sent_to.is_some() {
            span.span_kind = SpanKind::Client;
        }
        if s.node.is_some() {
            span.span_kind = SpanKind::Server;
        }
        let to = s.sent_to.clone();
        let about = [
            s.group.map(group_id),
            s.node.map(node_id),
            to.map(|a| KeyValue::new("server.address", a)),
        ];
        span.attributes.extend(about.into_iter().flatten());
        let id = span.span_context.span_id();
        for s in &s.within {
            self.send_all(id, s);
        }
        self.send(span);
    }
}

/// Errors that say what the data is, or where to ask: nothing went wrong.
const EXPECTED: [&str; 6] = [
    "already_exists",
    "not_found",
    "condition_failed",
    "unique_violation",
    "not_leader",
    "not_resolved",
];

/// Counts what the collector took, and logs one line when it stops taking
/// spans and one when it takes them again.
#[derive(Debug)]
struct Counted {
    to: opentelemetry_otlp::SpanExporter,
    url: String,
    counts: Arc<Counts>,
    outage: Outage,
}

impl SpanExporter for Counted {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        let n = batch.len() as u64;
        let sent = self.to.export(batch).await;
        let failed = sent.is_err();
        let count = if failed {
            &self.counts.failed
        } else {
            &self.counts.exported
        };
        count.fetch_add(n, Ordering::Relaxed);
        self.counts.waiting.fetch_sub(n, Ordering::Relaxed);
        match &sent {
            Err(e) => {
                if let Some(skipped) = self.outage.failed() {
                    tracing::warn!(
                        collector = self.url,
                        error = %e,
                        skipped,
                        "cannot send traces to the collector: dropping them"
                    );
                }
            }
            Ok(()) => {
                if self.outage.worked() {
                    tracing::info!(collector = self.url, "sending traces again");
                }
            }
        }
        sent
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.to.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.to.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.to.set_resource(resource);
    }
}

/// The HTTP client that the server has already (`zone`), for OpenTelemetry's
/// crates, instead of a second one. It blocks: only their thread calls it.
#[derive(Debug)]
struct Http(ureq::Agent);

#[async_trait::async_trait]
impl HttpClient for Http {
    async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        let request = request.map(|body| body.to_vec());
        let (head, mut body) = self.0.run(request)?.into_parts();
        Ok(Response::from_parts(head, body.read_to_vec()?.into()))
    }
}

/// Lets so many through each second.
struct PerSecond {
    most: u64,
    /// The second, and in the low bits how many it let through.
    state: AtomicU64,
    epoch: Instant,
}

impl PerSecond {
    const BITS: u32 = 16;

    fn new(most: u64) -> PerSecond {
        PerSecond {
            most,
            state: AtomicU64::new(0),
            epoch: Instant::now(),
        }
    }

    fn take(&self) -> bool {
        self.take_at(self.epoch.elapsed().as_secs())
    }

    fn take_at(&self, second: u64) -> bool {
        let next = |s: u64| {
            let used = if s >> Self::BITS == second {
                s & ((1 << Self::BITS) - 1)
            } else {
                0
            };
            (used < self.most).then_some((second << Self::BITS) | (used + 1))
        };
        self.state
            .try_update(Ordering::Relaxed, Ordering::Relaxed, next)
            .is_ok()
    }
}

/// Where to post traces, for a collector's address as OpenTelemetry's own
/// `OTEL_EXPORTER_OTLP_ENDPOINT` has it: `http://collector:4318`.
pub(crate) fn endpoint(collector: &str) -> Result<String, &'static str> {
    let rest = ["http://", "https://"]
        .iter()
        .find_map(|p| collector.strip_prefix(p))
        .ok_or("it must start with http:// or https://")?;
    if rest.is_empty() || rest.starts_with('/') {
        return Err("it has no host");
    }
    // The address is logged.
    if rest.contains('@') {
        return Err("it must not hold a user name or password");
    }
    let base = collector.trim_end_matches('/');
    let base = base.strip_suffix("/v1/traces").unwrap_or(base);
    Ok(format!("{base}/v1/traces"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-OBS-6
    #[test]
    fn a_collector_is_named_as_opentelemetry_names_it() {
        let traces = Ok("http://c:4318/v1/traces".to_string());
        for a in ["http://c:4318", "http://c:4318/", "http://c:4318/v1/traces"] {
            assert_eq!(endpoint(a), traces, "{a}");
        }
        assert_eq!(
            endpoint("https://c/otlp"),
            Ok("https://c/otlp/v1/traces".into())
        );
        for a in ["c:4318", "", "http://", "http:///x", "http://me:secret@c"] {
            assert!(endpoint(a).is_err(), "{a}");
        }
    }

    // spec: R-OBS-6
    #[test]
    fn so_many_pass_each_second() {
        let p = PerSecond::new(3);
        let passed = |second| (0..10).filter(|_| p.take_at(second)).count();
        assert_eq!(passed(0), 3);
        assert_eq!(passed(0), 0);
        assert_eq!(passed(1), 3);
        assert_eq!(passed(7), 3);
    }
}
