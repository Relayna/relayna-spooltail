//! Request telemetry uses only router templates and known RPC names.
//! Never put a raw URI, error string, payload or credential in a label or span.
use crate::{ApiError, Broker, operations};
use anyhow::{Context, Result, ensure};
use axum::{
    extract::{MatchedPath, Request, State},
    http::{StatusCode, Uri, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use opentelemetry::{
    KeyValue,
    propagation::TextMapPropagator,
    trace::{Span, SpanKind, Status, Tracer, TracerProvider},
};
use opentelemetry_http::HeaderExtractor;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{Resource, propagation::TraceContextPropagator, trace::SdkTracerProvider};
use prometheus::{HistogramOpts, HistogramVec, TextEncoder, core::Collector};
use std::{
    fmt::Write,
    sync::Arc,
    time::{Duration, Instant},
};

pub(crate) struct Telemetry {
    latency: HistogramVec,
    scrape: tokio::sync::Mutex<()>,
    provider: Option<SdkTracerProvider>,
    log: bool,
}

impl Default for Telemetry {
    fn default() -> Self {
        Self {
            latency: HistogramVec::new(
                HistogramOpts::new(
                    "spooltail_request_duration_seconds",
                    "Time to response headers, including blocking waits.",
                )
                .buckets(vec![
                    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5.,
                    10., 30., 60.,
                ]),
                &["transport", "operation", "result"],
            )
            .expect("static histogram definition"),
            scrape: Default::default(),
            provider: None,
            log: false,
        }
    }
}

impl Telemetry {
    pub fn from_env() -> Result<Self> {
        let log = match std::env::var("SPOOLTAIL_REQUEST_LOG") {
            Ok(v) if v == "1" => true,
            Ok(v) if v == "0" => false,
            Err(std::env::VarError::NotPresent) => false,
            _ => anyhow::bail!("SPOOLTAIL_REQUEST_LOG must be 0 or 1"),
        };
        let mut telemetry = Self {
            log,
            ..Default::default()
        };
        if let Some(endpoint) = std::env::var_os("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") {
            let endpoint = endpoint.to_str().context("expected UTF-8 OTLP endpoint")?;
            let uri: Uri = endpoint.parse().context("invalid OTLP endpoint")?;
            ensure!(
                uri.scheme_str() == Some("http") && uri.host().is_some(),
                "expected HTTP OTLP collector endpoint"
            );
            let exporter = opentelemetry_otlp::SpanExporter::builder()
                .with_http()
                .with_endpoint(endpoint.to_owned())
                .with_timeout(Duration::from_secs(2))
                .build()?;
            telemetry.provider = Some(
                SdkTracerProvider::builder()
                    .with_resource(
                        Resource::builder()
                            .with_service_name("spooltail")
                            .with_attribute(KeyValue::new(
                                "service.version",
                                env!("CARGO_PKG_VERSION"),
                            ))
                            .build(),
                    )
                    .with_batch_exporter(exporter)
                    .build(),
            );
        }
        Ok(telemetry)
    }

    pub async fn flush(&self) {
        if let Some(provider) = self.provider.clone() {
            let shutdown = tokio::task::spawn_blocking(move || {
                provider.shutdown_with_timeout(Duration::from_secs(3))
            });
            if !matches!(shutdown.await, Ok(Ok(()))) {
                eprintln!("OTLP trace shutdown failed");
            }
        }
    }
}

fn rpc(path: &str) -> &'static str {
    // Tonic matches a wildcard, including unimplemented client-supplied methods.
    const METHODS: &[&str] = &[
        "Append",
        "Claim",
        "WaitClaim",
        "Settle",
        "Complete",
        "History",
        "Latest",
        "Subscribe",
        "CheckpointAndDefer",
        "CheckpointAndPublish",
        "CheckpointAndComplete",
        "ReserveEffect",
        "ReadCheckpoint",
        "CompareAndSetCheckpoint",
        "PublishProgress",
        "RequestCancellation",
        "Next",
        "NextBatch",
        "Commit",
        "CommitBatch",
        "Ping",
        "Stats",
        "GetCapabilities",
        "AuditHistory",
        "ReadReplayPage",
        "ReadNumericPage",
        "ReadAfterBatch",
        "SealFeedback",
        "ListDeadLetters",
        "GetDeadLetter",
        "RedriveDeadLetter",
        "JoinStreamGroup",
        "HeartbeatStreamGroup",
        "LeaveStreamGroup",
        "GetStreamLag",
        "GetWorkStats",
        "ListPartitions",
        "EnsurePartition",
        "TaskPartition",
        "MoveTask",
    ];
    let method = path
        .strip_prefix("/spooltail.v1.Spooltail/")
        .unwrap_or_default();
    METHODS
        .iter()
        .copied()
        .find(|name| *name == method)
        .unwrap_or("other")
}

pub(crate) async fn observe(
    State((telemetry, grpc)): State<(Arc<Telemetry>, bool)>,
    request: Request,
    next: Next,
) -> Response {
    let start = Instant::now();
    let transport = if grpc { "grpc" } else { "http" };
    let operation = if grpc {
        rpc(request.uri().path()).to_owned()
    } else {
        request
            .extensions()
            .get::<MatchedPath>()
            .map_or("other", MatchedPath::as_str)
            .to_owned()
    };
    let mut span = telemetry.provider.as_ref().map(|provider| {
        let parent = TraceContextPropagator::new().extract(&HeaderExtractor(request.headers()));
        let tracer = provider.tracer("spooltail");
        tracer
            .span_builder(format!("{transport} {operation}"))
            .with_kind(SpanKind::Server)
            .with_attributes([
                KeyValue::new("spooltail.transport", transport),
                KeyValue::new("spooltail.operation", operation.clone()),
            ])
            .start_with_context(&tracer, &parent)
    });
    let response = next.run(request).await;
    let elapsed = start.elapsed().as_secs_f64();
    let code = if grpc {
        response
            .headers()
            .get("grpc-status")
            .and_then(|s| s.to_str().ok())
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0)
    } else {
        response.status().as_u16()
    };
    let failed = if grpc { code != 0 } else { code >= 400 };
    telemetry
        .latency
        .with_label_values(&[transport, &operation, if failed { "error" } else { "ok" }])
        .observe(elapsed);
    if telemetry.log {
        eprintln!(
            "{}",
            serde_json::json!({"event":"request","transport":transport,"operation":operation,
            "code":code,"seconds":elapsed,"trace_id":span.as_ref().map(|s|s.span_context().trace_id().to_string())})
        );
    }
    if let Some(span) = span.as_mut() {
        span.set_attribute(KeyValue::new(
            if grpc {
                "rpc.grpc.status_code"
            } else {
                "http.response.status_code"
            },
            i64::from(code),
        ));
        if failed {
            span.set_status(Status::error("request failed"));
        }
    }
    response
}

pub(crate) async fn ready(State(b): State<Broker>) -> StatusCode {
    if !b.stop.is_cancelled()
        && b.run(|s| {
            s.ensure_writable()?;
            s.admit_disk_write(0, false)?;
            Ok(())
        })
        .await
        .is_ok()
        && !b.stop.is_cancelled()
    {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

pub(crate) async fn metrics(State(b): State<Broker>) -> Result<Response, ApiError> {
    // A scrape enumerates storage and reader scopes. Avoid multiplying that
    // work when a slow scrape overlaps the next collection interval.
    let Ok(_guard) = b.telemetry.scrape.try_lock() else {
        return Ok(StatusCode::SERVICE_UNAVAILABLE.into_response());
    };
    // A fresh or capacity-blocked broker may have served only probes so far.
    // Prometheus rejects a histogram family without any observations.
    let mut families = b.telemetry.latency.collect();
    families.retain(|family| !family.get_metric().is_empty());
    let mut text = TextEncoder::new()
        .encode_to_string(&families)
        .map_err(anyhow::Error::from)?;
    let (disk, total) = b.stats_with_volume().await?;
    if b.copy_gate.is_some() {
        crate::ha::metrics(&b, &mut text).await?;
    }
    let queues = operations::queue_stats(&b).await?;
    let (lag, gaps) = operations::stream_totals(&b).await?;
    if let Some(count) = b
        .run(|s| s.profiles.unknown_outcomes(&s.db, s.activity.is_some()))
        .await?
    {
        writeln!(text, "# TYPE spooltail_bridge_unknown_outcomes gauge\nspooltail_bridge_unknown_outcomes {count}").unwrap();
    }
    let sum = |field: fn(&crate::work::WorkStats) -> u64| {
        queues.iter().map(|(_, q)| field(q)).sum::<u64>()
    };
    for (name, value) in [
        ("disk_free_bytes", disk.free_bytes),
        ("disk_total_bytes", total),
        ("disk_reserve_bytes", disk.disk_reserve_bytes),
        ("disk_limit_bytes", disk.disk_limit_bytes),
        ("admission_available_bytes", disk.admission_available_bytes),
        (
            "coordinator_reusable_bytes",
            disk.coordinator_reusable_bytes,
        ),
        ("raw_journal_bytes", disk.raw_journal_bytes),
        ("packed_journal_bytes", disk.packed_journal_bytes),
        ("recovered_frames", disk.recovered_frames),
        ("archive_pending_records", disk.archive_pending_records),
        ("work_queues", queues.len() as u64),
        ("work_ready", sum(|q| q.ready)),
        ("work_leased", sum(|q| q.leased)),
        ("work_delayed", sum(|q| q.delayed)),
        ("work_dead_lettered", sum(|q| q.dead_lettered)),
        ("work_expired_leases", sum(|q| q.expired_leases)),
        (
            "work_oldest_ready_milliseconds",
            queues
                .iter()
                .filter_map(|(_, q)| q.oldest_ready_age_ms)
                .max()
                .unwrap_or(0),
        ),
        ("stream_lag_records", lag),
        ("stream_retention_gaps", gaps),
    ] {
        writeln!(
            text,
            "# TYPE spooltail_{name} gauge\nspooltail_{name} {value}"
        )
        .unwrap();
    }
    Ok((
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        text,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;

    #[tokio::test]
    async fn draining_cancels_parked_claims_and_preserves_available_work() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let b = Broker::new(Store::open(dir.path())?);
        let reader = b.clone();
        let parked = tokio::spawn(async move {
            reader
                .claim_work("jobs".into(), "workers".into(), 10000, None, 30000)
                .await
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            while b
                .store
                .lock()
                .unwrap()
                .claim_waiters
                .waiting()
                .next()
                .is_none()
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        b.stop.cancel();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), parked)
                .await???
                .is_none()
        );
        assert_eq!(
            ready(State(b.clone())).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        b.store
            .lock()
            .unwrap()
            .append("jobs", serde_json::json!({"task_id":"T","event_id":"E"}))?;
        for wait in [0, 30000] {
            assert!(
                b.claim_work("jobs".into(), "workers".into(), 10000, None, wait)
                    .await?
                    .is_none()
            );
        }
        let mut store = b.store.lock().unwrap();
        assert_eq!(
            store
                .claim("jobs", "workers", 10000, None)?
                .unwrap()
                .generation,
            1
        );
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_scrapes_are_shed() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let b = Broker::new(Store::open(dir.path())?);
        let _guard = b.telemetry.scrape.lock().await;
        assert_eq!(
            metrics(State(b.clone())).await.into_response().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        Ok(())
    }
}
