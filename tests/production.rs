//! Exercise the actual binary, including transport shutdown and OTLP export.
#![cfg(unix)]

use anyhow::Result;
use axum::{Router, body::Bytes, routing::post};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;
use reqwest::{Client, StatusCode};
use std::{
    io::{BufRead, BufReader, Read},
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::{net::TcpListener, time::timeout};
use tokio_stream::StreamExt;

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn command(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spooltail"));
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("SPOOLTAIL_")
            || key.to_string_lossy().starts_with("OTEL_")
        {
            cmd.env_remove(key);
        }
    }
    cmd.env("SPOOLTAIL_DATA", dir.join("data"))
        .env("SPOOLTAIL_LISTEN", "127.0.0.1:0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

impl Process {
    fn start(cmd: &mut Command) -> Result<(Self, String, Option<String>)> {
        let grpc = cmd
            .get_envs()
            .any(|(key, _)| key == "SPOOLTAIL_GRPC_LISTEN");
        let mut child = Self(cmd.spawn()?);
        let mut lines = BufReader::new(child.0.stdout.take().unwrap()).lines();
        let http = lines.next().unwrap()?;
        let url = format!("http://{}", http.split_whitespace().nth(1).unwrap());
        let target = grpc.then(|| {
            lines
                .next()
                .unwrap()
                .unwrap()
                .split_whitespace()
                .last()
                .unwrap()
                .to_owned()
        });
        Ok((child, url, target))
    }

    async fn stop(&mut self, signal: &str) -> Result<String> {
        assert!(
            Command::new("kill")
                .args([signal, &self.0.id().to_string()])
                .status()?
                .success()
        );
        let exit = timeout(Duration::from_secs(8), async {
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        let mut log = String::new();
        self.0.stderr.take().unwrap().read_to_string(&mut log)?;
        assert!(exit.success(), "{exit}: {log}");
        Ok(log)
    }
}

#[tokio::test]
async fn probes_are_public_metrics_are_protected_and_disk_pressure_is_not_process_failure()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let keys = dir.path().join("access.json");
    let token = "o".repeat(32);
    std::fs::write(
        &keys,
        serde_json::json!({"tenant":"test","operator":token,"worker":"w".repeat(32)}).to_string(),
    )?;
    let (mut broker, url, _) = Process::start(
        command(dir.path())
            .env("SPOOLTAIL_ACCESS_FILE", &keys)
            .env("SPOOLTAIL_DISK_RESERVE_BYTES", u64::MAX.to_string()),
    )?;
    let client = Client::new();
    for (path, code) in [
        ("livez", 200),
        ("readyz", 503),
        ("metrics", 401),
        ("stats", 401),
    ] {
        let resp = client.get(format!("{url}/{path}")).send().await?;
        assert_eq!(resp.status(), code);
        if path.ends_with('z') {
            assert!(resp.bytes().await?.is_empty());
        }
    }
    let metrics = client
        .get(format!("{url}/metrics"))
        .bearer_auth(&token)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    assert!(metrics.contains("spooltail_disk_reserve_bytes 18446744073709551615"));
    assert!(!metrics.contains(&token));
    broker.stop("-INT").await?;
    Ok(())
}

#[tokio::test]
async fn drain_streams_export_spans_and_reopen_committed_work() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let collector = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/v1/traces", collector.local_addr()?);
    let (sender, mut exports) = tokio::sync::mpsc::unbounded_channel();
    let app = Router::new().route(
        "/v1/traces",
        post(move |body: Bytes| async move {
            sender
                .send(ExportTraceServiceRequest::decode(body).unwrap())
                .unwrap();
            StatusCode::OK
        }),
    );
    let collector = tokio::spawn(async move { axum::serve(collector, app).await.unwrap() });
    let (mut broker, url, target) = Process::start(
        command(dir.path())
            .env("SPOOLTAIL_GRPC_LISTEN", "127.0.0.1:0")
            .env("SPOOLTAIL_GRPC_TLS", "off")
            .env("SPOOLTAIL_DRAIN_SECS", "4")
            .env("SPOOLTAIL_REQUEST_LOG", "1")
            .env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", endpoint),
    )?;
    let client = Client::new();
    client
        .get(format!("{url}/readyz"))
        .send()
        .await?
        .error_for_status()?;
    let mut grpc = tonic::client::Grpc::new(
        tonic::transport::Endpoint::from_shared(target.unwrap())?
            .connect()
            .await?,
    );
    for name in ["Ping", "private-method"] {
        grpc.ready().await.map_err(|e| anyhow::anyhow!("{e}"))?;
        let response: Result<tonic::Response<()>, _> = grpc
            .unary(
                tonic::Request::new(()),
                format!("/spooltail.v1.Spooltail/{name}").parse()?,
                tonic_prost::ProstCodec::default(),
            )
            .await;
        assert_eq!(response.is_ok(), name == "Ping");
    }
    let topic = format!("{url}/topics/private-topic");
    client
        .put(format!("{topic}/work/private-group"))
        .send()
        .await?
        .error_for_status()?;
    client
        .post(format!("{topic}/records"))
        .header("content-type", "application/json")
        .header(
            "traceparent",
            "00-11111111111111111111111111111111-2222222222222222-01",
        )
        .body(r#"{"task_id":"private-task","event_id":"private-event"}"#)
        .send()
        .await?
        .error_for_status()?;
    client
        .get(format!("{topic}/streams/audit/next"))
        .send()
        .await?
        .error_for_status()?;
    let mut events = client
        .get(format!("{topic}/tasks/private-task/events"))
        .send()
        .await?
        .error_for_status()?;
    assert!(events.chunk().await?.is_some());
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("{}/ws", url.replace("http:", "ws:"))).await?;
    let metrics = client
        .get(format!("{url}/metrics"))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    for expected in [
        "spooltail_work_ready 1",
        "spooltail_stream_lag_records 1",
        "spooltail_request_duration_seconds_bucket",
        "operation=\"Ping\"",
        "result=\"error\"",
    ] {
        assert!(metrics.contains(expected), "{expected}: {metrics}");
    }
    let log = broker.stop("-TERM").await?;
    assert!(socket.next().await.unwrap()?.is_close());
    events.bytes().await?;
    let mut traces = Vec::new();
    while let Ok(batch) = exports.try_recv() {
        traces.extend(
            batch
                .resource_spans
                .into_iter()
                .flat_map(|r| r.scope_spans)
                .flat_map(|s| s.spans),
        );
    }
    collector.abort();
    assert!(traces.iter().any(|s| s.name == "grpc Ping"));
    assert!(
        traces
            .iter()
            .any(|s| s.name == "http /topics/{topic}/records"
                && s.trace_id == [0x11; 16]
                && s.parent_span_id == [0x22; 8])
    );
    assert!(log.contains("11111111111111111111111111111111"));
    for data in [metrics, log, format!("{traces:?}")] {
        assert!(!data.contains("private-"), "{data}");
    }
    let (mut broker, url, _) = Process::start(&mut command(dir.path()))?;
    let work = client
        .get(format!(
            "{url}/topics/private-topic/tasks/private-task/latest"
        ))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    assert!(work.contains("private-event"));
    broker.stop("-TERM").await?;
    Ok(())
}

#[test]
fn termination_finishes_an_admitted_append() -> Result<()> {
    exercise_drain(true)
}

#[test]
fn drain_deadline_ends_a_stalled_upload() -> Result<()> {
    exercise_drain(false)
}

fn exercise_drain(finish: bool) -> Result<()> {
    use std::io::Write;
    let dir = tempfile::tempdir()?;
    let (mut broker, url, _) = Process::start(
        command(dir.path()).env("SPOOLTAIL_DRAIN_SECS", if finish { "10" } else { "1" }),
    )?;
    let mut stream = std::net::TcpStream::connect(url.strip_prefix("http://").unwrap())?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let body = r#"{"task_id":"T","event_id":"accepted"}"#;
    write!(
        stream,
        "POST /topics/jobs/records HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    let mut interim = [0; 25];
    stream.read_exact(&mut interim)?;
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    assert!(
        Command::new("kill")
            .args(["-TERM", &broker.0.id().to_string()])
            .status()?
            .success()
    );
    let mut log = String::new();
    let mut stderr = BufReader::new(broker.0.stderr.take().unwrap());
    stderr.read_line(&mut log)?;
    assert!(log.contains("Draining broker"));
    if !finish {
        let mut buf = [0; 1];
        let closed = stream.read(&mut buf);
        assert!(
            matches!(closed, Ok(0))
                || matches!(closed, Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset)
        );
        assert!(!broker.0.wait()?.success());
        stderr.read_to_string(&mut log)?;
        assert!(log.contains("broker drain deadline exceeded"), "{log}");
        return Ok(());
    }
    stream.write_all(body.as_bytes())?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(broker.0.wait()?.success());
    Ok(())
}

#[test]
fn reject_invalid_operations_settings() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for (key, value) in [
        ("SPOOLTAIL_DISK_LIMIT_BYTES", "-1"),
        ("SPOOLTAIL_REQUEST_LOG", "yes"),
        ("SPOOLTAIL_DRAIN_SECS", "0"),
        ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "file:///tmp/traces"),
    ] {
        let output = command(dir.path()).env(key, value).output()?;
        assert!(!output.status.success() && output.stdout.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn volume_limit_blocks_new_work_and_retention_survives_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let rules = r#"{"jobs":{"hot_for":"1h","retain_for":"1d","work_groups":["a"]}}"#;
    let bad = command(dir.path())
        .env("SPOOLTAIL_RETENTION", rules)
        .env("SPOOLTAIL_RETIRE_AUDIT_TOPICS", r#"["jobs"]"#)
        .output()?;
    assert!(!bad.status.success());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("cannot use work_groups"));
    let (mut broker, url, _) = Process::start(
        command(dir.path())
            .env("SPOOLTAIL_RETENTION", rules)
            .env("SPOOLTAIL_DISK_LIMIT_BYTES", "1"),
    )?;
    let client = Client::new();
    let response = client.get(format!("{url}/readyz")).send().await?;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let metrics = client
        .get(format!("{url}/metrics"))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    assert!(metrics.contains("spooltail_admission_available_bytes 0"));
    assert!(metrics.contains("spooltail_disk_limit_bytes 1"));
    assert!(metrics.contains("spooltail_coordinator_reusable_bytes "));
    let response = client
        .post(format!("{url}/topics/jobs/records"))
        .header("content-type", "application/json")
        .body(r#"{"task_id":"t","event_id":"e"}"#)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    broker.stop("-TERM").await?;

    let (mut broker, url, _) = Process::start(&mut command(dir.path()))?;
    let response = client
        .put(format!("{url}/topics/jobs/work/other"))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    client
        .put(format!("{url}/topics/jobs/work/a"))
        .send()
        .await?
        .error_for_status()?;
    broker.stop("-TERM").await?;
    Ok(())
}

#[path = "production/cluster.rs"]
mod cluster;
#[path = "production/ha.rs"]
mod ha;
