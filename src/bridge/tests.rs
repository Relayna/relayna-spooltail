use super::*;
use crate::{Broker, operations, subscriptions::now};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use ring::hmac;
use serde_json::{Value, json};
use std::path::Path;
use tempfile::tempdir;
use tower::ServiceExt;

const SECRET: &str = "hmac-test-only-abcdefghijklmnopqrstuvwxyz";
const TOPIC: &str = "reports.tasks";
const GROUP: &str = "reports.workers";
const KEY: &str = "relayna:bridge:test:reports:T";
const NS: &str = "private";

fn profile() -> Value {
    json!({"namespace":NS,"deployment":"test","group":GROUP,"webhook_secret":SECRET,
        "max_wakes_per_minute":2,"max_claims_per_minute":10,"max_in_flight":1})
}

fn configure(s: &mut Store, dir: &Path, profile: Value) -> Result<()> {
    let file = dir.join("profiles.json");
    std::fs::write(&file, json!({"reports":profile}).to_string())?;
    let profiles = Profiles::load(&file, |ns| ns == NS)?;
    s.configure_profiles(profiles)
}

fn open(dir: &Path, mode: &str) -> Result<Store> {
    let mut s = Store::open_mode(dir, Some(mode))?;
    operations::init(&mut s)?;
    configure(&mut s, dir, profile())?;
    Ok(s)
}

fn job() -> String {
    json!({"version":"1","fingerprint":"private-fingerprint","request_key":"private-request",
        "operation_version":"1","job_id":"private-handle","deadline_ms":now().unwrap()+600000,
        "revision":4,"state":"polling","polls":2,"progress":21,"next_poll_ms":now().unwrap()+300000}).to_string()
}

fn seed(s: &mut Store) -> Result<(i64, i64)> {
    let offset = s.append(TOPIC, json!({"task_id":"T","event_id":"work"}))?;
    s.db.execute(
        "INSERT INTO bridge_checkpoints VALUES(?,?,?)",
        params![NS, KEY, job()],
    )?;
    let generation = s.claim(TOPIC, GROUP, 60000, None)?.unwrap().generation;
    Ok((offset, generation))
}

fn app(store: Store) -> (Broker, Router) {
    let router = routes(&store.profiles).merge(operations::routes());
    let broker = Broker::new(store);
    (broker.clone(), router.with_state(broker))
}

fn body(task: &str, id: &str) -> String {
    json!({"task_id":task,"delivery_id":id}).to_string()
}

fn request(body: &str, timestamp: i64, secret: &str) -> Request<Body> {
    let signed = format!("v1\nreports\n{timestamp}\n{body}");
    let tag = hmac::sign(
        &hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
        signed.as_bytes(),
    );
    let signature = tag
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    Request::post("/bridge/v1/wake/reports")
        .header("x-spooltail-timestamp", timestamp.to_string())
        .header("x-spooltail-signature", format!("v1={signature}"))
        .body(Body::from(body.to_owned()))
        .unwrap()
}

async fn send(router: &Router, request: Request<Body>, expected: StatusCode) -> Result<Value> {
    let response = router.clone().oneshot(request).await?;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await?;
    assert_eq!(status, expected, "{}", String::from_utf8_lossy(&bytes));
    if status.is_success() {
        return Ok(serde_json::from_slice(&bytes)?);
    }
    Ok(Value::Null)
}

async fn post(router: &Router, task: &str, id: &str, status: StatusCode) -> Result<Value> {
    send(
        router,
        request(&body(task, id), now()? / 1000, SECRET),
        status,
    )
    .await
}

#[test]
fn profiles_are_strict_and_secrets_stay_out_of_errors() -> Result<()> {
    let dir = tempdir()?;
    let mut s = Store::open(dir.path())?;
    for (field, bad) in [
        ("namespace", json!("unknown")),
        ("deployment", json!("bad:name")),
        ("group", json!("")),
        ("max_in_flight", json!(0)),
        ("max_wakes_per_minute", Value::Null),
        ("webhook_secret", json!("short")),
        ("extra", json!(true)),
    ] {
        let mut p = profile();
        p[field] = bad;
        let error = configure(&mut s, dir.path(), p).err().unwrap();
        assert!(!error.to_string().contains(SECRET));
    }
    let file = dir.path().join("empty");
    std::fs::write(&file, "{}")?;
    assert!(Profiles::load(&file, |_| true).is_err());
    let limits = json!({"namespace":NS,"deployment":"test","group":GROUP});
    configure(&mut s, dir.path(), limits)?;
    assert!(!s.profiles.has_hooks());
    seed(&mut s)?;
    Ok(())
}

#[tokio::test]
async fn webhook_rejects_invalid_signatures_unbound_tasks_and_over_limit_requests() -> Result<()> {
    let dir = tempdir()?;
    let (_, disabled) = app(Store::open(dir.path())?);
    post(&disabled, "T", "one", StatusCode::NOT_FOUND).await?;
    drop(disabled);
    let mut s = open(dir.path(), "shared")?;
    let (offset, generation) = seed(&mut s)?;
    s.settle(TOPIC, GROUP, offset, generation, "defer", 60000)?;
    let (b, router) = app(s);
    let waiting = send(
        &router,
        Request::get("/dashboard/api/tasks?activity=waiting").body(Body::empty())?,
        StatusCode::OK,
    )
    .await?;
    assert_eq!(waiting["items"][0]["waits"][0]["wake_on_webhook"], true);
    let time = now()? / 1000;
    let valid = body("T", "one");
    for invalid in [
        request(&valid, time, "wrong"),
        request(&valid, time - 301, SECRET),
        request(&valid, time + 301, SECRET),
        Request::post("/bridge/v1/wake/reports")
            .header("x-spooltail-timestamp", time.to_string())
            .header("x-spooltail-signature", "v1=01")
            .body(Body::empty())?,
    ] {
        send(&router, invalid, StatusCode::UNAUTHORIZED).await?;
    }
    send(
        &router,
        request("{}", time, SECRET),
        StatusCode::BAD_REQUEST,
    )
    .await?;
    send(
        &router,
        request(&"X".repeat(2049), time, SECRET),
        StatusCode::PAYLOAD_TOO_LARGE,
    )
    .await?;
    post(&router, "missing", "one", StatusCode::NOT_FOUND).await?;
    assert!(
        b.claim_work(TOPIC.into(), GROUP.into(), 30000, None, 0)
            .await?
            .is_none()
    );
    assert_eq!(
        post(&router, "T", "one", StatusCode::OK).await?["duplicate"],
        false
    );
    post(&router, "other", "one", StatusCode::CONFLICT).await?;
    post(&router, "T", "two", StatusCode::OK).await?;
    post(&router, "T", "three", StatusCode::TOO_MANY_REQUESTS).await?;
    assert_eq!(
        post(&router, "T", "two", StatusCode::OK).await?["duplicate"],
        true
    );
    let claim = b
        .claim_work(TOPIC.into(), GROUP.into(), 30000, None, 0)
        .await?
        .unwrap();
    assert_eq!(claim.deferrals, 1);
    b.run(move |s| s.settle(TOPIC, GROUP, offset, claim.generation, "defer", 60000))
        .await?;
    post(&router, "T", "one", StatusCode::OK).await?;
    assert!(
        b.claim_work(TOPIC.into(), GROUP.into(), 30000, None, 0)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn hint_during_active_lease_survives_defer_restart_and_never_exposes_private_fields()
-> Result<()> {
    for mode in ["shared", "partitioned"] {
        let dir = tempdir()?;
        let mut s = open(dir.path(), mode)?;
        let (offset, generation) = seed(&mut s)?;
        let (b, router) = app(s);
        post(&router, "T", "one", StatusCode::OK).await?;
        b.run(move |s| {
            let raw: String =
                s.db.query_row("SELECT value FROM bridge_checkpoints", [], |r| r.get(0))?;
            assert_eq!(serde_json::from_str::<Value>(&raw)?["revision"], 4);
            s.settle(TOPIC, GROUP, offset, generation, "renew", 60000)?;
            s.settle(TOPIC, GROUP, offset, generation, "defer", 60000)?;
            Ok(())
        })
        .await?;
        drop(router);
        drop(b);
        let (b, router) = app(open(dir.path(), mode)?);
        assert_eq!(
            post(&router, "T", "one", StatusCode::OK).await?["duplicate"],
            true
        );
        let claim = b
            .claim_work(TOPIC.into(), GROUP.into(), 30000, None, 0)
            .await?
            .unwrap();
        assert!(claim.generation > generation);
        b.run(move |s| {
            assert!(
                s.settle(TOPIC, GROUP, offset, generation, "ack", 0)
                    .is_err()
            );
            let raw: String =
                s.db.query_row("SELECT value FROM bridge_checkpoints", [], |r| r.get(0))?;
            let record: Value = serde_json::from_str(&raw)?;
            assert_eq!(record["revision"], 5);
            assert_eq!(record["job_id"], "private-handle");
            assert!(record["next_poll_ms"].as_i64().unwrap() <= now()?);
            assert_eq!(record["polls"], 2);
            Ok(())
        })
        .await?;
        for path in ["overview", "tasks?task_id=T"] {
            let response = send(
                &router,
                Request::get(format!("/dashboard/api/{path}")).body(Body::empty())?,
                StatusCode::OK,
            )
            .await?;
            let data = &response["bridge"];
            assert_eq!(data["items"][0]["phase"], "polling");
            assert_eq!(data["items"][0]["progress"], 21);
            for secret in [NS, SECRET, KEY, "job_id", "fingerprint", "request_key"] {
                assert!(!response.to_string().contains(secret));
            }
            if path == "overview" {
                let usage = &data["services"][0];
                assert_eq!(usage["wakes"], 1);
                assert_eq!(usage["claims"], 2);
                assert_eq!(usage["in_flight"], 1);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn explicit_retries_and_ambiguous_tasks_are_not_woken() -> Result<()> {
    let dir = tempdir()?;
    let mut s = open(dir.path(), "shared")?;
    let (offset, generation) = seed(&mut s)?;
    let (b, router) = app(s);
    post(&router, "T", "one", StatusCode::OK).await?;
    b.run(move |s| {
        s.settle(TOPIC, GROUP, offset, generation, "retry", 60000)?;
        assert_eq!(
            s.db.query_row("SELECT COUNT(*) FROM bridge_signals", [], |r| r
                .get::<_, u32>(0))?,
            0
        );
        assert!(s.claim(TOPIC, GROUP, 60000, None)?.is_none());
        Ok(())
    })
    .await?;
    post(&router, "T", "two", StatusCode::NOT_FOUND).await?;
    b.run(move |s| {
        s.db.execute("UPDATE leases SET deferred=1", [])?;
        s.append(TOPIC, json!({"task_id":"T","event_id":"second"}))?;
        s.claim(TOPIC, GROUP, 30000, None)?.unwrap();
        Ok(())
    })
    .await?;
    post(&router, "T", "two", StatusCode::CONFLICT).await?;
    Ok(())
}

#[tokio::test]
async fn rolling_budget_survives_restart_and_arms_long_poll_timer() -> Result<()> {
    let dir = tempdir()?;
    let mut p = profile();
    p["max_claims_per_minute"] = json!(1);
    let mut s = Store::open(dir.path())?;
    configure(&mut s, dir.path(), p.clone())?;
    let (offset, generation) = seed(&mut s)?;
    s.settle(TOPIC, GROUP, offset, generation, "ack", 0)?;
    s.append(TOPIC, json!({"task_id":"second","event_id":"two"}))?;
    drop(s);
    let mut s = Store::open(dir.path())?;
    configure(&mut s, dir.path(), p)?;
    assert!(s.claim(TOPIC, GROUP, 30000, None)?.is_none());
    assert!(s.claim(TOPIC, "other", 30000, None)?.is_some());
    s.db.execute("UPDATE bridge_claims SET at=?", [now()? - 59800])?;
    let b = Broker::new(s);
    let start = std::time::Instant::now();
    let claim = b
        .claim_work(TOPIC.into(), GROUP.into(), 30000, None, 2000)
        .await?
        .unwrap();
    assert!(start.elapsed() < std::time::Duration::from_millis(1800));
    assert_eq!(claim.record.event["task_id"], "second");
    Ok(())
}

#[test]
fn queue_budget_releases_after_ack_and_completion() -> Result<()> {
    let dir = tempdir()?;
    let mut s = open(dir.path(), "partitioned")?;
    let (offset, generation) = seed(&mut s)?;
    s.append(TOPIC, json!({"task_id":"second","event_id":"two"}))?;
    assert!(s.claim(TOPIC, GROUP, 30000, None)?.is_none());
    s.settle(TOPIC, GROUP, offset, generation, "ack", 0)?;
    let claim = s.claim(TOPIC, GROUP, 30000, None)?.unwrap();
    s.complete(
        WorkLease {
            topic: TOPIC.into(),
            group: GROUP.into(),
            offset: claim.record.offset,
            generation: claim.generation,
        },
        "reports.status",
        json!({"task_id":"second","event_id":"done","status":"completed"}),
    )?;
    assert_eq!(
        s.profiles.dashboard(&s.db, None)?["services"][0]["in_flight"],
        0
    );
    Ok(())
}

#[test]
fn projection_uses_an_allowlist_and_requires_a_public_task_for_links() -> Result<()> {
    let dir = tempdir()?;
    let mut s = open(dir.path(), "shared")?;
    seed(&mut s)?;
    for (patch, phase) in [
        (
            json!({"state":"pending","question_id":"secret"}),
            "approval",
        ),
        (
            json!({"state":"reserved","request_key":"sensitive"}),
            "reserved",
        ),
        (
            json!({"state":"failed","failure":"outcome_unknown"}),
            "outcome_unknown",
        ),
        (
            json!({"sequence":4,"complete":false,"text":"partial"}),
            "streaming",
        ),
        (
            json!({"sequence":4,"complete":true,"text":"result"}),
            "completed",
        ),
    ] {
        let mut record = patch;
        record["version"] = json!("1");
        s.db.execute(
            "UPDATE bridge_checkpoints SET value=?",
            [record.to_string()],
        )?;
        let data = s.profiles.dashboard(&s.db, Some("T"))?;
        assert_eq!(data["items"][0]["phase"], phase);
        assert_eq!(
            s.profiles.unknown_outcomes(&s.db, true)?,
            Some(i64::from(phase == "outcome_unknown"))
        );
        for secret in ["secret", "sensitive", "partial", "result"] {
            assert!(!data.to_string().contains(secret));
        }
    }
    for value in ["not json", r#"{"version":"1","state":"secret"}"#] {
        s.db.execute("UPDATE bridge_checkpoints SET value=?", [value])?;
        assert_eq!(s.profiles.dashboard(&s.db, Some("T"))?["items"], json!([]));
    }
    s.db.execute(
        "INSERT INTO bridge_checkpoints VALUES(?,?,?)",
        params![NS, format!("{KEY}-hidden"), job()],
    )?;
    assert_eq!(s.profiles.dashboard(&s.db, None)?["items"], json!([]));
    Ok(())
}
