use super::*;
use crate::{Frame, Prepared, Store};
use serde_json::json;
use tempfile::tempdir;
use tonic::Code;
use wire::{CheckpointKey, CheckpointUpdate, ProgressRequest};

const TOKEN: &str = "abcdefghijklmnopqrstuvwxyz123456";

fn authorized<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    request
}

#[tokio::test]
async fn private_state_is_opt_in_and_uses_exact_conditional_writes() -> Result<()> {
    let dir = tempdir()?;
    let broker = Broker::new(Store::open(dir.path())?);
    let api = Api(broker.clone(), checkpoints::Credentials::load(None, false)?);
    let key = CheckpointKey {
        namespace: "reports".into(),
        key: "relayna:bridge:test:reports:t".into(),
    };
    let caps = api
        .get_capabilities(Request::new(Empty {}))
        .await?
        .into_inner();
    assert!(!caps.private_checkpoints && !caps.deferred_wakes);
    assert!(caps.counted_deferral && caps.fenced_progress);
    assert_eq!(
        api.read_checkpoint(authorized(key.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let file = dir.path().join("keys");
    for bad in ["not-json", "{}", r#"{"reports":"short"}"#] {
        std::fs::write(&file, bad)?;
        assert!(checkpoints::Credentials::load(Some(&file), true).is_err());
    }
    std::fs::write(&file, json!({"reports": TOKEN}).to_string())?;
    assert!(checkpoints::Credentials::load(Some(&file), false).is_err());
    let api = Api(
        broker.clone(),
        checkpoints::Credentials::load(Some(&file), true)?,
    );
    assert_eq!(
        api.read_checkpoint(Request::new(key.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        api.compare_and_set_checkpoint(authorized(CheckpointUpdate::default()))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let read = || api.read_checkpoint(authorized(key.clone()));
    assert_eq!(read().await?.into_inner().value, None);
    let write = |expected: Option<&str>, value: &str| {
        api.compare_and_set_checkpoint(authorized(CheckpointUpdate {
            key: Some(key.clone()),
            expected: expected.map(str::to_owned),
            value: value.into(),
        }))
    };
    assert!(!write(Some(""), "invalid").await?.into_inner().applied);
    assert!(write(None, "").await?.into_inner().applied);
    assert!(!write(None, "invalid").await?.into_inner().applied);
    assert_eq!(read().await?.into_inner().value.as_deref(), Some(""));
    let (a, b) = tokio::join!(write(Some(""), "A\0one"), write(Some(""), "A\0two"));
    assert_ne!(a?.into_inner().applied, b?.into_inner().applied);
    assert!(
        !write(Some("A\0other"), "invalid")
            .await?
            .into_inner()
            .applied
    );
    let saved = read().await?.into_inner().value.unwrap();
    assert!(write(Some(&saved), "résumé").await?.into_inner().applied);
    assert_eq!(
        write(None, &"x".repeat(900 * 1024 + 1))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let bad_key = CheckpointKey {
        key: "a\nb".into(),
        ..key.clone()
    };
    assert_eq!(
        api.read_checkpoint(authorized(bad_key))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    broker
        .run(|s| {
            s.space.reserve = u64::MAX;
            Ok(())
        })
        .await?;
    assert_eq!(
        write(Some("résumé"), "full").await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(read().await?.into_inner().value.as_deref(), Some("résumé"));
    Ok(())
}

#[tokio::test]
async fn progress_is_nonterminal_and_rejects_old_owners_even_on_replay() -> Result<()> {
    for mode in ["shared", "partitioned"] {
        let dir = tempdir()?;
        let mut store = Store::open_mode(dir.path(), Some(mode))?;
        let offset = store.append("jobs", json!({"task_id":"t","event_id":"job"}))?;
        let lease = store.claim("jobs", "workers", 30000, None)?.unwrap();
        let api = Api(Broker::new(store), checkpoints::Credentials::default());
        let publish = |task: &str, status: &str| {
            api.publish_progress(Request::new(ProgressRequest {
                topic: "jobs".into(),
                group: "workers".into(),
                offset,
                generation: lease.generation,
                status: Some(Publish {
                    topic: "status".into(),
                    owner_service: None,
                    event_json: json!({"task_id":task,"event_id":"one","status":status})
                        .to_string()
                        .into_bytes(),
                }),
            }))
        };
        assert_eq!(
            api.publish_progress(Request::new(ProgressRequest::default()))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        for invalid in ["completed", "FAILED", "Cancelled", " "] {
            assert_eq!(
                publish("t", invalid).await.unwrap_err().code(),
                Code::InvalidArgument
            );
        }
        assert_eq!(
            publish("other", "running").await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        let event = publish("t", "running").await?.into_inner();
        assert_eq!(publish("t", "running").await?.into_inner(), event);
        api.0
            .run(move |s| s.settle("jobs", "workers", offset, lease.generation, "retry", 0))
            .await?;
        assert_eq!(
            publish("t", "running").await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        drop(api);
        let mut store = Store::open_mode(dir.path(), Some(mode))?;
        assert_eq!(store.latest("status", "t")?.offset, event.offset);
        assert!(
            store
                .claim("jobs", "workers", 30000, None)?
                .unwrap()
                .generation
                > lease.generation
        );
    }
    Ok(())
}

#[test]
fn progress_blocks_other_settlement_until_publication() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let offset = store.append("tasks", json!({"task_id":"t","event_id":"job"}))?;
    let lease = store.claim("tasks", "workers", 30000, None)?.unwrap();
    let mut frame = Frame::new(
        "status".into(),
        json!({"task_id":"t","event_id":"one","status":"running"}),
        None,
    )?;
    frame.progress = Some(WorkLease {
        topic: "tasks".into(),
        group: "workers".into(),
        offset,
        generation: lease.generation,
    });
    let Prepared::Write(body) = store.prepare_append(&mut frame, 0)? else {
        panic!("missing write")
    };
    assert!(
        store
            .settle("tasks", "workers", offset, lease.generation, "ack", 0)
            .is_err()
    );
    store.settle("tasks", "workers", offset, lease.generation, "renew", 30000)?;
    assert!(store.claim("tasks", "other", 30000, None)?.is_none());
    let write = store
        .journal(0)?
        .try_lock()
        .unwrap()
        .append(&frame, 0, &body);
    store.finish_append(&frame, 0, write)?;
    store.settle("tasks", "workers", offset, lease.generation, "ack", 0)?;
    Ok(())
}

#[tokio::test]
async fn checkpoint_credentials_cannot_enable_plaintext_access() -> Result<()> {
    let dir = tempdir()?;
    let broker = Broker::new(Store::open(dir.path())?);
    let mut settings = [
        Some("127.0.0.1:0".into()),
        None,
        None,
        Some("off".into()),
        None,
    ];
    let listener = Listener::bind(broker.clone(), settings.clone())
        .await?
        .unwrap();
    assert!(listener.listener.local_addr()?.ip().is_loopback());
    settings[4] = Some(dir.path().join("keys").into_os_string());
    assert!(Listener::bind(broker, settings).await.is_err());
    Ok(())
}

#[test]
fn conditional_write_errors_preserve_the_prior_value() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    assert!(store.compare_and_set_checkpoint("jobs", "exists", None, "original")?);
    store.db.execute_batch("PRAGMA query_only=ON;")?;
    for (key, expected) in [("exists", Some("original")), ("absent", None)] {
        let error = store
            .compare_and_set_checkpoint("jobs", key, expected, "updated")
            .unwrap_err();
        assert!(error.is::<rusqlite::Error>());
        assert_eq!(store.read_checkpoint("jobs", key)?.as_deref(), expected);
    }
    Ok(())
}
