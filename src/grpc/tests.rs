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
    assert!(api.1.contains("reports") && !api.1.contains("other"));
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
        None,
    ];
    let listener = Listener::bind(broker.clone(), settings.clone(), Default::default())
        .await?
        .unwrap();
    assert!(listener.listener.local_addr()?.ip().is_loopback());
    settings[4] = Some(dir.path().join("keys").into_os_string());
    assert!(
        Listener::bind(broker, settings, Default::default())
            .await
            .is_err()
    );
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

fn bridge_api(dir: &Path, mode: &str) -> Result<(Api, wire::BridgeTransition)> {
    let file = dir.join("tokens");
    std::fs::write(&file, json!({"reports": TOKEN}).to_string())?;
    let mut store = Store::open_mode(dir, Some(mode))?;
    let offset = store.append("reports.tasks", json!({"task_id":"t","event_id":"work"}))?;
    let claim = store
        .claim("reports.tasks", "workers", 60000, None)?
        .unwrap();
    Ok((
        Api(
            Broker::new(store),
            checkpoints::Credentials::load(Some(&file), true)?,
        ),
        wire::BridgeTransition {
            task_id: "t".into(),
            topic: "reports.tasks".into(),
            group: "workers".into(),
            offset,
            generation: claim.generation,
            update: Some(CheckpointUpdate {
                key: Some(CheckpointKey {
                    namespace: "reports".into(),
                    key: "relayna:bridge:prod:reports:t".into(),
                }),
                expected: None,
                value: "secret".into(),
            }),
        },
    ))
}

fn bridge_status(q: &wire::BridgeTransition, status: &str) -> wire::BridgeEvent {
    wire::BridgeEvent {
        transition: Some(q.clone()),
        status: Some(Publish {
            topic: "reports.status".into(),
            owner_service: None,
            event_json: json!({"task_id":"t","event_id":status,"status":status})
                .to_string()
                .into_bytes(),
        }),
        finalization_id: None,
    }
}

#[tokio::test]
async fn atomic_transitions_retry_the_bound_receipt_without_reapplying() -> Result<()> {
    for mode in ["shared", "partitioned"] {
        let dir = tempdir()?;
        let (api, mut q) = bridge_api(dir.path(), mode)?;
        let key = q.update.as_ref().unwrap().key.clone().unwrap();
        let read = || api.read_checkpoint(authorized(key.clone()));
        let defer = |q: &wire::BridgeTransition, delay_ms| {
            api.checkpoint_and_defer(authorized(wire::BridgeDeferral {
                transition: Some(q.clone()),
                delay_ms,
            }))
        };
        assert!(
            api.checkpoint_and_defer(authorized(wire::BridgeDeferral::default()))
                .await
                .is_err()
        );
        let progress = bridge_status(&q, "running");
        assert_eq!(
            api.checkpoint_and_publish(Request::new(progress.clone()))
                .await
                .unwrap_err()
                .code(),
            Code::Unauthenticated
        );
        assert_eq!(
            api.checkpoint_and_complete(authorized(progress.clone()))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert!(
            api.checkpoint_and_publish(authorized(wire::BridgeEvent {
                status: None,
                ..progress.clone()
            }))
            .await
            .is_err()
        );
        assert!(
            api.checkpoint_and_publish(authorized(bridge_status(&q, "completed")))
                .await
                .is_err()
        );
        assert!(defer(&q, 0).await.is_err());
        assert!(read().await?.into_inner().value.is_none());
        let publish = || api.checkpoint_and_publish(authorized(progress.clone()));
        let first = publish().await?.into_inner();
        assert_eq!(read().await?.into_inner().value.as_deref(), Some("secret"));
        assert!(defer(&q, 1).await.is_err());
        let update = q.update.as_mut().unwrap();
        update.expected = Some("secret".into());
        update.value = "saved".into();
        assert!(
            api.checkpoint_and_publish(authorized(bridge_status(&q, "running")))
                .await
                .is_err()
        );
        defer(&q, 1).await?;
        defer(&q, 1).await?;
        assert!(defer(&q, 2).await.is_err());
        assert_eq!(publish().await?.into_inner(), first);
        assert_eq!(read().await?.into_inner().value.as_deref(), Some("saved"));
        assert!(
            api.checkpoint_and_complete(authorized(bridge_status(&q, "completed")))
                .await
                .is_err()
        );
        let claim = api
            .0
            .claim_work(q.topic.clone(), q.group.clone(), 60000, None, 2000)
            .await?
            .unwrap();
        assert_eq!(claim.deferrals, 1);
        q.generation = claim.generation;
        assert!(
            api.checkpoint_and_complete(authorized(bridge_status(&q, "completed")))
                .await
                .is_err()
        );
        let update = q.update.as_mut().unwrap();
        update.expected = Some("saved".into());
        update.value = "done".into();
        let complete = || api.checkpoint_and_complete(authorized(bridge_status(&q, "completed")));
        let position = complete().await?.into_inner();
        assert_eq!(position, complete().await?.into_inner());
        assert_eq!(read().await?.into_inner().value.as_deref(), Some("done"));
        assert!(
            api.0
                .claim_work(q.topic, q.group, 60000, None, 0)
                .await?
                .is_none()
        );
    }
    Ok(())
}

#[test]
fn recovery_joins_private_intents_only_to_durable_frames() -> Result<()> {
    for mode in ["shared", "partitioned"] {
        for synced in [false, true] {
            let dir = tempdir()?;
            let mut s = Store::open_mode(dir.path(), Some(mode))?;
            let offset = s.append("jobs", json!({"task_id":"t","event_id":"task"}))?;
            let claim = s.claim("jobs", "workers", 60000, None)?.unwrap();
            let mut frame = Frame::new(
                "status".into(),
                json!({"task_id":"t","event_id":"done","status":"completed"}),
                Some(WorkLease {
                    topic: "jobs".into(),
                    group: "workers".into(),
                    offset,
                    generation: claim.generation,
                }),
            )?;
            frame.checkpoint = Some(crate::bridge::Change {
                namespace: "ns".into(),
                key: "private-key".into(),
                expected: None,
                value: "secret".into(),
            });
            let Prepared::Write(body) = s.prepare_append(&mut frame, 0)? else {
                panic!()
            };
            let public = std::str::from_utf8(&body)?;
            assert!(!public.contains("secret") && !public.contains("private-key"));
            assert!(
                s.compare_and_set_checkpoint("ns", "private-key", None, "racing")
                    .is_err()
            );
            assert_eq!(s.read_checkpoint("ns", "private-key")?, None);
            assert!(
                s.settle("jobs", "workers", offset, claim.generation, "ack", 0)
                    .is_err()
            );
            if synced {
                s.journal(0)?.try_lock()?.append(&frame, 0, &body)?;
            }
            drop(s);
            for _ in 0..2 {
                let s = Store::open_mode(dir.path(), Some(mode))?;
                assert_eq!(
                    s.read_checkpoint("ns", "private-key")?.as_deref(),
                    synced.then_some("secret")
                );
                assert_eq!(s.latest("status", "t").is_ok(), synced);
                assert_eq!(
                    frame
                        .completion
                        .as_ref()
                        .unwrap()
                        .validate_completion(&s.db, "t")
                        .is_err(),
                    synced
                );
            }
            let mut s = Store::open_mode(dir.path(), Some(mode))?;
            assert!(s.compare_and_set_checkpoint(
                "ns",
                "private-key",
                synced.then_some("secret"),
                "advanced"
            )?);
        }
    }
    Ok(())
}

fn pending_effect() -> Value {
    json!({"version":"1","operation_version":"v1","request_key":"stable","fingerprint":"args",
        "deadline_ms":crate::subscriptions::now().unwrap()+60000,"revision":1,"state":"pending"})
}

fn effect_transition(
    q: &wire::BridgeTransition,
    pending: &Value,
    seal: Option<&str>,
) -> wire::BridgeTransition {
    let mut request = q.clone();
    let update = request.update.as_mut().unwrap();
    update.expected = Some(pending.to_string());
    let mut next = pending.clone();
    next["revision"] = json!(2);
    next["state"] = json!("reserved");
    next["seal"] = json!(seal);
    update.value = next.to_string();
    request
}

async fn save_pending(api: &Api, q: &wire::BridgeTransition, pending: &Value) -> Result<()> {
    let mut initial = q.update.clone().unwrap();
    initial.value = pending.to_string();
    assert!(
        api.compare_and_set_checkpoint(authorized(initial))
            .await?
            .into_inner()
            .applied
    );
    Ok(())
}

#[tokio::test]
async fn effects_bind_pending_record_to_task_deadline_and_dispatch_right() -> Result<()> {
    let dir = tempdir()?;
    let (api, mut q) = bridge_api(dir.path(), "shared")?;
    let reserve = |r| api.reserve_effect(authorized(r));
    let mut pending = pending_effect();
    assert_eq!(
        reserve(q.clone()).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut mismatched = effect_transition(&q, &pending, None);
    mismatched
        .update
        .as_mut()
        .unwrap()
        .key
        .as_mut()
        .unwrap()
        .key
        .push('x');
    assert!(reserve(mismatched).await.is_err());
    let mut changed = effect_transition(&q, &pending, None);
    let update = changed.update.as_mut().unwrap();
    update.value = update.value.replace("stable", "other");
    assert!(reserve(changed).await.is_err());
    assert!(
        reserve(effect_transition(&q, &pending, Some("fake")))
            .await
            .is_err()
    );
    pending["version"] = json!("2");
    assert!(
        reserve(effect_transition(&q, &pending, None))
            .await
            .is_err()
    );
    let mut expired = pending_effect();
    expired["deadline_ms"] = json!(1);
    save_pending(&api, &q, &expired).await?;
    assert_eq!(
        reserve(effect_transition(&q, &expired, None))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let pending = pending_effect();
    let mut replacement = q.update.clone().unwrap();
    replacement.expected = Some(expired.to_string());
    replacement.value = pending.to_string();
    assert!(
        api.compare_and_set_checkpoint(authorized(replacement))
            .await?
            .into_inner()
            .applied
    );
    q.generation += 1;
    let stale = reserve(effect_transition(&q, &pending, None))
        .await
        .unwrap_err();
    assert_eq!(
        stale.metadata().get("spooltail-conflict").unwrap(),
        "stale-lease"
    );
    q.generation -= 1;
    let dispatch = || reserve(effect_transition(&q, &pending, None));
    let (a, b) = tokio::join!(dispatch(), dispatch());
    assert_ne!(a.is_ok(), b.is_ok());
    assert!(
        api.0
            .run(|s| s.append("reports.cancel", json!({"task_id":"t","event_id":"direct"})))
            .await
            .is_err()
    );
    assert!(
        request_cancellation(
            api.0.clone(),
            q.topic,
            q.task_id,
            CancellationTopics {
                status_topic: "reports.status".into(),
                cancel_topic: "reports.cancel".into(),
            }
        )
        .await
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_or_terminal_status_prevents_reservation() -> Result<()> {
    for topic in ["reports.cancel", "reports.status"] {
        let dir = tempdir()?;
        let (api, q) = bridge_api(dir.path(), "shared")?;
        let pending = pending_effect();
        save_pending(&api, &q, &pending).await?;
        api.0
            .run(move |s| {
                s.append(
                    topic,
                    json!({"task_id":"t","event_id":"cancel","status":"cancelled"}),
                )
            })
            .await?;
        let error = api
            .reserve_effect(authorized(effect_transition(&q, &pending, None)))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        let key = q.update.unwrap().key.unwrap();
        assert_eq!(
            api.read_checkpoint(authorized(key))
                .await?
                .into_inner()
                .value,
            Some(pending.to_string())
        );
    }
    Ok(())
}

#[tokio::test]
async fn gated_effect_requires_sealed_approval_and_no_refusal_or_gap() -> Result<()> {
    for case in ["valid", "wrong_id", "denied", "gap", "unsealed"] {
        let dir = tempdir()?;
        let (api, mut q) = bridge_api(dir.path(), "partitioned")?;
        let mut pending = pending_effect();
        let question = "b".repeat(32);
        pending["question_id"] = json!(question);
        pending["announced"] = json!(true);
        pending["decision"] = json!(true);
        pending["decision_id"] = json!(if case == "wrong_id" { "missing" } else { "yes" });
        let mut cursor = "yes";
        let mut votes = vec![("yes", true)];
        if case == "denied" {
            votes.push(("no", false));
            cursor = "no";
        }
        for (id, approved) in votes {
            let event = json!({"task_id":"t","event_id":id,"payload":{"action":"approve","question_id":question,
                "interaction_id":id,"expected_revision":0,"input":{"approved":approved}}});
            api.0
                .run(move |s| s.append("reports.feedback", event))
                .await?;
        }
        pending["cursor"] = json!(cursor);
        save_pending(&api, &q, &pending).await?;
        let mut token = feedback::seal(
            api.0.clone(),
            q.topic.clone(),
            q.group.clone(),
            feedback::SealRequest {
                offset: q.offset,
                generation: q.generation,
                status_topic: "reports.status".into(),
                control_topic: "reports.feedback".into(),
                after: Some(cursor.into()),
            },
        )
        .await?
        .finalization_id;
        if case == "unsealed" {
            token.push('x');
        }
        if case == "gap" {
            api.0
                .run(|s| {
                    Ok(s.db.execute(
                        "INSERT OR REPLACE INTO floors VALUES('reports.feedback',3)",
                        [],
                    )?)
                })
                .await?;
        }
        let reserve = effect_transition(&q, &pending, Some(&token));
        let result = api.reserve_effect(authorized(reserve.clone())).await;
        if case == "valid" {
            result?;
            let update = q.update.as_mut().unwrap();
            update.expected = Some(reserve.update.unwrap().value);
            update.value = "saved result".into();
            let mut done = bridge_status(&q, "completed");
            assert!(
                api.checkpoint_and_complete(authorized(done.clone()))
                    .await
                    .is_err()
            );
            done.finalization_id = Some(token);
            api.checkpoint_and_complete(authorized(done)).await?;
        } else {
            assert_eq!(result.unwrap_err().code(), Code::FailedPrecondition);
        }
    }
    Ok(())
}
