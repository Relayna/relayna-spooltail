use super::*;
use std::{fs::OpenOptions, io::Write};
use tempfile::tempdir;

fn record(id: &str) -> Value {
    json!({"task_id":"T7","event_id":id,"status":"running","meta":{"level":1}})
}

#[tokio::test]
async fn task_reads_serialize_the_same_record_after_a_new_append() -> Result<()> {
    use axum::body::to_bytes;

    let dir = tempdir()?;
    let broker = Broker::new(Store::open(dir.path())?);
    let scope = || Path(("status".into(), "T7".into()));
    for id in ["E41", "E42"] {
        let offset = broker.run(move |s| s.append("status", record(id))).await?;
        let response = latest(State(broker.clone()), scope())
            .await
            .map_err(|e| e.0)?
            .into_response();
        let bytes = to_bytes(response.into_body(), 4096).await?;
        let body: Value = serde_json::from_slice(&bytes)?;
        assert_eq!(body, json!({"offset":offset,"event":record(id)}));
    }
    let response = history(
        State(broker),
        scope(),
        Query(Resume {
            after: Some("E41".into()),
        }),
    )
    .await
    .map_err(|e| e.0)?
    .into_response();
    let bytes = to_bytes(response.into_body(), 4096).await?;
    let page: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(page, json!([{"offset":2,"event":record("E42")}]));
    Ok(())
}

#[tokio::test]
async fn cancelled_history_keeps_its_slot_until_the_blocking_read_finishes() -> Result<()> {
    let dir = tempdir()?;
    let broker = Broker::new(Store::open(dir.path())?);
    let reader = broker.clone();
    let (started, running) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let request = tokio::spawn(async move {
        reader
            .history_page(move |_| {
                started.send(()).unwrap();
                released.blocking_recv()?;
                Ok(Vec::new())
            })
            .await
    });
    running.await?;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert_eq!(broker.history_reader.available_permits(), 0);
    release.send(()).unwrap();
    broker.history_page(|s| s.page("status", "T7", 0)).await?;
    assert_eq!(broker.history_reader.available_permits(), 1);
    Ok(())
}

#[tokio::test]
async fn append_during_replay_is_delivered_after_the_page() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    for id in ["E41", "E42"] {
        store.append("status", record(id))?;
    }
    let b = Broker::new(store);
    let mut sub = feed(b.clone(), "status".into(), "T7".into(), Some("E41".into()));
    assert_eq!(sub.next().await.unwrap().kind, "ready");
    assert_eq!(sub.next().await.unwrap().id.as_deref(), Some("E42"));
    // The generator is suspended in its replay page, before its first live wait.
    let reply = append(
        State(b),
        Path("status".into()),
        Query(AppendQuery {
            owner_service: None,
        }),
        Json(record("E43")),
    )
    .await
    .map_err(|e| e.0)?;
    assert_eq!(reply.0["offset"], 3);
    let next = tokio::time::timeout(std::time::Duration::from_secs(1), sub.next()).await?;
    assert_eq!(next.unwrap().id.as_deref(), Some("E43"));
    Ok(())
}

#[tokio::test]
async fn first_event_after_ready_is_shared_on_an_empty_task() -> Result<()> {
    let dir = tempdir()?;
    let b = Broker::new(Store::open(dir.path())?);
    let mut a = feed(b.clone(), "status".into(), "T7".into(), None);
    let mut b_reader = feed(b.clone(), "status".into(), "T7".into(), None);
    assert_eq!(a.next().await.unwrap().kind, "ready");
    assert_eq!(b_reader.next().await.unwrap().kind, "ready");
    publish(b.clone(), "status".into(), record("first"), None, None).await?;
    let first = a.next().await.unwrap();
    assert_eq!(first.id.as_deref(), Some("first"));
    assert!(Arc::ptr_eq(&first, &b_reader.next().await.unwrap()));
    assert_eq!(b.stats().await?.payload_reads, 0);
    Ok(())
}

#[tokio::test]
async fn live_fanout_shares_commits_and_recovers_one_lagging_reader() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    store.append("status", record("seed"))?;
    let b = Broker::new(store);
    let mut readers: Vec<_> = (0..3)
        .map(|_| feed(b.clone(), "status".into(), "T7".into(), None))
        .collect();
    for reader in &mut readers {
        assert_eq!(reader.next().await.unwrap().kind, "ready");
        assert_eq!(reader.next().await.unwrap().id.as_deref(), Some("seed"));
    }
    let before = b.stats().await?.payload_reads;
    let mut slow = readers.pop().unwrap();
    let count = live::LIVE_SLOTS + 3;
    for n in 1..=count {
        let id = n.to_string();
        let mut event = record(&id);
        if n == count {
            event["status"] = json!("completed");
        }
        publish(b.clone(), "other".into(), record(&id), None, None).await?;
        publish(b.clone(), "status".into(), event, None, None).await?;
        let a = readers[0].next().await.unwrap();
        let other = readers[1].next().await.unwrap();
        assert!(Arc::ptr_eq(&a, &other));
        assert_eq!(a.id.as_deref(), Some(id.as_str()));
    }
    assert_eq!(b.stats().await?.payload_reads, before);
    for n in 1..=count {
        assert_eq!(slow.next().await.unwrap().id, Some(n.to_string()));
    }
    assert_eq!(b.stats().await?.payload_reads - before, count as u64);
    assert!(slow.next().await.is_none());
    for mut reader in readers {
        assert!(reader.next().await.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn live_window_honors_retention_and_only_broadcasts_successful_new_records() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    store.append("status", record("seed"))?;
    let b = Broker::new(store);
    let mut reader = feed(b.clone(), "status".into(), "T7".into(), None);
    assert_eq!(reader.next().await.unwrap().kind, "ready");
    assert_eq!(reader.next().await.unwrap().id.as_deref(), Some("seed"));
    b.run(|s| {
        let (_, mut notices) = s.live.subscribe("status", "T7");
        let offset = s.append("status", record("A"))?;
        assert_eq!(notices.try_recv()?.0, offset);
        assert_eq!(s.append("status", record("A"))?, offset);
        let mut conflict = record("A");
        conflict["meta"] = json!(2);
        assert!(s.append("status", conflict).is_err());
        assert!(matches!(
            notices.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        let retained = s.append("status", record("B"))?;
        s.expire_before("status", retained)
    })
    .await?;
    let gap = reader.next().await.unwrap();
    assert_eq!(gap.kind, "gap");
    assert_eq!(
        serde_json::from_str::<Value>(gap.data.get())?["earliest_event_id"],
        "B"
    );
    assert!(reader.next().await.is_none());
    Ok(())
}

#[test]
fn acknowledged_single_journal_offsets_survive_loss_of_the_index_wal_suffix() -> Result<()> {
    let dir = tempdir()?;
    let crash = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let seed = store.append("status", record("seed"))?;
    store.commit("status", "audit", seed, None)?;
    store.db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    // Preserve the last durable SQLite prefix. Supply none of the later WAL
    // transactions on restart, even if the OS happened to write some of them.
    std::fs::copy(
        dir.path().join("index.sqlite"),
        crash.path().join("index.sqlite"),
    )?;
    let mut offsets = Vec::new();
    for i in 0..18 {
        let topic = if i % 2 == 0 { "status" } else { "other" };
        let mut event = record(&i.to_string());
        event["payload"] = json!("x".repeat(512 * 1024));
        offsets.push((topic, store.append(topic, event)?));
    }
    for entry in std::fs::read_dir(dir.path())? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "seg") {
            std::fs::copy(&path, crash.path().join(path.file_name().unwrap()))?;
        }
    }
    assert!(crash.path().join("00000000000000000001.seg").exists());
    let mut recovered = Store::open(crash.path())?;
    assert_eq!(recovered.recovered_frames, offsets.len());
    assert_eq!(
        recovered
            .group_next("status", "audit", None)?
            .unwrap()
            .offset,
        offsets[0].1
    );
    for (i, (topic, offset)) in offsets.into_iter().enumerate() {
        let event = recovered.read(offset)?.event;
        assert_eq!(event["event_id"], i.to_string());
        assert_eq!(event["payload"].as_str().unwrap().len(), 512 * 1024);
        assert_eq!(recovered.append(topic, event)?, offset);
    }
    Ok(())
}

#[test]
fn truncates_incomplete_tail_and_rejects_bad_checksum() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let first = store.append("status", record("E1"))?;
    assert!(
        Store::open(dir.path()).is_err(),
        "requires exclusive volume ownership"
    );
    drop(store);
    let path = dir.path().join("00000000000000000000.seg");
    let end = path.metadata()?.len();
    let mut file = OpenOptions::new().append(true).open(&path)?;
    file.write_all(&20u32.to_le_bytes())?;
    file.write_all(&0u32.to_le_bytes())?;
    file.write_all(b"torn")?;
    file.sync_all()?;
    let mut store = Store::open(dir.path())?;
    assert_eq!(path.metadata()?.len(), end);
    assert_eq!(store.read(first)?.event, record("E1"));
    assert_eq!(store.append("status", record("E2"))?, first + 1);
    drop(store);
    file.write_all(&2u32.to_le_bytes())?;
    file.write_all(&0u32.to_le_bytes())?;
    file.write_all(b"{}")?;
    file.sync_all()?;
    assert!(
        Store::open(dir.path())
            .err()
            .unwrap()
            .to_string()
            .contains("checksum")
    );
    Ok(())
}

#[tokio::test]
async fn partition_can_write_ahead_of_global_visibility() -> Result<()> {
    use std::time::Duration;

    let dir = tempdir()?;
    let mut store = Store::open_mode(dir.path(), Some("partitioned"))?;
    store.configure_index_batch_size(8)?;
    store.configure_service_partitions([("orders".into(), vec![1])].into())?;
    let slow_journal = store.journal(0)?;
    let mut earlier = Frame::new("status".into(), record("earlier"), None)?;
    let Prepared::Write(body) = store.prepare_append(&mut earlier, 0)? else {
        panic!("expected a new record");
    };
    let broker = Broker::new(store);
    let publish_order = |task: &str| {
        tokio::spawn(publish(
            broker.clone(),
            "status".into(),
            json!({"task_id":task,"event_id":"placed"}),
            None,
            Some("orders".into()),
        ))
    };
    let first = publish_order("order-a");
    let second = publish_order("order-b");
    let staged = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if broker
                .run(|s| Ok(s.is_appending("order-a")? && s.is_appending("order-b")?))
                .await?
            {
                return Ok::<_, anyhow::Error>(
                    !first.is_finished()
                        && !second.is_finished()
                        && broker
                            .run(|s| s.group_next("status", "audit", None))
                            .await?
                            .is_none(),
                );
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let duplicate = publish_order("order-a");
    // Release the earlier reservation even if staging timed out, so the
    // blocking publishers can finish and the test runtime can shut down.
    let write = slow_journal.lock().await.append(&earlier, 0, &body);
    let earliest = finish_publish(&broker, &earlier, 0, write, std::time::Instant::now())?;
    let first = first.await??;
    let second = second.await??;
    let repeated = duplicate.await??;
    assert!(staged??, "a later record became visible across the gap");
    assert_eq!(first.partition, 1);
    assert_eq!(second.partition, 1);
    assert_eq!(repeated.offset, first.offset);
    assert_eq!(
        [
            first.offset.min(second.offset),
            first.offset.max(second.offset)
        ],
        [earliest.offset + 1, earliest.offset + 2]
    );
    Ok(())
}

#[test]
fn grouped_sync_seals_segments_before_rotation() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open_mode(dir.path(), Some("partitioned"))?;
    store.configure_index_batch_size(8)?;
    let payload = "x".repeat(1_000_000);
    let mut staged = Vec::new();
    {
        let journal = store.journal(0)?;
        let mut journal = journal.blocking_lock();
        for n in 0..9 {
            let mut frame = Frame::new(
                "status".into(),
                json!({"task_id":format!("order-{n}"),"event_id":"placed","payload":payload}),
                None,
            )?;
            let Prepared::Write(body) = store.prepare_append(&mut frame, 0)? else {
                panic!("expected a new record");
            };
            let append = journal.stage_append(Arc::new(frame), 0, &body)?;
            assert_eq!(append.leader, n == 0 || n == 8);
            staged.push(append);
        }
        // The first eight receipts must be ready with the next segment open,
        // even though its own sync has not been called.
        for append in staged.drain(..8) {
            assert_eq!(append.wait()?.segment, 0);
        }
        journal.flush_staged()?;
        assert_eq!(staged.pop().unwrap().wait()?.segment, 1);
    }
    assert!(store.group_next("status", "audit", None)?.is_none());
    drop(store);
    let store = Store::open(dir.path())?;
    assert_eq!(store.read(1)?.event["task_id"], "order-0");
    assert_eq!(store.read(9)?.event["task_id"], "order-8");
    Ok(())
}

#[test]
fn group_created_before_retention_cannot_skip_unprocessed_record() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let first = store.append("status", record("one"))?;
    let next = store.append("status", record("two"))?;
    assert_eq!(
        store.group_next("status", "audit", None)?.unwrap().offset,
        first
    );
    store.expire_before("status", next)?;
    assert!(store.group_next("status", "audit", None).is_err());
    assert_eq!(
        store
            .group_next("status", "new-group", None)?
            .unwrap()
            .offset,
        next
    );
    assert_eq!(
        store
            .claim("status", "worker", 1000, None)?
            .unwrap()
            .record
            .offset,
        first
    );
    Ok(())
}

#[test]
fn delayed_retry_has_no_active_completion_lease() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let offset = store.append("work", record("queued"))?;
    let claim = store.claim("work", "workers", 60_000, None)?.unwrap();
    store.settle("work", "workers", offset, claim.generation, "retry", 60_000)?;
    for generation in [claim.generation, claim.generation + 1] {
        let lease = WorkLease {
            topic: "work".into(),
            group: "workers".into(),
            offset,
            generation,
        };
        let event = json!({"task_id":"T7","event_id":"final","status":"completed"});
        let err = store.complete(lease, "status", event).unwrap_err();
        assert!(matches!(
            err.downcast_ref::<Problem>(),
            Some(Problem::StaleLease(_))
        ));
    }
    assert!(store.page("status", "T7", 0)?.is_empty());
    assert!(store.claim("work", "workers", 1000, None)?.is_none());
    Ok(())
}

#[test]
fn deferred_wakes_require_opt_in_and_a_new_control_for_the_same_task() -> Result<()> {
    let topic = "team.translate.tasks";
    for enabled in [false, true] {
        let dir = tempdir()?;
        let mut store = Store::open(dir.path())?;
        if enabled {
            store.enable_deferred_wakes()?;
        }
        let offset = store.append(topic, record("queued"))?;
        let feedback = "team.translate.feedback";
        let previous = store.append(feedback, record("previous"))?;
        for group in ["workers", "other", "active"] {
            let lease = store.claim(topic, group, 60_000, None)?.unwrap();
            if group != "active" {
                store.settle(topic, group, offset, lease.generation, "defer", 60_000)?;
            }
        }
        assert_eq!(store.append(feedback, record("previous"))?, previous);
        store.append(feedback, json!({"task_id":"T8","event_id":"other"}))?;
        for unrelated in [
            "translate.feedback",
            "team.translate.status",
            "team.translate.cancelled",
        ] {
            store.append(unrelated, record("ignored"))?;
        }
        assert!(store.claim(topic, "workers", 60_000, None)?.is_none());
        store.append(feedback, record("new"))?;
        assert!(store.claim(topic, "active", 60_000, None)?.is_none());
        store.settle(topic, "active", offset, 1, "ack", 0)?;
        for group in ["workers", "other"] {
            let resumed = store.claim(topic, group, 60_000, None)?;
            if !enabled {
                assert!(resumed.is_none());
                continue;
            }
            let claim = resumed.unwrap();
            assert_eq!(
                (claim.record.offset, claim.generation, claim.deferrals),
                (offset, 3, 1)
            );
            let stale = store.settle(topic, group, offset, 1, "ack", 0).unwrap_err();
            assert!(matches!(
                stale.downcast_ref::<Problem>(),
                Some(Problem::StaleLease(_))
            ));
            store.settle(topic, group, offset, claim.generation, "retry", 60_000)?;
        }
        // A previous deferral must never make an explicit retry interruptible.
        store.append("team.translate.cancel", record("cancel"))?;
        assert!(store.claim(topic, "workers", 60_000, None)?.is_none());
        let stats = store.work_stats(topic, "workers", None, None)?;
        assert_eq!(
            (stats.delayed, stats.retries_total),
            (1, u64::from(enabled))
        );
    }
    Ok(())
}

#[test]
fn controls_during_a_lease_survive_renewal_and_restart_without_repeated_wakes() -> Result<()> {
    for mode in ["shared", "partitioned"] {
        let dir = tempdir()?;
        let mut store = Store::open_mode(dir.path(), Some(mode))?;
        store.enable_deferred_wakes()?;
        let topic = "translate.tasks";
        let offset = store.append(topic, record("queued"))?;
        let lease = store.claim(topic, "g", 60_000, None)?.unwrap();
        let control = store.append("translate.feedback", record("input"))?;
        store.settle(topic, "g", offset, lease.generation, "renew", 60_000)?;
        drop(store);

        let mut store = Store::open(dir.path())?;
        store.enable_deferred_wakes()?;
        store.settle(topic, "g", offset, lease.generation, "defer", 60_000)?;
        let resumed = store.claim(topic, "g", 60_000, None)?.unwrap();
        assert_eq!(resumed.deferrals, 1);
        store.settle(topic, "g", offset, resumed.generation, "defer", 60_000)?;
        assert_eq!(
            store.append("translate.feedback", record("input"))?,
            control
        );
        assert!(store.claim(topic, "g", 60_000, None)?.is_none());

        // Crash after journal sync, before publishing the control and its wake.
        let mut frame = Frame::new("translate.feedback".into(), record("next"), None)?;
        let Prepared::Write(body) = store.prepare_append(&mut frame, 0)? else {
            panic!("expected new feedback");
        };
        store.journal(0)?.blocking_lock().write(&body)?;
        assert!(store.claim(topic, "g", 60_000, None)?.is_none());
        drop(store);

        let mut store = Store::open(dir.path())?;
        store.enable_deferred_wakes()?;
        assert_eq!(store.recovered_frames, 1);
        let replay = store.page("translate.feedback", "T7", control)?;
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].event, record("next"));
        let claim = store.claim(topic, "g", 60_000, None)?.unwrap();
        assert_eq!(
            (claim.record.offset, claim.generation, claim.deferrals),
            (offset, 5, 2)
        );
        assert_eq!(store.work_stats(topic, "g", None, None)?.retries_total, 0);
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_wakes_a_waiting_worker_on_the_current_partition() -> Result<()> {
    use std::time::Duration;
    let dir = tempdir()?;
    let mut store = Store::open_mode(dir.path(), Some("partitioned"))?;
    store.configure_index_batch_size(8)?;
    store.enable_deferred_wakes()?;
    let topic = "translate.tasks";
    let offset = store.append(topic, record("queued"))?;
    let lease = store.claim(topic, "g", 60_000, None)?.unwrap();
    store.settle(topic, "g", offset, lease.generation, "defer", 60_000)?;
    store.ensure_partition(1)?;
    store.move_task("T7", 0, 1)?;
    let broker = Broker::new(store);
    let worker = broker.clone();
    let waiting = tokio::spawn(async move {
        worker
            .claim_work(topic.into(), "g".into(), 60_000, Some(1), 10_000)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while broker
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
    request_cancellation(
        broker.clone(),
        topic.into(),
        "T7".into(),
        CancellationTopics {
            status_topic: "translate.status".into(),
            cancel_topic: "translate.cancel".into(),
        },
    )
    .await?;
    let claim = tokio::time::timeout(Duration::from_secs(2), waiting)
        .await???
        .unwrap();
    assert_eq!(
        (claim.record.offset, claim.partition, claim.generation),
        (offset, 1, 3)
    );
    Ok(())
}

#[test]
fn deferrals_survive_restart_and_are_scoped_to_a_group_and_redrive() -> Result<()> {
    for mode in ["shared", "partitioned"] {
        let dir = tempdir()?;
        let mut store = Store::open_mode(dir.path(), Some(mode))?;
        let offset = store.append("work", record("queued"))?;
        let first = store.claim("work", "workers", 60_000, None)?.unwrap();
        assert_eq!((first.generation, first.deferrals), (1, 0));
        store.settle("work", "workers", offset, first.generation, "defer", 1)?;
        drop(store);

        std::thread::sleep(std::time::Duration::from_millis(2));
        let mut store = Store::open(dir.path())?;
        let other = store.claim("work", "other", 60_000, None)?.unwrap();
        assert_eq!((other.generation, other.deferrals), (1, 0));
        let next = store.claim("work", "workers", 60_000, None)?.unwrap();
        assert_eq!((next.generation, next.deferrals), (3, 1));
        for (action, delay) in [("ack", 0), ("renew", 1000), ("defer", 1)] {
            let err = store
                .settle("work", "workers", offset, first.generation, action, delay)
                .unwrap_err();
            assert!(matches!(
                err.downcast_ref::<Problem>(),
                Some(Problem::StaleLease(_))
            ));
        }
        store.settle("work", "workers", offset, next.generation, "retry", 0)?;
        let retry = store.claim("work", "workers", 60_000, None)?.unwrap();
        assert_eq!((retry.generation, retry.deferrals), (5, 1));
        store.settle(
            "work",
            "workers",
            offset,
            retry.generation,
            "dead-letter",
            0,
        )?;
        store.redrive_dead_letter("work", "workers", offset, retry.generation)?;
        let redriven = store.claim("work", "workers", 60_000, None)?.unwrap();
        assert_eq!((redriven.generation, redriven.deferrals), (6, 0));
        store.settle(
            "work",
            "workers",
            offset,
            redriven.generation,
            "defer",
            3_600_000,
        )?;
        let stats = store.work_stats("work", "workers", None, None)?;
        assert_eq!((stats.delayed, stats.leased, stats.ready), (1, 0, 0));
        assert_eq!((stats.retries_total, stats.retries_per_minute), (1, 1));
        assert_eq!(stats.expired_lease_redeliveries_total, 0);
        drop(store);
        let mut store = Store::open(dir.path())?;
        assert!(store.claim("work", "workers", 60_000, None)?.is_none());
        assert_eq!(store.work_stats("work", "workers", None, None)?.delayed, 1);
    }
    Ok(())
}

#[test]
fn torn_completion_preserves_the_lease_and_publishes_nothing() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let offset = store.append("work", record("queued"))?;
    let claim = store.claim("work", "workers", 60_000, None)?.unwrap();
    let lease = || WorkLease {
        topic: "work".into(),
        group: "workers".into(),
        offset,
        generation: claim.generation,
    };
    let event = json!({"task_id":"T7","event_id":"final","status":"completed"});
    let segment = dir.path().join("00000000000000000000.seg");
    let before = segment.metadata()?.len();
    // Fail the lease update after the index insert in the same transaction.
    store.db.execute_batch(
        "CREATE TEMP TRIGGER fail_settlement BEFORE UPDATE ON leases
         BEGIN SELECT RAISE(ABORT,'injected failure'); END;",
    )?;
    let error = store
        .complete(lease(), "status", event.clone())
        .unwrap_err();
    assert!(error.to_string().contains("injected failure"));
    assert!(store.page("status", "T7", 0)?.is_empty());
    store.db.execute_batch("DROP TRIGGER fail_settlement")?;
    assert!(store.claim("work", "workers", 1000, None).is_err());
    assert!(
        store
            .settle("work", "workers", offset, claim.generation, "ack", 0)
            .is_err()
    );
    drop(store);

    // Simulate a torn final frame. Recovery must discard the entire operation.
    let file = OpenOptions::new().write(true).open(&segment)?;
    file.set_len(file.metadata()?.len() - 1)?;
    file.sync_all()?;
    let mut store = Store::open(dir.path())?;
    assert_eq!(store.recovered_frames, 0);
    assert_eq!(segment.metadata()?.len(), before);
    assert!(store.page("status", "T7", 0)?.is_empty());
    let status_offset = store.complete(lease(), "status", event.clone())?;
    assert_eq!(store.complete(lease(), "status", event)?, status_offset);
    assert!(store.claim("work", "workers", 1000, None)?.is_none());
    Ok(())
}

#[test]
fn rolling_segments_preserves_indexed_reads_and_topic_isolation() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    for i in 0..10 {
        let mut event = record(&format!("E{i}"));
        event["payload"] = Value::String("x".repeat(950_000));
        store.append("bulk", event)?;
    }
    let offset = store.append("status", record("E0"))?;
    drop(store);
    let store = Store::open(dir.path())?;
    assert!(dir.path().join("00000000000000000001.seg").exists());
    assert_eq!(store.recovered_frames, 0);
    assert_eq!(store.latest("status", "T7")?.offset, offset);
    assert_eq!(store.latest("bulk", "T7")?.event["event_id"], "E9");
    Ok(())
}

#[test]
fn task_history_pages_sparse_records_across_a_partition_move() -> Result<()> {
    for mode in ["shared", "partitioned"] {
        let dir = tempdir()?;
        let mut store = Store::open_mode(dir.path(), Some(mode))?;
        let mut expected = Vec::new();
        for n in 0..67 {
            if n == 32 {
                store.ensure_partition(1)?;
                store.move_task("T7", 0, 1)?;
            }
            let event = record(&format!("E{n}"));
            let offset = store.append("status", event.clone())?;
            expected.push((offset, u32::from(n >= 32), event.clone()));
            store.append("other-topic", event.clone())?;
            let mut other_task = event;
            other_task["task_id"] = json!("other-task");
            store.append("status", other_task)?;
        }
        drop(store);
        let store = Store::open(dir.path())?;
        for (cursor, expected_page) in [(None, &expected[..64]), (Some("E63"), &expected[64..])] {
            let after = store.resolve("status", "T7", cursor)?;
            let before = store.payload_reads.get();
            let page = store.page("status", "T7", after)?;
            let actual: Vec<_> = page
                .into_iter()
                .map(|r| (r.offset, r.partition, r.event))
                .collect();
            assert_eq!(actual, expected_page);
            assert_eq!(store.payload_reads.get() - before, actual.len() as u64);
        }
        let end = store.resolve("status", "T7", Some("E66"))?;
        assert!(store.page("status", "T7", end)?.is_empty());
    }
    Ok(())
}

#[test]
fn task_history_reports_a_gap_if_retention_advances_between_pages() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    store.append("status", record("expired"))?;
    let after = store.resolve("status", "T7", Some("expired"))?;
    store.append("status", record("also-expired"))?;
    let retained = store.append("status", record("retained"))?;
    store.expire_before("status", retained)?;
    let err = store.page("status", "T7", after).unwrap_err();
    assert!(
        matches!(err.downcast_ref::<Problem>(), Some(Problem::Gap { earliest }) if earliest.as_deref() == Some("retained"))
    );
    let start = store.resolve("status", "T7", None)?;
    let page = store.page("status", "T7", start)?;
    assert_eq!(
        page.iter().map(|r| r.offset).collect::<Vec<_>>(),
        [retained]
    );

    store.expire_before("status", retained + 1)?;
    let err = store.page("status", "T7", after).unwrap_err();
    assert!(matches!(
        err.downcast_ref::<Problem>(),
        Some(Problem::Gap { earliest: None })
    ));
    Ok(())
}

#[test]
fn stream_batch_reads_sparse_records_across_partitions_and_segment_rollover() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let large = |id: &str| {
        let mut event = record(id);
        event["payload"] = Value::String("x".repeat(950_000));
        event
    };
    for i in 0..6 {
        store.append("other", large(&format!("fill-{i}")))?;
    }
    let first = large("first");
    let first_offset = store.append("status", first.clone())?;
    store.append("other", large("skipped"))?;

    store.configure_service_partitions([("other-partition".into(), vec![2])].into())?;
    let mut other = record("from-partition-two");
    other["task_id"] = json!("another-task");
    assert_eq!(
        store.partition_for("another-task", Some("other-partition"))?,
        2
    );
    let other_offset = store.append("status", other.clone())?;

    let second = large("on-next-segment");
    let second_offset = store.append("status", second.clone())?;
    let third = record("same-segment");
    let third_offset = store.append("status", third.clone())?;
    let tail_offset = store.append("status", large("over-byte-limit"))?;
    assert!(dir.path().join("00000000000000000001.seg").exists());

    let before = store.payload_reads.get();
    let (after, page) = store.next_batch("status", "audit", None, 64)?;
    let expected = [
        (first_offset, 0, first),
        (other_offset, 2, other),
        (second_offset, 0, second),
        (third_offset, 0, third),
    ];
    assert_eq!(page.len(), expected.len());
    for (record, (offset, partition, event)) in page.into_iter().zip(expected) {
        assert_eq!(
            (record.offset, record.partition, record.event),
            (offset, partition, event)
        );
    }
    let fetched = store.payload_reads.get();
    assert_eq!(fetched - before, 4);
    store.commit_batch("status", "audit", None, after, third_offset, 4)?;
    assert_eq!(store.payload_reads.get(), fetched);
    let (after, tail) = store.next_batch("status", "audit", None, 64)?;
    assert_eq!(after, third_offset);
    assert_eq!(
        tail.iter().map(|record| record.offset).collect::<Vec<_>>(),
        [tail_offset]
    );
    Ok(())
}

#[test]
fn stateless_replay_obeys_retention_without_creating_checkpoints() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let expired = store.append("status", record("expired"))?;
    store.append("other", record("interleaved"))?;
    let retained = store.append("status", record("retained"))?;

    let (after, records) = store.read_after_batch("status", Some(expired), 1)?;
    assert_eq!(after, expired);
    assert_eq!(records[0].offset, retained);
    store.expire_before("status", retained)?;
    assert!(store.read_after_batch("status", Some(expired), 1).is_err());
    let (after, records) = store.read_after_batch("status", None, 1)?;
    assert_eq!(after, retained - 1);
    assert_eq!(records[0].offset, retained);
    assert!(
        store
            .read_after_batch("status", Some(retained), 1)?
            .1
            .is_empty()
    );
    assert!(store.read_after_batch("status", Some(-1), 1).is_err());
    assert!(store.read_after_batch("status", None, 65).is_err());
    let count: i64 = store
        .db
        .query_row("SELECT count(*) FROM cursors", [], |row| row.get(0))?;
    assert_eq!(count, 0);
    Ok(())
}

#[test]
fn stream_batch_commits_a_consecutive_prefix_and_recovers_checkpoint() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let first = store.append("status", record("first"))?;
    let unrelated = store.append("other", record("unrelated"))?;
    let second = store.append("status", record("second"))?;
    let third = store.append("status", record("third"))?;
    assert!(store.next_batch("status", "audit", None, 0).is_err());
    assert!(store.next_batch("status", "audit", None, 65).is_err());
    let (after, records) = store.next_batch("status", "audit", None, 2)?;
    assert_eq!(
        (after, records.iter().map(|r| r.offset).collect::<Vec<_>>()),
        (0, vec![first, second])
    );
    assert!(
        store
            .commit_batch("status", "audit", None, after, unrelated, 2)
            .is_err()
    );
    assert!(
        store
            .commit_batch("status", "audit", None, after, third, 2)
            .is_err()
    );
    assert!(
        store
            .commit_batch("status", "audit", None, after, first, 65)
            .is_err()
    );
    store.commit_batch("status", "audit", None, after, first, 1)?;
    store.commit_batch("status", "audit", None, after, first, 1)?;
    assert!(
        store
            .commit_batch("status", "audit", None, after, second, 2)
            .is_err()
    );

    drop(store);
    let mut store = Store::open(dir.path())?;
    assert_eq!(
        store.group_next("status", "audit", None)?.unwrap().offset,
        second
    );
    let (after, records) = store.next_batch("status", "audit", None, 64)?;
    assert_eq!(after, first);
    assert_eq!(
        records.iter().map(|r| r.offset).collect::<Vec<_>>(),
        [second, third]
    );
    store.expire_before("status", third)?;
    assert!(store.next_batch("status", "audit", None, 64).is_err());
    assert!(
        store
            .commit_batch("status", "audit", None, after, third, 2)
            .is_err()
    );
    let (after, records) = store.next_batch("status", "new-audit", None, 64)?;
    assert_eq!(after, third - 1);
    assert_eq!(records[0].offset, third);
    Ok(())
}

#[test]
fn partition_batch_stops_before_a_moved_tasks_uncommitted_predecessor() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let source = store.append("status", record("source"))?;
    store.configure_service_partitions([("target".into(), vec![2])].into())?;
    let mut local = record("local");
    local["task_id"] = json!("local-task");
    assert_eq!(store.partition_for("local-task", Some("target"))?, 2);
    let ready = store.append("status", local.clone())?;
    store.move_task("T7", 0, 2)?;
    let blocked = store.append("status", record("destination"))?;
    local["event_id"] = json!("later");
    let later = store.append("status", local)?;
    let (after, batch) = store.next_batch("status", "audit", Some(2), 32)?;
    assert_eq!(batch.iter().map(|r| r.offset).collect::<Vec<_>>(), [ready]);
    assert!(
        store
            .commit_batch(
                "status",
                "audit",
                Some(2),
                after,
                blocked,
                batch.len() as u32 + 1
            )
            .is_err()
    );
    store.commit_batch("status", "audit", Some(2), after, ready, batch.len() as u32)?;
    assert!(
        store
            .next_batch("status", "audit", Some(2), 32)?
            .1
            .is_empty()
    );
    let (after, _) = store.next_batch("status", "audit", Some(0), 32)?;
    store.commit_batch("status", "audit", Some(0), after, source, 1)?;
    let (after, batch) = store.next_batch("status", "audit", Some(2), 32)?;
    assert_eq!(after, ready);
    assert_eq!(
        batch.iter().map(|r| r.offset).collect::<Vec<_>>(),
        [blocked, later]
    );
    assert!(store.next_batch("status", "audit", None, 32).is_err());
    Ok(())
}

#[test]
fn expansion_and_move_preserve_offsets_leases_and_stream_order() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let first = store.append("status", record("started"))?;
    let work = store.append("work", record("queued"))?;
    let claim = store.claim("work", "workers", 60_000, None)?.unwrap();
    assert_eq!(claim.record.offset, work);
    assert_eq!(
        store.group_next("status", "audit", None)?.unwrap().offset,
        first
    );
    store.commit("status", "audit", first, None)?;

    store.ensure_partition(1)?;
    store.ensure_partition(2)?;
    store.ensure_partition(2)?;
    assert_eq!(store.partition_ids(), [0, 1, 2]);
    assert_eq!(store.task_partition("T7")?, 0);
    let second = store.append("status", record("running"))?;
    assert_eq!(store.read(second)?.partition, 0);

    store.move_task("T7", 0, 2)?;
    store.move_task("T7", 0, 2)?;
    assert!(store.move_task("T7", 0, 1).is_err());
    assert!(store.claim("work", "workers", 1000, Some(2))?.is_none());
    assert!(store.claim("work", "secondary", 1000, Some(0))?.is_none());
    let independent = store.claim("work", "secondary", 1000, Some(2))?.unwrap();
    assert_eq!(
        (independent.partition, independent.record.partition),
        (2, 0)
    );
    assert_eq!(independent.record.offset, work);
    let completion = || WorkLease {
        topic: "work".into(),
        group: "workers".into(),
        offset: work,
        generation: claim.generation,
    };
    let mut terminal = record("done");
    terminal["status"] = json!("completed");
    let third = store.complete(completion(), "status", terminal.clone())?;
    assert_eq!(store.read(third)?.partition, 2);
    assert_eq!(store.append("status", record("started"))?, first);

    // An old global reader retains its view. A reader opting into partitions
    // starts at the old checkpoint and consumes the source before the target.
    assert_eq!(
        store.group_next("status", "legacy", None)?.unwrap().offset,
        first
    );
    assert!(store.group_next("status", "audit", Some(2))?.is_none());
    assert_eq!(
        store
            .group_next("status", "audit", Some(0))?
            .unwrap()
            .offset,
        second
    );
    assert!(store.commit("status", "audit", third, Some(2)).is_err());
    store.commit("status", "audit", second, Some(0))?;
    assert_eq!(
        store
            .group_next("status", "audit", Some(2))?
            .unwrap()
            .offset,
        third
    );
    store.commit("status", "audit", third, Some(2))?;

    drop(store);
    let mut store = Store::open(dir.path())?;
    assert_eq!(store.task_partition("T7")?, 2);
    assert_eq!(store.complete(completion(), "status", terminal)?, third);
    assert!(store.group_next("status", "audit", Some(2))?.is_none());
    let after = store.resolve("status", "T7", Some("started"))?;
    let history = store.page("status", "T7", after)?;
    assert_eq!(
        history
            .iter()
            .map(|r| (r.offset, r.partition))
            .collect::<Vec<_>>(),
        [(second, 0), (third, 2)]
    );
    Ok(())
}

#[test]
fn recovers_cross_partition_completion_from_destination_journal() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let work = store.append("work", record("queued"))?;
    let claim = store.claim("work", "workers", 30_000, None)?.unwrap();
    store.ensure_partition(1)?;
    store.move_task("T7", 0, 1)?;
    let lease = || WorkLease {
        topic: "work".into(),
        group: "workers".into(),
        offset: work,
        generation: claim.generation,
    };
    let terminal = json!({"task_id":"T7","event_id":"final","status":"completed"});
    let mut frame = Frame::new("status".into(), terminal.clone(), Some(lease()))?;
    let Prepared::Write(body) = store.prepare_append(&mut frame, 1)? else {
        panic!("expected to write the terminal event");
    };
    store.journal(1)?.blocking_lock().write(&body)?;
    // Another broker operation cannot settle this lease while its completion is on disk.
    assert!(
        store
            .settle("work", "workers", work, claim.generation, "ack", 0)
            .is_err()
    );
    drop(store);

    let mut store = Store::open(dir.path())?;
    assert_eq!(store.recovered_frames, 1);
    let recovered = store.latest("status", "T7")?;
    assert_eq!(recovered.partition, 1);
    assert_eq!(
        store.complete(lease(), "status", terminal)?,
        recovered.offset
    );
    assert!(store.claim("work", "workers", 1000, Some(1))?.is_none());
    Ok(())
}

#[tokio::test]
async fn expansion_during_publish_keeps_placement_and_other_journals_can_write() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let new_task = (0..100)
        .map(|id| format!("new-{id}"))
        .find(|id| crc32fast::hash(id.as_bytes()) % 2 == 1)
        .unwrap();
    let event = json!({"task_id":new_task,"event_id":"first"});
    let mut frame = Frame::new("status".into(), event.clone(), None)?;
    let Prepared::Write(body) = store.prepare_append(&mut frame, 0)? else {
        panic!("expected to write the first event");
    };
    store.ensure_partition(1)?;
    assert_eq!(store.partition_for(&new_task, None)?, 0);
    let journal = store.journal(0)?;
    let write = journal.lock().await.write(&body);
    let initial = store.finish_append(&frame, 0, write)?;
    store.move_task(&new_task, 0, 1)?;
    let fresh = (0..100)
        .map(|id| format!("fresh-{id}"))
        .find(|id| {
            let hash = crc32fast::hash(id.as_bytes());
            hash % 2 == 1 && hash % 3 == 2
        })
        .unwrap();
    let fresh_offset = store.append("status", json!({"task_id":fresh,"event_id":"first"}))?;
    assert_eq!(store.read(fresh_offset)?.partition, 1);
    store.ensure_partition(2)?;
    assert_eq!(store.task_partition(&fresh)?, 1);
    let next_offset = store.append("status", json!({"task_id":fresh,"event_id":"second"}))?;
    assert_eq!(store.read(next_offset)?.partition, 1);
    let broker = Broker::new(store);
    let (locked, ready) = tokio::sync::oneshot::channel();
    let (unlock, released) = tokio::sync::oneshot::channel();
    let holder = tokio::task::spawn_blocking(move || {
        let _guard = journal.blocking_lock();
        locked.send(()).unwrap();
        let _ = released.blocking_recv();
    });
    ready.await?;
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        publish(
            broker.clone(),
            "status".into(),
            json!({"task_id":new_task,"event_id":"second"}),
            None,
            None,
        ),
    )
    .await;
    unlock.send(()).unwrap();
    holder.await?;
    let position = outcome??;
    assert_eq!(position.partition, 1);
    assert!(position.offset > initial.offset);
    assert_eq!(
        publish(broker, "status".into(), event, None, None)
            .await?
            .offset,
        initial.offset
    );
    Ok(())
}

#[test]
fn opens_legacy_index_without_rewriting_offsets_or_progress() -> Result<()> {
    let dir = tempdir()?;
    let event = record("queued");
    let frame = Frame::new("work".into(), event.clone(), None)?;
    let address = journal::Journal::create(dir.path())?.write(&serde_json::to_vec(&frame)?)?;
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute_batch(
        "CREATE TABLE records (
            offset INTEGER PRIMARY KEY, topic TEXT NOT NULL, task TEXT NOT NULL,
            event_id TEXT NOT NULL, segment INTEGER NOT NULL, pos INTEGER NOT NULL,
            len INTEGER NOT NULL, UNIQUE(topic,task,event_id));
         CREATE TABLE cursors (topic TEXT, name TEXT, offset INTEGER NOT NULL, PRIMARY KEY(topic,name));
         CREATE TABLE leases (topic TEXT, name TEXT, offset INTEGER, generation INTEGER NOT NULL,
            visible_at INTEGER NOT NULL, state TEXT NOT NULL, PRIMARY KEY(topic,name,offset));
         INSERT INTO cursors VALUES('work','audit',41);
         INSERT INTO leases VALUES('work','workers',41,3,9223372036854775807,'pending');
         INSERT INTO leases VALUES('work','other',41,2,0,'retry');",
    )?;
    db.execute(
        "INSERT INTO records VALUES(41,'work','T7','queued',0,0,?)",
        [i64::try_from(address.len)?],
    )?;
    drop(db);

    let mut store = Store::open(dir.path())?;
    assert_eq!(store.recovered_frames, 0);
    assert_eq!(store.read(41)?.event, event);
    assert!(store.group_next("work", "audit", None)?.is_none());
    let migrated = store.claim("work", "other", 60_000, None)?.unwrap();
    assert_eq!((migrated.generation, migrated.deferrals), (3, 0));
    store.settle("work", "other", 41, migrated.generation, "defer", 1000)?;
    store.ensure_partition(1)?;
    store.move_task("T7", 0, 1)?;
    let lease = WorkLease {
        topic: "work".into(),
        group: "workers".into(),
        offset: 41,
        generation: 3,
    };
    let terminal = json!({"task_id":"T7","event_id":"done","status":"completed"});
    assert_eq!(store.complete(lease, "status", terminal)?, 42);
    assert_eq!(store.read(42)?.partition, 1);
    assert_eq!(store.read(41)?.partition, 0);
    Ok(())
}

#[test]
fn split_indexes_publish_in_offset_order_and_recover_a_committed_suffix() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let previous = store.append("status", record("legacy"))?;
    let cursor = store.group_next("status", "global", None)?.unwrap();
    assert_eq!(cursor.offset, previous);
    store.commit("status", "global", previous, None)?;
    store.ensure_partition(1)?;
    let other = json!({"task_id":"other","event_id":"legacy"});
    store.append("other-topic", other)?;
    store.move_task("other", 0, 1)?;
    drop(store);

    let mut store = Store::open_mode(dir.path(), Some("partitioned"))?;
    assert_eq!(store.latest("status", "T7")?.offset, previous);
    assert_eq!(store.task_partition("other")?, 1);
    assert!(store.group_next("status", "global", None)?.is_none());
    let mut earlier = Frame::new("status".into(), record("earlier"), None)?;
    let mut later = Frame::new(
        "status".into(),
        json!({"task_id":"other","event_id":"later"}),
        None,
    )?;
    let Prepared::Write(earlier_body) = store.prepare_append(&mut earlier, 0)? else {
        panic!("expected a new record");
    };
    let Prepared::Write(later_body) = store.prepare_append(&mut later, 1)? else {
        panic!("expected a new record");
    };
    let later_offset = later.offset.unwrap();
    let later_write = store
        .journal(1)?
        .blocking_lock()
        .append(&later, 1, &later_body);
    assert!(later_write.is_ok());
    assert!(!store.can_publish(later_offset));
    assert!(store.group_next("status", "global", None)?.is_none());
    assert!(store.latest("status", "other").is_err());
    let earlier_offset = earlier.offset.unwrap();
    let earlier_write = store
        .journal(0)?
        .blocking_lock()
        .append(&earlier, 0, &earlier_body);
    let earlier_receipt = store.finish_append(&earlier, 0, earlier_write)?;
    assert_eq!(earlier_receipt.offset, earlier_offset);
    assert!(store.can_publish(later_offset));
    assert_eq!(
        store.group_next("status", "global", None)?.unwrap().offset,
        earlier_offset
    );
    store.commit("status", "global", earlier_offset, None)?;
    // The second shard committed before the first one, but its result was never
    // published before restart. Both receipt identities are already durable.
    drop(store);
    assert!(Store::open_mode(dir.path(), Some("shared")).is_err());
    let mut store = Store::open(dir.path())?;
    assert_eq!(store.recovered_frames, 0);
    assert_eq!(
        store.group_next("status", "global", None)?.unwrap().offset,
        later_offset
    );
    store.commit("status", "global", later_offset, None)?;
    assert!(store.group_next("status", "global", None)?.is_none());
    assert_eq!(
        store.append("status", json!({"task_id":"other","event_id":"later"}))?,
        later_offset
    );
    // An incomplete earlier reservation must not strand a later durable record.
    let mut missing = Frame::new("status".into(), record("lost-reservation"), None)?;
    let mut survivor = Frame::new(
        "status".into(),
        json!({"task_id":"other","event_id":"survivor"}),
        None,
    )?;
    assert!(matches!(
        store.prepare_append(&mut missing, 0)?,
        Prepared::Write(_)
    ));
    let Prepared::Write(survivor_body) = store.prepare_append(&mut survivor, 1)? else {
        panic!("expected a new record");
    };
    store
        .journal(1)?
        .blocking_lock()
        .append(&survivor, 1, &survivor_body)?;
    drop(store);
    let mut store = Store::open(dir.path())?;
    assert_eq!(
        store.group_next("status", "global", None)?.unwrap().offset,
        survivor.offset.unwrap()
    );
    assert_eq!(
        store.append("status", record("after-gap"))?,
        survivor.offset.unwrap() + 1
    );
    Ok(())
}

#[test]
fn partition_index_rollback_replays_acknowledged_completion() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open_mode(dir.path(), Some("partitioned"))?;
    let work = store.append("work", record("queued"))?;
    let claim = store.claim("work", "workers", 30_000, None)?.unwrap();
    store.append("other-topic", json!({"task_id":"other","event_id":"seed"}))?;
    store.ensure_partition(1)?;
    store.move_task("T7", 0, 1)?;
    let started = store.append("status", record("started"))?;
    store.commit("status", "audit", started, None)?;

    let index = dir.path().join("partition-indexes/1.sqlite");
    let snapshot = dir.path().join("before-completion.sqlite");
    {
        let db = rusqlite::Connection::open(&index)?;
        db.execute("VACUUM INTO ?", [snapshot.to_str().unwrap()])?;
    }

    let lease = || WorkLease {
        topic: "work".into(),
        group: "workers".into(),
        offset: work,
        generation: claim.generation,
    };
    let terminal = json!({"task_id":"T7","event_id":"done","status":"completed"});
    let finished = store.complete(lease(), "status", terminal.clone())?;
    let later = store.append("status", json!({"task_id":"other","event_id":"later"}))?;
    drop(store);

    // Model a power loss that rolls back the partition WAL while the synced
    // journal and the coordinator's applied completion remain durable.
    std::fs::rename(snapshot, index)?;
    let mut store = Store::open(dir.path())?;
    assert_eq!(store.recovered_frames, 1);
    assert_eq!(store.task_partition("T7")?, 1);
    assert!(store.claim("work", "workers", 1000, Some(1))?.is_none());
    assert_eq!(store.complete(lease(), "status", terminal)?, finished);
    let next = store.group_next("status", "audit", None)?.unwrap();
    assert_eq!((next.partition, next.offset), (1, finished));
    store.commit("status", "audit", finished, None)?;
    let next = store.group_next("status", "audit", None)?.unwrap();
    assert_eq!((next.partition, next.offset), (0, later));
    store.commit("status", "audit", later, None)?;
    assert!(store.group_next("status", "audit", None)?.is_none());
    Ok(())
}

#[test]
fn service_rules_protect_existing_routes_and_reserve_partitions_for_new_tasks() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    store.append("status", record("legacy"))?;

    assert!(
        store
            .configure_service_partitions([("one".into(), vec![8]), ("two".into(), vec![8])].into())
            .is_err()
    );
    assert_eq!(store.partition_ids(), [0]);

    store.configure_service_partitions([("urgent".into(), vec![0])].into())?;
    assert_eq!(store.partition_for("T7", Some("unmapped"))?, 0);
    assert!(store.partition_for("new-general", None).is_err());
    assert_eq!(store.partition_for("new-urgent", Some("urgent"))?, 0);

    store.ensure_partition(3)?;
    assert_eq!(store.partition_for("new-general", Some("unmapped"))?, 3);
    assert_eq!(store.partition_for("new-general", Some("urgent"))?, 3);
    Ok(())
}

#[test]
fn dynamic_moves_wait_for_task_writes_and_fence_old_tickets() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    store.configure_service_partitions(
        [("urgent".into(), vec![1]), ("general".into(), vec![4])].into(),
    )?;
    let original = store.route_for("T7", Some("urgent"))?;
    for task in ["A", "B", "C", "D"] {
        assert_eq!(store.partition_for(task, Some("urgent"))?, 1);
    }
    store.configure_service_partitions(
        [("urgent".into(), vec![1, 2]), ("general".into(), vec![4])].into(),
    )?;
    store.dynamic_placement = true;
    let queued = ["A", "B", "C", "D"]
        .into_iter()
        .map(|task| store.writer_ticket(task, None))
        .collect::<Result<Vec<_>>>()?;
    assert!(queued.iter().all(|ticket| ticket.placement.partition == 1));
    assert_eq!(store.route_for("fresh", Some("urgent"))?.partition, 2);

    let mut frame = Frame::new("work".into(), record("queued"), None)?;
    let Prepared::Write(body) = store.prepare_append(&mut frame, 1)? else {
        panic!("expected a new event");
    };
    assert_eq!(store.route_for("T7", Some("general"))?, original);
    let write = store.journal(1)?.blocking_lock().append(&frame, 1, &body);
    let work = store.finish_append(&frame, 1, write)?.offset;
    let claim = store.claim("work", "worker", 30_000, Some(1))?.unwrap();
    let moved = store.route_for("T7", Some("general"))?;
    assert_eq!(moved.partition, 2);
    assert_eq!(store.automatic_moves, 1);
    assert_eq!(store.read(work)?.partition, 1);
    let terminal = json!({"task_id":"T7","event_id":"done","status":"completed"});
    let completion = store.complete(
        WorkLease {
            topic: "work".into(),
            group: "worker".into(),
            offset: work,
            generation: claim.generation,
        },
        "status",
        terminal,
    )?;
    assert_eq!(store.read(completion)?.partition, 2);
    drop(queued);
    store.move_task("T7", 2, 1)?;
    let returned = store.route_for("T7", None)?;
    assert_eq!(returned.partition, original.partition);
    assert_ne!(returned, original);
    drop(store);

    let mut store = Store::open(dir.path())?;
    assert_eq!(store.route_for("T7", None)?, returned);
    Ok(())
}

#[test]
fn dead_letter_reasons_are_atomic_and_generation_scoped() -> Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    let offset = store.append("work", record("queued"))?;
    let claim = store.claim("work", "group", 30_000, None)?.unwrap();
    let mut request = Settlement {
        action: "ack".into(),
        offset,
        generation: claim.generation,
        delay_ms: 0,
        reason: Some("schema mismatch".into()),
    };
    assert!(store.apply_settlement("work", "group", &request).is_err());
    request.action = "dead-letter".into();
    for invalid in ["  ".to_owned(), "é".repeat(513)] {
        request.reason = Some(invalid);
        assert!(store.apply_settlement("work", "group", &request).is_err());
    }
    request.reason = Some("schema mismatch".into());
    store.apply_settlement("work", "group", &request)?;
    drop(store);
    let mut store = Store::open(dir.path())?;
    let entry = store.dead_letter("work", "group", offset)?;
    assert_eq!(entry.reason.as_deref(), Some("schema mismatch"));
    assert_eq!(
        store.list_dead_letters("work", "group", 0, 10)?[0].reason,
        entry.reason
    );
    store.redrive_dead_letter("work", "group", offset, entry.generation)?;
    request.generation = store
        .claim("work", "group", 30_000, None)?
        .unwrap()
        .generation;
    request.reason = None;
    store.apply_settlement("work", "group", &request)?;
    assert!(store.dead_letter("work", "group", offset)?.reason.is_none());
    Ok(())
}
