use super::*;
use crate::{
    access::tests::access,
    stream_members::{StreamAccess, StreamOwnership},
};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::Value;
use tempfile::tempdir;
use tower::ServiceExt;

fn pin(store: &Store, root: &Path) -> Result<Capture> {
    Capture::pin(
        store,
        root,
        Manifest {
            version: 1,
            tenant: "team".to_owned(),
            keys: access("team", "")?.fingerprints()?,
            files: BTreeMap::new(),
        },
    )
}

fn job(task: &str) -> Value {
    json!({"task_id":task, "event_id":"queued"})
}

#[test]
fn standby_fences_active_attempts_after_recovery_only() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path();
    let keys = access("team", "")?;
    assert!(Store::start(path, None, &keys, true).is_err());
    drop(Store::open(path)?);
    assert!(Store::start(path, None, &keys, true).is_err());
    let mut store = Store::start(path, None, &keys, false)?;
    let first = store.append("work", job("first"))?;
    let second = store.append("work", job("second"))?;
    let old = store.claim("work", "g", 60000, None)?.unwrap();
    let delayed = store.claim("work", "g", 60000, None)?.unwrap();
    store.settle("work", "g", second, delayed.generation, "defer", 60000)?;
    let member = store.join_stream_group("work", "project", "old", 60000)?;
    let owner = StreamAccess {
        partition: Some(0),
        ownership: Some(StreamOwnership {
            member_epoch: member.member_epoch,
            assignment_epoch: member.assignments[0].assignment_epoch,
        }),
    };
    store.commit("work", "project", first, owner)?;
    drop(store);
    assert!(Store::open(path).is_err());
    assert!(Store::start(path, None, &access("other", "")?, true).is_err());
    let mut store = Store::start(path, None, &keys, true)?;
    assert!(store.commit("work", "project", second, owner).is_err());
    let new = store.join_stream_group("work", "project", "new", 60000)?;
    assert!(new.member_epoch > member.member_epoch);
    let next = StreamAccess {
        partition: Some(0),
        ownership: Some(StreamOwnership {
            member_epoch: new.member_epoch,
            assignment_epoch: new.assignments[0].assignment_epoch,
        }),
    };
    assert_eq!(
        store.next_batch("work", "project", next, 1)?.1[0].offset,
        second
    );
    assert!(
        store
            .settle("work", "g", first, old.generation, "ack", 0)
            .is_err()
    );
    let fresh = store.claim("work", "g", 60000, None)?.unwrap();
    assert_eq!(fresh.record.offset, first);
    assert!(fresh.generation > old.generation);
    assert!(
        store
            .settle("work", "g", first, old.generation, "renew", 60000)
            .is_err()
    );
    store.settle("work", "g", first, fresh.generation, "ack", 0)?;
    assert!(store.claim("work", "g", 60000, None)?.is_none());
    Ok(())
}

#[test]
fn replica_pins_consistent_indexes_and_journal_prefixes() -> Result<()> {
    for mode in ["shared", "partitioned"] {
        let dir = tempdir()?;
        let root = tempdir()?;
        let dst = dir.path().join("recovered");
        let old = access("team", "")?;
        let new = access("team", "-new")?;
        let mut s = Store::start(&dir.path().join("data"), Some(mode), &old, false)?;
        s.ensure_partition(1)?;
        if mode == "partitioned" {
            s.configure_index_batch_size(4)?;
        }
        let first = s.append("jobs", job("a"))?;
        let lease = s.claim("jobs", "workers", 60000, None)?.unwrap();
        s.commit("jobs", "projection", first, None)?;
        let capture = pin(&s, root.path())?;
        assert!(pin(&s, root.path()).is_err());
        assert!(Store::start(capture.staging.path(), None, &old, false).is_err());
        let later = s.append("jobs", job("later"))?;
        s.settle("jobs", "workers", first, lease.generation, "ack", 0)?;
        let (name, sha) = capture.publish()?;
        let snapshot = root.path().join(name);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(snapshot.metadata()?.permissions().mode() & 0o077, 0);
        }
        assert!(Store::start(&snapshot, None, &old, false).is_err());
        assert!(restore(&snapshot, "wrong", &dst, &new).is_err());
        assert!(restore(&snapshot, &sha, &dst, &old).is_err());
        assert!(restore(&snapshot, &sha, &dst, &access("other", "-new")?).is_err());
        assert!(!dst.exists());
        restore(&snapshot, &sha, &dst, &new)?;
        assert!(restore(&snapshot, &sha, &dst, &new).is_err());
        assert!(Store::start(&dst, None, &old, false).is_err());
        let mut recovered = Store::start(&dst, None, &new, false)?;
        assert_eq!(recovered.partition_ids(), vec![0, 1]);
        assert!(recovered.read(later).is_err());
        assert!(
            recovered
                .next_batch("jobs", "projection", None, 2)?
                .1
                .is_empty()
        );
        assert!(
            recovered
                .settle("jobs", "workers", first, lease.generation, "ack", 0)
                .is_err()
        );
        let current = recovered.claim("jobs", "workers", 60000, None)?.unwrap();
        assert!(current.generation > lease.generation);
        assert_eq!(current.record.event, job("a"));
        recovered.settle("jobs", "workers", first, current.generation, "ack", 0)?;
        drop(recovered);
        let mut again = Store::start(&dst, None, &new, false)?;
        assert!(again.claim("jobs", "workers", 60000, None)?.is_none());
        assert_eq!(again.read(first)?.event, job("a"));
        fs::write(snapshot.join("index.sqlite"), "broken")?;
        let bad = dir.path().join("broken");
        assert!(restore(&snapshot, &sha, &bad, &new).is_err());
        assert!(!bad.exists());
    }
    Ok(())
}

#[test]
fn inflight_or_truncated_segments_never_publish() -> Result<()> {
    let data = tempdir()?;
    let root = tempdir()?;
    let mut s = Store::start(data.path(), None, &access("team", "")?, false)?;
    s.append("jobs", job("a"))?;
    s.db.execute("INSERT INTO appending VALUES('t',0,NULL,1,0)", [])?;
    assert!(pin(&s, root.path()).is_err());
    s.db.execute("DELETE FROM appending", [])?;
    let journal = s.journal(0)?;
    let writer = journal.try_lock().unwrap();
    assert!(pin(&s, root.path()).is_err());
    drop(writer);
    let capture = pin(&s, root.path())?;
    drop(journal);
    drop(s);
    fs::write(segment_path(data.path(), 0), "")?;
    assert!(capture.publish().is_err());
    assert_eq!(fs::read_dir(root.path())?.count(), 1);
    Ok(())
}

#[tokio::test]
async fn replica_endpoint_requires_an_operator_and_separate_volume() -> Result<()> {
    let data = tempdir()?;
    let root = tempdir()?;
    let a = access("team", "")?;
    let broker = Broker::new(Store::start(data.path(), None, &a, false)?);
    assert!(
        routes(
            Router::new(),
            &Access::default(),
            Some(root.path()),
            data.path()
        )
        .is_err()
    );
    assert!(routes(Router::new(), &a, Some(data.path()), data.path()).is_err());
    let app = routes(Router::new(), &a, None, data.path())?;
    let app = a
        .protect(routes(app, &a, Some(root.path()), data.path())?)
        .with_state(broker);
    let make = |key: &str| {
        Request::post("/replicas")
            .header("authorization", format!("Bearer {key}"))
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(make("bad")).await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let response = app
        .oneshot(make("operator-abcdefghijklmnopqrstuvwxyz"))
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let reply: Value = serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    assert!(
        root.path()
            .join(reply["snapshot"].as_str().unwrap())
            .join("replica.json")
            .exists()
    );
    assert_eq!(reply["sha256"].as_str().unwrap().len(), 64);
    Ok(())
}

#[tokio::test]
async fn packed_payloads_and_retired_receipts_survive_a_copy() -> Result<()> {
    use std::time::Duration;
    let dir = tempdir()?;
    let root = tempdir()?;
    let mut s = Store::start(&dir.path().join("data"), None, &access("team", "")?, false)?;
    s.db.execute_batch(
        "CREATE TEMP TABLE packed_archive_gc (id INTEGER PRIMARY KEY);
        INSERT INTO retention_policies VALUES('audit',1,1,0,0);",
    )?;
    s.enable_retirement(["audit".to_owned()].into())?;
    let record =
        |i| json!({"task_id":"a","event_id":format!("event-{i}"),"padding":"x".repeat(990000)});
    for i in 0..9 {
        s.append("audit", record(i))?;
    }
    let broker = Broker::new(s);
    let pack = tokio::spawn(crate::packing::run(broker.clone(), Duration::ZERO));
    let data = dir.path().join("data");
    tokio::time::timeout(Duration::from_secs(15), async {
        while segment_path(&data, 0).exists() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await?;
    pack.abort();
    let _ = pack.await;
    let path = root.path().to_owned();
    let captured = broker.run(move |s| pin(s, &path)).await?;
    let path = root.path().to_owned();
    let cleanup = broker
        .run(|s| {
            s.db.execute("INSERT INTO floors VALUES('audit',9)", [])?;
            Ok(s.retire_one(i64::MAX)?.unwrap())
        })
        .await?;
    crate::retire::remove_retired(&cleanup.0, cleanup.1)?;
    let (packed, digest) = captured.publish()?;
    let retired = broker.run(move |s| pin(s, &path)).await?;
    let (tombstones, tombstone_digest) = retired.publish()?;
    let keys = access("team", "-new")?;
    let dst = dir.path().join("restored");
    restore(&root.path().join(packed), &digest, &dst, &keys)?;
    let original = Store::start(&dst, None, &keys, false)?;
    assert_eq!(original.read(1)?.event, record(0));
    let dst = dir.path().join("retired");
    restore(
        &root.path().join(tombstones),
        &tombstone_digest,
        &dst,
        &keys,
    )?;
    let mut restored = Store::start(&dst, None, &keys, false)?;
    assert!(!packed_path(&dst, 0).exists());
    assert_eq!(restored.append("audit", record(0))?, 1);
    assert_eq!(restored.read(9)?.event, record(8));
    Ok(())
}
