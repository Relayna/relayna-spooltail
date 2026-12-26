use super::*;
use crate::{
    bridge::Change,
    operations, packing,
    retention::parse_rules,
    space::floor,
    store::Frame,
    subscriptions::{WorkLease, now},
};
use serde_json::{Value, json};
use tempfile::tempdir;

const POLICY: &str = r#"{"jobs":{"hot_for":"1s","retain_for":"2s","work_groups":["a","b"],"dedup_for":"1s","checkpoint_for":"2s"}}"#;

fn job(i: i64) -> Value {
    json!({"task_id":format!("t{i}"),"event_id":"queued","pad":"x".repeat(990_000)})
}

#[test]
fn declared_groups_are_exhaustive_and_durable() -> Result<()> {
    let dir = tempdir()?;
    let mut s = Store::open(dir.path())?;
    s.register_queue("jobs", "a")?;
    for groups in [
        json!([]),
        json!(["a", "a"]),
        json!([""]),
        json!(["b"]),
        json!(null),
    ] {
        let rules = json!({"jobs":{"hot_for":"1s","retain_for":"2s","work_groups":groups,"dedup_for":"1s"}});
        assert!(
            s.configure_retention(parse_rules(&rules.to_string())?, 0)
                .is_err()
        );
    }
    s.configure_retention(parse_rules(POLICY)?, 0)?;
    s.configure_retention(parse_rules(POLICY)?, 1)?;
    assert!(s.enable_retirement(["jobs".to_owned()].into()).is_err());
    drop(s);
    let mut s = Store::open(dir.path())?;
    assert!(
        s.configure_retention(parse_rules(&POLICY.replace("\"b\"", "\"c\""))?, 2)
            .is_err()
    );
    assert!(s.claim("jobs", "other", 1000, None).is_err());
    assert!(s.register_queue("jobs", "other").is_err());
    assert!(s.work_stats("jobs", "other", None, None).is_err());
    assert!(s.claim("jobs", "b", 1000, None)?.is_none());
    Ok(())
}

#[test]
fn budget_protects_admission_without_blocking_cleanup() -> Result<()> {
    assert_eq!(floor(100, 10, 0), 10);
    assert_eq!(floor(100, 10, 80), 20);
    assert_eq!(floor(100, 10, 120), 10);
    let dir = tempdir()?;
    let mut s = Store::open(dir.path())?;
    s.append("jobs", job(1))?;
    let claim = s.claim("jobs", "a", 60000, None)?.unwrap();
    s.space.limit = 1;
    assert!(s.append("jobs", job(2)).is_err());
    assert_eq!(s.append("jobs", job(1))?, 1);
    assert!(s.claim("jobs", "b", 60000, None).is_err());
    s.complete(
        WorkLease {
            topic: "jobs".into(),
            group: "a".into(),
            offset: 1,
            generation: claim.generation,
        },
        "status",
        json!({"task_id":"t1","event_id":"finished","status":"completed"}),
    )?;
    assert!(s.reserve_pack_space(1024)?);
    Ok(())
}

fn completion(i: i64) -> Result<Frame> {
    let mut frame = Frame::new(
        "status".into(),
        json!({"task_id":format!("t{i}"),"event_id":"done","status":"completed"}),
        Some(WorkLease {
            topic: "jobs".into(),
            group: "a".into(),
            offset: i,
            generation: 1,
        }),
    )?;
    frame.checkpoint = Some(Change {
        namespace: "ns".into(),
        key: format!("k{i}"),
        value: "finished".into(),
        expected: None,
    });
    Ok(frame)
}

#[test]
fn retirement_compacts_only_fully_settled_work_and_preserves_recovery() -> Result<()> {
    for mode in ["shared", "partitioned"] {
        let dir = tempdir()?;
        let mut s = Store::open_mode(dir.path(), Some(mode))?;
        operations::init(&mut s)?;
        s.configure_retention(parse_rules(POLICY)?, 0)?;
        s.ensure_segment_index()?;
        for i in 1..=9 {
            assert_eq!(s.append("jobs", job(i))?, i);
        }
        let raw = packing::build(dir.path(), 0)?.unwrap();
        s.db.execute_batch("CREATE TEMP TABLE packed_archive_gc (id INTEGER PRIMARY KEY)")?;
        s.publish_packed(0, 0, raw)?;
        std::fs::remove_file(crate::journal::segment_path(dir.path(), 0))?;
        assert_eq!(s.group_next("jobs", "reader", None)?.unwrap().offset, 1);
        s.db.execute("INSERT INTO floors VALUES('jobs',9)", [])?;
        let at = now()? + 60000;
        for group in ["a", "b"] {
            assert!(s.retire_one(at)?.is_none());
            for i in 1..=8 {
                let c = s.claim("jobs", group, 60000, None)?.unwrap();
                assert_eq!(c.record.offset, i);
                if group == "a" && i <= 2 {
                    s.write_test_frame(completion(i)?)?;
                } else if group == "b" && i == 8 {
                    assert!(s.retire_one(at)?.is_none());
                    s.settle("jobs", group, i, c.generation, "dead-letter", 0)?;
                    assert!(s.retire_one(at)?.is_none());
                    s.redrive_dead_letter("jobs", group, i, c.generation)?;
                    assert!(s.retire_one(at)?.is_none());
                    let next = s.claim("jobs", group, 60000, None)?.unwrap();
                    assert!(s.settle("jobs", group, i, c.generation, "ack", 0).is_err());
                    s.settle("jobs", group, i, next.generation, "ack", 0)?;
                } else {
                    s.settle("jobs", group, i, c.generation, "ack", 0)?;
                }
            }
        }
        assert!(s.retire_one(at - 60000)?.is_none());
        s.db.execute(
            "UPDATE bridge_checkpoints SET value=value WHERE key='k2'",
            [],
        )?;
        s.db.execute_batch(
            "CREATE TEMP TRIGGER fail_compaction BEFORE DELETE ON leases
             BEGIN SELECT RAISE(ABORT,'simulated rollback'); END;",
        )?;
        assert!(s.retire_one(at).is_err());
        assert_eq!(s.read(1)?.event, job(1));
        assert_eq!(
            s.db.query_row("SELECT COUNT(*) FROM retired_records", [], |r| r
                .get::<_, i64>(0))?,
            0
        );
        s.db.execute_batch("DROP TRIGGER fail_compaction")?;
        assert!(s.retire_one(at)?.is_some());
        for table in ["leases", "dashboard_lease_events", "dashboard_status"] {
            let n: i64 = s.db.query_row(
                &format!("SELECT COUNT(*) FROM {table} WHERE offset<=8"),
                [],
                |r| r.get(0),
            )?;
            assert_eq!(n, 0, "{table}");
        }
        drop(s);
        // Simulate interruption after the coordinator commit, before unlink.
        if mode == "partitioned" {
            std::fs::remove_file(dir.path().join("partition-indexes/0.sqlite"))?;
        }
        let mut s = Store::open(dir.path())?;
        operations::init(&mut s)?;
        assert!(
            s.group_next("jobs", "reader", None)
                .unwrap_err()
                .to_string()
                .contains("fell behind")
        );
        assert_eq!(s.group_next("jobs", "new", None)?.unwrap().offset, 9);
        assert!(!packing::packed_path(dir.path(), 0).exists());
        assert!(s.settle("jobs", "a", 1, 1, "ack", 0).is_err());
        assert_eq!(s.work_stats("jobs", "a", None, None)?.ready, 1);
        assert_eq!(s.claim("jobs", "b", 60000, None)?.unwrap().record.offset, 9);
        s.expire_metadata(at + 999)?;
        assert_eq!(s.append("jobs", job(1))?, 1);
        s.db.execute("UPDATE retention_policies SET paused=1", [])?;
        s.expire_metadata(at + 3000)?;
        assert_eq!(s.append("jobs", job(1))?, 1);
        s.db.execute("UPDATE retention_policies SET paused=0", [])?;
        s.expire_metadata(at + 1000)?;
        assert!(
            s.append("jobs", job(1))
                .unwrap_err()
                .to_string()
                .contains("expired")
        );
        assert_eq!(
            s.db.query_row("SELECT COUNT(*) FROM bridge_checkpoints", [], |r| r
                .get::<_, i64>(0))?,
            2
        );
        s.db.execute(
            "INSERT INTO bridge_pending VALUES('ns','k1','new','status','t1','replacement',X'00')",
            [],
        )?;
        s.expire_metadata(at + 2000)?;
        assert_eq!(
            s.db.query_row("SELECT COUNT(*) FROM bridge_checkpoints", [], |r| r
                .get::<_, i64>(0))?,
            2
        );
        s.db.execute("DELETE FROM bridge_pending", [])?;
        s.db.execute(
            "INSERT INTO bridge_effects VALUES('jobs','t1','a',1,1,'ns','k1',0)",
            [],
        )?;
        s.expire_metadata(at + 2001)?;
        assert_eq!(
            s.db.query_row("SELECT COUNT(*) FROM bridge_checkpoints", [], |r| r
                .get::<_, i64>(0))?,
            2
        );
        s.db.execute("DELETE FROM bridge_effects", [])?;
        s.expire_metadata(at + 2002)?;
        assert_eq!(
            s.db.query_row(
                "SELECT group_concat(key) FROM bridge_checkpoints",
                [],
                |r| r.get::<_, String>(0)
            )?,
            "k2"
        );
        assert_eq!(s.write_test_frame(completion(1)?)?, 10);
    }
    Ok(())
}

#[test]
fn earlier_unsettled_partition_does_not_reopen_compacted_deliveries() -> Result<()> {
    let dir = tempdir()?;
    let mut s = Store::open(dir.path())?;
    let rules = parse_rules(r#"{"jobs":{"hot_for":"1h","retain_for":"2d","work_groups":["a"]}}"#)?;
    s.configure_retention(rules, 0)?;
    s.ensure_segment_index()?;
    for i in 1..=17 {
        s.append("jobs", job(i))?;
    }
    // Leave the earliest delivery unsettled on the other queue partition.
    s.ensure_partition(1)?;
    s.move_task("t1", 0, 1)?;
    let raw = packing::build(dir.path(), 1)?.unwrap();
    s.db.execute_batch("CREATE TEMP TABLE packed_archive_gc (id INTEGER PRIMARY KEY)")?;
    s.publish_packed(0, 1, raw)?;
    std::fs::remove_file(crate::journal::segment_path(dir.path(), 1))?;
    s.db.execute("INSERT INTO floors VALUES('jobs',17)", [])?;
    for i in 2..=16 {
        let claim = s.claim("jobs", "a", 60000, Some(0))?.unwrap();
        assert_eq!(claim.record.offset, i);
        s.settle("jobs", "a", i, claim.generation, "ack", 0)?;
    }
    assert!(s.retire_one(now()? + 3 * 86400000)?.is_some());
    drop(s);
    let mut s = Store::open(dir.path())?;
    assert_eq!(s.work_stats("jobs", "a", None, None)?.ready, 2);
    assert_eq!(s.claim("jobs", "a", 60000, None)?.unwrap().record.offset, 1);
    assert_eq!(
        s.claim("jobs", "a", 60000, None)?.unwrap().record.offset,
        17
    );
    assert_eq!(s.append("jobs", job(9))?, 9);
    assert_eq!(
        s.db.query_row("SELECT COUNT(*) FROM receipt_expiry", [], |r| r
            .get::<_, i64>(0))?,
        0
    );
    Ok(())
}
