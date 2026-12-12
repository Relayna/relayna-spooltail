//! Optional, same-origin operator views. All pages are read-only. The UI uses
//! the existing generation-fenced work routes for deliberate mutations.
use crate::{Broker, Problem, Reply, Store, identifier, subscriptions::now};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Query, State},
    routing::get,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

const PAGE: usize = 24;
const PAGE_LIMIT: i64 = PAGE as i64 + 1;
const WINDOW: u64 = 60;

#[derive(Default)]
struct Sample {
    publishes: u64,
    claims: u64,
    write_time: Duration,
    claim_time: Duration,
}

pub(crate) struct Activity {
    start: Instant,
    published: u64,
    samples: BTreeMap<u64, Sample>,
}

impl Activity {
    fn bucket(&mut self) -> &mut Sample {
        let second = self.start.elapsed().as_secs();
        while self
            .samples
            .first_key_value()
            .is_some_and(|(k, _)| second - k > WINDOW)
        {
            self.samples.pop_first();
        }
        self.samples.entry(second).or_default()
    }

    pub fn publish(&mut self, elapsed: Duration) {
        self.published += 1;
        let bucket = self.bucket();
        bucket.publishes += 1;
        bucket.write_time += elapsed;
    }

    pub fn claim(&mut self, elapsed: Duration) {
        let bucket = self.bucket();
        bucket.claims += 1;
        bucket.claim_time += elapsed;
    }

    fn summary(&self, at_ms: i64) -> Value {
        let elapsed = self.start.elapsed();
        let uptime = elapsed.as_secs();
        let start_ms = at_ms - elapsed.as_millis() as i64;
        let empty = Sample::default();
        let mean = |d: Duration, n: u64| (n > 0).then(|| d.as_secs_f64() * 1000.0 / n as f64);
        let samples: Vec<_> = (uptime.saturating_sub(WINDOW)..uptime).map(|second| {
            let s = self.samples.get(&second).unwrap_or(&empty);
            json!({
                "at_ms": start_ms + (second as i64)*1000,
                "publishes": s.publishes, "claims": s.claims,
                "publish_ms": mean(s.write_time,s.publishes), "claim_ms": mean(s.claim_time,s.claims)
            })
        }).collect();
        json!({"version":env!("CARGO_PKG_VERSION"), "at_ms":at_ms, "uptime_s": uptime,
               "published_total":self.published, "samples":samples})
    }
}

pub fn enabled() -> Result<bool> {
    match std::env::var("SPOOLTAIL_DASHBOARD") {
        Err(std::env::VarError::NotPresent) => Ok(false),
        Ok(v) if v == "0" => Ok(false),
        Ok(v) if v == "1" => Ok(true),
        _ => anyhow::bail!("SPOOLTAIL_DASHBOARD must be 0 or 1"),
    }
}

pub fn init(s: &mut Store) -> Result<()> {
    // The listeners share one coordinator. Temporary triggers stay on that
    // connection only, so turning off the console stops collecting history.
    s.db.execute_batch("
        CREATE INDEX IF NOT EXISTS active_lease_deadlines ON leases(visible_at) WHERE state='pending';
        CREATE INDEX IF NOT EXISTS dashboard_dead ON leases(offset,name) WHERE state='dead';
        CREATE INDEX IF NOT EXISTS dashboard_by_offset ON leases(offset,name);
        CREATE TEMP TABLE dashboard_groups(topic TEXT,name TEXT,PRIMARY KEY(topic,name)) WITHOUT ROWID;
        INSERT INTO dashboard_groups SELECT DISTINCT topic,name FROM leases;
        CREATE TABLE IF NOT EXISTS dashboard_lease_events(
            id INTEGER PRIMARY KEY, offset INTEGER NOT NULL, name TEXT NOT NULL, generation INTEGER NOT NULL,
            state TEXT NOT NULL, visible_at INTEGER NOT NULL, at_ms INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS dashboard_timeline ON dashboard_lease_events(offset,id);
    ")?;
    for op in ["INSERT", "UPDATE"] {
        s.db.execute_batch(&format!(
            "CREATE TEMP TRIGGER dashboard_{op} AFTER {op} ON leases BEGIN
                INSERT INTO dashboard_groups VALUES(NEW.topic,NEW.name) ON CONFLICT DO NOTHING;
                INSERT INTO dashboard_lease_events(offset,name,generation,state,visible_at,at_ms)
                    VALUES(NEW.offset,NEW.name,NEW.generation,NEW.state,NEW.visible_at,
                        CAST(unixepoch('subsec')*1000 AS INTEGER));
                DELETE FROM dashboard_lease_events WHERE offset=NEW.offset AND id <= (
                    SELECT id FROM dashboard_lease_events WHERE offset=NEW.offset
                    ORDER BY id DESC LIMIT 1 OFFSET 32);
             END;"
        ))?;
    }
    s.activity = Some(Activity {
        start: Instant::now(),
        published: 0,
        samples: BTreeMap::new(),
    });
    Ok(())
}

pub fn routes() -> Router<Broker> {
    Router::new()
        .route("/dashboard/api/overview", get(overview))
        .route("/dashboard/api/queues", get(queues))
        .route("/dashboard/api/tasks", get(tasks))
        .route("/dashboard/api/dead-letters", get(dead_letters))
        .route("/dashboard/api/consumers", get(consumers))
        .layer(axum::middleware::map_response(
            |mut response: axum::response::Response| async move {
                response.headers_mut().insert(
                    "cache-control",
                    axum::http::HeaderValue::from_static("no-store"),
                );
                response.headers_mut().insert(
                    "x-content-type-options",
                    axum::http::HeaderValue::from_static("nosniff"),
                );
                response
            },
        ))
}

async fn overview(State(b): State<Broker>) -> Reply {
    let mut view = b
        .run(|s| {
            let timestamp = now()?;
            let mut view = s
                .activity
                .as_ref()
                .context("operator metrics disabled")?
                .summary(timestamp);
            view["active_leases"] = json!(s.db.query_row(
                "SELECT count(*) FROM leases WHERE state='pending' AND visible_at>?",
                [timestamp],
                |r| r.get::<_, i64>(0)
            )?);
            view["partitions"] = json!(s.partition_ids());
            view["waiting_workers"] = json!(
                s.claim_waiters
                    .waiting()
                    .map(|(_, _, count)| count)
                    .sum::<usize>()
            );
            Ok(view)
        })
        .await?;
    view["stats"] = json!(b.stats().await?);
    Ok(Json(view))
}

#[derive(Default, Deserialize)]
struct Page {
    after: Option<String>,
}

impl Page {
    fn cursor<T: DeserializeOwned + Default>(&self) -> Result<T> {
        match self.after.as_deref() {
            None => Ok(T::default()),
            Some(text) => serde_json::from_str(text)
                .map_err(|_| Problem::Invalid("invalid dashboard cursor".into()).into()),
        }
    }
}

fn page<T: Serialize>(items: Vec<Value>, next: Option<T>) -> Result<Value> {
    let next = next.map(|v| serde_json::to_string(&v)).transpose()?;
    Ok(json!({"items":items,"next":next}))
}

async fn queues(State(b): State<Broker>, Query(q): Query<Page>) -> Reply {
    let after: (String, String) = q.cursor()?;
    let groups = b.run(move |s| {
        let mut groups = s.db.prepare_cached(
            "SELECT topic,name FROM dashboard_groups WHERE (topic,name)>(?,?) ORDER BY topic,name LIMIT ?"
        )?.query_map(params![after.0,after.1,PAGE_LIMIT], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
        for (topic,group,_) in s.claim_waiters.waiting() {
            let key = (topic.to_owned(),group.to_owned());
            if key>after { groups.insert(key); }
        }
        Ok(groups.into_iter().take(PAGE+1).collect::<Vec<_>>())
    }).await?;
    // A cold group may still need to discover the leased prefix. Let
    // foreground traffic use the coordinator between independent groups.
    let mut items = Vec::new();
    let next = (groups.len() > PAGE).then(|| groups[PAGE - 1].clone());
    for (topic, group) in groups.into_iter().take(PAGE) {
        let item = b
            .run(move |s| {
                let mut stats = json!(s.work_stats(&topic, &group, None, None)?);
                stats["topic"] = json!(topic);
                stats["group"] = json!(group);
                Ok(stats)
            })
            .await?;
        items.push(item);
    }
    Ok(Json(page(items, next)?))
}

async fn dead_letters(State(b): State<Broker>, Query(q): Query<Page>) -> Reply {
    let after: (i64, String) = q.cursor()?;
    let result=b.run(move |s| {
        let mut entries = s.db.prepare_cached(
            "SELECT l.topic,l.name,l.offset,l.generation,r.task,r.event_id,r.work_partition,d.reason
             FROM leases l JOIN records r ON r.offset=l.offset AND r.topic=l.topic
             LEFT JOIN dead_letter_reasons d ON d.offset=l.offset AND d.name=l.name AND d.generation=l.generation
             WHERE l.state='dead' AND (l.offset,l.name)>(?1,?2) ORDER BY l.offset,l.name LIMIT ?3"
        )?.query_map(params![after.0,after.1,PAGE_LIMIT],|r| {
            let offset:i64=r.get(2)?;
            let group:String=r.get(1)?;
            let item=json!({"topic":r.get::<_,String>(0)?, "group":group, "offset":offset,
                "generation":r.get::<_,i64>(3)?, "task_id":r.get::<_,String>(4)?,
                "event_id":r.get::<_,String>(5)?, "partition":r.get::<_,u32>(6)?,
                "reason":r.get::<_,Option<String>>(7)?});
            Ok(((offset,group),item))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        let next=(entries.len()>PAGE).then(||entries[PAGE-1].0.clone());
        entries.truncate(PAGE);
        page(entries.into_iter().map(|(_,v)|v).collect(),next)
    }).await?;
    Ok(Json(result))
}

// A global cursor may switch to partitioned ownership between the page
// query and this row. Skip that obsolete scope until the next refresh.
fn current_lag(
    s: &Store,
    topic: &str,
    group: &str,
    partition: Option<u32>,
) -> Result<Option<crate::subscriptions::StreamLag>> {
    match s.stream_lag(topic, group, partition) {
        Ok(lag) => Ok(Some(lag)),
        Err(error)
            if partition.is_none()
                && matches!(error.downcast_ref::<Problem>(), Some(Problem::Conflict(_))) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

async fn consumers(State(b): State<Broker>, Query(q): Query<Page>) -> Reply {
    let after: (String, String, i64) = q.cursor()?;
    let groups=b.run(move |s| {
        let mut stmt=s.db.prepare_cached(
            "WITH scopes(topic,name,part,managed) AS (
               SELECT c.topic,c.name,-1,0 FROM cursors c
                 WHERE NOT EXISTS(SELECT 1 FROM partitioned_groups g WHERE g.topic=c.topic AND g.name=c.name)
               UNION ALL
               SELECT g.topic,g.name,p.id,m.topic IS NOT NULL FROM partitioned_groups g CROSS JOIN partitions p
                 LEFT JOIN managed_stream_groups m ON m.topic=g.topic AND m.name=g.name
             )
             SELECT s.topic,s.name,s.part,s.managed,m.member_id,m.lease_until_ms,
                CASE WHEN m.member_id IS NOT NULL THEN a.assignment_epoch END
             FROM scopes s LEFT JOIN stream_assignments a
               ON a.topic=s.topic AND a.name=s.name AND a.partition=s.part
             LEFT JOIN stream_members m ON m.topic=a.topic AND m.name=a.name AND m.member_epoch=a.member_epoch
                 AND m.lease_until_ms>?4
             WHERE (s.topic,s.name,s.part)>(?1,?2,?3) ORDER BY s.topic,s.name,s.part LIMIT ?5")?;
        let groups=stmt.query_map(params![after.0,after.1,after.2,now()?,PAGE_LIMIT],|row| {
            let key: (String,String,i64) = (row.get(0)?,row.get(1)?,row.get(2)?);
            let member = json!({
                "managed":row.get::<_,bool>(3)?,
                "member_id":row.get::<_,Option<String>>(4)?,
                "lease_until_ms":row.get::<_,Option<i64>>(5)?,
                "assignment_epoch":row.get::<_,Option<i64>>(6)?
            });
            Ok((key,member))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(groups)
    }).await?;
    let next = (groups.len() > PAGE).then(|| groups[PAGE - 1].0.clone());
    let mut items = Vec::new();
    for ((topic, group, id), mut item) in groups.into_iter().take(PAGE) {
        let partition = u32::try_from(id).ok();
        item["topic"] = json!(topic);
        item["group"] = json!(group);
        item["partition"] = json!(partition);
        let Some(lag) = b
            .run(move |s| current_lag(s, &topic, &group, partition))
            .await?
        else {
            continue;
        };
        item["checkpoint"] = json!(lag.checkpoint);
        item["latest_offset"] = json!(lag.latest_offset);
        item["lag"] = json!(lag.lag);
        item["retention_gap"] = json!(lag.retention_gap);
        items.push(item);
    }
    Ok(Json(page(items, next)?))
}

#[derive(Default, Deserialize)]
struct Tasks {
    task_id: Option<String>,
    before: Option<i64>,
}

fn leases(db: &Connection, offset: i64) -> Result<Vec<Value>> {
    // Include current rows from before history collection was enabled, without
    // inventing start times, or duplicating the latest captured transition.
    Ok(db.prepare_cached(
        "WITH timeline AS (
            SELECT id,name,generation,state,visible_at,at_ms FROM dashboard_lease_events WHERE offset=?1
            UNION ALL
            SELECT NULL,l.name,l.generation,l.state,l.visible_at,NULL FROM leases l
             WHERE l.offset=?1 AND NOT EXISTS (
               SELECT 1 FROM dashboard_lease_events e WHERE e.offset=?1 AND e.name=l.name
                 AND e.state=l.state AND e.generation=l.generation AND e.visible_at=l.visible_at)
        )
        SELECT t.name,t.generation,t.state,t.visible_at,t.at_ms,d.reason
        FROM timeline t LEFT JOIN dead_letter_reasons d ON d.offset=?1 AND d.name=t.name
            AND d.generation=t.generation AND t.state='dead'
        ORDER BY t.id IS NULL DESC,t.id DESC LIMIT 32"
    )?.query_map([offset],|r| Ok(json!({
        "group":r.get::<_,String>(0)?, "generation":r.get::<_,i64>(1)?, "state":r.get::<_,String>(2)?,
        "visible_at_ms":r.get::<_,i64>(3)?, "at_ms":r.get::<_,Option<i64>>(4)?,
        "reason":r.get::<_,Option<String>>(5)?
    })))?.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn timeline(s: &Store, q: Tasks) -> Result<Value> {
    if let Some(task) = &q.task_id {
        identifier(task)?;
    }
    let before = q.before.unwrap_or(i64::MAX);
    if before <= 0 {
        return Err(Problem::Invalid("before must be positive".into()).into());
    }
    // Use separate plans so an exact ID lookup seeks on records(task,offset).
    let sql = if q.task_id.is_some() {
        "SELECT r.offset,r.len FROM records r WHERE r.offset<?1 AND r.task=?2
         AND r.offset>=COALESCE((SELECT first_offset FROM floors WHERE topic=r.topic),1)
         ORDER BY r.offset DESC LIMIT ?3"
    } else {
        "SELECT r.offset,r.len FROM records r WHERE r.offset<?1 AND ?2 IS NULL
         AND r.offset>=COALESCE((SELECT first_offset FROM floors WHERE topic=r.topic),1)
         ORDER BY r.offset DESC LIMIT ?3"
    };
    let mut stmt = s.db.prepare_cached(sql)?;
    let mut rows = stmt.query(params![before, q.task_id, PAGE_LIMIT])?;
    let mut items = Vec::new();
    let mut bytes = 0usize;
    let mut last = None;
    let mut next = None;
    while let Some(row) = rows.next()? {
        let offset: i64 = row.get(0)?;
        bytes += usize::try_from(row.get::<_, i64>(1)?)?;
        if items.len() == PAGE || bytes > crate::subscriptions::MAX_STREAM_BATCH_BYTES {
            next = last;
            break;
        }
        let (partition, frame) = s.read_frame(offset)?;
        let (task, event_id) = frame.key()?;
        items.push(
            json!({"topic":frame.topic, "task_id":task, "event_id":event_id,"offset":offset,
                "partition":partition, "accepted_at_ms":frame.accepted_at_ms,"event":frame.event,
                "leases":leases(&s.db,offset)?}),
        );
        last = Some(offset);
    }
    Ok(json!({"items":items,"next":next}))
}

async fn tasks(State(b): State<Broker>, Query(q): Query<Tasks>) -> Reply {
    Ok(Json(b.run(move |s| timeline(s, q)).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Frame, Prepared, Settlement, WorkLease};
    use tempfile::tempdir;

    #[tokio::test]
    async fn operation_pages_preserve_group_boundaries_and_checkpoints() -> Result<()> {
        let dir = tempdir()?;
        let mut store = Store::open(dir.path())?;
        init(&mut store)?;
        let offset = store.append("work", json!({"task_id":"t","event_id":"a"}))?;
        for i in 0..=PAGE {
            let group = format!("g{i:02}");
            let claim = store.claim("work", &group, 30_000, None)?.unwrap();
            store.apply_settlement(
                "work",
                &group,
                &Settlement {
                    offset,
                    generation: claim.generation,
                    action: "dead-letter".into(),
                    delay_ms: 0,
                    reason: Some("test".into()),
                },
            )?;
            store.join_stream_group("work", &group, "member", 30000)?;
        }
        let b = Broker::new(store);
        macro_rules! pages {
            ($handler:ident) => {{
                let Json(first) = $handler(State(b.clone()), Query(Page::default()))
                    .await
                    .map_err(|e| e.0)?;
                assert_eq!(first["items"].as_array().unwrap().len(), PAGE);
                let after = Some(first["next"].as_str().unwrap().to_owned());
                let Json(last) = $handler(State(b.clone()), Query(Page { after }))
                    .await
                    .map_err(|e| e.0)?;
                assert_eq!(last["items"].as_array().unwrap().len(), 1);
                assert!(last["next"].is_null());
                assert_eq!(last["items"][0]["group"], format!("g{PAGE:02}"));
                last["items"][0].clone()
            }};
        }
        assert_eq!(pages!(queues)["dead_lettered"], 1);
        assert_eq!(pages!(dead_letters)["reason"], "test");
        let stream = pages!(consumers);
        assert_eq!(stream["member_id"], "member");
        assert_eq!(stream["lag"], 1);
        assert_eq!(stream["checkpoint"], 0);
        let Json(snapshot) = overview(State(b)).await.map_err(|e| e.0)?;
        assert_eq!(snapshot["active_leases"], 0);
        assert!(
            Page {
                after: Some("oops".into())
            }
            .cursor::<(String, String)>()
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn retained_task_pages_include_recent_lease_transitions() -> Result<()> {
        for mode in ["shared", "partitioned"] {
            let dir = tempdir()?;
            let mut s = Store::open_mode(dir.path(), Some(mode))?;
            init(&mut s)?;
            let first = s.append("work", json!({"task_id":"one","event_id":"job"}))?;
            let claim = s.claim("work", "g", 30000, None)?.unwrap();
            s.settle("work", "g", first, claim.generation, "retry", 0)?;
            let claim = s.claim("work", "g", 30000, None)?.unwrap();
            s.settle("work", "g", first, claim.generation, "ack", 0)?;
            s.append("status", json!({"task_id":"two","event_id":"other"}))?;
            for n in 0..PAGE {
                s.append("status", json!({"task_id":"one","event_id":n.to_string()}))?;
            }
            let mut q = Tasks {
                task_id: Some("one".to_owned()),
                before: None,
            };
            let recent = timeline(&s, q)?;
            assert_eq!(recent["items"].as_array().unwrap().len(), PAGE);
            q = Tasks {
                task_id: Some("one".to_owned()),
                before: recent["next"].as_i64(),
            };
            let last = timeline(&s, q)?;
            assert_eq!(last["items"].as_array().unwrap().len(), 1);
            let leases = &last["items"][0]["leases"];
            assert_eq!(leases[0]["state"], "done");
            assert_eq!(leases[2]["state"], "retry");
            assert_eq!(leases[3]["state"], "pending");
            s.expire_before("work", first + 1)?;
            assert!(
                timeline(
                    &s,
                    Tasks {
                        before: Some(2),
                        task_id: None
                    }
                )?["items"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn completing_a_lease_releases_an_independent_waiting_group() -> Result<()> {
        check_completion("status", 1).await
    }

    #[tokio::test]
    async fn same_topic_completion_releases_both_offsets_for_other_groups() -> Result<()> {
        check_completion("work", 2).await
    }

    #[test]
    fn consumer_page_skips_an_obsolete_global_scope_after_a_rebalance() -> Result<()> {
        let dir = tempdir()?;
        let mut s = Store::open(dir.path())?;
        s.append("events", json!({"task_id":"x","event_id":"a"}))?;
        assert_eq!(current_lag(&s, "events", "readers", None)?.unwrap().lag, 1);
        s.join_stream_group("events", "readers", "m", 30000)?;
        assert!(current_lag(&s, "events", "readers", None)?.is_none());
        assert_eq!(
            current_lag(&s, "events", "readers", Some(0))?.unwrap().lag,
            1
        );
        assert!(current_lag(&s, "events", "readers", Some(99)).is_err());
        Ok(())
    }

    async fn check_completion(status_topic: &str, count: usize) -> Result<()> {
        let dir = tempdir()?;
        let mut s = Store::open(dir.path())?;
        let offset = s.append("work", json!({"task_id":"job","event_id":"request"}))?;
        let claim = s.claim("work", "a", 30000, None)?.unwrap();
        let lease = WorkLease {
            topic: "work".into(),
            group: "a".into(),
            offset,
            generation: claim.generation,
        };
        let mut result = Frame::new(
            status_topic.into(),
            json!({"task_id":"job","event_id":"result","status":"completed"}),
            Some(lease),
        )?;
        let Prepared::Write(body) = s.prepare_append(&mut result, 0)? else {
            panic!("expected fresh event")
        };
        let b = Broker::new(s);
        let mut workers = tokio::task::JoinSet::new();
        for _ in 0..count {
            let reader = b.clone();
            workers.spawn(async move {
                reader
                    .claim_work("work".into(), "b".into(), 30000, None, 3000)
                    .await
            });
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while b
                .store
                .lock()
                .unwrap()
                .claim_waiters
                .waiting()
                .map(|(_, _, n)| n)
                .sum::<usize>()
                < count
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        {
            let mut s = b.store.lock().unwrap();
            let write = s.journal(0)?.try_lock()?.append(&result, 0, &body);
            s.finish_append(&result, 0, write)?;
        }
        let mut offsets = Vec::new();
        while let Some(worker) =
            tokio::time::timeout(Duration::from_secs(1), workers.join_next()).await?
        {
            offsets.push(worker??.unwrap().record.offset);
        }
        offsets.sort_unstable();
        assert_eq!(offsets, (offset..offset + count as i64).collect::<Vec<_>>());
        Ok(())
    }

    #[test]
    fn metrics_report_only_completed_seconds_and_average_successful_operations() {
        let mut metrics = Activity {
            start: Instant::now(),
            published: 0,
            samples: BTreeMap::new(),
        };
        metrics.publish(Duration::from_millis(4));
        metrics.publish(Duration::from_millis(8));
        metrics.claim(Duration::from_millis(2));
        metrics.start -= Duration::from_secs(2);
        let view = metrics.summary(5000);
        assert_eq!(view["published_total"], 2);
        assert_eq!(view["samples"][0]["publish_ms"], 6.0);
        assert_eq!(view["samples"][0]["claim_ms"], 2.0);
        assert!(view["samples"][1]["claim_ms"].is_null());
    }
}
