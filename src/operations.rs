//! Queue discovery and optional, same-origin operator views. All pages are read-only. The UI uses
//! the existing generation-fenced work routes for deliberate mutations.
use crate::{Broker, Problem, Reply, Store, identifier, store::RecordLocation, subscriptions::now};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Query, State},
    routing::get,
};
use rusqlite::{Connection, OptionalExtension, params};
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
        CREATE INDEX IF NOT EXISTS dashboard_waits ON leases(offset,visible_at,name)
            WHERE state='retry' AND deferred=1;
        CREATE TABLE IF NOT EXISTS dashboard_status(offset INTEGER PRIMARY KEY, key INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS dashboard_by_status ON dashboard_status(key,offset);
        CREATE TEMP TABLE dashboard_groups(topic TEXT,name TEXT,PRIMARY KEY(topic,name)) WITHOUT ROWID;
        INSERT INTO dashboard_groups SELECT DISTINCT topic,name FROM leases;
        CREATE TABLE IF NOT EXISTS dashboard_lease_events(
            id INTEGER PRIMARY KEY, offset INTEGER NOT NULL, name TEXT NOT NULL, generation INTEGER NOT NULL,
            state TEXT NOT NULL, visible_at INTEGER NOT NULL, at_ms INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS dashboard_timeline ON dashboard_lease_events(offset,id);
    ")?;
    if s.split.is_some() {
        s.db.execute_batch(
            "CREATE TEMP TABLE dashboard_pending(offset INTEGER PRIMARY KEY, key INTEGER NOT NULL);
             CREATE INDEX temp.pending_by_status ON dashboard_pending(key,offset);",
        )?;
    }
    // In partitioned mode the live records projection is connection-local.
    let schema = if s.split.is_some() { "temp" } else { "main" };
    s.db.execute_batch(&format!(
        "CREATE INDEX IF NOT EXISTS {schema}.dashboard_feedback ON records(offset) WHERE topic GLOB '?*.feedback';
         CREATE INDEX IF NOT EXISTS {schema}.dashboard_cancel ON records(offset) WHERE topic GLOB '?*.cancel';"
    ))?;
    backfill_statuses(s)?;
    for op in ["INSERT", "UPDATE"] {
        s.db.execute_batch(&format!(
            "CREATE TEMP TRIGGER dashboard_{op} AFTER {op} ON leases BEGIN
                INSERT INTO dashboard_groups VALUES(NEW.topic,NEW.name) ON CONFLICT DO NOTHING;
                INSERT INTO dashboard_lease_events(offset,name,generation,state,visible_at,at_ms)
                    VALUES(NEW.offset,NEW.name,NEW.generation,
                        CASE WHEN NEW.deferred=1 AND NEW.state='retry'
                             THEN CASE WHEN NEW.visible_at=0 THEN 'woken' ELSE 'deferred' END
                             ELSE NEW.state END,NEW.visible_at,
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

// The queue list and overview cover the same topic/group pairs. A group can
// have waiters on several partitions before it has a lease in the database.
fn work_groups(s: &Store) -> Result<BTreeSet<(String, String)>> {
    // Discovery of implicit groups remains opt-in. The dashboard's temporary
    // group index doesn't exist when operator metrics are disabled.
    let query = if s.activity.is_some() {
        "SELECT topic,name FROM registered_queues UNION SELECT topic,name FROM delivery_groups
         UNION SELECT topic,name FROM dashboard_groups"
    } else {
        "SELECT topic,name FROM registered_queues UNION SELECT topic,name FROM delivery_groups"
    };
    let mut groups =
        s.db.prepare_cached(query)?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    if s.activity.is_none() {
        return Ok(groups);
    }
    for (topic, group, _) in s.claim_waiters.waiting() {
        groups.insert((topic.to_owned(), group.to_owned()));
    }
    Ok(groups)
}

// Collect each depth once so a page's counts and the all-queue denominator
// agree even when work is being claimed or settled during a refresh.
pub(crate) async fn queue_stats(
    b: &Broker,
) -> Result<Vec<((String, String), crate::work::WorkStats)>> {
    let groups = b.run(|s| work_groups(s)).await?;
    let mut rows = Vec::with_capacity(groups.len());
    for (topic, group) in groups {
        // Release the coordinator between groups to let foreground traffic through.
        rows.push(
            b.run(move |s| {
                let work = s.work_stats(&topic, &group, None, None)?;
                Ok(((topic, group), work))
            })
            .await?,
        );
    }
    Ok(rows)
}

fn disk_capacity(free: u64, total: u64, reserve: u64, in_flight: u64) -> Value {
    json!({
        "usable_bytes": total.saturating_sub(reserve),
        "available_bytes": free.saturating_sub(reserve).saturating_sub(in_flight)
    })
}

// A task may be parked in several work groups. Count it once by task ID,
// while preserving the number of outstanding group deliveries separately.
// The lease history is bounded and may omit a still-current deferral.
fn waiting_summary(db: &Connection, task: Option<&str>) -> Result<Value> {
    Ok(db
        .prepare_cached(
            "SELECT COUNT(DISTINCT r.task),COUNT(*)
         FROM leases l INDEXED BY dashboard_waits CROSS JOIN records r ON l.offset=r.offset
         WHERE l.state='retry' AND l.deferred=1 AND l.visible_at>?1
           AND (?2 IS NULL OR r.task=?2)
           AND r.offset>=COALESCE((SELECT first_offset FROM floors WHERE topic=r.topic),1)",
        )?
        .query_row(params![now()?, task], |row| {
            Ok(json!({
                "tasks":row.get::<_,i64>(0)?, "deliveries":row.get::<_,i64>(1)?
            }))
        })?)
}

async fn overview(State(b): State<Broker>) -> Reply {
    let mut view = b
        .run(|s| {
            let mut view = s
                .activity
                .as_ref()
                .context("operator metrics disabled")?
                .summary(now()?);
            view["partitions"] = json!(s.partition_ids());
            if !s.profiles.0.is_empty() {
                view["bridge"] = s.profiles.dashboard(&s.db, None)?;
            }
            view["waiting_input"] = waiting_summary(&s.db, None)?;
            view["waiting_workers"] = json!(
                s.claim_waiters
                    .waiting()
                    .map(|(_, _, count)| count)
                    .sum::<usize>()
            );
            Ok(view)
        })
        .await?;
    let groups = queue_stats(&b).await?;
    let mut queues = Vec::with_capacity(groups.len());
    let (mut ready, mut leased, mut delayed) = (0, 0, 0);
    for ((topic, group), work) in groups {
        queues.push(json!({"topic":topic, "group":group, "queue_depth":work.queue_depth}));
        ready += work.ready;
        leased += work.leased;
        delayed += work.delayed;
    }
    view["active_leases"] = json!(leased);
    view["queue"] = json!({
        "groups": queues.len(), "items": queues, "queue_depth": ready + leased + delayed,
        "ready": ready, "leased": leased, "delayed": delayed
    });
    let (stats, total) = b.stats_with_volume().await?;
    let floor = crate::space::floor(total, stats.disk_reserve_bytes, stats.disk_limit_bytes);
    view["capacity"] = json!({
        "usable_bytes": total.saturating_sub(floor),
        "available_bytes": stats.admission_available_bytes
    });
    view["stats"] = json!(stats);
    Ok(Json(view))
}

#[derive(Default, Deserialize)]
pub(crate) struct Page {
    after: Option<String>,
    #[serde(default)]
    q: String,
    topic: Option<String>,
    group: Option<String>,
    state: Option<String>,
    partition: Option<i64>,
    min_depth: Option<u64>,
    max_depth: Option<u64>,
    min_lag: Option<u64>,
    health: Option<String>,
    min_offset: Option<i64>,
    max_offset: Option<i64>,
}

fn check_range<T: Ord>(min: Option<T>, max: Option<T>) -> Result<()> {
    if matches!((min,max),(Some(a),Some(b)) if a>b) {
        return Err(Problem::Invalid("Minimum exceeds maximum".into()).into());
    }
    Ok(())
}

fn check_choice(value: Option<&str>, choices: &[&str]) -> Result<()> {
    if value.is_some_and(|v| !choices.contains(&v)) {
        return Err(Problem::Invalid("Unknown filter option".into()).into());
    }
    Ok(())
}

// Option lists come from the unfiltered collection, never just the current page.
fn choices(db: &Connection, sql: &str) -> Result<Value> {
    let mut stmt = db.prepare_cached(sql)?;
    let names = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(json!(names))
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

pub(crate) async fn queues(State(b): State<Broker>, Query(q): Query<Page>) -> Reply {
    let after: (String, String) = q.cursor()?;
    check_range(q.min_depth, q.max_depth)?;
    check_choice(
        q.state.as_deref(),
        &[
            "empty", "active", "ready", "leased", "delayed", "dead", "retrying", "waiting",
        ],
    )?;
    let mut groups = queue_stats(&b).await?;
    let topics = json!(groups.iter().map(|((t, _), _)| t).collect::<BTreeSet<_>>());
    let names = json!(groups.iter().map(|((_, g), _)| g).collect::<BTreeSet<_>>());
    let needle = q.q.to_lowercase();
    groups.retain(|((topic, group), work)| {
        q.topic.as_ref().is_none_or(|t| t == topic)
            && q.group.as_ref().is_none_or(|g| g == group)
            && (needle.is_empty()
                || topic.to_lowercase().contains(&needle)
                || group.to_lowercase().contains(&needle))
            && q.min_depth.is_none_or(|n| work.queue_depth >= n)
            && q.max_depth.is_none_or(|n| work.queue_depth <= n)
            && match q.state.as_deref() {
                Some("empty") => work.queue_depth == 0,
                Some("active") => work.queue_depth > 0,
                Some("ready") => work.ready > 0,
                Some("leased") => work.leased > 0,
                Some("delayed") => work.delayed > 0,
                Some("waiting") => work.waiting_input > 0,
                Some("dead") => work.dead_lettered > 0,
                Some("retrying") => work.retries_per_minute > 0,
                _ => true,
            }
    });
    let total: u64 = groups.iter().map(|(_, work)| work.queue_depth).sum();
    let start = groups.partition_point(|(key, _)| key <= &after);
    let remaining = &groups[start..];
    let next = (remaining.len() > PAGE).then(|| &remaining[PAGE - 1].0);
    let mut items = Vec::new();
    for ((topic, group), work) in remaining.iter().take(PAGE) {
        let mut item = json!(work);
        item["topic"] = json!(topic);
        item["group"] = json!(group);
        items.push(item);
    }
    let mut view = page(items, next)?;
    view["topics"] = topics;
    view["groups"] = names;
    view["matching_queues"] = json!(groups.len());
    view["scope"] = json!(
        b.run(|s| Ok(if s.activity.is_some() {
            "known"
        } else {
            "registered"
        }))
        .await?
    );
    view["version"] = json!(env!("CARGO_PKG_VERSION"));
    view["total_queue_depth"] = json!(total);
    // The queue page needs only the shared volume reading, not a journal
    // directory scan. Keep queue data available if the filesystem probe fails.
    view["capacity"] = b
        .run(|s| {
            let Ok((free, total)) = crate::space::volume_space(s.data_dir()) else {
                return Ok(Value::Null);
            };
            Ok(disk_capacity(
                free,
                total,
                crate::space::floor(total, s.space.reserve, s.space.limit),
                s.disk_reservations()?,
            ))
        })
        .await?;
    Ok(Json(view))
}

async fn dead_letters(State(b): State<Broker>, Query(q): Query<Page>) -> Reply {
    let after: (i64, String) = q.cursor()?;
    check_range(q.min_offset, q.max_offset)?;
    check_choice(q.state.as_deref(), &["reason", "missing"])?;
    let result=b.run(move |s| {
        let mut entries = s.db.prepare_cached(
            "SELECT l.topic,l.name,l.offset,l.generation,r.task,r.event_id,r.work_partition,d.reason
             FROM leases l JOIN records r ON r.offset=l.offset AND r.topic=l.topic
             LEFT JOIN dead_letter_reasons d ON d.offset=l.offset AND d.name=l.name AND d.generation=l.generation
             WHERE l.state='dead' AND (l.offset,l.name)>(?1,?2)
             AND (?4 IS NULL OR l.topic=?4) AND (?5 IS NULL OR l.name=?5)
             AND (?6 IS NULL OR r.work_partition=?6)
             AND (?7 IS NULL OR (d.reason IS NOT NULL)=(?7='reason'))
             AND (?8='' OR instr(lower(r.task),lower(?8)) OR instr(lower(r.event_id),lower(?8))
                  OR instr(lower(d.reason),lower(?8)) OR instr(lower(l.topic),lower(?8)) OR instr(lower(l.name),lower(?8)))
             AND (?9 IS NULL OR l.offset>=?9) AND (?10 IS NULL OR l.offset<=?10)
             ORDER BY l.offset,l.name LIMIT ?3"
        )?.query_map(params![after.0,after.1,PAGE_LIMIT,q.topic,q.group,q.partition,q.state,q.q,q.min_offset,q.max_offset],|r| {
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
        let mut view=page(entries.into_iter().map(|(_,v)|v).collect(),next)?;
        view["topics"]=choices(&s.db,"SELECT DISTINCT topic FROM leases WHERE state='dead' ORDER BY topic")?;
        view["groups"]=choices(&s.db,"SELECT DISTINCT name FROM leases WHERE state='dead' ORDER BY name")?;
        view["partitions"]=json!(s.partition_ids());
        Ok(view)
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

// Count the hot stream once across all topics, independently of reader scopes
// and pagination. A task move changes work_partition, never records.partition.
fn partition_counts(s: &Store) -> Result<(Value, Value)> {
    let mut totals: BTreeMap<_, _> = s.partition_ids().into_iter().map(|id| (id, 0i64)).collect();
    let mut by_topic = BTreeMap::<String, BTreeMap<u32, i64>>::new();
    // Include reader topics even before the first publish. Missing pairs are zero.
    let mut readers = s
        .db
        .prepare_cached("SELECT topic FROM cursors UNION SELECT topic FROM partitioned_groups")?;
    for topic in readers.query_map([], |r| r.get(0))? {
        by_topic.entry(topic?).or_default();
    }
    let mut stmt = s.db.prepare_cached(
        "SELECT r.partition, r.topic, COUNT(*) FILTER (WHERE r.offset>=COALESCE(f.first_offset,1))
         FROM records r LEFT JOIN floors f ON f.topic=r.topic
         GROUP BY r.partition, r.topic",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, u32>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
        ))
    })?;
    for row in rows {
        let (partition, topic, retained) = row?;
        *totals.entry(partition).or_default() += retained;
        by_topic
            .entry(topic)
            .or_default()
            .insert(partition, retained);
    }
    let counts = totals
        .into_iter()
        .map(|(partition, retained)| json!({ "partition": partition, "retained": retained }))
        .collect();
    Ok((Value::Array(counts), json!(by_topic)))
}

type AssignmentKey = (String, String, i64);
fn assignment_batch(
    s: &Store,
    query: &Page,
    cursor: AssignmentKey,
) -> Result<Vec<(AssignmentKey, Value)>> {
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
             WHERE (s.topic,s.name,s.part)>(?1,?2,?3)
               AND (?6 IS NULL OR s.topic=?6) AND (?7 IS NULL OR s.name=?7)
               AND (?8 IS NULL OR s.part=?8)
               AND (?9 IS NULL OR ?9=CASE WHEN NOT s.managed THEN 'manual'
                   WHEN m.member_id IS NULL THEN 'unassigned' ELSE 'assigned' END)
               AND (?10='' OR instr(lower(s.topic),lower(?10)) OR instr(lower(s.name),lower(?10))
                   OR instr(lower(m.member_id),lower(?10)))
             ORDER BY s.topic,s.name,s.part LIMIT ?5")?;
    let groups = stmt
        .query_map(
            params![
                cursor.0,
                cursor.1,
                cursor.2,
                now()?,
                PAGE_LIMIT,
                query.topic,
                query.group,
                query.partition,
                query.state,
                query.q
            ],
            |row| {
                let key: (String, String, i64) = (row.get(0)?, row.get(1)?, row.get(2)?);
                let member = json!({
                    "managed":row.get::<_,bool>(3)?,
                    "member_id":row.get::<_,Option<String>>(4)?,
                    "lease_until_ms":row.get::<_,Option<i64>>(5)?,
                    "assignment_epoch":row.get::<_,Option<i64>>(6)?
                });
                Ok((key, member))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(groups)
}

// Keep scrape labels independent of client-provided group and partition counts.
pub(crate) async fn stream_totals(b: &Broker) -> Result<(u64, u64)> {
    let mut cursor = AssignmentKey::default();
    let mut total = 0;
    let mut gaps = 0;
    loop {
        let rows = b
            .run(move |s| assignment_batch(s, &Page::default(), cursor))
            .await?;
        let Some((last, _)) = rows.last() else {
            return Ok((total, gaps));
        };
        cursor = last.clone();
        for ((topic, group, id), _) in rows {
            if let Some(lag) = b
                .run(move |s| current_lag(s, &topic, &group, u32::try_from(id).ok()))
                .await?
            {
                total += lag.lag;
                gaps += u64::from(lag.retention_gap);
            }
        }
    }
}

async fn consumers(State(b): State<Broker>, Query(q): Query<Page>) -> Reply {
    let mut after: (String, String, i64) = q.cursor()?;
    check_choice(q.state.as_deref(), &["manual", "assigned", "unassigned"])?;
    check_choice(q.health.as_deref(), &["behind", "caught-up", "gap"])?;
    let q = std::sync::Arc::new(q);
    let mut items = Vec::new();
    let mut last = None;
    let mut next = None;
    // Lag is computed per scope. Keep seeking until a full *matching* page
    // and its lookahead have been found, without holding the coordinator.
    'scan: loop {
        let query = q.clone();
        let cursor = after.clone();
        let groups = b.run(move |s| assignment_batch(s, &query, cursor)).await?;
        let exhausted = groups.len() <= PAGE;
        for (key, mut item) in groups {
            after = key.clone();
            let (topic, group, id) = key;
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
            if q.min_lag.is_some_and(|min| lag.lag < min)
                || match q.health.as_deref() {
                    Some("behind") => lag.lag == 0,
                    Some("caught-up") => lag.lag != 0 || lag.retention_gap,
                    Some("gap") => !lag.retention_gap,
                    _ => false,
                }
            {
                continue;
            }
            if items.len() == PAGE {
                next = last;
                break 'scan;
            }
            last = Some(after.clone());
            item["checkpoint"] = json!(lag.checkpoint);
            item["latest_offset"] = json!(lag.latest_offset);
            item["lag"] = json!(lag.lag);
            item["retention_gap"] = json!(lag.retention_gap);
            items.push(item);
        }
        if exhausted {
            break;
        }
    }
    let mut view = page(items, next)?;
    view["groups"] = b
        .run(|s| {
            choices(
                &s.db,
                "SELECT name FROM cursors UNION SELECT name FROM partitioned_groups ORDER BY name",
            )
        })
        .await?;
    let (counts, by_topic) = b.run(|s| partition_counts(s)).await?;
    view["partition_counts"] = counts;
    view["partition_counts_by_topic"] = by_topic;
    Ok(Json(view))
}

#[derive(Default, Deserialize)]
struct Tasks {
    activity: Option<String>,
    group: Option<String>,
    topic: Option<String>,
    partition: Option<u32>,
    status: Option<String>,
    min_offset: Option<i64>,
    max_offset: Option<i64>,
    #[serde(default)]
    q: String,
    task_id: Option<String>,
    before: Option<i64>,
}

fn leases(db: &Connection, offset: i64) -> Result<Vec<Value>> {
    // Include current rows from before history collection was enabled, without
    // inventing start times, or duplicating the latest captured transition.
    Ok(db.prepare_cached(
        "WITH current_leases AS (
            SELECT name,generation,visible_at,CASE WHEN deferred=1 AND state='retry'
                THEN CASE WHEN visible_at=0 THEN 'woken' ELSE 'deferred' END
                ELSE state END AS state FROM leases WHERE offset=?1
        ), timeline AS (
            SELECT id,name,generation,state,visible_at,at_ms FROM dashboard_lease_events WHERE offset=?1
            UNION ALL
            SELECT NULL,l.name,l.generation,l.state,l.visible_at,NULL FROM current_leases l
             WHERE NOT EXISTS (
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

fn current_waits(
    s: &Store,
    offset: i64,
    topic: &str,
    group: Option<&str>,
    at: i64,
) -> Result<Vec<Value>> {
    let watch = s.work.watches_controls(topic);
    Ok(s.db
        .prepare_cached(
            "SELECT name,visible_at,deferrals,wake_after IS NOT NULL FROM leases
         WHERE offset=? AND state='retry' AND deferred=1 AND visible_at>?
           AND (?3 IS NULL OR name=?3) ORDER BY visible_at,name LIMIT 33",
        )?
        .query_map(params![offset, at, group], |r| {
            let group: String = r.get(0)?;
            let mut detail = json!({
                "group": group, "eligible_at_ms": r.get::<_,i64>(1)?,
                "deferrals": r.get::<_,i64>(2)?, "wake_on_control": watch && r.get::<_,bool>(3)?
            });
            if s.profiles.queue(topic,&group).is_some_and(|p|p.webhook_secret.is_some()) {
                let enabled:bool=s.db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM records r JOIN bridge_runs b ON b.task=r.task
                     WHERE r.offset=? AND b.service||'.tasks'=r.topic AND b.phase IN ('polling','intent') AND b.deadline>?)",
                    params![offset,at],|r|r.get(0))?;
                if enabled {
                    detail["wake_on_webhook"]=json!(true);
                }
            }
            Ok(detail)
        })?
        .collect::<rusqlite::Result<_>>()?)
}

// Only correlate the same task in the same service. A receipt says nothing
// about whether a worker has applied the input.
fn latest_feedback(s: &Store, topic: &str, task: &str) -> Result<Option<Value>> {
    let Some(service) = topic.strip_suffix(".tasks").filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let control = format!("{service}.feedback");
    Ok(s.db
        .prepare_cached(
            "SELECT event_id,offset FROM records WHERE topic=? AND task=? AND offset>=?
         ORDER BY offset DESC LIMIT 1",
        )?
        .query_row(params![control, task, s.floor(&control)?], |r| {
            Ok(json!({
                "topic":control,"event_id":r.get::<_,String>(0)?,"offset":r.get::<_,i64>(1)?
            }))
        })
        .optional()?)
}

fn event_status(event: &Value) -> &str {
    event["status"]
        .as_str()
        .filter(|v| !v.is_empty())
        .unwrap_or("Event")
}

// Store a fixed-size fingerprint, so arbitrary producer strings never become
// permanent payload copies. Check candidate frames for an exact match below.
fn status_key(status: &str) -> i64 {
    use ring::digest::{SHA256, digest};
    if status.len() > 256 {
        return 0; // Not searchable via identifier().
    }
    let hash = digest(&SHA256, status.to_ascii_lowercase().as_bytes());
    i64::from_le_bytes(hash.as_ref()[..8].try_into().unwrap())
}

const STATUS_BATCH: i64 = 1024;
const INSERT_STATUS: &str = "INSERT INTO dashboard_status(offset,key) VALUES(?,?)";

// Shared indexes commit this with the address. Partitioned publication normally
// updates only a TEMP projection, so batch its durable writes. The live tail is
// searchable immediately and any unflushed suffix is rebuilt on restart.
pub(crate) fn index_status(
    tx: &rusqlite::Transaction<'_>,
    split: bool,
    offset: i64,
    event: &Value,
) -> Result<()> {
    let sql = if split {
        "INSERT INTO dashboard_pending(offset,key) VALUES(?,?)"
    } else {
        INSERT_STATUS
    };
    tx.prepare_cached(sql)?
        .execute(params![offset, status_key(event_status(event))])?;
    if split && offset % STATUS_BATCH == 0 {
        tx.execute_batch(
            "INSERT INTO dashboard_status SELECT offset,key FROM dashboard_pending;
             DELETE FROM dashboard_pending;",
        )?;
    }
    Ok(())
}

fn task_location(row: &rusqlite::Row<'_>) -> Result<RecordLocation> {
    Ok(RecordLocation {
        offset: row.get(0)?,
        partition: row.get(2)?,
        address: crate::journal::Address {
            segment: u64::try_from(row.get::<_, i64>(3)?)?,
            pos: u64::try_from(row.get::<_, i64>(4)?)?,
            len: usize::try_from(row.get::<_, i64>(1)?)?,
        },
    })
}

// Publication is ordered by global offset. Each committed batch advances the
// high-water mark atomically, including after recovery or dashboard downtime.
// Never open expired segments, which may already have been retired.
fn backfill_statuses(s: &mut Store) -> Result<()> {
    let mut after: i64 = s.db.query_row(
        "SELECT COALESCE(MAX(offset),0) FROM dashboard_status",
        [],
        |r| r.get(0),
    )?;
    loop {
        let mut stmt = s.db.prepare_cached(
            "SELECT offset,len,partition,segment,pos FROM records r
             WHERE offset>? AND offset>=COALESCE((SELECT first_offset FROM floors WHERE topic=r.topic),1)
             ORDER BY offset LIMIT ?",
        )?;
        let mut rows = stmt.query(params![after, STATUS_BATCH])?;
        let mut locations = Vec::new();
        let mut bytes = 0;
        while let Some(row) = rows.next()? {
            let location = task_location(row)?;
            bytes += location.address.len;
            locations.push(location);
            if bytes >= crate::subscriptions::MAX_STREAM_BATCH_BYTES {
                break;
            }
        }
        drop(rows);
        drop(stmt);
        if locations.is_empty() {
            return Ok(());
        }
        let mut keys = Vec::with_capacity(locations.len());
        s.visit_indexed_page(locations, |location, frame| {
            keys.push((location.offset, status_key(event_status(&frame.event))));
            true
        })?;
        let tx = s.db.transaction()?;
        {
            let mut insert = tx.prepare_cached(INSERT_STATUS)?;
            for (offset, key) in keys {
                insert.execute(params![offset, key])?;
                after = offset;
            }
        }
        tx.commit()?;
    }
}

#[derive(Default)]
struct TaskScan {
    query: Tasks,
    items: Vec<Value>,
    bytes: usize,
    next: Option<i64>,
}

impl TaskScan {
    fn new(query: Tasks) -> Result<Self> {
        check_choice(
            query.activity.as_deref(),
            &["waiting", "feedback", "cancel"],
        )?;
        if let Some(group) = &query.group {
            identifier(group)?;
        }
        if let Some(task) = &query.task_id {
            identifier(task)?;
        }
        if let Some(status) = &query.status {
            identifier(status)?;
        }
        if query.before.is_some_and(|n| n <= 0) {
            return Err(Problem::Invalid("before must be positive".into()).into());
        }
        check_range(query.min_offset, query.max_offset)?;
        Ok(Self {
            query,
            ..Self::default()
        })
    }

    fn batch(&mut self, s: &Store) -> Result<bool> {
        let q = &mut self.query;
        let at = now()?;
        let activity = match q.activity.as_deref() {
            Some("waiting") => {
                "AND r.offset IN (
                SELECT offset FROM leases INDEXED BY dashboard_waits
                WHERE state='retry' AND deferred=1 AND visible_at>?8 AND (?9 IS NULL OR name=?9)
            )"
            }
            Some("feedback") => "AND r.topic GLOB '?*.feedback'",
            Some("cancel") => "AND r.topic GLOB '?*.cancel'",
            _ => "",
        };
        let group = if q.group.is_some() && q.activity.as_deref() != Some("waiting") {
            "AND EXISTS(SELECT 1 FROM leases l WHERE l.offset=r.offset AND l.name=?9)"
        } else {
            ""
        };
        // Start with the most selective ordered seek. CROSS JOIN keeps SQLite
        // from scanning all records for a missing status. Each side of UNION
        // ALL can seek directly to the cursor and merge in descending order.
        let select = |index: &str| {
            let records = match (q.activity.as_deref(), q.task_id.is_none()) {
                (Some("feedback"), true) => "records r INDEXED BY dashboard_feedback",
                (Some("cancel"), true) => "records r INDEXED BY dashboard_cancel",
                _ => "records r",
            };
            let (source, offset) = if q.status.is_none() {
                (records.to_owned(), "r.offset")
            } else if q.task_id.is_some() || q.activity.is_some() {
                (
                    format!("{records} CROSS JOIN {index} c ON c.offset=r.offset AND c.key=?7"),
                    "r.offset",
                )
            } else {
                (
                    format!("{index} c CROSS JOIN records r ON r.offset=c.offset AND c.key=?7"),
                    "c.offset",
                )
            };
            let task_filter = if q.task_id.is_some() {
                "r.task=?2"
            } else {
                "?2 IS NULL"
            };
            format!(
                "SELECT {offset},r.len,r.partition,r.segment,r.pos FROM {source}
                 WHERE {offset} BETWEEN ?1 AND ?5 AND {task_filter} {activity} {group}
                   AND r.offset>=COALESCE((SELECT first_offset FROM floors WHERE topic=r.topic),1)
                   AND (?3 IS NULL OR r.topic=?3) AND (?4 IS NULL OR r.partition=?4)
                   AND (?6='' OR instr(lower(r.task),lower(?6)) OR instr(lower(r.event_id),lower(?6)))"
            )
        };
        let mut sql = select("dashboard_status");
        if q.status.is_some() && s.split.is_some() {
            sql.push_str(" UNION ALL ");
            sql.push_str(&select("dashboard_pending"));
        }
        sql.push_str(" ORDER BY 1 DESC LIMIT ?10");
        let mut stmt = s.db.prepare_cached(&sql)?;
        let mut rows = stmt.query(params![
            q.min_offset.unwrap_or(1),
            q.task_id,
            q.topic,
            q.partition,
            q.max_offset
                .unwrap_or(i64::MAX)
                .min(q.before.map_or(i64::MAX, |n| n - 1)),
            q.q,
            q.status.as_deref().map(status_key),
            at,
            q.group,
            PAGE_LIMIT
        ])?;
        let mut scanned = 0;
        let mut locations = Vec::new();
        let mut exhausted = false;
        for _ in 0..PAGE_LIMIT {
            let Some(row) = rows.next()? else {
                exhausted = true;
                break;
            };
            let location = task_location(row)?;
            let len = location.address.len;
            if scanned > 0 && scanned + len > crate::subscriptions::MAX_STREAM_BATCH_BYTES {
                break;
            }
            scanned += len;
            locations.push(location);
        }
        drop(rows);
        // Read oldest first to reuse segment handles and sequential reads.
        // Present the resulting events in descending offset order.
        locations.reverse();
        let mut frames = Vec::with_capacity(locations.len());
        s.visit_indexed_page(locations, |location, frame| {
            frames.push((location, frame));
            true
        })?;
        for (location, frame) in frames.into_iter().rev() {
            let offset = location.offset;
            let partition = location.partition;
            let len = location.address.len;
            q.before = Some(offset);
            if let Some(wanted) = &q.status
                && !event_status(&frame.event).eq_ignore_ascii_case(wanted)
            {
                continue;
            }
            if self.items.len() == PAGE
                || self.bytes + len > crate::subscriptions::MAX_STREAM_BATCH_BYTES
            {
                self.next = self.items.last().and_then(|row| row["offset"].as_i64());
                return Ok(true);
            }
            self.bytes += len;
            let (task, event_id) = frame.key()?;
            let mut waits = current_waits(s, offset, &frame.topic, q.group.as_deref(), at)?;
            let more_waits = waits.len() > 32;
            waits.truncate(32);
            let feedback = if !waits.is_empty() {
                latest_feedback(s, &frame.topic, task)?
            } else {
                None
            };
            self.items.push(
                json!({"topic":frame.topic,"task_id":task,"event_id":event_id,"offset":offset,
                "partition":partition,"accepted_at_ms":frame.accepted_at_ms,"event":frame.event,
                "leases":leases(&s.db,offset)?, "waits":waits,"more_waits":more_waits,"latest_feedback":feedback}),
            );
        }
        Ok(exhausted)
    }

    fn result(self) -> Value {
        json!({"items":self.items,"next":self.next})
    }
}

async fn tasks(State(b): State<Broker>, Query(q): Query<Tasks>) -> Reply {
    let mut scan = TaskScan::new(q)?;
    loop {
        let (state, done) = b
            .run(move |s| {
                let done = scan.batch(s)?;
                Ok((scan, done))
            })
            .await?;
        scan = state;
        if done {
            break;
        }
    }
    let task = scan.query.task_id.clone();
    let mut view = scan.result();
    let (topics, partitions, groups, waiting, bridge) = b
        .run(move |s| {
            Ok((
                // Seek once per topic instead of walking every index entry on every page.
                choices(
                    &s.db,
                    "WITH RECURSIVE topics(name) AS (
                    SELECT MIN(topic) FROM records UNION ALL
                    SELECT (SELECT MIN(topic) FROM records WHERE topic>name)
                    FROM topics WHERE name IS NOT NULL
                ) SELECT name FROM topics WHERE name IS NOT NULL ORDER BY name",
                )?,
                s.partition_ids(),
                choices(
                    &s.db,
                    "SELECT DISTINCT name FROM dashboard_groups ORDER BY name",
                )?,
                waiting_summary(&s.db, task.as_deref())?,
                task.as_ref()
                    .filter(|_| !s.profiles.0.is_empty())
                    .map(|id| s.profiles.dashboard(&s.db, Some(id)))
                    .transpose()?,
            ))
        })
        .await?;
    if let Some(bridge) = bridge {
        view["bridge"] = bridge;
    }
    view["waiting_input"] = waiting;
    view["groups"] = groups;
    view["topics"] = topics;
    view["partitions"] = json!(partitions);
    Ok(Json(view))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Frame, Prepared, Settlement, WorkLease};
    use tempfile::tempdir;

    fn timeline(s: &Store, q: Tasks) -> Result<Value> {
        let mut scan = TaskScan::new(q)?;
        while !scan.batch(s)? {}
        Ok(scan.result())
    }

    #[tokio::test]
    async fn overview_counts_outstanding_work_and_disk_headroom() -> Result<()> {
        let dir = tempdir()?;
        let mut store = Store::open(dir.path())?;
        init(&mut store)?;
        let broker = Broker::new(store);
        let snapshot = || async { overview(State(broker.clone())).await.map_err(|e| e.0) };
        let Json(empty) = snapshot().await?;
        assert_eq!(empty["queue"]["queue_depth"], 0);
        assert_eq!(empty["queue"]["groups"], 0);
        assert_eq!(
            empty["capacity"]["available_bytes"],
            empty["stats"]["free_bytes"]
        );
        let held = broker
            .run(|s| {
                for i in 0..4 {
                    s.append("jobs", json!({"task_id":i.to_string(),"event_id":"queued"}))?;
                }
                s.append("status", json!({"task_id":"0","event_id":"started"}))?;
                for action in ["ack", "retry"] {
                    let claim = s.claim("jobs", "workers", 60_000, None)?.unwrap();
                    let delay = if action == "retry" { 60_000 } else { 0 };
                    s.settle(
                        "jobs",
                        "workers",
                        claim.record.offset,
                        claim.generation,
                        action,
                        delay,
                    )?;
                }
                s.claim("jobs", "workers", 60_000, None)?.unwrap();
                s.space.reserve = 1024;
                assert!(s.reserve_pack_space(4096)?);
                s.disk_reservations()
            })
            .await?;
        assert!(held >= 4096);
        let Json(view) = snapshot().await?;
        assert_eq!(
            view["queue"],
            json!({"groups":1,"queue_depth":3,"ready":1,"leased":1,"delayed":1,
                   "items":[{"topic":"jobs","group":"workers","queue_depth":3}]})
        );
        assert_eq!(view["active_leases"], 1);
        assert_eq!(
            view["capacity"]["available_bytes"],
            view["stats"]["free_bytes"].as_u64().unwrap() - 1024 - held
        );
        assert_eq!(
            view["capacity"]["usable_bytes"],
            empty["capacity"]["usable_bytes"].as_u64().unwrap() - 1024
        );
        broker
            .run(|s| {
                s.space.reserve = u64::MAX;
                Ok(())
            })
            .await?;
        let Json(full) = snapshot().await?;
        assert_eq!(
            full["capacity"],
            json!({"available_bytes":0,"usable_bytes":0})
        );
        let Json(page) = queues(State(broker), Query(Page::default()))
            .await
            .map_err(|e| e.0)?;
        assert_eq!(page["capacity"], full["capacity"]);
        assert_eq!(page["total_queue_depth"], 3);
        Ok(())
    }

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
                let Json(last) = $handler(
                    State(b.clone()),
                    Query(Page {
                        after,
                        ..Default::default()
                    }),
                )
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
        // Each selection lives beyond the first unfiltered page.
        macro_rules! last_group {
            ($handler:ident) => {{
                let filter = Page {
                    group: Some(format!("g{PAGE:02}")),
                    ..Default::default()
                };
                let Json(filtered) = $handler(State(b.clone()), Query(filter))
                    .await
                    .map_err(|e| e.0)?;
                assert_eq!(filtered["items"].as_array().unwrap().len(), 1);
                assert_eq!(filtered["items"][0]["group"], format!("g{PAGE:02}"));
                assert!(filtered["next"].is_null());
                assert_eq!(filtered["groups"].as_array().unwrap().len(), PAGE + 1);
            }};
        }
        last_group!(queues);
        last_group!(dead_letters);
        last_group!(consumers);
        b.run(|s| s.append("work", json!({"task_id":"next","event_id":"a"})))
            .await?;
        // The chart compares every row to all outstanding deliveries, even
        // on the last page where only one group is visible.
        let Json(first) = queues(State(b.clone()), Query(Page::default()))
            .await
            .map_err(|e| e.0)?;
        assert_eq!(first["total_queue_depth"], PAGE + 1);
        let after = Some(first["next"].as_str().unwrap().to_owned());
        let Json(last) = queues(
            State(b.clone()),
            Query(Page {
                after,
                ..Default::default()
            }),
        )
        .await
        .map_err(|e| e.0)?;
        assert_eq!(last["items"][0]["queue_depth"], 1);
        assert_eq!(last["total_queue_depth"], first["total_queue_depth"]);
        let Json(snapshot) = overview(State(b)).await.map_err(|e| e.0)?;
        assert_eq!(snapshot["active_leases"], 0);
        assert_eq!(snapshot["queue"]["groups"], PAGE + 1);
        assert_eq!(snapshot["queue"]["queue_depth"], PAGE + 1);
        let items = snapshot["queue"]["items"].as_array().unwrap();
        assert_eq!(items.len(), PAGE + 1);
        for (index, item) in items.iter().enumerate() {
            assert_eq!(
                item,
                &json!({"topic":"work","group":format!("g{index:02}"),"queue_depth":1})
            );
        }
        assert!(
            Page {
                after: Some("oops".into()),
                ..Default::default()
            }
            .cursor::<(String, String)>()
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn input_waits_follow_deadlines_and_retention_even_without_lease_history() -> Result<()> {
        let dir = tempdir()?;
        let mut s = Store::open(dir.path())?;
        let topic = "review.tasks";
        let offset = s.append(topic, json!({"task_id":"T7","event_id":"start"}))?;
        for group in ["current", "elapsed", "retry"] {
            let claim = s.claim(topic, group, 30000, None)?.unwrap();
            let action = if group == "retry" { "retry" } else { "defer" };
            s.settle(topic, group, offset, claim.generation, action, 60000)?;
        }
        s.db.execute("UPDATE leases SET visible_at=1 WHERE name='elapsed'", [])?;
        init(&mut s)?;
        let waiting = || Tasks {
            activity: Some("waiting".into()),
            ..Default::default()
        };
        let events = timeline(&s, waiting())?;
        assert_eq!(events["items"][0]["waits"].as_array().unwrap().len(), 1);
        assert_eq!(events["items"][0]["waits"][0]["group"], "current");
        assert_eq!(s.work_stats(topic, "elapsed", None, None)?.waiting_input, 0);
        assert_eq!(s.work_stats(topic, "retry", None, None)?.waiting_input, 0);
        assert_eq!(s.work_stats(topic, "current", None, None)?.waiting_input, 1);
        s.expire_before(topic, offset + 1)?;
        assert_eq!(timeline(&s, waiting())?["items"], json!([]));
        assert_eq!(s.work_stats(topic, "current", None, None)?.waiting_input, 0);
        assert_eq!(waiting_summary(&s.db, None)?["tasks"], 0);
        Ok(())
    }

    #[test]
    fn upgrade_recognizes_only_provable_legacy_deferrals() -> Result<()> {
        let dir = tempdir()?;
        let mut s = Store::open(dir.path())?;
        s.enable_deferred_wakes()?;
        let topic = "review.tasks";
        let offset = s.append(topic, json!({"task_id":"T7","event_id":"start"}))?;
        for group in ["armed", "retry"] {
            let claim = s.claim(topic, group, 30000, None)?.unwrap();
            s.settle(
                topic,
                group,
                offset,
                claim.generation,
                if group == "retry" { "retry" } else { "defer" },
                60000,
            )?;
        }
        // Recreate the previous schema with identical cumulative counts.
        s.db.execute_batch(
            "ALTER TABLE leases DROP COLUMN deferred;
            UPDATE leases SET deferrals=1;",
        )?;
        drop(s);
        let mut s = Store::open(dir.path())?;
        s.enable_deferred_wakes()?;
        init(&mut s)?;
        let waits = current_waits(&s, offset, topic, None, now()?)?;
        assert_eq!(waits.len(), 1);
        assert_eq!(waits[0]["group"], "armed");
        assert_eq!(waits[0]["wake_on_control"], true);
        Ok(())
    }

    #[test]
    fn status_search_reads_only_matching_frames_and_preserves_the_next_match() -> Result<()> {
        let dir = tempdir()?;
        let mut store = Store::open(dir.path())?;
        init(&mut store)?;
        for i in 1..=160 {
            let status = if i <= PAGE + 1 {
                "custom result"
            } else {
                "running"
            };
            store.append(
                "events",
                json!({"task_id":"T","event_id":i.to_string(),"status":status}),
            )?;
        }
        let filtered = |before| Tasks {
            before,
            status: Some("Custom Result".to_string()),
            ..Default::default()
        };
        for _ in 0..2 {
            let reads = store.payload_reads.get();
            let first = timeline(&store, filtered(None))?;
            assert_eq!(store.payload_reads.get() - reads, PAGE_LIMIT as u64);
            assert_eq!(first["items"].as_array().unwrap().len(), PAGE);
            assert_eq!(first["next"], 2);
            let second = timeline(&store, filtered(first["next"].as_i64()))?;
            assert_eq!(second["items"][0]["offset"], 1);
            assert!(second["next"].is_null());
        }
        let none = timeline(
            &store,
            Tasks {
                status: Some("absent".into()),
                ..Default::default()
            },
        )?;
        assert_eq!(none["items"], json!([]));
        assert!(none["next"].is_null());
        Ok(())
    }

    #[test]
    fn cold_status_seeks_survive_recovery_retention_and_dashboard_downtime() -> Result<()> {
        use std::io::Write;
        let lookup = |status: &str| Tasks {
            status: Some(status.to_owned()),
            ..Default::default()
        };
        for mode in ["shared", "partitioned"] {
            let dir = tempdir()?;
            // Recover an older journal, just short of the next batched flush.
            let mut file = std::io::BufWriter::new(std::fs::File::create(
                crate::journal::segment_path(dir.path(), 0),
            )?);
            let count = 2 * STATUS_BATCH - 2;
            for i in 1..=count {
                let status = if i <= 2 { "rare" } else { "queued" };
                let body = serde_json::to_vec(&json!({
                    "topic":"jobs","event":{"task_id":format!("T{i}"),"event_id":"e","status":status}
                }))?;
                file.write_all(&u32::try_from(body.len())?.to_le_bytes())?;
                file.write_all(&crc32fast::hash(&body).to_le_bytes())?;
                file.write_all(&body)?;
            }
            file.flush()?;
            drop(file);
            let mut store = Store::open_mode(dir.path(), Some(mode))?;
            store.expire_before("jobs", 2)?;
            init(&mut store)?;
            assert_eq!(store.payload_reads.get(), (count - 1) as u64);
            drop(store);

            let mut store = Store::open(dir.path())?;
            init(&mut store)?;
            assert_eq!(store.payload_reads.get(), 0);
            // Bound SQLite work as well as payload reads. A scan of all the
            // unrelated rows would trip this guard even on a warm filesystem.
            store.db.progress_handler(5_000, Some(|| true))?;
            assert_eq!(timeline(&store, lookup("absent"))?["items"], json!([]));
            assert_eq!(store.payload_reads.get(), 0);
            assert_eq!(timeline(&store, lookup("RARE"))?["items"][0]["offset"], 2);
            assert_eq!(store.payload_reads.get(), 1);
            assert_eq!(
                timeline(&store, lookup("queued"))?["next"],
                count - PAGE as i64 + 1
            );
            store.db.progress_handler(0, None::<fn() -> bool>)?;
            store.expire_before("jobs", 3)?;
            for id in 1..=3 {
                store.append(
                    "jobs",
                    json!({"task_id":"A","event_id":id.to_string(),"status":"rare"}),
                )?;
            }
            for task_id in [None, Some("A".to_owned())] {
                let page = timeline(
                    &store,
                    Tasks {
                        task_id,
                        ..lookup("rare")
                    },
                )?;
                let offsets: Vec<_> = page["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|item| item["offset"].as_i64().unwrap())
                    .collect();
                assert_eq!(offsets, [count + 3, count + 2, count + 1]);
            }
            drop(store);

            let mut offline = Store::open(dir.path())?;
            offline.append("jobs", json!({"task_id":"B","event_id":"no-status"}))?;
            drop(offline);
            let mut store = Store::open(dir.path())?;
            init(&mut store)?;
            assert_eq!(
                store.payload_reads.get(),
                if mode == "shared" { 1 } else { 2 }
            );
            assert_eq!(
                timeline(&store, lookup("event"))?["items"][0]["event_id"],
                "no-status"
            );
            assert_eq!(
                timeline(&store, lookup("rare"))?["items"]
                    .as_array()
                    .unwrap()
                    .len(),
                3
            );
        }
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
                ..Default::default()
            };
            let recent = timeline(&s, q)?;
            assert_eq!(recent["items"].as_array().unwrap().len(), PAGE);
            q = Tasks {
                task_id: Some("one".to_owned()),
                before: recent["next"].as_i64(),
                ..Default::default()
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
                        task_id: None,
                        ..Default::default()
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
    fn partition_counts_follow_retention_and_original_message_placement() -> Result<()> {
        for mode in ["shared", "partitioned"] {
            let dir = tempdir()?;
            let mut s = Store::open_mode(dir.path(), Some(mode))?;
            init(&mut s)?;
            let event = json!({"task_id":"T","event_id":"a"});
            let first = s.append("jobs", event.clone())?;
            s.append("audit", event.clone())?;
            s.ensure_partition(3)?;
            s.ensure_partition(7)?;
            s.move_task("T", 0, 3)?;
            assert_eq!(s.append("jobs", event)?, first);
            let last = s.append("jobs", json!({"task_id":"T","event_id":"b"}))?;
            let counts = |a, b| {
                json!([
                    {"partition":0,"retained":a}, {"partition":3,"retained":b},
                    {"partition":7,"retained":0}
                ])
            };
            let topics = |a, b| json!({"audit":{"0":1},"jobs":{"0":a,"3":b}});
            assert_eq!(partition_counts(&s)?, (counts(2, 1), topics(1, 1)));
            s.expire_before("jobs", last)?;
            assert_eq!(partition_counts(&s)?, (counts(1, 1), topics(0, 1)));
            s.expire_before("jobs", last + 1)?;
            assert_eq!(partition_counts(&s)?, (counts(1, 0), topics(0, 0)));
        }
        Ok(())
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
