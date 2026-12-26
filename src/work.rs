use crate::{Problem, Store, identifier, store::Frame, subscriptions::now};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Arc,
    time::Instant,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const RETRY_WINDOW_SECONDS: u64 = 60;
const ACTIVE_LEASES: &str = "active AS MATERIALIZED (
    SELECT route.owner_service AS service, COUNT(*) AS count
    FROM leases a JOIN records current ON current.offset=a.offset AND current.topic=a.topic
    JOIN task_routes route ON route.task=current.task
    JOIN service_lease_limits quota ON quota.service=route.owner_service
    WHERE a.state='pending' AND a.visible_at>?3 GROUP BY route.owner_service
)";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Quota {
    max_in_flight: Option<u32>,
    max_pending_publishes: Option<u32>,
}

pub(crate) struct WorkPolicy {
    fair: bool,
    pub(crate) wake_deferred: bool,
    pub(crate) lease_limits: bool,
    publish_limits: BTreeMap<String, Arc<Semaphore>>,
    started: Instant,
    counters: HashMap<(String, String), WorkCounters>,
}

impl Default for WorkPolicy {
    fn default() -> Self {
        Self {
            fair: false,
            wake_deferred: false,
            lease_limits: false,
            publish_limits: BTreeMap::new(),
            started: Instant::now(),
            counters: HashMap::new(),
        }
    }
}

type WorkCounters = HashMap<(String, u32), Counters>;

#[derive(Default)]
struct Counters {
    expired_lease_redeliveries: u64,
    retries: u64,
    retry_buckets: VecDeque<(u64, u64)>,
}

pub(crate) fn configure(store: &mut Store) -> Result<()> {
    match std::env::var("SPOOLTAIL_WAKE_DEFERRED") {
        Ok(value) if value == "1" => store.enable_deferred_wakes()?,
        Ok(value) if value == "0" => {}
        Err(std::env::VarError::NotPresent) => {}
        _ => anyhow::bail!("SPOOLTAIL_WAKE_DEFERRED must be 0 or 1"),
    }
    let quotas: BTreeMap<String, Quota> = match std::env::var("SPOOLTAIL_SERVICE_QUOTAS") {
        Ok(value) => serde_json::from_str(&value)
            .context("SPOOLTAIL_SERVICE_QUOTAS must map services to quota objects")?,
        Err(std::env::VarError::NotPresent) => BTreeMap::new(),
        Err(error) => return Err(error).context("read SPOOLTAIL_SERVICE_QUOTAS"),
    };
    store.work.fair = match std::env::var("SPOOLTAIL_SERVICE_FAIRNESS") {
        Ok(value) if value == "1" => true,
        Ok(value) if value == "0" => false,
        Err(std::env::VarError::NotPresent) => false,
        _ => anyhow::bail!("SPOOLTAIL_SERVICE_FAIRNESS must be 0 or 1"),
    };
    for (service, quota) in quotas {
        identifier(&service).context("invalid service in SPOOLTAIL_SERVICE_QUOTAS")?;
        ensure!(
            quota.max_in_flight.is_some() || quota.max_pending_publishes.is_some(),
            "service {service} must have at least one quota"
        );
        if let Some(limit) = quota.max_in_flight {
            ensure!(
                limit > 0,
                "service {service} max_in_flight must be positive"
            );
            store.db.execute(
                "INSERT INTO service_lease_limits VALUES (?,?)",
                params![service, limit],
            )?;
            store.work.lease_limits = true;
        }
        if let Some(limit) = quota.max_pending_publishes {
            let limit = usize::try_from(limit)?;
            ensure!(
                (1..=Semaphore::MAX_PERMITS).contains(&limit),
                "service {service} max_pending_publishes is outside the supported range"
            );
            store
                .work
                .publish_limits
                .insert(service, Arc::new(Semaphore::new(limit)));
        }
    }
    if store.work.lease_limits {
        store.db.execute_batch(
            "CREATE INDEX IF NOT EXISTS active_lease_deadlines ON leases(visible_at) WHERE state='pending';",
        )?;
    }
    Ok(())
}

impl Store {
    pub(crate) fn enable_deferred_wakes(&mut self) -> Result<()> {
        self.db.execute_batch(
            "CREATE INDEX IF NOT EXISTS deferred_by_offset ON leases(topic,offset)
             WHERE state='retry' AND wake_after IS NOT NULL;",
        )?;
        // Journal recovery (including the split index projection) precedes
        // configuration. A synced control can survive a lost coordinator commit.
        catch_up_deferred(&self.db, None)?;
        self.work.wake_deferred = true;
        Ok(())
    }
}

impl WorkPolicy {
    pub fn watches_controls(&self, topic: &str) -> bool {
        self.wake_deferred && topic.ends_with(".tasks") && topic != ".tasks"
    }

    // Capture the published prefix, never a reserved split-index offset. A
    // worker reads controls after claiming; renewals keep this boundary.
    pub fn wake_boundary(&self, db: &Connection, topic: &str) -> Result<Option<i64>> {
        if !self.watches_controls(topic) {
            return Ok(None);
        }
        Ok(db
            .prepare_cached("SELECT MAX(offset) FROM records")?
            .query_row([], |row| row.get(0))?)
    }

    pub fn wake_topic(&self, topic: &str) -> Option<String> {
        if !self.wake_deferred {
            return None;
        }
        let service = topic
            .strip_suffix(".feedback")
            .or_else(|| topic.strip_suffix(".cancel"))?;
        (!service.is_empty()).then(|| format!("{service}.tasks"))
    }
}

// Called in the publication transaction. Only a voluntary deferral keeps
// its claim boundary in the retry state, regardless of past deferral counts.
pub(crate) fn wake_deferred(
    tx: &Transaction<'_>,
    topic: &str,
    task: &str,
    offset: i64,
) -> Result<bool> {
    let mut statement = tx.prepare_cached(
        "UPDATE leases SET visible_at=0,wake_after=NULL
         WHERE topic=?1 AND state='retry' AND wake_after IS NOT NULL AND wake_after<?3
           AND offset IN (SELECT offset FROM records WHERE topic=?1 AND task=?2)",
    )?;
    Ok(statement.execute(params![topic, task, offset])? > 0)
}

// Close the race between the worker's last read and defer. On startup the
// same check covers every armed deferral, including recovered journal tails.
pub(crate) fn catch_up_deferred(db: &Connection, lease: Option<(&str, &str, i64)>) -> Result<()> {
    let mut sql = String::from(
        "UPDATE leases SET visible_at=0,wake_after=NULL
         WHERE state='retry' AND wake_after IS NOT NULL AND EXISTS (
            SELECT 1 FROM records w JOIN records c ON c.task=w.task
            WHERE w.offset=leases.offset AND w.topic=leases.topic AND c.offset>leases.wake_after
              AND c.topic IN (substr(w.topic,1,length(w.topic)-length('.tasks'))||'.feedback',
                              substr(w.topic,1,length(w.topic)-length('.tasks'))||'.cancel'))",
    );
    if let Some((topic, group, offset)) = lease {
        sql.push_str(" AND topic=? AND name=? AND offset=?");
        db.prepare_cached(&sql)?
            .execute(params![topic, group, offset])?;
    } else {
        db.execute(&sql, [])?;
    }
    Ok(())
}

pub(crate) struct ClaimChoice {
    pub offset: i64,
    pub generation: i64,
    pub partition: u32,
    pub expired: bool,
    service: String,
}

// Skip only the contiguous prefix of retired records and records with
// leases, regardless of lease state. The remaining
// deliveries come from the deadline index, including later redrives. This
// disposable cursor is reconstructed lazily after a restart or task move.
pub(crate) fn leased_prefix(
    db: &Connection,
    topic: &str,
    group: &str,
    partition: Option<u32>,
) -> Result<i64> {
    let scope = partition.map_or(-1, i64::from);
    let (previous, last): (i64, i64) = db
        .prepare_cached(
            "SELECT MAX(COALESCE((SELECT through_offset FROM work_prefix
                 WHERE topic=?1 AND name=?2 AND scope=?3),0),
                    COALESCE((SELECT through_offset FROM work_lifecycle WHERE topic=?1),0)),
                    COALESCE((SELECT MAX(offset) FROM leases WHERE topic=?1 AND name=?2),0)",
        )?
        .query_row(params![topic, group, scope], |r| Ok((r.get(0)?, r.get(1)?)))?;
    if last <= previous {
        return Ok(previous);
    }
    // Never skip a hole left by a quota, fairness or a different partition.
    let query = format!(
        "SELECT r.offset FROM records r
         WHERE r.topic=?1 AND r.offset>?3 AND r.offset<=?4 AND {}
             AND NOT EXISTS(SELECT 1 FROM retired_records x WHERE x.offset=r.offset)
             AND NOT EXISTS (SELECT 1 FROM leases l
               WHERE l.topic=?1 AND l.name=?2 AND l.offset=r.offset)
         ORDER BY r.offset LIMIT 1",
        partition_filter(partition),
    );
    let gap: Option<i64> = db
        .prepare_cached(&query)?
        .query_row(params![topic, group, previous, last, partition], |r| {
            r.get(0)
        })
        .optional()?;
    let through = gap.map_or(last, |offset| offset - 1);
    if through > previous {
        db.prepare_cached(
            "INSERT INTO work_prefix VALUES(?,?,?,?) ON CONFLICT(topic,name,scope)
             DO UPDATE SET through_offset=excluded.through_offset",
        )?
        .execute(params![topic, group, scope, through])?;
    }
    Ok(through)
}

fn partition_filter(partition: Option<u32>) -> &'static str {
    if partition.is_some() {
        "r.work_partition=?5"
    } else {
        "?5 IS NULL"
    }
}

// The unleased suffix and the partial indexes on leases are disjoint.
// Start each lease lookup on its partial index even when the topic has
// millions of completed records. A partition move changes the record's
// current work_partition, never its lease identity.
fn work_rows(partition: Option<u32>, stats: bool) -> String {
    let filter = partition_filter(partition);
    let deadline = if stats { "" } else { "AND l.visible_at<=?3" };
    format!(
        "fresh AS (
             SELECT r.offset,r.task,r.work_partition,0 AS generation,NULL AS state,NULL AS visible_at,0 AS deferred
             FROM records r WHERE r.topic=?1 AND r.offset>?4 AND {filter}
             AND NOT EXISTS(SELECT 1 FROM retired_records x WHERE x.offset=r.offset)
             AND NOT EXISTS(SELECT 1 FROM leases l WHERE l.topic=?1 AND l.name=?2 AND l.offset=r.offset)
         ), timed AS (
             SELECT r.offset,r.task,r.work_partition,l.generation,l.state,l.visible_at,l.deferred
             FROM leases l INDEXED BY claim_lease_deadlines CROSS JOIN records r ON r.offset=l.offset
             WHERE l.topic=?1 AND l.name=?2 AND r.topic=?1 AND {filter}
               AND l.state IN ('retry','pending') {deadline}
         )"
    )
}

impl WorkPolicy {
    pub fn choose(
        &self,
        tx: &Transaction<'_>,
        topic: &str,
        group: &str,
        timestamp: i64,
        partition: Option<u32>,
        through: i64,
    ) -> Result<Option<ClaimChoice>> {
        let rows = work_rows(partition, false);
        let ready = "NOT EXISTS(SELECT 1 FROM appending WHERE work_offset=r.offset)";
        let scope = partition.map_or(-1, i64::from);
        let choice = if self.fair {
            let active = if self.lease_limits {
                ACTIVE_LEASES
            } else {
                "active(service,count) AS (SELECT NULL,0 WHERE 0)"
            };
            let query = format!(
                "WITH {active}, {rows},
                 candidates AS (SELECT * FROM fresh UNION ALL SELECT * FROM timed), heads AS (
                     SELECT COALESCE(route.owner_service,'') AS service, MIN(r.offset) AS offset
                     FROM candidates r LEFT JOIN task_routes route ON route.task=r.task
                     WHERE {ready} GROUP BY COALESCE(route.owner_service,'')
                 )
                 SELECT h.offset,COALESCE(l.generation,0)+1,r.work_partition,
                        COALESCE(l.state='pending',0),h.service
                 FROM heads h JOIN records r ON r.offset=h.offset
                 LEFT JOIN leases l ON l.topic=?1 AND l.name=?2 AND l.offset=h.offset
                 LEFT JOIN service_lease_limits quota ON quota.service=h.service
                 LEFT JOIN active a ON a.service=h.service
                 LEFT JOIN work_service_turns turn
                   ON turn.topic=?1 AND turn.name=?2 AND turn.scope=?6 AND turn.service=h.service
                 WHERE quota.service IS NULL OR COALESCE(a.count,0)<quota.max_in_flight
                 ORDER BY COALESCE(turn.served,0),h.offset LIMIT 1"
            );
            tx.prepare_cached(&query)?
                .query_row(
                    params![topic, group, timestamp, through, partition, scope],
                    read_choice,
                )
                .optional()?
        } else {
            let (active, limits, eligible) = if self.lease_limits {
                (
                    format!("{ACTIVE_LEASES},"),
                    "LEFT JOIN task_routes route ON route.task=r.task
                     LEFT JOIN service_lease_limits quota ON quota.service=route.owner_service
                     LEFT JOIN active a ON a.service=route.owner_service",
                    "AND (quota.service IS NULL OR COALESCE(a.count,0)<quota.max_in_flight)",
                )
            } else {
                (String::new(), "", "")
            };
            // Merge in offset order so SQLite can stop after the first
            // eligible fresh record even when a new group has a large backlog.
            let query = format!(
                "WITH {active} {rows}
                 SELECT r.offset,1,r.work_partition,0,''
                 FROM fresh r {limits} WHERE {ready} {eligible}
                 UNION ALL
                 SELECT r.offset,r.generation+1,r.work_partition,r.state='pending',''
                 FROM timed r {limits} WHERE {ready} {eligible}
                 ORDER BY 1 LIMIT 1"
            );
            tx.prepare_cached(&query)?
                .query_row(
                    params![topic, group, timestamp, through, partition],
                    read_choice,
                )
                .optional()?
        };
        if self.fair
            && let Some(choice) = &choice
        {
            tx.execute(
                "INSERT INTO work_service_turns(topic,name,scope,service,served)
                 VALUES(?1,?2,?3,?4,1+COALESCE((SELECT MAX(served) FROM work_service_turns
                                              WHERE topic=?1 AND name=?2 AND scope=?3),0))
                 ON CONFLICT(topic,name,scope,service) DO UPDATE SET served=excluded.served",
                params![topic, group, scope, choice.service],
            )?;
        }
        Ok(choice)
    }

    fn counters(
        &mut self,
        topic: &str,
        group: &str,
        service: String,
        partition: u32,
    ) -> &mut Counters {
        self.counters
            .entry((topic.into(), group.into()))
            .or_default()
            .entry((service, partition))
            .or_default()
    }

    pub fn note_expiration(&mut self, topic: &str, group: &str, service: String, partition: u32) {
        self.counters(topic, group, service, partition)
            .expired_lease_redeliveries += 1;
    }

    pub fn note_retry(&mut self, topic: &str, group: &str, service: String, partition: u32) {
        let second = self.started.elapsed().as_secs();
        let counters = self.counters(topic, group, service, partition);
        counters.retries += 1;
        while counters
            .retry_buckets
            .front()
            .is_some_and(|&(at, _)| second - at >= RETRY_WINDOW_SECONDS)
        {
            counters.retry_buckets.pop_front();
        }
        match counters.retry_buckets.back_mut() {
            Some((at, count)) if *at == second => *count += 1,
            _ => counters.retry_buckets.push_back((second, 1)),
        }
    }
}

fn read_choice(row: &rusqlite::Row<'_>) -> rusqlite::Result<ClaimChoice> {
    Ok(ClaimChoice {
        offset: row.get(0)?,
        generation: row.get(1)?,
        partition: row.get(2)?,
        expired: row.get(3)?,
        service: row.get(4)?,
    })
}

pub(crate) fn record_owner(db: &Connection, offset: i64) -> Result<(String, u32)> {
    Ok(db
        .prepare_cached(
            "SELECT COALESCE(route.owner_service,''),r.work_partition FROM records r
         LEFT JOIN task_routes route ON route.task=r.task WHERE r.offset=?",
        )?
        .query_row([offset], |row| Ok((row.get(0)?, row.get(1)?)))?)
}

#[derive(Serialize)]
pub(crate) struct WorkStats {
    pub queue_depth: u64,
    pub ready: u64,
    pub leased: u64,
    pub delayed: u64,
    pub waiting_input: u64,
    pub dead_lettered: u64,
    pub expired_leases: u64,
    pub oldest_ready_age_ms: Option<u64>,
    pub expired_lease_redeliveries_total: u64,
    pub retries_total: u64,
    pub retries_per_minute: u64,
}

impl Store {
    // Registration is discovery metadata only. In particular it must never
    // create a lease, skip a retained record, or advance a stream checkpoint.
    pub(crate) fn register_queue(&mut self, topic: &str, group: &str) -> Result<bool> {
        self.ensure_writable()?;
        identifier(topic)?;
        identifier(group)?;
        crate::lifecycle::check_group(&self.db, topic, group)?;
        if self.audit_only.contains(topic) {
            return Err(Problem::Invalid("audit-only topics have no work queues".into()).into());
        }
        Ok(self.db.execute(
            "INSERT INTO registered_queues(topic,name) VALUES(?,?) ON CONFLICT DO NOTHING",
            params![topic, group],
        )? == 1)
    }

    pub(crate) fn unregister_queue(&mut self, topic: &str, group: &str) -> Result<bool> {
        self.ensure_writable()?;
        identifier(topic)?;
        identifier(group)?;
        Ok(self.db.execute(
            "DELETE FROM registered_queues WHERE topic=? AND name=?",
            params![topic, group],
        )? == 1)
    }

    pub(crate) fn admit_service_publish(
        &self,
        task: &str,
        frame: &Frame,
    ) -> Result<Option<OwnedSemaphorePermit>> {
        if self.work.publish_limits.is_empty() {
            return Ok(None);
        }
        let owner: Option<String> = self
            .db
            .prepare_cached(
                "SELECT owner_service FROM task_routes WHERE task=? AND owner_service IS NOT NULL",
            )?
            .query_row([task], |row| row.get(0))
            .optional()?;
        let Some(limit) = owner
            .as_ref()
            .and_then(|owner| self.work.publish_limits.get(owner))
        else {
            return Ok(None);
        };
        if self.existing_event(frame)?.is_some() {
            return Ok(None);
        }
        Ok(Some(
            limit
                .clone()
                .try_acquire_owned()
                .map_err(|_| Problem::ServiceQuota)?,
        ))
    }

    pub fn work_stats(
        &self,
        topic: &str,
        group: &str,
        partition: Option<u32>,
        owner: Option<&str>,
    ) -> Result<WorkStats> {
        identifier(topic)?;
        identifier(group)?;
        if let Some(partition) = partition {
            self.validate_partition(partition)?;
        }
        if let Some(owner) = owner {
            identifier(owner)?;
        }
        crate::lifecycle::check_group(&self.db, topic, group)?;
        if self.audit_only.contains(topic) {
            return Err(Problem::Invalid("audit-only topics have no work queues".into()).into());
        }
        let through = leased_prefix(&self.db, topic, group, partition)?;
        let timestamp = now()?;
        let rows = work_rows(partition, true);
        let filter = partition_filter(partition);
        let query = format!(
            "WITH {rows}, remaining AS (
                 SELECT * FROM fresh
                 UNION ALL SELECT * FROM timed
                 UNION ALL SELECT r.offset,r.task,r.work_partition,l.generation,l.state,l.visible_at,l.deferred
                 FROM leases l INDEXED BY dead_leases CROSS JOIN records r ON r.offset=l.offset
                 WHERE l.topic=?1 AND l.name=?2 AND r.topic=?1 AND {filter} AND l.state='dead'
             )
             SELECT COUNT(*) FILTER (WHERE r.state IS NULL OR (r.state<>'dead' AND r.visible_at<=?3)),
                    COUNT(*) FILTER (WHERE r.state='pending' AND r.visible_at>?3),
                    COUNT(*) FILTER (WHERE r.state='retry' AND r.visible_at>?3),
                    COUNT(*) FILTER (WHERE r.state='dead'),
                    COUNT(*) FILTER (WHERE r.state='pending' AND r.visible_at<=?3),
                    MIN(r.offset) FILTER (WHERE r.state IS NULL OR (r.state<>'dead' AND r.visible_at<=?3)),
                    COUNT(*) FILTER (WHERE r.state='retry' AND r.visible_at>?3 AND r.deferred=1
                        AND r.offset>=COALESCE((SELECT first_offset FROM floors WHERE topic=?1),1))
             FROM remaining r LEFT JOIN task_routes route ON route.task=r.task
             WHERE (?6 IS NULL OR route.owner_service=?6)"
        );
        let (ready, leased, delayed, dead_lettered, expired_leases, oldest, waiting_input): (
            _,
            _,
            _,
            _,
            _,
            Option<i64>,
            _,
        ) = self.db.prepare_cached(&query)?.query_row(
            params![topic, group, timestamp, through, partition, owner],
            |r| {
                Ok((
                    r.get::<_, i64>(0)? as u64,
                    r.get::<_, i64>(1)? as u64,
                    r.get::<_, i64>(2)? as u64,
                    r.get::<_, i64>(3)? as u64,
                    r.get::<_, i64>(4)? as u64,
                    r.get(5)?,
                    r.get::<_, i64>(6)? as u64,
                ))
            },
        )?;
        let oldest_ready_age_ms = oldest
            .map(|offset| self.accepted_at(offset))
            .transpose()?
            .flatten()
            .map(|created| timestamp.saturating_sub(created).max(0) as u64);
        let mut stats = WorkStats {
            queue_depth: ready + leased + delayed,
            ready,
            leased,
            delayed,
            waiting_input,
            dead_lettered,
            expired_leases,
            oldest_ready_age_ms,
            expired_lease_redeliveries_total: 0,
            retries_total: 0,
            retries_per_minute: 0,
        };
        let second = self.work.started.elapsed().as_secs();
        if let Some(counters) = self.work.counters.get(&(topic.into(), group.into())) {
            for ((service, placed), counter) in counters {
                if partition.is_none_or(|p| p == *placed)
                    && owner.is_none_or(|name| name == service)
                {
                    stats.expired_lease_redeliveries_total += counter.expired_lease_redeliveries;
                    stats.retries_total += counter.retries;
                    stats.retries_per_minute += counter
                        .retry_buckets
                        .iter()
                        .filter(|&&(at, _)| second - at < RETRY_WINDOW_SECONDS)
                        .map(|&(_, count)| count)
                        .sum::<u64>();
                }
            }
        }
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Broker, publish};
    use serde_json::json;
    use std::time::Duration;

    fn work_fixture(path: &std::path::Path) -> Result<()> {
        use std::io::Write;
        let mut journal = std::io::BufWriter::new(std::fs::File::create(
            crate::journal::segment_path(path, 0),
        )?);
        for i in 1..=2048 {
            let body = serde_json::to_vec(&json!({
                "topic":"jobs","event":{"task_id":format!("T{i}"),"event_id":"queued"}
            }))?;
            journal.write_all(&u32::try_from(body.len())?.to_le_bytes())?;
            journal.write_all(&crc32fast::hash(&body).to_le_bytes())?;
            journal.write_all(&body)?;
        }
        journal.flush()?;
        Ok(())
    }

    #[test]
    fn queue_registration_survives_restart_and_excludes_audit_only_topics() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path())?;
        store.db.execute(
            "INSERT INTO retention_policies VALUES ('jobs',1000,2000,0,0)",
            [],
        )?;
        assert!(store.register_queue("jobs", "g")?);
        drop(store);
        let mut store = Store::open(dir.path())?;
        assert!(!store.register_queue("jobs", "g")?);
        let topics = std::collections::BTreeSet::from([String::from("jobs")]);
        assert!(store.enable_retirement(topics.clone()).is_err());
        assert!(store.unregister_queue("jobs", "g")?);
        assert!(!store.unregister_queue("jobs", "g")?);
        store.enable_retirement(topics)?;
        assert!(store.register_queue("jobs", "g").is_err());
        Ok(())
    }

    #[test]
    fn claims_and_stats_skip_leased_prefix_without_losing_older_deliveries() -> Result<()> {
        for mode in ["shared", "partitioned"] {
            let dir = tempfile::tempdir()?;
            work_fixture(dir.path())?;
            let mut store = Store::open_mode(dir.path(), Some(mode))?;
            store.db.execute_batch(
                "INSERT INTO leases(topic,name,offset,generation,visible_at,state)
                 SELECT topic,'workers',offset,1,0,'done' FROM records;
                 UPDATE leases SET state='pending' WHERE offset=1;
                 UPDATE leases SET state='retry',visible_at=9223372036854775807 WHERE offset=2;
                 UPDATE leases SET state='dead' WHERE offset=3;",
            )?;
            // First use discovers which prefix this older volume has already delivered.
            assert_eq!(leased_prefix(&store.db, "jobs", "workers", None)?, 2048);
            // Abort any statement that walks all 2,048 historical records. This
            // measures SQLite work directly, independent of host speed and fsync.
            store.db.progress_handler(10_000, Some(|| true))?;
            let stats = store.work_stats("jobs", "workers", None, None)?;
            assert_eq!(
                (
                    stats.ready,
                    stats.expired_leases,
                    stats.delayed,
                    stats.dead_lettered
                ),
                (1, 1, 1, 1)
            );
            let expired = store.claim("jobs", "workers", 60_000, None)?.unwrap();
            assert_eq!((expired.record.offset, expired.generation), (1, 2));
            assert!(store.claim("jobs", "workers", 60_000, None)?.is_none());
            store.redrive_dead_letter("jobs", "workers", 3, 1)?;
            let redriven = store.claim("jobs", "workers", 60_000, None)?.unwrap();
            assert_eq!((redriven.record.offset, redriven.generation), (3, 2));
            let next = store.append("jobs", json!({"task_id":"more","event_id":"added"}))?;
            let claimed = store.claim("jobs", "workers", 60_000, None)?.unwrap();
            assert_eq!(claimed.record.offset, next);
            // A new group should stop at the first record, even with a deep fresh queue.
            let other = store.claim("jobs", "other", 60_000, None)?.unwrap();
            assert_eq!(other.record.offset, 1);
            let stats = store.work_stats("jobs", "workers", None, None)?;
            assert_eq!(
                (
                    stats.ready,
                    stats.leased,
                    stats.delayed,
                    stats.dead_lettered
                ),
                (0, 3, 1, 0)
            );
        }
        Ok(())
    }

    #[test]
    fn lease_clock_starts_after_slow_selection() -> Result<()> {
        use std::sync::atomic::{AtomicI64, Ordering};
        let dir = tempfile::tempdir()?;
        work_fixture(dir.path())?;
        let mut store = Store::open(dir.path())?;
        // Fair selection enumerates the entire fresh backlog. Pause once
        // inside that query, longer than the requested lease duration.
        store.work.fair = true;
        let resumed = Arc::new(AtomicI64::new(0));
        let clock = resumed.clone();
        store.db.progress_handler(
            10_000,
            Some(move || {
                if clock.load(Ordering::Relaxed) == 0 {
                    std::thread::sleep(Duration::from_millis(20));
                    clock.store(now().unwrap(), Ordering::Relaxed);
                }
                false
            }),
        )?;
        let lease = store.claim("jobs", "workers", 10, None)?.unwrap();
        let resumed = resumed.load(Ordering::Relaxed);
        assert!(resumed > 0);
        assert!(lease.lease_until_ms >= resumed + 10);
        Ok(())
    }

    #[test]
    fn moved_unclaimed_record_can_precede_destination_prefix() -> Result<()> {
        for mode in ["shared", "partitioned"] {
            let dir = tempfile::tempdir()?;
            let mut store = Store::open_mode(dir.path(), Some(mode))?;
            let first = store.append("work", json!({"task_id":"a","event_id":"a"}))?;
            store.append("other", json!({"task_id":"a","event_id":"a"}))?;
            let last = store.append("work", json!({"task_id":"b","event_id":"b"}))?;
            store.ensure_partition(1)?;
            store.move_task("b", 0, 1)?;
            let lease = store.claim("work", "g", 60_000, Some(1))?.unwrap();
            assert_eq!(lease.record.offset, last);
            assert_eq!(leased_prefix(&store.db, "work", "g", Some(1))?, last);
            assert_eq!(store.work_stats("work", "g", None, None)?.ready, 1);
            store.move_task("a", 0, 1)?;
            assert_eq!(store.work_stats("work", "g", Some(1), None)?.ready, 1);
            assert!(store.claim("work", "g", 60_000, Some(0))?.is_none());
            let moved = store.claim("work", "g", 60_000, Some(1))?.unwrap();
            assert_eq!(moved.record.offset, first);
            store.settle("work", "g", first, moved.generation, "retry", 0)?;
            drop(store);
            let mut store = Store::open(dir.path())?;
            let retry = store.claim("work", "g", 60_000, None)?.unwrap();
            assert_eq!(retry.record.offset, first);
            assert!(retry.generation > moved.generation);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn service_publish_quota_bounds_waiters_and_allows_committed_retries() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path())?;
        let limit = Arc::new(Semaphore::new(1));
        store
            .work
            .publish_limits
            .insert("limited".into(), limit.clone());
        let journal = store.journal(0)?;
        let broker = Broker::new(store);
        let event = json!({"task_id":"first","event_id":"queued"});

        let writer = journal.lock().await;
        let first = tokio::spawn(publish(
            broker.clone(),
            "work".into(),
            event.clone(),
            None,
            Some("limited".into()),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while limit.available_permits() != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await?;
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            publish(
                broker.clone(),
                "another.work".into(),
                json!({"task_id":"second","event_id":"queued"}),
                None,
                Some("limited".into()),
            ),
        )
        .await?
        .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Problem>(),
            Some(Problem::ServiceQuota)
        ));
        drop(writer);
        let first = first.await??;
        assert_eq!(limit.available_permits(), 1);

        let _full = limit.try_acquire_owned()?;
        let retried = publish(broker, "work".into(), event, None, None).await?;
        assert_eq!(retried.offset, first.offset);
        Ok(())
    }
}
