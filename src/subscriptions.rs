use crate::{
    journal::Address,
    store::{Problem, Record, RecordLocation, Store, identifier},
    stream_members::StreamAccess,
    work::{leased_prefix, record_owner},
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

pub const DEFAULT_STREAM_BATCH_RECORDS: u32 = 32;
const MAX_STREAM_BATCH_RECORDS: u32 = 64;
pub const MAX_STREAM_BATCH_BYTES: usize = 2 * 1024 * 1024;

#[derive(Serialize)]
pub struct Claim {
    pub record: Record,
    pub generation: i64,
    pub lease_until_ms: i64,
    pub deferrals: u64,
    #[serde(skip_serializing_if = "crate::store::is_zero")]
    pub partition: u32,
}

#[derive(Serialize)]
pub struct DeadLetterSummary {
    pub offset: i64,
    pub task_id: String,
    pub event_id: String,
    pub generation: i64,
    #[serde(skip_serializing_if = "crate::store::is_zero")]
    pub partition: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize)]
pub struct DeadLetter {
    pub record: Record,
    pub generation: i64,
    #[serde(skip_serializing_if = "crate::store::is_zero")]
    pub partition: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize)]
pub(crate) struct StreamLag {
    pub checkpoint: i64,
    pub latest_offset: Option<i64>,
    pub lag: u64,
    pub retention_gap: bool,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkLease {
    pub topic: String,
    pub group: String,
    pub offset: i64,
    pub generation: i64,
}

impl WorkLease {
    pub fn validate_completion(&self, db: &Connection, task: &str) -> Result<()> {
        valid_group(&self.topic, &self.group)?;
        let active: bool = db.query_row(
            "SELECT EXISTS (
                SELECT 1 FROM leases l JOIN records r ON r.offset=l.offset AND r.topic=l.topic
                WHERE l.topic=? AND l.name=? AND l.offset=? AND l.generation=?
                  AND l.state='pending' AND l.visible_at>? AND r.task=?
            )",
            params![
                self.topic,
                self.group,
                self.offset,
                self.generation,
                now()?,
                task
            ],
            |row| row.get(0),
        )?;
        if !active {
            return Err(Problem::StaleLease("no active matching lease for this task").into());
        }
        Ok(())
    }

    pub fn apply_completion(&self, tx: &Transaction<'_>) -> Result<()> {
        // Admission checked the deadline before journaling. Recovery may run long after it.
        // The journal also carries enough information to rebuild this particular settlement.
        let changed = tx.execute(
            "INSERT INTO leases(topic,name,offset,generation,visible_at,state)
             VALUES(?,?,?,?,0,'done') ON CONFLICT(topic,name,offset) DO UPDATE
             SET state='done',visible_at=0,wake_after=NULL
             WHERE leases.generation=excluded.generation AND leases.state='pending'",
            params![self.topic, self.group, self.offset, self.generation],
        )?;
        anyhow::ensure!(
            changed == 1,
            "journal completion conflicts with stored lease"
        );
        Ok(())
    }
}

pub(crate) fn now() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

fn valid_group(topic: &str, group: &str) -> Result<()> {
    identifier(topic)?;
    identifier(group)
}

pub(crate) fn validate_batch_count(count: u32) -> Result<()> {
    if !(1..=MAX_STREAM_BATCH_RECORDS).contains(&count) {
        return Err(Problem::Invalid(format!(
            "batch count must be between 1 and {MAX_STREAM_BATCH_RECORDS}"
        ))
        .into());
    }
    Ok(())
}

impl Store {
    pub(crate) fn global_checkpoint(&self, topic: &str, group: &str) -> Result<Option<i64>> {
        Ok(self
            .db
            .query_row(
                "SELECT offset FROM cursors WHERE topic=? AND name=?",
                params![topic, group],
                |r| r.get(0),
            )
            .optional()?)
    }

    fn init_global_checkpoint(&self, topic: &str, group: &str, floor: i64) -> Result<i64> {
        if let Some(offset) = self.global_checkpoint(topic, group)? {
            return Ok(offset);
        }
        self.db.execute(
            "INSERT INTO cursors VALUES(?,?,?)",
            params![topic, group, floor - 1],
        )?;
        Ok(floor - 1)
    }

    fn group_next_offset(&self, topic: &str, group: &str) -> Result<Option<i64>> {
        valid_group(topic, group)?;
        let floor = self.floor(topic)?;
        let next_after = self.init_global_checkpoint(topic, group, floor)?;
        let candidate: Option<i64> = self.db.query_row(
            "SELECT MIN(offset) FROM records WHERE topic=? AND offset>?",
            params![topic, next_after],
            |r| r.get(0),
        )?;
        if candidate.is_some_and(|v| v < floor) {
            return Err(Problem::Conflict(format!(
                "subscription fell behind retention; earliest allowed offset {floor}"
            ))
            .into());
        }
        Ok(candidate)
    }

    fn global_next(&self, topic: &str, group: &str) -> Result<Option<Record>> {
        self.group_next_offset(topic, group)?
            .map(|o| self.read(o))
            .transpose()
    }

    fn global_commit(&self, topic: &str, group: &str, offset: i64) -> Result<()> {
        valid_group(topic, group)?;
        if self.global_checkpoint(topic, group)? == Some(offset) {
            return Ok(());
        }
        if self.group_next_offset(topic, group)? != Some(offset) {
            return Err(
                Problem::Conflict("commit must be the next record in this topic".into()).into(),
            );
        }
        self.save_global_checkpoint(topic, group, offset)
    }

    fn save_global_checkpoint(&self, topic: &str, group: &str, offset: i64) -> Result<()> {
        self.db.execute(
            "INSERT INTO cursors VALUES(?,?,?) ON CONFLICT(topic,name)
             DO UPDATE SET offset=excluded.offset",
            params![topic, group, offset],
        )?;
        Ok(())
    }

    fn partition_checkpoint(
        &self,
        topic: &str,
        group: &str,
        partition: u32,
    ) -> Result<Option<i64>> {
        Ok(self
            .db
            .query_row(
                "SELECT offset FROM partition_cursors WHERE topic=? AND name=? AND partition=?",
                params![topic, group, partition],
                |row| row.get(0),
            )
            .optional()?)
    }

    fn stream_baseline(
        &self,
        topic: &str,
        group: &str,
        partition: Option<u32>,
    ) -> Result<(Option<i64>, bool)> {
        valid_group(topic, group)?;
        let baseline = self
            .db
            .query_row(
                "SELECT initial_offset FROM partitioned_groups WHERE topic=? AND name=?",
                params![topic, group],
                |row| row.get(0),
            )
            .optional()?;
        let Some(partition) = partition else {
            if baseline.is_some() {
                return Err(Problem::Conflict(
                    "stream group uses partition-scoped checkpoints".into(),
                )
                .into());
            }
            return Ok((None, false));
        };
        self.validate_partition(partition)?;
        if let Some(baseline) = baseline {
            return Ok((Some(baseline), true));
        }
        let global = self.global_checkpoint(topic, group)?;
        Ok((Some(global.unwrap_or(self.floor(topic)? - 1)), false))
    }

    pub fn stream_lag(
        &self,
        topic: &str,
        group: &str,
        partition: Option<u32>,
    ) -> Result<StreamLag> {
        let (baseline, _) = self.stream_baseline(topic, group, partition)?;
        let floor = self.floor(topic)?;
        let checkpoint = match partition {
            Some(partition) => self
                .partition_checkpoint(topic, group, partition)?
                .or(baseline),
            None => self.global_checkpoint(topic, group)?,
        }
        .unwrap_or(floor - 1);
        let filter = if partition.is_some() {
            "partition=?4"
        } else {
            "?4 IS NULL"
        };
        let query = format!(
            "SELECT (SELECT COUNT(*) FROM records WHERE topic=?1 AND {filter} AND offset>MAX(?2,?3-1)),
                    (SELECT MAX(offset) FROM records WHERE topic=?1 AND {filter} AND offset>=?3),
                    EXISTS(SELECT 1 FROM records WHERE topic=?1 AND {filter} AND offset>?2 AND offset<?3)"
        );
        Ok(self.db.prepare_cached(&query)?.query_row(
            params![topic, checkpoint, floor, partition],
            |r| {
                Ok(StreamLag {
                    checkpoint,
                    lag: r.get::<_, i64>(0)? as u64,
                    latest_offset: r.get(1)?,
                    retention_gap: r.get(2)?,
                })
            },
        )?)
    }

    fn partition_next_offset(
        &self,
        topic: &str,
        group: &str,
        partition: u32,
        baseline: i64,
    ) -> Result<Option<i64>> {
        let after = self
            .partition_checkpoint(topic, group, partition)?
            .unwrap_or(baseline);
        let candidate: Option<i64> = self.db.query_row(
            "SELECT MIN(offset) FROM records WHERE partition=? AND topic=? AND offset>?",
            params![partition, topic, after],
            |row| row.get(0),
        )?;
        let Some(offset) = candidate else {
            return Ok(None);
        };
        let floor = self.floor(topic)?;
        if offset < floor {
            return Err(Problem::Conflict(format!(
                "subscription fell behind retention; earliest allowed offset {floor}"
            ))
            .into());
        }

        Ok(self
            .partition_record_ready(topic, group, partition, baseline, offset)?
            .then_some(offset))
    }

    fn partition_record_ready(
        &self,
        topic: &str,
        group: &str,
        partition: u32,
        baseline: i64,
        offset: i64,
    ) -> Result<bool> {
        // A moved task's old stream records stay on the source partition. Hold the
        // destination read until this group has processed the previous record.
        let predecessor: Option<(u32, i64)> = self
            .db
            .query_row(
                "SELECT previous.partition,previous.offset
             FROM records AS current JOIN records AS previous ON previous.topic=current.topic
                 AND previous.task=current.task AND previous.offset<current.offset
             WHERE current.offset=? ORDER BY previous.offset DESC LIMIT 1",
                [offset],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((source, previous)) = predecessor
            && source != partition
            && self
                .partition_checkpoint(topic, group, source)?
                .unwrap_or(baseline)
                < previous
        {
            return Ok(false);
        }
        Ok(true)
    }

    pub fn group_next(
        &self,
        topic: &str,
        group: &str,
        access: impl Into<StreamAccess>,
    ) -> Result<Option<Record>> {
        let access = access.into();
        self.check_stream_access(topic, group, access)?;
        let partition = access.partition;
        let (baseline, initialized) = self.stream_baseline(topic, group, partition)?;
        let (Some(partition), Some(baseline)) = (partition, baseline) else {
            return self.global_next(topic, group);
        };
        if !initialized {
            self.db.execute(
                "INSERT INTO partitioned_groups VALUES(?,?,?)",
                params![topic, group, baseline],
            )?;
        }
        self.partition_next_offset(topic, group, partition, baseline)?
            .map(|offset| self.read(offset))
            .transpose()
    }

    pub fn commit(
        &mut self,
        topic: &str,
        group: &str,
        offset: i64,
        access: impl Into<StreamAccess>,
    ) -> Result<()> {
        let access = access.into();
        self.check_stream_access(topic, group, access)?;
        let partition = access.partition;
        let (baseline, initialized) = self.stream_baseline(topic, group, partition)?;
        let (Some(partition), Some(baseline)) = (partition, baseline) else {
            return self.global_commit(topic, group, offset);
        };
        if self.partition_checkpoint(topic, group, partition)? == Some(offset) {
            return Ok(());
        }
        if self.partition_next_offset(topic, group, partition, baseline)? != Some(offset) {
            return Err(Problem::Conflict(
                "commit must be the next record in this partition".into(),
            )
            .into());
        }
        self.save_partition_checkpoint(
            topic,
            group,
            partition,
            offset,
            (!initialized).then_some(baseline),
        )
    }

    fn save_partition_checkpoint(
        &mut self,
        topic: &str,
        group: &str,
        partition: u32,
        offset: i64,
        initial_baseline: Option<i64>,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        if let Some(baseline) = initial_baseline {
            tx.execute(
                "INSERT INTO partitioned_groups VALUES(?,?,?)",
                params![topic, group, baseline],
            )?;
        }
        tx.execute(
            "INSERT INTO partition_cursors VALUES(?,?,?,?)
             ON CONFLICT(topic,name,partition) DO UPDATE SET offset=excluded.offset",
            params![topic, group, partition, offset],
        )?;
        tx.commit()?;
        Ok(())
    }

    fn batch_locations(
        &self,
        topic: &str,
        scope: Option<(&str, u32, i64)>,
        after: i64,
        limit: u32,
    ) -> Result<Vec<RecordLocation>> {
        let floor = self.floor(topic)?;
        let sql = if scope.is_some() {
            "SELECT offset, len, partition, segment, pos
             FROM records WHERE topic=?1 AND offset>?2 AND partition=?4
             ORDER BY offset LIMIT ?3"
        } else {
            "SELECT offset, len, partition, segment, pos
             FROM records WHERE topic=?1 AND offset>?2 ORDER BY offset LIMIT ?3"
        };
        let mut stmt = self.db.prepare(sql)?;
        let mut rows = match scope {
            Some((_, partition, _)) => stmt.query(params![topic, after, limit, partition])?,
            None => stmt.query(params![topic, after, limit])?,
        };
        let mut locations = Vec::new();
        let mut remaining = MAX_STREAM_BATCH_BYTES;
        while let Some(row) = rows.next()? {
            let offset: i64 = row.get(0)?;
            if offset < floor {
                return Err(Problem::Conflict(format!(
                    "subscription fell behind retention; earliest allowed offset {floor}"
                ))
                .into());
            }
            if let Some((group, partition, baseline)) = scope
                && !self.partition_record_ready(topic, group, partition, baseline, offset)?
            {
                break;
            }
            let frame_bytes = usize::try_from(row.get::<_, i64>(1)?)?;
            let Some(left) = remaining.checked_sub(frame_bytes) else {
                break;
            };
            remaining = left;
            locations.push(RecordLocation {
                offset,
                partition: row.get(2)?,
                address: Address {
                    segment: u64::try_from(row.get::<_, i64>(3)?)?,
                    pos: u64::try_from(row.get::<_, i64>(4)?)?,
                    len: frame_bytes,
                },
            });
        }
        Ok(locations)
    }

    pub fn next_batch(
        &self,
        topic: &str,
        group: &str,
        access: impl Into<StreamAccess>,
        limit: u32,
    ) -> Result<(i64, Vec<Record>)> {
        validate_batch_count(limit)?;
        let access = access.into();
        self.check_stream_access(topic, group, access)?;
        let partition = access.partition;
        let (baseline, initialized) = self.stream_baseline(topic, group, partition)?;
        let scope = partition
            .zip(baseline)
            .map(|(partition, baseline)| (group, partition, baseline));
        let after = match scope {
            Some((_, partition, baseline)) => {
                if !initialized {
                    self.db.execute(
                        "INSERT INTO partitioned_groups VALUES(?,?,?)",
                        params![topic, group, baseline],
                    )?;
                }
                self.partition_checkpoint(topic, group, partition)?
                    .unwrap_or(baseline)
            }
            None => self.init_global_checkpoint(topic, group, self.floor(topic)?)?,
        };
        let locations = self.batch_locations(topic, scope, after, limit)?;
        let records = self.read_indexed_page(locations)?;
        Ok((after, records))
    }

    pub fn read_after_batch(
        &self,
        topic: &str,
        after: Option<i64>,
        limit: u32,
    ) -> Result<(i64, Vec<Record>)> {
        identifier(topic)?;
        validate_batch_count(limit)?;
        let floor = self.floor(topic)?;
        let after = after.unwrap_or(floor - 1);
        if after < 0 {
            return Err(Problem::Invalid("after must be a nonnegative offset".into()).into());
        }
        if after < floor - 1 {
            return Err(Problem::Conflict(format!(
                "replay offset fell behind retention; earliest allowed record offset {floor}"
            ))
            .into());
        }
        let records = self.read_indexed_page(self.batch_locations(topic, None, after, limit)?)?;
        Ok((after, records))
    }

    pub fn commit_batch(
        &mut self,
        topic: &str,
        group: &str,
        access: impl Into<StreamAccess>,
        after: i64,
        through: i64,
        count: u32,
    ) -> Result<()> {
        validate_batch_count(count)?;
        if after < 0 || through <= after {
            return Err(Problem::Invalid(
                "through must be greater than a nonnegative checkpoint".into(),
            )
            .into());
        }
        let access = access.into();
        self.check_stream_access(topic, group, access)?;
        let partition = access.partition;
        let (baseline, initialized) = self.stream_baseline(topic, group, partition)?;
        let scope = partition
            .zip(baseline)
            .map(|(partition, baseline)| (group, partition, baseline));
        let saved = match scope {
            Some((_, partition, baseline)) if initialized => Some(
                self.partition_checkpoint(topic, group, partition)?
                    .unwrap_or(baseline),
            ),
            Some(_) => None,
            None => self.global_checkpoint(topic, group)?,
        };
        if saved == Some(through) {
            return Ok(());
        }
        if saved != Some(after) {
            return Err(Problem::Conflict("stream checkpoint changed since fetch".into()).into());
        }
        let locations = self.batch_locations(topic, scope, after, count)?;
        if locations.len() != count as usize
            || locations.last().map(|record| record.offset) != Some(through)
        {
            return Err(
                Problem::Conflict("commit must cover the next consecutive records".into()).into(),
            );
        }
        match partition {
            Some(partition) => {
                self.save_partition_checkpoint(topic, group, partition, through, None)
            }
            None => self.save_global_checkpoint(topic, group, through),
        }
    }

    pub fn claim(
        &mut self,
        topic: &str,
        group: &str,
        lease_ms: i64,
        partition: Option<u32>,
    ) -> Result<Option<Claim>> {
        self.ensure_writable()?;
        valid_group(topic, group)?;
        crate::lifecycle::check_group(&self.db, topic, group)?;
        if self.audit_only.contains(topic) {
            return Err(Problem::Invalid("audit-only topics cannot be claimed".into()).into());
        }
        if !(1..=3_600_000).contains(&lease_ms) {
            return Err(Problem::Invalid("lease_ms must be 1..3600000".into()).into());
        }
        if let Some(partition) = partition {
            self.validate_partition(partition)?;
        }
        self.admit_disk_write(0, false)?;
        let profile = self.profiles.queue(topic, group);
        if let Some(p) = profile
            && p.full(&self.db, topic, now()?)?
        {
            return Ok(None);
        }
        let through = leased_prefix(&self.db, topic, group, partition)?;
        // Borrow the connection immutably so the record can be read through
        // the same transaction before committing the lease and fairness turn.
        let tx = self.db.unchecked_transaction()?;
        let Some(choice) = self
            .work
            .choose(&tx, topic, group, now()?, partition, through)?
        else {
            return Ok(None);
        };
        let offset = choice.offset;
        let generation = choice.generation;
        let partition = choice.partition;
        let expired = choice
            .expired
            .then(|| record_owner(&tx, offset))
            .transpose()?;
        let record = self.read(offset)?;
        let wake_after = self.work.wake_boundary(&tx, topic)?;
        let until = now()? + lease_ms;
        let deferrals: i64 = tx.query_row(
            "INSERT INTO leases(topic,name,offset,generation,visible_at,state,wake_after)
             VALUES(?,?,?,?,?,'pending',?) ON CONFLICT(topic,name,offset) DO UPDATE
             SET generation=excluded.generation,visible_at=excluded.visible_at,state='pending',
                 wake_after=excluded.wake_after,deferred=0
             RETURNING deferrals",
            params![topic, group, offset, generation, until, wake_after],
            |row| row.get(0),
        )?;
        if let Some(p) = profile {
            p.claimed(&tx, topic, offset, now()?)?;
        }
        let deferrals = u64::try_from(deferrals)?;
        tx.commit()?;
        if let Some((service, placed)) = expired {
            self.work.note_expiration(topic, group, service, placed);
        }
        Ok(Some(Claim {
            record,
            generation,
            lease_until_ms: until,
            deferrals,
            partition,
        }))
    }

    #[cfg(test)]
    pub fn settle(
        &mut self,
        topic: &str,
        group: &str,
        offset: i64,
        generation: i64,
        action: &str,
        delay_ms: i64,
    ) -> Result<()> {
        self.apply_settlement(
            topic,
            group,
            &crate::Settlement {
                offset,
                generation,
                action: action.into(),
                delay_ms,
                reason: None,
            },
        )
    }

    pub(crate) fn apply_settlement(
        &mut self,
        topic: &str,
        group: &str,
        request: &crate::Settlement,
    ) -> Result<()> {
        self.settle_with(topic, group, request, |_| Ok(()))
    }

    pub(crate) fn settle_with(
        &mut self,
        topic: &str,
        group: &str,
        request: &crate::Settlement,
        before_commit: impl FnOnce(&Transaction<'_>) -> Result<()>,
    ) -> Result<()> {
        let action = request.action.as_str();
        let (offset, generation, delay_ms) = (request.offset, request.generation, request.delay_ms);
        let reason = request.reason.as_deref();
        if reason.is_some_and(|text| {
            action != "dead-letter" || text.trim().is_empty() || text.len() > 1024
        }) {
            return Err(Problem::Invalid(
                "reason requires dead-letter and 1..1024 bytes of nonblank text".into(),
            )
            .into());
        }
        self.ensure_writable()?;
        valid_group(topic, group)?;
        let min_delay = i64::from(matches!(action, "renew" | "defer"));
        if !(min_delay..=3_600_000).contains(&delay_ms) {
            return Err(Problem::Invalid(format!("delay_ms must be {min_delay}..3600000")).into());
        }
        let target = match action {
            "ack" => "done",
            "dead-letter" => "dead",
            "retry" | "defer" => "retry",
            "renew" => "pending",
            _ => {
                return Err(Problem::Invalid(
                    "expected ack, dead-letter, retry, defer, or renew".into(),
                )
                .into());
            }
        };
        let now = now()?;
        // Retry and defer fence the current generation immediately. Only a voluntary
        // deferral is discounted from the worker's generation-based retry budget.
        let watch = action == "defer" && self.work.watches_controls(topic);
        let tx = self.db.transaction()?;
        let changed = tx.execute(
            "UPDATE leases SET state=?1,visible_at=?2,generation=generation+?3,
                 deferrals=deferrals+?4,deferred=?4,wake_after=CASE WHEN ?5 THEN wake_after END
             WHERE topic=? AND name=? AND offset=? AND generation=? AND visible_at>? AND state='pending'
               AND NOT EXISTS(SELECT 1 FROM appending WHERE work_offset=? AND (progress=0 OR NOT ?))",
            params![target, now + delay_ms, target == "retry", action == "defer",
                    watch || action == "renew", topic, group, offset, generation, now, offset, action == "renew"],
        )?;
        if changed == 0 {
            return Err(Problem::StaleLease("lease expired, settled or superseded").into());
        }
        if watch {
            crate::work::catch_up_deferred(&tx, Some((topic, group, offset)))?;
        }
        if let Some(text) = reason {
            tx.execute("INSERT INTO dead_letter_reasons(offset,name,generation,reason) VALUES(?,?,?,?)
                ON CONFLICT(offset,name) DO UPDATE SET generation=excluded.generation,reason=excluded.reason",
                params![offset,group,generation,text])?;
        }
        before_commit(&tx)?;
        // Close the race with a provider hint during submission or polling.
        if action == "defer"
            && let Some(profile) = self.profiles.queue(topic, group)
            && profile.webhook_secret.is_some()
        {
            profile.wake_deferred(&tx, offset)?;
        }
        tx.commit()?;
        if self.work.lease_limits {
            self.claim_waiters.wake_all();
        } else if matches!(action, "retry" | "defer" | "renew")
            || self.profiles.queue(topic, group).is_some()
        {
            self.claim_waiters.wake(topic);
        }
        if action == "retry" {
            let (owner, partition) = record_owner(&self.db, offset)?;
            self.work.note_retry(topic, group, owner, partition);
        }
        Ok(())
    }

    pub fn list_dead_letters(
        &self,
        topic: &str,
        group: &str,
        after: i64,
        limit: u32,
    ) -> Result<Vec<DeadLetterSummary>> {
        valid_group(topic, group)?;
        validate_batch_count(limit)?;
        if after < 0 {
            return Err(Problem::Invalid("after must be nonnegative".into()).into());
        }
        let mut statement = self.db.prepare_cached(
            "SELECT l.offset,r.task,r.event_id,l.generation,r.work_partition,d.reason
             FROM leases l JOIN records r ON r.offset=l.offset AND r.topic=l.topic
             LEFT JOIN dead_letter_reasons d ON d.offset=l.offset AND d.name=l.name AND d.generation=l.generation
             WHERE l.topic=? AND l.name=? AND l.offset>? AND l.state='dead'
             ORDER BY l.offset LIMIT ?",
        )?;
        let entries = statement
            .query_map(params![topic, group, after, limit], |row| {
                Ok(DeadLetterSummary {
                    offset: row.get(0)?,
                    task_id: row.get(1)?,
                    event_id: row.get(2)?,
                    generation: row.get(3)?,
                    partition: row.get(4)?,
                    reason: row.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(entries)
    }

    pub fn dead_letter(&self, topic: &str, group: &str, offset: i64) -> Result<DeadLetter> {
        valid_group(topic, group)?;
        if offset <= 0 {
            return Err(Problem::Invalid("offset must be positive".into()).into());
        }
        let (generation, partition, reason) = self
            .db
            .prepare_cached(
                "SELECT l.generation,r.work_partition,d.reason
                 FROM leases l JOIN records r ON r.offset=l.offset AND r.topic=l.topic
                 LEFT JOIN dead_letter_reasons d ON d.offset=l.offset AND d.name=l.name AND d.generation=l.generation
                 WHERE l.topic=? AND l.name=? AND l.offset=? AND l.state='dead'",
            )?
            .query_row(params![topic, group, offset], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .optional()?
            .ok_or(Problem::Missing)?;
        Ok(DeadLetter {
            record: self.read(offset)?,
            generation,
            partition,
            reason,
        })
    }

    pub fn redrive_dead_letter(
        &mut self,
        topic: &str,
        group: &str,
        offset: i64,
        generation: i64,
    ) -> Result<()> {
        self.ensure_writable()?;
        valid_group(topic, group)?;
        if offset <= 0 || generation <= 0 {
            return Err(Problem::Invalid("offset and generation must be positive".into()).into());
        }
        let tx = self.db.transaction()?;
        let receipt = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM dead_letter_redrives
                           WHERE topic=? AND name=? AND offset=? AND generation=?)",
            params![topic, group, offset, generation],
            |row| row.get::<_, bool>(0),
        )?;
        if receipt {
            return Ok(());
        }
        let changed = tx.execute(
            "UPDATE leases SET state='retry',visible_at=0,deferrals=0,deferred=0
             WHERE topic=? AND name=? AND offset=? AND generation=? AND state='dead'",
            params![topic, group, offset, generation],
        )?;
        if changed == 0 {
            return Err(Problem::Conflict("no dead letter matches this generation".into()).into());
        }
        tx.execute(
            "DELETE FROM dead_letter_reasons WHERE offset=? AND name=? AND generation=?",
            params![offset, group, generation],
        )?;
        // Commit the receipt with the requeue so a retry cannot reopen a later dead letter.
        tx.execute(
            "INSERT INTO dead_letter_redrives(topic,name,offset,generation) VALUES(?,?,?,?)",
            params![topic, group, offset, generation],
        )?;
        tx.commit()?;
        self.claim_waiters.wake(topic);
        Ok(())
    }
}
