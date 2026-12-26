use crate::{
    ApiError, Broker, Frame, Parts, Problem, Store, WorkLease, identifier, store::terminal_status,
    with_idle_task, with_store,
};
use anyhow::Result;
use axum::{
    Json,
    extract::{Path, State},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

pub(crate) fn init(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS feedback_seals (
            task TEXT NOT NULL, task_topic TEXT NOT NULL, work_group TEXT NOT NULL,
            work_offset INTEGER NOT NULL, status_topic TEXT NOT NULL, control_topic TEXT NOT NULL,
            feedback_id TEXT, finalization_id TEXT NOT NULL, PRIMARY KEY(task,task_topic)
         ) WITHOUT ROWID;",
    )?;
    Ok(())
}

#[derive(Deserialize)]
pub(crate) struct SealRequest {
    pub offset: i64,
    pub generation: i64,
    pub status_topic: String,
    pub control_topic: String,
    pub after: Option<String>,
}

#[derive(Serialize)]
pub(crate) struct FeedbackSeal {
    pub finalization_id: String,
}

pub(crate) async fn seal_http(
    State(broker): State<Broker>,
    Path((topic, group)): Parts,
    Json(request): Json<SealRequest>,
) -> Result<Json<FeedbackSeal>, ApiError> {
    Ok(Json(seal(broker, topic, group, request).await?))
}

pub(crate) async fn seal(
    broker: Broker,
    topic: String,
    group: String,
    request: SealRequest,
) -> Result<FeedbackSeal> {
    identifier(&topic)?;
    identifier(&group)?;
    identifier(&request.status_topic)?;
    identifier(&request.control_topic)?;
    if let Some(after) = request.after.as_deref() {
        identifier(after)?;
    }
    if topic == request.status_topic
        || topic == request.control_topic
        || request.status_topic == request.control_topic
    {
        return Err(Problem::Invalid("feedback requires three distinct topics".into()).into());
    }
    let lease = WorkLease {
        topic,
        group,
        offset: request.offset,
        generation: request.generation,
    };
    broker
        .blocking(false, move |broker| {
            let task: String = with_store(&broker.store, |store| {
                store.ensure_writable()?;
                store
                    .db
                    .query_row(
                        "SELECT task FROM records WHERE topic=? AND offset=?",
                        params![lease.topic, lease.offset],
                        |row| row.get(0),
                    )
                    .optional()?
                    .ok_or_else(stale_lease)
            })?;
            loop {
                let journal = with_store(&broker.store, |store| {
                    if store.split.is_some() {
                        return Ok::<_, anyhow::Error>(None);
                    }
                    let partition = store.task_partition(&task)?;
                    Ok(Some((partition, store.journal(partition)?)))
                })?;
                // Shared mode holds the partition's writer lock through publication.
                // In split mode, wait for this task's in-flight append under the store lock.
                let result = match journal {
                    None => with_idle_task(&broker.store, &task, |store| {
                        store.seal_feedback(&task, &lease, &request)
                    })?,
                    Some((partition, journal)) => {
                        let _writer = journal.blocking_lock();
                        let result = with_store(&broker.store, |store| {
                            if store.task_partition(&task)? != partition {
                                return Ok::<_, anyhow::Error>(None);
                            }
                            store.seal_feedback(&task, &lease, &request).map(Some)
                        })?;
                        let Some(result) = result else { continue };
                        result
                    }
                };
                return Ok(result);
            }
        })
        .await
}

fn stale_lease() -> anyhow::Error {
    Problem::StaleLease("no active matching lease for this task").into()
}

struct Seal {
    task_topic: String,
    work_group: String,
    work_offset: i64,
    status_topic: String,
    control_topic: String,
    feedback_id: Option<String>,
    finalization_id: String,
}

impl Seal {
    fn matches_lease(&self, lease: &WorkLease) -> bool {
        self.task_topic == lease.topic
            && self.work_group == lease.group
            && self.work_offset == lease.offset
    }

    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            task_topic: row.get(0)?,
            work_group: row.get(1)?,
            work_offset: row.get(2)?,
            status_topic: row.get(3)?,
            control_topic: row.get(4)?,
            feedback_id: row.get(5)?,
            finalization_id: row.get(6)?,
        })
    }
}

impl Store {
    fn seal_feedback(
        &mut self,
        task: &str,
        lease: &WorkLease,
        request: &SealRequest,
    ) -> Result<FeedbackSeal> {
        self.ensure_writable()?;
        lease.validate_completion(&self.db, task)?;
        // Recovering from a retained suffix could omit previously accepted
        // updates even when the caller has its last ID. Fail closed on a gap.
        let floor = self.floor(&request.control_topic)?;
        let truncated: bool = self
            .db
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM records WHERE topic=? AND task=? AND offset<?)",
            )?
            .query_row(params![request.control_topic, task, floor], |row| {
                row.get(0)
            })?;
        if truncated {
            return Err(self.gap(&request.control_topic, task, floor)?.into());
        }
        if let Some(saved) = self.db.query_row(
            "SELECT task_topic,work_group,work_offset,status_topic,control_topic,feedback_id,finalization_id
             FROM feedback_seals WHERE task=? AND task_topic=?",
            params![task, lease.topic], Seal::from_row,
        ).optional()? {
            if !saved.matches_lease(lease)
                || saved.status_topic != request.status_topic
                || saved.control_topic != request.control_topic
            {
                return Err(Problem::Conflict("feedback is already sealed for a different work binding".into()).into());
            }
            if saved.feedback_id != request.after {
                return Err(Problem::FeedbackPending.into());
            }
            return Ok(FeedbackSeal { finalization_id: saved.finalization_id });
        }
        let tail: Option<String> = self.db.prepare_cached(
            "SELECT event_id FROM records WHERE topic=? AND task=? ORDER BY offset DESC LIMIT 1",
        )?.query_row(params![request.control_topic, task], |row| row.get(0)).optional()?;
        if tail != request.after {
            return Err(Problem::FeedbackPending.into());
        }
        match self.latest(&request.status_topic, task) {
            Ok(record) if terminal_status(&record.event) => {
                return Err(Problem::Conflict("task is already terminal".into()).into());
            }
            Ok(_) => {}
            Err(error) if matches!(error.downcast_ref::<Problem>(), Some(Problem::Missing)) => {}
            Err(error) => return Err(error),
        }
        // The coordinator uses FULL synchronous commits, like lease settlement.
        let transaction = self.db.transaction()?;
        let finalization_id = transaction.query_row(
            "INSERT INTO feedback_seals VALUES(?,?,?,?,?,?,?,lower(hex(randomblob(16)))) RETURNING finalization_id",
            params![task, lease.topic, lease.group, lease.offset, request.status_topic, request.control_topic, tail],
            |row| row.get(0),
        )?;
        transaction.commit()?;
        Ok(FeedbackSeal { finalization_id })
    }

    pub(crate) fn check_feedback_admission(
        &self,
        task: &str,
        task_topic: &str,
        frame: &Frame,
    ) -> Result<()> {
        let sealed: bool = self
            .db
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM feedback_seals WHERE task=? AND task_topic=?)",
            )?
            .query_row(params![task, task_topic], |row| row.get(0))?;
        if sealed && self.existing_event(frame)?.is_none() {
            return Err(
                Problem::Conflict("task feedback is closed for finalization".into()).into(),
            );
        }
        Ok(())
    }

    pub(crate) fn check_feedback_write(
        &self,
        task: &str,
        frame: &Frame,
        duplicate: bool,
    ) -> Result<()> {
        let completion = frame.completion.as_ref();
        let token = frame.finalization_id.as_deref();
        let terminal = terminal_status(&frame.event);
        let success = frame.event["status"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("completed"));
        let mut statement = self.db.prepare_cached(
            "SELECT task_topic,work_group,work_offset,status_topic,control_topic,feedback_id,finalization_id
             FROM feedback_seals WHERE task=? AND (control_topic=?2 OR status_topic=?2 OR task_topic=?3)",
        )?;
        let seals = statement.query_map(
            params![task, frame.topic, completion.map(|lease| &lease.topic)],
            Seal::from_row,
        )?;
        let mut matched = false;
        for seal in seals {
            let seal = seal?;
            if seal.control_topic == frame.topic && !duplicate {
                return Err(
                    Problem::Conflict("task feedback is closed for finalization".into()).into(),
                );
            }
            if !(terminal && seal.status_topic == frame.topic
                || completion.is_some_and(|lease| lease.topic == seal.task_topic))
            {
                continue;
            }
            if seal.status_topic != frame.topic
                || !completion.is_some_and(|lease| seal.matches_lease(lease))
            {
                return Err(Problem::Conflict(
                    "terminal status requires the sealed work binding".into(),
                )
                .into());
            }
            if (success || token.is_some()) && token != Some(seal.finalization_id.as_str()) {
                return Err(Problem::Conflict(
                    "terminal status requires the task's finalization ID".into(),
                )
                .into());
            }
            matched = true;
        }
        if token.is_some() && !matched {
            return Err(Problem::Conflict("no matching feedback seal for this task".into()).into());
        }
        Ok(())
    }
}
