//! Reserve the right to attempt an external effect once. The worker still
//! authorizes the operation and reconciles unknown outcomes with the provider.
use super::{Store, Transition};
use crate::{Problem, packing, store::terminal_status, subscriptions::now};
use anyhow::Result;
use rusqlite::params;
use serde::Deserialize;

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Effect {
    version: String,
    operation_version: String,
    fingerprint: String,
    request_key: String,
    deadline_ms: i64,
    revision: u64,
    state: String,
    question_id: Option<String>,
    #[serde(default)]
    announced: bool,
    cursor: Option<String>,
    decision: Option<bool>,
    decision_id: Option<String>,
    seal: Option<String>,
    result: Option<String>,
    failure: Option<String>,
    // The native task SDK keeps its replay log in the same private checkpoint.
    // Equality in validate() binds it unchanged across the dispatch reservation.
    execution: Option<serde_json::Value>,
}

fn invalid() -> Problem {
    Problem::Invalid("expected a v1 effect transition from pending to reserved".into())
}

fn denied() -> Problem {
    Problem::Conflict("effect requires sealed affirmative feedback".into())
}

impl Effect {
    fn parse(raw: &str) -> Result<Self> {
        Ok(serde_json::from_str(raw).map_err(|_| invalid())?)
    }

    fn validate(&self, expected: &str) -> Result<()> {
        let mut old = Self::parse(expected)?;
        if old.version != "1"
            || old.state != "pending"
            || old.revision == 0
            || old.request_key.is_empty()
            || old.operation_version.is_empty()
            || old.fingerprint.is_empty()
            || old.result.is_some()
            || old.failure.is_some()
            || old.seal.is_some()
        {
            return Err(invalid().into());
        }
        old.state = "reserved".into();
        old.revision = old.revision.checked_add(1).ok_or_else(invalid)?;
        old.seal.clone_from(&self.seal);
        if &old != self {
            return Err(invalid().into());
        }
        Ok(())
    }

    fn check_approval(&self, store: &Store, request: &Transition, service: &str) -> Result<()> {
        let lease = &request.lease;
        let task = &request.task;
        let Some(question) = &self.question_id else {
            if self.announced
                || self.decision.is_some()
                || self.decision_id.is_some()
                || self.cursor.is_some()
                || self.seal.is_some()
            {
                return Err(denied().into());
            }
            return Ok(());
        };
        let feedback = format!("{service}.feedback");
        let sealed: bool = store.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM feedback_seals WHERE task=? AND task_topic=? AND work_group=?
             AND work_offset=? AND status_topic=? AND control_topic=? AND feedback_id=? AND finalization_id=?)",
            params![task,lease.topic,lease.group,lease.offset,format!("{service}.status"),feedback,self.cursor,self.seal],
            |r| r.get(0),
        )?;
        if !sealed
            || !self.announced
            || self.decision != Some(true)
            || question.len() != 32
            || !question
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(denied().into());
        }
        // Verify the sealed prefix, including refusals before or after approval.
        // A retention gap cannot be interpreted as consent.
        let mut statement = store.db.prepare(
            "SELECT offset,event_id FROM records WHERE topic=? AND task=? ORDER BY offset",
        )?;
        let mut rows = statement.query(params![feedback, task])?;
        let floor = store.floor(&feedback)?;
        let mut approved = false;
        while let Some(row) = rows.next()? {
            let offset = row.get(0)?;
            if offset < floor {
                return Err(denied().into());
            }
            let record = store.read(offset)?;
            let command = &record.event["payload"];
            if command["action"] == "approve"
                && command["question_id"] == *question
                && command["expected_revision"] == 0
            {
                if command["input"]["approved"] == false {
                    return Err(denied().into());
                }
                let id: String = row.get(1)?;
                approved |= command["input"]["approved"] == true
                    && command["interaction_id"] == id
                    && self.decision_id.as_ref() == Some(&id);
            }
        }
        if !approved {
            return Err(denied().into());
        }
        Ok(())
    }
}

impl Store {
    pub(crate) fn check_effect_unreserved(&self, topic: &str, task: &str) -> Result<()> {
        let reserved: bool = self
            .db
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM bridge_effects WHERE work_topic=? AND task=?)",
            )?
            .query_row([topic, task], |r| r.get(0))?;
        if reserved {
            return Err(Problem::Conflict("effect already reserved".into()).into());
        }
        Ok(())
    }
}

impl Transition {
    pub fn reserve_effect(&self, store: &mut Store) -> Result<()> {
        store.ensure_writable()?;
        let lease = &self.lease;
        let task = &self.task;
        let service = lease
            .topic
            .strip_suffix(".tasks")
            .filter(|s| !s.is_empty())
            .ok_or_else(invalid)?;
        let (deployment, suffix) = self
            .change
            .key
            .strip_prefix("relayna:bridge:")
            .and_then(|s| s.split_once(':'))
            .ok_or_else(invalid)?;
        if deployment.is_empty() || suffix != format!("{service}:{task}") {
            return Err(invalid().into());
        }
        let effect = Effect::parse(&self.change.value)?;
        effect.validate(self.change.expected.as_deref().ok_or_else(invalid)?)?;
        // Reject a stale claimant before reading the sealed feedback history.
        // Check again at commit because a long history can outlive the lease.
        lease.validate_completion(&store.db, task)?;
        if store.is_appending(task)?
            || store.has_task_records_after(&format!("{service}.cancel"), task, 0)?
        {
            return Err(Problem::Conflict("task busy or cancelled".into()).into());
        }
        store.check_effect_unreserved(&lease.topic, task)?;
        let status = format!("{service}.status");
        if store.has_task_records_after(&status, task, 0)?
            && terminal_status(&store.latest(&status, task)?.event)
        {
            return Err(Problem::Conflict("task is already terminal".into()).into());
        }
        effect.check_approval(store, self, service)?;
        store.admit_disk_write(self.change.bytes(), false)?;
        let tx = store.db.transaction()?;
        self.change.apply(&tx)?;
        lease.validate_completion(&tx, task)?;
        let time = now()?;
        if effect.deadline_ms <= time {
            return Err(Problem::Conflict("effect expired".into()).into());
        }
        let inserted = tx.execute(
            "INSERT INTO bridge_effects VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            params![
                lease.topic,
                task,
                lease.group,
                lease.offset,
                lease.generation,
                self.change.namespace,
                self.change.key,
                time
            ],
        )?;
        if inserted == 0 {
            return Err(Problem::Conflict("effect already reserved".into()).into());
        }
        packing::stop_at("bridge_reserving");
        tx.commit()?;
        packing::stop_at("bridge_reserved");
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn execution_log_is_bound_to_effect_reservation() -> anyhow::Result<()> {
    let mut value = serde_json::json!({
        "version":"1","state":"pending","revision":1,"deadline_ms":1,
        "fingerprint":"input","operation_version":"1","request_key":"request",
        "execution":{"steps":[{"name":"prepare","result":true}]}
    });
    let pending = value.to_string();
    value["state"] = serde_json::json!("reserved");
    value["revision"] = serde_json::json!(2);
    Effect::parse(&value.to_string())?.validate(&pending)?;
    value["execution"]["steps"][0]["result"] = serde_json::json!(false);
    assert!(
        Effect::parse(&value.to_string())?
            .validate(&pending)
            .is_err()
    );
    Ok(())
}
