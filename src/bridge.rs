//! Private coordinator state for lease-checked Bridge transitions.
use crate::{Frame, Problem, Store, WorkLease, packing};
use anyhow::Result;
use ring::digest::{SHA256, digest};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Serialize;

mod effects;
mod monitor;
mod profiles;
mod webhook;
pub(crate) use profiles::Profiles;
pub(crate) use webhook::routes;
#[cfg(test)]
mod tests;

pub(crate) fn init(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS bridge_claims(topic TEXT, name TEXT, at INTEGER);
         CREATE INDEX IF NOT EXISTS bridge_window ON bridge_claims(topic,name,at);
         CREATE TABLE IF NOT EXISTS bridge_wakes(
            service TEXT, delivery TEXT, task TEXT, received INTEGER,
            PRIMARY KEY(service,delivery)
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS bridge_received ON bridge_wakes(service,received);
         CREATE TABLE IF NOT EXISTS bridge_signals(
            work_offset INTEGER, work_group TEXT, namespace TEXT, key TEXT,
            PRIMARY KEY(work_offset,work_group)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS bridge_pending (
            namespace TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
            topic TEXT NOT NULL, task TEXT NOT NULL, event_id TEXT NOT NULL,
            fingerprint BLOB NOT NULL, PRIMARY KEY(namespace,key), UNIQUE(topic,task,event_id)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS bridge_receipts (
            offset INTEGER PRIMARY KEY, fingerprint BLOB NOT NULL
         );
         CREATE TABLE IF NOT EXISTS bridge_deferrals (
            work_offset INTEGER NOT NULL, work_group TEXT NOT NULL, generation INTEGER NOT NULL,
            fingerprint BLOB NOT NULL, PRIMARY KEY(work_offset,work_group,generation)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS bridge_effects (
            work_topic TEXT NOT NULL, task TEXT NOT NULL, work_group TEXT NOT NULL,
            work_offset INTEGER NOT NULL, generation INTEGER NOT NULL,
            namespace TEXT NOT NULL, key TEXT NOT NULL, reserved_at INTEGER NOT NULL,
            PRIMARY KEY(work_topic,task), UNIQUE(namespace,key)
         ) WITHOUT ROWID;",
    )?;
    // A recovered completion may settle an outstanding signal before
    // startup loads the current profiles, even after hooks were disabled.
    if db.query_row("SELECT EXISTS(SELECT 1 FROM bridge_signals)", [], |row| {
        row.get(0)
    })? {
        enable_signal_cleanup(db)?;
    }
    Ok(())
}

fn enable_signal_cleanup(db: &Connection) -> Result<()> {
    db.execute_batch("CREATE TEMP TRIGGER IF NOT EXISTS bridge_signal_cleanup AFTER UPDATE OF state ON leases
        WHEN NEW.state IN ('done','dead') OR (NEW.state='retry' AND NEW.deferred=0)
        BEGIN DELETE FROM bridge_signals WHERE work_offset=NEW.offset AND work_group=NEW.name; END;")?;
    Ok(())
}

#[derive(Debug, Serialize)]
pub(crate) struct Change {
    pub namespace: String,
    pub key: String,
    pub expected: Option<String>,
    pub value: String,
}

#[derive(Serialize)]
pub(crate) struct Transition {
    pub lease: WorkLease,
    pub task: String,
    pub change: Change,
}

fn fingerprint(request: impl Serialize) -> Result<ring::digest::Digest> {
    Ok(digest(&SHA256, &serde_json::to_vec(&request)?))
}

fn conflict() -> Problem {
    Problem::Conflict("checkpoint or transition receipt mismatch".into())
}

pub(crate) fn check_idle(db: &Connection, namespace: &str, key: &str) -> Result<()> {
    let busy: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM bridge_pending WHERE namespace=? AND key=?)",
        [namespace, key],
        |r| r.get(0),
    )?;
    if busy {
        return Err(Problem::Conflict("checkpoint publication in progress".into()).into());
    }
    Ok(())
}

impl Change {
    pub fn bytes(&self) -> u64 {
        (self.key.len() + self.value.len()) as u64
    }

    fn check(&self, db: &Connection) -> Result<()> {
        check_idle(db, &self.namespace, &self.key)?;
        let saved: Option<String> = db
            .query_row(
                "SELECT value FROM bridge_checkpoints WHERE namespace=? AND key=?",
                [&self.namespace, &self.key],
                |r| r.get(0),
            )
            .optional()?;
        if saved != self.expected {
            return Err(conflict().into());
        }
        Ok(())
    }

    fn apply(&self, tx: &Transaction<'_>) -> Result<()> {
        self.check(tx)?;
        tx.execute(
            "INSERT INTO bridge_checkpoints(namespace,key,value) VALUES(?,?,?)
             ON CONFLICT(namespace,key) DO UPDATE SET value=excluded.value",
            params![self.namespace, self.key, self.value],
        )?;
        Ok(())
    }

    fn receipt(&self, frame: &Frame) -> Result<ring::digest::Digest> {
        // The event index and normal duplicate checks already bind the public payload.
        fingerprint((
            self,
            &frame.progress,
            &frame.completion,
            &frame.finalization_id,
        ))
    }

    pub fn verify_receipt(&self, db: &Connection, frame: &Frame, offset: i64) -> Result<()> {
        let saved: Option<Vec<u8>> = db
            .query_row(
                "SELECT fingerprint FROM bridge_receipts WHERE offset=?",
                [offset],
                |r| r.get(0),
            )
            .optional()?;
        if saved.as_deref() != Some(self.receipt(frame)?.as_ref()) {
            return Err(conflict().into());
        }
        Ok(())
    }

    // Commit the private intent before the journal write. The event identity
    // was absent at admission and stays exclusive under the task writer lock.
    pub fn stage(&self, tx: &Transaction<'_>, frame: &Frame) -> Result<()> {
        self.check(tx)?;
        let (task, id) = frame.key()?;
        tx.execute(
            "INSERT INTO bridge_pending VALUES(?,?,?,?,?,?,?)",
            params![
                self.namespace,
                self.key,
                self.value,
                frame.topic,
                task,
                id,
                self.receipt(frame)?.as_ref()
            ],
        )?;
        if let Some(lease) = &frame.completion
            && frame.event["status"]
                .as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case("completed"))
        {
            tx.execute(
                "INSERT INTO pending_expiry SELECT ?1,?2,topic,?3 FROM work_lifecycle
                 WHERE topic=?4 AND checkpoint_ms IS NOT NULL
                   AND NOT EXISTS(SELECT 1 FROM bridge_effects WHERE namespace=?1 AND key=?2)",
                params![self.namespace, self.key, lease.offset, lease.topic],
            )?;
        }
        Ok(())
    }
}

// Run in the coordinator transaction that makes the new event visible.
// Checkpoint writers cannot change the key while its private intent exists.
pub(crate) fn finish(tx: &Transaction<'_>, offset: i64) -> Result<()> {
    let (namespace, key, value, receipt): (String, String, String, Vec<u8>) = tx.query_row(
        "SELECT p.namespace,p.key,p.value,p.fingerprint FROM records r JOIN bridge_pending p
         USING(topic,task,event_id) WHERE r.offset=?",
        [offset],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    tx.execute(
        "INSERT INTO bridge_checkpoints(namespace,key,value) VALUES(?,?,?)
         ON CONFLICT(namespace,key) DO UPDATE SET value=excluded.value",
        params![namespace, key, value],
    )?;
    tx.execute(
        "INSERT INTO bridge_receipts VALUES(?,?)",
        params![offset, receipt],
    )?;
    // Only successful native completions can arm expiry. A later checkpoint
    // write invalidates this binding, even when it writes the same bytes.
    tx.execute(
        "INSERT INTO checkpoint_expiry(namespace,key,topic,work_offset)
         SELECT namespace,key,topic,work_offset FROM pending_expiry WHERE namespace=? AND key=?",
        params![namespace, key],
    )?;
    tx.execute(
        "DELETE FROM bridge_pending WHERE namespace=? AND key=?",
        [namespace, key],
    )?;
    Ok(())
}

// Only after every journal and (if enabled) the partition projection have
// recovered. An unmatched intent lost its frame or never started writing it.
pub(crate) fn recover(db: &mut Connection) -> Result<()> {
    let tx = db.transaction()?;
    let offsets = tx
        .prepare(
            "SELECT r.offset FROM bridge_pending p CROSS JOIN records r USING(topic,task,event_id)",
        )?
        .query_map([], |r| r.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for offset in offsets {
        finish(&tx, offset)?;
    }
    tx.execute("DELETE FROM bridge_pending", [])?;
    tx.commit()?;
    Ok(())
}

impl Transition {
    pub fn defer(&self, store: &mut Store, delay_ms: i64) -> Result<()> {
        let lease = &self.lease;
        store.ensure_writable()?;
        let receipt = fingerprint((self, delay_ms))?;
        let existing: Option<Vec<u8>> = store.db.query_row(
            "SELECT fingerprint FROM bridge_deferrals WHERE work_offset=? AND work_group=? AND generation=?",
            params![lease.offset,lease.group,lease.generation], |r| r.get(0),
        ).optional()?;
        if let Some(saved) = existing {
            if saved != receipt.as_ref() {
                return Err(conflict().into());
            }
            return Ok(());
        }
        store.admit_disk_write(self.change.bytes(), false)?;
        lease.validate_completion(&store.db, &self.task)?;
        store.settle_with(
            &lease.topic,
            &lease.group,
            &crate::Settlement {
                offset: lease.offset,
                generation: lease.generation,
                action: "defer".into(),
                delay_ms,
                reason: None,
            },
            |tx| {
                self.change.apply(tx)?;
                tx.execute(
                    "INSERT INTO bridge_deferrals VALUES(?,?,?,?)",
                    params![
                        lease.offset,
                        lease.group,
                        lease.generation,
                        receipt.as_ref()
                    ],
                )?;
                packing::stop_at("bridge_defer");
                Ok(())
            },
        )?;
        packing::stop_at("bridge_deferred");
        Ok(())
    }
}
