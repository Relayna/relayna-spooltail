//! Work retirement is opt-in. A topic's delivery groups become a durable
//! contract before the first lease can be compacted.
use crate::{Problem, Store, identifier};
use anyhow::{Result, ensure};
use rusqlite::{Connection, Transaction, params};
use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Deserialize)]
pub(crate) struct Window(#[serde(deserialize_with = "crate::retention::duration_ms")] i64);

pub(crate) fn init(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS work_lifecycle(
            topic TEXT PRIMARY KEY, through_offset INTEGER NOT NULL DEFAULT 0,
            dedup_ms INTEGER, checkpoint_ms INTEGER
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS delivery_groups(
            topic TEXT NOT NULL, name TEXT NOT NULL, PRIMARY KEY(topic,name)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS receipt_expiry(
            offset INTEGER PRIMARY KEY, topic TEXT NOT NULL, due INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS receipt_deadline ON receipt_expiry(due);
         CREATE TABLE IF NOT EXISTS pending_expiry(
            namespace TEXT NOT NULL, key TEXT NOT NULL, topic TEXT NOT NULL, work_offset INTEGER NOT NULL,
            PRIMARY KEY(namespace,key)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS checkpoint_expiry(
            namespace TEXT NOT NULL, key TEXT NOT NULL, topic TEXT NOT NULL,
            work_offset INTEGER NOT NULL, due INTEGER,
            PRIMARY KEY(namespace,key)
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS checkpoint_deadline ON checkpoint_expiry(due);
         CREATE INDEX IF NOT EXISTS checkpoint_source ON checkpoint_expiry(work_offset);
         CREATE TRIGGER IF NOT EXISTS clear_pending_expiry AFTER DELETE ON bridge_pending
         BEGIN DELETE FROM pending_expiry WHERE namespace=OLD.namespace AND key=OLD.key; END;
         CREATE TRIGGER IF NOT EXISTS remove_expiry AFTER DELETE ON bridge_checkpoints
         BEGIN DELETE FROM checkpoint_expiry WHERE namespace=OLD.namespace AND key=OLD.key; END;
         CREATE TRIGGER IF NOT EXISTS invalidate_expiry AFTER UPDATE ON bridge_checkpoints
         BEGIN DELETE FROM checkpoint_expiry WHERE namespace=NEW.namespace AND key=NEW.key; END;",
    )?;
    Ok(())
}

pub(crate) fn configure(
    tx: &Transaction<'_>,
    topic: &str,
    groups: Option<Vec<String>>,
    dedup: Option<Window>,
    checkpoint: Option<Window>,
) -> Result<()> {
    let Some(names) = groups else {
        ensure!(
            dedup.is_none() && checkpoint.is_none(),
            "expiry windows require work_groups"
        );
        return Ok(());
    };
    let groups: BTreeSet<_> = names.iter().collect();
    ensure!(
        !groups.is_empty() && groups.len() == names.len(),
        "work_groups must be nonempty and unique"
    );
    let audit: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM audit_only_topics WHERE topic=?)",
        [topic],
        |r| r.get(0),
    )?;
    ensure!(!audit, "audit-only topic cannot use work_groups");
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS lifecycle_lease_offset ON leases(offset,topic,state);",
    )?;
    let added = tx.execute(
        "INSERT OR IGNORE INTO work_lifecycle(topic,dedup_ms,checkpoint_ms) VALUES(?,?,?)",
        params![topic, dedup.map(|w| w.0), checkpoint.map(|w| w.0)],
    )?;
    if added == 1 {
        for name in &names {
            identifier(name)?;
            tx.execute(
                "INSERT INTO delivery_groups VALUES(?,?)",
                params![topic, name],
            )?;
        }
    } else {
        let saved = tx
            .prepare("SELECT name FROM delivery_groups WHERE topic=?")?
            .query_map([topic], |r| r.get(0))?
            .collect::<rusqlite::Result<BTreeSet<String>>>()?;
        ensure!(
            saved.iter().eq(groups),
            "cannot change durable work_groups for {topic}"
        );
        tx.execute(
            "UPDATE work_lifecycle SET dedup_ms=?,checkpoint_ms=? WHERE topic=?",
            params![dedup.map(|w| w.0), checkpoint.map(|w| w.0), topic],
        )?;
    }
    let unknown: bool = tx.query_row(
        "SELECT EXISTS(SELECT name FROM leases WHERE topic=?1
         UNION SELECT name FROM registered_queues WHERE topic=?1
         EXCEPT SELECT name FROM delivery_groups WHERE topic=?1)",
        [topic],
        |r| r.get(0),
    )?;
    ensure!(!unknown, "work_groups omits an existing group for {topic}");
    Ok(())
}

pub(crate) fn check_group(db: &Connection, topic: &str, group: &str) -> Result<()> {
    let excluded: bool = db
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM work_lifecycle WHERE topic=?1)
         AND NOT EXISTS(SELECT 1 FROM delivery_groups WHERE topic=?1 AND name=?2)",
        )?
        .query_row([topic, group], |r| r.get(0))?;
    if excluded {
        return Err(Problem::Invalid("group outside durable work_groups".into()).into());
    }
    Ok(())
}

// Called in the same transaction as the manifest tombstone. Expiration clocks
// start at retirement, never at enqueue (a job may have been parked for months).
pub(crate) fn compact_segment(
    tx: &Transaction<'_>,
    partition: u32,
    segment: i64,
    at: i64,
) -> Result<()> {
    tx.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS retiring(offset INTEGER PRIMARY KEY,topic TEXT);
         DELETE FROM retiring;",
    )?;
    let count = tx.execute(
        "INSERT INTO retiring SELECT r.offset,r.topic FROM records r JOIN work_lifecycle w USING(topic)
         WHERE r.partition=? AND r.segment=?",
        params![partition, segment],
    )?;
    if count == 0 {
        return Ok(());
    }
    tx.execute(
        "DELETE FROM leases WHERE state='done' AND offset IN (SELECT offset FROM retiring)",
        [],
    )?;
    let topics = tx
        .prepare("SELECT DISTINCT topic FROM retiring")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    for topic in topics {
        let (dedup, checkpoint): (Option<i64>, Option<i64>) = tx.query_row(
            "SELECT dedup_ms,checkpoint_ms FROM work_lifecycle WHERE topic=?",
            [&topic],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        // The fast prefix must stop at a pinned record on any partition.
        tx.execute(
            "UPDATE work_lifecycle SET through_offset=COALESCE(
              (SELECT r.offset-1 FROM records r WHERE r.topic=?1 AND r.offset>through_offset
               AND NOT EXISTS(SELECT 1 FROM retired_records x WHERE x.offset=r.offset)
               ORDER BY r.offset LIMIT 1),
              (SELECT MAX(offset) FROM records WHERE topic=?1))
             WHERE topic=?1",
            [&topic],
        )?;
        if let Some(ms) = dedup {
            tx.execute(
                "INSERT INTO receipt_expiry SELECT r.offset,r.topic,? FROM retiring r
                WHERE r.topic=?",
                params![at.saturating_add(ms), topic],
            )?;
        }
        if let Some(ms) = checkpoint {
            tx.execute(
                "UPDATE checkpoint_expiry SET due=? WHERE topic=?
                 AND work_offset IN (SELECT offset FROM retiring)",
                params![at.saturating_add(ms), topic],
            )?;
        } else {
            tx.execute(
                "DELETE FROM checkpoint_expiry WHERE topic=?
                 AND work_offset IN (SELECT offset FROM retiring)",
                [&topic],
            )?;
        }
    }
    if tx.table_exists(Some(rusqlite::MAIN_DB), c"dashboard_status")? {
        tx.execute_batch(
            "DELETE FROM dashboard_status WHERE offset IN (SELECT offset FROM retiring);
             DELETE FROM dashboard_lease_events WHERE offset IN (SELECT offset FROM retiring);",
        )?;
    }
    Ok(())
}

impl Store {
    pub(crate) fn expire_metadata(&mut self, at: i64) -> Result<bool> {
        self.ensure_writable()?;
        let tx = self.db.transaction()?;
        // Do not expire a key while a replacement is staged or a provider
        // operation may still need reconciliation.
        let removed = tx.execute(
            "DELETE FROM bridge_checkpoints WHERE (namespace,key) IN (
               SELECT e.namespace,e.key FROM checkpoint_expiry e JOIN retention_policies p USING(topic)
               WHERE due<=? AND p.paused=0
                 AND NOT EXISTS(SELECT 1 FROM bridge_pending b WHERE b.namespace=e.namespace AND b.key=e.key)
                 AND NOT EXISTS(SELECT 1 FROM bridge_effects b WHERE b.namespace=e.namespace AND b.key=e.key)
               ORDER BY due LIMIT 64)",
            [at],
        )?;
        let due = tx
            .prepare(
                "SELECT e.offset FROM receipt_expiry e JOIN retention_policies p USING(topic)
            WHERE due<=? AND p.paused=0 ORDER BY due LIMIT 256",
            )?
            .query_map([at], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        let more = removed == 64 || due.len() == 256;
        if !due.is_empty() {
            // Preserve the identity and recovery address for gap detection
            // and partition rebuild. Never turn an old retry into new work.
            let mut clear = tx.prepare_cached(
                "UPDATE retired_records SET fingerprint=X'' WHERE offset=? AND completion IS NULL
                 AND NOT EXISTS(SELECT 1 FROM bridge_receipts WHERE offset=?1)",
            )?;
            let mut deferrals =
                tx.prepare_cached("DELETE FROM bridge_deferrals WHERE work_offset=?")?;
            let mut receipt = tx.prepare_cached("DELETE FROM receipt_expiry WHERE offset=?")?;
            for offset in due {
                clear.execute([offset])?;
                deferrals.execute([offset])?;
                receipt.execute([offset])?;
            }
        }
        tx.commit()?;
        Ok(more)
    }
}

#[cfg(test)]
mod tests;
