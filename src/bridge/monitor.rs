//! Opt-in dashboard projection. Only fixed phase names and numeric fields
//! may leave the checkpoint store. Never forward provider values or key names.
use super::Profiles;
use crate::subscriptions::now;
use anyhow::Result;
use rusqlite::{Connection, params};
use serde_json::{Value, json};

impl Profiles {
    pub(super) fn init_monitor(&self, db: &Connection) -> Result<()> {
        db.execute_batch(
            "CREATE TEMP TABLE bridge_routes(service TEXT PRIMARY KEY,namespace TEXT,prefix TEXT);
             CREATE TEMP TABLE bridge_runs(
                service TEXT,task TEXT,phase TEXT,deadline INTEGER,poll_at INTEGER,polls INTEGER,
                progress INTEGER,sequence INTEGER,PRIMARY KEY(service,task)
             ) WITHOUT ROWID;
             CREATE INDEX temp.bridge_phase ON bridge_runs(service,phase,deadline);
             CREATE INDEX temp.bridge_attention ON bridge_runs(service,
                CASE phase WHEN 'outcome_unknown' THEN 0 WHEN 'reserved' THEN 1 ELSE 2 END,deadline,task)
                WHERE phase IS NOT NULL AND phase NOT IN ('completed','cancelled','failed');
             CREATE TEMP VIEW bridge_display AS
                SELECT namespace,key,service,task,
                  CASE
                    WHEN doc->>'$.version' IS NOT '1' THEN NULL
                    WHEN doc->>'$.state'='failed' AND doc->>'$.failure'='outcome_unknown' THEN 'outcome_unknown'
                    WHEN doc->>'$.state'='pending' AND json_type(doc,'$.question_id')='text' THEN 'approval'
                    WHEN doc->>'$.state' IN ('pending','ready','intent','polling','reserved','completed','failed','cancelled')
                      THEN doc->>'$.state'
                    WHEN json_type(doc,'$.sequence')='integer' AND json_type(doc,'$.complete')='true' THEN 'completed'
                    WHEN json_type(doc,'$.sequence')='integer' AND json_type(doc,'$.complete')='false' THEN 'streaming'
                  END AS phase,
                  CASE WHEN typeof(doc->>'$.deadline_ms')='integer' THEN doc->>'$.deadline_ms' END AS deadline,
                  CASE WHEN typeof(doc->>'$.next_poll_ms')='integer' AND doc->>'$.next_poll_ms'>0 THEN doc->>'$.next_poll_ms' END AS poll_at,
                  CASE WHEN typeof(doc->>'$.polls')='integer' THEN doc->>'$.polls' END AS polls,
                  CASE WHEN typeof(doc->>'$.progress')='integer' AND doc->>'$.progress' BETWEEN 0 AND 100 THEN doc->>'$.progress' END AS progress,
                  CASE WHEN typeof(doc->>'$.sequence')='integer' THEN doc->>'$.sequence' END AS sequence
                FROM (
                    SELECT c.namespace,c.key,p.service,substr(c.key,length(p.prefix)+1) AS task,
                           CASE WHEN json_valid(c.value) THEN c.value ELSE '{}' END AS doc
                    FROM bridge_routes p JOIN bridge_checkpoints c ON p.namespace=c.namespace
                    AND substr(c.key,1,length(p.prefix))=p.prefix
                );")?;
        for (service, p) in &self.0 {
            db.execute(
                "INSERT INTO bridge_routes VALUES(?,?,?)",
                params![service, p.namespace, p.prefix(service)],
            )?;
        }
        db.execute_batch(
            "CREATE TEMP TRIGGER bridge_delete AFTER DELETE ON bridge_checkpoints BEGIN
              DELETE FROM bridge_runs WHERE (service,task) IN
              (SELECT service,substr(OLD.key,length(prefix)+1) FROM bridge_routes
               WHERE namespace=OLD.namespace AND substr(OLD.key,1,length(prefix))=prefix);
            END;",
        )?;
        let project = "INSERT INTO bridge_runs SELECT service,task,phase,deadline,poll_at,polls,progress,sequence FROM bridge_display";
        db.execute(project, [])?;
        for op in ["INSERT", "UPDATE"] {
            db.execute_batch(&format!("CREATE TEMP TRIGGER bridge_{op} AFTER {op} ON bridge_checkpoints BEGIN
                {project} WHERE namespace=NEW.namespace AND key=NEW.key
                ON CONFLICT(service,task) DO UPDATE SET phase=excluded.phase,deadline=excluded.deadline,
                    poll_at=excluded.poll_at,polls=excluded.polls,progress=excluded.progress,sequence=excluded.sequence;
            END;"))?;
        }
        Ok(())
    }

    pub(crate) fn unknown_outcomes(&self, db: &Connection, dashboard: bool) -> Result<Option<i64>> {
        if !dashboard || self.0.is_empty() {
            return Ok(None);
        }
        Ok(Some(db.query_row(
            "SELECT COUNT(*) FROM bridge_runs WHERE phase='outcome_unknown'",
            [],
            |row| row.get(0),
        )?))
    }

    pub fn dashboard(&self, db: &Connection, task: Option<&str>) -> Result<Value> {
        let at = now()?;
        let mut services = Vec::new();
        let mut items = Vec::new();
        for (service, p) in &self.0 {
            let topic = format!("{service}.tasks");
            // A private key suffix can appear only if it also identifies public
            // work on this service. Return a bounded sample on the overview.
            let filter = if task.is_some() {
                "task=?2"
            } else {
                "phase NOT IN ('completed','cancelled','failed')"
            };
            let mut query = db.prepare_cached(&format!(
                "SELECT task,phase,deadline,poll_at,polls,progress,sequence FROM bridge_runs b
                 WHERE service=?1 AND phase IS NOT NULL AND {filter}
                 AND EXISTS(SELECT 1 FROM records r WHERE r.topic=?3 AND r.task=b.task AND r.offset>=COALESCE((SELECT first_offset FROM floors WHERE topic=?3),1))
                 ORDER BY CASE phase WHEN 'outcome_unknown' THEN 0 WHEN 'reserved' THEN 1 ELSE 2 END,deadline,task LIMIT 5"))?;
            let mut rows = query.query(params![service, task, topic])?;
            while let Some(row) = rows.next()? {
                items.push(json!({"service":service,"task_id":row.get::<_,String>(0)?,"phase":row.get::<_,String>(1)?,
                    "deadline_ms":row.get::<_,Option<i64>>(2)?,"next_poll_ms":row.get::<_,Option<i64>>(3)?,
                    "polls":row.get::<_,Option<i64>>(4)?,"progress":row.get::<_,Option<i64>>(5)?,
                    "sequence":row.get::<_,Option<i64>>(6)?}));
            }
            if task.is_some() {
                continue;
            }
            let (polling,approval,reserved,unknown,streaming):(i64,i64,i64,i64,i64)=db.query_row(
                "SELECT COUNT(*) FILTER(WHERE phase='polling'),COUNT(*) FILTER(WHERE phase='approval'),
                        COUNT(*) FILTER(WHERE phase='reserved'),COUNT(*) FILTER(WHERE phase='outcome_unknown'),
                        COUNT(*) FILTER(WHERE phase='streaming')
                 FROM bridge_runs WHERE service=? AND phase IN ('polling','approval','reserved','outcome_unknown','streaming')",
                [service],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
            let wakes: i64 = db.query_row(
                "SELECT COUNT(*) FROM bridge_wakes WHERE service=? AND received>?",
                params![service, at - 60000],
                |r| r.get(0),
            )?;
            services.push(json!({"service":service,"group":p.group,"in_flight":p.active(db,&topic,at)?,
                "max_in_flight":p.max_in_flight,"claims":p.window(db,&topic,at)?.0,"max_claims_per_minute":p.max_claims_per_minute,
                "wakes":wakes,"max_wakes_per_minute":p.max_wakes_per_minute,"polling":polling,"approval":approval,
                "reserved":reserved,"outcome_unknown":unknown,"streaming":streaming}));
        }
        Ok(json!({"services":services,"items":items}))
    }
}
