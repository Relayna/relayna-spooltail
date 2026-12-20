//! Signed hints accelerate the next SDK poll. No provider payload is
//! published and no caller can supply a checkpoint, result or queue name.
use super::{Profiles, profiles::Profile};
use crate::{Broker, Problem, Store, identifier, subscriptions::now};
use anyhow::Result;
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use ring::hmac;
use rusqlite::{OptionalExtension, Transaction, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

type Keys = Arc<BTreeMap<String, hmac::Key>>;

pub(crate) fn routes(profiles: &Profiles) -> Router<Broker> {
    if !profiles.has_hooks() {
        return Router::new();
    }
    let keys: Keys = Arc::new(
        profiles
            .0
            .iter()
            .filter_map(|(name, p)| {
                p.webhook_secret.as_ref().map(|s| {
                    (
                        name.clone(),
                        hmac::Key::new(hmac::HMAC_SHA256, s.as_bytes()),
                    )
                })
            })
            .collect(),
    );
    Router::new()
        .route("/bridge/v1/wake/{service}", post(wake))
        .layer(DefaultBodyLimit::max(2048))
        .layer(Extension(keys))
}

fn verify(
    key: &hmac::Key,
    service: &str,
    headers: &HeaderMap,
    body: &[u8],
    time: i64,
) -> Option<()> {
    let timestamp = headers.get("x-spooltail-timestamp")?.to_str().ok()?;
    if time.abs_diff(timestamp.parse().ok()?) > 300 {
        return None;
    }
    let hex = headers
        .get("x-spooltail-signature")?
        .to_str()
        .ok()?
        .strip_prefix("v1=")?;
    if hex.len() != 64 || !hex.is_ascii() {
        return None;
    }
    let mut signature = [0; 32];
    for (i, byte) in signature.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
    }
    let mut signed = format!("v1\n{service}\n{timestamp}\n").into_bytes();
    signed.extend_from_slice(body);
    hmac::verify(key, &signed, &signature).ok()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hint {
    delivery_id: String,
    task_id: String,
}

async fn wake(
    State(broker): State<Broker>,
    Extension(keys): Extension<Keys>,
    Path(service): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, crate::ApiError> {
    let time = now()? / 1000;
    if keys
        .get(&service)
        .and_then(|key| verify(key, &service, &headers, &body, time))
        .is_none()
    {
        return Ok((
            StatusCode::UNAUTHORIZED,
            Json(json!({"code":"unauthorized","error":"invalid webhook signature"})),
        )
            .into_response());
    }
    let hint: Hint = serde_json::from_slice(&body).map_err(|_| {
        anyhow::Error::from(Problem::Invalid("expected task_id and delivery_id".into()))
    })?;
    identifier(&hint.task_id)?;
    identifier(&hint.delivery_id)?;
    let duplicate = broker.run(move |s| s.signal(&service, hint)).await?;
    Ok(Json(json!({"accepted":true,"duplicate":duplicate})).into_response())
}

fn job(value: &str) -> Option<Value> {
    let record: Value = serde_json::from_str(value).ok()?;
    (record["version"] == "1"
        && record["revision"].as_u64()? > 0
        && record["request_key"].is_string()
        && record["operation_version"].is_string()
        && record["fingerprint"].is_string()
        && record["deadline_ms"].is_i64()
        && (record["state"] == "intent"
            || (record["state"] == "polling"
                && record["job_id"].is_string()
                && record["next_poll_ms"].is_i64())))
    .then_some(record)
}

impl Store {
    fn signal(&mut self, service: &str, hint: Hint) -> Result<bool> {
        self.ensure_writable()?;
        let profile = &self.profiles.0[service];
        let topic = format!("{service}.tasks");
        let task = &hint.task_id;
        let prior: Option<String> = self
            .db
            .query_row(
                "SELECT task FROM bridge_wakes WHERE service=? AND delivery=?",
                params![service, hint.delivery_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(previous) = prior {
            if previous != *task {
                return Err(Problem::Conflict("delivery ID already used".into()).into());
            }
            return Ok(true);
        }
        let at = now()?;
        let count: u32 = self.db.query_row(
            "SELECT COUNT(*) FROM bridge_wakes WHERE service=? AND received>?",
            params![service, at - 60000],
            |r| r.get(0),
        )?;
        if count >= profile.max_wakes_per_minute.unwrap_or(0) {
            return Err(Problem::BridgeQuota.into());
        }
        let key = format!("{}{task}", profile.prefix(service));
        let value: Option<String> = self
            .db
            .query_row(
                "SELECT value FROM bridge_checkpoints WHERE namespace=? AND key=?",
                params![profile.namespace, key],
                |r| r.get(0),
            )
            .optional()?;
        if value
            .as_deref()
            .and_then(job)
            .is_none_or(|j| j["deadline_ms"].as_i64() <= Some(at))
        {
            return Err(Problem::Missing.into());
        }
        let mut offsets = self.db.prepare(
            "SELECT l.offset FROM records r JOIN leases l ON r.offset=l.offset AND r.topic=l.topic
             WHERE r.topic=? AND r.task=? AND l.name=? AND (l.state='pending' OR (l.state='retry' AND l.deferred=1))
             LIMIT 2")?.query_map(params![topic,task,profile.group],|r|r.get::<_,i64>(0))?
             .collect::<rusqlite::Result<Vec<_>>>()?;
        let offset = offsets.pop().ok_or(Problem::Missing)?;
        if !offsets.is_empty() {
            return Err(Problem::Conflict("ambiguous work for webhook".into()).into());
        }
        self.admit_disk_write(2048, false)?;
        let tx = self.db.transaction()?;
        tx.execute(
            "INSERT INTO bridge_wakes VALUES(?,?,?,?)",
            params![service, hint.delivery_id, task, at],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO bridge_signals VALUES(?,?,?,?)",
            params![offset, profile.group, profile.namespace, key],
        )?;
        let ready = profile.wake_deferred(&tx, offset)?;
        tx.commit()?;
        if ready {
            self.claim_waiters.wake(&topic);
        }
        Ok(false)
    }
}

impl Profile {
    pub fn wake_deferred(&self, tx: &Transaction<'_>, offset: i64) -> Result<bool> {
        Ok(tx.execute("UPDATE leases SET visible_at=0,wake_after=NULL
             WHERE offset=?1 AND name=?2 AND state='retry' AND deferred=1 AND visible_at>0
             AND EXISTS(SELECT 1 FROM bridge_signals WHERE work_offset=?1 AND work_group=?2 AND namespace=?3)",
             params![offset,self.group,self.namespace])?>0)
    }

    // Consume under the new lease transaction. Never rewrite a checkpoint
    // underneath the worker that is currently saving a provider response.
    pub fn consume_signal(
        &self,
        tx: &Transaction<'_>,
        topic: &str,
        offset: i64,
        at: i64,
    ) -> Result<()> {
        let key: Option<String> = tx.query_row(
            "DELETE FROM bridge_signals WHERE work_offset=? AND work_group=? AND namespace=? RETURNING key",
            params![offset, self.group, self.namespace], |r| r.get(0),
        ).optional()?;
        let Some(key) = key else { return Ok(()) };
        if !key.starts_with(&self.prefix(topic.strip_suffix(".tasks").unwrap_or(topic))) {
            return Ok(());
        }
        let raw: String = tx.query_row(
            "SELECT value FROM bridge_checkpoints WHERE namespace=? AND key=?",
            params![self.namespace, key],
            |r| r.get(0),
        )?;
        if let Some(mut record) = job(&raw)
            && record["state"] == "polling"
            && record["next_poll_ms"].as_i64() > Some(at)
            && let Some(next) = record["revision"].as_u64().and_then(|v| v.checked_add(1))
        {
            super::check_idle(tx, &self.namespace, &key)?;
            record["revision"] = json!(next);
            record["next_poll_ms"] = json!(at);
            let new = record.to_string();
            if new.len() <= 900 * 1024 {
                tx.execute(
                    "UPDATE bridge_checkpoints SET value=? WHERE namespace=? AND key=?",
                    params![new, self.namespace, key],
                )?;
            }
        }
        Ok(())
    }
}
