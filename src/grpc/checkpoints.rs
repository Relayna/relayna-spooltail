//! Private Bridge state. No checkpoint data enters a topic, event index or live feed.
use super::{Api, Offset, decode, status, wire};
use crate::{Problem, Store, bridge, identifier};
use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, params};
use std::{collections::BTreeMap, path::Path};
use subtle::ConstantTimeEq;
use tonic::{Request, Response, Status, metadata::MetadataMap};

const MAX_KEY: usize = 1024;
// Allow two values and one 1 MiB status in a 3 MiB RPC. SDK results can expand 6x in JSON.
const MAX_VALUE: usize = 900 * 1024;

#[derive(Default)]
pub(super) struct Credentials(BTreeMap<String, String>);

impl Credentials {
    pub(super) fn load(path: Option<&Path>, tls: bool) -> Result<Self> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        ensure!(tls, "private checkpoints require gRPC TLS");
        let data = std::fs::read(path).context("read checkpoint credentials")?;
        let entries: BTreeMap<String, String> = serde_json::from_slice(&data)
            .map_err(|_| anyhow::anyhow!("expected a JSON object of checkpoint credentials"))?;
        ensure!(!entries.is_empty(), "empty checkpoint credentials");
        for (namespace, token) in &entries {
            identifier(namespace)?;
            ensure!(
                (32..=256).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic()),
                "expected a 32..256 byte printable ASCII checkpoint token without spaces"
            );
        }
        Ok(Self(entries))
    }

    pub(super) fn contains(&self, namespace: &str) -> bool {
        self.0.contains_key(namespace)
    }

    pub(super) fn enabled(&self) -> bool {
        !self.0.is_empty()
    }

    pub(super) fn authorize(&self, metadata: &MetadataMap, namespace: &str) -> Result<(), Status> {
        if !self.enabled() {
            return Err(Status::failed_precondition("private checkpoints disabled"));
        }
        let supplied = metadata
            .get("authorization")
            .and_then(|v| v.as_bytes().strip_prefix(b"Bearer "));
        match (self.0.get(namespace), supplied) {
            (Some(token), Some(value)) if bool::from(token.as_bytes().ct_eq(value)) => Ok(()),
            _ => Err(Status::unauthenticated("invalid checkpoint credentials")),
        }
    }
}

fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > MAX_KEY || key.chars().any(char::is_control) {
        return Err(Problem::Invalid("invalid checkpoint key".into()).into());
    }
    Ok(())
}

pub(super) fn validate_update(key: &str, expected: Option<&str>, value: &str) -> Result<()> {
    validate_key(key)?;
    if value.len() > MAX_VALUE || expected.is_some_and(|old| old.len() > MAX_VALUE) {
        return Err(Problem::Invalid("checkpoint exceeds 900 KiB".into()).into());
    }
    Ok(())
}

impl Store {
    pub(super) fn read_checkpoint(&self, namespace: &str, key: &str) -> Result<Option<String>> {
        self.ensure_writable()?;
        validate_key(key)?;
        Ok(self
            .db
            .query_row(
                "SELECT value FROM bridge_checkpoints WHERE namespace=? AND key=?",
                [namespace, key],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub(super) fn compare_and_set_checkpoint(
        &mut self,
        namespace: &str,
        key: &str,
        expected: Option<&str>,
        value: &str,
    ) -> Result<bool> {
        self.ensure_writable()?;
        validate_update(key, expected, value)?;
        bridge::check_idle(&self.db, namespace, key)?;
        self.admit_disk_write((key.len() + value.len()) as u64, false)?;
        // One statement on the FULL-synchronous coordinator. SQLite's default
        // BINARY collation compares the exact string, including embedded NULs.
        let changed = match expected {
            None => self.db.execute(
                "INSERT INTO bridge_checkpoints(namespace,key,value) VALUES(?,?,?)
                 ON CONFLICT(namespace,key) DO NOTHING",
                params![namespace, key, value],
            )?,
            Some(old) => self.db.execute(
                "UPDATE bridge_checkpoints SET value=? WHERE namespace=? AND key=? AND value=?",
                params![value, namespace, key, old],
            )?,
        };
        Ok(changed == 1)
    }
}

impl Api {
    pub(super) fn transition(
        &self,
        metadata: &MetadataMap,
        request: Option<wire::BridgeTransition>,
    ) -> Result<bridge::Transition, Status> {
        let missing = || Status::invalid_argument("missing bridge transition or checkpoint key");
        let q = request.ok_or_else(missing)?;
        let update = q.update.ok_or_else(missing)?;
        let key = update.key.ok_or_else(missing)?;
        self.1.authorize(metadata, &key.namespace)?;
        validate_update(&key.key, update.expected.as_deref(), &update.value).map_err(status)?;
        identifier(&q.task_id).map_err(status)?;
        Ok(bridge::Transition {
            task: q.task_id,
            lease: crate::WorkLease {
                topic: q.topic,
                group: q.group,
                offset: q.offset,
                generation: q.generation,
            },
            change: bridge::Change {
                namespace: key.namespace,
                key: key.key,
                expected: update.expected,
                value: update.value,
            },
        })
    }

    pub(super) async fn bridge_event(
        &self,
        request: Request<wire::BridgeEvent>,
        complete: bool,
    ) -> Result<Response<Offset>, Status> {
        let (metadata, _, q) = request.into_parts();
        let transition = self.transition(&metadata, q.transition)?;
        let publication = q
            .status
            .ok_or_else(|| Status::invalid_argument("missing status"))?;
        let event = decode(&publication.event_json).map_err(status)?;
        if publication.topic == transition.lease.topic
            || publication.owner_service.is_some()
            || event["task_id"] != transition.task
            || event["status"].as_str().is_none_or(|s| s.trim().is_empty())
            || crate::store::terminal_status(&event) != complete
            || (!complete && q.finalization_id.is_some())
        {
            return Err(Status::invalid_argument(
                "invalid status for this transition",
            ));
        }
        if let Some(id) = &q.finalization_id {
            identifier(id).map_err(status)?;
        }
        let mut frame = crate::Frame::new(publication.topic, event, None).map_err(status)?;
        if complete {
            frame.completion = Some(transition.lease);
            frame.finalization_id = q.finalization_id;
        } else {
            frame.progress = Some(transition.lease);
        }
        frame.checkpoint = Some(transition.change);
        let position = crate::publish_frame(self.0.clone(), frame, None, None)
            .await
            .map_err(status)?;
        Ok(Response::new(Offset {
            offset: position.offset,
            partition: position.partition,
        }))
    }
}
