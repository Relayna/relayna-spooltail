//! Private Bridge state. No checkpoint data enters a topic, event index or live feed.
use crate::{Problem, Store, identifier};
use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, params};
use std::{collections::BTreeMap, path::Path};
use subtle::ConstantTimeEq;
use tonic::{Status, metadata::MetadataMap};

const MAX_KEY: usize = 1024;
// Leave room for two values in a 2 MiB RPC. SDK results can expand 6x in JSON.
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

impl Store {
    pub(super) fn read_checkpoint(&self, namespace: &str, key: &str) -> Result<Option<String>> {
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
        validate_key(key)?;
        if value.len() > MAX_VALUE || expected.is_some_and(|old| old.len() > MAX_VALUE) {
            return Err(Problem::Invalid("checkpoint exceeds 900 KiB".into()).into());
        }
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
