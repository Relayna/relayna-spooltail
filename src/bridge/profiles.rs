//! Named SDK service queues. Limits apply to a work group across partitions,
//! independently of the optional owner_service on published tasks.
use crate::{Store, identifier};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, Transaction, params};
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    pub namespace: String,
    pub deployment: String,
    pub group: String,
    pub max_in_flight: Option<u32>,
    pub max_claims_per_minute: Option<u32>,
    pub max_wakes_per_minute: Option<u32>,
    pub webhook_secret: Option<String>,
}

#[derive(Default)]
pub(crate) struct Profiles(pub BTreeMap<String, Profile>);

fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
}

impl Profiles {
    pub fn load(file: &Path, authorized: impl Fn(&str) -> bool) -> Result<Self> {
        let data = std::fs::read(file).context("read Bridge profiles")?;
        let profiles: BTreeMap<String, Profile> = serde_json::from_slice(&data)
            .map_err(|_| anyhow::anyhow!("invalid Bridge profiles JSON"))?;
        ensure!(
            (1..=64).contains(&profiles.len()),
            "expected 1 to 64 Bridge profiles"
        );
        for (service, p) in &profiles {
            ensure!(
                valid_name(service) && valid_name(&p.deployment),
                "invalid Bridge service or deployment"
            );
            identifier(&p.group)?;
            ensure!(
                authorized(&p.namespace),
                "unknown checkpoint namespace in Bridge profiles"
            );
            ensure!(
                p.max_in_flight != Some(0)
                    && p.max_claims_per_minute != Some(0)
                    && p.max_wakes_per_minute != Some(0),
                "Bridge limits must be positive"
            );
            if let Some(secret) = &p.webhook_secret {
                ensure!(
                    (32..=256).contains(&secret.len())
                        && secret.bytes().all(|c| c.is_ascii_graphic()),
                    "invalid Bridge webhook secret"
                );
            }
            ensure!(
                p.webhook_secret.is_some() == p.max_wakes_per_minute.is_some(),
                "configure webhook_secret and max_wakes_per_minute together"
            );
        }
        Ok(Self(profiles))
    }

    pub fn queue(&self, topic: &str, group: &str) -> Option<&Profile> {
        self.0
            .get(topic.strip_suffix(".tasks")?)
            .filter(|p| p.group == group)
    }

    pub fn has_hooks(&self) -> bool {
        self.0.values().any(|p| p.webhook_secret.is_some())
    }
}

impl Profile {
    pub fn prefix(&self, service: &str) -> String {
        format!("relayna:bridge:{}:{service}:", self.deployment)
    }

    pub fn active(&self, db: &Connection, topic: &str, at: i64) -> Result<u32> {
        Ok(db.query_row("SELECT COUNT(*) FROM leases WHERE topic=? AND name=? AND state='pending' AND visible_at>?",
            params![topic,self.group,at],|r|r.get(0))?)
    }

    pub fn window(&self, db: &Connection, topic: &str, at: i64) -> Result<(u32, Option<i64>)> {
        Ok(db.query_row(
            "SELECT COUNT(*),MIN(at)+60000 FROM bridge_claims WHERE topic=? AND name=? AND at>?",
            params![topic, self.group, at - 60000],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }

    pub fn rate_reset(&self, db: &Connection, topic: &str, at: i64) -> Result<Option<i64>> {
        let Some(limit) = self.max_claims_per_minute else {
            return Ok(None);
        };
        let (count, reset) = self.window(db, topic, at)?;
        Ok(if count >= limit { reset } else { None })
    }

    pub fn full(&self, db: &Connection, topic: &str, at: i64) -> Result<bool> {
        if let Some(max) = self.max_in_flight
            && self.active(db, topic, at)? >= max
        {
            return Ok(true);
        }
        Ok(self.rate_reset(db, topic, at)?.is_some())
    }

    pub fn claimed(&self, tx: &Transaction<'_>, topic: &str, offset: i64, at: i64) -> Result<()> {
        if self.max_claims_per_minute.is_some() {
            tx.execute(
                "DELETE FROM bridge_claims WHERE topic=? AND name=? AND at<=?",
                params![topic, self.group, at - 60000],
            )?;
            tx.execute(
                "INSERT INTO bridge_claims VALUES(?,?,?)",
                params![topic, self.group, at],
            )?;
        }
        if self.webhook_secret.is_some() {
            self.consume_signal(tx, topic, offset, at)?;
        }
        Ok(())
    }
}

impl Store {
    pub fn configure_profiles(&mut self, profiles: Profiles) -> Result<()> {
        for (service, profile) in &profiles.0 {
            crate::lifecycle::check_group(&self.db, &format!("{service}.tasks"), &profile.group)?;
        }
        self.db.execute_batch("CREATE INDEX IF NOT EXISTS bridge_active ON leases(topic,name,visible_at) WHERE state='pending';")?;
        if profiles.has_hooks() {
            super::enable_signal_cleanup(&self.db)?;
        }
        if self.activity.is_some() {
            profiles.init_monitor(&self.db)?;
        }
        self.profiles = profiles;
        Ok(())
    }
}
