//! The exclusive disk attachment fences hosts. The writer lock serializes
//! processes on that disk. The epoch records takeovers on this volume.
use crate::{Broker, Reply, Store, identifier, subscriptions::now};
use anyhow::{Context, Result, ensure};
use axum::{Json, extract::State};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{fmt::Write, path::Path, time::Instant};

#[derive(Clone, Copy)]
pub(crate) enum Mode<'a> {
    Normal,
    Standby,
    Init(&'a str),
    Candidate(&'a str),
    Restore(&'a str),
}

impl Mode<'_> {
    pub fn check(self, db: &Connection) -> Result<()> {
        let enrolled = db.table_exists(Some(rusqlite::MAIN_DB), c"ha_writer")?;
        match self {
            Self::Normal | Self::Standby => {
                ensure!(!enrolled, "enrolled volume requires spooltail ha")
            }
            Self::Init(_) if !enrolled => (),
            Self::Init(id) | Self::Candidate(id) | Self::Restore(id) => {
                ensure!(enrolled, "HA volume has not been initialized");
                let saved: String =
                    db.query_row("SELECT cluster FROM ha_writer WHERE id=1", [], |r| r.get(0))?;
                ensure!(id == saved, "wrong HA cluster");
            }
        }
        Ok(())
    }
}

// Helm supports both the original PVC root and a dedicated subdirectory.
// A path change or restore must never create a second database beside the first.
pub(crate) fn check_layout(dir: &Path) -> Result<()> {
    ensure!(
        !dir.join("broker/index.sqlite").try_exists()?,
        "existing broker uses the broker subdirectory"
    );
    if dir.ends_with("broker")
        && let Some(parent) = dir.parent()
    {
        ensure!(
            !parent.join("index.sqlite").try_exists()?,
            "existing broker uses the volume root"
        );
    }
    Ok(())
}

pub(crate) fn cluster(id: &str) -> Result<&str> {
    identifier(id)?;
    ensure!(
        id.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            && !id.starts_with('-'),
        "invalid HA cluster name"
    );
    Ok(id)
}

pub(crate) fn initialize(store: &mut Store, id: &str) -> Result<()> {
    let tx = store.db.transaction()?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS ha_writer(
            id INTEGER PRIMARY KEY CHECK(id=1), cluster TEXT NOT NULL,
            epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>=0)
         );
         CREATE TABLE IF NOT EXISTS ha_copies(
            id INTEGER PRIMARY KEY, snapshot TEXT UNIQUE NOT NULL, sha256 TEXT NOT NULL,
            captured_ms INTEGER NOT NULL, epoch INTEGER NOT NULL, high_water INTEGER NOT NULL
         );",
    )?;
    tx.execute("INSERT OR IGNORE INTO ha_writer VALUES(1,?,0)", [id])?;
    tx.commit()?;
    Ok(())
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Point {
    pub cluster: String,
    pub epoch: i64,
    pub captured_ms: i64,
    pub high_water: i64,
}

impl Point {
    pub fn validate(&self, id: &str, max_age: u64, at: i64) -> Result<()> {
        ensure!(
            self.cluster == id && self.epoch > 0,
            "wrong HA cluster or epoch"
        );
        ensure!(
            max_age > 0
                && self.captured_ms > 0
                && self.captured_ms <= at
                && (at - self.captured_ms) as u64 <= max_age.saturating_mul(1000),
            "HA copy too old or captured in the future"
        );
        Ok(())
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct Receipt {
    pub snapshot: String,
    pub sha256: String,
    #[serde(flatten)]
    pub point: Point,
}

impl Receipt {
    pub fn record(&self, store: &Store) -> Result<()> {
        store.db.execute(
            "INSERT INTO ha_copies(snapshot,sha256,captured_ms,epoch,high_water) VALUES(?,?,?,?,?)",
            params![
                self.snapshot,
                self.sha256,
                self.point.captured_ms,
                self.point.epoch,
                self.point.high_water
            ],
        )?;
        Ok(())
    }
}

pub(crate) struct Writer {
    pub cluster: String,
    pub epoch: i64,
    pub recovery_ms: u64,
    pub failures: u64,
    pub copying: bool,
}

pub(crate) fn promote(tx: &Transaction<'_>, id: &str, started: Instant) -> Result<Writer> {
    let epoch = tx.query_row(
        "UPDATE ha_writer SET epoch=epoch+1 WHERE id=1 AND cluster=? RETURNING epoch",
        [id],
        |r| r.get(0),
    )?;
    Ok(Writer {
        cluster: id.to_owned(),
        epoch,
        recovery_ms: started.elapsed().as_millis() as u64,
        failures: 0,
        copying: false,
    })
}

pub(crate) fn high_water(db: &Connection) -> Result<i64> {
    Ok(
        db.query_row("SELECT COALESCE(MAX(offset),0) FROM records", [], |r| {
            r.get(0)
        })?,
    )
}

impl Store {
    pub fn capture_point(&self) -> Result<Option<Point>> {
        self.ha
            .as_ref()
            .map(|writer| {
                Ok(Point {
                    cluster: writer.cluster.clone(),
                    epoch: writer.epoch,
                    captured_ms: now()?,
                    high_water: high_water(&self.db)?,
                })
            })
            .transpose()
    }

    pub fn copy_at(&self, skip: usize) -> Result<Option<Receipt>> {
        let writer = self.ha.as_ref().context("missing HA writer")?;
        let receipt = self
            .db
            .query_row(
                "SELECT snapshot,sha256,captured_ms,epoch,high_water FROM ha_copies
             ORDER BY id DESC LIMIT 1 OFFSET ?",
                [i64::try_from(skip)?],
                |r| {
                    Ok(Receipt {
                        snapshot: r.get(0)?,
                        sha256: r.get(1)?,
                        point: Point {
                            cluster: writer.cluster.clone(),
                            captured_ms: r.get(2)?,
                            epoch: r.get(3)?,
                            high_water: r.get(4)?,
                        },
                    })
                },
            )
            .optional()?;
        Ok(receipt)
    }
}

#[derive(Serialize)]
struct Status {
    cluster: String,
    writer_epoch: i64,
    recovery_ms: u64,
    copying: bool,
    failures: u64,
    high_water: i64,
    latest: Option<Receipt>,
    age_seconds: Option<u64>,
    lag_offsets: Option<i64>,
}

fn status(store: &Store) -> Result<Status> {
    let writer = store.ha.as_ref().context("missing HA writer")?;
    let latest = store.copy_at(0)?;
    let high_water = high_water(&store.db)?;
    let at = now()?;
    Ok(Status {
        cluster: writer.cluster.clone(),
        writer_epoch: writer.epoch,
        recovery_ms: writer.recovery_ms,
        copying: writer.copying,
        failures: writer.failures,
        high_water,
        age_seconds: latest
            .as_ref()
            .map(|c| at.saturating_sub(c.point.captured_ms).max(0) as u64 / 1000),
        lag_offsets: latest.as_ref().map(|c| high_water - c.point.high_water),
        latest,
    })
}

pub(crate) async fn inspect(State(b): State<Broker>) -> Reply {
    Ok(Json(json!(b.run(|s| status(s)).await?)))
}

pub(crate) async fn metrics(b: &Broker, text: &mut String) -> Result<()> {
    let s = b.run(|s| status(s)).await?;
    for (name, value) in [
        ("writer_epoch", s.writer_epoch as i128),
        ("recovery_milliseconds", s.recovery_ms as i128),
        ("replica_available", i128::from(s.latest.is_some())),
        ("replica_age_seconds", s.age_seconds.map_or(-1, i128::from)),
        ("replica_lag_offsets", s.lag_offsets.map_or(-1, i128::from)),
        ("replica_copying", i128::from(s.copying)),
    ] {
        writeln!(
            text,
            "# TYPE spooltail_ha_{name} gauge\nspooltail_ha_{name} {value}"
        )?;
    }
    writeln!(
        text,
        "# TYPE spooltail_ha_replica_failures_total counter\nspooltail_ha_replica_failures_total {}",
        s.failures
    )?;
    Ok(())
}
