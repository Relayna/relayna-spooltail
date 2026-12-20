//! One trust domain per broker. The operator and worker keys are independent
//! of the namespace credentials carried by private checkpoint RPCs.
use crate::identifier;
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
};
use rusqlite::{Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::json;
use std::{path::Path, sync::Arc};
use subtle::ConstantTimeEq;
use tonic::Status;

#[cfg(test)]
pub(crate) mod tests;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Keys {
    tenant: String,
    operator: String,
    worker: String,
}

#[derive(Clone, Default)]
pub(crate) struct Access(Option<Arc<Keys>>);

#[derive(Clone)]
struct Worker;

impl Access {
    pub fn from_env() -> Result<Self> {
        Self::load(
            std::env::var_os("SPOOLTAIL_ACCESS_FILE")
                .as_deref()
                .map(Path::new),
        )
    }

    pub fn fingerprints(&self) -> Result<[Vec<u8>; 2]> {
        let keys = self.0.as_ref().context("replicas require broker access")?;
        Ok([&keys.worker, &keys.operator].map(|key| {
            ring::digest::digest(&ring::digest::SHA256, key.as_bytes())
                .as_ref()
                .to_vec()
        }))
    }

    pub fn load(path: Option<&Path>) -> Result<Self> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        let raw = std::fs::read(path).context("read broker access file")?;
        let keys: Keys = serde_json::from_slice(&raw)
            .map_err(|_| anyhow::anyhow!("expected tenant, operator and worker in access file"))?;
        identifier(&keys.tenant)?;
        ensure!(keys.operator != keys.worker, "broker keys must be distinct");
        for key in [&keys.operator, &keys.worker] {
            ensure!(
                (32..=256).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic()),
                "broker keys must be 32..256 printable ASCII bytes without spaces"
            );
        }
        Ok(Self(Some(Arc::new(keys))))
    }

    pub fn tenant(&self) -> Option<&str> {
        self.0.as_ref().map(|keys| keys.tenant.as_str())
    }

    // A missing Secret on redeployment must never reopen a protected volume
    // anonymously. Secrets stay outside the coordinator and journal.
    pub fn bind_volume(&self, db: &Connection, standby: bool) -> Result<()> {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS broker_tenant (
            id INTEGER PRIMARY KEY CHECK(id=1), tenant TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS retired_broker_keys (
            fingerprint BLOB PRIMARY KEY
        ) WITHOUT ROWID;",
        )?;
        let saved: Option<String> = db
            .query_row("SELECT tenant FROM broker_tenant WHERE id=1", [], |r| {
                r.get(0)
            })
            .optional()?;
        if saved.is_some() || standby {
            ensure!(
                saved.is_some() && saved.as_deref() == self.tenant(),
                "volume requires matching broker tenant"
            );
        } else if let Some(tenant) = self.tenant() {
            db.execute("INSERT INTO broker_tenant VALUES(1,?)", [tenant])?;
        }
        if self.tenant().is_some() {
            for fingerprint in self.fingerprints()? {
                ensure!(
                    !db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM retired_broker_keys WHERE fingerprint=?)",
                        [fingerprint],
                        |r| r.get::<_, bool>(0)
                    )?,
                    "cannot reuse credentials retired by replica recovery"
                );
            }
        }
        Ok(())
    }

    pub fn protect<S: Clone + Send + Sync + 'static>(&self, app: Router<S>) -> Router<S> {
        match &self.0 {
            Some(keys) => app.layer(from_fn_with_state(keys.clone(), require_operator)),
            None => app,
        }
    }

    pub fn intercept(&self, mut request: tonic::Request<()>) -> Result<tonic::Request<()>, Status> {
        if let Some(keys) = &self.0 {
            let mut values = request.metadata().get_all("x-spooltail-token").iter();
            let value = values.next().map(|v| v.as_bytes()).unwrap_or_default();
            let operator = keys.operator.as_bytes().ct_eq(value);
            let worker = keys.worker.as_bytes().ct_eq(value);
            if values.next().is_some() || !bool::from(operator | worker) {
                return Err(Status::unauthenticated("invalid broker credentials"));
            }
            if bool::from(worker) {
                request.extensions_mut().insert(Worker);
            }
        }
        Ok(request)
    }
}

pub(crate) fn operator<T>(request: &tonic::Request<T>) -> Result<(), Status> {
    if request.extensions().get::<Worker>().is_some() {
        return Err(Status::permission_denied("operator key required"));
    }
    Ok(())
}

async fn require_operator(State(keys): State<Arc<Keys>>, request: Request, next: Next) -> Response {
    let mut headers = request.headers().get_all(AUTHORIZATION).iter();
    let token = headers
        .next()
        .and_then(|v| v.as_bytes().strip_prefix(b"Bearer "));
    if headers.next().is_some()
        || !bool::from(keys.operator.as_bytes().ct_eq(token.unwrap_or_default()))
    {
        return (
            StatusCode::UNAUTHORIZED,
            [("www-authenticate", "Bearer")],
            Json(json!({"code":"unauthenticated","error":"operator key required"})),
        )
            .into_response();
    }
    next.run(request).await
}
