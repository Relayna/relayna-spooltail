//! One publisher per active volume. Only verified automatic copies entered
//! into this coordinator's catalog are eligible for automatic removal.
use super::{Capture, Manifest, hex, sync};
use crate::{Broker, access::Access, ha::Receipt};
use anyhow::{Context, Result, ensure};
use ring::digest::{self, SHA256};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

pub(crate) struct Schedule {
    root: PathBuf,
    access: Access,
    interval: Duration,
    keep: usize,
}

impl Schedule {
    pub fn configure(root: &Path, data: &Path, access: Access) -> Result<Self> {
        fn setting(key: &str, default: u64, max: u64) -> Result<u64> {
            let value = match std::env::var(key) {
                Ok(v) => v.parse().with_context(|| format!("invalid {key}"))?,
                Err(std::env::VarError::NotPresent) => default,
                Err(e) => return Err(e.into()),
            };
            ensure!((1..=max).contains(&value), "{key} must be 1..={max}");
            Ok(value)
        }
        Ok(Self {
            root: super::replica_root(root, data)?,
            access,
            interval: Duration::from_secs(setting("SPOOLTAIL_REPLICA_INTERVAL_SECS", 300, 86400)?),
            keep: setting("SPOOLTAIL_REPLICA_KEEP", 3, 1000)? as usize,
        })
    }

    pub async fn run(self, b: Broker) {
        loop {
            if b.stop.is_cancelled() {
                return;
            }
            let result = self.copy(&b).await;
            if let Err(error) = &result {
                eprintln!("HA replica failed: {error:#}");
            }
            let failed = result.is_err();
            if let Err(error) = b
                .run(move |s| {
                    let writer = s.ha.as_mut().context("missing HA writer")?;
                    writer.copying = false;
                    writer.failures += u64::from(failed);
                    Ok(())
                })
                .await
            {
                eprintln!("HA replica status update failed: {error:#}");
            }
            let delay = if failed {
                self.interval.min(Duration::from_secs(10))
            } else {
                self.interval
            };
            tokio::select! {
                _=b.stop.cancelled()=>return,
                _=tokio::time::sleep(delay)=>{},
            }
        }
    }

    async fn copy(&self, b: &Broker) -> Result<()> {
        let root = self.root.clone();
        let manifest = Manifest {
            version: 2,
            point: None,
            tenant: self
                .access
                .tenant()
                .context("missing replica tenant")?
                .to_owned(),
            keys: self.access.fingerprints()?,
            files: Default::default(),
        };
        // A fair write permit drains already admitted appends, including work
        // left by disconnected clients. Hold it only through the snapshot pin.
        let gate = b
            .copy_gate
            .clone()
            .context("missing HA gate")?
            .write_owned()
            .await;
        let capture = b
            .run(move |s| {
                let _gate = gate;
                s.ha.as_mut().context("missing HA writer")?.copying = true;
                Capture::pin(s, &root, manifest)
            })
            .await?;
        let point = capture.manifest.point.clone().context("missing HA point")?;
        let (snapshot, sha256) = tokio::task::spawn_blocking(move || capture.publish()).await??;
        let receipt = Receipt {
            snapshot,
            sha256,
            point,
        };
        let line = serde_json::to_string(&receipt)?;
        b.run(move |s| receipt.record(s)).await?;
        eprintln!("HA replica verified {line}");
        let keep = self.keep;
        while let Some(old) = b.run(move |s| s.copy_at(keep)).await? {
            let dir = self.root.clone();
            let name = tokio::task::spawn_blocking(move || remove_copy(&dir, old)).await??;
            b.run(move |s| {
                s.db.execute("DELETE FROM ha_copies WHERE snapshot=?", [name])?;
                Ok(())
            })
            .await?;
        }
        Ok(())
    }
}

pub(super) fn remove_copy(root: &Path, old: Receipt) -> Result<String> {
    let name = old.snapshot;
    ensure!(
        name.strip_prefix("snapshot-").is_some_and(
            |suffix| !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_alphanumeric())
        ),
        "unexpected automatic replica name"
    );
    ensure!(
        old.sha256.len() == 64 && old.sha256.bytes().all(|b| b.is_ascii_hexdigit()),
        "unexpected automatic replica digest"
    );
    let path = root.join(&name);
    // Hide the verified copy atomically before removing any files. If we
    // crash, its catalog row still identifies the exact directory to finish.
    let retiring = root.join(format!(".retiring-{name}-{}", old.sha256));
    if path.try_exists()? {
        ensure!(!retiring.try_exists()?, "ambiguous retiring replica");
        ensure!(
            path.symlink_metadata()?.is_dir(),
            "unexpected replica file type"
        );
        let bytes = fs::read(path.join("replica.json"))?;
        ensure!(
            hex(digest::digest(&SHA256, &bytes)) == old.sha256,
            "refusing to prune changed replica"
        );
        fs::rename(&path, &retiring)?;
        sync(root)?;
    }
    if retiring.try_exists()? {
        ensure!(
            retiring.symlink_metadata()?.is_dir(),
            "unexpected retiring file type"
        );
        fs::remove_dir_all(retiring)?;
    }
    sync(root)?;
    Ok(name)
}
