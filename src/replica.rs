//! Online, point-in-time replicas. Pin file descriptors and lengths under
//! the store lock so packing, retirement and later appends cannot change
//! the captured prefix while the bulk journal copy runs.
use crate::{
    Broker, Problem, Reply, Store,
    access::Access,
    ha::{self, Mode},
    journal::{partition_dir, segment_path},
    packing::packed_path,
};
use anyhow::{Context, Result, ensure};
use axum::{Json, Router, extract::State, routing::post};
use ring::digest::{self, SHA256};
use rusqlite::{Connection, backup::NO_PROGRESS};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
};
use tempfile::TempDir;

pub(crate) mod continuous;
#[cfg(test)]
mod tests;

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    point: Option<ha::Point>,
    tenant: String,
    keys: [Vec<u8>; 2],
    files: BTreeMap<PathBuf, String>,
}

struct Capture {
    staging: TempDir,
    manifest: Manifest,
    journals: Vec<(PathBuf, std::io::Take<File>)>,
    _lock: File,
}

fn hex(digest: digest::Digest) -> String {
    digest.as_ref().iter().map(|v| format!("{v:02x}")).collect()
}

fn transfer(mut reader: impl Read, mut writer: impl Write) -> Result<String> {
    let mut hash = digest::Context::new(&SHA256);
    let mut buf = [0; 65536];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            return Ok(hex(hash.finish()));
        }
        hash.update(&buf[..n]);
        writer.write_all(&buf[..n])?;
    }
}

fn sync(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

fn private_directory(parent: &Path, prefix: &str) -> Result<TempDir> {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    Ok(builder.prefix(prefix).tempdir_in(parent)?)
}

fn busy() -> Problem {
    Problem::Conflict("snapshot busy, retry after in-flight writes finish".into())
}

pub(crate) fn replica_root(root: &Path, data: &Path) -> Result<PathBuf> {
    let root = root.canonicalize()?;
    let data = data.canonicalize()?;
    ensure!(
        root.is_dir() && !root.starts_with(&data) && !data.starts_with(&root),
        "replicas require a separate directory"
    );
    Ok(root)
}

pub(crate) fn routes(
    app: Router<Broker>,
    access: &Access,
    root: Option<&Path>,
    data: &Path,
) -> Result<Router<Broker>> {
    let Some(root) = root else { return Ok(app) };
    let root = replica_root(root, data)?;
    let keys = access.fingerprints()?;
    let tenant = access
        .tenant()
        .context("missing replica tenant")?
        .to_owned();
    Ok(app.route(
        "/replicas",
        post(move |State(broker): State<Broker>| async move {
            let capture = broker
                .run(move |store| {
                    Capture::pin(
                        store,
                        &root,
                        Manifest {
                            version: 1,
                            point: None,
                            tenant,
                            keys,
                            files: BTreeMap::new(),
                        },
                    )
                })
                .await?;
            let (name, pin) = tokio::task::spawn_blocking(move || capture.publish())
                .await
                .context("copy replica")??;
            Reply::Ok(Json(json!({"snapshot": name, "sha256": pin})))
        }),
    ))
}

impl Capture {
    fn pin(store: &Store, root: &Path, mut manifest: Manifest) -> Result<Self> {
        store.ensure_writable()?;
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("replica.lock"))?;
        lock.try_lock().map_err(|_| busy())?;
        if store
            .db
            .query_row("SELECT EXISTS(SELECT 1 FROM appending)", [], |r| {
                r.get::<_, bool>(0)
            })?
        {
            return Err(busy().into());
        }
        manifest.point = store.capture_point()?;
        if manifest.point.is_some() {
            manifest.version = 2;
        }
        let staging = private_directory(root, ".pending-")?;
        // A crash during capture must leave a directory that cannot start as a broker.
        File::create_new(staging.path().join("replica.json"))?.sync_all()?;
        sync(staging.path())?;
        let mut capture = Self {
            staging,
            manifest,
            journals: Vec::new(),
            _lock: lock,
        };
        capture.database(&store.db, Path::new("index.sqlite"))?;
        for partition in store.partition_ids() {
            let active = store
                .journal(partition)?
                .try_lock()
                .map_err(|_| busy())?
                .active_segment();
            if store.split.is_some() {
                let path = PathBuf::from(format!("partition-indexes/{partition}.sqlite"));
                let db = Connection::open_with_flags(
                    store.data_dir().join(&path),
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )?;
                capture.database(&db, &path)?;
            }
            let dir = partition_dir(Path::new(""), partition);
            for id in 0..=active {
                let path = match store.packed.get(&(partition, id)) {
                    Some(0) => continue, // Retired. Only the coordinator receipt survives.
                    Some(_) => packed_path(&dir, id),
                    None => segment_path(&dir, id),
                };
                let file = File::open(store.data_dir().join(&path))?;
                let len = file.metadata()?.len();
                capture.journals.push((path, file.take(len)));
            }
        }
        Ok(capture)
    }

    fn database(&mut self, db: &Connection, path: &Path) -> Result<()> {
        let dst = self.staging.path().join(path);
        fs::create_dir_all(dst.parent().unwrap())?;
        db.backup("main", &dst, NO_PROGRESS)?;
        self.manifest.files.insert(path.to_owned(), String::new());
        Ok(())
    }

    fn publish(mut self) -> Result<(String, String)> {
        let stage = self.staging.path();
        let root = stage.parent().unwrap();
        for (path, checksum) in &mut self.manifest.files {
            let file = File::open(stage.join(path))?;
            file.sync_all()?;
            *checksum = transfer(file, std::io::sink())?;
        }
        for (path, mut reader) in self.journals {
            let dst = stage.join(&path);
            fs::create_dir_all(dst.parent().unwrap())?;
            let file = File::create_new(dst)?;
            let checksum = transfer(&mut reader, &file)?;
            ensure!(reader.limit() == 0, "short journal while copying replica");
            file.sync_all()?;
            self.manifest.files.insert(path, checksum);
        }
        if self.manifest.point.is_some() {
            // Read back the durable copy before advertising it for failover.
            for (path, expected) in &self.manifest.files {
                let actual = transfer(File::open(stage.join(path))?, std::io::sink())?;
                ensure!(&actual == expected, "replica read-back mismatch");
            }
        }
        let bytes = serde_json::to_vec(&self.manifest)?;
        let pin = hex(digest::digest(&SHA256, &bytes));
        let mut manifest = File::options()
            .write(true)
            .open(stage.join("replica.json"))?;
        manifest.write_all(&bytes)?;
        manifest.sync_all()?;
        if self.manifest.point.is_some() {
            ensure!(
                fs::read(stage.join("replica.json"))? == bytes,
                "replica manifest read-back mismatch"
            );
        }
        sync_tree(stage)?;
        let name = format!(
            "snapshot-{}",
            stage
                .file_name()
                .unwrap()
                .to_string_lossy()
                .trim_start_matches(".pending-")
        );
        fs::rename(stage, root.join(&name))?;
        sync(root)?;
        Ok((name, pin))
    }
}

fn sync_tree(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            sync_tree(&entry.path())?;
        }
    }
    sync(dir)
}

// Expire attempts only after journal and Bridge recovery. Keep durable
// positions, deferrals, completion receipts and monotonic counters intact.
pub(crate) fn fence_attempts(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    tx.execute_batch(
        "UPDATE leases SET visible_at=0 WHERE state='pending';
        DELETE FROM stream_assignments;
        DELETE FROM stream_members;",
    )?;
    Ok(())
}

pub(crate) fn restore(snapshot: &Path, pin: &str, dst: &Path, access: &Access) -> Result<()> {
    restore_checked(snapshot, pin, dst, access, None)
}

pub(crate) fn restore_checked(
    snapshot: &Path,
    pin: &str,
    dst: &Path,
    access: &Access,
    policy: Option<(&str, u64)>,
) -> Result<()> {
    ensure!(!dst.try_exists()?, "restore requires a new directory");
    ha::check_layout(dst)?;
    let bytes = fs::read(snapshot.join("replica.json"))?;
    ensure!(
        hex(digest::digest(&SHA256, &bytes)) == pin,
        "replica manifest digest mismatch"
    );
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    ensure!(
        Some(manifest.tenant.as_str()) == access.tenant(),
        "wrong replica tenant"
    );
    let role = match (manifest.version, &manifest.point, policy) {
        (1, None, None) => Mode::Normal,
        (2, Some(point), Some((cluster, limit))) => {
            point.validate(cluster, limit, crate::subscriptions::now()?)?;
            Mode::Restore(cluster)
        }
        _ => anyhow::bail!("replica version mismatch, HA copies require restore-ha"),
    };
    ensure!(
        access
            .fingerprints()?
            .iter()
            .all(|key| !manifest.keys.contains(key)),
        "restore requires fresh operator and worker keys"
    );
    let parent = dst
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let stage = private_directory(parent, ".restore-")?;
    ensure!(
        manifest.files.contains_key(Path::new("index.sqlite")),
        "missing coordinator"
    );
    for (path, checksum) in manifest.files {
        ensure!(
            path.components()
                .all(|part| matches!(part, Component::Normal(_))),
            "invalid replica path"
        );
        let target = stage.path().join(&path);
        fs::create_dir_all(target.parent().unwrap())?;
        let out = File::create_new(target)?;
        let actual = transfer(File::open(snapshot.join(&path))?, &out)?;
        ensure!(actual == checksum, "replica checksum mismatch");
        out.sync_all()?;
    }
    // Recover under the writer lock in isolation before publishing the directory.
    let mut store = Store::open_as(stage.path(), None, access, role)?;
    let tx = store.db.transaction()?;
    if let (Some(point), Some((id, limit))) = (&manifest.point, policy) {
        let epoch: i64 =
            tx.query_row("SELECT epoch FROM ha_writer WHERE id=1", [], |r| r.get(0))?;
        ensure!(
            epoch == point.epoch && ha::high_water(&tx)? == point.high_water,
            "recovered HA point mismatch"
        );
        point.validate(id, limit, crate::subscriptions::now()?)?;
        // A recovered timeline never manages copies from the original volume.
        tx.execute("DELETE FROM ha_copies", [])?;
    }
    // Rollback of the mounted Secret must not grant old clients access to a
    // timeline where offsets and generations could be allocated again.
    for fingerprint in manifest.keys {
        tx.execute("INSERT INTO retired_broker_keys VALUES(?)", [fingerprint])?;
    }
    fence_attempts(&tx)?;
    tx.commit()?;
    drop(store);
    sync_tree(stage.path())?;
    fs::rename(stage.path(), dst)?;
    sync(parent)
}
