//! Fixed three-voter, single-writer replicated register. A ballot belongs to
//! one slot, and proposals within it form a serial chain of complete images.
//! Each prepare quorum intersects every earlier write quorum. Copy its newest
//! accepted image before serving, even if that write's response was lost.
mod image;
#[cfg(test)]
mod tests;
mod transport;

use crate::{Broker, Store, access::Access, ha, replica};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    fs::{self, File},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    cluster: String,
    node: usize,
    peers: [SocketAddr; 3],
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
}

#[derive(Copy, Clone, Serialize, Deserialize, PartialEq, Eq, Debug)]
enum Op {
    Status,
    Prepare,
    Accept,
    Probe,
}

#[derive(Serialize, Deserialize)]
struct Packet {
    domain: String,
    id: usize,
    op: Op,
    promise: i64,
    stamp: (i64, i64),
    ok: bool,
    version: String,
    #[serde(skip)]
    data: Vec<u8>,
}

struct Voter {
    db: Connection,
    contact: Instant,
}

struct Node {
    config: Config,
    domain: String,
    tls: transport::Transport,
    voter: Mutex<Voter>,
    _lock: File,
}

pub(crate) struct Leader {
    node: Arc<Node>,
    ballot: i64,
    sequence: Mutex<i64>,
    bytes: AtomicUsize,
}

impl Node {
    fn open(config: Config, root: &Path, access: &Access, init: bool) -> Result<Self> {
        ha::cluster(&config.cluster)?;
        let peers = config.peers;
        ensure!(
            config.node < 3
                && peers.iter().enumerate().all(|(i, p)| p.port() > 0
                    && !p.ip().is_unspecified()
                    && !peers[..i].contains(p)),
            "expected three distinct voters and node 0..2"
        );
        let tenant = access.tenant().context("cluster requires broker access")?;
        // Wire/storage compatibility is explicit, independent of patch versions.
        let domain = serde_json::to_string(&(1, &config.cluster, tenant, peers))?;
        let tls = transport::Transport::new(&config)?;
        if init {
            fs::create_dir_all(root)?;
            ensure!(
                fs::read_dir(root)?.next().is_none(),
                "cluster-init requires an empty directory"
            );
        }
        let lock = File::options()
            .read(true)
            .write(true)
            .create(init)
            .truncate(false)
            .open(root.join("writer.lock"))?;
        lock.try_lock().context("voter already running")?;
        let path = root.join("quorum.sqlite");
        ensure!(init || path.is_file(), "missing voter database");
        let db = Connection::open(path)?;
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA journal_mode=DELETE;")?;
        if init {
            // Older single-volume binaries already refuse directories carrying
            // this marker. A voter is never a directly usable broker volume.
            File::create_new(root.join("replica.json"))?.sync_all()?;
            db.execute_batch(
                "CREATE TABLE voter(
                id INTEGER PRIMARY KEY, domain TEXT, promise INTEGER,
                ballot INTEGER, seq INTEGER, image BLOB, checksum INTEGER,
                workspace TEXT
            );",
            )?;
            db.execute(
                "INSERT INTO voter VALUES(?,?,0,0,0,x'',0,NULL)",
                params![config.node as i64, domain],
            )?;
            File::open(root)?.sync_all()?;
        }
        let valid: bool = db.query_row(
            "SELECT id=? AND domain=? AND promise>=ballot FROM voter",
            params![config.node as i64, domain],
            |r| r.get(0),
        )?;
        ensure!(valid, "voter identity or membership changed");
        let voter = Voter {
            db,
            contact: Instant::now(),
        };
        voter.image()?;
        Ok(Self {
            config,
            domain,
            tls,
            voter: Mutex::new(voter),
            _lock: lock,
        })
    }

    fn packet(&self, op: Op, promise: i64) -> Packet {
        Packet {
            op,
            id: self.config.node,
            domain: self.domain.clone(),
            promise,
            stamp: (0, 0),
            ok: false,
            data: Vec::new(),
            version: env!("CARGO_PKG_VERSION").into(),
        }
    }

    // Acknowledgements follow the FULL-synchronous SQLite commit. The same
    // mutex covers local proposals, incoming prepares and heartbeat replies.
    fn apply(&self, q: &Packet) -> Result<Packet> {
        let mut voter = self.voter.lock().unwrap();
        let (promise, stamp) = voter.state()?;
        let mut reply = self.packet(q.op, promise);
        reply.stamp = stamp;
        if q.op != Op::Status {
            ensure!(
                q.promise % 3 == q.id as i64 && q.promise >= 3,
                "invalid ballot owner"
            );
        }
        match q.op {
            Op::Prepare if q.promise > promise => {
                voter
                    .db
                    .execute("UPDATE voter SET promise=?", [q.promise])?;
                reply.data = voter.image()?;
            }
            Op::Accept
                if q.promise >= promise
                    && q.stamp.0 == q.promise
                    && q.stamp > stamp
                    && !q.data.is_empty() =>
            {
                voter.db.execute(
                    "UPDATE voter SET promise=?1,ballot=?1,seq=?2,image=?3,checksum=?4",
                    params![q.promise, q.stamp.1, q.data, crc32fast::hash(&q.data)],
                )?;
                reply.stamp = q.stamp;
            }
            Op::Probe if q.promise == promise && q.stamp == stamp => {}
            Op::Status => {
                reply.ok = true;
                return Ok(reply);
            }
            _ => return Ok(reply),
        }
        voter.contact = Instant::now();
        reply.ok = true;
        reply.promise = q.promise;
        Ok(reply)
    }

    fn peers(&self, q: &Packet) -> Vec<Packet> {
        thread::scope(|scope| {
            let requests: Vec<_> = (0..3)
                .filter(|&id| id != self.config.node)
                .map(|id| scope.spawn(move || self.exchange(id, q)))
                .collect();
            requests
                .into_iter()
                .filter_map(|r| r.join().unwrap().ok())
                .collect()
        })
    }

    fn elect(self: &Arc<Self>) -> Result<(Arc<Leader>, Vec<u8>)> {
        let mut highest = 0;
        let delay = Duration::from_millis(3200 + self.config.node as u64 * 500);
        loop {
            thread::sleep(Duration::from_millis(100));
            {
                let voter = self.voter.lock().unwrap();
                if voter.contact.elapsed() < delay {
                    continue;
                }
                highest = highest.max(voter.state()?.0);
            }
            let ballot = (highest / 3 + 1) * 3 + self.config.node as i64;
            let q = self.packet(Op::Prepare, ballot);
            let mut best = self.apply(&q)?;
            if !best.ok {
                continue;
            }
            let mut majority = false;
            for reply in self.peers(&q) {
                highest = highest.max(reply.promise);
                if reply.ok {
                    majority = true;
                    if reply.stamp > best.stamp {
                        best = reply
                    }
                }
            }
            if majority {
                return Ok((
                    Arc::new(Leader {
                        node: self.clone(),
                        ballot,
                        sequence: Mutex::new(0),
                        bytes: AtomicUsize::new(0),
                    }),
                    best.data,
                ));
            }
        }
    }
}

impl Voter {
    fn state(&self) -> Result<(i64, (i64, i64))> {
        Ok(self
            .db
            .query_row("SELECT promise,ballot,seq FROM voter", [], |r| {
                Ok((r.get(0)?, (r.get(1)?, r.get(2)?)))
            })?)
    }
    fn image(&self) -> Result<Vec<u8>> {
        let (bytes, crc): (Vec<u8>, u32) =
            self.db
                .query_row("SELECT image,checksum FROM voter", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
        ensure!(
            crc32fast::hash(&bytes) == crc,
            "voter image checksum mismatch"
        );
        Ok(bytes)
    }
}

impl Leader {
    // Also a read barrier. A superseded leader cannot answer from a stale
    // local cache. Repair returning voters without assigning a new sequence.
    fn replicate(&self, sequence: &mut i64, image: Option<(Vec<u8>, usize)>) -> Result<()> {
        let node = &self.node;
        let mut q = node.packet(Op::Probe, self.ballot);
        if let Some((data, size)) = image {
            self.bytes.store(size, Ordering::Relaxed);
            *sequence += 1;
            q.op = Op::Accept;
            q.data = data;
        }
        q.stamp = (self.ballot, *sequence);
        ensure!(node.apply(&q)?.ok, "leader superseded");
        let replies = node.peers(&q);
        let mut majority = replies.iter().any(|p| p.ok);
        for peer in replies
            .iter()
            .filter(|p| !p.ok && p.promise <= self.ballot && p.stamp < q.stamp)
        {
            q.op = Op::Accept;
            q.data = node.voter.lock().unwrap().image()?;
            majority |= node.exchange(peer.id, &q).is_ok_and(|r| r.ok);
        }
        ensure!(majority, "no majority");
        Ok(())
    }

    pub(crate) fn near_limit(&self) -> bool {
        self.bytes.load(Ordering::Relaxed) >= image::LIMIT * 3 / 4
    }

    pub(crate) fn activate(self: &Arc<Self>, store: &mut Store) -> Result<()> {
        let tx = store.db.transaction()?;
        replica::fence_attempts(&tx)?;
        tx.commit()?;
        self.replicate(
            &mut self.sequence.lock().unwrap(),
            Some(image::capture(store)?),
        )?;
        let leader = self.clone();
        thread::spawn(move || {
            loop {
                thread::sleep(Duration::from_millis(300));
                let mut seq = leader.sequence.lock().unwrap();
                fence(leader.replicate(&mut seq, None));
            }
        });
        Ok(())
    }
}

// Never allow another request or a pending stream notification to observe
// speculative state after ambiguous persistence or a lost majority.
fn fence<T>(result: Result<T>) -> T {
    result.unwrap_or_else(|err| {
        eprintln!("cluster writer fenced: {err:#}");
        std::process::exit(75)
    })
}

impl Broker {
    // The gate lives on the blocking thread through quorum acceptance,
    // including when the client disconnects or its async task is cancelled.
    pub(crate) async fn blocking<T: Send + 'static>(
        &self,
        append: bool,
        operation: impl FnOnce(&Broker) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let broker = self.clone();
        tokio::task::spawn_blocking(move || broker.serialized(append, || operation(&broker)))
            .await?
    }

    fn serialized<T>(&self, append: bool, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        let Some(leader) = &self.leader else {
            return operation();
        };
        let mut seq = leader.sequence.lock().unwrap();
        let before = self.store.lock().unwrap().db.total_changes();
        let result = operation();
        let store = self.store.lock().unwrap();
        // Appends may use the separate single-journal index connection.
        let image =
            (append || before != store.db.total_changes()).then(|| fence(image::capture(&store)));
        fence(leader.replicate(&mut seq, image));
        result
    }
}

pub(crate) async fn inspect(
    axum::extract::State(broker): axum::extract::State<Broker>,
) -> crate::Reply {
    let leader = broker
        .leader
        .clone()
        .expect("cluster route requires a leader");
    Ok(axum::Json(
        broker
            .run(move |_| {
                let node = &leader.node;
                let q = node.packet(Op::Status, 0);
                let current = node.apply(&q)?.stamp;
                let mut synced = vec![node.config.node];
                for peer in node.peers(&q) {
                    if peer.stamp == current && peer.promise == leader.ballot {
                        synced.push(peer.id);
                    }
                }
                synced.sort_unstable();
                Ok(serde_json::json!({
                    "cluster": node.config.cluster,
                    "leader": node.config.node,
                    "ballot": leader.ballot,
                    "sequence": current.1,
                    "in_sync": synced,
                    "image_bytes": leader.bytes.load(Ordering::Relaxed),
                    "image_limit_bytes": image::LIMIT,
                    "admission_limited": leader.near_limit()
                }))
            })
            .await?,
    ))
}

pub(crate) struct Active {
    pub leader: Arc<Leader>,
    pub workspace: tempfile::TempDir,
}

pub(crate) fn start(cmd: &str, file: &str, root: &Path, access: &Access) -> Result<Option<Active>> {
    let config: Config = serde_json::from_slice(&fs::read(file)?)?;
    if cmd == "cluster-status" {
        let tls = transport::Transport::new(&config)?;
        let domain = serde_json::to_string(&(
            1,
            &config.cluster,
            access.tenant().context("cluster requires broker access")?,
            config.peers,
        ))?;
        let mut members = Vec::new();
        for (id, addr) in config.peers.iter().enumerate() {
            let request = Packet {
                domain: domain.clone(),
                id: config.node,
                op: Op::Status,
                promise: 0,
                stamp: (0, 0),
                ok: false,
                version: String::new(),
                data: vec![],
            };
            let reply = tls.request(*addr, id, &request).ok().map(|p| {
                serde_json::json!({
                    "id":p.id, "version":p.version, "promise":p.promise, "stamp":p.stamp
                })
            });
            members.push(reply);
        }
        println!("{}", serde_json::to_string(&members)?);
        return Ok(None);
    }
    let node = Arc::new(Node::open(config, root, access, cmd == "cluster-init")?);
    if cmd == "cluster-init" {
        return Ok(None);
    }
    node.listen()?;
    let (leader, data) = node.elect()?;
    // A previous process may have died after a speculative local commit.
    // Only the durable voter image can be used to reconstruct the cache.
    let workspace = tempfile::Builder::new()
        .prefix(".working-")
        .tempdir_in(root)?;
    {
        let voter = leader.node.voter.lock().unwrap();
        let previous: Option<String> =
            voter
                .db
                .query_row("SELECT workspace FROM voter", [], |r| r.get(0))?;
        if let Some(name) = previous {
            ensure!(
                name.starts_with(".working-") && Path::new(&name).components().count() == 1,
                "invalid workspace"
            );
            let old = root.join(name);
            if old.try_exists()? {
                fs::remove_dir_all(old)?;
            }
        }
        let name = workspace.path().file_name().unwrap().to_str().unwrap();
        voter.db.execute("UPDATE voter SET workspace=?", [name])?;
    }
    image::install(workspace.path(), &data)?;
    Ok(Some(Active { leader, workspace }))
}
