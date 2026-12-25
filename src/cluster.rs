//! Fixed three-voter, single-writer replicated register. A ballot belongs to
//! one slot, and proposals within it form a serial chain of accepted states.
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
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::{
    fs::{self, File},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

// Persist configured names, never transient pod addresses. Keep the exact
// canonical SocketAddr encoding of existing IP-based voter domains.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
struct Peer(String);

impl TryFrom<String> for Peer {
    type Error = anyhow::Error;
    fn try_from(value: String) -> Result<Self> {
        if let Ok(ip) = value.parse::<SocketAddr>() {
            ensure!(
                ip.port() > 0 && !ip.ip().is_unspecified(),
                "invalid peer address"
            );
            return Ok(Self(ip.to_string()));
        }
        let (host, port) = value.rsplit_once(':').context("missing peer port")?;
        let port: u16 = port.parse()?;
        ensure!(
            port > 0
                && host.len() <= 253
                && host.split('.').all(|label| !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-'))
                && matches!(
                    rustls::pki_types::ServerName::try_from(host),
                    Ok(rustls::pki_types::ServerName::DnsName(_))
                ),
            "invalid peer DNS name"
        );
        Ok(Self(format!("{}:{port}", host.to_ascii_lowercase())))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    cluster: String,
    node: usize,
    peers: [Peer; 3],
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
}

#[derive(Copy, Clone, Serialize, Deserialize, PartialEq, Eq, Debug)]
enum Op {
    Status,
    PreVote,
    Prepare,
    Sync,
    Fetch,
}

type Stamp = (i64, i64);
const QUIET_PERIOD: Duration = Duration::from_millis(2500);

#[derive(Clone, Serialize, Deserialize)]
struct Packet {
    domain: String,
    id: usize,
    op: Op,
    promise: i64,
    stamp: (i64, i64),
    ok: bool,
    version: String,
    bytes: i64,
    #[serde(default)]
    ready: bool,
}

struct Voter {
    db: Connection,
    contact: Instant,
    synced: Option<Instant>,
}

struct Node {
    config: Config,
    domain: String,
    tls: transport::Transport,
    voter: Mutex<Voter>,
    path: PathBuf,
    failures: [AtomicUsize; 3],
    _lock: File,
}

pub(crate) struct Leader {
    node: Arc<Node>,
    ballot: i64,
    sequence: Mutex<i64>,
    base: Stamp,
    preparing: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    workers: Vec<std::sync::mpsc::SyncSender<transport::Job>>,
    last_delta: AtomicU64,
    bytes: AtomicU64,
}

impl Node {
    fn open(config: Config, root: &Path, access: &Access, init: bool) -> Result<Self> {
        ha::cluster(&config.cluster)?;
        let peers = &config.peers;
        ensure!(
            config.node < 3
                && peers
                    .iter()
                    .enumerate()
                    .all(|(i, p)| !peers[..i].contains(p)),
            "expected three distinct voters and node 0..2"
        );
        let tenant = access.tenant().context("cluster requires broker access")?;
        // Wire/storage compatibility is explicit, independent of patch versions.
        let domain = serde_json::to_string(&(2, &config.cluster, tenant, peers))?;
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
        let mut db = Connection::open(&path)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
        if init {
            // Older single-volume binaries already refuse directories carrying
            // this marker. A voter is never a directly usable broker volume.
            File::create_new(root.join("replica.json"))?.sync_all()?;
            let tx = db.transaction()?;
            tx.execute_batch(image::SCHEMA)?;
            tx.execute_batch(
                "CREATE TABLE voter(
                id INTEGER PRIMARY KEY, domain TEXT, promise INTEGER,
                ballot INTEGER, seq INTEGER,
                workspace TEXT
            );",
            )?;
            tx.execute(
                "INSERT INTO voter VALUES(?,?,0,0,0,NULL)",
                params![config.node as i64, domain],
            )?;
            tx.commit()?;
            File::open(root)?.sync_all()?;
        } else {
            let old = serde_json::to_string(&(1, &config.cluster, tenant, peers))?;
            image::upgrade(&mut db, config.node as i64, &old, &domain)?;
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
            synced: None,
        };
        image::install(&voter.db, None)?;
        ensure!(
            (voter.state()?.1 == (0, 0)) == (image::size(&voter.db)? == 0),
            "invalid empty voter"
        );
        Ok(Self {
            config,
            domain,
            tls,
            voter: Mutex::new(voter),
            path,
            failures: Default::default(),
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
            bytes: 0,
            ready: false,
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
        reply.bytes = image::size(&voter.db)?;
        if q.op == Op::PreVote {
            reply.ok = voter.contact.elapsed() >= QUIET_PERIOD;
            return Ok(reply);
        }
        if q.op != Op::Status {
            ensure!(
                q.promise % 3 == q.id as i64 && q.promise >= 3,
                "invalid ballot owner"
            );
        }
        match q.op {
            // Recheck under the vote lock. A heartbeat or another successful
            // prepare can arrive while our pre-vote is waiting on a slow peer.
            // A delayed campaign must not supersede that new leader.
            Op::Prepare if q.promise > promise && voter.contact.elapsed() >= QUIET_PERIOD => {
                voter
                    .db
                    .execute("UPDATE voter SET promise=?", [q.promise])?;
            }
            Op::Prepare if q.promise == promise => {}
            Op::Sync if q.promise == promise && q.stamp == stamp && q.stamp.0 == promise => {
                voter.synced = Some(Instant::now());
            }
            Op::Fetch if q.promise == promise && q.stamp == stamp => {}
            Op::Status => {
                reply.ready =
                    promise == stamp.0 && voter.synced.is_some_and(|t| t.elapsed() < QUIET_PERIOD);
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

    fn elect(self: &Arc<Self>) -> Result<Arc<Leader>> {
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
            // An isolated replica must not inflate its promise or disturb
            // a healthy pair when connectivity returns.
            let votes = self.peers(&self.packet(Op::PreVote, 0));
            if !votes.iter().any(|r| r.ok) {
                thread::sleep(Duration::from_millis(300));
                continue;
            }
            for r in votes {
                highest = highest.max(r.promise);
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
            if majority && highest == ballot {
                // Retain promises during a long fetch, restore or recovery scan.
                // These requests never authorize a read or count as accepts.
                let node = self.clone();
                let (stop, wait) = std::sync::mpsc::channel::<()>();
                thread::spawn(move || {
                    while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                        wait.recv_timeout(Duration::from_millis(500))
                    {
                        node.peers(&q);
                    }
                });
                if best.id != self.config.node {
                    let mut fetch = self.packet(Op::Fetch, ballot);
                    fetch.stamp = best.stamp;
                    if let Err(err) = self.exchange(best.id, &fetch) {
                        eprintln!("cluster recovery retry: {err:#}");
                        continue;
                    }
                }
                return Ok(Arc::new(Leader {
                    workers: self.workers(),
                    node: self.clone(),
                    ballot,
                    base: best.stamp,
                    sequence: Mutex::new(0),
                    last_delta: AtomicU64::new(0),
                    bytes: AtomicU64::new(0),
                    preparing: Mutex::new(Some(stop)),
                }));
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
    fn accept(db: &Connection, promise: i64, stamp: Stamp) -> Result<()> {
        db.execute(
            "UPDATE voter SET promise=?,ballot=?,seq=?",
            params![promise, stamp.0, stamp.1],
        )?;
        Ok(())
    }
}

impl Leader {
    // Each job has a private reply channel. Late replies cannot authorize
    // a later operation, even for successive reads at the same stamp.
    fn replicate(&self, sequence: &mut i64, store: Option<&mut Store>) -> Result<()> {
        let mut q = self.node.packet(Op::Sync, self.ballot);
        {
            let mut voter = self.node.voter.lock().unwrap();
            let (promise, stamp) = voter.state()?;
            let expected = if *sequence == 0 {
                self.base
            } else {
                (self.ballot, *sequence)
            };
            ensure!(
                promise == self.ballot && stamp == expected,
                "leader superseded"
            );
            if let Some(s) = store {
                *sequence += 1;
                let next = (self.ballot, *sequence);
                let tx = voter.db.transaction()?;
                image::capture(&tx, s, next)?;
                Voter::accept(&tx, self.ballot, next)?;
                tx.commit()?;
            }
            voter.contact = Instant::now();
            q.stamp = (self.ballot, *sequence);
            q.bytes = image::size(&voter.db)?;
            self.bytes.store(q.bytes.try_into()?, Ordering::Relaxed);
        }
        let (sender, rx) = std::sync::mpsc::channel();
        for worker in &self.workers {
            let _ = worker.try_send((q.clone(), self.base, sender.clone()));
        }
        drop(sender);
        let bytes = rx.recv().context("no majority")?;
        self.node.voter.lock().unwrap().synced = Some(Instant::now());
        if bytes > 0 {
            self.last_delta.store(bytes, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(crate) fn activate(self: &Arc<Self>, store: &mut Store) -> Result<()> {
        store.enable_replication()?;
        let tx = store.db.transaction()?;
        replica::fence_attempts(&tx)?;
        tx.commit()?;
        self.replicate(&mut self.sequence.lock().unwrap(), Some(store))?;
        self.preparing.lock().unwrap().take();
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
        let mut store = self.store.lock().unwrap();
        let changed = append || before != store.db.total_changes();
        fence(leader.replicate(&mut seq, changed.then_some(&mut store)));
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
                    "last_transfer_bytes": leader.last_delta.load(Ordering::Relaxed),
                    "sync_failures": node.failures.each_ref().map(|count|count.load(Ordering::Relaxed))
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
    if matches!(cmd, "cluster-status" | "cluster-ready") {
        ensure!(config.node < 3, "invalid node");
        let tls = transport::Transport::new(&config)?;
        let domain = serde_json::to_string(&(
            2,
            &config.cluster,
            access.tenant().context("cluster requires broker access")?,
            &config.peers,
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
                bytes: 0,
                ready: false,
            };
            if cmd == "cluster-ready" {
                if id != config.node {
                    continue;
                }
                ensure!(
                    tls.request(addr, id, &request)?.ready,
                    "voter has no recent quorum contact"
                );
                return Ok(None);
            }
            let reply = tls.request(addr, id, &request).ok().map(|p| {
                serde_json::json!({
                    "id":p.id, "version":p.version, "promise":p.promise, "stamp":p.stamp, "image_bytes":p.bytes,"ready":p.ready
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
    let leader = node.elect()?;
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
    image::install(&node.voter.lock().unwrap().db, Some(workspace.path()))?;
    Ok(Some(Active { leader, workspace }))
}
