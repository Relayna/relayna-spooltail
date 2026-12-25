//! One bounded mutual TLS exchange per request. The dedicated CA authenticates
//! the three trusted voters. Every response must also match the addressed slot.
use super::{Config, Node, Op, Packet, Peer, Stamp, Voter, image};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OpenFlags};
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::WebPkiClientVerifier,
};
use std::sync::mpsc::{Sender, SyncSender, sync_channel};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs},
    sync::Arc,
    thread,
    time::Duration,
};

pub(super) struct Transport {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
}

fn socket(stream: TcpStream) -> Result<TcpStream> {
    let timeout = Some(Duration::from_secs(2));
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(timeout)?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

fn send(stream: &mut impl Write, packet: &Packet) -> Result<()> {
    let header = serde_json::to_vec(packet)?;
    stream.write_all(&u32::try_from(header.len())?.to_be_bytes())?;
    stream.write_all(&header)?;
    stream.flush()?;
    Ok(())
}

fn read(stream: &mut impl Read) -> Result<Packet> {
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let n = u32::from_be_bytes(size) as usize;
    ensure!(n <= 4096, "invalid header size");
    let mut header = vec![0; n];
    stream.read_exact(&mut header)?;
    Ok(serde_json::from_slice(&header)?)
}

fn verified(stream: &mut impl Read, id: usize, q: &Packet) -> Result<Packet> {
    let r = read(stream)?;
    ensure!(
        r.id == id && r.domain == q.domain && r.op == q.op,
        "wrong voter"
    );
    Ok(r)
}

impl Transport {
    pub(super) fn new(config: &Config) -> Result<Self> {
        let mut roots = RootCertStore::empty();
        for ca in CertificateDer::pem_file_iter(&config.ca)? {
            roots.add(ca?)?;
        }
        let key = PrivateKeyDer::from_pem_file(&config.key)?;
        let cert = CertificateDer::pem_file_iter(&config.cert)?.collect::<Result<Vec<_>, _>>()?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots.clone()), provider.clone())
                .build()?;
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(verifier)
            .with_single_cert(cert.clone(), key.clone_key())?;
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_client_auth_cert(cert, key)?;
        Ok(Self {
            client: Arc::new(client),
            server: Arc::new(server),
        })
    }
}

impl Transport {
    fn connect(&self, address: &Peer) -> Result<StreamOwned<ClientConnection, TcpStream>> {
        let (addr, server) = if let Ok(addr) = address.0.parse::<SocketAddr>() {
            (addr, addr.ip().into())
        } else {
            // Re-resolve after pod replacement. TLS authenticates the stable
            // DNS name from membership, including on the first connection.
            let (host, _) = address.0.rsplit_once(':').unwrap();
            let addr = address
                .0
                .to_socket_addrs()?
                .find(SocketAddr::is_ipv4)
                .ok_or_else(|| anyhow::anyhow!("no IPv4 peer for {host}"))?;
            (
                addr,
                rustls::pki_types::ServerName::try_from(host.to_owned())?,
            )
        };
        let tcp = socket(TcpStream::connect_timeout(
            &addr,
            Duration::from_millis(300),
        )?)?;
        Ok(StreamOwned::new(
            ClientConnection::new(self.client.clone(), server)?,
            tcp,
        ))
    }

    pub(super) fn request(&self, address: &Peer, id: usize, q: &Packet) -> Result<Packet> {
        // Election rounds collect both responses. Bound each control
        // exchange below the stagger between candidates so a paused slot
        // cannot make both healthy voters campaign at the same time.
        let mut tls = self.connect(address)?;
        let timeout = Some(Duration::from_millis(300));
        tls.sock.set_read_timeout(timeout)?;
        tls.sock.set_write_timeout(timeout)?;
        send(&mut tls, q)?;
        verified(&mut tls, id, q)
    }
}

pub(super) type Job = (Packet, Stamp, Sender<u64>);

impl Node {
    // One bounded worker per remote slot. If a transfer is still running,
    // a future probe coalesces missed writes using the changed-block index.
    pub(super) fn workers(self: &Arc<Self>) -> Vec<SyncSender<Job>> {
        (0..3)
            .filter(|&id| id != self.config.node)
            .map(|id| {
                let (tx, rx) = sync_channel::<Job>(1);
                let node = self.clone();
                thread::spawn(move || {
                    while let Ok((q, base, reply)) = rx.recv() {
                        match node.sync(id, &q, base) {
                            Ok(bytes) => {
                                let _ = reply.send(bytes);
                            }
                            Err(err) => {
                                let previous = node.failures[id]
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                if previous == 0 || previous.is_power_of_two() {
                                    eprintln!("voter {id} sync failed: {err:#}");
                                }
                            }
                        }
                    }
                });
                tx
            })
            .collect()
    }

    // A WAL reader pins this exact version without holding the vote lock
    // across slow network writes. A superseded job is safe to discard.
    fn stream(&self, q: &Packet, after: Stamp, out: impl Write) -> Result<u64> {
        let mut db = Connection::open_with_flags(&self.path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let tx = db.transaction()?;
        let state = tx.query_row("SELECT promise,ballot,seq FROM voter", [], |r| {
            Ok((r.get(0)?, (r.get(1)?, r.get(2)?)))
        })?;
        ensure!(state == (q.promise, q.stamp), "transfer superseded");
        image::send(&tx, after, out)
    }

    fn sync(&self, id: usize, q: &Packet, base: Stamp) -> Result<u64> {
        let mut tls = self.tls.connect(&self.config.peers[id])?;
        send(&mut tls, q)?;
        let mut r = verified(&mut tls, id, q)?;
        let mut bytes = 0;
        if !r.ok && r.promise <= q.promise && r.stamp < q.stamp {
            let full = r.stamp != base && r.stamp.0 != q.stamp.0;
            tls.write_all(&[u8::from(full)])?;
            bytes = self.stream(
                q,
                if full { (0, 0) } else { r.stamp },
                std::io::BufWriter::new(&mut tls),
            )?;
            r = verified(&mut tls, id, q)?;
        }
        ensure!(
            r.ok && r.promise == q.promise && r.stamp == q.stamp && r.bytes == q.bytes,
            "vote rejected"
        );
        Ok(bytes)
    }

    pub(super) fn exchange(&self, id: usize, q: &Packet) -> Result<Packet> {
        if q.op != Op::Fetch {
            return self.tls.request(&self.config.peers[id], id, q);
        }
        let mut tls = self.tls.connect(&self.config.peers[id])?;
        send(&mut tls, q)?;
        let r = verified(&mut tls, id, q)?;
        ensure!(
            r.ok && r.stamp == q.stamp && r.promise == q.promise,
            "recovery source changed"
        );
        let mut voter = self.voter.lock().unwrap();
        let (promise, stamp) = voter.state()?;
        ensure!(
            promise == q.promise && stamp < r.stamp,
            "candidate superseded"
        );
        voter.receive(&r, true, &mut tls)?;
        Ok(r)
    }
    pub(super) fn listen(self: &Arc<Self>) -> Result<()> {
        let local = &self.config.peers[self.config.node].0;
        let bind = match local.parse::<SocketAddr>() {
            Ok(addr) => addr,
            Err(_) => {
                let (host, port) = local.rsplit_once(':').unwrap();
                // A localhost peer should never expose a test listener on
                // the other interfaces. Pod DNS is published after startup.
                let ip = if host == "localhost" {
                    std::net::Ipv4Addr::LOCALHOST
                } else {
                    std::net::Ipv4Addr::UNSPECIFIED
                };
                SocketAddr::from((ip, port.parse::<u16>()?))
            }
        };
        let listener = TcpListener::bind(bind)?;
        let node = self.clone();
        thread::spawn(move || {
            // Serial admission bounds memory even when a peer is catching up.
            for tcp in listener.incoming().flatten() {
                let _ = node.handle(tcp);
            }
        });
        Ok(())
    }

    fn handle(&self, tcp: TcpStream) -> Result<()> {
        let mut tls = StreamOwned::new(
            ServerConnection::new(self.tls.server.clone())?,
            socket(tcp)?,
        );
        let request = read(&mut tls)?;
        ensure!(
            request.domain == self.domain && request.id < 3,
            "wrong cluster"
        );
        let mut reply = self.apply(&request)?;
        send(&mut tls, &reply)?;
        if request.op == Op::Fetch && reply.ok {
            // The candidate can take longer than an election timeout to
            // fetch a large state. Suppress our own election during the copy.
            let mut voter = self.voter.lock().unwrap();
            self.stream(&request, (0, 0), std::io::BufWriter::new(&mut tls))?;
            voter.contact = std::time::Instant::now();
        }
        if request.op == Op::Sync
            && !reply.ok
            && reply.promise <= request.promise
            && reply.stamp < request.stamp
        {
            ensure!(
                request.promise == request.stamp.0 && request.stamp.1 > 0,
                "invalid stamp"
            );
            let mut mode = [0];
            tls.read_exact(&mut mode)?;
            ensure!(mode[0] <= 1, "invalid transfer mode");
            let mut voter = self.voter.lock().unwrap();
            ensure!(
                voter.state()? == (reply.promise, reply.stamp),
                "base changed"
            );
            voter.receive(&request, mode == [1], &mut tls)?;
            reply.stamp = request.stamp;
            reply.promise = request.promise;
            reply.bytes = request.bytes;
            reply.ok = true;
            send(&mut tls, &reply)?;
        }
        Ok(())
    }
}

impl Voter {
    pub(super) fn receive(&mut self, q: &Packet, full: bool, input: impl Read) -> Result<()> {
        let tx = self.db.transaction()?;
        image::receive(&tx, q.stamp, full, input)?;
        ensure!(image::size(&tx)? == q.bytes, "replica size mismatch");
        Self::accept(&tx, q.promise, q.stamp)?;
        tx.commit()?;
        self.contact = std::time::Instant::now();
        self.synced = Some(self.contact);
        Ok(())
    }
}
