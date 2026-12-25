//! One bounded mutual TLS exchange per request. The dedicated CA authenticates
//! the three trusted voters. Every response must also match the addressed slot.
use super::{Config, Node, Packet, image};
use anyhow::{Result, ensure};
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::WebPkiClientVerifier,
};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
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
    stream.write_all(&u32::try_from(packet.data.len())?.to_be_bytes())?;
    stream.write_all(&packet.data)?;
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
    let mut packet: Packet = serde_json::from_slice(&header)?;
    stream.read_exact(&mut size)?;
    let n = u32::from_be_bytes(size) as usize;
    ensure!(n <= image::LIMIT, "invalid payload size");
    packet.data.resize(n, 0);
    stream.read_exact(&mut packet.data)?;
    Ok(packet)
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
    pub(super) fn request(
        &self,
        address: std::net::SocketAddr,
        id: usize,
        request: &Packet,
    ) -> Result<Packet> {
        let tcp = socket(TcpStream::connect_timeout(
            &address,
            Duration::from_millis(300),
        )?)?;
        let mut tls = StreamOwned::new(
            ClientConnection::new(self.client.clone(), address.ip().into())?,
            tcp,
        );
        send(&mut tls, request)?;
        let reply = read(&mut tls)?;
        ensure!(
            reply.id == id && reply.domain == request.domain && reply.op == request.op,
            "wrong voter"
        );
        Ok(reply)
    }
}
impl Node {
    pub(super) fn exchange(&self, id: usize, request: &Packet) -> Result<Packet> {
        self.tls.request(self.config.peers[id], id, request)
    }
    pub(super) fn listen(self: &Arc<Self>) -> Result<()> {
        let listener = TcpListener::bind(self.config.peers[self.config.node])?;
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
        let reply = self.apply(&request)?;
        send(&mut tls, &reply)
    }
}
