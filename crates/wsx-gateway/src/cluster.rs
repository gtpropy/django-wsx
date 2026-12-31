//! Multi-host operation: gateways form a full mesh and behave as one.
//!
//! * Every topic has a **home node** (FNV-1a hash of the topic). The home assigns sequence numbers, so
//!   ordering and `seq` are consistent cluster-wide.
//! * A publish on another node is forwarded to the home; the home sequences it, delivers locally and
//!   broadcasts the finished frame. Every node delivers to its own subscribers and records the frame, so
//!   `sys.resume` works on whichever node a client reconnects to.
//! * Peers authenticate with a shared token; only the home node of a topic may broadcast events for it.
//!
//! Scope: events go to every peer (fine for small clusters); presence counts are per node.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use wsx_core::frames;
use wsx_core::record::{self, kind, payload, Decoder};

use crate::registry::Registry;

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub node: u16,
    /// Address of every node, indexed by node id (this node's own entry is ignored for dialing).
    pub addrs: Vec<String>,
    pub listen: SocketAddr,
    pub token: String,
    /// When a topic's home node is unreachable: deliver to local subscribers only (`true`) or drop (`false`).
    pub degrade_local: bool,
    /// Encrypt and authenticate peer links (all three required together).
    pub tls: Option<ClusterTls>,
}

#[derive(Debug, Clone)]
pub struct ClusterTls {
    pub cert: String,
    pub key: String,
    pub ca: String,
    /// Name the peers' certificates must carry (their SAN), also sent as SNI.
    pub name: String,
}

struct Peer {
    tx: mpsc::Sender<Bytes>,
    up: AtomicBool,
}

pub struct Cluster {
    pub cfg: ClusterConfig,
    peers: Vec<Option<Peer>>,
    pub dropped: AtomicU64,
    tls: Option<(
        tokio_rustls::TlsAcceptor,
        tokio_rustls::TlsConnector,
        rustls::pki_types::ServerName<'static>,
    )>,
}

/// FNV-1a, 64 bit. Must match across nodes and in the test helper.
pub fn fnv1a(topic: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in topic.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

impl Cluster {
    pub fn home(&self, topic: &str) -> u16 {
        (fnv1a(topic) % self.cfg.addrs.len() as u64) as u16
    }

    /// Start the peer listener and one outbound link per other node.
    pub async fn start(cfg: ClusterConfig, reg: Arc<Registry>) -> std::io::Result<Arc<Cluster>> {
        let tls = match &cfg.tls {
            Some(t) => {
                let acceptor = crate::tls::load(&crate::tls::TlsSettings {
                    cert: t.cert.clone(),
                    key: t.key.clone(),
                    min_tls13: false,
                })?;
                let name =
                    rustls::pki_types::ServerName::try_from(t.name.clone()).map_err(|e| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            format!("--cluster-name: {e}"),
                        )
                    })?;
                Some((acceptor, crate::tls::connector(&t.ca)?, name))
            }
            None => None,
        };
        let listener = TcpListener::bind(cfg.listen).await?;
        let mut peers: Vec<Option<Peer>> = Vec::new();
        let mut receivers = Vec::new();
        for i in 0..cfg.addrs.len() {
            if i == cfg.node as usize {
                peers.push(None);
                receivers.push(None);
            } else {
                let (tx, rx) = mpsc::channel::<Bytes>(8192);
                peers.push(Some(Peer {
                    tx,
                    up: AtomicBool::new(false),
                }));
                receivers.push(Some(rx));
            }
        }
        let cluster = Arc::new(Cluster {
            cfg: cfg.clone(),
            peers,
            dropped: AtomicU64::new(0),
            tls,
        });
        reg.set_cluster(cluster.clone());

        for (i, rx) in receivers.into_iter().enumerate() {
            if let Some(rx) = rx {
                tokio::spawn(dial(cluster.clone(), i as u16, rx));
            }
        }
        let c2 = cluster.clone();
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let (c3, r3) = (c2.clone(), reg.clone());
                        tokio::spawn(async move {
                            match &c3.tls {
                                Some((acceptor, _, _)) => {
                                    if let Ok(Ok(secured)) = tokio::time::timeout(
                                        Duration::from_secs(5),
                                        acceptor.accept(stream),
                                    )
                                    .await
                                    {
                                        inbound(secured, c3.clone(), r3).await;
                                    }
                                }
                                None => inbound(stream, c3.clone(), r3).await,
                            }
                        });
                    }
                    Err(e) => {
                        eprintln!("wsx-gateway: cluster accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        });
        Ok(cluster)
    }

    fn send(&self, to: u16, rec: Bytes) -> bool {
        match self.peers.get(to as usize).and_then(Option::as_ref) {
            Some(p) if p.up.load(Ordering::Relaxed) => p.tx.try_send(rec).is_ok(),
            _ => false,
        }
    }

    fn broadcast(&self, ev: &payload::PeerEvent) {
        let rec = record::encode(kind::PEER_EVENT, 0, 0, &payload::encode_peer_event(ev));
        for i in 0..self.peers.len() as u16 {
            if i != self.cfg.node && !self.send(i, rec.clone()) {
                self.dropped.fetch_add(1, Ordering::Relaxed); // that peer will see a gap and resync on resume
            }
        }
    }

    /// Sequence on the home node and broadcast (in sequence order); also used for publishes forwarded by peers.
    fn home_publish(&self, reg: &Registry, origin: u16, p: payload::Publish) {
        let exclude = p.exclude.map(|c| (origin, c));
        reg.publish_homed_then(&p.topic, &p.event, &p.data, p.log, None, |seq, frame| {
            self.broadcast(&payload::PeerEvent {
                exclude,
                seq,
                log: p.log,
                topic: p.topic.clone(),
                frame: frame.clone(),
            });
        });
    }

    /// Publish from a local worker or publisher link.
    pub async fn publish(
        &self,
        reg: &Registry,
        topic: &str,
        event: &str,
        data: &[u8],
        log: bool,
        exclude: Option<u64>,
    ) {
        let home = self.home(topic);
        let p = payload::Publish {
            log,
            exclude,
            topic: topic.to_owned(),
            event: event.to_owned(),
            data: Bytes::copy_from_slice(data),
        };
        if home == self.cfg.node {
            // the publisher's connection is local here, so exclude it in the local fan-out too
            reg.publish_homed_then(topic, event, data, log, exclude, |seq, frame| {
                self.broadcast(&payload::PeerEvent {
                    exclude: exclude.map(|c| (self.cfg.node, c)),
                    seq,
                    log,
                    topic: topic.to_owned(),
                    frame: frame.clone(),
                });
            });
            return;
        }
        let rec = record::encode(
            kind::PEER_PUBLISH,
            0,
            0,
            &payload::encode_peer_publish(&payload::PeerPublish {
                origin: self.cfg.node,
                publish: p,
            }),
        );
        if self.send(home, rec) {
            return;
        }
        self.dropped.fetch_add(1, Ordering::Relaxed);
        if self.cfg.degrade_local {
            // The sequencer is unreachable. Local subscribers still get the event, unsequenced and
            // unrecorded (seq 0), so nothing here pretends to be part of the ordered stream.
            reg.publish_homed(topic, event, data, false, exclude);
        } else {
            eprintln!("wsx-gateway: dropped a publish to {topic}: home node {home} is unreachable");
        }
    }
}

async fn dial(cluster: Arc<Cluster>, peer: u16, mut rx: mpsc::Receiver<Bytes>) {
    let addr = cluster.cfg.addrs[peer as usize].clone();
    let mut backoff = Duration::from_millis(200);
    loop {
        let tcp =
            match tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(&addr)).await {
                Ok(Ok(s)) => s,
                _ => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                    continue;
                }
            };
        let _ = tcp.set_nodelay(true);
        let served = match &cluster.tls {
            Some((_, connector, name)) => match tokio::time::timeout(
                Duration::from_secs(5),
                connector.connect(name.clone(), tcp),
            )
            .await
            {
                Ok(Ok(secured)) => Some(run_link(secured, &cluster, peer, &mut rx).await),
                _ => {
                    eprintln!("wsx-gateway: TLS to cluster node {peer} failed (check --cluster-ca / --cluster-name)");
                    None
                }
            },
            None => Some(run_link(tcp, &cluster, peer, &mut rx).await),
        };
        match served {
            Some(Link::Closed) => return,
            Some(Link::Lost) => {
                eprintln!("wsx-gateway: lost cluster link to node {peer}; reconnecting")
            }
            None => {}
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

enum Link {
    Lost,
    Closed,
}

async fn run_link<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    cluster: &Arc<Cluster>,
    peer: u16,
    rx: &mut mpsc::Receiver<Bytes>,
) -> Link {
    let (mut rd, mut wr) = tokio::io::split(stream);
    let hello = format!(
        "{{\"node\":{},\"token\":{}}}",
        cluster.cfg.node,
        serde_json::to_string(&cluster.cfg.token).unwrap()
    );
    if wr
        .write_all(&record::encode(kind::PEER_HELLO, 0, 0, hello.as_bytes()))
        .await
        .is_err()
    {
        return Link::Lost;
    }
    let p = cluster.peers[peer as usize].as_ref().unwrap();
    // Records queued while the link was down are stale; start from now.
    while rx.try_recv().is_ok() {}
    p.up.store(true, Ordering::Relaxed);
    let mut sink = [0u8; 64];
    let out = loop {
        tokio::select! {
            rec = rx.recv() => match rec {
                Some(r) => if wr.write_all(&r).await.is_err() { break Link::Lost },
                None => break Link::Closed,
            },
            // the remote never writes to us; EOF means the link died
            r = rd.read(&mut sink) => if matches!(r, Ok(0) | Err(_)) { break Link::Lost },
        }
    };
    p.up.store(false, Ordering::Relaxed);
    out
}

async fn inbound<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    cluster: Arc<Cluster>,
    reg: Arc<Registry>,
) {
    let mut dec = Decoder::new(4 * 1024 * 1024);
    // ---- handshake ----
    let hello = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match dec.next_record() {
                Ok(Some(r)) => return Some(r),
                Ok(None) => {}
                Err(_) => return None,
            }
            if stream.read_buf(dec.buffer()).await.ok()? == 0 {
                return None;
            }
        }
    })
    .await;
    let Some(Some(hello)) = hello.ok() else {
        return;
    };
    #[derive(serde::Deserialize)]
    struct Hello<'a> {
        node: u16,
        token: &'a str,
    }
    let Ok(h) = serde_json::from_slice::<Hello>(&hello.payload) else {
        return;
    };
    if hello.kind != kind::PEER_HELLO
        || !bool::from(h.token.as_bytes().ct_eq(cluster.cfg.token.as_bytes()))
        || h.node == cluster.cfg.node
        || h.node as usize >= cluster.cfg.addrs.len()
    {
        eprintln!("wsx-gateway: rejected a cluster peer (bad token or node id)");
        return;
    }
    let peer = h.node;

    // ---- records ----
    loop {
        loop {
            match dec.next_record() {
                Ok(Some(rec)) => match rec.kind {
                    kind::PEER_PUBLISH => {
                        let Some(pp) = payload::decode_peer_publish(&rec.payload) else {
                            continue;
                        };
                        let p = pp.publish;
                        // Only the home node of a topic sequences it; ignore anything misdirected or malformed.
                        if pp.origin != peer
                            || cluster.home(&p.topic) != cluster.cfg.node
                            || p.topic.is_empty()
                            || p.topic.len() > 256
                            || p.event.is_empty()
                            || p.event.len() > 128
                            || !frames::is_json_value(&p.data)
                        {
                            continue;
                        }
                        cluster.home_publish(&reg, pp.origin, p);
                    }
                    kind::PEER_EVENT => {
                        let Some(ev) = payload::decode_peer_event(&rec.payload) else {
                            continue;
                        };
                        // Only the topic's home may broadcast it; a peer cannot forge events for others' topics.
                        if cluster.home(&ev.topic) != peer || !frames::is_json_value(&ev.frame) {
                            continue;
                        }
                        let exclude = ev
                            .exclude
                            .and_then(|(n, c)| (n == cluster.cfg.node).then_some(c));
                        reg.deliver_remote(&ev.topic, ev.seq, ev.frame, ev.log, exclude);
                    }
                    _ => {}
                },
                Ok(None) => break,
                Err(_) => return,
            }
        }
        match stream.read_buf(dec.buffer()).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv_is_stable_and_spreads_topics() {
        assert_eq!(fnv1a(""), 0xcbf29ce484222325);
        assert_eq!(fnv1a("a"), 0xaf63dc4c8601ec8c); // published FNV-1a 64 test vector
        let mut counts = [0usize; 3];
        for i in 0..3000 {
            counts[(fnv1a(&format!("room:{i}")) % 3) as usize] += 1;
        }
        assert!(counts.iter().all(|c| *c > 800), "uneven spread: {counts:?}");
    }
}
