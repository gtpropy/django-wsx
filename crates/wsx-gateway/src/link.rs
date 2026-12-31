//! Worker links (see docs/protocol.md, section 2): a Unix socket carries the handshake and
//! liveness; records travel either on that socket (`uds`) or in shared-memory rings (`ring`).
//!
//! Everything read from a worker is treated as hostile: sizes are bounded, JSON is validated
//! before it reaches a client, and a worker can only touch connections pinned to it.

use std::os::fd::{AsRawFd, RawFd};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use serde_json::value::RawValue;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt, Interest};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, watch};
use wsx_core::frames;
use wsx_core::record::{self, kind, payload, Decoder, Record};
use wsx_ring::{fdpass, AsyncBell, Consumer, Parts, Producer, PushError};

use crate::config::Config;
use crate::registry::{Out, Outgoing, Registry, Worker};

const MAX_TOPIC: usize = 256;
const MAX_EVENT: usize = 128;
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_RING_BYTES: usize = 4 * 1024 * 1024;
const BATCH: usize = 256;
/// Kind of the one record that carries ring file descriptors (gateway -> worker, over the socket).
pub const RINGS: u8 = 0x05;

pub async fn serve(listener: UnixListener, reg: Arc<Registry>, cfg: Arc<Config>) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                tokio::spawn(handle(stream, reg.clone(), cfg.clone()));
            }
            Err(e) => {
                eprintln!("wsx-gateway: worker accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

#[derive(serde::Deserialize)]
struct Hello<'a> {
    token: &'a str,
    #[serde(default)]
    auth: &'a str,
    #[serde(default)]
    transport: &'a str,
    #[serde(default)]
    ring_bytes: usize,
    #[serde(default)]
    role: &'a str,
    #[serde(borrow, default)]
    hello: Option<&'a RawValue>,
    /// The complete, already-rendered `sys.hello` frame (so a custom protocol controls its shape).
    #[serde(default)]
    hello_frame: Option<String>,
    #[serde(default)]
    protocol: Option<ProtocolSpec>,
}

#[derive(serde::Deserialize)]
struct ProtocolSpec {
    keys: KeysSpec,
    result: Option<String>,
    error: Option<String>,
    event: Option<String>,
}

#[derive(serde::Deserialize)]
struct KeysSpec {
    id: String,
    method: String,
    params: String,
    cancel: String,
}

async fn handle(mut stream: UnixStream, reg: Arc<Registry>, cfg: Arc<Config>) {
    let mut dec = Decoder::new(
        cfg.max_frame
            .clamp(1024 * 1024, record::DEFAULT_MAX_PAYLOAD),
    );

    // ---- handshake: first record must be HELLO with the shared token ----
    let first = tokio::time::timeout(HELLO_TIMEOUT, async {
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
    let Some(Some(first)) = first.ok() else {
        return;
    };
    if first.kind != kind::HELLO {
        return;
    }
    let Ok(hello) = serde_json::from_slice::<Hello>(&first.payload) else {
        return;
    };
    if !bool::from(hello.token.as_bytes().ct_eq(cfg.link_token.as_bytes())) {
        eprintln!("wsx-gateway: worker presented a bad link token");
        return;
    }
    if hello.role == "publisher" {
        // Not a worker: a short-lived client (Django view, Celery task, cron) that may only publish.
        return publisher(stream, dec, reg).await;
    }
    let Some(hello_obj) = hello.hello else { return };
    let hello_frame = match &hello.hello_frame {
        Some(f) if frames::is_json_value(f.as_bytes()) => Bytes::from(f.clone()),
        Some(_) => {
            eprintln!("wsx-gateway: worker sent a hello_frame that is not valid JSON");
            return;
        }
        None => frames::hello(hello_obj.get().as_bytes()),
    };
    if let Some(p) = &hello.protocol {
        let keys = wsx_core::template::PeekKeys {
            id: p.keys.id.clone(),
            method: p.keys.method.clone(),
            params: p.keys.params.clone(),
            cancel: p.keys.cancel.clone(),
        };
        match wsx_core::template::Spec::new(
            keys,
            p.result.as_deref(),
            p.error.as_deref(),
            p.event.as_deref(),
        ) {
            Ok(spec) => reg.set_spec(spec),
            Err(e) => {
                eprintln!("wsx-gateway: refusing worker: bad protocol spec: {e}");
                return;
            }
        }
    } else {
        reg.set_spec(wsx_core::template::Spec::default());
    }
    let auth_required = hello.auth == "required";
    let use_ring = hello.transport == "ring";
    let ring_bytes = if hello.ring_bytes == 0 {
        DEFAULT_RING_BYTES
    } else {
        hello.ring_bytes
    };
    if use_ring
        && (!(64 * 1024..=512 * 1024 * 1024).contains(&ring_bytes) || !ring_bytes.is_power_of_two())
    {
        eprintln!("wsx-gateway: worker asked for an invalid ring size {ring_bytes}");
        return;
    }

    let (tx, rx) = mpsc::channel::<Outgoing>(cfg.link_queue);
    let (stop_tx, stop_rx) = watch::channel(false);

    // ---- set up the transport before the worker becomes visible to connections ----
    let (mut sock_rd, sock_wr) = if use_ring {
        let (g2w, w2g) = match (Parts::create(ring_bytes), Parts::create(ring_bytes)) {
            (Ok(a), Ok(b)) => (a, b),
            _ => return,
        };
        let sent = send_rings(&stream, &g2w, &w2g, ring_bytes).await;
        if sent.is_err() {
            return;
        }
        let (cons, prod) = match (wsx_ring::consumer(w2g), wsx_ring::producer(g2w)) {
            (Ok(c), Ok(p)) => (c, p),
            _ => return,
        };
        reg.set_hello(hello_frame, auth_required);
        let worker = reg.add_worker(tx);
        let (rd, _wr) = stream.into_split();
        let mut reader = tokio::spawn(ring_reader(
            cons,
            reg.clone(),
            worker.clone(),
            stop_rx.clone(),
        ));
        let mut writer = tokio::spawn(ring_writer(prod, rx, stop_rx.clone()));
        // The link lives while all three live: socket (liveness), reader, writer. Whichever ends
        // first -- worker exit, corrupt ring, dead writer -- takes the whole link down.
        tokio::select! {
            _ = wait_for_eof(rd, stop_rx.clone()) => {}
            _ = &mut reader => {}
            _ = &mut writer => {}
        }
        finish(&reg, &worker, &stop_tx, [reader, writer].iter()).await;
        return;
    } else {
        stream.into_split()
    };

    reg.set_hello(hello_frame, auth_required);
    let worker = reg.add_worker(tx);
    let writer = tokio::spawn(uds_writer(sock_wr, rx, stop_rx.clone()));

    'outer: loop {
        loop {
            match dec.next_record() {
                Ok(Some(rec)) => dispatch(rec, &reg, &worker).await,
                Ok(None) => break,
                Err(e) => {
                    eprintln!("wsx-gateway: dropping worker {}: {e}", worker.id);
                    break 'outer;
                }
            }
        }
        match sock_rd.read_buf(dec.buffer()).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
    finish(&reg, &worker, &stop_tx, [writer].iter()).await;
}

/// Publisher links carry PUBLISH records only; anything else is ignored. No connections, no replies.
async fn publisher(mut stream: UnixStream, mut dec: Decoder, reg: Arc<Registry>) {
    loop {
        loop {
            match dec.next_record() {
                Ok(Some(rec)) if rec.kind == kind::PUBLISH => {
                    if let Some(p) = payload::decode_publish(&rec.payload) {
                        let ok = !p.topic.is_empty()
                            && p.topic.len() <= MAX_TOPIC
                            && !p.event.is_empty()
                            && p.event.len() <= MAX_EVENT
                            && frames::is_json_value(&p.data);
                        if ok {
                            reg.publish_routed(&p.topic, &p.event, &p.data, p.log, p.exclude)
                                .await;
                        }
                    }
                }
                Ok(Some(_)) => {}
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

async fn finish<'a>(
    reg: &Arc<Registry>,
    worker: &Arc<Worker>,
    stop: &watch::Sender<bool>,
    tasks: impl Iterator<Item = &'a tokio::task::JoinHandle<()>>,
) {
    let _ = stop.send(true);
    reg.remove_worker(worker.id);
    reg.drop_listeners(worker.id);
    reg.close_worker_conns(worker.id, 1012);
    for t in tasks {
        t.abort();
    }
}

/// Send the ring descriptors in one `sendmsg`: [gateway->worker ring][worker->gateway ring].
async fn send_rings(
    stream: &UnixStream,
    g2w: &Parts,
    w2g: &Parts,
    cap: usize,
) -> std::io::Result<()> {
    let a = g2w.try_clone()?.into_fds();
    let b = w2g.try_clone()?.into_fds();
    let fds: Vec<RawFd> = a.iter().chain(b.iter()).map(|f| f.as_raw_fd()).collect();
    let body = format!("{{\"capacity\":{cap}}}");
    let rec = record::encode(RINGS, 0, 0, body.as_bytes());
    loop {
        stream.writable().await?;
        match stream.try_io(Interest::WRITABLE, || {
            fdpass::send_fds(stream.as_raw_fd(), &rec, &fds)
        }) {
            Ok(n) if n == rec.len() => return Ok(()),
            Ok(_) => {
                return Err(std::io::Error::other(
                    "short write while sending ring descriptors",
                ))
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => return Err(e),
        }
    }
}

/// With the ring transport the socket only signals liveness: EOF means the worker is gone.
async fn wait_for_eof(mut rd: tokio::net::unix::OwnedReadHalf, mut stop: watch::Receiver<bool>) {
    let mut buf = [0u8; 256];
    loop {
        tokio::select! {
            r = rd.read(&mut buf) => if matches!(r, Ok(0) | Err(_)) { return },
            _ = stop.changed() => return,
        }
    }
}

async fn uds_writer(
    mut wr: tokio::net::unix::OwnedWriteHalf,
    mut rx: mpsc::Receiver<Outgoing>,
    mut stop: watch::Receiver<bool>,
) {
    let mut buf = BytesMut::with_capacity(64 * 1024);
    loop {
        let first = tokio::select! {
            m = rx.recv() => match m { Some(m) => m, None => return },
            _ = stop.changed() => return,
        };
        buf.clear();
        let mut n = 0;
        let mut next = Some(first);
        while let Some(m) = next.take() {
            buf.extend_from_slice(&record::encode(m.kind, 0, m.conn, &m.payload));
            n += 1;
            if n < BATCH {
                next = rx.try_recv().ok();
            }
        }
        if wr.write_all(&buf).await.is_err() {
            return;
        }
    }
}

async fn ring_reader(
    mut cons: Consumer,
    reg: Arc<Registry>,
    worker: Arc<Worker>,
    mut stop: watch::Receiver<bool>,
) {
    let afd = match cons.data_fd_dup().and_then(AsyncBell::new) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("wsx-gateway: cannot watch ring doorbell: {e}");
            return;
        }
    };
    let mut idle_spins = 0u32;
    loop {
        if *stop.borrow() {
            return;
        }
        let mut batch: Vec<Record> = Vec::new();
        let n = match cons.drain(BATCH, |f| {
            batch.push(Record {
                kind: f.kind,
                flags: f.flags,
                conn: f.conn_id,
                payload: Bytes::copy_from_slice(f.payload),
            })
        }) {
            Ok(n) => n,
            Err(e) => {
                eprintln!("wsx-gateway: dropping worker {}: {e}", worker.id);
                return;
            }
        };
        for rec in batch {
            dispatch(rec, &reg, &worker).await;
        }
        if n > 0 {
            idle_spins = 0;
            continue;
        }
        // Hot path: stay awake briefly (yielding to the runtime), then park on the doorbell.
        if idle_spins < 64 {
            idle_spins += 1;
            tokio::task::yield_now().await;
            continue;
        }
        if !cons.arm() {
            continue;
        }
        tokio::select! {
            g = afd.wait() => if g.is_err() { return },
            _ = stop.changed() => return,
        }
        cons.disarm();
        idle_spins = 0;
    }
}

async fn ring_writer(
    mut prod: Producer,
    mut rx: mpsc::Receiver<Outgoing>,
    mut stop: watch::Receiver<bool>,
) {
    let afd = match prod.space_fd_dup().and_then(AsyncBell::new) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("wsx-gateway: cannot watch ring doorbell: {e}");
            return;
        }
    };
    loop {
        let first = tokio::select! {
            m = rx.recv() => match m { Some(m) => m, None => return },
            _ = stop.changed() => return,
        };
        let mut pending = vec![first];
        while pending.len() < BATCH {
            match rx.try_recv() {
                Ok(m) => pending.push(m),
                Err(_) => break,
            }
        }
        let mut i = 0;
        let mut full_spins = 0u32;
        while i < pending.len() {
            let mut b = prod.batch();
            let mut broke_full = false;
            while i < pending.len() {
                let m = &pending[i];
                match b.push(m.kind, m.conn, &m.payload) {
                    Ok(()) => i += 1,
                    Err(PushError::Full) => {
                        broke_full = true;
                        break;
                    }
                    Err(PushError::Corrupt) => return,
                    Err(e) => {
                        eprintln!("wsx-gateway: dropped a record for the worker ({e:?})");
                        i += 1;
                    }
                }
            }
            drop(b); // commit what fit
            if broke_full {
                if full_spins < 64 {
                    full_spins += 1;
                    tokio::task::yield_now().await;
                } else if prod.arm() {
                    tokio::select! {
                        g = afd.wait() => if g.is_err() { return },
                        _ = stop.changed() => return,
                    }
                    prod.disarm();
                }
            } else {
                full_spins = 0;
            }
        }
    }
}

fn clamp_close(code: u16) -> u16 {
    match code {
        1000 | 1001 | 1008 | 1009 | 1011 | 1012 | 1013 | 3000..=4999 => code,
        _ => 1000,
    }
}

async fn dispatch(rec: Record, reg: &Arc<Registry>, worker: &Arc<Worker>) {
    match rec.kind {
        kind::PING => {
            let _ = worker
                .tx
                .send(Outgoing::new(kind::PONG, 0, Bytes::new()))
                .await;
        }
        kind::QUERY => {
            if let Some((req, what, topic)) = payload::decode_query(&rec.payload) {
                if topic.len() > MAX_TOPIC {
                    return;
                }
                let v = if what == payload::Q_SEQ {
                    reg.seq(topic)
                } else {
                    reg.count(topic)
                };
                let _ = worker
                    .tx
                    .send(Outgoing::new(
                        kind::QUERY_RES,
                        0,
                        payload::encode_query_res(req, v).to_vec(),
                    ))
                    .await;
            }
        }
        kind::PUBLISH => {
            let Some(p) = payload::decode_publish(&rec.payload) else {
                return;
            };
            if p.topic.is_empty()
                || p.topic.len() > MAX_TOPIC
                || p.event.is_empty()
                || p.event.len() > MAX_EVENT
            {
                return;
            }
            if !frames::is_json_value(&p.data) {
                eprintln!(
                    "wsx-gateway: worker {} sent invalid JSON in PUBLISH; dropped",
                    worker.id
                );
                return;
            }
            reg.publish_routed(&p.topic, &p.event, &p.data, p.log, p.exclude)
                .await;
        }
        kind::SUBSCRIBE | kind::UNSUBSCRIBE if rec.conn == 0 => {
            // conn 0 means the worker itself is listening (live queries), not a client connection
            let Ok(topic) = std::str::from_utf8(&rec.payload) else {
                return;
            };
            if topic.is_empty() || topic.len() > MAX_TOPIC {
                return;
            }
            if rec.kind == kind::SUBSCRIBE {
                reg.listen(worker, topic);
            } else {
                reg.unlisten(worker.id, topic);
            }
        }
        kind::SEND
        | kind::BIN_OUT
        | kind::CLOSE
        | kind::SUBSCRIBE
        | kind::UNSUBSCRIBE
        | kind::AUTHED => {
            let Some(core) = reg.conn(rec.conn) else {
                return;
            };
            if core.worker != worker.id {
                return; // a worker can only act on its own connections
            }
            match rec.kind {
                kind::SEND => core.push(Out::Frame(rec.payload)),
                kind::BIN_OUT => core.push(Out::Binary(rec.payload)),
                kind::AUTHED => core.push(Out::Authed),
                kind::CLOSE => {
                    #[derive(serde::Deserialize)]
                    struct C {
                        #[serde(default)]
                        code: u16,
                        #[serde(default)]
                        reason: String,
                    }
                    let c: C = serde_json::from_slice(&rec.payload).unwrap_or(C {
                        code: 1000,
                        reason: String::new(),
                    });
                    let reason: String = c.reason.chars().take(60).collect();
                    core.push(Out::Close(clamp_close(c.code), reason));
                }
                kind::SUBSCRIBE | kind::UNSUBSCRIBE => {
                    let Ok(topic) = std::str::from_utf8(&rec.payload) else {
                        return;
                    };
                    if topic.is_empty() || topic.len() > MAX_TOPIC {
                        return;
                    }
                    if rec.kind == kind::SUBSCRIBE {
                        reg.subscribe(&core, topic);
                    } else {
                        reg.unsubscribe(&core, topic);
                    }
                }
                _ => unreachable!(),
            }
        }
        _ => {} // unknown kinds are ignored (forward compatibility)
    }
}
