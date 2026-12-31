//! Client-facing WebSocket server.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use futures_util::SinkExt;
use http_body_util::Empty;
use hyper::body::Incoming;
use hyper::header::HeaderValue;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::{mpsc, oneshot};
use wsx_core::limits::{Bucket, Rate};
use wsx_core::peek::{peek_with, Peek};
use wsx_core::record::kind;
use wsx_core::template::Spec;
use yawc::close::CloseCode;
use yawc::{CompressionLevel, Frame, OpCode, Options, UpgradeFut, WebSocket, WebSocketError};

use crate::config::Config;
use crate::link;
use crate::registry::{ConnCore, Out, Outgoing, Registry, Worker};

pub struct Handle {
    pub ws_addr: SocketAddr,
    pub reg: Arc<Registry>,
    pub tls: Option<Arc<crate::tls::Tls>>,
}

/// Bind both listeners and start accepting. Returns once ready.
pub async fn start(cfg: Config) -> std::io::Result<Handle> {
    let cfg = Arc::new(cfg);
    let reg = Registry::new(cfg.replay, cfg.max_topics);
    // Validate the certificate first: a bad one should be the error the operator sees.
    let tls = cfg.tls.clone().map(crate::tls::Tls::new).transpose()?;

    let _ = std::fs::remove_file(&cfg.worker_socket);
    let ul = UnixListener::bind(&cfg.worker_socket)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cfg.worker_socket, std::fs::Permissions::from_mode(0o600))?;
    }
    if let Some(cc) = cfg.cluster.clone() {
        crate::cluster::Cluster::start(cc, reg.clone()).await?;
    }
    tokio::spawn(link::serve(ul, reg.clone(), cfg.clone()));

    let tl = TcpListener::bind(cfg.listen).await?;
    let ws_addr = tl.local_addr()?;
    let (r2, c2, t2) = (reg.clone(), cfg.clone(), tls.clone());
    tokio::spawn(async move {
        loop {
            match tl.accept().await {
                Ok((stream, peer)) => {
                    let _ = stream.set_nodelay(true);
                    // Admission control happens before any work is done for the client.
                    let Some(slot) = r2.admit(peer.ip(), c2.max_conns, c2.max_conns_per_ip) else {
                        drop(stream);
                        continue;
                    };
                    let (r3, c3, t3) = (r2.clone(), c2.clone(), t2.clone());
                    tokio::spawn(async move {
                        match t3 {
                            Some(tls) => {
                                // the TLS handshake gets the same deadline as the HTTP upgrade
                                if let Ok(Ok(secured)) = tokio::time::timeout(
                                    c3.handshake_timeout,
                                    tls.acceptor().accept(stream),
                                )
                                .await
                                {
                                    conn_task(secured, peer, r3, c3).await;
                                }
                            }
                            None => conn_task(stream, peer, r3, c3).await,
                        }
                        drop(slot);
                    });
                }
                Err(e) => {
                    eprintln!("wsx-gateway: accept failed: {e}");
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        }
    });
    Ok(Handle { ws_addr, reg, tls })
}

/// The HTTP upgrade request is read from an untrusted peer before any framing limits apply, so cap
/// how many bytes it may take. The cap is lifted once the handshake succeeds.
struct Limited<S> {
    inner: S,
    budget: usize,
    open: Arc<AtomicBool>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Limited<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let me = &mut *self;
        if !me.open.load(Ordering::Relaxed) {
            if me.budget == 0 {
                return Poll::Ready(Err(std::io::Error::other("handshake too large")));
            }
            let before = buf.filled().len();
            let r = Pin::new(&mut me.inner).poll_read(cx, buf);
            let got = buf.filled().len() - before;
            me.budget = me.budget.saturating_sub(got);
            return r;
        }
        Pin::new(&mut me.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Limited<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct ReqInfo {
    msgpack: bool,
    path: String,
    query: String,
    headers: Vec<(String, String)>,
}

type UpgradeSlot = Arc<Mutex<Option<oneshot::Sender<(UpgradeFut, ReqInfo)>>>>;

fn status(code: u16) -> Response<Empty<Bytes>> {
    Response::builder()
        .status(code)
        .body(Empty::new())
        .expect("static response")
}

/// WebSocket limits and (optional) per-message deflate. Compression is off unless asked for, and
/// without context takeover by default: each message is compressed independently, so one message's
/// content cannot be probed through the size of another (CRIME/BREACH-style attacks).
fn ws_options(cfg: &Config) -> Options {
    let mut o = Options::default()
        .with_max_payload_read(cfg.max_frame) // applies to the *decompressed* size
        .with_max_read_buffer(cfg.max_frame.saturating_mul(2))
        .with_utf8();
    if cfg.compress {
        o = o.with_compression_level(CompressionLevel::new(u32::from(cfg.compress_level)));
        if !cfg.compress_context_takeover {
            o = o.server_no_context_takeover().client_no_context_takeover();
        }
    } else {
        o = o.without_compression();
    }
    o
}

/// The HTTP side of the handshake: Origin policy, subprotocol choice, then the WebSocket upgrade.
fn handle_upgrade(
    req: &mut Request<Incoming>,
    cfg: &Config,
    slot: &UpgradeSlot,
) -> Response<Empty<Bytes>> {
    if let Some(path) = &cfg.path {
        if req.uri().path() != path {
            return status(404);
        }
    }
    if let Some(allowed) = &cfg.origins {
        let origin = req.headers().get("origin").and_then(|v| v.to_str().ok());
        match origin {
            Some(o) if allowed.iter().any(|a| a == o) => {}
            None if !cfg.require_origin => {}
            _ => return status(403),
        }
    }
    let offered: Vec<String> = req
        .headers()
        .get_all("sec-websocket-protocol")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(',').map(|p| p.trim().to_owned()))
        .collect();
    let msgpack = offered.iter().any(|p| p == "wsx.msgpack");
    let info = ReqInfo {
        msgpack,
        path: req.uri().path().to_owned(),
        query: req.uri().query().unwrap_or("").to_owned(),
        headers: req
            .headers()
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_owned()))
            .collect(),
    };
    let Ok((mut resp, fut)) = WebSocket::upgrade_with_options(&mut *req, ws_options(cfg)) else {
        return status(400);
    };
    if msgpack {
        resp.headers_mut().insert(
            "sec-websocket-protocol",
            HeaderValue::from_static("wsx.msgpack"),
        );
    } else if offered.iter().any(|p| p == "wsx.json") {
        resp.headers_mut().insert(
            "sec-websocket-protocol",
            HeaderValue::from_static("wsx.json"),
        );
    }
    match slot.lock().unwrap().take() {
        Some(tx) => {
            let _ = tx.send((fut, info));
            resp
        }
        None => status(400), // one upgrade per connection
    }
}

fn text_frame(b: Bytes) -> Option<Frame> {
    std::str::from_utf8(&b).ok()?;
    Some(Frame::text(b))
}

async fn send_timed<S>(ws: &mut WebSocket<S>, f: Frame, cfg: &Config) -> Result<(), ()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    match tokio::time::timeout(cfg.write_timeout, ws.send(f)).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(()),
    }
}

/// JSON <-> MessagePack at the edge: workers and the registry only ever see JSON.
fn json_to_msgpack(b: &[u8]) -> Option<Vec<u8>> {
    let mut de = serde_json::Deserializer::from_slice(b);
    let mut out = Vec::with_capacity(b.len());
    serde_transcode::transcode(&mut de, &mut rmp_serde::Serializer::new(&mut out)).ok()?;
    de.end().ok()?;
    Some(out)
}

fn msgpack_to_json(b: &[u8]) -> Option<Vec<u8>> {
    let mut de = rmp_serde::Deserializer::new(b);
    let mut out = Vec::with_capacity(b.len() * 2);
    serde_transcode::transcode(&mut de, &mut serde_json::Serializer::new(&mut out)).ok()?;
    // reject trailing garbage: exactly one value per frame
    if !de.into_inner().is_empty() {
        return None;
    }
    Some(out)
}

fn encode_for(msgpack: bool, frame: Bytes) -> Option<Frame> {
    if msgpack {
        json_to_msgpack(&frame).map(Frame::binary)
    } else {
        text_frame(frame)
    }
}

enum Flow {
    Continue,
    Close(u16, &'static str),
}

async fn conn_task<S>(stream: S, peer: SocketAddr, reg: Arc<Registry>, cfg: Arc<Config>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let open = Arc::new(AtomicBool::new(false));
    let io = TokioIo::new(Limited {
        inner: stream,
        budget: cfg.max_handshake_bytes,
        open: open.clone(),
    });
    let (tx, rx) = oneshot::channel::<(UpgradeFut, ReqInfo)>();
    let slot: UpgradeSlot = Arc::new(Mutex::new(Some(tx)));
    let cfg2 = cfg.clone();
    let service = service_fn(move |mut req: Request<Incoming>| {
        let (cfg, slot) = (cfg2.clone(), slot.clone());
        async move { Ok::<_, std::convert::Infallible>(handle_upgrade(&mut req, &cfg, &slot)) }
    });
    // hyper parses the request head with a size cap and its own header timeout; the overall
    // handshake deadline below also covers a client that stalls after the headers.
    let conn = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(cfg.handshake_timeout)
        .max_buf_size(cfg.max_handshake_bytes.max(8192))
        .serve_connection(io, service)
        .with_upgrades();
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    let Ok(Ok((fut, info))) = tokio::time::timeout(cfg.handshake_timeout, rx).await else {
        driver.abort();
        return;
    };
    let Ok(Ok(ws)) = tokio::time::timeout(cfg.handshake_timeout, fut).await else {
        driver.abort();
        return;
    };
    open.store(true, Ordering::Relaxed);
    run_conn(ws, peer, info, reg, cfg).await;
    driver.abort();
}

async fn close_now<S: AsyncRead + AsyncWrite + Unpin>(
    mut ws: WebSocket<S>,
    code: u16,
    reason: &str,
) {
    let _ = ws.send(Frame::close(CloseCode::from(code), reason)).await;
    let _ = ws.close().await;
}

async fn run_conn<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    mut ws: WebSocket<S>,
    peer: SocketAddr,
    info: ReqInfo,
    reg: Arc<Registry>,
    cfg: Arc<Config>,
) {
    let (Some(worker), Some((hello, auth_required))) = (reg.pick_worker(), reg.hello()) else {
        return close_now(ws, 1013, "no_workers").await;
    };
    let id = reg.new_conn_id();
    let (tx, mut rx) = mpsc::channel::<Out>(cfg.queue);
    let core = ConnCore::new(id, worker.id, tx);
    reg.add_conn(core.clone());
    worker
        .conns
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    let connect = serde_json::json!({
        "ip": peer.ip().to_string(), "path": info.path, "query": info.query,
        "headers": info.headers.iter().map(|(k, v)| [k, v]).collect::<Vec<_>>(),
    });
    let connect_rec = Outgoing::new(kind::CONNECT, id, connect.to_string().into_bytes());
    let msgpack = info.msgpack;
    let spec = reg.spec();

    let close: Option<(u16, String)> = 'conn: {
        if worker.tx.send(connect_rec).await.is_err() {
            break 'conn Some((1012, "worker_gone".into()));
        }
        if let Some(f) = encode_for(msgpack, hello) {
            if send_timed(&mut ws, f, &cfg).await.is_err() {
                break 'conn None;
            }
        }
        let mut authed = !auth_required;
        let mut bucket = cfg.conn_rate.map(|r| (r, Bucket::new(r, Instant::now())));
        let deadline = tokio::time::sleep(cfg.auth_timeout);
        tokio::pin!(deadline);
        let mut tick = tokio::time::interval(cfg.idle_timeout / 3);
        let mut last_seen = Instant::now();

        loop {
            tokio::select! {
                biased;
                _ = core.killed_signal() => {
                    let code = core.killed();
                    break Some((code, match code { 1008 => "slow_consumer", 1012 => "worker_gone", 1001 => "going_away", _ => "closed" }.into()));
                }
                _ = &mut deadline, if !authed => break Some((4401, "auth_timeout".into())),
                out = rx.recv() => match out {
                    None => break None,
                    Some(Out::Authed) => authed = true,
                    Some(Out::Close(c, r)) => break Some((c, r)),
                    Some(Out::Frame(b)) => {
                        if let Some(f) = encode_for(msgpack, b) {
                            if send_timed(&mut ws, f, &cfg).await.is_err() { break None; }
                        }
                    }
                    Some(Out::Binary(b)) => {
                        if send_timed(&mut ws, Frame::binary(b), &cfg).await.is_err() { break None; }
                    }
                },
                _ = tick.tick() => {
                    if last_seen.elapsed() > cfg.idle_timeout { break Some((1001, "idle".into())); }
                    if send_timed(&mut ws, Frame::ping(Bytes::new()), &cfg).await.is_err() { break None; }
                }
                res = ws.next_frame() => match res {
                    Err(WebSocketError::FrameTooLarge) => break Some((1009, "frame_too_large".into())),
                    Err(WebSocketError::InvalidUTF8) => break Some((1007, "invalid_utf8".into())),
                    Err(_) => break None,
                    Ok(frame) => {
                        last_seen = Instant::now();
                        match frame.opcode() {
                            OpCode::Text if !msgpack => {
                                match on_text(frame.payload(), &core, &reg, &worker, &cfg, &spec, &mut bucket, authed, auth_required).await {
                                    Flow::Continue => {}
                                    Flow::Close(c, r) => break Some((c, r.into())),
                                }
                            }
                            OpCode::Binary if is_stream_frame(frame.payload()) => {
                                match on_binary(frame.payload(), &core, &worker, &cfg, authed || !auth_required).await {
                                    Flow::Continue => {}
                                    Flow::Close(c, r) => break Some((c, r.into())),
                                }
                            }
                            OpCode::Binary if msgpack => {
                                let b = frame.payload();
                                if b.len() > cfg.max_frame { break Some((1009, "frame_too_large".into())); }
                                let Some(json) = msgpack_to_json(b) else { break Some((1007, "invalid_msgpack".into())); };
                                match on_text(&json, &core, &reg, &worker, &cfg, &spec, &mut bucket, authed, auth_required).await {
                                    Flow::Continue => {}
                                    Flow::Close(c, r) => break Some((c, r.into())),
                                }
                            }
                            OpCode::Text => break Some((1003, "text_not_allowed".into())),
                            OpCode::Binary if !authed => break Some((4400, "binary_not_allowed".into())),
                            OpCode::Binary => break Some((1003, "bad_binary_frame".into())),
                            OpCode::Close => break None,
                            _ => {} // ping/pong are answered by the library
                        }
                    }
                },
            }
        }
    };

    reg.remove_conn(id);
    worker
        .conns
        .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    let closed = serde_json::json!({ "code": close.as_ref().map_or(1000, |c| c.0) });
    let _ = worker.tx.try_send(Outgoing::new(
        kind::CLOSED,
        id,
        closed.to_string().into_bytes(),
    ));
    if let Some((code, reason)) = close {
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            ws.send(Frame::close(CloseCode::from(code), reason)),
        )
        .await;
    }
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), ws.close()).await;
}

/// A binary stream frame: `0xC1 | flags | u32 id | payload` (0xC1 is never valid MessagePack, so the
/// marker also works on connections that use the `wsx.msgpack` subprotocol).
fn is_stream_frame(b: &[u8]) -> bool {
    b.first() == Some(&0xC1)
}

async fn on_binary(
    data: &[u8],
    core: &Arc<ConnCore>,
    worker: &Arc<Worker>,
    cfg: &Config,
    authed: bool,
) -> Flow {
    if data.len() > cfg.max_frame {
        return Flow::Close(1009, "frame_too_large");
    }
    if data.len() < 6 || data[1] & !1 != 0 {
        return Flow::Close(1003, "bad_binary_frame");
    }
    if !authed {
        return Flow::Close(4400, "binary_not_allowed");
    }
    let rec = Outgoing::new(kind::BIN_IN, core.id, Bytes::copy_from_slice(data));
    if worker.tx.send(rec).await.is_err() {
        return Flow::Close(1012, "worker_gone");
    }
    Flow::Continue
}

#[allow(clippy::too_many_arguments)]
async fn on_text(
    data: &[u8],
    core: &Arc<ConnCore>,
    reg: &Arc<Registry>,
    worker: &Arc<Worker>,
    cfg: &Config,
    spec: &Spec,
    bucket: &mut Option<(Rate, Bucket)>,
    authed: bool,
    auth_required: bool,
) -> Flow {
    if data.len() > cfg.max_frame {
        return Flow::Close(1009, "frame_too_large");
    }
    let pk = peek_with(data, &spec.keys);
    if let Some((rate, b)) = bucket.as_mut().filter(|_| pk != Peek::Ack) {
        let charge = match &pk {
            Peek::Batch(n) => *n as f64,
            _ => 1.0,
        };
        if let Err(retry) = b.take(*rate, charge, Instant::now()) {
            match &pk {
                Peek::Call { id: None, .. } | Peek::Cancel => {} // notifications get no reply
                Peek::Call { id, .. } => core.push(Out::Frame(spec.error(
                    *id,
                    "rate_limited",
                    429,
                    "Too many requests",
                    Some(retry.as_secs_f64()),
                ))),
                _ => core.push(Out::Frame(spec.error(
                    None,
                    "rate_limited",
                    429,
                    "Too many requests",
                    Some(retry.as_secs_f64()),
                ))),
            }
            return Flow::Continue;
        }
    }
    match pk {
        Peek::Call {
            id: Some(id),
            method: "sys.ping",
        } => {
            core.push(Out::Frame(spec.result(id, "\"pong\"")));
            return Flow::Continue;
        }
        Peek::Call {
            id,
            method: "sys.resume",
        } => {
            let Some(id) = id else { return Flow::Continue };
            resume(data, id, core, reg, spec, authed || !auth_required);
            return Flow::Continue;
        }
        _ => {}
    }
    let rec = Outgoing::new(kind::FRAME, core.id, Bytes::copy_from_slice(data));
    if worker.tx.send(rec).await.is_err() {
        return Flow::Close(1012, "worker_gone");
    }
    Flow::Continue
}

fn resume(data: &[u8], id: &str, core: &Arc<ConnCore>, reg: &Arc<Registry>, spec: &Spec, ok: bool) {
    if !ok {
        core.push(Out::Frame(spec.error(
            Some(id),
            "unauthenticated",
            401,
            "Authentication required",
            None,
        )));
        return;
    }
    let topics = serde_json::from_slice::<serde_json::Value>(data)
        .ok()
        .and_then(|v| {
            v.get(spec.keys.params.as_str())?
                .get("topics")?
                .as_object()
                .cloned()
        });
    let Some(topics) = topics else {
        core.push(Out::Frame(spec.error(
            Some(id),
            "validation_failed",
            422,
            "Expected an object of topic -> last seq.",
            None,
        )));
        return;
    };
    let mut gaps: Vec<&str> = Vec::new();
    for (topic, after) in &topics {
        match after.as_u64() {
            Some(after) if Registry::has_topic(core, topic) => match reg.replay(topic, after) {
                Some(frames) => frames.into_iter().for_each(|f| core.push(Out::Frame(f))),
                None => gaps.push(topic),
            },
            _ => gaps.push(topic),
        }
    }
    let gaps_json = serde_json::to_string(&gaps).unwrap_or_else(|_| "[]".into());
    core.push(Out::Frame(
        spec.result(id, &format!("{{\"gaps\":{gaps_json}}}")),
    ));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_and_msgpack_roundtrip_preserves_structure() {
        let json = br#"{"id":7,"method":"m","params":{"a":[1,2.5,"x",null,true],"n":{"k":-3}}}"#;
        let mp = json_to_msgpack(json).unwrap();
        assert!(mp.len() < json.len());
        let back = msgpack_to_json(&mp).unwrap();
        let a: serde_json::Value = serde_json::from_slice(json).unwrap();
        let b: serde_json::Value = serde_json::from_slice(&back).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn invalid_msgpack_is_rejected_not_panicked_on() {
        for bad in [
            &b"\xc1"[..],
            b"\x81\xc0\x01", /* non-string map key */
            b"",
            b"\x92\x01", /* truncated */
        ] {
            assert!(msgpack_to_json(bad).is_none(), "{bad:?}");
        }
        // one value per frame: trailing bytes are an error
        let mut two = json_to_msgpack(b"1").unwrap();
        two.extend(json_to_msgpack(b"2").unwrap());
        assert!(msgpack_to_json(&two).is_none());
    }

    #[test]
    fn invalid_json_is_not_transcoded() {
        assert!(json_to_msgpack(b"{").is_none());
        assert!(json_to_msgpack(b"1 2").is_none());
    }
}
