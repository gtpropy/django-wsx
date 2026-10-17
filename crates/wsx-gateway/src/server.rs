//! Client-facing WebSocket server.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{http, Error as WsError, Message, Utf8Bytes};
use tokio_tungstenite::{accept_hdr_async_with_config, WebSocketStream};
use wsx_core::limits::{Bucket, Rate};
use wsx_core::peek::{peek_with, Peek};
use wsx_core::record::kind;
use wsx_core::template::Spec;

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

type Ws<S> = WebSocketStream<Limited<S>>;

struct ReqInfo {
    msgpack: bool,
    path: String,
    query: String,
    headers: Vec<(String, String)>,
}

fn reject(status: u16, msg: &str) -> ErrorResponse {
    http::Response::builder()
        .status(status)
        .body(Some(msg.to_owned()))
        .expect("static response")
}

fn text(b: Bytes) -> Option<Message> {
    Utf8Bytes::try_from(b).ok().map(Message::Text)
}

async fn send_timed<S>(sink: &mut S, m: Message, cfg: &Config) -> Result<(), ()>
where
    S: futures_util::Sink<Message> + Unpin,
{
    match tokio::time::timeout(cfg.write_timeout, sink.send(m)).await {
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

fn encode_for(msgpack: bool, frame: Bytes) -> Option<Message> {
    if msgpack {
        json_to_msgpack(&frame).map(|v| Message::Binary(v.into()))
    } else {
        text(frame)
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
    let info: Arc<Mutex<Option<ReqInfo>>> = Arc::new(Mutex::new(None));
    let (info2, cfg2) = (info.clone(), cfg.clone());
    // The handshake callback's error type is fixed by tungstenite.
    #[allow(clippy::result_large_err)]
    let callback = move |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
        if let Some(allowed) = &cfg2.origins {
            let origin = req.headers().get("origin").and_then(|v| v.to_str().ok());
            match origin {
                Some(o) if allowed.iter().any(|a| a == o) => {}
                None if !cfg2.require_origin => {}
                _ => return Err(reject(403, "origin not allowed")),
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
        let mut resp = resp;
        if msgpack {
            resp.headers_mut().insert(
                "sec-websocket-protocol",
                http::HeaderValue::from_static("wsx.msgpack"),
            );
        } else if offered.iter().any(|p| p == "wsx.json") {
            resp.headers_mut().insert(
                "sec-websocket-protocol",
                http::HeaderValue::from_static("wsx.json"),
            );
        }
        *info2.lock().unwrap() = Some(ReqInfo {
            msgpack,
            path: req.uri().path().to_owned(),
            query: req.uri().query().unwrap_or("").to_owned(),
            headers: req
                .headers()
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_owned()))
                .collect(),
        });
        Ok(resp)
    };
    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(cfg.max_frame))
        .max_frame_size(Some(cfg.max_frame));
    let open = Arc::new(AtomicBool::new(false));
    let limited = Limited {
        inner: stream,
        budget: cfg.max_handshake_bytes,
        open: open.clone(),
    };
    // A client that never finishes the upgrade (slowloris) or sends an endless header block is dropped.
    let ws = match tokio::time::timeout(
        cfg.handshake_timeout,
        accept_hdr_async_with_config(limited, callback, Some(ws_cfg)),
    )
    .await
    {
        Ok(Ok(ws)) => ws,
        _ => return,
    };
    open.store(true, Ordering::Relaxed);
    let Some(info) = info.lock().unwrap().take() else {
        return;
    };
    run_conn(ws, peer, info, reg, cfg).await;
}

async fn close_now<S: AsyncRead + AsyncWrite + Unpin>(mut ws: Ws<S>, code: u16, reason: &str) {
    let _ = ws
        .close(Some(CloseFrame {
            code: CloseCode::from(code),
            reason: reason.into(),
        }))
        .await;
}

async fn run_conn<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    ws: Ws<S>,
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
    let (mut sink, mut stream) = ws.split();
    let msgpack = info.msgpack;
    let spec = reg.spec();

    let close: Option<(u16, String)> = 'conn: {
        if worker.tx.send(connect_rec).await.is_err() {
            break 'conn Some((1012, "worker_gone".into()));
        }
        if let Some(m) = encode_for(msgpack, hello) {
            if send_timed(&mut sink, m, &cfg).await.is_err() {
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
                        if let Some(m) = encode_for(msgpack, b) {
                            if send_timed(&mut sink, m, &cfg).await.is_err() { break None; }
                        }
                    }
                },
                _ = tick.tick() => {
                    if last_seen.elapsed() > cfg.idle_timeout { break Some((1001, "idle".into())); }
                    if send_timed(&mut sink, Message::Ping(Bytes::new()), &cfg).await.is_err() { break None; }
                }
                msg = stream.next() => match msg {
                    None => break None,
                    Some(Err(WsError::Capacity(_))) => break Some((1009, "frame_too_large".into())),
                    Some(Err(_)) => break None,
                    Some(Ok(m)) => {
                        last_seen = Instant::now();
                        match m {
                            Message::Text(t) if !msgpack => {
                                match on_text(t.as_bytes(), &core, &reg, &worker, &cfg, &spec, &mut bucket, authed, auth_required).await {
                                    Flow::Continue => {}
                                    Flow::Close(c, r) => break Some((c, r.into())),
                                }
                            }
                            Message::Binary(b) if msgpack => {
                                if b.len() > cfg.max_frame { break Some((1009, "frame_too_large".into())); }
                                let Some(json) = msgpack_to_json(&b) else { break Some((1007, "invalid_msgpack".into())); };
                                match on_text(&json, &core, &reg, &worker, &cfg, &spec, &mut bucket, authed, auth_required).await {
                                    Flow::Continue => {}
                                    Flow::Close(c, r) => break Some((c, r.into())),
                                }
                            }
                            Message::Text(_) if msgpack => break Some((1003, "text_not_allowed".into())),
                            Message::Binary(_) if !authed => break Some((4400, "binary_not_allowed".into())),
                            Message::Binary(_) => {}
                            Message::Ping(p) => {
                                if send_timed(&mut sink, Message::Pong(p), &cfg).await.is_err() { break None; }
                            }
                            Message::Close(_) => break None,
                            _ => {}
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
        let frame = CloseFrame {
            code: CloseCode::from(code),
            reason: reason.into(),
        };
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            sink.send(Message::Close(Some(frame))),
        )
        .await;
    }
    let _ = sink.close().await;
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
    if let Some((rate, b)) = bucket {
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
