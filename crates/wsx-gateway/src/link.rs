//! Worker links over a Unix socket (see docs/protocol.md, section 2).
//!
//! Everything read from a worker is treated as hostile: sizes are bounded, JSON is validated
//! before it reaches a client, and a worker can only touch connections pinned to it.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde_json::value::RawValue;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;
use wsx_core::frames;
use wsx_core::record::{self, kind, payload, Decoder, Record};

use crate::config::Config;
use crate::registry::{Out, Registry, Worker};

const MAX_TOPIC: usize = 256;
const MAX_EVENT: usize = 128;
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);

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
    #[serde(borrow)]
    hello: &'a RawValue,
}

async fn handle(stream: UnixStream, reg: Arc<Registry>, cfg: Arc<Config>) {
    let (mut rd, mut wr) = stream.into_split();
    let mut dec = Decoder::new(cfg.max_frame.clamp(1024 * 1024, record::DEFAULT_MAX_PAYLOAD));

    // ---- handshake: first record must be HELLO with the shared token ----
    let first = tokio::time::timeout(HELLO_TIMEOUT, async {
        loop {
            match dec.next_record() {
                Ok(Some(r)) => return Some(r),
                Ok(None) => {}
                Err(_) => return None,
            }
            if rd.read_buf(dec.buffer()).await.ok()? == 0 {
                return None;
            }
        }
    })
    .await;
    let Some(Some(first)) = first.ok() else { return };
    if first.kind != kind::HELLO {
        return;
    }
    let Ok(hello) = serde_json::from_slice::<Hello>(&first.payload) else { return };
    if !bool::from(hello.token.as_bytes().ct_eq(cfg.link_token.as_bytes())) {
        eprintln!("wsx-gateway: worker presented a bad link token");
        return;
    }
    reg.set_hello(frames::hello(hello.hello.get().as_bytes()), hello.auth == "required");

    let (tx, mut rx) = mpsc::channel::<Bytes>(cfg.link_queue);
    let worker = reg.add_worker(tx);
    let writer = tokio::spawn(async move {
        while let Some(b) = rx.recv().await {
            if wr.write_all(&b).await.is_err() {
                break;
            }
        }
    });

    // ---- read loop ----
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
        match rd.read_buf(dec.buffer()).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }

    reg.remove_worker(worker.id);
    reg.close_worker_conns(worker.id, 1012);
    writer.abort();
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
            let _ = worker.tx.send(record::encode(kind::PONG, 0, 0, b"")).await;
        }
        kind::QUERY => {
            if let Some((req, what, topic)) = payload::decode_query(&rec.payload) {
                if topic.len() > MAX_TOPIC {
                    return;
                }
                let v = if what == payload::Q_SEQ { reg.seq(topic) } else { reg.count(topic) };
                let _ = worker.tx.send(record::encode(kind::QUERY_RES, 0, 0, &payload::encode_query_res(req, v))).await;
            }
        }
        kind::PUBLISH => {
            let Some(p) = payload::decode_publish(&rec.payload) else { return };
            if p.topic.is_empty() || p.topic.len() > MAX_TOPIC || p.event.is_empty() || p.event.len() > MAX_EVENT {
                return;
            }
            if !frames::is_json_value(&p.data) {
                eprintln!("wsx-gateway: worker {} sent invalid JSON in PUBLISH; dropped", worker.id);
                return;
            }
            reg.publish(&p.topic, &p.event, &p.data, p.log, p.exclude);
        }
        kind::SEND | kind::CLOSE | kind::SUBSCRIBE | kind::UNSUBSCRIBE | kind::AUTHED => {
            let Some(core) = reg.conn(rec.conn) else { return };
            if core.worker != worker.id {
                return; // a worker can only act on its own connections
            }
            match rec.kind {
                kind::SEND => core.push(Out::Frame(rec.payload)),
                kind::AUTHED => core.push(Out::Authed),
                kind::CLOSE => {
                    #[derive(serde::Deserialize)]
                    struct C {
                        #[serde(default)]
                        code: u16,
                        #[serde(default)]
                        reason: String,
                    }
                    let c: C = serde_json::from_slice(&rec.payload).unwrap_or(C { code: 1000, reason: String::new() });
                    let reason: String = c.reason.chars().take(60).collect();
                    core.push(Out::Close(clamp_close(c.code), reason));
                }
                kind::SUBSCRIBE | kind::UNSUBSCRIBE => {
                    let Ok(topic) = std::str::from_utf8(&rec.payload) else { return };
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
