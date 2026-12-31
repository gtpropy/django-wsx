//! wsx-bench echo|fanout --url ws://host:port/ [options]
//!
//! echo   : N connections, each keeps `depth` requests in flight (closed loop). Reports req/s + latency.
//! fanout : S subscribers join one topic; a publisher sends P events. Reports deliveries/s + latency.
//! Speaks the wsx JSON-RPC subset: {"id","method","params"} -> {"id","result"} and {"event",...}.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::{Mutex, Semaphore};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

fn arg<T: std::str::FromStr>(args: &[String], name: &str, default: T) -> T {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Open at most 16 connections at a time and retry: a burst of hundreds of simultaneous connects
/// overflows the listen backlog (macOS caps it at 128) and measures the OS, not the server.
async fn dial(url: &str, gate: &Arc<Semaphore>) -> Ws {
    let _permit = gate.acquire().await.unwrap();
    for attempt in 0..50u64 {
        match connect_async(url).await {
            Ok((ws, _)) => return ws,
            Err(_) => tokio::time::sleep(Duration::from_millis(20 * (attempt + 1))).await,
        }
    }
    panic!("could not connect to {url}");
}

fn pct(v: &mut [u64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_unstable();
    v[((v.len() as f64 - 1.0) * p) as usize] as f64 / 1000.0 // microseconds
}

fn report(name: &str, mut lat: Vec<u64>, count: u64, secs: f64, extra: &str) {
    println!(
        "{name}: {:>9.0}/s  p50 {:>8.0} us  p99 {:>8.0} us  p99.9 {:>9.0} us  n={count} {extra}",
        count as f64 / secs,
        pct(&mut lat, 0.50),
        pct(&mut lat, 0.99),
        pct(&mut lat, 0.999)
    );
}

async fn echo(
    url: String,
    conns: usize,
    depth: usize,
    secs: u64,
    payload: usize,
    method: String,
    work: u64,
) {
    let text = "x".repeat(payload);
    let label_method = method.clone();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = Arc::new(Semaphore::new(16));
    let mut tasks = Vec::new();
    for _ in 0..conns {
        let (url, text, stop, gate, method) = (
            url.clone(),
            text.clone(),
            stop.clone(),
            gate.clone(),
            method.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let ws = dial(&url, &gate).await;
            let (mut tx, mut rx) = ws.split();
            let _hello = rx.next().await;
            let mut lat: Vec<u64> = Vec::new();
            let mut inflight: HashMap<u64, Instant> = HashMap::new();
            let mut next = 1u64;
            let send = |id: u64| {
                Message::text(format!(
                    "{{\"id\":{id},\"method\":\"{method}\",\"params\":{{\"text\":\"{text}\",\"n\":{work}}}}}"
                ))
            };
            for _ in 0..depth {
                inflight.insert(next, Instant::now());
                tx.send(send(next)).await.unwrap();
                next += 1;
            }
            while let Some(Ok(msg)) = rx.next().await {
                let Message::Text(t) = msg else { continue };
                let Ok(v) = serde_json::from_str::<serde_json::Value>(&t) else {
                    continue;
                };
                let Some(id) = v.get("id").and_then(|i| i.as_u64()) else {
                    continue;
                };
                if let Some(start) = inflight.remove(&id) {
                    lat.push(start.elapsed().as_nanos() as u64);
                    if stop.load(Ordering::Relaxed) {
                        if inflight.is_empty() {
                            break;
                        }
                        continue;
                    }
                    inflight.insert(next, Instant::now());
                    tx.send(send(next)).await.unwrap();
                    next += 1;
                }
            }
            lat
        }));
    }
    tokio::time::sleep(Duration::from_millis(1500 + conns as u64 * 10)).await; // connect + warm-up
    let t0 = Instant::now();
    tokio::time::sleep(Duration::from_secs(secs)).await;
    stop.store(true, Ordering::Relaxed);
    let elapsed = t0.elapsed().as_secs_f64();
    let mut all = Vec::new();
    for t in tasks {
        all.extend(t.await.unwrap());
    }
    let n = all.len() as u64;
    report(
        &format!("{label_method:<6} conns={conns} depth={depth} payload={payload}B work={work}"),
        all,
        n,
        elapsed,
        "",
    );
}

async fn fanout(url: String, subs: usize, publishes: usize, rate: u64, payload: usize) {
    let base = Instant::now();
    let delivered = Arc::new(AtomicU64::new(0));
    let lat = Arc::new(Mutex::new(Vec::<u64>::new()));
    let gate = Arc::new(Semaphore::new(16));
    let mut ready = Vec::new();
    let mut tasks = Vec::new();
    for _ in 0..subs {
        let (url, delivered, lat, gate) =
            (url.clone(), delivered.clone(), lat.clone(), gate.clone());
        let (rtx, rrx) = tokio::sync::oneshot::channel::<()>();
        ready.push(rrx);
        tasks.push(tokio::spawn(async move {
            let ws = dial(&url, &gate).await;
            let (mut tx, mut rx) = ws.split();
            let _hello = rx.next().await;
            tx.send(Message::text(r#"{"id":1,"method":"join"}"#))
                .await
                .unwrap();
            let mut rtx = Some(rtx);
            let mut mine: Vec<u64> = Vec::new();
            while let Some(Ok(msg)) = rx.next().await {
                let Message::Text(t) = msg else { continue };
                if t.contains("\"event\"") {
                    if let Some(i) = t.find("\"t\":") {
                        let digits: String = t[i + 4..]
                            .chars()
                            .take_while(|c| c.is_ascii_digit())
                            .collect();
                        if let Ok(sent) = digits.parse::<u64>() {
                            mine.push((base.elapsed().as_nanos() as u64).saturating_sub(sent));
                        }
                    }
                    delivered.fetch_add(1, Ordering::Relaxed);
                } else if let Some(r) = rtx.take() {
                    let _ = r.send(());
                }
                if mine.len() >= publishes {
                    break;
                }
            }
            lat.lock().await.extend(mine);
        }));
    }
    for r in ready {
        let _ = r.await;
    }
    let ws = dial(&url, &gate).await;
    let (mut tx, mut rx) = ws.split();
    tokio::spawn(async move { while rx.next().await.is_some() {} });
    let pad = "p".repeat(payload);
    let t0 = Instant::now();
    let gap = Duration::from_secs_f64(1.0 / rate as f64);
    for i in 0..publishes {
        let t = base.elapsed().as_nanos() as u64;
        tx.send(Message::text(format!(
            "{{\"id\":{},\"method\":\"announce\",\"params\":{{\"t\":{t},\"pad\":\"{pad}\"}}}}",
            i + 2
        )))
        .await
        .unwrap();
        tokio::time::sleep(gap).await;
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let want = (subs * publishes) as u64;
    while delivered.load(Ordering::Relaxed) < want && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let elapsed = t0.elapsed().as_secs_f64();
    let got = delivered.load(Ordering::Relaxed);
    let l = lat.lock().await.clone();
    report(
        &format!("fanout subs={subs} pubs={publishes}@{rate}/s payload={payload}B"),
        l,
        got,
        elapsed,
        &format!("delivered {got}/{want}"),
    );
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let url: String = arg(&args, "--url", "ws://127.0.0.1:8000/".to_string());
    match args.first().map(String::as_str) {
        Some("echo") => {
            echo(
                url,
                arg(&args, "--conns", 64),
                arg(&args, "--depth", 1),
                arg(&args, "--secs", 8),
                arg(&args, "--payload", 64),
                arg(&args, "--method", "echo".to_string()),
                arg(&args, "--work", 0),
            )
            .await
        }
        Some("fanout") => fanout(url, arg(&args, "--subs", 200), arg(&args, "--publishes", 500), arg(&args, "--rate", 500), arg(&args, "--payload", 64)).await,
        _ => eprintln!("usage: wsx-bench echo|fanout --url URL [--conns N --depth D --secs S --payload B | --subs N --publishes P --rate R]"),
    }
}
