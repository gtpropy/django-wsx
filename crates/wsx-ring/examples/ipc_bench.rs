//! IPC micro-benchmark: shared-memory ring vs Unix domain socket.
//!
//! Run: cargo run --release -p wsx-ring --example ipc_bench
//!
//! Both sides run as threads of one process, so this measures the transport
//! itself (memory ordering, syscalls, wake-ups), not process scheduling. The
//! ring uses the same atomics across processes.

use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::thread;
use std::time::{Duration, Instant};

use wsx_ring::{channel, PushError};

const CAP: usize = 1 << 20;
const KIND_MSG: u8 = 1;
const KIND_STOP: u8 = 2;

fn pct(v: &mut [u64], p: f64) -> u64 {
    v.sort_unstable();
    v[((v.len() as f64 - 1.0) * p) as usize]
}

fn report_lat(name: &str, mut v: Vec<u64>) {
    let mean = v.iter().sum::<u64>() as f64 / v.len() as f64;
    println!(
        "{name:<34} mean {:>8.0} ns   p50 {:>7} ns   p99 {:>8} ns   p99.9 {:>8} ns",
        mean,
        pct(&mut v, 0.50),
        pct(&mut v, 0.99),
        pct(&mut v, 0.999)
    );
}

/// Ping-pong over two rings. `spin == 0` forces the park/doorbell path.
fn lat_ring(iters: usize, spin: u32, size: usize) -> Vec<u64> {
    let (mut p_ab, mut c_ab) = channel(CAP).unwrap();
    let (mut p_ba, mut c_ba) = channel(CAP).unwrap();
    let echo = thread::spawn(move || {
        let mut stop = false;
        while !stop {
            c_ab.wait(spin, Some(Duration::from_millis(50))).unwrap();
            c_ab.drain(64, |f| {
                if f.kind == KIND_STOP {
                    stop = true;
                } else {
                    p_ba.push(KIND_MSG, f.conn_id, f.payload).unwrap();
                }
            })
            .unwrap();
        }
    });
    let payload = vec![7u8; size];
    let mut out = Vec::with_capacity(iters);
    for i in 0..iters + 1000 {
        let t = Instant::now();
        p_ab.push(KIND_MSG, i as u64, &payload).unwrap();
        loop {
            c_ba.wait(spin, Some(Duration::from_millis(50))).unwrap();
            if c_ba.drain(1, |_| {}).unwrap() > 0 {
                break;
            }
        }
        if i >= 1000 {
            out.push(t.elapsed().as_nanos() as u64);
        }
    }
    p_ab.push(KIND_STOP, 0, &[]).unwrap();
    echo.join().unwrap();
    out
}

fn tune(s: &UnixStream) {
    let sz: libc::c_int = 1 << 20;
    for opt in [libc::SO_SNDBUF, libc::SO_RCVBUF] {
        // SAFETY: valid fd, pointer to a c_int of the stated size.
        unsafe {
            libc::setsockopt(
                s.as_raw_fd(),
                libc::SOL_SOCKET,
                opt,
                (&sz as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
}

fn lat_uds(iters: usize, size: usize) -> Vec<u64> {
    let (mut a, b) = UnixStream::pair().unwrap();
    tune(&a);
    tune(&b);
    let echo = thread::spawn(move || {
        let mut b = b;
        let mut buf = vec![0u8; size];
        while b.read_exact(&mut buf).is_ok() {
            if b.write_all(&buf).is_err() {
                break;
            }
        }
    });
    let payload = vec![7u8; size];
    let mut reply = vec![0u8; size];
    let mut out = Vec::with_capacity(iters);
    for i in 0..iters + 1000 {
        let t = Instant::now();
        a.write_all(&payload).unwrap();
        a.read_exact(&mut reply).unwrap();
        if i >= 1000 {
            out.push(t.elapsed().as_nanos() as u64);
        }
    }
    drop(a);
    echo.join().unwrap();
    out
}

/// One-way throughput over the ring. Returns elapsed time.
fn tput_ring(total: usize, size: usize, batch: usize) -> Duration {
    let (mut p, mut c) = channel(CAP).unwrap();
    let cons = thread::spawn(move || {
        let mut got = 0usize;
        let mut stop = false;
        while !stop {
            c.wait(2000, Some(Duration::from_millis(20))).unwrap();
            c.drain(usize::MAX, |f| {
                if f.kind == KIND_STOP {
                    stop = true;
                } else {
                    got += 1;
                }
            })
            .unwrap();
        }
        got
    });
    let payload = vec![1u8; size];
    let t = Instant::now();
    let mut sent = 0usize;
    while sent < total {
        let mut b = p.batch();
        let mut k = 0;
        while k < batch && sent < total {
            match b.push(KIND_MSG, 0, &payload) {
                Ok(()) => {
                    sent += 1;
                    k += 1;
                }
                Err(PushError::Full) => break,
                Err(e) => panic!("{e:?}"),
            }
        }
        drop(b);
        if k == 0 {
            p.wait_space(200, Some(Duration::from_millis(10))).unwrap();
        }
    }
    while p.push(KIND_STOP, 0, &[]).is_err() {
        p.wait_space(200, Some(Duration::from_millis(10))).unwrap();
    }
    let got = cons.join().unwrap();
    let el = t.elapsed();
    assert_eq!(got, total);
    el
}

/// One-way throughput over a UDS with u32 length-prefix framing.
fn tput_uds(total: usize, size: usize, batch: usize) -> Duration {
    let (mut a, b) = UnixStream::pair().unwrap();
    tune(&a);
    tune(&b);
    let reader = thread::spawn(move || {
        let mut b = b;
        let mut buf = vec![0u8; 256 * 1024];
        let mut acc: Vec<u8> = Vec::with_capacity(512 * 1024);
        let mut got = 0usize;
        loop {
            let n = b.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            acc.extend_from_slice(&buf[..n]);
            let mut off = 0;
            while acc.len() - off >= 4 {
                let len = u32::from_ne_bytes(acc[off..off + 4].try_into().unwrap()) as usize;
                if acc.len() - off < 4 + len {
                    break;
                }
                off += 4 + len;
                got += 1;
            }
            acc.drain(..off);
        }
        got
    });
    let payload = vec![1u8; size];
    let mut wbuf = Vec::with_capacity(batch * (size + 4));
    let t = Instant::now();
    let mut sent = 0usize;
    while sent < total {
        wbuf.clear();
        let k = batch.min(total - sent);
        for _ in 0..k {
            wbuf.extend_from_slice(&(size as u32).to_ne_bytes());
            wbuf.extend_from_slice(&payload);
        }
        a.write_all(&wbuf).unwrap();
        sent += k;
    }
    drop(a);
    let got = reader.join().unwrap();
    let el = t.elapsed();
    assert_eq!(got, total);
    el
}

fn report_tput(name: &str, total: usize, size: usize, el: Duration) {
    let secs = el.as_secs_f64();
    println!(
        "{name:<34} {:>8.2} M msg/s   {:>8.1} MB/s",
        total as f64 / secs / 1e6,
        (total * size) as f64 / secs / 1e6
    );
}

fn main() {
    let iters = 100_000;
    println!("== round-trip latency ({iters} iters, 64 B) ==");
    report_lat("ring, spin (hot)", lat_ring(iters, 50_000, 64));
    report_lat("ring, park (doorbell wake)", lat_ring(iters, 0, 64));
    report_lat("unix socket", lat_uds(iters, 64));

    println!("\n== round-trip latency ({iters} iters, 1 KiB) ==");
    report_lat("ring, spin (hot)", lat_ring(iters, 50_000, 1024));
    report_lat("unix socket", lat_uds(iters, 1024));

    println!("\n== one-way throughput (2M msgs) ==");
    let total = 2_000_000;
    for size in [64usize, 1024] {
        for batch in [1usize, 64] {
            let r = tput_ring(total, size, batch);
            report_tput(
                &format!("ring  {size:>4} B, batch {batch:>2}"),
                total,
                size,
                r,
            );
            let u = tput_uds(total, size, batch);
            report_tput(
                &format!("uds   {size:>4} B, batch {batch:>2}"),
                total,
                size,
                u,
            );
        }
    }
}
