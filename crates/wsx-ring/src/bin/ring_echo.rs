//! Test helper: attaches to two rings inherited from the parent process and echoes records.
//!
//! usage: ring_echo <cap> <in:5 fds> <out:5 fds>   (fd numbers; in = consume, out = produce)

use std::os::fd::{FromRawFd, OwnedFd};
use std::time::Duration;

use wsx_ring::{consumer, producer, Parts};

fn parts(args: &[String], cap: usize) -> Parts {
    let fd = |i: usize| -> OwnedFd {
        // SAFETY: the parent passes valid, inherited descriptors that nothing else in this process owns.
        unsafe { OwnedFd::from_raw_fd(args[i].parse().expect("fd number")) }
    };
    Parts::from_fds([fd(0), fd(1), fd(2), fd(3), fd(4)], cap)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cap: usize = args[0].parse().unwrap();
    let mut c = consumer(parts(&args[1..6], cap)).expect("attach consumer");
    let mut p = producer(parts(&args[6..11], cap)).expect("attach producer");
    loop {
        c.wait(2000, Some(Duration::from_millis(50))).unwrap();
        let mut stop = false;
        let mut pending: Vec<(u8, u64, Vec<u8>)> = Vec::new();
        c.drain(usize::MAX, |f| {
            if f.kind == 2 {
                stop = true;
            } else {
                pending.push((f.kind, f.conn_id, f.payload.to_vec()));
            }
        })
        .unwrap();
        for (k, id, data) in pending {
            while p.push(k, id, &data).is_err() {
                p.wait_space(100, Some(Duration::from_millis(5))).unwrap();
            }
        }
        if stop || c.peer_closed() && !c.has_data() {
            break;
        }
    }
}
