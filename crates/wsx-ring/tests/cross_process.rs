//! The ring across a real process boundary: separate address spaces, fds inherited via exec.

use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::time::Duration;

use wsx_ring::{consumer, producer, Parts};

const CAP: usize = 1 << 16;

fn clear_cloexec(fd: RawFd) {
    // SAFETY: valid descriptor owned by this process.
    unsafe {
        let fl = libc::fcntl(fd, libc::F_GETFD);
        libc::fcntl(fd, libc::F_SETFD, fl & !libc::FD_CLOEXEC);
    }
}

#[test]
fn echo_through_a_child_process() {
    let to_child = Parts::create(CAP).unwrap();
    let from_child = Parts::create(CAP).unwrap();
    let child_in = to_child.try_clone().unwrap().into_fds();
    let child_out = from_child.try_clone().unwrap().into_fds();
    let nums: Vec<RawFd> = child_in
        .iter()
        .chain(child_out.iter())
        .map(|f| f.as_raw_fd())
        .collect();
    for fd in &nums {
        clear_cloexec(*fd);
    }

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ring_echo"));
    cmd.arg(CAP.to_string());
    for n in &nums {
        cmd.arg(n.to_string());
    }
    // SAFETY: only async-signal-safe-free code in pre_exec (none); the closure does nothing.
    unsafe { cmd.pre_exec(|| Ok(())) };
    let mut child = cmd.spawn().expect("spawn ring_echo");
    drop(child_in);
    drop(child_out); // the child owns its copies now

    let mut tx = producer(to_child).unwrap();
    let mut rx = consumer(from_child).unwrap();

    const N: u64 = 50_000;
    let sender = std::thread::spawn(move || {
        for i in 0..N {
            let payload = vec![(i % 251) as u8; (i % 200) as usize];
            while tx.push(1, i, &payload).is_err() {
                tx.wait_space(100, Some(Duration::from_millis(5))).unwrap();
            }
        }
        while tx.push(2, 0, &[]).is_err() {
            tx.wait_space(100, Some(Duration::from_millis(5))).unwrap();
        }
        tx
    });

    let mut next = 0u64;
    while next < N {
        rx.wait(500, Some(Duration::from_millis(50))).unwrap();
        rx.drain(usize::MAX, |f| {
            assert_eq!(f.conn_id, next, "order preserved across processes");
            assert_eq!(f.payload.len(), (next % 200) as usize);
            assert!(
                f.payload.iter().all(|b| *b == (next % 251) as u8),
                "payload intact"
            );
            next += 1;
        })
        .unwrap();
    }
    let _tx = sender.join().unwrap();
    assert!(child.wait().unwrap().success());
}

#[test]
fn attach_rejects_garbage_regions() {
    // A region that is not a wsx ring must be refused, never trusted.
    let parts = Parts::create(4096).unwrap();
    let mut bad = parts.try_clone().unwrap();
    bad.capacity = 2048; // claims a different capacity than the header says
    assert!(consumer(bad).is_err());
    let mut too_big = parts.try_clone().unwrap();
    too_big.capacity = 1 << 30; // larger than the region actually is
    assert!(producer(too_big).is_err());
    assert!(consumer(parts).is_ok());
}
