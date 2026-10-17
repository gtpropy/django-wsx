#![no_main]
//! A hostile producer owns the ring's memory. Whatever bytes and head counter it writes, the
//! consumer must never read out of bounds, panic, or hand out a frame that violates the limits.
use libfuzzer_sys::fuzz_target;
use wsx_ring::{consumer, Parts, Shm};

const CAP: usize = 1024;
const DATA_OFF: usize = 256;

fuzz_target!(|data: &[u8]| {
    if data.len() < 8 {
        return;
    }
    let parts = Parts::create(CAP).unwrap();
    let region = Shm::from_fd(parts.shm.try_clone().unwrap(), DATA_OFF + CAP).unwrap();
    let head = u64::from_ne_bytes(data[..8].try_into().unwrap());
    let body = &data[8..];
    // SAFETY: the mapping covers DATA_OFF + CAP bytes; we write within it.
    unsafe {
        let n = body.len().min(CAP);
        std::ptr::copy_nonoverlapping(body.as_ptr(), region.as_ptr().add(DATA_OFF), n);
        region.as_ptr().add(64).cast::<u64>().write(head); // the producer's published head
    }
    let mut c = consumer(parts).unwrap();
    let max_payload = CAP / 4;
    let _ = c.drain(usize::MAX, |f| {
        assert!(f.payload.len() <= max_payload);
        assert_ne!(f.kind, wsx_ring::KIND_PAD);
        // touch every byte: ASan flags any out-of-bounds slice
        let mut x = 0u8;
        for b in f.payload {
            x ^= *b;
        }
        std::hint::black_box(x);
    });
});
