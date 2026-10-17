#![no_main]
//! A hostile consumer controls the tail counter. The producer must reject inconsistent values
//! (Corrupt/Full) and never write outside the data region.
use libfuzzer_sys::fuzz_target;
use wsx_ring::{producer, Parts, PushError, Shm};

const CAP: usize = 1024;
const DATA_OFF: usize = 256;

fuzz_target!(|data: &[u8]| {
    if data.len() < 9 {
        return;
    }
    let parts = Parts::create(CAP).unwrap();
    let region = Shm::from_fd(parts.shm.try_clone().unwrap(), DATA_OFF + CAP).unwrap();
    let mut p = producer(parts).unwrap();
    let tail = u64::from_ne_bytes(data[..8].try_into().unwrap());
    // SAFETY: offset 128 is the tail counter inside the mapped header.
    unsafe { region.as_ptr().add(128).cast::<u64>().write(tail) };
    for chunk in data[8..].chunks(48) {
        let kind = chunk[0] % 0xFE;
        match p.push(kind, 1, &chunk[1..]) {
            Ok(()) | Err(PushError::Full) | Err(PushError::TooLarge) => {}
            Err(PushError::Corrupt) => return,
            Err(PushError::ReservedKind) => unreachable!("kind is below the reserved value"),
        }
    }
});
