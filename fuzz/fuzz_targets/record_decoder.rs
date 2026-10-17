#![no_main]
//! Arbitrary byte stream, arbitrary chunking -> the link decoder must never panic, and every
//! record it yields must respect the payload limit.
use libfuzzer_sys::fuzz_target;
use wsx_core::record::Decoder;

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let max = 4096;
    let chunk = (data[0] as usize % 64) + 1;
    let mut d = Decoder::new(max);
    for piece in data[1..].chunks(chunk) {
        d.buffer().extend_from_slice(piece);
        loop {
            match d.next_record() {
                Ok(Some(r)) => assert!(r.payload.len() <= max),
                Ok(None) => break,
                Err(_) => return, // the link would be torn down here
            }
        }
    }
});
