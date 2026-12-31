#![no_main]
//! Worker-supplied structured payloads -> decoders never panic on any truncation or garbage.
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use wsx_core::record::payload::{decode_publish, decode_query};

fuzz_target!(|data: &[u8]| {
    let b = Bytes::copy_from_slice(data);
    let _ = decode_publish(&b);
    let _ = decode_query(data);
});
