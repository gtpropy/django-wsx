#![no_main]
//! Untrusted client frames -> `peek` never panics, and any id it accepts for echoing is safe to
//! embed in an error frame (the result is always valid JSON).
use libfuzzer_sys::fuzz_target;
use wsx_core::{frames, peek::{peek, Peek}};

fuzz_target!(|data: &[u8]| {
    if let Peek::Call { id, method } = peek(data) {
        let f = frames::error(id, "rate_limited", 429, method, Some(1.5));
        serde_json::from_slice::<serde_json::Value>(&f).expect("error frame must be valid JSON");
    }
});
