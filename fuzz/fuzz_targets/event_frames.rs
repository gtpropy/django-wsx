#![no_main]
//! Event frames built from hostile strings must always be syntactically valid JSON, whatever the
//! topic/event text and whatever JSON value the worker supplied as data.
use libfuzzer_sys::fuzz_target;
use serde_json::value::RawValue;
use wsx_core::frames;

fuzz_target!(|input: (String, String, u64, Vec<u8>)| {
    let (topic, name, seq, data) = input;
    if frames::is_json_value(&data) {
        let f = frames::event(&topic, &name, seq, &data);
        // Syntax check: `Value` would reject numbers like 1e999 that are valid JSON for clients.
        serde_json::from_slice::<&RawValue>(&f).expect("event frame must be syntactically valid JSON");
        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&f) {
            assert_eq!(v["topic"], topic.as_str());
            assert_eq!(v["event"], name.as_str());
            assert_eq!(v["seq"], seq);
        }
    }
});
