//! Construction of server -> client frames (see docs/protocol.md, section 1).

use bytes::Bytes;
use serde_json::value::RawValue;

fn push_str(out: &mut Vec<u8>, s: &str) {
    // serde_json escapes everything that needs escaping.
    serde_json::to_writer(&mut *out, s).expect("writing to a Vec cannot fail");
}

/// True if `data` is exactly one valid JSON value. Worker-supplied payloads are checked with
/// this before being embedded in a client frame, so a buggy worker cannot corrupt the stream.
pub fn is_json_value(data: &[u8]) -> bool {
    serde_json::from_slice::<&RawValue>(data).is_ok()
}

/// `{"event":..,"topic":..,"seq":..,"data":<data>}`. `data` must satisfy [`is_json_value`].
pub fn event(topic: &str, name: &str, seq: u64, data: &[u8]) -> Bytes {
    let mut v = Vec::with_capacity(64 + topic.len() + name.len() + data.len());
    v.extend_from_slice(b"{\"event\":");
    push_str(&mut v, name);
    v.extend_from_slice(b",\"topic\":");
    push_str(&mut v, topic);
    v.extend_from_slice(b",\"seq\":");
    v.extend_from_slice(seq.to_string().as_bytes());
    v.extend_from_slice(b",\"data\":");
    v.extend_from_slice(data);
    v.push(b'}');
    Bytes::from(v)
}

/// `{"id":<id|null>,"error":{...}}`. `id` is raw JSON already validated by `peek`.
pub fn error(
    id: Option<&str>,
    code: &str,
    status: u16,
    message: &str,
    retry_after: Option<f64>,
) -> Bytes {
    let mut v = Vec::with_capacity(128);
    v.extend_from_slice(b"{\"id\":");
    v.extend_from_slice(id.unwrap_or("null").as_bytes());
    v.extend_from_slice(b",\"error\":{\"code\":");
    push_str(&mut v, code);
    v.extend_from_slice(format!(",\"status\":{status},\"message\":").as_bytes());
    push_str(&mut v, message);
    if let Some(r) = retry_after {
        v.extend_from_slice(format!(",\"retry_after\":{:.3}", r).as_bytes());
    }
    v.extend_from_slice(b"}}");
    Bytes::from(v)
}

/// `{"id":<id>,"result":<result>}` where `result` is already valid JSON.
pub fn result(id: &str, result: &str) -> Bytes {
    Bytes::from(format!("{{\"id\":{id},\"result\":{result}}}"))
}

/// The `sys.hello` event wrapping the worker-provided hello object.
pub fn hello(data: &[u8]) -> Bytes {
    event("", "sys.hello", 0, data)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(b: &Bytes) -> serde_json::Value {
        serde_json::from_slice(b).expect("frame must be valid JSON")
    }

    #[test]
    fn event_is_valid_json_even_with_hostile_strings() {
        let f = event("room:\"3\"\n", "a\\b", 7, br#"{"x":[1,2]}"#);
        let v = parse(&f);
        assert_eq!(v["topic"], "room:\"3\"\n");
        assert_eq!(v["event"], "a\\b");
        assert_eq!(v["seq"], 7);
        assert_eq!(v["data"]["x"][1], 2);
    }

    #[test]
    fn error_frames() {
        let v = parse(&error(
            Some("\"k\""),
            "rate_limited",
            429,
            "slow \"down\"",
            Some(0.5),
        ));
        assert_eq!(v["id"], "k");
        assert_eq!(v["error"]["code"], "rate_limited");
        assert_eq!(v["error"]["retry_after"], 0.5);
        assert_eq!(
            parse(&error(None, "parse_error", 400, "x", None))["id"],
            serde_json::Value::Null
        );
    }

    #[test]
    fn json_value_check() {
        for ok in [
            &b"1"[..],
            b"\"s\"",
            b"{}",
            b"[1,2]",
            b"null",
            b" {\"a\":1} ",
        ] {
            assert!(is_json_value(ok), "{ok:?}");
        }
        for bad in [&b""[..], b"{", b"1 2", b"{} {}", b"nul", b"\xff"] {
            assert!(!is_json_value(bad), "{bad:?}");
        }
    }

    #[test]
    fn result_and_hello() {
        assert_eq!(parse(&result("5", "\"pong\""))["result"], "pong");
        assert_eq!(parse(&hello(br#"{"v":2}"#))["event"], "sys.hello");
    }
}
