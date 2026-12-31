//! Cheap inspection of client frames: just enough to route, rate-limit and reply to errors.

use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Debug, PartialEq, Eq)]
pub enum Peek<'a> {
    /// A single call. `id` is the raw JSON of the id (number or short string), if valid.
    Call {
        id: Option<&'a str>,
        method: &'a str,
    },
    /// An array of calls; the count is what rate limiting charges.
    Batch(usize),
    /// A cancel frame.
    Cancel,
    /// A flow-control acknowledgement of a binary stream (`{"ack": id, "n": bytes}`): never rate limited,
    /// because dropping one would stall a stream.
    Ack,
    /// Not parseable here: the worker produces the proper error.
    Other,
}

#[derive(Deserialize)]
struct Head<'a> {
    #[serde(borrow, default)]
    id: Option<&'a RawValue>,
    #[serde(borrow, default)]
    method: Option<&'a str>,
    #[serde(borrow, default)]
    cancel: Option<&'a RawValue>,
    #[serde(borrow, default)]
    ack: Option<&'a RawValue>,
}

fn valid_id(raw: &str) -> bool {
    let b = raw.as_bytes();
    match b.first() {
        Some(b'"') => b.len() <= 66,
        Some(c) if c.is_ascii_digit() || *c == b'-' => {
            b.len() <= 20 && !raw.contains(['.', 'e', 'E'])
        }
        _ => false,
    }
}

/// Inspect a frame whose fields are named by `keys` (the default JSON-RPC names take a faster path).
pub fn peek_with<'a>(frame: &'a [u8], keys: &crate::template::PeekKeys) -> Peek<'a> {
    if keys.is_default() {
        return peek(frame);
    }
    let first = frame.iter().find(|b| !b.is_ascii_whitespace());
    if first == Some(&b'[') {
        return peek(frame);
    }
    let Ok(map) = serde_json::from_slice::<std::collections::HashMap<&'a str, &'a RawValue>>(frame)
    else {
        return Peek::Other;
    };
    if map.contains_key(keys.cancel.as_str()) {
        return Peek::Cancel;
    }
    if map.contains_key("ack") {
        return Peek::Ack;
    }
    let method = map
        .get(keys.method.as_str())
        .and_then(|r| serde_json::from_str::<&str>(r.get()).ok());
    match method {
        Some(m) => Peek::Call {
            id: map
                .get(keys.id.as_str())
                .map(|r| r.get())
                .filter(|r| valid_id(r)),
            method: m,
        },
        None => Peek::Other,
    }
}

pub fn peek(frame: &[u8]) -> Peek<'_> {
    let first = frame.iter().find(|b| !b.is_ascii_whitespace());
    if first == Some(&b'[') {
        return match serde_json::from_slice::<Vec<&RawValue>>(frame) {
            Ok(v) => Peek::Batch(v.len().max(1)),
            Err(_) => Peek::Other,
        };
    }
    match serde_json::from_slice::<Head<'_>>(frame) {
        Ok(h) => {
            if h.cancel.is_some() {
                return Peek::Cancel;
            }
            if h.ack.is_some() {
                return Peek::Ack;
            }
            match h.method {
                Some(m) => Peek::Call {
                    id: h.id.map(|r| r.get()).filter(|r| valid_id(r)),
                    method: m,
                },
                None => Peek::Other,
            }
        }
        Err(_) => Peek::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_call() {
        assert_eq!(
            peek(br#"{"id": 7, "method": "sys.ping", "params": {"a": [1,2,{"b":null}]}}"#),
            Peek::Call {
                id: Some("7"),
                method: "sys.ping"
            }
        );
        assert_eq!(
            peek(br#"{"id":"abc","method":"x"}"#),
            Peek::Call {
                id: Some("\"abc\""),
                method: "x"
            }
        );
        assert_eq!(
            peek(br#"{"method":"n"}"#),
            Peek::Call {
                id: None,
                method: "n"
            }
        );
    }

    #[test]
    fn hostile_ids_are_not_echoed() {
        for bad in [
            r#"{"id":{"x":1},"method":"m"}"#,
            r#"{"id":1.5,"method":"m"}"#,
            r#"{"id":true,"method":"m"}"#,
        ] {
            assert_eq!(
                peek(bad.as_bytes()),
                Peek::Call {
                    id: None,
                    method: "m"
                },
                "{bad}"
            );
        }
        let long = format!(r#"{{"id":"{}","method":"m"}}"#, "x".repeat(80));
        assert_eq!(
            peek(long.as_bytes()),
            Peek::Call {
                id: None,
                method: "m"
            }
        );
    }

    #[test]
    fn custom_key_names() {
        use crate::template::PeekKeys;
        let k = PeekKeys {
            method: "action".into(),
            params: "data".into(),
            ..PeekKeys::default()
        };
        assert_eq!(
            peek_with(br#"{"id": 3, "action": "sys.ping", "data": {}}"#, &k),
            Peek::Call {
                id: Some("3"),
                method: "sys.ping"
            }
        );
        assert_eq!(peek_with(br#"{"method":"x"}"#, &k), Peek::Other); // the default key is not the method here
        assert_eq!(peek_with(br#"{"cancel": 3}"#, &k), Peek::Cancel);
        assert_eq!(
            peek_with(br#"{"id":{"x":1},"action":"m"}"#, &k),
            Peek::Call {
                id: None,
                method: "m"
            }
        );
    }

    #[test]
    fn batch_cancel_and_junk() {
        assert_eq!(
            peek(b" [{\"method\":\"a\"},{\"method\":\"b\"}]"),
            Peek::Batch(2)
        );
        assert_eq!(peek(b"[]"), Peek::Batch(1));
        assert_eq!(peek(br#"{"cancel": 3}"#), Peek::Cancel);
        assert_eq!(peek(br#"{"ack": 3, "n": 65536}"#), Peek::Ack);
        let k = crate::template::PeekKeys::default();
        assert_eq!(peek_with(br#"{"ack": 3, "n": 1}"#, &k), Peek::Ack);
        for junk in [
            &b"not json"[..],
            b"",
            b"[",
            b"{\"method\": 5}",
            b"\xff\xfe",
            b"123",
        ] {
            assert_eq!(peek(junk), Peek::Other, "{junk:?}");
        }
    }
}
