//! Frame templates and per-protocol configuration.
//!
//! A worker's `Protocol` tells the gateway how to render the handful of frames the gateway produces
//! itself, as `{placeholder}` templates over pre-encoded JSON values. Templates are validated when
//! the worker connects (rendered with sample values and parsed), so a bad template is refused up
//! front instead of corrupting client streams later.

use bytes::Bytes;

use crate::frames;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Seg {
    Lit(String),
    Var(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Template {
    segs: Vec<Seg>,
}

impl Template {
    /// Parse `{"id":{id},"ok":true}`-style text. `allowed` lists the permitted placeholder names.
    /// Because JSON uses braces too, a placeholder is `{name}` where `name` is an allowed identifier;
    /// any other `{` is literal.
    pub fn parse(src: &str, allowed: &[&str]) -> Result<Template, String> {
        let mut segs = Vec::new();
        let mut lit = String::new();
        let b = src.as_bytes();
        let mut i = 0;
        while i < b.len() {
            if b[i] == b'{' {
                if let Some(end) = src[i + 1..].find('}') {
                    let name = &src[i + 1..i + 1 + end];
                    if !name.is_empty() && name.bytes().all(|c| c.is_ascii_lowercase() || c == b'_')
                    {
                        if !allowed.contains(&name) {
                            return Err(format!(
                                "unknown placeholder {{{name}}} (allowed: {})",
                                allowed.join(", ")
                            ));
                        }
                        if !lit.is_empty() {
                            segs.push(Seg::Lit(std::mem::take(&mut lit)));
                        }
                        segs.push(Seg::Var(name.to_owned()));
                        i += end + 2;
                        continue;
                    }
                }
            }
            // push one full UTF-8 character
            let ch = src[i..].chars().next().unwrap();
            lit.push(ch);
            i += ch.len_utf8();
        }
        if !lit.is_empty() {
            segs.push(Seg::Lit(lit));
        }
        Ok(Template { segs })
    }

    pub fn render(&self, vars: &[(&str, &str)]) -> Bytes {
        let mut out = String::new();
        for s in &self.segs {
            match s {
                Seg::Lit(l) => out.push_str(l),
                Seg::Var(n) => {
                    out.push_str(vars.iter().find(|(k, _)| k == n).map_or("null", |(_, v)| v))
                }
            }
        }
        Bytes::from(out)
    }
}

/// Names of incoming fields, as the gateway reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeekKeys {
    pub id: String,
    pub method: String,
    pub params: String,
    pub cancel: String,
}

impl Default for PeekKeys {
    fn default() -> Self {
        Self {
            id: "id".into(),
            method: "method".into(),
            params: "params".into(),
            cancel: "cancel".into(),
        }
    }
}

impl PeekKeys {
    pub fn is_default(&self) -> bool {
        *self == PeekKeys::default()
    }
}

const RESULT_VARS: &[&str] = &["id", "result"];
const ERROR_VARS: &[&str] = &["id", "code", "status", "message", "retry_after"];
const EVENT_VARS: &[&str] = &["event", "topic", "seq", "data"];

/// Everything protocol-specific the gateway needs. `Spec::default()` is the built-in JSON-RPC shape.
#[derive(Debug, Clone, Default)]
pub struct Spec {
    pub keys: PeekKeys,
    result: Option<Template>,
    error: Option<Template>,
    event: Option<Template>,
}

impl Spec {
    pub fn new(
        keys: PeekKeys,
        result: Option<&str>,
        error: Option<&str>,
        event: Option<&str>,
    ) -> Result<Spec, String> {
        let spec = Spec {
            keys,
            result: result
                .map(|t| Template::parse(t, RESULT_VARS))
                .transpose()?,
            error: error.map(|t| Template::parse(t, ERROR_VARS)).transpose()?,
            event: event.map(|t| Template::parse(t, EVENT_VARS)).transpose()?,
        };
        // Render with awkward sample values and require valid JSON out: hostile or buggy templates stop here.
        for sample in [r#""x""#, r#""a\"b\n""#] {
            let r = spec.result("1", sample);
            let e = spec.error(Some("\"id-1\""), "rate_limited", 429, sample, Some(0.5));
            let v = spec.event("t:1", "e.x", 3, b"{\"k\":[1,2]}");
            for (name, frame) in [("result", r), ("error", e), ("event", v)] {
                if !frames::is_json_value(&frame) {
                    return Err(format!("{name} template does not render valid JSON"));
                }
            }
        }
        Ok(spec)
    }

    pub fn result(&self, id: &str, result_json: &str) -> Bytes {
        match &self.result {
            Some(t) => t.render(&[("id", id), ("result", result_json)]),
            None => frames::result(id, result_json),
        }
    }

    pub fn error(
        &self,
        id: Option<&str>,
        code: &str,
        status: u16,
        message: &str,
        retry_after: Option<f64>,
    ) -> Bytes {
        match &self.error {
            Some(t) => {
                let code_j = serde_json::to_string(code).unwrap();
                let msg_j = serde_json::to_string(message).unwrap();
                let status_s = status.to_string();
                let retry = retry_after.map_or("null".to_owned(), |r| format!("{r:.3}"));
                t.render(&[
                    ("id", id.unwrap_or("null")),
                    ("code", &code_j),
                    ("status", &status_s),
                    ("message", &msg_j),
                    ("retry_after", &retry),
                ])
            }
            None => frames::error(id, code, status, message, retry_after),
        }
    }

    /// `data` must satisfy [`frames::is_json_value`].
    pub fn event(&self, topic: &str, name: &str, seq: u64, data: &[u8]) -> Bytes {
        match &self.event {
            Some(t) => {
                let topic_j = serde_json::to_string(topic).unwrap();
                let name_j = serde_json::to_string(name).unwrap();
                let seq_s = seq.to_string();
                let data_s = String::from_utf8_lossy(data);
                t.render(&[
                    ("event", &name_j),
                    ("topic", &topic_j),
                    ("seq", &seq_s),
                    ("data", &data_s),
                ])
            }
            None => frames::event(topic, name, seq, data),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEGACY_RESULT: &str = r#"{"id":{id},"ok":true,"data":{result}}"#;
    const LEGACY_ERROR: &str =
        r#"{"id":{id},"ok":false,"error":{"code":{code},"status":{status},"message":{message}}}"#;
    const LEGACY_EVENT: &str = r#"{"action":{event},"room":{topic},"seq":{seq},"data":{data}}"#;

    fn legacy() -> Spec {
        Spec::new(
            PeekKeys {
                method: "action".into(),
                params: "data".into(),
                ..PeekKeys::default()
            },
            Some(LEGACY_RESULT),
            Some(LEGACY_ERROR),
            Some(LEGACY_EVENT),
        )
        .unwrap()
    }

    #[test]
    fn json_braces_are_literals_and_placeholders_are_substituted() {
        let t = Template::parse(r#"{"a":{x},"b":{"c":{y}}}"#, &["x", "y"]).unwrap();
        let out = t.render(&[("x", "1"), ("y", "\"s\"")]);
        assert_eq!(out, Bytes::from(r#"{"a":1,"b":{"c":"s"}}"#));
    }

    #[test]
    fn unknown_placeholders_are_rejected() {
        assert!(Template::parse(r#"{"a":{nope}}"#, &["x"]).is_err());
        assert!(Template::parse(r#"{"emoji":"é€😀","a":{x}}"#, &["x"]).is_ok());
    }

    #[test]
    fn legacy_frames_are_valid_json_with_hostile_text() {
        let s = legacy();
        let v = |b: Bytes| serde_json::from_slice::<serde_json::Value>(&b).unwrap();
        let e = v(s.error(
            Some("7"),
            "rate_limited",
            429,
            "slow \"down\"\n",
            Some(1.25),
        ));
        assert_eq!(e["ok"], false);
        assert_eq!(e["error"]["message"], "slow \"down\"\n");
        let r = v(s.result("\"k\"", "\"pong\""));
        assert_eq!(
            (r["ok"].as_bool(), r["data"].as_str()),
            (Some(true), Some("pong"))
        );
        let ev = v(s.event("room:\"3\"", "messages.created", 9, br#"{"id":1}"#));
        assert_eq!(
            (
                ev["action"].as_str(),
                ev["seq"].as_u64(),
                ev["data"]["id"].as_u64()
            ),
            (Some("messages.created"), Some(9), Some(1))
        );
    }

    #[test]
    fn a_template_that_renders_invalid_json_is_refused() {
        assert!(Spec::new(
            PeekKeys::default(),
            Some(r#"{"id":{id},"data":{result}"#),
            None,
            None
        )
        .is_err());
        assert!(Spec::new(
            PeekKeys::default(),
            None,
            Some(r#"{"error":{message},}"#),
            None
        )
        .is_err());
    }

    #[test]
    fn default_spec_falls_back_to_the_builtin_shape() {
        let s = Spec::default();
        let v: serde_json::Value = serde_json::from_slice(&s.result("5", "\"pong\"")).unwrap();
        assert_eq!(v["result"], "pong");
        assert!(s.keys.is_default());
    }
}
