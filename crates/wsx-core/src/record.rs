//! Link records exchanged between gateway and workers (see docs/protocol.md, section 2).

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Header size in bytes: `u32 len | u8 kind | u8 flags | u16 reserved | u64 conn_id`.
pub const HDR: usize = 16;
/// Default maximum payload accepted from a peer.
pub const DEFAULT_MAX_PAYLOAD: usize = 4 * 1024 * 1024;

/// Record kinds.
pub mod kind {
    // gateway -> worker
    pub const CONNECT: u8 = 0x01;
    pub const FRAME: u8 = 0x02;
    pub const CLOSED: u8 = 0x03;
    pub const QUERY_RES: u8 = 0x04;
    /// A topic the worker listens to was published to: payload is `u16 topic_len, topic` (no frame).
    pub const EVENT: u8 = 0x06;
    /// A binary stream frame from the client (`0xC1 | flags | u32 id | payload`), forwarded verbatim.
    pub const BIN_IN: u8 = 0x07;
    pub const PONG: u8 = 0x0F;
    // worker -> gateway
    pub const SEND: u8 = 0x10;
    /// Deliver these bytes to the client as one binary WebSocket message (a stream frame).
    pub const BIN_OUT: u8 = 0x17;
    pub const CLOSE: u8 = 0x11;
    pub const SUBSCRIBE: u8 = 0x12;
    pub const UNSUBSCRIBE: u8 = 0x13;
    pub const PUBLISH: u8 = 0x14;
    pub const AUTHED: u8 = 0x15;
    pub const QUERY: u8 = 0x16;
    pub const HELLO: u8 = 0x1E;
    // gateway <-> gateway (cluster)
    pub const PEER_HELLO: u8 = 0x40;
    pub const PEER_PUBLISH: u8 = 0x41;
    pub const PEER_EVENT: u8 = 0x42;
    pub const PING: u8 = 0x1F;
}

/// A decoded record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub kind: u8,
    pub flags: u8,
    pub conn: u64,
    pub payload: Bytes,
}

/// The peer violated the link protocol. The link must be torn down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkError {
    PayloadTooLarge,
    ReservedBytes,
}

impl std::fmt::Display for LinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LinkError::PayloadTooLarge => write!(f, "record payload exceeds limit"),
            LinkError::ReservedBytes => write!(f, "reserved header bytes are not zero"),
        }
    }
}
impl std::error::Error for LinkError {}

/// Serialise a record (header + payload) into one contiguous buffer.
pub fn encode(kind: u8, flags: u8, conn: u64, payload: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(HDR + payload.len());
    b.put_u32_ne(payload.len() as u32);
    b.put_u8(kind);
    b.put_u8(flags);
    b.put_u16_ne(0);
    b.put_u64_ne(conn);
    b.put_slice(payload);
    b.freeze()
}

/// Incremental decoder for a byte stream of packed records.
pub struct Decoder {
    buf: BytesMut,
    max_payload: usize,
}

impl Decoder {
    pub fn new(max_payload: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(8192),
            max_payload,
        }
    }

    /// Buffer to read into (`AsyncReadExt::read_buf`).
    pub fn buffer(&mut self) -> &mut BytesMut {
        &mut self.buf
    }

    /// Next complete record, `Ok(None)` if more bytes are needed.
    pub fn next_record(&mut self) -> Result<Option<Record>, LinkError> {
        if self.buf.len() < HDR {
            return Ok(None);
        }
        // Copy the header once; never re-read fields from the buffer after validation.
        let len = u32::from_ne_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]) as usize;
        let kind = self.buf[4];
        let flags = self.buf[5];
        let rsvd = u16::from_ne_bytes([self.buf[6], self.buf[7]]);
        let mut cb = [0u8; 8];
        cb.copy_from_slice(&self.buf[8..16]);
        let conn = u64::from_ne_bytes(cb);
        if rsvd != 0 {
            return Err(LinkError::ReservedBytes);
        }
        if len > self.max_payload {
            return Err(LinkError::PayloadTooLarge);
        }
        if self.buf.len() < HDR + len {
            self.buf.reserve(HDR + len - self.buf.len());
            return Ok(None);
        }
        self.buf.advance(HDR);
        let payload = self.buf.split_to(len).freeze();
        Ok(Some(Record {
            kind,
            flags,
            conn,
            payload,
        }))
    }
}

/// Payload helpers for the structured records.
pub mod payload {
    use bytes::Bytes;

    /// `PUBLISH`: `u8 pflags, u64 exclude_conn, u16 topic_len, topic, u16 event_len, event, data`.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Publish {
        pub log: bool,
        pub exclude: Option<u64>,
        pub topic: String,
        pub event: String,
        pub data: Bytes,
    }

    pub const PUB_LOG: u8 = 1;
    pub const PUB_EXCLUDE: u8 = 2;

    pub fn encode_publish(p: &Publish) -> Vec<u8> {
        let mut v = Vec::with_capacity(13 + p.topic.len() + p.event.len() + p.data.len());
        let mut f = 0;
        if p.log {
            f |= PUB_LOG;
        }
        if p.exclude.is_some() {
            f |= PUB_EXCLUDE;
        }
        v.push(f);
        v.extend_from_slice(&p.exclude.unwrap_or(0).to_ne_bytes());
        v.extend_from_slice(&(p.topic.len() as u16).to_ne_bytes());
        v.extend_from_slice(p.topic.as_bytes());
        v.extend_from_slice(&(p.event.len() as u16).to_ne_bytes());
        v.extend_from_slice(p.event.as_bytes());
        v.extend_from_slice(&p.data);
        v
    }

    pub fn decode_publish(b: &Bytes) -> Option<Publish> {
        let mut at = 0usize;
        let take = |at: &mut usize, n: usize| -> Option<std::ops::Range<usize>> {
            let end = at.checked_add(n)?;
            if end > b.len() {
                return None;
            }
            let r = *at..end;
            *at = end;
            Some(r)
        };
        let flags = b[take(&mut at, 1)?][0];
        let ex = u64::from_ne_bytes(b[take(&mut at, 8)?].try_into().ok()?);
        let tl = u16::from_ne_bytes(b[take(&mut at, 2)?].try_into().ok()?) as usize;
        let topic = std::str::from_utf8(&b[take(&mut at, tl)?]).ok()?.to_owned();
        let el = u16::from_ne_bytes(b[take(&mut at, 2)?].try_into().ok()?) as usize;
        let event = std::str::from_utf8(&b[take(&mut at, el)?]).ok()?.to_owned();
        let data = b.slice(at..);
        Some(Publish {
            log: flags & PUB_LOG != 0,
            exclude: (flags & PUB_EXCLUDE != 0).then_some(ex),
            topic,
            event,
            data,
        })
    }

    /// A publish forwarded to the topic's home node. `exclude` is a connection on the *origin* node.
    #[derive(Debug, PartialEq, Eq)]
    pub struct PeerPublish {
        pub origin: u16,
        pub publish: Publish,
    }

    pub fn encode_peer_publish(p: &PeerPublish) -> Vec<u8> {
        let mut v = p.origin.to_ne_bytes().to_vec();
        v.extend(encode_publish(&p.publish));
        v
    }

    pub fn decode_peer_publish(b: &Bytes) -> Option<PeerPublish> {
        if b.len() < 2 {
            return None;
        }
        let origin = u16::from_ne_bytes([b[0], b[1]]);
        Some(PeerPublish {
            origin,
            publish: decode_publish(&b.slice(2..))?,
        })
    }

    /// An event the home node has sequenced and rendered; every node delivers it to its local subscribers.
    #[derive(Debug, PartialEq, Eq)]
    pub struct PeerEvent {
        /// `(node, conn)` that must not receive it (the publisher), if any.
        pub exclude: Option<(u16, u64)>,
        pub seq: u64,
        pub log: bool,
        pub topic: String,
        pub frame: Bytes,
    }

    pub fn encode_peer_event(e: &PeerEvent) -> Vec<u8> {
        let mut v = Vec::with_capacity(24 + e.topic.len() + e.frame.len());
        v.push(u8::from(e.log) | if e.exclude.is_some() { 2 } else { 0 });
        let (n, c) = e.exclude.unwrap_or((0, 0));
        v.extend_from_slice(&n.to_ne_bytes());
        v.extend_from_slice(&c.to_ne_bytes());
        v.extend_from_slice(&e.seq.to_ne_bytes());
        v.extend_from_slice(&(e.topic.len() as u16).to_ne_bytes());
        v.extend_from_slice(e.topic.as_bytes());
        v.extend_from_slice(&e.frame);
        v
    }

    pub fn decode_peer_event(b: &Bytes) -> Option<PeerEvent> {
        const FIXED: usize = 1 + 2 + 8 + 8 + 2;
        if b.len() < FIXED {
            return None;
        }
        let flags = b[0];
        let n = u16::from_ne_bytes(b[1..3].try_into().ok()?);
        let c = u64::from_ne_bytes(b[3..11].try_into().ok()?);
        let seq = u64::from_ne_bytes(b[11..19].try_into().ok()?);
        let tl = u16::from_ne_bytes(b[19..21].try_into().ok()?) as usize;
        let topic = std::str::from_utf8(b.get(FIXED..FIXED.checked_add(tl)?)?)
            .ok()?
            .to_owned();
        Some(PeerEvent {
            exclude: (flags & 2 != 0).then_some((n, c)),
            seq,
            log: flags & 1 != 0,
            topic,
            frame: b.slice(FIXED + tl..),
        })
    }

    /// `QUERY`: `u64 req_id, u8 what (0 = subscriber count, 1 = current seq), topic`.
    pub const Q_COUNT: u8 = 0;
    pub const Q_SEQ: u8 = 1;

    pub fn decode_query(b: &[u8]) -> Option<(u64, u8, &str)> {
        if b.len() < 9 {
            return None;
        }
        let id = u64::from_ne_bytes(b[0..8].try_into().ok()?);
        Some((id, b[8], std::str::from_utf8(&b[9..]).ok()?))
    }

    /// `QUERY_RES`: `u64 req_id, u64 value`.
    pub fn encode_query_res(req: u64, value: u64) -> [u8; 16] {
        let mut o = [0u8; 16];
        o[..8].copy_from_slice(&req.to_ne_bytes());
        o[8..].copy_from_slice(&value.to_ne_bytes());
        o
    }
}

#[cfg(test)]
mod tests {
    use super::payload::*;
    use super::*;

    #[test]
    fn roundtrip_across_arbitrary_chunking() {
        let recs = [
            encode(kind::FRAME, 0, 7, b"hello"),
            encode(kind::SEND, 1, u64::MAX, b""),
            encode(kind::CONNECT, 0, 1, &vec![9u8; 5000]),
        ];
        let all: Vec<u8> = recs.iter().flat_map(|r| r.to_vec()).collect();
        for chunk in [1usize, 3, 15, 16, 17, 4096] {
            let mut d = Decoder::new(DEFAULT_MAX_PAYLOAD);
            let mut out = Vec::new();
            for piece in all.chunks(chunk) {
                d.buffer().extend_from_slice(piece);
                while let Some(r) = d.next_record().unwrap() {
                    out.push(r);
                }
            }
            assert_eq!(out.len(), 3, "chunk {chunk}");
            assert_eq!(out[0].payload, &b"hello"[..]);
            assert_eq!(out[1].conn, u64::MAX);
            assert_eq!(out[2].payload.len(), 5000);
        }
    }

    #[test]
    fn rejects_oversize_and_reserved() {
        let mut d = Decoder::new(10);
        d.buffer()
            .extend_from_slice(&encode(kind::FRAME, 0, 1, &[0u8; 11]));
        assert_eq!(d.next_record(), Err(LinkError::PayloadTooLarge));
        let mut d = Decoder::new(10);
        let mut bad = encode(kind::FRAME, 0, 1, b"x").to_vec();
        bad[6] = 1;
        d.buffer().extend_from_slice(&bad);
        assert_eq!(d.next_record(), Err(LinkError::ReservedBytes));
    }

    #[test]
    fn oversize_is_rejected_before_buffering_the_body() {
        let mut d = Decoder::new(1024);
        let mut hdr = vec![0u8; 16];
        hdr[..4].copy_from_slice(&u32::MAX.to_ne_bytes());
        d.buffer().extend_from_slice(&hdr);
        assert_eq!(d.next_record(), Err(LinkError::PayloadTooLarge));
    }

    #[test]
    fn publish_roundtrip_and_truncation() {
        let p = Publish {
            log: true,
            exclude: Some(42),
            topic: "room:3".into(),
            event: "messages.typing".into(),
            data: Bytes::from_static(br#"{"user":1}"#),
        };
        let enc = Bytes::from(encode_publish(&p));
        assert_eq!(decode_publish(&enc), Some(p));
        for cut in 0..enc.len().min(30) {
            // never panics, whatever the truncation
            let _ = decode_publish(&enc.slice(..cut));
        }
        assert!(decode_publish(&Bytes::new()).is_none());
    }

    #[test]
    fn peer_codecs_roundtrip_and_survive_truncation() {
        let pp = PeerPublish {
            origin: 3,
            publish: Publish {
                log: true,
                exclude: Some(77),
                topic: "room:9".into(),
                event: "e".into(),
                data: Bytes::from_static(b"{}"),
            },
        };
        let enc = Bytes::from(encode_peer_publish(&pp));
        assert_eq!(decode_peer_publish(&enc), Some(pp));
        let ev = PeerEvent {
            exclude: Some((2, 5)),
            seq: 41,
            log: true,
            topic: "t".into(),
            frame: Bytes::from_static(b"{\"a\":1}"),
        };
        let enc = Bytes::from(encode_peer_event(&ev));
        assert_eq!(decode_peer_event(&enc), Some(ev));
        let none = PeerEvent {
            exclude: None,
            seq: 0,
            log: false,
            topic: "".into(),
            frame: Bytes::new(),
        };
        assert_eq!(
            decode_peer_event(&Bytes::from(encode_peer_event(&none))),
            Some(none)
        );
        for cut in 0..enc.len() {
            let _ = decode_peer_event(&enc.slice(..cut)); // never panics
            let _ = decode_peer_publish(&enc.slice(..cut));
        }
    }

    #[test]
    fn query_decode() {
        let mut v = 5u64.to_ne_bytes().to_vec();
        v.push(Q_SEQ);
        v.extend_from_slice(b"room:1");
        assert_eq!(decode_query(&v), Some((5, Q_SEQ, "room:1")));
        assert_eq!(decode_query(&v[..8]), None);
    }
}
