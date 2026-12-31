# wsx protocol v2

Two layers. Both gateways (pure-Python reference, Rust) and every client must follow this document.

1. **Client wire protocol** — JSON over WebSocket text frames (client <-> gateway).
2. **Link protocol** — binary records (gateway <-> worker), over a Unix socket or a shared-memory ring.

## 1. Client wire protocol

All control frames are UTF-8 JSON. Unknown fields are ignored (additive evolution). Binary WebSocket frames are
rejected before authentication; afterwards they carry [binary streams](#binary-streams) (or, on a
`wsx.msgpack` connection, MessagePack messages).

### Client -> server

| Frame | Shape |
|---|---|
| call | `{"id": 7, "method": "messages.create", "params": {...}, "key": "k", "trace": "t"}` |
| notification | same, without `id`: no reply is ever sent, not even for errors |
| cancel | `{"cancel": 7}` |
| batch | `[call, call, ...]` (max 100); replies are individual frames matched by `id` |

* `id`: integer or string of 1..64 characters. Must be unique among the connection's in-flight calls.
* `method`: 1..128 characters. `sys.*` is reserved.
* `params`: object (or absent). `key`: idempotency key, <= 128 characters. `trace`: <= 128 characters.

### Server -> client

| Frame | Shape |
|---|---|
| result | `{"id": 7, "result": <any>, "meta": {...}?}` |
| error | `{"id": 7, "error": {"code", "status", "message", "data"?, "retry_after"?}, "trace"?}` |
| stream chunk | `{"id": 8, "chunk": <one yielded item>}` ... then `{"id": 8, "done": true}` |
| event | `{"event": "messages.created", "topic": "room:3", "seq": 1042, "data": <any>}` |
| raw | anything: a handler returned `Raw(...)`; sent exactly as given |

Exactly one of `result` / `error` is present. `result` and `data` are free-form JSON. Parse errors use
`"id": null`. Ephemeral events carry `seq: 0`; direct (non-topic) events carry `topic: ""`.

### Error codes

`parse_error` 400, `invalid_request` 400, `method_not_found` 404, `unauthenticated` 401, `forbidden` 403,
`not_found` 404, `conflict` 409, `payload_too_large` 413, `validation_failed` 422
(`data.fields = {field: [messages]}`), `rate_limited` 429 (`retry_after` seconds), `server_error` 500.
`message` is for humans and may change; `code` is stable. Unexpected exceptions never leak details.

### System methods

| Method | Params | Result |
|---|---|---|
| `sys.hello` (event, sent on connect) | - | `{v: 2, auth: "required"/"none", timeout, codecs, limits: {frame, inflight}}` |
| `sys.auth` | `{token}` | `{authenticated: true}`; N failed attempts close with 4401 |
| `sys.ping` | - | `"pong"` |
| `sys.subscribe` | `{topic}` | `{topic, seq}`; only topics declared with `app.channel(...)` |
| `sys.unsubscribe` | `{topic}` | `{topic}` |
| `sys.resume` | `{topics: {topic: last_seq}}` | `{gaps: [topic...]}`; missed events are re-sent first |

Tokens are sent in `sys.auth`, never in the URL.

### Close codes

1000 normal, 1003 malformed binary frame / text on a binary connection, 1008 slow consumer, 1009 frame too large,
4400 binary before auth, 4401 auth failed/timeout, 4403 origin not allowed. An upgrade on a URL other than the
configured `--path` is refused with HTTP 404 (before any WebSocket exists).

### Ordering, limits, idempotency

* Calls run concurrently, except calls with the same method prefix (`messages.*`) on one connection,
  which are processed in arrival order.
* Per connection: max frame size, max in-flight calls, a call-rate limit; exceeding them yields
  `rate_limited` (or close 1009 for oversize frames).
* A call with `key` to an idempotent method returns the first call's result for the same
  (user, method, key) within the TTL; concurrent duplicates wait for the first.
* Events carry per-topic `seq`. The gateway keeps a bounded replay log per topic for `sys.resume`;
  if the requested seq is no longer buffered the topic is reported in `gaps`.

### Live queries

`<resource>.query` (for resources with `live`) returns a snapshot and then pushes diffs:

```
-> {"id": 1, "method": "rooms.query", "params": {"filter": {"private": false}, "order": "-id", "limit": 20}}
<- {"id": 1, "result": {"query": "9f3a", "topic": "query:9f3a", "items": [...], "order": [7, 3, 1]}}
<- {"event": "rooms.diff", "topic": "query:9f3a", "seq": 1,
    "data": {"query": "9f3a", "added": [{"pk": 7, "item": {...}}], "updated": [{"pk": 3, "item": {...}}],
             "removed": [5], "order": [7, 3, 1]}}
<- {"event": "rooms.closed", ...}      # permission or parent visibility was lost: the query ended
-> {"method": "rooms.unquery", "params": {"query": "9f3a"}}
```

Parameters are those of `list` minus `cursor`. The query is re-run **as the subscribing user** on every
refresh, so permissions and row scope hold continuously. Diffs carry `seq` per query but there is no replay: after
a reconnect, clients take a fresh snapshot (the bundled clients do this automatically).

### Other wire formats

The JSON-RPC shape above is the default. An app can speak a different one with a `Protocol` subclass:

```python
from wsx import WSX
from wsx.protocols import Legacy01          # the 0.1 shape: {"id","action","data"} / {"id","ok","data"}
app = WSX(protocol=Legacy01())
```

A `Protocol` declares the **incoming key names** (`keys`) and renders what the worker sends (`result`, `error`,
`chunk`, `done`, `event`). The gateway also produces a few frames itself (ping reply, rate-limit and auth errors,
resume result, events with their sequence numbers); the protocol gives it `{placeholder}` **templates** for
those, so sequencing, replay and rate limiting keep working in any format. Templates are checked when a worker
connects (rendered with hostile sample values and parsed); an invalid one gets the worker refused. The
`sys.hello` frame is rendered by the worker, so it also follows the app's format.

### MessagePack

Offer the WebSocket subprotocol `wsx.msgpack` (`new WebSocket(url, ["wsx.msgpack"])`, or
`wsx.connect(url, codec="msgpack")`) and the connection uses **binary** frames with the same structure encoded as
MessagePack (map keys must be strings). The gateway transcodes at the edge, so workers and the topic registry only
ever see JSON; a JSON client and a MessagePack client can share a topic. Text frames on such a connection close it
with `1003`, undecodable frames with `1007`. `wsx.json` is accepted and is the default.

### Binary streams

Raw bytes in both directions without base64 or JSON: file uploads, downloads, audio, images. A **stream frame** is
one WebSocket *binary* message:

```
0xC1 | flags (u8) | call id (u32, big endian) | payload
```

`0xC1` is never valid MessagePack, so the same frames work on `wsx.msgpack` connections. `flags` bit 0 (`FIN`) ends an
upload; other bits must be 0 (a malformed frame closes the connection with 1003). The id is the id of the call the
bytes belong to, so only integer call ids (0..4294967295) can carry streams. A frame is at most `max_frame` bytes.
`sys.hello` advertises `binary: {window, chunk}`.

**Upload** (client -> handler that takes an `Upload` parameter):

```
-> {"id": 7, "method": "files.put", "params": {"name": "a.png"}}
-> <stream frame id 7, 60 KiB>  ...  <stream frame id 7, FIN>
<- {"ack": 7, "n": 262144}                     (the handler has consumed this many bytes so far)
<- {"id": 7, "result": {...}}                  (or {"id": 7, "error": ...}, e.g. payload_too_large)
```

**Download** (handler is an async generator yielding `bytes`, or returns `Binary(data)`):

```
-> {"id": 8, "method": "files.get", "params": {...}, "window": 1048576}
<- <stream frame id 8>  ...  <stream frame id 8>
-> {"ack": 8, "n": 262144}                     (the client has consumed this many bytes so far)
<- {"id": 8, "done": true}                     (or {"id": 8, "error": ...})
```

JSON `chunk`s and binary frames can be mixed in one stream; `{"cancel": 8}` stops a download.

**Flow control** is by cumulative acknowledgements in both directions, so a fast sender cannot swamp a slow
receiver. An uploader may have at most `window` unacknowledged bytes in flight (the server fails the call with
`payload_too_large` if the sender ignores that by more than 2x); a download call that includes `"window": N`
makes the server wait for the client's acks before sending more than N unacknowledged bytes (it fails with
`stream_stalled` after `binary_stall` seconds without one). A download without `window` is pushed at link speed and
relies on the gateway closing slow consumers (1008). `ack` frames are exempt from the call-rate limit.

### Compression

When the gateway runs with `--compress` and the client offers `permessage-deflate`, frames are deflated per message
(`server_no_context_takeover; client_no_context_takeover` unless `--compress-context-takeover`). Nothing changes in
the message structure, and compressed and plain clients can share a topic. Size limits apply after inflating.

## 2. Link protocol (gateway <-> worker)

Records are the same on every transport. Header (16 bytes, native endian):

```
u32 len | u8 kind | u8 flags | u16 reserved (0) | u64 conn_id | payload[len]
```

On the shared-memory ring records are additionally padded to 16 bytes (see `crates/wsx-ring`). On a
Unix socket they are packed back to back.

### Gateway -> worker

| kind | name | payload |
|---|---|---|
| 0x01 | CONNECT | JSON `{ip, path, query, headers: [[name, value], ...]}` |
| 0x02 | FRAME | the client's text frame, verbatim UTF-8 |
| 0x03 | CLOSE | JSON `{code}`: the client went away |
| 0x04 | COUNT_RES | `u64 req_id, u32 count` |
| 0x07 | BIN_IN | a binary stream frame from the client, verbatim (including the 6-byte header) |
| 0x0F | PONG | empty |

### Worker -> gateway

| kind | name | payload |
|---|---|---|
| 0x10 | SEND | frame bytes to deliver to `conn_id` |
| 0x17 | BIN_OUT | a binary stream frame to deliver to `conn_id` as one binary WebSocket message, verbatim |
| 0x11 | CLOSE | JSON `{code, reason}`: close `conn_id` |
| 0x12 | SUBSCRIBE | topic (UTF-8). With `conn_id = 0` the *worker* listens to the topic (it receives `EVENT` records) |
| 0x13 | UNSUBSCRIBE | topic |
| 0x14 | PUBLISH | `u8 pflags (bit0 = log, bit1 = exclude), u64 exclude_conn, u16 topic_len, topic, u16 event_len, event, data (JSON)`; the gateway assigns `seq` and builds the event frame |
| 0x15 | AUTHED | empty: `conn_id` finished authenticating (stops the auth timeout) |
| 0x16 | COUNT_REQ | `u64 req_id, topic`: number of subscribers |
| 0x1E | HELLO | JSON `{worker, token, auth, transport, hello, hello_frame, protocol}`: first record on a new link (`protocol` carries the key names and templates; `role: "publisher"` makes it a publish-only link) |
| 0x1F | PING | empty |

### Gateway-owned behavior (never reaches a worker)

Origin check, max frame size, binary-before-auth rejection, auth timeout, per-connection call-rate limit,
`sys.ping`, `sys.resume`, topic registry and fan-out, sequence numbers and replay logs, slow-consumer
disconnects, and `sys.hello` generation. Everything else is a `FRAME` handled by the worker's `WSX` app.

### Connection affinity

A connection is pinned to one worker for its lifetime. If that worker dies, the gateway closes its
connections with 1012 (service restart).

### Trust

Both sides treat everything read from a link as hostile: lengths and kinds are validated, queues are
bounded, and a violation tears the link down.
