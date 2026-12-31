"""Wire protocol: JSON-RPC style calls, results, errors, events, streams.

Client -> server
    {"id": 7, "method": "messages.create", "params": {...}, "key": "idem", "trace": "t"}
    {"method": "messages.typing", "params": {...}}          (no id: notification)
    {"cancel": 7}
    {"ack": 7, "n": 65536}                                    (binary stream flow control, see binary.py)
    [ {...}, {...} ]                                          (batch)

Server -> client
    {"id": 7, "result": ..., "meta": {...}}
    {"id": 7, "error": {"code": "...", "status": 422, "message": "...", "data": ...}}
    {"id": 8, "chunk": <one yielded item>}  ...  {"id": 8, "done": true}
    {"event": "messages.created", "topic": "room:3", "seq": 1042, "data": ...}

``result`` and event ``data`` are free-form JSON. ``Raw`` bypasses the envelope.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any

import msgspec

from .errors import APIError, InvalidRequest, ParseError

MAX_BATCH = 100
MAX_ID_LEN = 64


class Raw:
    """Send exactly this frame: no envelope, no correlation id.

    ``payload`` may be pre-encoded ``bytes`` (never re-encoded) or any
    JSON-serialisable object.
    """

    __slots__ = ("payload",)

    def __init__(self, payload: Any) -> None:
        self.payload = payload

    def encode(self) -> bytes:
        p = self.payload
        if isinstance(p, (bytes, bytearray, memoryview)):
            return bytes(p)
        return encode(p)


class Response:
    """A result with optional envelope metadata."""

    __slots__ = ("data", "meta")

    def __init__(self, data: Any = None, *, meta: dict[str, Any] | None = None) -> None:
        self.data = data
        self.meta = meta


@dataclass(slots=True)
class Call:
    id: int | str | None
    method: str
    params: dict[str, Any]
    key: str | None = None
    trace: str | None = None
    window: int | None = None  # a download call states how many unacknowledged bytes it will buffer


@dataclass(slots=True)
class Cancel:
    id: int | str


@dataclass(slots=True)
class Ack:
    """Flow control for a binary stream: ``n`` bytes consumed so far (cumulative)."""

    id: int
    n: int


def _enc_hook(obj: Any) -> Any:
    fn = getattr(obj, "__wsx_json__", None)
    if fn is not None:
        return fn()
    if isinstance(obj, Raw):
        return msgspec.Raw(obj.encode())
    raise TypeError(f"cannot serialise {type(obj).__name__}")


_tls = threading.local()  # msgspec codecs keep internal buffers: one pair per thread, never shared


def _codecs() -> tuple[msgspec.json.Encoder, msgspec.json.Decoder]:
    try:
        return _tls.codecs  # type: ignore[no-any-return]
    except AttributeError:
        _tls.codecs = (msgspec.json.Encoder(enc_hook=_enc_hook), msgspec.json.Decoder())
        return _tls.codecs  # type: ignore[no-any-return]


def encode(obj: Any) -> bytes:
    return _codecs()[0].encode(obj)


def decode(data: bytes | str) -> Any:
    return _codecs()[1].decode(data)


def _valid_id(v: Any) -> bool:
    if isinstance(v, bool):
        return False
    if isinstance(v, int):
        return True
    return isinstance(v, str) and 0 < len(v) <= MAX_ID_LEN


@dataclass(frozen=True, slots=True)
class Keys:
    """Names of the fields in an incoming frame. The gateway reads ``id`` and ``method`` using these."""

    id: str = "id"
    method: str = "method"
    params: str = "params"
    cancel: str = "cancel"
    key: str = "key"
    trace: str = "trace"


def _one(obj: Any, k: Keys) -> Call | Cancel | Ack:
    if not isinstance(obj, dict):
        raise InvalidRequest("frame must be an object")
    if k.cancel in obj:
        if not _valid_id(obj[k.cancel]):
            raise InvalidRequest("bad cancel id")
        return Cancel(obj[k.cancel])
    if "ack" in obj:
        aid, n = obj["ack"], obj.get("n")
        if isinstance(aid, bool) or not isinstance(aid, int) or isinstance(n, bool) or not isinstance(n, int) or n < 0:
            raise InvalidRequest("bad ack")
        return Ack(aid, n)
    method = obj.get(k.method)
    if not isinstance(method, str) or not method or len(method) > 128:
        raise InvalidRequest("missing or invalid method")
    cid = obj.get(k.id)
    if cid is not None and not _valid_id(cid):
        raise InvalidRequest("invalid id")
    params = obj.get(k.params)
    if params is None:
        params = {}
    elif not isinstance(params, dict):
        raise InvalidRequest("params must be an object")
    key = obj.get(k.key)
    if key is not None and (not isinstance(key, str) or len(key) > 128):
        raise InvalidRequest("invalid key")
    trace = obj.get(k.trace)
    if trace is not None and (not isinstance(trace, str) or len(trace) > 128):
        raise InvalidRequest("invalid trace")
    window = obj.get("window")
    if window is not None and (isinstance(window, bool) or not isinstance(window, int) or window < 0):
        raise InvalidRequest("invalid window")
    return Call(cid, method, params, key, trace, window)


def parse_with(data: bytes | str, keys: Keys) -> list[Call | Cancel | Ack]:
    """Parse one frame (single call or batch) using ``keys``. Raises ``ParseError``/``InvalidRequest``."""
    try:
        obj = decode(data)
    except (msgspec.DecodeError, UnicodeDecodeError, ValueError) as e:
        raise ParseError() from e
    if isinstance(obj, list):
        if not obj:
            raise InvalidRequest("empty batch")
        if len(obj) > MAX_BATCH:
            raise InvalidRequest("batch too large")
        return [_one(o, keys) for o in obj]
    return [_one(obj, keys)]


class Protocol:
    """How frames look on the wire. Subclass to speak a different format.

    * ``keys`` names the incoming fields (the gateway reads ``id``/``method`` through them).
    * ``result``/``error``/``chunk``/``done``/``event`` render what the *worker* sends.
    * ``*_template`` tell the gateway how to render the few frames it produces itself (ping reply,
      rate-limit and auth errors, resume result, events). Placeholders: ``{id}`` (raw JSON), ``{result}``
      (raw JSON), ``{code}`` ``{message}`` ``{event}`` ``{topic}`` (JSON strings), ``{status}`` ``{seq}``
      (numbers), ``{data}`` (raw JSON), ``{retry_after}`` (number or null). Leave them ``None`` for the
      default JSON-RPC shape.
    """

    name = "jsonrpc"
    keys = Keys()
    result_template: str | None = None
    error_template: str | None = None
    event_template: str | None = None

    def parse(self, data: bytes | str) -> list[Call | Cancel | Ack]:
        return parse_with(data, self.keys)

    def result(self, cid: Any, result: Any, meta: dict[str, Any] | None = None) -> bytes:
        frame: dict[str, Any] = {"id": cid, "result": result}
        if meta:
            frame["meta"] = meta
        return encode(frame)

    def error(self, cid: Any, err: APIError, trace: str | None = None) -> bytes:
        frame: dict[str, Any] = {"id": cid, "error": err.to_dict()}
        if trace:
            frame["trace"] = trace
        return encode(frame)

    def chunk(self, cid: Any, chunk: Any) -> bytes:
        return encode({"id": cid, "chunk": chunk})

    def done(self, cid: Any) -> bytes:
        return encode({"id": cid, "done": True})

    def event(self, topic: str, event: str, seq: int, data: Any) -> bytes:
        return encode({"event": event, "topic": topic, "seq": seq, "data": data})

    def ack(self, cid: Any, n: int) -> bytes:
        """The handler consumed ``n`` bytes of the client's upload: it may send that much more."""
        return encode({"ack": cid, "n": n})

    def gateway_spec(self) -> dict[str, Any] | None:
        """What the gateway needs to speak this protocol; ``None`` means the built-in JSON-RPC shape."""
        if self.result_template is None and self.error_template is None and self.event_template is None and self.keys == Keys():
            return None
        k = self.keys
        return {
            "name": self.name,
            "keys": {"id": k.id, "method": k.method, "params": k.params, "cancel": k.cancel},
            "result": self.result_template,
            "error": self.error_template,
            "event": self.event_template,
        }


JSON_RPC = Protocol()


def parse(data: bytes | str) -> list[Call | Cancel]:
    return JSON_RPC.parse(data)


def enc_result(cid: Any, result: Any, meta: dict[str, Any] | None = None) -> bytes:
    return JSON_RPC.result(cid, result, meta)


def enc_error(cid: Any, err: APIError, trace: str | None = None) -> bytes:
    return JSON_RPC.error(cid, err, trace)


def enc_event(topic: str, event: str, seq: int, data: Any) -> bytes:
    return JSON_RPC.event(topic, event, seq, data)


def enc_chunk(cid: Any, chunk: Any) -> bytes:
    return JSON_RPC.chunk(cid, chunk)


def enc_done(cid: Any) -> bytes:
    return JSON_RPC.done(cid)
