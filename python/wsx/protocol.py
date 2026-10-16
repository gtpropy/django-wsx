"""Wire protocol: JSON-RPC style calls, results, errors, events, streams.

Client -> server
    {"id": 7, "method": "messages.create", "params": {...}, "key": "idem", "trace": "t"}
    {"method": "messages.typing", "params": {...}}          (no id: notification)
    {"cancel": 7}
    [ {...}, {...} ]                                          (batch)

Server -> client
    {"id": 7, "result": ..., "meta": {...}}
    {"id": 7, "error": {"code": "...", "status": 422, "message": "...", "data": ...}}
    {"id": 8, "chunk": <one yielded item>}  ...  {"id": 8, "done": true}
    {"event": "messages.created", "topic": "room:3", "seq": 1042, "data": ...}

``result`` and event ``data`` are free-form JSON. ``Raw`` bypasses the envelope.
"""

from __future__ import annotations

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


@dataclass(slots=True)
class Cancel:
    id: int | str


def _enc_hook(obj: Any) -> Any:
    fn = getattr(obj, "__wsx_json__", None)
    if fn is not None:
        return fn()
    if isinstance(obj, Raw):
        return msgspec.Raw(obj.encode())
    raise TypeError(f"cannot serialise {type(obj).__name__}")


_encoder = msgspec.json.Encoder(enc_hook=_enc_hook)
_decoder = msgspec.json.Decoder()


def encode(obj: Any) -> bytes:
    return _encoder.encode(obj)


def decode(data: bytes | str) -> Any:
    return _decoder.decode(data)


def _valid_id(v: Any) -> bool:
    if isinstance(v, bool):
        return False
    if isinstance(v, int):
        return True
    return isinstance(v, str) and 0 < len(v) <= MAX_ID_LEN


def _one(obj: Any) -> Call | Cancel:
    if not isinstance(obj, dict):
        raise InvalidRequest("frame must be an object")
    if "cancel" in obj:
        if not _valid_id(obj["cancel"]):
            raise InvalidRequest("bad cancel id")
        return Cancel(obj["cancel"])
    method = obj.get("method")
    if not isinstance(method, str) or not method or len(method) > 128:
        raise InvalidRequest("missing or invalid method")
    cid = obj.get("id")
    if cid is not None and not _valid_id(cid):
        raise InvalidRequest("invalid id")
    params = obj.get("params")
    if params is None:
        params = {}
    elif not isinstance(params, dict):
        raise InvalidRequest("params must be an object")
    key = obj.get("key")
    if key is not None and (not isinstance(key, str) or len(key) > 128):
        raise InvalidRequest("invalid key")
    trace = obj.get("trace")
    if trace is not None and (not isinstance(trace, str) or len(trace) > 128):
        raise InvalidRequest("invalid trace")
    return Call(cid, method, params, key, trace)


def parse(data: bytes | str) -> list[Call | Cancel]:
    """Parse one frame (single call or batch). Raises ``ParseError``/``InvalidRequest``."""
    try:
        obj = decode(data)
    except (msgspec.DecodeError, UnicodeDecodeError, ValueError) as e:
        raise ParseError() from e
    if isinstance(obj, list):
        if not obj:
            raise InvalidRequest("empty batch")
        if len(obj) > MAX_BATCH:
            raise InvalidRequest("batch too large")
        return [_one(o) for o in obj]
    return [_one(obj)]


def enc_result(cid: Any, result: Any, meta: dict[str, Any] | None = None) -> bytes:
    frame: dict[str, Any] = {"id": cid, "result": result}
    if meta:
        frame["meta"] = meta
    return encode(frame)


def enc_error(cid: Any, err: APIError, trace: str | None = None) -> bytes:
    frame: dict[str, Any] = {"id": cid, "error": err.to_dict()}
    if trace:
        frame["trace"] = trace
    return encode(frame)


def enc_event(topic: str, event: str, seq: int, data: Any) -> bytes:
    return encode({"event": event, "topic": topic, "seq": seq, "data": data})


def enc_chunk(cid: Any, chunk: Any) -> bytes:
    return encode({"id": cid, "chunk": chunk})


def enc_done(cid: Any) -> bytes:
    return encode({"id": cid, "done": True})
