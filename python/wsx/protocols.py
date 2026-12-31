"""Ready-made alternative wire formats. Use one with ``WSX(protocol=Legacy01())``."""

from __future__ import annotations

from typing import Any

from .errors import APIError
from .protocol import Keys, Protocol, encode


class Legacy01(Protocol):
    """The wsx 0.1 shape, for clients you cannot change yet.

        -> {"id": 7, "action": "rooms.create", "data": {...}}
        <- {"id": 7, "ok": true, "data": {...}}   /   {"id": 7, "ok": false, "error": {...}}
        <- {"action": "messages.created", "room": "room:3", "seq": 4, "data": {...}}     (pushed events)
    """

    name = "legacy-0.1"
    keys = Keys(method="action", params="data")
    result_template = '{"id":{id},"ok":true,"data":{result}}'
    error_template = '{"id":{id},"ok":false,"error":{"code":{code},"status":{status},"message":{message}}}'
    event_template = '{"action":{event},"room":{topic},"seq":{seq},"data":{data}}'

    def result(self, cid: Any, result: Any, meta: dict[str, Any] | None = None) -> bytes:
        return encode({"id": cid, "ok": True, "data": result})

    def error(self, cid: Any, err: APIError, trace: str | None = None) -> bytes:
        return encode({"id": cid, "ok": False, "error": err.to_dict()})

    def chunk(self, cid: Any, chunk: Any) -> bytes:
        return encode({"id": cid, "ok": True, "chunk": chunk})

    def done(self, cid: Any) -> bytes:
        return encode({"id": cid, "ok": True, "done": True})

    def event(self, topic: str, event: str, seq: int, data: Any) -> bytes:
        return encode({"action": event, "room": topic, "seq": seq, "data": data})
