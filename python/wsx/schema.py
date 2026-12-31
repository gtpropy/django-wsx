"""Describe the app: JSON Schema for every method's params/result, events, channels.

The schema is derived from what the server already knows (handler signatures, serializers, model
fields), so it cannot drift from behaviour. It feeds ``wsx inspect``, the generated clients, the
playground and the AsyncAPI export.
"""

from __future__ import annotations

import datetime as _dt
import typing
import uuid as _uuid
from typing import Any

import msgspec

from . import serializers as ser
from .inject import Plan

ANY: dict[str, Any] = {}


def py_type_schema(tp: Any) -> dict[str, Any]:
    """Schema for a plain Python type (model field types, scalar parameters)."""
    origin = typing.get_origin(tp)
    if origin in (typing.Union, getattr(__import__("types"), "UnionType", None)):
        args = [a for a in typing.get_args(tp) if a is not type(None)]
        inner = py_type_schema(args[0]) if len(args) == 1 else {"anyOf": [py_type_schema(a) for a in args]}
        return {"anyOf": [inner, {"type": "null"}]}
    if origin is list:
        (arg,) = typing.get_args(tp) or (Any,)
        return {"type": "array", "items": py_type_schema(arg) if arg is not Any else ANY}
    if origin is dict:
        return {"type": "object"}
    if tp is str:
        return {"type": "string"}
    if tp is bool:
        return {"type": "boolean"}
    if tp is int:
        return {"type": "integer"}
    if tp is float:
        return {"type": "number"}
    if tp is _dt.datetime:
        return {"type": "string", "format": "date-time"}
    if tp is _uuid.UUID:
        return {"type": "string", "format": "uuid"}
    if tp is dict:
        return {"type": "object"}
    if tp is list:
        return {"type": "array"}
    return ANY


def type_schema(tp: Any, defs: dict[str, Any]) -> dict[str, Any]:
    """Schema for any annotation: msgspec Structs/dataclasses via msgspec, the rest via ``py_type_schema``."""
    if isinstance(tp, type) and issubclass(tp, msgspec.Struct) or (
        isinstance(tp, type) and hasattr(tp, "__dataclass_fields__")
    ):
        try:
            (schema,), components = msgspec.json.schema_components([tp])
            defs.update(components)
            return schema
        except Exception:
            return ANY
    return py_type_schema(tp)


_FIELD_TYPES: list[tuple[type, dict[str, Any]]] = [
    (ser.BooleanField, {"type": "boolean"}),
    (ser.IntegerField, {"type": "integer"}),
    (ser.FloatField, {"type": "number"}),
    (ser.DateTimeField, {"type": "string", "format": "date-time"}),
    (ser.UUIDField, {"type": "string", "format": "uuid"}),
    (ser.DictField, {"type": "object"}),
    (ser.CharField, {"type": "string"}),
]


def field_schema(f: ser.Field) -> dict[str, Any]:
    out: dict[str, Any] = ANY
    for cls, s in _FIELD_TYPES:
        if isinstance(f, cls):
            out = dict(s)
            break
    else:
        if isinstance(f, ser.ChoiceField):
            out = {"enum": list(f.choices)}
        elif isinstance(f, ser.ListField):
            out = {"type": "array", "items": field_schema(f.child) if f.child else ANY}
    if isinstance(f, ser.CharField):
        if f.max_length is not None:
            out["maxLength"] = f.max_length
        if f.min_length is not None:
            out["minLength"] = f.min_length
    if isinstance(f, ser.IntegerField):
        if f.min_value is not None:
            out["minimum"] = f.min_value
        if f.max_value is not None:
            out["maximum"] = f.max_value
    if f.allow_null and out:
        out = {"anyOf": [out, {"type": "null"}]}
    return out


def serializer_schema(cls: type[ser.Serializer], *, writable: bool = False) -> dict[str, Any]:
    """Object schema for a serializer class. ``writable`` keeps only fields a client may send."""
    try:
        fields = cls().fields
    except Exception:  # a ModelSerializer whose backend is not configured yet
        return {"type": "object"}
    props: dict[str, Any] = {}
    required: list[str] = []
    for name, f in fields.items():
        if writable and f.read_only:
            continue
        if not writable and f.write_only:
            continue
        props[name] = field_schema(f)
        if f.required and not f.read_only:
            required.append(name)
    out: dict[str, Any] = {"type": "object", "properties": props}
    if required and writable:
        out["required"] = required
    return out


def obj(props: dict[str, Any] | None = None, required: list[str] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"type": "object", "properties": props or {}}
    if required:
        out["required"] = required
    return out


ID: dict[str, Any] = {"anyOf": [{"type": "integer"}, {"type": "string"}]}


def plan_schema(app: Any, plan: Plan, _seen: set[Any] | None = None) -> dict[str, Any]:
    """``{"params": ..., "result": ...}`` for a handler plan; defs are collected on ``app._schema_defs``."""
    defs = app.schema_defs
    props: dict[str, Any] = {}
    required: list[str] = []
    seen = _seen or set()
    for p in plan.params:
        if p.kind in ("request", "conn", "user", "upload"):
            continue
        if p.kind == "depends":
            assert p.dep is not None
            if p.dep.fn not in seen:
                seen.add(p.dep.fn)
                sub = plan_schema(app, app.plan_for(p.dep.fn), seen)["params"]
                props.update(sub.get("properties", {}))
                required += sub.get("required", [])
            continue
        if p.kind == "model":
            props[p.name] = ID
            required.append(p.name)
        elif p.kind == "struct":
            s = type_schema(p.tp, defs)
            ref = s.get("$ref")
            if ref and ref.split("/")[-1] in defs:
                s = defs[ref.split("/")[-1]]
            props.update(s.get("properties", {}))
            required += s.get("required", [])
        elif p.kind == "serializer":
            s = serializer_schema(p.tp, writable=True)
            props.update(s.get("properties", {}))
            required += s.get("required", [])
        else:
            props[p.name] = type_schema(p.tp, defs) if p.tp is not typing.Any else ANY
            if p.default is typing.cast(Any, __import__("wsx.inject", fromlist=["_MISSING"])._MISSING) and not _optional(p.tp):
                required.append(p.name)
    result: dict[str, Any] = ANY
    try:
        ret = typing.get_type_hints(plan.fn).get("return")
        if ret is not None and ret is not type(None):
            result = type_schema(ret, defs)
    except Exception:
        pass
    return {"params": obj(props, required), "result": result}


def _optional(tp: Any) -> bool:
    return type(None) in typing.get_args(tp) or tp is typing.Any


SYSTEM_METHODS: dict[str, dict[str, Any]] = {
    "sys.auth": {"description": "Authenticate the connection.", "auth": False,
                 "params": obj({"token": {"type": "string"}}, ["token"]), "result": obj({"authenticated": {"type": "boolean"}})},
    "sys.ping": {"description": "Liveness check.", "auth": False, "params": obj(), "result": {"const": "pong"}},
    "sys.subscribe": {"description": "Join a declared channel.", "auth": True,
                      "params": obj({"topic": {"type": "string"}}, ["topic"]),
                      "result": obj({"topic": {"type": "string"}, "seq": {"type": "integer"}})},
    "sys.unsubscribe": {"description": "Leave a channel.", "auth": True,
                        "params": obj({"topic": {"type": "string"}}, ["topic"]), "result": obj({"topic": {"type": "string"}})},
    "sys.resume": {"description": "Replay events missed since the given per-topic sequence numbers.", "auth": True,
                   "params": obj({"topics": {"type": "object", "additionalProperties": {"type": "integer"}}}, ["topics"]),
                   "result": obj({"gaps": {"type": "array", "items": {"type": "string"}}})},
}

ERROR_CODES = {
    "parse_error": 400, "invalid_request": 400, "method_not_found": 404, "unauthenticated": 401, "forbidden": 403,
    "not_found": 404, "conflict": 409, "payload_too_large": 413, "validation_failed": 422, "rate_limited": 429,
    "server_error": 500,
}


def build_schema(app: Any) -> dict[str, Any]:
    app.schema_defs = {}
    methods: dict[str, Any] = {}
    for name, route in sorted(app.routes.items()):
        s = route.schema() if route.schema else {"params": obj(), "result": ANY}
        methods[name] = {
            "description": route.doc,
            "auth": route.auth,
            "rate": route.rate.spec if route.rate else None,
            "idempotent": route.idempotent,
            "envelope": route.envelope,
            "params": s["params"],
            "result": s.get("result", ANY),
            **({"binary": route.meta["binary"]} if route.meta.get("binary") else {}),
        }
    events: dict[str, Any] = {}
    for comp in app._compiled.values():
        describe = getattr(comp, "event_schemas", None)
        if describe is not None:
            events.update(describe())
    return {
        "wsx": "2",
        "info": {"title": getattr(app, "title", "wsx app"), "version": getattr(app, "version", "0")},
        "limits": {"frame": app.max_frame, "inflight": app.inflight},
        "binary": {"window": app.binary_window, "chunk": app.binary_chunk},
        "methods": {**SYSTEM_METHODS, **methods},
        "events": events,
        "channels": [c.pattern for c in app.channels],
        "errors": ERROR_CODES,
        "$defs": app.schema_defs,
    }


def build_asyncapi(app: Any) -> dict[str, Any]:
    """AsyncAPI 3.0 document: one WebSocket channel, request/reply operations, event messages."""
    s = build_schema(app)
    messages: dict[str, Any] = {}
    operations: dict[str, Any] = {}
    chan = "#/channels/ws"
    for name, m in s["methods"].items():
        req, rep = f"{name}.request", f"{name}.reply"
        messages[req] = {"name": req, "payload": {"type": "object", "properties": {
            "id": {"anyOf": [{"type": "integer"}, {"type": "string"}]}, "method": {"const": name}, "params": m["params"]},
            "required": ["method"]}}
        messages[rep] = {"name": rep, "payload": {"type": "object", "properties": {
            "id": {"anyOf": [{"type": "integer"}, {"type": "string"}]}, "result": m["result"]}}}
        operations[name] = {
            "action": "receive", "summary": m["description"] or name, "channel": {"$ref": chan},
            "messages": [{"$ref": f"{chan}/messages/{req}"}],
            "reply": {"channel": {"$ref": chan}, "messages": [{"$ref": f"{chan}/messages/{rep}"}]},
        }
    for name, e in s["events"].items():
        messages[name] = {"name": name, "payload": {"type": "object", "properties": {
            "event": {"const": name}, "topic": {"type": "string"}, "seq": {"type": "integer"}, "data": e.get("data", ANY)}}}
        operations[f"event:{name}"] = {"action": "send", "channel": {"$ref": chan},
                                        "messages": [{"$ref": f"{chan}/messages/{name}"}]}
    return {
        "asyncapi": "3.0.0",
        "info": {**s["info"], "description": "wsx JSON-RPC over WebSocket"},
        "channels": {"ws": {"address": "/", "messages": {k: {"$ref": f"#/components/messages/{k}"} for k in messages}}},
        "operations": operations,
        "components": {"messages": messages, "schemas": s["$defs"]},
    }
