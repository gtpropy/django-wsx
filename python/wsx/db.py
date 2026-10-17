"""Storage backends. ``MemoryBackend`` works on dataclasses and is used for tests and demos."""

from __future__ import annotations

import base64
import dataclasses
import datetime as _dt
import hashlib
import hmac
import itertools
import math
import threading
import typing
import uuid as _uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Protocol

import msgspec

from ._paths import get_path
from .errors import InvalidRequest


@dataclass(slots=True)
class FieldSpec:
    name: str
    tp: Any
    required: bool = True
    max_length: int | None = None
    read_only: bool = False


@dataclass(slots=True)
class Query:
    filters: list[tuple[str, str, Any]] = field(default_factory=list)
    search: tuple[list[str], str] | None = None
    order: list[str] = field(default_factory=list)
    limit: int | None = None
    after: list[Any] | None = None  # order values (pk last) of the last row of the previous page
    scope: Any = None  # backend-specific row filter (callable for MemoryBackend, Q for Django)
    select: tuple[str, ...] = ()
    prefetch: tuple[str, ...] = ()
    annotate: dict[str, Any] = field(default_factory=dict)


class Backend(Protocol):
    pk_name: str

    def is_model(self, tp: Any) -> bool: ...
    def model_fields(self, model: type) -> dict[str, FieldSpec]: ...
    async def get(
        self, model: type, pk: Any, scope: Any = None, select: tuple[str, ...] = (),
        annotate: dict[str, Any] | None = None,
    ) -> Any: ...
    async def list(self, model: type, q: Query) -> list[Any]: ...
    async def create(self, model: type, values: dict[str, Any]) -> Any: ...
    async def update(self, obj: Any, values: dict[str, Any]) -> Any: ...
    async def delete(self, obj: Any) -> None: ...
    def atomic(self) -> Any: ...
    def related_pk(self, obj: Any, field: str) -> Any: ...
    async def after_commit(self, fn: Callable[[], Awaitable[Any]]) -> None: ...


def is_model_instance(v: Any) -> bool:
    """Dataclass (MemoryBackend) or Django model instance, without importing Django."""
    if isinstance(v, type):
        return False
    return dataclasses.is_dataclass(v) or hasattr(type(v), "_meta") or hasattr(type(v), "__mapper__")


def pk_of(obj: Any, pk_name: str = "id") -> Any:
    if hasattr(type(obj), "_meta"):  # Django: the pk attribute is always `pk`
        return obj.pk
    mapper = getattr(type(obj), "__mapper__", None)  # SQLAlchemy: whatever the primary key column is called
    if mapper is not None:
        return getattr(obj, mapper.primary_key[0].key)
    return getattr(obj, pk_name, None) if not isinstance(obj, dict) else obj.get(pk_name)


def cursor_val(v: Any) -> Any:
    """Normalise a value so it round-trips through a JSON cursor."""
    if isinstance(v, _dt.datetime):
        return v.isoformat()
    if isinstance(v, _uuid.UUID):
        return str(v)
    if is_model_instance(v):
        return pk_of(v)
    return v


class CursorSigner:
    """Opaque, tamper-proof pagination cursors (HMAC-SHA256)."""

    def __init__(self, secret: bytes) -> None:
        self.secret = secret

    def encode(self, values: list[Any]) -> str:
        for v in values:
            if isinstance(v, float) and not math.isfinite(v):
                # JSON cannot carry inf/nan; encoding would silently turn them into null and skip rows
                raise ValueError("cannot paginate on a non-finite float value")
        body = msgspec.json.encode(values)
        sig = hmac.new(self.secret, body, hashlib.sha256).digest()[:16]
        return base64.urlsafe_b64encode(sig + body).rstrip(b"=").decode()

    def decode(self, token: str) -> list[Any]:
        try:
            raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
            sig, body = raw[:16], raw[16:]
            good = hmac.new(self.secret, body, hashlib.sha256).digest()[:16]
            if not hmac.compare_digest(sig, good):
                raise ValueError
            out = msgspec.json.decode(body)
            if not isinstance(out, list):
                raise ValueError
            return out
        except (ValueError, TypeError, msgspec.DecodeError):
            raise InvalidRequest("invalid cursor") from None


def order_spec(order: list[str], pk_name: str) -> tuple[list[str], list[bool]]:
    """Normalise an ordering to a total order: field names plus directions, pk as tiebreaker."""
    order = list(order) or [pk_name]
    names = [o.lstrip("-") for o in order]
    desc = [o.startswith("-") for o in order]
    if pk_name not in names:
        names.append(pk_name)
        desc.append(desc[0])
    return names, desc


_local = threading.local()  # each worker thread builds its own app and so has its own backend


def use(backend: Backend | None) -> None:
    _local.backend = backend


def get_backend() -> Backend:
    current = getattr(_local, "backend", None)
    if current is None:
        raise RuntimeError("No database backend configured. Pass db=... to WSX(...).")
    return current


def _k(v: Any) -> tuple[bool, Any]:
    v = cursor_val(v)
    return (v is None, v if v is not None else 0)


def _lookup(value: Any, lookup: str, arg: Any) -> bool:
    value = cursor_val(value)
    arg_n = cursor_val(arg)
    if lookup == "exact":
        return value == arg_n
    if lookup == "in":
        return value in [cursor_val(a) for a in arg]
    if lookup == "isnull":
        return (value is None) == bool(arg)
    if value is None:
        return False
    if lookup == "gt":
        return value > arg_n
    if lookup == "gte":
        return value >= arg_n
    if lookup == "lt":
        return value < arg_n
    if lookup == "lte":
        return value <= arg_n
    if lookup == "contains":
        return str(arg) in str(value)
    if lookup == "icontains":
        return str(arg).lower() in str(value).lower()
    if lookup == "startswith":
        return str(value).startswith(str(arg))
    raise InvalidRequest(f"unsupported lookup {lookup!r}")


class MemoryBackend:
    """Dict-backed store for dataclass models. Single event loop, no isolation between awaits."""

    pk_name = "id"

    def __init__(self) -> None:
        self._tables: dict[type, dict[Any, Any]] = {}
        self._seq: dict[type, itertools.count[int]] = {}
        self._depth = 0
        self._pending: list[Callable[[], Awaitable[Any]]] = []

    def is_model(self, tp: Any) -> bool:
        return isinstance(tp, type) and dataclasses.is_dataclass(tp)

    def model_fields(self, model: type) -> dict[str, FieldSpec]:
        hints = typing.get_type_hints(model)
        out: dict[str, FieldSpec] = {}
        for f in dataclasses.fields(model):
            has_default = f.default is not dataclasses.MISSING or f.default_factory is not dataclasses.MISSING
            out[f.name] = FieldSpec(
                f.name, hints.get(f.name, Any), required=not has_default, read_only=f.name == self.pk_name
            )
        return out

    def _table(self, model: type) -> dict[Any, Any]:
        return self._tables.setdefault(model, {})

    def related_pk(self, obj: Any, field: str) -> Any:
        return cursor_val(get_path(obj, field))

    async def get(
        self, model: type, pk: Any, scope: Any = None, select: tuple[str, ...] = (),
        annotate: dict[str, Any] | None = None,
    ) -> Any:
        obj = self._table(model).get(pk)
        if obj is None or (scope is not None and not scope(obj)):
            return None
        return obj

    async def list(self, model: type, q: Query) -> list[Any]:
        items = list(self._table(model).values())
        if q.scope is not None:
            items = [o for o in items if q.scope(o)]
        for fname, lookup, arg in q.filters:
            items = [o for o in items if _lookup(get_path(o, fname), lookup, arg)]
        if q.search:
            fields, term = q.search
            t = term.lower()
            items = [o for o in items if any(t in str(get_path(o, f) or "").lower() for f in fields)]

        names, desc = order_spec(q.order, self.pk_name)
        for name, d in reversed(list(zip(names, desc, strict=True))):
            items.sort(key=lambda o, n=name: _k(get_path(o, n)), reverse=d)

        if q.after is not None:
            if len(q.after) != len(names):
                raise InvalidRequest("invalid cursor")
            cursor = dict(zip(names, q.after, strict=True))

            def after(o: Any) -> bool:
                for n, d in zip(names, desc, strict=True):
                    a, b = _k(get_path(o, n)), _k(cursor[n])
                    if a != b:
                        return a < b if d else a > b
                return False

            items = [o for o in items if after(o)]
        return items[: q.limit] if q.limit is not None else items

    async def create(self, model: type, values: dict[str, Any]) -> Any:
        seq = self._seq.setdefault(model, itertools.count(1))
        pk = values.get(self.pk_name) or next(seq)
        obj = model(**{**values, self.pk_name: pk})
        self._table(model)[pk] = obj
        return obj

    async def update(self, obj: Any, values: dict[str, Any]) -> Any:
        for k, v in values.items():
            setattr(obj, k, v)
        return obj

    async def delete(self, obj: Any) -> None:
        self._table(type(obj)).pop(pk_of(obj, self.pk_name), None)

    @asynccontextmanager
    async def atomic(self) -> AsyncIterator[None]:
        snapshot = {m: dict(t) for m, t in self._tables.items()} if self._depth == 0 else None
        self._depth += 1
        try:
            yield
        except BaseException:
            self._depth -= 1
            if snapshot is not None:
                self._tables = snapshot
                self._pending.clear()
            raise
        self._depth -= 1
        if self._depth == 0:
            pending, self._pending = self._pending, []
            for fn in pending:
                await fn()

    async def after_commit(self, fn: Callable[[], Awaitable[Any]]) -> None:
        if self._depth:
            self._pending.append(fn)
        else:
            await fn()
