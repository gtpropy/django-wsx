"""Parameter injection: the handler signature is the contract.

Resolved by annotation, once at startup (``build_plan``) and cheaply per call
(``resolve``):

* ``Conn`` / ``Request`` / ``User``                  -> the connection, request, current user
* a model class (``room: Room``)                    -> fetched by ``params["room"]``, scoped, 404 if missing
* ``msgspec.Struct`` / ``Serializer`` subclass      -> the validated payload
* ``Upload``                                        -> the bytes the client streams in (binary frames)
* ``x: int = Depends(fn)``                          -> result of ``fn`` (itself injected)
* plain scalars (``str``, ``int``, ``list[int]``...) -> ``params[name]`` (strictly typed)
"""

from __future__ import annotations

import asyncio
import inspect
import re
import typing
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any

import msgspec

from .binary import Upload
from .conn import Conn
from .errors import ServerError, ValidationFailed
from .request import Request
from .serializers import Serializer

if TYPE_CHECKING:
    from .app import WSX

_MISSING: Any = object()


class _UserMarker:
    pass


User = Annotated[Any, _UserMarker]
"""Annotate a parameter with ``User`` to receive ``request.user``."""


class Depends:
    __slots__ = ("fn", "cache")

    def __init__(self, fn: Callable[..., Any], *, cache: bool = True) -> None:
        self.fn = fn
        self.cache = cache


@dataclass(slots=True)
class Param:
    name: str
    kind: str  # request|conn|user|depends|model|struct|serializer|upload|scalar
    tp: Any
    default: Any = _MISSING
    dep: Depends | None = None


@dataclass(slots=True)
class Plan:
    fn: Callable[..., Any]
    params: list[Param]
    is_async: bool
    is_asyncgen: bool


_PATH_RE = re.compile(r"at `\$\.([A-Za-z0-9_]+)")


_MISSING_RE = re.compile(r"missing required field `([A-Za-z0-9_]+)`")


def msgspec_errors(e: Exception, default_field: str = "non_field_errors") -> dict[str, list[str]]:
    msg = str(e)
    miss = _MISSING_RE.search(msg)
    if miss:
        return {miss.group(1): ["This field is required."]}
    m = _PATH_RE.search(msg)
    return {(m.group(1) if m else default_field): [msg.split(" - at ")[0]]}


def build_plan(
    fn: Callable[..., Any],
    *,
    localns: dict[str, Any] | None = None,
    skip_self: bool = False,
    is_model: Callable[[Any], bool] = lambda tp: False,
) -> Plan:
    sig = inspect.signature(fn)
    hints = typing.get_type_hints(fn, localns=localns, include_extras=True)
    params: list[Param] = []
    for i, (name, p) in enumerate(sig.parameters.items()):
        if skip_self and i == 0:
            continue
        if p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD):
            raise TypeError(f"{fn.__qualname__}: *args/**kwargs are not supported in handlers")
        tp = hints.get(name, Any)
        default = p.default if p.default is not p.empty else _MISSING
        if isinstance(default, Depends):
            params.append(Param(name, "depends", tp, dep=default))
            continue
        kind = _classify(name, tp, is_model)
        params.append(Param(name, kind, tp, default))
    return Plan(
        fn,
        params,
        is_async=inspect.iscoroutinefunction(fn),
        is_asyncgen=inspect.isasyncgenfunction(fn),
    )


def _classify(name: str, tp: Any, is_model: Callable[[Any], bool]) -> str:
    if typing.get_origin(tp) is Annotated and _UserMarker in typing.get_args(tp)[1:]:
        return "user"
    if tp is Conn:
        return "conn"
    if tp is Request or (name == "request" and tp is Any):
        return "request"
    if isinstance(tp, type):
        if issubclass(tp, Upload):
            return "upload"
        if issubclass(tp, msgspec.Struct):
            return "struct"
        if issubclass(tp, Serializer):
            return "serializer"
        if is_model(tp):
            return "model"
    return "scalar"


class CallContext:
    """Per-call state shared by handlers, dependencies and permission functions."""

    __slots__ = ("request", "app", "resource", "values", "dep_cache")

    def __init__(self, request: Request, app: "WSX", resource: Any = None) -> None:
        self.request = request
        self.app = app
        self.resource = resource
        self.values: dict[str, Any] = {}
        self.dep_cache: dict[Callable[..., Any], Any] = {}


async def resolve(plan: Plan, ctx: CallContext) -> dict[str, Any]:
    params = ctx.request.data
    kwargs: dict[str, Any] = {}
    for p in plan.params:
        k = p.kind
        if k == "request":
            v: Any = ctx.request
        elif k == "conn":
            v = ctx.request.conn
        elif k == "user":
            v = ctx.request.conn.user
        elif k == "depends":
            assert p.dep is not None
            v = await _run_dependency(p.dep, ctx)
        elif k == "model":
            have = ctx.values.get(p.name)
            v = have if isinstance(have, p.tp) else await ctx.app.fetch_model(p.tp, p.name, ctx)
        elif k == "upload":
            v = ctx.request.upload
            if v is None:
                raise ValidationFailed({p.name: ["Send this call with an integer id and then the bytes as binary frames."]})
        elif k == "struct":
            try:
                v = msgspec.convert(params, p.tp, strict=True)
            except msgspec.ValidationError as e:
                raise ValidationFailed(msgspec_errors(e)) from None
        elif k == "serializer":
            ser = p.tp(data=params, context={"app": ctx.app, "request": ctx.request})
            ser.is_valid(raise_exception=True)
            v = ser.validated_data
        else:  # scalar
            raw = params.get(p.name, _MISSING)
            if raw is _MISSING:
                if p.default is not _MISSING:
                    v = p.default
                elif p.tp is Any or _is_optional(p.tp):
                    v = None
                else:
                    raise ValidationFailed({p.name: ["This field is required."]})
            elif p.tp is Any:
                v = raw
            elif (fast := _FAST.get(p.tp)) is not None and fast(raw):
                v = raw  # exact-type fast path: skips msgspec for the common scalars
            else:
                try:
                    v = msgspec.convert(raw, p.tp, strict=True)
                except msgspec.ValidationError as e:
                    raise ValidationFailed({p.name: [str(e).split(" - at ")[0]]}) from None
        kwargs[p.name] = v
        ctx.values[p.name] = v
    return kwargs


_FAST: dict[Any, Any] = {
    str: lambda v: type(v) is str,
    int: lambda v: type(v) is int,
    bool: lambda v: type(v) is bool,
}


def _is_optional(tp: Any) -> bool:
    return type(None) in typing.get_args(tp)


async def invoke(plan: Plan, kwargs: dict[str, Any], *prefix: Any) -> Any:
    """Call the handler with already-resolved kwargs. Sync functions run in a worker thread."""
    if plan.is_async:
        return await plan.fn(*prefix, **kwargs)
    if plan.is_asyncgen:
        return plan.fn(*prefix, **kwargs)
    return await asyncio.to_thread(plan.fn, *prefix, **kwargs)


async def call(plan: Plan, ctx: CallContext, *prefix: Any) -> Any:
    """Resolve parameters, then invoke."""
    return await invoke(plan, await resolve(plan, ctx), *prefix)


async def _run_dependency(dep: Depends, ctx: CallContext) -> Any:
    if dep.cache and dep.fn in ctx.dep_cache:
        return ctx.dep_cache[dep.fn]
    plan = ctx.app.plan_for(dep.fn)
    value = await call(plan, ctx)
    if inspect.isasyncgen(value):
        raise ServerError("dependencies cannot be generators")
    if dep.cache:
        ctx.dep_cache[dep.fn] = value
    return value


__all__ = ["User", "Depends", "Plan", "Param", "CallContext", "build_plan", "resolve", "invoke", "call"]
