"""The application object: route table, dispatcher, system methods."""

from __future__ import annotations

import asyncio
import inspect
import itertools
import logging
import re
import secrets
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

from . import binary, inject, permissions
from . import db as db_mod
from .authentication import AuthBackend
from .binary import Binary, Credit, Upload
from .conn import Conn
from .errors import (
    APIError,
    Forbidden,
    Invalid,
    InvalidRequest,
    MethodNotFound,
    NotFound,
    PayloadTooLarge,
    RateLimited,
    ServerError,
    Unauthenticated,
    ValidationFailed,
)
from .protocol import JSON_RPC, Ack, Call, Cancel, Protocol, Raw, Response
from .pubsub import PubSub
from .request import Request
from .route import Route
from .throttling import Rate, RateLimiter, as_rate

log = logging.getLogger("wsx")

_MISSING: Any = object()
_notif = itertools.count(1)


@dataclass(slots=True)
class ChannelRule:
    pattern: str
    regex: re.Pattern[str]
    subscribe: Any

    def match(self, topic: str) -> dict[str, str] | None:
        m = self.regex.match(topic)
        return m.groupdict() if m else None


def _compile_pattern(pattern: str) -> re.Pattern[str]:
    out, last = [], 0
    for m in re.finditer(r"\{(\w+)\}", pattern):
        out.append(re.escape(pattern[last : m.start()]))
        out.append(f"(?P<{m.group(1)}>[^:]+)")
        last = m.end()
    out.append(re.escape(pattern[last:]))
    return re.compile("^" + "".join(out) + "$")


def binary_shape(fn: Callable[..., Any]) -> tuple[Upload | None, bool]:
    """``(upload template, streams bytes out)`` read from a handler's signature, without resolving models."""
    import typing
    from collections.abc import AsyncGenerator, AsyncIterator

    try:
        hints = typing.get_type_hints(fn)
    except Exception:  # forward references to names that do not exist yet: fall back to the raw annotations
        hints = dict(getattr(fn, "__annotations__", {}))
    template: Upload | None = None
    for name, p in inspect.signature(fn).parameters.items():
        tp = hints.get(name)
        if (isinstance(tp, type) and issubclass(tp, Upload)) or (isinstance(tp, str) and tp.split("[")[0].endswith("Upload")):
            template = p.default if isinstance(p.default, Upload) else Upload()
    ret = hints.get("return")
    downloads = typing.get_origin(ret) in (AsyncIterator, AsyncGenerator) and typing.get_args(ret)[:1] in ((bytes,), (bytearray,), (memoryview,))
    return template, bool(downloads)


class Group:
    """``app.group("chat", auth=True, rate="60/min")``; ``@group.on("say")`` -> ``chat.say``."""

    def __init__(self, app: "WSX", prefix: str, **defaults: Any) -> None:
        self.app, self.prefix, self.defaults = app, prefix, defaults

    def on(self, name: Any = None, **kw: Any) -> Callable[..., Any]:
        merged = {**self.defaults, **kw}

        def deco(fn: Callable[..., Any]) -> Callable[..., Any]:
            n = name if isinstance(name, str) else fn.__name__
            self.app.on(f"{self.prefix}.{n}", **merged)(fn)
            return fn

        if callable(name):
            fn, name = name, None
            return deco(fn)
        return deco


class WSX:
    def __init__(
        self,
        *,
        db: Any = None,
        auth: Iterable[AuthBackend] = (),
        origins: Iterable[str] | None = None,
        require_origin: bool = False,
        max_frame: int = 64 * 1024,
        secret: str | bytes | None = None,
        inflight: int = 64,
        auth_timeout: float = 20.0,
        max_auth_attempts: int = 3,
        pubsub: PubSub | None = None,
        conn_rate: Rate | str | None = Rate("100/sec", key="conn"),
        queue_size: int = 1024,
        idempotency_ttl: float = 300.0,
        max_result: int = 512 * 1024,
        protocol: Protocol | None = None,
        path: str | None = None,
        binary_window: int = 1024 * 1024,
        binary_chunk: int = 64 * 1024,
        binary_stall: float = 30.0,
    ) -> None:
        if path is not None and (not path.startswith("/") or "?" in path or "#" in path):
            raise ValueError("path must start with '/' and contain no query, e.g. WSX(path='/ws/')")
        self.path = path  # None: upgrades are accepted on any URL
        # binary streams: unacknowledged bytes allowed in flight, size of the frames we send, ack patience
        self.binary_window, self.binary_chunk, self.binary_stall = binary_window, binary_chunk, binary_stall
        self.protocol = protocol or JSON_RPC
        self.backend = db
        if db is not None:
            db_mod.use(db)
        self.auth_backends = list(auth)
        if origins is None and any(getattr(b, "requires_origin_check", False) for b in self.auth_backends):
            raise ValueError(
                "cookie/session authentication needs WSX(origins=[...]): without an Origin allowlist any "
                "website could open a WebSocket as your logged-in users"
            )
        self.origins = set(origins) if origins is not None else None
        self.require_origin = require_origin
        self.max_frame = max_frame
        if secret is None:
            secret = secrets.token_bytes(32)
            self.ephemeral_secret = True
        else:
            self.ephemeral_secret = False
        self.secret = secret.encode() if isinstance(secret, str) else secret
        self.cursors = db_mod.CursorSigner(self.secret)
        self.inflight = inflight
        self.auth_timeout = auth_timeout
        self.max_auth_attempts = max_auth_attempts
        self.pubsub = pubsub or PubSub(protocol=self.protocol)
        self.conn_rate = as_rate(conn_rate)
        self.queue_size = queue_size
        self.idempotency_ttl = idempotency_ttl
        self.max_result = max_result
        self.limiter = RateLimiter()
        self.routes: dict[str, Route] = {}
        self.channels: list[ChannelRule] = []
        self.resources: dict[str, type] = {}
        self.resources_by_model: dict[type, type] = {}
        self._compiled: dict[type, Any] = {}
        self.schema_defs: dict[str, Any] = {}
        self.title = "wsx app"
        self._live_queries: Any = None
        self.playground = False  # dev only: the reference gateway serves /_wsx/ when True
        self.version = "0"
        self._plans: dict[Callable[..., Any], inject.Plan] = {}
        self._idem: OrderedDict[tuple[Any, ...], tuple[float, "asyncio.Future[Any]"]] = OrderedDict()
        self._on_connect: list[Callable[[Conn], Any]] = []
        self._on_disconnect: list[Callable[[Conn], Any]] = []
        self._on_error: list[Callable[[BaseException, Request], Any]] = []

    # ------------------------------------------------------------------ setup
    def _is_model(self, tp: Any) -> bool:
        return self.backend is not None and self.backend.is_model(tp)

    def plan_for(self, fn: Callable[..., Any], *, skip_self: bool = False, localns: dict[str, Any] | None = None) -> inject.Plan:
        plan = self._plans.get(fn)
        if plan is None:
            plan = inject.build_plan(fn, localns=localns, skip_self=skip_self, is_model=self._is_model)
            self._plans[fn] = plan
        return plan

    def add_route(self, route: Route) -> Route:
        if route.method in self.routes or route.method.startswith("sys."):
            raise ValueError(f"duplicate or reserved method {route.method!r}")
        self.routes[route.method] = route
        return route

    def include(self, *items: Any) -> "WSX":
        from .resource import Resource
        from .routers import Router
        from .views import APIView
        from .viewsets import ViewSetMixin

        for item in items:
            if isinstance(item, type) and issubclass(item, Resource):
                for r in item.build(self):
                    self.add_route(r)
            elif isinstance(item, type) and issubclass(item, APIView):
                for r in item.build(self):
                    self.add_route(r)
            elif isinstance(item, Router):
                for r in item.build(self):
                    self.add_route(r)
            elif isinstance(item, type) and issubclass(item, ViewSetMixin):
                for r in item.build_routes(self, getattr(item, "basename", "") or item.__name__.removesuffix("ViewSet").lower()):
                    self.add_route(r)
            elif isinstance(item, Group):
                continue
            else:
                raise TypeError(f"cannot include {item!r}")
        return self

    def on(
        self,
        method: Any = None,
        *,
        auth: bool = True,
        perm: permissions.Permission | None = None,
        rate: Rate | str | None = None,
        lane: str | None = None,
        idempotent: bool = False,
        envelope: bool = True,
    ) -> Callable[..., Any]:
        """Register a plain function as a method. ``@app.on`` or ``@app.on("name", ...)``."""

        def deco(fn: Callable[..., Any]) -> Callable[..., Any]:
            name = method if isinstance(method, str) else fn.__name__
            plan_holder: list[inject.Plan] = []

            async def run(request: Request) -> Any:
                if not plan_holder:
                    plan_holder.append(self.plan_for(fn))
                plan = plan_holder[0]
                ctx = inject.CallContext(request, self)
                if perm is not None and perm.static:
                    await permissions.enforce(perm, request, ctx)
                kwargs = await inject.resolve(plan, ctx)
                if perm is not None and not perm.static:
                    await permissions.enforce(perm, request, ctx)
                return await inject.invoke(plan, kwargs)

            from .schema import plan_schema

            template, downloads = binary_shape(fn)
            meta: dict[str, Any] = {"perms": repr(perm) if perm is not None else "-", "kind": "function"}
            if template is not None or downloads:
                meta["binary"] = "both" if template is not None and downloads else "upload" if template is not None else "download"
            self.add_route(
                Route(name, run, auth=auth, rate=as_rate(rate), lane=lane or "", idempotent=idempotent,
                      envelope=envelope, source=fn, doc=inspect.getdoc(fn) or "",
                      schema=lambda: plan_schema(self, self.plan_for(fn)), upload=template, meta=meta)
            )
            return fn

        if callable(method):
            fn, method = method, None
            return deco(fn)
        return deco

    def group(self, prefix: str, **defaults: Any) -> Group:
        return Group(self, prefix, **defaults)

    def channel(self, pattern: str, *, subscribe: Any = True) -> None:
        """Declare a topic clients may join with ``sys.subscribe``.

        ``subscribe``: ``True`` (authenticated users), ``False`` (nobody), a
        ``Permission``, or ``callable(request, vars) -> bool``.
        """
        self.channels.append(ChannelRule(pattern, _compile_pattern(pattern), subscribe))

    def on_connect(self, fn: Callable[[Conn], Any]) -> Callable[[Conn], Any]:
        self._on_connect.append(fn)
        return fn

    def on_disconnect(self, fn: Callable[[Conn], Any]) -> Callable[[Conn], Any]:
        self._on_disconnect.append(fn)
        return fn

    def on_error(self, fn: Callable[[BaseException, Request], Any]) -> Callable[[BaseException, Request], Any]:
        """Called for unexpected exceptions (hook for Sentry etc.). Clients never see details."""
        self._on_error.append(fn)
        return fn

    # ---------------------------------------------------------------- publish
    async def publish(self, topic: str, event: str, data: Any) -> int:
        return await self.pubsub.publish(topic, event, data)

    # -------------------------------------------------------------- lifecycle
    def new_conn(self, *, scope: Any = None, ip: str | None = None) -> Conn:
        return Conn(self, scope=scope, ip=ip, queue_size=self.queue_size)

    def hello_data(self) -> dict[str, Any]:
        return {
            "v": 2,
            "auth": "required" if self.auth_backends else "none",
            "timeout": self.auth_timeout,
            "codecs": ["json"],
            "limits": {"frame": self.max_frame, "inflight": self.inflight},
            "binary": {"window": self.binary_window, "chunk": min(self.binary_chunk, max(self.max_frame - binary.HEADER.size, 1))},
        }

    async def connect(self, conn: Conn, *, hello: bool = True) -> None:
        for fn in self._on_connect:
            r = fn(conn)
            if inspect.isawaitable(r):
                await r
        for backend in self.auth_backends:  # cookie-style auth that needs no token frame
            from_scope = getattr(backend, "from_scope", None)
            if from_scope is not None and not conn.authenticated:
                found = await from_scope(conn.scope)
                if found is not None:
                    conn.set_user(*found)
        if hello:  # a gateway-fronted worker lets the gateway send sys.hello
            await conn.send("sys.hello", self.hello_data())

    async def disconnect(self, conn: Conn) -> None:
        conn.close()
        conn.gone = True
        for task in list(conn.inflight.values()):
            task.cancel()
        conn.uploads.clear()
        conn.downloads.clear()
        self.pubsub.drop(conn)
        if self._live_queries is not None:
            self._live_queries.drop_conn(conn)
        self.limiter.discard(f"c{conn.id}")
        for fn in self._on_disconnect:
            try:
                r = fn(conn)
                if inspect.isawaitable(r):
                    await r
            except Exception:
                log.exception("on_disconnect hook failed")

    # ---------------------------------------------------------------- receive
    async def receive(self, conn: Conn, data: bytes | str) -> None:
        self.feed(conn, data)

    def feed(self, conn: Conn, data: bytes | str) -> None:
        """Accept one client frame. Never awaits: handlers run as tasks (eagerly, where the loop allows)."""
        if len(data) > self.max_frame:
            conn.close(1009, "frame_too_large")
            return
        try:
            frames = self.protocol.parse(data)
        except APIError as e:
            conn.enqueue(self.protocol.error(None, e))
            return
        for f in frames:
            if isinstance(f, Cancel):
                task = conn.inflight.get(f.id)
                if task is not None:
                    task.cancel()
                continue
            if isinstance(f, Ack):
                credit = conn.downloads.get(f.id)
                if credit is not None:
                    credit.ack(f.n)
                continue
            if self.conn_rate is not None:
                retry = self.limiter.check(f"c{conn.id}", self.conn_rate)
                if retry is not None:
                    self._error(conn, f, RateLimited(retry_after=retry))
                    continue
            if len(conn.inflight) >= self.inflight:
                self._error(conn, f, RateLimited("Too many in-flight calls"))
                continue
            key: Any = f.id if f.id is not None else ("n", next(_notif))
            if key in conn.inflight:
                self._error(conn, f, InvalidRequest("duplicate in-flight id"))
                continue
            if not self._open_streams(conn, f):
                continue
            task = asyncio.create_task(self._handle(conn, f, key))
            if not task.done():  # under an eager task factory a short handler has already finished
                conn.inflight[key] = task

    def _open_streams(self, conn: Conn, call: Call) -> bool:
        """Register the byte stream(s) of a call *before* its handler runs, so frames that follow find them."""
        route = self.routes.get(call.method)
        if route is not None and route.upload is not None and (conn.authenticated or not route.auth):
            try:
                cid = binary.stream_id(call.id)
            except APIError as e:
                self._error(conn, call, e)
                return False
            if cid in conn.uploads:
                self._error(conn, call, InvalidRequest("duplicate in-flight id"))
                return False
            conn.uploads[cid] = route.upload._bind(lambda n, c=cid: conn.enqueue(self.protocol.ack(c, n)), self.binary_window)
        if call.window and isinstance(call.id, int) and not isinstance(call.id, bool) and 0 <= call.id <= binary.MAX_ID:
            window = min(max(call.window, 1), 16 * binary.MB)
            conn.downloads[call.id] = Credit(window, self.binary_stall)
        return True

    def feed_binary(self, conn: Conn, data: bytes) -> None:
        """Accept one binary stream frame from a client (never awaits)."""
        if len(data) > self.max_frame:
            conn.close(1009, "frame_too_large")
            return
        try:
            cid, flags, payload = binary.parse(data)
        except APIError:
            conn.close(1003, "bad_binary_frame")
            return
        up = conn.uploads.get(cid)
        if up is not None:  # late frames for a finished or cancelled call are simply dropped
            up.feed(payload, bool(flags & binary.FIN))

    def _error(self, conn: Conn, call: Call, err: APIError) -> None:
        if call.id is not None:
            conn.enqueue(self.protocol.error(call.id, err, call.trace))

    # --------------------------------------------------------------- dispatch
    async def _handle(self, conn: Conn, call: Call, key: Any) -> None:
        request = Request(self, conn, call.method, call.params, call.id, call.key, call.trace)
        request.upload = conn.uploads.get(call.id) if isinstance(call.id, int) else None
        try:
            if call.method.startswith("sys."):
                result: Any = await self._sys(conn, call)
                route = None
            else:
                route = self.routes.get(call.method)
                if route is None:
                    raise MethodNotFound(f"Unknown method '{call.method}'")
                if route.auth and not conn.authenticated:
                    raise Unauthenticated()
                if route.rate is not None:
                    self._check_rate(conn, route)
                lane = route.lane or call.method.split(".", 1)[0]
                async with conn.lanes.setdefault(lane, asyncio.Lock()):
                    result = await self._run_route(route, request)
            await self._reply(conn, call, route, result)
        except asyncio.CancelledError:
            raise
        except Invalid as e:
            self._error(conn, call, ValidationFailed({"non_field_errors": [str(e)]}))
        except APIError as e:
            self._error(conn, call, e)
        except Exception as exc:
            trace = call.trace or uuid.uuid4().hex[:12]
            log.exception("unhandled error in %s (trace %s)", call.method, trace)
            for fn in self._on_error:
                try:
                    r = fn(exc, request)
                    if inspect.isawaitable(r):
                        await r
                except Exception:
                    log.exception("on_error hook failed")
            if call.id is not None:
                conn.enqueue(self.protocol.error(call.id, ServerError(), trace))
        finally:
            conn.inflight.pop(key, None)
            if isinstance(call.id, int):
                conn.uploads.pop(call.id, None)
                conn.downloads.pop(call.id, None)
            conn.apply_pending_close()

    def _check_rate(self, conn: Conn, route: Route) -> None:
        assert route.rate is not None
        who = {
            "conn": f"c{conn.id}",
            "global": "*",
        }.get(route.rate.key)
        if who is None:
            pk = permissions.user_pk(conn.user)
            who = f"u{pk}" if pk is not None else f"c{conn.id}"
        retry = self.limiter.check(f"{route.method}|{who}", route.rate)
        if retry is not None:
            raise RateLimited(retry_after=retry)

    async def _run_route(self, route: Route, request: Request) -> Any:
        if not (route.idempotent and request.key):
            return await route.run(request)
        ik = (permissions.user_pk(request.user), route.method, request.key)
        now = time.monotonic()
        hit = self._idem.get(ik)
        if hit is not None and hit[0] > now:
            return await asyncio.shield(hit[1])
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._idem[ik] = (now + self.idempotency_ttl, fut)
        while len(self._idem) > 10_000:
            self._idem.popitem(last=False)
        try:
            result = await route.run(request)
        except BaseException as e:
            self._idem.pop(ik, None)
            if not fut.done():
                fut.set_exception(e if isinstance(e, Exception) else asyncio.CancelledError())
                fut.exception()  # mark retrieved
            raise
        if inspect.isasyncgen(result):
            self._idem.pop(ik, None)
        else:
            fut.set_result(result)
        return result

    async def _reply(self, conn: Conn, call: Call, route: Route | None, result: Any) -> None:
        if isinstance(result, Raw):
            conn.enqueue(result.encode())
            return
        if call.id is None:
            if inspect.isasyncgen(result):
                await result.aclose()
            return
        try:
            if inspect.isasyncgen(result):
                try:
                    async for chunk in result:
                        if isinstance(chunk, (bytes, bytearray, memoryview)):
                            if not await self._send_binary(conn, call, chunk):
                                return
                        else:
                            conn.enqueue(self.protocol.chunk(call.id, chunk))
                finally:
                    await result.aclose()
                conn.enqueue(self.protocol.done(call.id))
            elif isinstance(result, Binary):
                if await self._send_binary(conn, call, result.data):
                    conn.enqueue(self.protocol.done(call.id))
            elif isinstance(result, Response):
                conn.enqueue(self.protocol.result(call.id, result.data, result.meta))
            elif route is not None and not route.envelope:
                conn.enqueue(self._bounded(call, Raw(result).encode()))
            else:
                conn.enqueue(self._bounded(call, self.protocol.result(call.id, result)))
        except TypeError:
            raise ServerError() from None

    async def _send_binary(self, conn: Conn, call: Call, data: bytes | bytearray | memoryview) -> bool:
        """Send ``data`` as binary stream frames, honouring the client's window. ``False``: the client is gone."""
        cid = binary.stream_id(call.id)
        credit = conn.downloads.get(cid)
        view, size = memoryview(data), self.binary_chunk
        for off in range(0, len(view), size):
            piece = view[off : off + size]
            if credit is not None:
                await credit.reserve(len(piece))
            try:
                await conn.write_binary(binary.frame(cid, piece))
            except ConnectionError:
                return False
        return True

    def _bounded(self, call: Call, frame: bytes) -> bytes:
        """A result larger than ``max_result`` becomes an error: it could never cross the gateway link."""
        if len(frame) > self.max_result:
            return self.protocol.error(call.id, PayloadTooLarge(f"Result exceeds {self.max_result} bytes"), call.trace)
        return frame

    # ------------------------------------------------------------ sys methods
    async def _sys(self, conn: Conn, call: Call) -> Any:
        p = call.params
        if call.method == "sys.ping":
            return "pong"
        if call.method == "sys.auth":
            return await self._sys_auth(conn, p)
        if call.method == "sys.unsubscribe":
            topic = p.get("topic")
            if not isinstance(topic, str):
                raise ValidationFailed({"topic": ["This field is required."]})
            self.pubsub.unsubscribe(conn, topic)
            return {"topic": topic}
        if call.method == "sys.subscribe":
            return await self._sys_subscribe(conn, call)
        if call.method == "sys.resume":
            return self._sys_resume(conn, p)
        raise MethodNotFound(f"Unknown method '{call.method}'")

    async def _sys_auth(self, conn: Conn, p: dict[str, Any]) -> Any:
        if conn.authenticated:
            return {"authenticated": True}
        token = p.get("token")
        if not isinstance(token, str) or not token or len(token) > 8192:
            raise ValidationFailed({"token": ["A token string is required."]})
        conn.auth_attempts += 1
        for backend in self.auth_backends:
            res = await backend.authenticate(token, conn.scope)
            if res is not None:
                conn.set_user(*res)
                return {"authenticated": True}
        if conn.auth_attempts >= self.max_auth_attempts:
            conn.close_later(4401, "auth_failed")
        raise Unauthenticated("Invalid token")

    async def _sys_subscribe(self, conn: Conn, call: Call) -> Any:
        topic = call.params.get("topic")
        if not isinstance(topic, str) or not topic or len(topic) > 256:
            raise ValidationFailed({"topic": ["This field is required."]})
        for rule in self.channels:
            vars_ = rule.match(topic)
            if vars_ is None:
                continue
            allowed = rule.subscribe
            request = Request(self, conn, call.method, dict(vars_), call.id, call.key, call.trace)
            ctx = inject.CallContext(request, self)
            ctx.values.update(vars_)
            if allowed is True:
                ok = conn.authenticated
            elif allowed is False:
                ok = False
            elif isinstance(allowed, permissions.Permission):
                ok = await allowed.check(request, ctx)
            else:
                r = allowed(request, vars_)
                ok = await r if inspect.isawaitable(r) else bool(r)
            if not ok:
                raise Forbidden() if conn.authenticated else Unauthenticated()
            self.pubsub.subscribe(conn, topic)
            return {"topic": topic, "seq": await self.pubsub.seq(topic)}
        raise Forbidden("Unknown channel")

    def _sys_resume(self, conn: Conn, p: dict[str, Any]) -> Any:
        topics = p.get("topics")
        if not isinstance(topics, dict):
            raise ValidationFailed({"topics": ["Expected an object of topic -> last seq."]})
        gaps: list[str] = []
        for topic, after in topics.items():
            if topic not in conn.topics or not isinstance(after, int) or isinstance(after, bool):
                gaps.append(str(topic))
                continue
            frames = self.pubsub.replay(topic, after)
            if frames is None:
                gaps.append(topic)
                continue
            for fr in frames:
                conn.enqueue(fr)
        return {"gaps": gaps}

    # ------------------------------------------------------------ model access
    async def fetch_model(self, tp: type, name: str, ctx: inject.CallContext) -> Any:
        data = ctx.request.data
        key = name
        if name not in data and "pk" in data and ctx.resource is not None and getattr(ctx.resource, "model", None) is tp:
            key = "pk"
        pk = data.get(key, _MISSING)
        if pk is _MISSING or pk is None:
            raise ValidationFailed({name: ["This field is required."]})
        if isinstance(pk, bool) or not isinstance(pk, (int, str)):
            raise ValidationFailed({name: ["Expected an id."]})
        scope = None
        res = self.resources_by_model.get(tp)
        if res is not None:
            scope = res.scope_for(self, ctx, ctx.request.user)
        assert self.backend is not None
        obj = await self.backend.get(tp, pk, scope=scope)
        if obj is None:
            raise NotFound(f"{tp.__name__} not found")
        return obj

    @property
    def live_queries(self) -> Any:
        """The per-worker live-query manager (created on first use)."""
        if self._live_queries is None:
            from .livequery import LiveQueries

            self._live_queries = LiveQueries(self)
        return self._live_queries

    # ------------------------------------------------------------------ schema
    def schema(self) -> dict[str, Any]:
        """JSON description of every method, event and channel (feeds clients, docs, the playground)."""
        from .schema import build_schema

        return build_schema(self)

    def asyncapi(self) -> dict[str, Any]:
        from .schema import build_asyncapi

        return build_asyncapi(self)

    # ------------------------------------------------------------- integration
    def test_client(self, user: Any = None, **kw: Any) -> Any:
        from .testing import TestClient

        return TestClient(self, user=user, **kw)

    @property
    def asgi(self) -> Callable[..., Any]:
        from .asgi import make_asgi

        return make_asgi(self)

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        await self.asgi(scope, receive, send)
