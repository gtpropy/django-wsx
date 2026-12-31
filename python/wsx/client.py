"""Async Python client: calls, events, auto-reconnect with resume.

    import wsx

    async with wsx.connect("wss://chat.example.com/ws", token=jwt) as ws:
        room = await ws.rooms.create(name="general")             # attribute proxy == ws.call("rooms.create", ...)
        sub = await ws.watch("messages", room=room.id)           # subscribes; returns an async event stream
        await ws.messages.create(room=room.id, text="hello")
        async for ev in sub:
            print(ev.event, ev.data)

If the connection drops it reconnects (exponential backoff), re-authenticates, re-subscribes, and asks the
server to replay events missed since the last sequence number it saw. Calls in flight when the connection
dropped fail with ``ConnectionError``: re-send them (use ``_key=`` to make that safe for idempotent methods).
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import ssl as _ssl
import threading
from collections.abc import AsyncIterator
from typing import Any

import msgspec

from . import binary
from .remote import AttrDict, RemoteError, wrap

__all__ = ["Client", "LiveQuery", "connect", "RemoteError"]

_tls = threading.local()  # msgspec codecs keep internal buffers: one set per thread


def _c() -> Any:
    try:
        return _tls.c
    except AttributeError:
        _tls.c = (msgspec.json.Encoder(), msgspec.json.Decoder(), msgspec.msgpack.Encoder(), msgspec.msgpack.Decoder())
        return _tls.c


def _text(obj: Any) -> str:
    """JSON as a *text* frame: bytes would go out as a binary frame, which the server refuses."""
    return _c()[0].encode(obj).decode()



class EventStream:
    """Async iterator over events, optionally filtered by event-name prefix and/or topic."""

    def __init__(self, client: "Client", prefix: str | None, topic: str | None) -> None:
        self._client, self.prefix, self.topic = client, prefix, topic
        self._q: asyncio.Queue[AttrDict | None] = asyncio.Queue()

    def _offer(self, ev: dict[str, Any]) -> None:
        if self.prefix is not None and not (ev["event"] == self.prefix or ev["event"].startswith(self.prefix + ".")):
            return
        if self.topic is not None and ev.get("topic") != self.topic:
            return
        self._q.put_nowait(wrap(ev))

    def __aiter__(self) -> "EventStream":
        return self

    async def __anext__(self) -> AttrDict:
        ev = await self._q.get()
        if ev is None:
            raise StopAsyncIteration
        return ev

    async def next(self, timeout: float | None = None) -> AttrDict:
        return await asyncio.wait_for(self.__anext__(), timeout)

    def _retopic(self, topic: str) -> None:
        """Narrow to one topic, dropping already-queued events that belong elsewhere."""
        self.topic = topic
        kept: list[AttrDict | None] = []
        while not self._q.empty():
            ev = self._q.get_nowait()
            if ev is None or ev.get("topic") == topic:
                kept.append(ev)
        for ev in kept:
            self._q.put_nowait(ev)

    def close(self) -> None:
        self._client._streams.discard(self)
        self._q.put_nowait(None)


class LiveQuery:
    """A server-side query kept up to date on the client: ``items`` always mirrors the query result.

        lq = await ws.query("rooms", filter={"private": False}, limit=20)
        lq.items                       # current rows, in query order
        async for _ in lq.changes():   # wakes after each applied diff
            render(lq.items)
    """

    def __init__(self, client: "Client", resource: str, params: dict[str, Any]) -> None:
        self._client, self.resource, self.params = client, resource, params
        self.qid = ""
        self.topic = ""
        self._map: dict[Any, AttrDict] = {}
        self._order: list[Any] = []
        self._changes: asyncio.Queue[str] = asyncio.Queue()
        self._stream: EventStream | None = None
        self._task: asyncio.Task[None] | None = None
        self.closed_error: AttrDict | None = None

    @property
    def items(self) -> list[AttrDict]:
        return [self._map[pk] for pk in self._order if pk in self._map]

    async def _start(self) -> None:
        stream = self._client.events()  # open before the call so no diff can slip past
        try:
            res = await self._client.call(f"{self.resource}.query", **self.params)
        except BaseException:
            stream.close()
            raise
        self.qid, self.topic = res["query"], res["topic"]
        self._order = list(res["order"])
        self._map = dict(zip(self._order, res["items"], strict=True))
        stream._retopic(self.topic)
        if self._stream is not None:
            self._stream.close()
        self._stream = stream
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._pump())
        self._changes.put_nowait("snapshot")

    async def _pump(self) -> None:
        while True:
            stream = self._stream
            if stream is None:
                return
            try:
                ev = await stream.__anext__()
            except StopAsyncIteration:
                if self._stream is not stream and not self._client._closed:
                    continue  # a resync replaced the stream: carry on with the new one
                return
            if ev.event.endswith(".closed"):
                self.closed_error = ev.data.error
                self._changes.put_nowait("closed")
                return
            d = ev.data
            for pk in d.removed:
                self._map.pop(pk, None)
            for u in [*d.updated, *d.added]:
                self._map[u.pk] = u.item
            self._order = list(d.order)
            self._changes.put_nowait("diff")

    async def changes(self) -> AsyncIterator[str]:
        """Yield ``"snapshot"``, ``"diff"`` or ``"closed"`` each time ``items`` changes."""
        while True:
            kind = await self._changes.get()
            yield kind
            if kind == "closed":
                return

    async def next_change(self, timeout: float | None = None) -> str:
        return await asyncio.wait_for(self._changes.get(), timeout)

    async def close(self) -> None:
        self._client._live.discard(self)
        if self._task:
            self._task.cancel()
        if self._stream:
            self._stream.close()
        with contextlib.suppress(Exception):
            await self._client.call(f"{self.resource}.unquery", query=self.qid)


class _Proxy:
    def __init__(self, client: "Client", prefix: str) -> None:
        self._c, self._p = client, prefix

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)

        async def call(**params: Any) -> Any:
            return await self._c.call(f"{self._p}.{name}", **params)

        return call


class Client:
    def __init__(
        self,
        url: str,
        *,
        token: str | None = None,
        origin: str | None = None,
        headers: dict[str, str] | None = None,
        reconnect: bool = True,
        max_backoff: float = 10.0,
        call_timeout: float = 15.0,
        ssl: _ssl.SSLContext | None = None,
        codec: str = "json",
    ) -> None:
        if codec not in ("json", "msgpack"):
            raise ValueError("codec must be 'json' or 'msgpack'")
        self.codec = codec
        self.url, self.token, self.origin = url, token, origin
        self.headers = headers or {}
        self.reconnect, self.max_backoff, self.call_timeout, self.ssl = reconnect, max_backoff, call_timeout, ssl
        self.hello: AttrDict | None = None
        self._ws: Any = None
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._streams: set[EventStream] = set()
        self._subs: dict[str, tuple[str, dict[str, Any]]] = {}  # topic -> the call that created it
        self._seq: dict[str, int] = {}
        self._reader: asyncio.Task[None] | None = None
        self._ready = asyncio.Event()
        self._closed = False
        self.reconnects = 0
        self._restoring: asyncio.Task[None] | None = None
        self._live: set[LiveQuery] = set()
        self._downloads: dict[int, asyncio.Queue[Any]] = {}  # call id -> bytes | None (done) | Exception
        self._upload_acks: dict[int, int] = {}  # call id -> bytes the server has consumed
        self._upload_event = asyncio.Event()

    # ---------------------------------------------------------------- lifecycle
    async def __aenter__(self) -> "Client":
        await self.open()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def open(self) -> None:
        await self._dial()
        self._reader = asyncio.create_task(self._run())

    async def close(self) -> None:
        self._closed = True
        self._ready.clear()
        if self._reader is not None:
            self._reader.cancel()
            with contextlib.suppress(BaseException):
                await self._reader
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
        self._fail_pending(ConnectionError("client closed"))
        for s in list(self._streams):
            s.close()

    async def _dial(self) -> None:
        from websockets.asyncio.client import connect as ws_connect

        kw: dict[str, Any] = {"max_size": None, "additional_headers": self.headers or None}
        if self.codec == "msgpack":
            kw["subprotocols"] = ["wsx.msgpack"]
        if self.origin:
            kw["origin"] = self.origin
        if self.ssl is not None:
            kw["ssl"] = self.ssl
        self._ws = await ws_connect(self.url, **kw)
        first = self._unpack(await self._ws.recv())
        self.hello = wrap(first.get("data", {})) if first.get("event") == "sys.hello" else None
        if self.token:
            # not routed through the reader yet: do the request/reply by hand
            await self._ws.send(self._pack({"id": 0, "method": "sys.auth", "params": {"token": self.token}}))
            while True:
                f = self._unpack(await self._ws.recv())
                if f.get("id") == 0:
                    if "error" in f:
                        raise RemoteError(f["error"])
                    break
        self._ready.set()

    # --------------------------------------------------------------------- io
    def _pack(self, obj: Any) -> str | bytes:
        return _c()[2].encode(obj) if self.codec == "msgpack" else _text(obj)

    def _unpack(self, raw: str | bytes) -> Any:
        return _c()[3].decode(raw) if self.codec == "msgpack" else _c()[1].decode(raw)

    async def _run(self) -> None:
        backoff = 0.2
        while not self._closed:
            try:
                async for raw in self._ws:
                    if isinstance(raw, bytes) and raw[:1] == b"\xc1":
                        self._on_binary(raw)
                    else:
                        self._on_frame(self._unpack(raw))
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            if self._closed or not self.reconnect:
                break
            self._ready.clear()
            self._fail_pending(ConnectionError("connection lost"))
            if not await self._redial(backoff):
                break
        self._ready.clear()
        self._fail_pending(ConnectionError("connection closed"))
        for s in list(self._streams):
            s.close()

    async def _redial(self, backoff: float) -> bool:
        """Reconnect with exponential backoff; on success start restoring subscriptions in the background."""
        while not self._closed:
            try:
                await asyncio.sleep(backoff)
                await self._dial()
            except asyncio.CancelledError:
                raise
            except Exception:
                backoff = min(backoff * 2, self.max_backoff)
                continue
            self.reconnects += 1
            self._restoring = asyncio.create_task(self._restore())  # needs the read loop running for replies
            return True
        return False

    async def _restore(self) -> None:
        """After a reconnect: join the same topics again, then replay what was missed."""
        try:
            for method, params in list(self._subs.values()):
                await self._call_raw(method, params)
            if self._seq:
                topics = {t: s for t, s in self._seq.items() if t in self._subs}
                if topics:
                    await self._call_raw("sys.resume", {"topics": topics})
            for lq in list(self._live):  # live queries have no replay: start them over from a fresh snapshot
                await lq._start()
        except Exception:
            pass

    def _on_binary(self, raw: bytes) -> None:
        try:
            cid, _flags, payload = binary.parse(raw)
        except Exception:
            return
        q = self._downloads.get(cid)
        if q is not None:
            q.put_nowait(payload)

    def _on_frame(self, f: Any) -> None:
        if not isinstance(f, dict):
            return
        if "ack" in f:
            self._upload_acks[f["ack"]] = f.get("n", 0)
            self._upload_event.set()
            return
        q = self._downloads.get(f.get("id"))
        if q is not None:  # the end (or failure) of a binary download
            if "error" in f:
                q.put_nowait(RemoteError(f["error"]))
            elif f.get("done") or "result" in f:
                q.put_nowait(None)
            return
        if "event" in f:
            seq, topic = f.get("seq", 0), f.get("topic")
            if seq and topic:
                self._seq[topic] = max(self._seq.get(topic, 0), seq)
            for s in tuple(self._streams):
                s._offer(f)
            return
        cid = f.get("id")
        fut = self._pending.get(cid)
        if fut is None or fut.done():
            return
        if "error" in f:
            fut.set_exception(RemoteError(f["error"]))
        elif f.get("done") or "result" in f:
            fut.set_result(f)
        elif "chunk" in f:
            fut.chunks.append(f["chunk"])  # type: ignore[attr-defined]

    def _fail_pending(self, exc: Exception) -> None:
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(exc)
        self._pending.clear()
        for q in self._downloads.values():
            q.put_nowait(exc)
        self._upload_event.set()  # senders re-check and find their call failed

    async def _call_raw(self, method: str, params: dict[str, Any], key: str | None = None) -> Any:
        cid = next(self._ids)
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        fut.chunks = []  # type: ignore[attr-defined]
        self._pending[cid] = fut
        frame: dict[str, Any] = {"id": cid, "method": method, "params": params}
        if key:
            frame["key"] = key
        try:
            await self._ws.send(self._pack(frame))
            f = await asyncio.wait_for(fut, self.call_timeout)
        finally:
            self._pending.pop(cid, None)
        if f.get("done"):
            return wrap(fut.chunks)  # type: ignore[attr-defined]
        return wrap(f["result"])

    # --------------------------------------------------------------------- API
    async def call(self, method: str, *, _key: str | None = None, **params: Any) -> Any:
        """Call a method and return its result. Raises ``RemoteError`` for server errors."""
        if not self._ready.is_set():
            await asyncio.wait_for(self._ready.wait(), self.call_timeout)
        return await self._call_raw(method, params, _key)

    async def upload(self, method: str, data: Any, *, chunk: int | None = None, _key: str | None = None, **params: Any) -> Any:
        """Call ``method`` and stream ``data`` to it as raw binary frames (no base64, no JSON).

        ``data`` is ``bytes``, a path, a binary file object, or a (sync/async) iterable of ``bytes``. The sender
        honours the server's flow-control window, so memory stays bounded however large the source is.
        """
        if not self._ready.is_set():
            await asyncio.wait_for(self._ready.wait(), self.call_timeout)
        hello = (self.hello or {}).get("binary") or {}
        window = int(hello.get("window", 1 << 20))
        size = min(chunk or int(hello.get("chunk", 60 * 1024)), int(hello.get("chunk", 60 * 1024)))
        cid = next(self._ids)
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        fut.chunks = []  # type: ignore[attr-defined]
        self._pending[cid] = fut
        frame: dict[str, Any] = {"id": cid, "method": method, "params": params}
        if _key:
            frame["key"] = _key
        try:
            await self._ws.send(self._pack(frame))
            sent = 0
            async for piece in binary.pieces(data, size):
                while sent > 0 and sent + len(piece) - self._upload_acks.get(cid, 0) > window and not fut.done():
                    self._upload_event.clear()
                    await asyncio.wait_for(self._upload_event.wait(), self.call_timeout)
                if fut.done():
                    break  # answered early (normally an error such as payload_too_large): stop sending
                await self._ws.send(binary.frame(cid, piece))
                sent += len(piece)
            if not fut.done():
                await self._ws.send(binary.frame(cid, b"", binary.FIN))
            f = await asyncio.wait_for(fut, self.call_timeout)
        finally:
            self._pending.pop(cid, None)
            self._upload_acks.pop(cid, None)
        return wrap(f["result"]) if "result" in f else wrap(fut.chunks)  # type: ignore[attr-defined]

    async def download(self, method: str, *, window: int | None = None, **params: Any) -> AsyncIterator[bytes]:
        """Call a method that streams bytes and yield them as they arrive (raises ``RemoteError`` on failure).

        The client acknowledges what it has consumed, so the server never has more than ``window`` bytes in
        flight (default: the server's advertised window); abandoning the iterator cancels the call.
        """
        if not self._ready.is_set():
            await asyncio.wait_for(self._ready.wait(), self.call_timeout)
        hello = (self.hello or {}).get("binary") or {}
        window = window if window is not None else int(hello.get("window", 1 << 20))
        cid = next(self._ids)
        q: asyncio.Queue[Any] = asyncio.Queue()
        self._downloads[cid] = q
        finished = False
        try:
            await self._ws.send(self._pack({"id": cid, "method": method, "params": params, "window": window}))
            consumed = acked = 0
            while True:
                item = await asyncio.wait_for(q.get(), self.call_timeout)
                if item is None:
                    finished = True
                    return
                if isinstance(item, Exception):
                    finished = True
                    raise item
                consumed += len(item)
                yield item
                if window and consumed - acked >= max(window // 4, 1):
                    acked = consumed
                    await self._ws.send(self._pack({"ack": cid, "n": consumed}))
        finally:
            self._downloads.pop(cid, None)
            if not finished and self._ready.is_set():
                with contextlib.suppress(Exception):
                    await self._ws.send(self._pack({"cancel": cid}))

    async def download_to(self, path: Any, method: str, **params: Any) -> int:
        """Stream a download into a file (written in a thread); returns the byte count."""
        loop = asyncio.get_running_loop()
        f = await loop.run_in_executor(None, open, path, "wb")
        total = 0
        try:
            async for chunk in self.download(method, **params):
                total += len(chunk)
                await loop.run_in_executor(None, f.write, chunk)
        finally:
            await loop.run_in_executor(None, f.close)
        return total

    async def notify(self, method: str, **params: Any) -> None:
        await self._ready.wait()
        await self._ws.send(self._pack({"method": method, "params": params}))

    def events(self, prefix: str | None = None, *, topic: str | None = None) -> EventStream:
        s = EventStream(self, prefix, topic)
        self._streams.add(s)
        return s

    async def watch(self, resource: str, **params: Any) -> EventStream:
        """Subscribe to a live resource (``<resource>.watch``) and return its event stream."""
        method = f"{resource}.watch"
        stream = self.events()  # open before the reply so no event can slip past
        try:
            res = await self.call(method, **params)
        except BaseException:
            stream.close()
            raise
        topic = res["topic"]
        self._subs[topic] = (method, params)
        self._seq.setdefault(topic, res.get("seq", 0))
        stream._retopic(topic)
        return stream

    async def query(self, resource: str, **params: Any) -> LiveQuery:
        """Open a live query over ``resource`` (see ``LiveQuery``)."""
        lq = LiveQuery(self, resource, params)
        await lq._start()
        self._live.add(lq)
        return lq

    async def subscribe(self, topic: str) -> EventStream:
        """Join a declared channel (``sys.subscribe``)."""
        stream = self.events(topic=topic)
        try:
            res = await self.call("sys.subscribe", topic=topic)
        except BaseException:
            stream.close()
            raise
        self._subs[topic] = ("sys.subscribe", {"topic": topic})
        self._seq.setdefault(topic, res.get("seq", 0))
        return stream

    def __getattr__(self, name: str) -> _Proxy:
        if name.startswith("_"):
            raise AttributeError(name)
        return _Proxy(self, name)


@contextlib.asynccontextmanager
async def connect(url: str, **kw: Any) -> AsyncIterator[Client]:
    client = Client(url, **kw)
    await client.open()
    try:
        yield client
    finally:
        await client.close()
