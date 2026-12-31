"""In-process client: drives the app through the real wire format with no sockets."""

from __future__ import annotations

import asyncio
import itertools
from collections import deque
from collections.abc import AsyncIterator
from typing import Any

from . import binary
from .protocol import decode, encode
from .remote import AttrDict, RemoteError, wrap


class _Proxy:
    def __init__(self, client: "TestClient", prefix: str) -> None:
        self._c, self._p = client, prefix

    def __getattr__(self, name: str) -> Any:
        if name == "next_event":
            return lambda timeout=1.0, **_: self._c.next_event(self._p, timeout=timeout)

        async def call(**params: Any) -> Any:
            return await self._c.call(f"{self._p}.{name}", **params)

        return call


class TestClient:
    __test__ = False  # not a pytest class

    def __init__(self, app: Any, user: Any = None, **conn_kw: Any) -> None:
        self.app, self._user = app, user
        self._conn_kw = conn_kw
        self._ids = itertools.count(1)
        self._pending: dict[Any, asyncio.Future[Any]] = {}
        self._chunks: dict[Any, list[Any]] = {}
        self._events: deque[AttrDict] = deque()
        self._new = asyncio.Event()
        self.raw: deque[Any] = deque()
        self.hello: AttrDict | None = None
        self._streams: dict[int, asyncio.Queue[Any]] = {}  # downloads: call id -> bytes / None (done) / error
        self._acked: dict[int, int] = {}  # uploads: call id -> bytes the server says it consumed
        self._ack_event = asyncio.Event()

    async def __aenter__(self) -> "TestClient":
        self.conn = self.app.new_conn(**self._conn_kw)
        if self._user is not None:
            self.conn.set_user(self._user)
        await self.app.connect(self.conn)
        self._pump_task = asyncio.create_task(self._pump())
        for _ in range(100):  # let the pump see sys.hello so `hello` is usable straight away
            if self.hello is not None:
                break
            await asyncio.sleep(0)
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.app.disconnect(self.conn)
        self._pump_task.cancel()

    async def _pump(self) -> None:
        while True:
            raw = await self.conn.queue.get()
            if not raw:
                continue
            if isinstance(raw, binary.BinaryFrame):
                cid, _flags, payload = binary.parse(raw)
                q = self._streams.get(cid)
                if q is not None:
                    q.put_nowait(payload)
                continue
            frame = decode(raw)
            if isinstance(frame, dict) and "ack" in frame:
                self._acked[frame["ack"]] = frame["n"]
                self._ack_event.set()
                continue
            if isinstance(frame, dict) and frame.get("id") in self._streams:
                q = self._streams[frame["id"]]
                if frame.get("done"):
                    q.put_nowait(None)
                elif "error" in frame:
                    q.put_nowait(RemoteError(frame["error"]))
                continue
            if not isinstance(frame, dict):
                self.raw.append(frame)
            elif "event" in frame:
                if frame["event"] == "sys.hello":
                    self.hello = AttrDict(frame["data"])
                    continue
                self._events.append(AttrDict(frame))
                self._new.set()
            elif frame.get("id") is None and "error" in frame:
                self.raw.append(frame)
            elif "id" in frame and "chunk" in frame:
                self._chunks.setdefault(frame["id"], []).append(frame["chunk"])
            elif "id" in frame and frame.get("done"):
                fut = self._pending.pop(frame["id"], None)
                if fut and not fut.done():
                    fut.set_result(self._chunks.pop(frame["id"], []))
            elif "id" in frame and ("result" in frame or "error" in frame):
                fut = self._pending.pop(frame["id"], None)
                if fut and not fut.done():
                    fut.set_result(frame)
            else:
                self.raw.append(frame)

    async def call(self, method: str, *, _key: str | None = None, _timeout: float = 5.0, **params: Any) -> Any:
        cid = next(self._ids)
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[cid] = fut
        frame: dict[str, Any] = {"id": cid, "method": method, "params": params}
        if _key:
            frame["key"] = _key
        await self.app.receive(self.conn, encode(frame))
        out = await asyncio.wait_for(fut, _timeout)
        if isinstance(out, list):  # stream
            return wrap(out)
        if "error" in out:
            raise RemoteError(out["error"])
        return wrap(out["result"])

    async def upload(
        self, method: str, data: Any, *, chunk: int | None = None, _timeout: float = 10.0, **params: Any
    ) -> Any:
        """Call ``method`` and stream ``data`` (bytes, or an (async) iterable of bytes) to it as binary frames,
        honouring the server's flow-control window. Returns the call's result."""
        cid = next(self._ids)
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[cid] = fut
        await self.app.receive(self.conn, encode({"id": cid, "method": method, "params": params}))
        hello = (self.hello or {}).get("binary") or {}
        window = hello.get("window", 1 << 20)
        size = chunk or hello.get("chunk", 60 * 1024)
        sent = 0
        async for piece in binary.pieces(data, size):
            while sent > 0 and sent - self._acked.get(cid, 0) + len(piece) > window and not fut.done():
                self._ack_event.clear()
                await asyncio.wait_for(self._ack_event.wait(), _timeout)
            if fut.done():
                break  # the server already answered (usually an error): stop sending
            self.app.feed_binary(self.conn, binary.frame(cid, piece))
            sent += len(piece)
            await asyncio.sleep(0)
        if not fut.done():
            self.app.feed_binary(self.conn, binary.frame(cid, b"", binary.FIN))
        out = await asyncio.wait_for(fut, _timeout)
        if "error" in out:
            raise RemoteError(out["error"])
        return wrap(out["result"])

    async def download(
        self, method: str, *, window: int | None = None, _timeout: float = 5.0, **params: Any
    ) -> AsyncIterator[bytes]:
        """Call a method that streams bytes and yield them as they arrive. With ``window`` the client acks as it
        consumes, so the server never has more than ``window`` bytes in flight."""
        cid = next(self._ids)
        q: asyncio.Queue[Any] = asyncio.Queue()
        self._streams[cid] = q
        frame: dict[str, Any] = {"id": cid, "method": method, "params": params}
        if window:
            frame["window"] = window
        try:
            await self.app.receive(self.conn, encode(frame))
            consumed = acked = 0
            while True:
                item = await asyncio.wait_for(q.get(), _timeout)
                if item is None:
                    return
                if isinstance(item, RemoteError):
                    raise item
                consumed += len(item)
                yield item
                if window and consumed - acked >= max(window // 4, 1):
                    acked = consumed
                    await self.app.receive(self.conn, encode({"ack": cid, "n": consumed}))
        finally:
            self._streams.pop(cid, None)

    async def batch(self, *calls: tuple[str, dict[str, Any]], _timeout: float = 5.0) -> list[Any]:
        """Send one batch frame. Returns results in call order; errors are returned, not raised."""
        loop = asyncio.get_running_loop()
        frames, futs = [], []
        for method, params in calls:
            cid = next(self._ids)
            fut: asyncio.Future[Any] = loop.create_future()
            self._pending[cid] = fut
            futs.append(fut)
            frames.append({"id": cid, "method": method, "params": params})
        await self.app.receive(self.conn, encode(frames))
        out = []
        for fut in futs:
            r = await asyncio.wait_for(fut, _timeout)
            out.append(RemoteError(r["error"]) if "error" in r else wrap(r["result"]))
        return out

    async def notify(self, method: str, **params: Any) -> None:
        await self.app.receive(self.conn, encode({"method": method, "params": params}))

    async def send_raw(self, data: bytes | str) -> None:
        await self.app.receive(self.conn, data)

    async def next_frame(self, timeout: float = 1.0) -> Any:
        """Pop the next frame that is not a reply/event (e.g. an error with ``id: null``)."""
        end = asyncio.get_running_loop().time() + timeout
        while not self.raw:
            if asyncio.get_running_loop().time() > end:
                raise TimeoutError
            await asyncio.sleep(0.005)
        return self.raw.popleft()

    async def next_event(self, prefix: str | None = None, *, timeout: float = 1.0) -> AttrDict:
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while True:
            for i, ev in enumerate(self._events):
                if prefix is None or ev["event"].startswith(prefix + ".") or ev["event"] == prefix:
                    del self._events[i]
                    return ev
            self._new.clear()
            left = end - loop.time()
            if left <= 0:
                raise TimeoutError(f"no event matching {prefix!r}")
            try:
                await asyncio.wait_for(self._new.wait(), left)
            except TimeoutError:
                raise TimeoutError(f"no event matching {prefix!r}") from None

    def no_event(self, prefix: str | None = None) -> bool:
        return not any(prefix is None or e["event"].startswith(prefix + ".") for e in self._events)

    def __getattr__(self, name: str) -> _Proxy:
        if name.startswith("_"):
            raise AttributeError(name)
        return _Proxy(self, name)
