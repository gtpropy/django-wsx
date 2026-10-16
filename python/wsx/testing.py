"""In-process client: drives the app through the real wire format with no sockets."""

from __future__ import annotations

import asyncio
import itertools
from collections import deque
from typing import Any

from .protocol import decode, encode


class RemoteError(Exception):
    def __init__(self, err: dict[str, Any]) -> None:
        super().__init__(f"{err.get('code')}: {err.get('message')}")
        self.code: str = err.get("code", "")
        self.status: int = err.get("status", 0)
        self.message: str = err.get("message", "")
        self.data: Any = err.get("data")
        self.retry_after: float | None = err.get("retry_after")


class AttrDict(dict):  # type: ignore[type-arg]
    """dict with attribute access, recursively. Keys win over dict methods (``r.items``)."""

    def __getattribute__(self, name: str) -> Any:
        if not name.startswith("_") and dict.__contains__(self, name):
            return wrap(dict.__getitem__(self, name))
        return super().__getattribute__(name)

    def __getitem__(self, key: Any) -> Any:
        return wrap(super().__getitem__(key))


def wrap(v: Any) -> Any:
    if isinstance(v, dict) and not isinstance(v, AttrDict):
        return AttrDict(v)
    if isinstance(v, list):
        return [wrap(i) for i in v]
    return v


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

    async def __aenter__(self) -> "TestClient":
        self.conn = self.app.new_conn(**self._conn_kw)
        if self._user is not None:
            self.conn.set_user(self._user)
        await self.app.connect(self.conn)
        self._pump_task = asyncio.create_task(self._pump())
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.app.disconnect(self.conn)
        self._pump_task.cancel()

    async def _pump(self) -> None:
        while True:
            raw = await self.conn.queue.get()
            if not raw:
                continue
            frame = decode(raw)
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
