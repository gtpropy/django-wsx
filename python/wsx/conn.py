"""A client connection: identity, state, bounded outbound queue."""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import Mapping
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .app import WSX

_ids = itertools.count(1)


class Conn:
    """One WebSocket client.

    ``enqueue`` never blocks: if the outbound queue is full the client is too
    slow and is disconnected instead of buffering without bound.
    """

    def __init__(
        self,
        app: "WSX",
        *,
        scope: Mapping[str, Any] | None = None,
        ip: str | None = None,
        queue_size: int = 1024,
    ) -> None:
        self.app = app
        self.id = next(_ids)
        self.scope = scope or {}
        self.ip = ip
        self.user: Any = None
        self.auth: Any = None
        self.authenticated = False
        self.auth_attempts = 0
        self.state = SimpleNamespace()
        self.topics: set[str] = set()
        self.queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=queue_size)
        self.closed = asyncio.Event()
        self.gone = False  # peer disconnected: nothing more can be delivered
        self.close_code = 1000
        self.close_reason = ""
        self._pending_close: tuple[int, str] | None = None
        self.on_authenticated: Any = None
        self.sink: Any = None  # worker mode: frames go straight to the gateway link, no queue, no pump task
        self.on_close: Any = None
        self.inflight: dict[Any, asyncio.Task[Any]] = {}
        self.uploads: dict[int, Any] = {}  # call id -> Upload receiving this call's bytes
        self.downloads: dict[int, Any] = {}  # call id -> Credit (flow control of a download)
        self.sink_binary: Any = None
        self.drain: Any = None  # worker mode: awaitable that resolves when the gateway link has room
        self.lanes: dict[str, asyncio.Lock] = {}

    def set_user(self, user: Any, auth: Any = None) -> None:
        self.user = user
        self.auth = auth
        self.authenticated = True
        if self.on_authenticated is not None:
            self.on_authenticated()

    def enqueue(self, frame: bytes) -> bool:
        # After close() frames are still accepted so a final error reaches the client;
        # the gateway flushes the queue before sending the close frame.
        if self.gone:
            return False
        if self.sink is not None:
            self.sink(frame)
            return True
        try:
            self.queue.put_nowait(frame)
            return True
        except asyncio.QueueFull:
            self.close(1008, "slow_consumer")
            return False

    async def write_binary(self, frame: bytes) -> None:
        """Send one binary stream frame, waiting while the client (or the gateway link) is behind."""
        if self.gone or self.closed.is_set():
            raise ConnectionError("connection closed")
        if self.sink_binary is not None:
            self.sink_binary(frame)
            if self.drain is not None:
                await self.drain()
            return
        put = asyncio.ensure_future(self.queue.put(frame))
        closed = asyncio.ensure_future(self.closed.wait())
        try:
            await asyncio.wait({put, closed}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            closed.cancel()
            if not put.done():
                put.cancel()
        if not put.done() or put.cancelled():
            raise ConnectionError("connection closed")

    def close(self, code: int = 1000, reason: str = "") -> None:
        if not self.closed.is_set():
            self.close_code, self.close_reason = code, reason
            self.closed.set()
            if self.on_close is not None:
                self.on_close(self)
            else:
                try:
                    self.queue.put_nowait(b"")  # wake writers; an empty frame is never a real frame
                except asyncio.QueueFull:
                    pass

    def close_later(self, code: int, reason: str = "") -> None:
        """Close once the current call has sent its reply (so a final error is delivered)."""
        self._pending_close = (code, reason)

    def apply_pending_close(self) -> None:
        if self._pending_close is not None:
            code, reason = self._pending_close
            self._pending_close = None
            self.close(code, reason)

    # ---- helpers for handlers ----
    async def send(self, event: str, data: Any = None) -> None:
        """Push an event to this connection only."""
        self.enqueue(self.app.protocol.event("", event, 0, data))

    async def subscribe(self, topic: str) -> None:
        self.app.pubsub.subscribe(self, topic)

    async def unsubscribe(self, topic: str) -> None:
        self.app.pubsub.unsubscribe(self, topic)
