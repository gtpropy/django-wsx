"""A client connection: identity, state, bounded outbound queue."""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import Mapping
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from .protocol import enc_event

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
        self.inflight: dict[Any, asyncio.Task[Any]] = {}
        self.lanes: dict[str, asyncio.Lock] = {}

    def set_user(self, user: Any, auth: Any = None) -> None:
        self.user = user
        self.auth = auth
        self.authenticated = True

    def enqueue(self, frame: bytes) -> bool:
        # After close() frames are still accepted so a final error reaches the client;
        # the gateway flushes the queue before sending the close frame.
        if self.gone:
            return False
        try:
            self.queue.put_nowait(frame)
            return True
        except asyncio.QueueFull:
            self.close(1008, "slow_consumer")
            return False

    def close(self, code: int = 1000, reason: str = "") -> None:
        if not self.closed.is_set():
            self.close_code, self.close_reason = code, reason
            self.closed.set()

    # ---- helpers for handlers ----
    async def send(self, event: str, data: Any = None) -> None:
        """Push an event to this connection only."""
        self.enqueue(enc_event("", event, 0, data))

    async def subscribe(self, topic: str) -> None:
        self.app.pubsub.subscribe(self, topic)

    async def unsubscribe(self, topic: str) -> None:
        self.app.pubsub.unsubscribe(self, topic)
