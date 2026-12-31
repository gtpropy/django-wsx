"""Runs blocking Django ORM calls without blocking the event loop.

Django's ORM is synchronous down to the driver. ``sync_to_async`` would funnel every call through a
single thread by default, so concurrent handlers would queue behind each other. Instead:

* ``lanes`` single-thread executors; one lane == one thread == one Django connection (connections
  are thread-local), so the number of lanes is the DB concurrency of this worker.
* A transaction needs one connection for its whole life, so ``pin()`` reserves a lane and every
  call inside the block runs on it (Django's own ``atomic()`` cannot span ``await``s).
"""

from __future__ import annotations

import asyncio
import contextvars
import threading
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any, TypeVar

T = TypeVar("T")


def _cleanup_run(fn: Callable[[], T]) -> T:
    from django.db import close_old_connections

    try:
        return fn()
    finally:
        close_old_connections()  # honours CONN_MAX_AGE and health checks between units of work


class DbExecutor:
    def __init__(self, lanes: int = 4) -> None:
        if lanes < 1:
            raise ValueError("lanes must be >= 1")
        self.size = lanes
        self._lanes = [ThreadPoolExecutor(1, thread_name_prefix=f"wsx-db{i}") for i in range(lanes)]
        self._busy: set[ThreadPoolExecutor] = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._free_q: asyncio.Queue[ThreadPoolExecutor] = asyncio.Queue()
        self._pinned: contextvars.ContextVar[ThreadPoolExecutor | None] = contextvars.ContextVar(
            f"wsx_pinned_{id(self)}", default=None
        )

    @property
    def _free(self) -> "asyncio.Queue[ThreadPoolExecutor]":
        """Idle lanes. Rebuilt if the event loop changed (a new loop per test, or a restarted worker)."""
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            self._loop = loop
            self._free_q = asyncio.Queue()
            for lane in self._lanes:
                if lane not in self._busy:
                    self._free_q.put_nowait(lane)
        return self._free_q

    @property
    def pinned(self) -> bool:
        return self._pinned.get() is not None

    async def run(self, fn: Callable[..., T], *args: Any, **kw: Any) -> T:
        call = (lambda: fn(*args, **kw)) if (args or kw) else fn
        lane = self._pinned.get()
        loop = asyncio.get_running_loop()
        if lane is not None:  # inside a transaction: same thread, and do not touch the connection state
            return await loop.run_in_executor(lane, call)
        lane = await self._free.get()  # waits when every connection is busy: natural backpressure
        self._busy.add(lane)
        try:
            return await loop.run_in_executor(lane, _cleanup_run, call)
        finally:
            self._busy.discard(lane)
            self._free.put_nowait(lane)

    @asynccontextmanager
    async def pin(self) -> AsyncIterator[ThreadPoolExecutor]:
        """Reserve one lane for the block. Re-entrant: nested pins share the outer lane."""
        existing = self._pinned.get()
        if existing is not None:
            yield existing
            return
        lane = await self._free.get()
        self._busy.add(lane)
        token = self._pinned.set(lane)
        try:
            yield lane
        finally:
            self._pinned.reset(token)
            self._busy.discard(lane)
            self._free.put_nowait(lane)

    def shutdown(self) -> None:
        for lane in self._lanes:
            lane.shutdown(wait=False, cancel_futures=True)


_local = threading.local()


def default_executor() -> DbExecutor:
    """This thread's executor (one per worker thread: its queue is bound to that thread's event loop).

    Shared by the backend and the auth classes so they draw from the same connection budget.
    """
    ex = getattr(_local, "executor", None)
    if ex is None:
        from django.conf import settings

        lanes = int((getattr(settings, "WSX", None) or {}).get("DB_LANES", 4))
        ex = _local.executor = DbExecutor(lanes)
    return ex
