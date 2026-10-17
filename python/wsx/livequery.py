"""Live queries: ``rooms.query`` returns a snapshot, then pushes diffs as rows enter, change or leave it.

    -> {"id": 1, "method": "rooms.query", "params": {"filter": {"private": false}, "limit": 20}}
    <- {"id": 1, "result": {"query": "9f3a", "topic": "query:9f3a", "items": [...]}}
    <- {"event": "rooms.diff", "topic": "query:9f3a", "seq": 1,
        "data": {"query": "9f3a", "added": [{"pk": 7, "item": {...}}], "updated": [{"pk": 3, "item": {...}}],
                 "removed": [5], "order": [7, 3, 1]}}

How it stays correct: every write to the resource publishes a notification on an internal topic that every
worker listens to (through the gateway, so writes on any worker or process count). On a notification the
query is re-run *as the subscribing user* -- same permissions, same row scope, same validation as ``list``
-- and the result is diffed against the last one. Notifications are debounced, and a periodic refresh covers
a lost notification. Cost grows with the number of live queries per resource: designed for hundreds, not millions.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import secrets
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from . import inject
from .db import cursor_val
from .errors import APIError, RateLimited, ValidationFailed

if TYPE_CHECKING:
    from .app import WSX
    from .conn import Conn
    from .request import Request

log = logging.getLogger("wsx.livequery")


@dataclass(slots=True)
class _Query:
    conn: "Conn"
    comp: Any
    request: "Request"
    qid: str
    order: list[Any] = field(default_factory=list)
    data: dict[Any, dict[str, Any]] = field(default_factory=dict)
    seq: int = 0


def notification_topic(resource_name: str) -> str:
    return f"__lq.{resource_name}"


class LiveQueries:
    def __init__(
        self, app: "WSX", *, max_per_conn: int = 10, max_total: int = 10_000, debounce: float = 0.03, refresh: float = 30.0
    ) -> None:
        self.app = app
        self.max_per_conn, self.max_total, self.debounce, self.refresh = max_per_conn, max_total, debounce, refresh
        self._by_resource: dict[str, dict[tuple[int, str], _Query]] = {}
        self._listening: set[str] = set()
        self._scheduled: set[str] = set()
        self._rerun: set[str] = set()
        self._ticker: asyncio.Task[None] | None = None
        self._tasks: set[asyncio.Task[None]] = set()

    # ------------------------------------------------------------------ public
    @property
    def total(self) -> int:
        return sum(len(q) for q in self._by_resource.values())

    def count_for(self, conn: "Conn") -> int:
        return sum(1 for qs in self._by_resource.values() for (cid, _) in qs if cid == conn.id)

    async def add(self, comp: Any, res: Any) -> tuple[str, list[dict[str, Any]], list[Any]]:
        conn = res.conn
        if self.count_for(conn) >= self.max_per_conn:
            raise RateLimited(f"At most {self.max_per_conn} live queries per connection")
        if self.total >= self.max_total:
            raise RateLimited("Too many live queries on this worker")
        name = comp.cls.name
        self._ensure_listening(comp)
        rows, p = await comp.list_rows(res, live=True)
        pairs = [(cursor_val(o), await comp.project(res, o)) for o in rows[: p.size]]
        q = _Query(conn, comp, res.request, secrets.token_hex(4))
        q.order = [pk for pk, _ in pairs]
        q.data = dict(pairs)
        self._by_resource.setdefault(name, {})[(conn.id, q.qid)] = q
        self._start_ticker()
        return q.qid, [item for _, item in pairs], list(q.order)

    def remove(self, conn: "Conn", qid: str) -> bool:
        for qs in self._by_resource.values():
            if qs.pop((conn.id, qid), None) is not None:
                return True
        return False

    def drop_conn(self, conn: "Conn") -> None:
        for qs in self._by_resource.values():
            for key in [k for k in qs if k[0] == conn.id]:
                del qs[key]

    def notify(self, resource: str) -> None:
        """A write happened somewhere: refresh this resource's queries shortly (coalescing bursts)."""
        if resource not in self._by_resource or not self._by_resource[resource]:
            return
        if resource in self._scheduled:
            self._rerun.add(resource)
            return
        self._scheduled.add(resource)
        asyncio.get_running_loop().call_later(self.debounce, self._spawn, resource)

    # ---------------------------------------------------------------- internals
    def _ensure_listening(self, comp: Any) -> None:
        """Listen to this resource and its ancestors: a parent changing can change what a child query may see."""
        name = comp.cls.name
        if name in self._listening:
            return
        self._listening.add(name)
        chain, parent = [name], comp.cls.parent
        while parent is not None:
            chain.append(parent.name)
            parent = parent.parent
        for source in chain:
            self.app.pubsub.listen(notification_topic(source), lambda _topic, n=name: self.notify(n))  # type: ignore[attr-defined]

    def _spawn(self, resource: str) -> None:
        t = asyncio.create_task(self._run(resource))
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)

    async def _run(self, resource: str) -> None:
        try:
            for q in list(self._by_resource.get(resource, {}).values()):
                await self._refresh_one(resource, q)
        finally:
            self._scheduled.discard(resource)
            if resource in self._rerun:
                self._rerun.discard(resource)
                self.notify(resource)

    def _start_ticker(self) -> None:
        if self._ticker is None or self._ticker.done():
            self._ticker = asyncio.create_task(self._tick())

    async def _tick(self) -> None:
        while self.total:
            await asyncio.sleep(self.refresh)
            for name in list(self._by_resource):
                self.notify(name)

    async def _refresh_one(self, resource: str, q: _Query) -> None:
        comp = q.comp
        try:
            ctx = inject.CallContext(q.request, self.app, resource=comp.cls)
            res = comp.cls(self.app, q.request, ctx)
            rows, p = await comp.list_rows(res, live=True)
            pairs = [(cursor_val(o), await comp.project(res, o)) for o in rows[: p.size]]
        except (APIError, ValidationFailed) as e:  # permission or parent visibility was lost: end the query
            self.remove(q.conn, q.qid)
            q.conn.enqueue(self.app.protocol.event(f"query:{q.qid}", f"{comp.cls.name}.closed", 0, {"query": q.qid, "error": e.to_dict()}))
            return
        except Exception:
            log.exception("live query refresh failed (%s)", resource)
            return
        new_order = [pk for pk, _ in pairs]
        new_data = dict(pairs)
        added = [{"pk": pk, "item": new_data[pk]} for pk in new_order if pk not in q.data]
        updated = [{"pk": pk, "item": new_data[pk]} for pk in new_order if pk in q.data and q.data[pk] != new_data[pk]]
        removed = [pk for pk in q.order if pk not in new_data]
        if not (added or updated or removed or new_order != q.order):
            return
        q.order, q.data, q.seq = new_order, new_data, q.seq + 1
        diff = {"query": q.qid, "added": added, "updated": updated, "removed": removed, "order": new_order}
        q.conn.enqueue(self.app.protocol.event(f"query:{q.qid}", f"{comp.cls.name}.diff", q.seq, diff))

    async def close(self) -> None:
        if self._ticker:
            self._ticker.cancel()
            with contextlib.suppress(BaseException):
                await self._ticker
