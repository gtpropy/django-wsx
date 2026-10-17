"""In-process pub/sub hub with per-topic sequence numbers and a bounded replay log."""

from __future__ import annotations

from collections import OrderedDict, deque
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from .protocol import JSON_RPC, Protocol

if TYPE_CHECKING:
    from .conn import Conn


class PubSub:
    """Fan-out hub. Each event is encoded once and shared by every subscriber.

    ``replay`` bounds the per-topic log used by ``sys.resume``; ``max_topics``
    bounds how many idle topics keep a log.
    """

    def __init__(self, replay: int = 256, max_topics: int = 10_000, protocol: Protocol = JSON_RPC) -> None:
        self.protocol = protocol
        self.replay_size = replay
        self.max_topics = max_topics
        self._listeners: dict[str, list[Callable[[str], Any]]] = {}
        self._subs: dict[str, set[Conn]] = {}
        self._seq: dict[str, int] = {}
        self._log: OrderedDict[str, deque[tuple[int, bytes]]] = OrderedDict()

    def subscribe(self, conn: "Conn", topic: str) -> None:
        self._subs.setdefault(topic, set()).add(conn)
        conn.topics.add(topic)

    def unsubscribe(self, conn: "Conn", topic: str) -> None:
        subs = self._subs.get(topic)
        if subs is not None:
            subs.discard(conn)
            if not subs:
                del self._subs[topic]
        conn.topics.discard(topic)

    def drop(self, conn: "Conn") -> None:
        for topic in list(conn.topics):
            self.unsubscribe(conn, topic)

    def listen(self, topic: str, callback: Callable[[str], Any]) -> None:
        """Call ``callback(topic)`` whenever ``topic`` is published to (no frame: just a notification)."""
        self._listeners.setdefault(topic, []).append(callback)

    def unlisten(self, topic: str, callback: Callable[[str], Any]) -> None:
        cbs = self._listeners.get(topic, [])
        if callback in cbs:
            cbs.remove(callback)

    async def count(self, topic: str) -> int:
        return len(self._subs.get(topic, ()))

    async def seq(self, topic: str) -> int:
        return self._seq.get(topic, 0)

    async def publish(
        self, topic: str, event: str, data: Any, *, log: bool = True, exclude: "Conn | None" = None
    ) -> int:
        # Ephemeral events (log=False) carry seq 0 so they never create resume gaps.
        seq = 0
        if log:
            seq = self._seq.get(topic, 0) + 1
            self._seq[topic] = seq
        frame = self.protocol.event(topic, event, seq, data)
        if log and self.replay_size:
            buf = self._log.get(topic)
            if buf is None:
                buf = self._log[topic] = deque(maxlen=self.replay_size)
            buf.append((seq, frame))
            self._log.move_to_end(topic)
            self._evict()
        for conn in tuple(self._subs.get(topic, ())):
            if conn is not exclude:
                conn.enqueue(frame)
        for cb in tuple(self._listeners.get(topic, ())):
            cb(topic)
        return seq

    def replay(self, topic: str, after: int) -> list[bytes] | None:
        """Frames with seq > ``after``, or ``None`` if the gap is no longer buffered."""
        current = self._seq.get(topic, 0)
        if after >= current:
            return []
        buf = self._log.get(topic)
        if not buf or buf[0][0] > after + 1:
            return None
        return [f for s, f in buf if s > after]

    def _evict(self) -> None:
        while len(self._log) > self.max_topics:
            topic = next(iter(self._log))
            if topic in self._subs:
                self._log.move_to_end(topic)
                if all(t in self._subs for t in self._log):
                    return
                continue
            del self._log[topic]
            self._seq.pop(topic, None)
