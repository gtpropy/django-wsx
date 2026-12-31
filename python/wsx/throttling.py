"""Rate limiting: token buckets with bounded memory.

Keys are never shared between unrelated clients: anonymous traffic is keyed by
connection, not by a single global "anon" bucket.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass

_UNITS = {
    "s": 1, "sec": 1, "second": 1,
    "m": 60, "min": 60, "minute": 60,
    "h": 3600, "hour": 3600,
    "d": 86400, "day": 86400,
}


@dataclass(frozen=True, slots=True)
class Rate:
    """``Rate("30/min")``; ``key`` is ``user`` (default), ``conn`` or ``global``."""

    spec: str
    key: str = "user"

    @property
    def capacity(self) -> int:
        return self._parse()[0]

    @property
    def per(self) -> int:
        return self._parse()[1]

    def _parse(self) -> tuple[int, int]:
        try:
            n, unit = self.spec.split("/")
            return int(n), _UNITS[unit.strip().lower()]
        except (ValueError, KeyError):
            raise ValueError(f"invalid rate {self.spec!r}; use e.g. '30/min'") from None


def as_rate(value: "Rate | str | None") -> Rate | None:
    if value is None or isinstance(value, Rate):
        return value
    return Rate(value)


class RateLimiter:
    """In-memory token buckets, LRU-bounded so key churn cannot exhaust memory."""

    def __init__(self, max_keys: int = 100_000) -> None:
        self.max_keys = max_keys
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def check(self, key: str, rate: Rate, now: float | None = None) -> float | None:
        """Consume one token. Returns ``None`` if allowed, else seconds until retry."""
        now = time.monotonic() if now is None else now
        cap, per = float(rate.capacity), float(rate.per)
        tokens, last = self._buckets.get(key, (cap, now))
        tokens = min(cap, tokens + (now - last) * cap / per)
        if tokens < 1.0:
            self._buckets[key] = (tokens, now)
            self._buckets.move_to_end(key)
            return (1.0 - tokens) * per / cap
        self._buckets[key] = (tokens - 1.0, now)
        self._buckets.move_to_end(key)
        if len(self._buckets) > self.max_keys:
            self._buckets.popitem(last=False)
        return None

    def discard(self, key: str) -> None:
        self._buckets.pop(key, None)
