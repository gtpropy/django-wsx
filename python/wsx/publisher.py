"""Publish events into a running gateway from any process (Django view, Celery task, cron).

    wsx.publish("room:3", "chat.notice", {"text": "maintenance in 5 minutes"})

Configured by ``WSX_GATEWAY_SOCKET`` / ``WSX_LINK_TOKEN`` (environment) or, under Django, by
``settings.WSX = {"GATEWAY_SOCKET": ..., "LINK_TOKEN": ...}``. Thread-safe; reconnects on failure.
"""

from __future__ import annotations

import json
import os
import socket
import threading
from typing import Any

from . import link
from .link import Kind
from .protocol import encode


class PublishError(ConnectionError):
    """The gateway could not be reached."""


class Publisher:
    def __init__(self, socket_path: str, token: str, timeout: float = 5.0) -> None:
        self.socket_path, self.token, self.timeout = socket_path, token, timeout
        self._sock: socket.socket | None = None
        self._lock = threading.Lock()

    def _connect(self) -> socket.socket:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        try:
            s.connect(self.socket_path)
            s.sendall(link.encode(Kind.HELLO, 0, json.dumps({"role": "publisher", "token": self.token}).encode()))
        except OSError:
            s.close()
            raise
        return s

    def publish(self, topic: str, event: str, data: Any, *, log: bool = True) -> None:
        record = link.encode(Kind.PUBLISH, 0, link.encode_publish(topic, event, encode(data), log=log, exclude=None))
        with self._lock:
            for attempt in (0, 1):  # one reconnect: the gateway may have restarted since the last call
                try:
                    if self._sock is None:
                        self._sock = self._connect()
                    self._sock.sendall(record)
                    return
                except OSError as e:
                    self.close()
                    if attempt == 1:
                        raise PublishError(f"cannot reach the wsx gateway at {self.socket_path}: {e}") from e

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            finally:
                self._sock = None


_default: Publisher | None = None
_default_lock = threading.Lock()


def _config() -> tuple[str, str]:
    path = os.environ.get("WSX_GATEWAY_SOCKET", "")
    token = os.environ.get("WSX_LINK_TOKEN", "")
    if not (path and token):
        try:
            from django.conf import settings

            cfg = getattr(settings, "WSX", None) or {}
            path = path or cfg.get("GATEWAY_SOCKET", "")
            token = token or cfg.get("LINK_TOKEN", "")
        except Exception:
            pass
    if not (path and token):
        raise PublishError("set WSX_GATEWAY_SOCKET and WSX_LINK_TOKEN (or settings.WSX GATEWAY_SOCKET/LINK_TOKEN)")
    return path, token


def publish(topic: str, event: str, data: Any, *, log: bool = True) -> None:
    """Publish ``event`` to every client subscribed to ``topic``. Blocking; use ``apublish`` in async code."""
    global _default
    with _default_lock:
        if _default is None:
            _default = Publisher(*_config())
        pub = _default
    pub.publish(topic, event, data, log=log)


async def apublish(topic: str, event: str, data: Any, *, log: bool = True) -> None:
    import asyncio

    await asyncio.to_thread(publish, topic, event, data, log=log)
