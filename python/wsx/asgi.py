"""Reference ASGI gateway (pure Python). Runs under uvicorn/hypercorn; the Rust gateway replaces it at scale."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

import msgspec

from .binary import BinaryFrame

log = logging.getLogger("wsx.asgi")


def make_asgi(app: Any) -> Callable[..., Any]:
    async def asgi(scope: dict[str, Any], receive: Callable[..., Any], send: Callable[..., Any]) -> None:
        kind = scope["type"]
        if kind == "lifespan":
            while True:
                msg = await receive()
                if msg["type"] == "lifespan.startup":
                    if app.ephemeral_secret:
                        log.warning("WSX(secret=...) not set: cursors are only valid in this process")
                    await send({"type": "lifespan.startup.complete"})
                elif msg["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if kind != "websocket":
            if kind == "http":
                status, body, ctype = 404, b"", b"text/plain"
                if getattr(app, "playground", False) and scope.get("method", "GET") == "GET":
                    from .playground import page

                    path = scope.get("path", "")
                    if path in ("/_wsx", "/_wsx/"):
                        status, body, ctype = 200, page().encode(), b"text/html; charset=utf-8"
                    elif path == "/_wsx/schema.json":
                        import json

                        status, body, ctype = 200, json.dumps(app.schema()).encode(), b"application/json"
                await send({"type": "http.response.start", "status": status,
                            "headers": [(b"content-type", ctype), (b"cache-control", b"no-store")]})
                await send({"type": "http.response.body", "body": body})
            return

        await receive()  # websocket.connect
        if app.path is not None and scope.get("path") != app.path:
            await send({"type": "websocket.close", "code": 4404, "reason": "unknown_route"})
            return
        if not _origin_ok(app, scope):
            await send({"type": "websocket.close", "code": 4403, "reason": "origin_not_allowed"})
            return
        offered = scope.get("subprotocols", [])
        msgpack = "wsx.msgpack" in offered
        chosen = "wsx.msgpack" if msgpack else ("wsx.json" if "wsx.json" in offered else None)
        await send({"type": "websocket.accept", **({"subprotocol": chosen} if chosen else {})})

        client = scope.get("client")
        conn = app.new_conn(scope=scope, ip=client[0] if client else None)
        await app.connect(conn)

        async def writer() -> None:
            while True:
                frame = await conn.queue.get()
                if frame:
                    await send(_outgoing(frame, msgpack))

        async def watchdog() -> None:
            if not app.auth_backends:
                return
            await asyncio.sleep(app.auth_timeout)
            if not conn.authenticated:
                conn.close(4401, "auth_timeout")

        async def reader() -> None:
            while True:
                msg = await receive()
                if msg["type"] == "websocket.disconnect":
                    conn.close()
                    return
                data = msg.get("text")
                raw = msg.get("bytes")
                if raw is not None and raw[:1] == b"\xc1":  # a binary stream frame (any codec)
                    if not (conn.authenticated or not app.auth_backends):
                        conn.close(4400, "binary_not_allowed")
                        return
                    app.feed_binary(conn, raw)
                    continue
                if msgpack:  # MessagePack connections speak binary frames only; the app sees JSON
                    raw = msg.get("bytes")
                    if raw is None:
                        if data is not None:
                            conn.close(1003, "text_not_allowed")
                            return
                        continue
                    if len(raw) > app.max_frame:
                        conn.close(1009, "frame_too_large")
                        return
                    try:
                        data = msgspec.json.encode(msgspec.msgpack.decode(raw))
                    except (msgspec.DecodeError, msgspec.EncodeError, TypeError):
                        conn.close(1007, "invalid_msgpack")
                        return
                elif data is None:
                    if raw is None:
                        continue
                    conn.close(4400 if not conn.authenticated else 1003, "binary_not_allowed" if not conn.authenticated else "bad_binary_frame")
                    return
                await app.receive(conn, data)

        tasks = [asyncio.create_task(c()) for c in (writer, reader, watchdog)]
        closed = asyncio.create_task(conn.closed.wait())
        try:
            await asyncio.wait([tasks[0], tasks[1], closed], return_when=asyncio.FIRST_COMPLETED)
        finally:
            for t in (*tasks, closed):
                t.cancel()
            try:  # flush what is already queued (e.g. the final auth error) before closing
                while not conn.queue.empty():
                    frame = conn.queue.get_nowait()
                    if frame:
                        await send(_outgoing(frame, msgpack))
            except Exception:
                pass
            await app.disconnect(conn)
            try:
                await send({"type": "websocket.close", "code": conn.close_code, "reason": conn.close_reason})
            except Exception:  # peer already gone
                pass

    return asgi


def _outgoing(frame: bytes, msgpack: bool) -> dict[str, Any]:
    if isinstance(frame, BinaryFrame):
        return {"type": "websocket.send", "bytes": bytes(frame)}
    if msgpack:
        return {"type": "websocket.send", "bytes": msgspec.msgpack.encode(msgspec.json.decode(frame))}
    return {"type": "websocket.send", "text": frame.decode()}


def _origin_ok(app: Any, scope: dict[str, Any]) -> bool:
    if app.origins is None:
        return True
    origin = None
    for k, v in scope.get("headers", []):
        if k == b"origin":
            origin = v.decode("latin-1")
            break
    if origin is None:
        return not app.require_origin
    return origin in app.origins
