"""Worker: runs a ``WSX`` app behind a gateway (Rust or any link-protocol speaker).

    await run_worker(app, "/tmp/wsx.sock", token)

The worker owns handlers, permissions, the database; the gateway owns sockets, fan-out, sequence
numbers and replay. Connections are pinned to this worker for their lifetime.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import os
import struct
from typing import TYPE_CHECKING, Any

from . import link
from .link import Kind
from .protocol import encode

if TYPE_CHECKING:
    from .app import WSX
    from .conn import Conn

log = logging.getLogger("wsx.worker")

MAX_WRITE_BUFFER = 64 * 1024 * 1024


class GatewayPubSub:
    """Same interface as ``PubSub``, but topics, sequence numbers and replay live in the gateway."""

    def __init__(self, link_: "WorkerLink") -> None:
        self._link = link_

    def subscribe(self, conn: "Conn", topic: str) -> None:
        conn.topics.add(topic)
        self._link.send(Kind.SUBSCRIBE, conn.id, topic.encode())

    def unsubscribe(self, conn: "Conn", topic: str) -> None:
        conn.topics.discard(topic)
        self._link.send(Kind.UNSUBSCRIBE, conn.id, topic.encode())

    def drop(self, conn: "Conn") -> None:
        conn.topics.clear()  # the gateway removes subscriptions when the connection closes

    async def publish(
        self, topic: str, event: str, data: Any, *, log: bool = True, exclude: "Conn | None" = None
    ) -> int:
        payload = link.encode_publish(topic, event, encode(data), log=log, exclude=exclude.id if exclude else None)
        self._link.send(Kind.PUBLISH, 0, payload)
        return 0  # the gateway assigns the sequence number

    async def count(self, topic: str) -> int:
        return await self._link.query(link.Q_COUNT, topic)

    async def seq(self, topic: str) -> int:
        return await self._link.query(link.Q_SEQ, topic)

    def replay(self, topic: str, after: int) -> list[bytes] | None:
        return None  # resume is answered by the gateway


class WorkerLink:
    def __init__(self, app: "WSX", socket_path: str, token: str, worker_id: str | None = None) -> None:
        self.app = app
        self.socket_path = socket_path
        self.token = token
        self.worker_id = worker_id or f"py-{os.getpid()}"
        self.conns: dict[int, Conn] = {}
        self._pumps: dict[int, asyncio.Task[None]] = {}
        self._writer: asyncio.StreamWriter | None = None
        self._queries: dict[int, asyncio.Future[int]] = {}
        self._query_ids = itertools.count(1)
        self.ready = asyncio.Event()

    # ------------------------------------------------------------------ io
    def send(self, kind: int, conn: int = 0, payload: bytes = b"") -> None:
        w = self._writer
        if w is None or w.is_closing():
            return
        if w.transport.get_write_buffer_size() > MAX_WRITE_BUFFER:
            log.error("gateway link is not draining; closing it")
            w.close()
            return
        w.write(link.encode(kind, conn, payload))

    async def query(self, what: int, topic: str) -> int:
        rid = next(self._query_ids)
        fut: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        self._queries[rid] = fut
        self.send(Kind.QUERY, 0, link.encode_query(rid, what, topic))
        try:
            return await asyncio.wait_for(fut, 5.0)
        finally:
            self._queries.pop(rid, None)

    async def run(self) -> None:
        """Connect, serve until the link drops, then clean up. Raises on connection failure."""
        reader, writer = await asyncio.open_unix_connection(self.socket_path)
        self._writer = writer
        hello = {
            "worker": self.worker_id,
            "token": self.token,
            "auth": "required" if self.app.auth_backends else "none",
            "hello": self.app.hello_data(),
        }
        self.send(Kind.HELLO, 0, json.dumps(hello).encode())
        self.ready.set()
        dec = link.Decoder()
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                for rec in dec.feed(data):
                    await self._dispatch(rec)
        except link.LinkError as e:
            log.error("dropping gateway link: %s", e)
        finally:
            for conn_id in list(self.conns):
                await self._drop_conn(conn_id)
            with contextlib.suppress(Exception):
                writer.close()
            self._writer = None
            self.ready.clear()

    # ------------------------------------------------------------ dispatch
    async def _dispatch(self, rec: link.Record) -> None:
        kind = rec.kind
        if kind == Kind.FRAME:
            conn = self.conns.get(rec.conn)
            if conn is not None:
                try:
                    text = rec.payload.decode("utf-8")
                except UnicodeDecodeError:
                    conn.close(1007, "invalid_utf8")
                    return
                await self.app.receive(conn, text)
        elif kind == Kind.CONNECT:
            await self._open_conn(rec)
        elif kind == Kind.CLOSED:
            await self._drop_conn(rec.conn)
        elif kind == Kind.QUERY_RES:
            if len(rec.payload) == 16:
                rid, value = struct.unpack("=QQ", rec.payload)
                fut = self._queries.get(rid)
                if fut is not None and not fut.done():
                    fut.set_result(value)
        # PONG and unknown kinds are ignored

    async def _open_conn(self, rec: link.Record) -> None:
        try:
            info = json.loads(rec.payload)
            headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in info.get("headers", [])]
            scope = {
                "type": "websocket",
                "path": info.get("path", "/"),
                "query_string": info.get("query", "").encode(),
                "headers": headers,
                "client": (info.get("ip"), 0),
            }
            ip = info.get("ip")
        except (ValueError, AttributeError, TypeError):
            self.send(Kind.CLOSE, rec.conn, b'{"code":1011,"reason":"bad_connect"}')
            return
        conn = self.app.new_conn(scope=scope, ip=ip)
        conn.id = rec.conn  # the gateway's id is the connection's identity everywhere
        conn.on_authenticated = lambda cid=rec.conn: self.send(Kind.AUTHED, cid)
        self.conns[rec.conn] = conn
        await self.app.connect(conn, hello=False)
        self._pumps[rec.conn] = asyncio.create_task(self._pump(conn))

    async def _pump(self, conn: "Conn") -> None:
        """Move queued frames to the gateway; after a close, flush what is queued then tell it to close."""
        q = conn.queue
        while True:
            frame = await q.get()
            if frame:
                self.send(Kind.SEND, conn.id, frame)
            if conn.closed.is_set() and q.empty():
                break
        payload = json.dumps({"code": conn.close_code, "reason": conn.close_reason}).encode()
        self.send(Kind.CLOSE, conn.id, payload)

    async def _drop_conn(self, conn_id: int) -> None:
        conn = self.conns.pop(conn_id, None)
        task = self._pumps.pop(conn_id, None)
        if task is not None:
            task.cancel()
        if conn is not None:
            await self.app.disconnect(conn)


async def run_worker(
    app: "WSX", socket_path: str, token: str, *, worker_id: str | None = None, retry: float = 0.2, attempts: int = 50
) -> None:
    """Serve ``app`` behind the gateway at ``socket_path``; reconnects while the gateway starts up."""
    wl = WorkerLink(app, socket_path, token, worker_id)
    app.pubsub = GatewayPubSub(wl)  # type: ignore[assignment]
    app.worker_link = wl  # type: ignore[attr-defined]
    for attempt in range(attempts):
        try:
            await wl.run()
            return
        except (FileNotFoundError, ConnectionRefusedError):
            if attempt == attempts - 1:
                raise
            await asyncio.sleep(retry)
