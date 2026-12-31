"""Worker: runs a ``WSX`` app behind a gateway (Rust or any link-protocol speaker).

    await run_worker(app, "/tmp/wsx.sock", token)

The worker owns handlers, permissions, the database; the gateway owns sockets, fan-out, sequence
numbers and replay. Connections are pinned to this worker for their lifetime.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import itertools
import json
import logging
import os
import socket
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
        self._listeners: dict[str, list[Any]] = {}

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

    def listen(self, topic: str, callback: Any) -> None:
        """Be told when ``topic`` is published to anywhere (any worker, any process). No frame is delivered."""
        first = topic not in self._listeners
        self._listeners.setdefault(topic, []).append(callback)
        if first:
            self._link.send(Kind.SUBSCRIBE, 0, topic.encode())

    def unlisten(self, topic: str, callback: Any) -> None:
        cbs = self._listeners.get(topic, [])
        if callback in cbs:
            cbs.remove(callback)
        if not cbs and topic in self._listeners:
            del self._listeners[topic]
            self._link.send(Kind.UNSUBSCRIBE, 0, topic.encode())

    def resubscribe_listeners(self) -> None:
        for topic in self._listeners:
            self._link.send(Kind.SUBSCRIBE, 0, topic.encode())

    def notify(self, topic: str) -> None:
        for cb in tuple(self._listeners.get(topic, ())):
            cb(topic)


INBOX_LIMIT = 10_000
DRAIN_HIGH = 64  # queued ring records at which binary senders start waiting
DRAIN_LOW = 16
MAX_OUTBOX = 200_000
RINGS_KIND = 0x05


class WorkerLink:
    """One link to a gateway. ``transport="uds"`` sends packed records over the socket;
    ``transport="ring"`` moves them through shared-memory rings (the socket then only signals
    liveness) and needs the compiled ``wsx._core`` module."""

    def __init__(
        self,
        app: "WSX",
        socket_path: str,
        token: str,
        worker_id: str | None = None,
        *,
        transport: str = "uds",
        ring_bytes: int = 4 * 1024 * 1024,
    ) -> None:
        if transport not in ("uds", "ring"):
            raise ValueError("transport must be 'uds' or 'ring'")
        self.app = app
        self.socket_path = socket_path
        self.token = token
        self.worker_id = worker_id or f"py-{os.getpid()}"
        self.transport = transport
        self.ring_bytes = ring_bytes
        self.conns: dict[int, Conn] = {}
        self._inbox_active = False
        self._writer: asyncio.StreamWriter | None = None
        self._queries: dict[int, asyncio.Future[int]] = {}
        self._query_ids = itertools.count(1)
        self.ready = asyncio.Event()
        # ring state
        self._cons: Any = None
        self._prod: Any = None
        self._out: collections.deque[tuple[int, int, bytes]] = collections.deque()
        self._flush_scheduled = False
        self._space_watched = False
        self._inbox: collections.deque[link.Record] = collections.deque()
        self._inbox_event = asyncio.Event()
        self._paused = False
        self._drained = asyncio.Event()  # ring transport: set while the outbox is short enough for binary senders
        self._drained.set()
        self._loop: asyncio.AbstractEventLoop | None = None

    # ------------------------------------------------------------------ io
    def send(self, kind: int, conn: int = 0, payload: bytes = b"") -> None:
        if self.transport == "ring":
            if self._prod is None:
                return
            self._out.append((kind, conn, payload))
            if len(self._out) >= DRAIN_HIGH:
                self._drained.clear()
            if len(self._out) > MAX_OUTBOX:
                log.error("gateway link is not draining (%d records queued); closing it", len(self._out))
                if self._writer is not None:
                    self._writer.close()
                return
            if not self._flush_scheduled and not self._space_watched:
                self._flush_scheduled = True
                assert self._loop is not None
                self._loop.call_soon(self._flush)
            return
        w = self._writer
        if w is None or w.is_closing():
            return
        if w.transport.get_write_buffer_size() > MAX_WRITE_BUFFER:
            log.error("gateway link is not draining; closing it")
            w.close()
            return
        w.write(link.encode(kind, conn, payload))

    async def drain(self) -> None:
        """Wait until the gateway link has room again (binary senders call this after every frame)."""
        if self.transport == "ring":
            await self._drained.wait()
        else:
            w = self._writer
            if w is not None and not w.is_closing():
                await w.drain()

    # -- ring: worker -> gateway
    def _flush(self) -> None:
        """Push every queued record with a single commit; wait on the space doorbell if it is full."""
        self._flush_scheduled = False
        prod = self._prod
        if prod is None:
            return
        if self._space_watched:
            prod.disarm()
        limit = prod.max_payload()
        while self._out:
            batch = []
            for rec in self._out:
                if len(rec[2]) > limit:
                    break
                batch.append(rec)
                if len(batch) >= 256:
                    break
            if not batch:  # the head record can never fit: drop it, never wedge the queue
                kind, conn, payload = self._out.popleft()
                log.error("dropping a %d byte record (kind %#x): exceeds ring limit %d", len(payload), kind, limit)
                continue
            sent = prod.send_many(batch)
            for _ in range(sent):
                self._out.popleft()
            if sent < len(batch):
                break  # ring full
        if len(self._out) <= DRAIN_LOW:
            self._drained.set()
        if self._out:
            assert self._loop is not None
            if prod.arm():
                if not self._space_watched:
                    self._loop.add_reader(prod.fileno(), self._flush)
                    self._space_watched = True
            else:
                self._flush_scheduled = True
                self._loop.call_soon(self._flush)  # space appeared while arming
        elif self._space_watched:
            assert self._loop is not None
            self._loop.remove_reader(prod.fileno())
            self._space_watched = False

    # -- ring: gateway -> worker
    def _pull(self) -> None:
        cons = self._cons
        if cons is None:
            return
        while True:
            if len(self._inbox) >= INBOX_LIMIT:
                self._paused = True  # backpressure: leave records in the ring until we catch up
                return
            rows = cons.drain(256)
            queued = False
            for kind, flags, conn, payload in rows:
                if kind == Kind.FRAME and not self._inbox and not self._inbox_active:
                    self._feed(conn, payload)  # hot path: no extra loop iteration
                elif kind == Kind.BIN_IN and not self._inbox and not self._inbox_active:
                    self._feed_binary(conn, payload)
                else:
                    self._inbox.append(link.Record(kind, flags, conn, payload))
                    queued = True
            if queued:
                self._inbox_event.set()
            if len(rows) < 256 and cons.arm():
                return  # armed: the event loop will call us when the doorbell rings
            # more data may be waiting (or arm() found some): go around

    def _on_ring_readable(self) -> None:
        if self._cons is not None:
            self._cons.disarm()
            self._pull()

    def _feed(self, conn_id: int, payload: bytes) -> None:
        conn = self.conns.get(conn_id)
        if conn is None:
            return
        try:
            text = payload.decode("utf-8")
        except UnicodeDecodeError:
            conn.close(1007, "invalid_utf8")
            return
        self.app.feed(conn, text)

    def _feed_binary(self, conn_id: int, payload: bytes) -> None:
        conn = self.conns.get(conn_id)
        if conn is not None:
            self.app.feed_binary(conn, payload)

    async def _inbox_loop(self) -> None:
        while True:
            await self._inbox_event.wait()
            self._inbox_event.clear()
            self._inbox_active = True
            try:
                while self._inbox:
                    await self._dispatch(self._inbox.popleft())
            finally:
                self._inbox_active = False
            if self._paused:
                self._paused = False
                self._pull()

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
        self._loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.connect(self.socket_path)
        except OSError:
            sock.close()
            raise
        hello = {
            "worker": self.worker_id,
            "token": self.token,
            "auth": "required" if self.app.auth_backends else "none",
            "transport": self.transport,
            "ring_bytes": self.ring_bytes,
            "hello": self.app.hello_data(),
            # the complete first frame, in the app's wire format; the gateway sends it verbatim
            "hello_frame": self.app.protocol.event("", "sys.hello", 0, self.app.hello_data()).decode(),
            "protocol": self.app.protocol.gateway_spec(),
        }
        sock.sendall(link.encode(Kind.HELLO, 0, json.dumps(hello).encode()))
        tasks: list[asyncio.Task[None]] = []
        if self.transport == "ring":
            await self._attach_rings(sock)
            tasks.append(asyncio.create_task(self._inbox_loop()))
        sock.setblocking(False)
        reader, writer = await asyncio.open_unix_connection(sock=sock)
        self._writer = writer
        self.ready.set()
        resub = getattr(self.app.pubsub, "resubscribe_listeners", None)
        if resub is not None:
            resub()  # listeners registered before (re)connecting
        try:
            if self.transport == "ring":
                self._loop.add_reader(self._cons.fileno(), self._on_ring_readable)
                self._pull()
                while await reader.read(256):  # the socket only signals liveness: EOF = gateway gone
                    pass
            else:
                dec = link.Decoder()
                while True:
                    data = await reader.read(65536)
                    if not data:
                        break
                    for rec in dec.feed(data):
                        await self._dispatch(rec)
        except link.LinkError as e:
            log.error("dropping gateway link: %s", e)
        finally:
            self._teardown_rings()
            for t in tasks:
                t.cancel()
            for conn_id in list(self.conns):
                await self._drop_conn(conn_id)
            with contextlib.suppress(Exception):
                writer.close()
            self._writer = None
            self.ready.clear()

    async def _attach_rings(self, sock: socket.socket) -> None:
        """Receive the ring descriptors (SCM_RIGHTS) and attach: first ring is read, second is written."""
        from . import _core

        sock.settimeout(10)
        msg, fds, _flags, _addr = await asyncio.to_thread(socket.recv_fds, sock, 4096, 16)
        if len(fds) != 10 or len(msg) < link.HDR.size:
            for fd in fds:
                os.close(fd)
            raise link.LinkError("gateway did not send the ring descriptors")
        length, kind, _fl, _rs, _conn = link.HDR.unpack_from(msg)
        if kind != RINGS_KIND:
            for fd in fds:
                os.close(fd)
            raise link.LinkError("unexpected first record from gateway")
        capacity = json.loads(msg[link.HDR.size : link.HDR.size + length])["capacity"]
        self._cons = _core.attach_consumer(fds[:5], capacity)
        self._prod = _core.attach_producer(fds[5:], capacity)

    def _teardown_rings(self) -> None:
        loop = self._loop
        if loop is not None:
            if self._cons is not None:
                with contextlib.suppress(Exception):
                    loop.remove_reader(self._cons.fileno())
            if self._prod is not None and self._space_watched:
                with contextlib.suppress(Exception):
                    loop.remove_reader(self._prod.fileno())
        self._space_watched = False
        self._cons = self._prod = None
        self._out.clear()
        self._drained.set()  # nothing will drain any more: let waiting senders find out the link is gone

    # ------------------------------------------------------------ dispatch
    async def _dispatch(self, rec: link.Record) -> None:
        kind = rec.kind
        if kind == Kind.FRAME:
            self._feed(rec.conn, rec.payload)
        elif kind == Kind.BIN_IN:
            self._feed_binary(rec.conn, rec.payload)
        elif kind == Kind.CONNECT:
            await self._open_conn(rec)
        elif kind == Kind.CLOSED:
            await self._drop_conn(rec.conn)
        elif kind == Kind.EVENT:
            if len(rec.payload) >= 2:
                (n,) = struct.unpack_from("=H", rec.payload)
                self.app.pubsub.notify(rec.payload[2 : 2 + n].decode("utf-8", "replace"))  # type: ignore[attr-defined]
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
        # Frames go straight onto the (ordered) link: no per-connection queue or task. A close is a
        # CLOSE record behind them, so everything sent before it is still delivered first.
        conn.sink = lambda frame, cid=rec.conn: self.send(Kind.SEND, cid, frame)
        conn.sink_binary = lambda frame, cid=rec.conn: self.send(Kind.BIN_OUT, cid, frame)
        conn.drain = self.drain
        conn.on_close = lambda c: self.send(
            Kind.CLOSE, c.id, json.dumps({"code": c.close_code, "reason": c.close_reason}).encode()
        )
        self.conns[rec.conn] = conn
        await self.app.connect(conn, hello=False)

    async def _drop_conn(self, conn_id: int) -> None:
        conn = self.conns.pop(conn_id, None)
        if conn is not None:
            await self.app.disconnect(conn)


async def run_worker(
    app: "WSX",
    socket_path: str,
    token: str,
    *,
    worker_id: str | None = None,
    transport: str = "uds",
    ring_bytes: int = 4 * 1024 * 1024,
    retry: float = 0.2,
    attempts: int = 50,
) -> None:
    """Serve ``app`` behind the gateway at ``socket_path``; reconnects while the gateway starts up."""
    wl = WorkerLink(app, socket_path, token, worker_id, transport=transport, ring_bytes=ring_bytes)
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
