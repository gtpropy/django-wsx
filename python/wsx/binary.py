"""Binary streams: raw bytes in both directions, no base64, no JSON, flow-controlled.

Wire format (docs/protocol.md): a WebSocket *binary* message ``0xC1 | flags | u32 id | payload``. ``0xC1`` is
never valid MessagePack, so the same frames work on connections that use the ``wsx.msgpack`` subprotocol.
The ``id`` is the id of the call the bytes belong to. ``flags`` bit 0 (``FIN``) ends an upload.

* **Upload** - the handler takes an :class:`Upload` parameter; the client sends the call, then binary frames
  with that id, the last one with ``FIN``::

      @app.on("files.put")
      async def put(name: str, data: Upload = Upload(max=100 * MB)):
          await data.save(f"/srv/{name}")

* **Download** - the handler is an async generator that yields ``bytes`` (or returns :class:`Binary`)::

      @app.on("files.get")
      async def get(name: str) -> AsyncIterator[bytes]:
          async with aiofiles.open(...) as f:
              while chunk := await f.read(64 * 1024):
                  yield chunk

Flow control is by acknowledgement frames ``{"ack": id, "n": total_bytes_consumed}`` in both directions, so a
fast sender can never swamp a slow receiver: uploads are limited to ``window`` unacknowledged bytes, and a
download with ``"window": N`` in its call waits for the client's acks.
"""

from __future__ import annotations

import asyncio
import copy
import os
import struct
from collections import deque
from collections.abc import AsyncIterator
from typing import Any

from .errors import InvalidRequest, PayloadTooLarge, StreamStalled

MAGIC = 0xC1
FIN = 0x01
HEADER = struct.Struct(">BBI")  # magic, flags, call id
MAX_ID = 0xFFFFFFFF
MB = 1024 * 1024


class BinaryFrame(bytes):
    """Marks an outbound frame as a binary stream frame (everything else queued for a client is JSON text)."""

    __slots__ = ()


def frame(call_id: int, payload: bytes | memoryview, flags: int = 0) -> BinaryFrame:
    return BinaryFrame(HEADER.pack(MAGIC, flags, call_id) + bytes(payload))


def parse(data: bytes | memoryview) -> tuple[int, int, bytes]:
    """``(call_id, flags, payload)`` of a stream frame; raises ``InvalidRequest`` if it is malformed."""
    if len(data) < HEADER.size or data[0] != MAGIC:
        raise InvalidRequest("not a binary stream frame")
    _, flags, call_id = HEADER.unpack_from(data)
    if flags & ~FIN:
        raise InvalidRequest("reserved binary flags")
    return call_id, flags, bytes(data[HEADER.size :])


def stream_id(call_id: Any) -> int:
    """Binary frames carry a 32-bit id, so only integer call ids can use them."""
    if isinstance(call_id, bool) or not isinstance(call_id, int) or not 0 <= call_id <= MAX_ID:
        raise InvalidRequest("binary streams need an integer call id between 0 and 4294967295")
    return call_id


class Binary:
    """Return this from a handler to send ``data`` as a binary stream (it is split into frames)."""

    __slots__ = ("data",)

    def __init__(self, data: bytes | bytearray | memoryview) -> None:
        self.data = data


class Upload:
    """The bytes a client streams in. As a parameter default it is the *template* (``Upload(max=...)``); each
    call gets its own copy bound to the connection.

    ``async for chunk in upload`` yields chunks as they arrive; ``await upload.read()`` collects everything
    (bounded by ``max``); ``await upload.save(path)`` writes them to a file without blocking the loop.
    """

    def __init__(self, *, max: int = 16 * MB, idle: float = 30.0) -> None:  # noqa: A002
        self.max = max
        self.idle = idle
        self._reset()

    def _reset(self) -> None:
        self._chunks: deque[bytes] = deque()
        self.received = 0  # bytes that arrived
        self.consumed = 0  # bytes handed to the handler
        self.complete = False
        self._error: BaseException | None = None
        self._wake = asyncio.Event()
        self._acked = 0
        self._ack: Any = None
        self._window = 0

    def _bind(self, ack: Any, window: int) -> Upload:
        """A fresh per-call copy; ``ack(n)`` tells the sender how much has been consumed."""
        up = copy.copy(self)
        up._reset()
        up._ack, up._window = ack, window
        return up

    # ---- fed by the connection
    def feed(self, payload: bytes, fin: bool) -> None:
        if self.complete or self._error is not None:
            return
        self.received += len(payload)
        if self.received > self.max:
            return self.fail(PayloadTooLarge(f"Upload exceeds {self.max} bytes"))
        if self._window and self.received - self.consumed > 2 * self._window:
            return self.fail(PayloadTooLarge("Upload overran the flow-control window; wait for acks"))
        if payload:
            self._chunks.append(payload)
        if fin:
            self.complete = True
        self._wake.set()

    def fail(self, exc: BaseException) -> None:
        if self._error is None and not self.complete:
            self._error = exc
        self._chunks.clear()
        self._wake.set()

    # ---- used by the handler
    @property
    def size(self) -> int:
        return self.received

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self

    async def __anext__(self) -> bytes:
        while True:
            if self._chunks:
                chunk = self._chunks.popleft()
                self.consumed += len(chunk)
                self._maybe_ack()
                return chunk
            if self._error is not None:
                raise self._error
            if self.complete:
                raise StopAsyncIteration
            self._wake.clear()
            try:
                await asyncio.wait_for(self._wake.wait(), self.idle)
            except TimeoutError:
                raise StreamStalled("Upload stalled: no data from the client") from None

    def _maybe_ack(self, force: bool = False) -> None:
        if self._ack is not None and (force or self.consumed - self._acked >= max(self._window // 4, 1)):
            self._acked = self.consumed
            self._ack(self.consumed)

    async def read(self) -> bytes:
        """Everything, as one ``bytes`` (never more than ``max``)."""
        return b"".join([c async for c in self])

    async def save(self, path: str) -> int:
        """Write the upload to ``path``; returns the byte count. File writes run in a thread."""
        loop = asyncio.get_running_loop()
        f = await loop.run_in_executor(None, open, path, "wb")
        total = 0
        try:
            async for chunk in self:
                total += len(chunk)
                await loop.run_in_executor(None, f.write, chunk)
        finally:
            await loop.run_in_executor(None, f.close)
        return total


class Credit:
    """Send-side window for one download: at most ``window`` unacknowledged bytes in flight."""

    __slots__ = ("window", "sent", "acked", "_wake", "stall")

    def __init__(self, window: int, stall: float) -> None:
        self.window, self.stall = window, stall
        self.sent = self.acked = 0
        self._wake = asyncio.Event()

    def ack(self, n: int) -> None:
        if self.acked < n <= self.sent:
            self.acked = n
            self._wake.set()

    async def reserve(self, size: int) -> None:
        while self.sent - self.acked + size > self.window and self.sent > self.acked:
            self._wake.clear()
            try:
                await asyncio.wait_for(self._wake.wait(), self.stall)
            except TimeoutError:
                raise StreamStalled("The client stopped acknowledging the stream") from None
        self.sent += size


async def pieces(data: Any, size: int) -> AsyncIterator[bytes]:
    """Cut a source into chunks of at most ``size`` bytes. ``data`` may be ``bytes``, a path, a binary file
    object (read in a thread), or a sync/async iterable of ``bytes``."""
    if isinstance(data, (bytes, bytearray, memoryview)):
        for off in range(0, len(data), size):
            yield bytes(data[off : off + size])
        return
    loop = asyncio.get_running_loop()
    if isinstance(data, (str, os.PathLike)):
        f = await loop.run_in_executor(None, open, data, "rb")
        try:
            while chunk := await loop.run_in_executor(None, f.read, size):
                yield chunk
        finally:
            await loop.run_in_executor(None, f.close)
        return
    if hasattr(data, "read"):
        while chunk := await loop.run_in_executor(None, data.read, size):
            yield chunk
        return
    parts = data.__aiter__() if hasattr(data, "__aiter__") else None
    if parts is not None:
        async for part in parts:
            for off in range(0, len(part), size):
                yield bytes(part[off : off + size])
        return
    for part in data:
        for off in range(0, len(part), size):
            yield bytes(part[off : off + size])
