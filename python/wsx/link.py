"""Link records (docs/protocol.md, section 2): the same bytes on a Unix socket and on the ring."""

from __future__ import annotations

import struct
from collections.abc import Iterator
from typing import NamedTuple

HDR = struct.Struct("=IBBHQ")  # len, kind, flags, reserved, conn_id  (16 bytes, native endian)
assert HDR.size == 16

DEFAULT_MAX_PAYLOAD = 4 * 1024 * 1024


class Kind:
    # gateway -> worker
    CONNECT = 0x01
    FRAME = 0x02
    CLOSED = 0x03
    QUERY_RES = 0x04
    EVENT = 0x06  # a topic this worker listens to was published to
    BIN_IN = 0x07  # a binary stream frame from the client, verbatim
    PONG = 0x0F
    # worker -> gateway
    SEND = 0x10
    BIN_OUT = 0x17  # deliver these bytes to the client as one binary WebSocket message
    CLOSE = 0x11
    SUBSCRIBE = 0x12
    UNSUBSCRIBE = 0x13
    PUBLISH = 0x14
    AUTHED = 0x15
    QUERY = 0x16
    HELLO = 0x1E
    PING = 0x1F
    # gateway <-> gateway (cluster)
    PEER_HELLO = 0x40
    PEER_PUBLISH = 0x41
    PEER_EVENT = 0x42


class LinkError(Exception):
    """The peer violated the link protocol; tear the link down."""


class Record(NamedTuple):
    kind: int
    flags: int
    conn: int
    payload: bytes


def encode(kind: int, conn: int = 0, payload: bytes = b"", flags: int = 0) -> bytes:
    return HDR.pack(len(payload), kind, flags, 0, conn) + payload


class Decoder:
    """Incremental decoder. Validates before buffering a body, so a hostile length cannot allocate."""

    def __init__(self, max_payload: int = DEFAULT_MAX_PAYLOAD) -> None:
        self._buf = bytearray()
        self.max_payload = max_payload

    def feed(self, data: bytes) -> Iterator[Record]:
        self._buf += data
        while len(self._buf) >= HDR.size:
            length, kind, flags, rsvd, conn = HDR.unpack_from(self._buf)
            if rsvd != 0:
                raise LinkError("reserved header bytes are not zero")
            if length > self.max_payload:
                raise LinkError("record payload exceeds limit")
            if len(self._buf) < HDR.size + length:
                return
            payload = bytes(self._buf[HDR.size : HDR.size + length])
            del self._buf[: HDR.size + length]
            yield Record(kind, flags, conn, payload)


PUB_LOG = 1
PUB_EXCLUDE = 2


def encode_publish(topic: str, event: str, data: bytes, *, log: bool, exclude: int | None) -> bytes:
    t, e = topic.encode(), event.encode()
    flags = (PUB_LOG if log else 0) | (PUB_EXCLUDE if exclude is not None else 0)
    return (
        struct.pack("=BQH", flags, exclude or 0, len(t)) + t + struct.pack("=H", len(e)) + e + data
    )


def encode_query(req_id: int, what: int, topic: str) -> bytes:
    return struct.pack("=QB", req_id, what) + topic.encode()


Q_COUNT = 0
Q_SEQ = 1


def encode_peer_event(
    topic: str, frame: bytes, seq: int, *, log: bool = True, exclude: tuple[int, int] | None = None
) -> bytes:
    """A cluster ``PEER_EVENT`` payload (used by tests that impersonate a peer)."""
    t = topic.encode()
    node, conn = exclude or (0, 0)
    flags = (1 if log else 0) | (2 if exclude else 0)
    return struct.pack("=BHQQH", flags, node, conn, seq, len(t)) + t + frame
