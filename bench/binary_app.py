"""App for bench/binary.py: the same transfer as raw binary frames and as base64-in-JSON."""

import base64
import os
from collections.abc import AsyncIterator

from wsx import MB, WSX, Upload

CHUNK = 48 * 1024  # bytes per JSON call in the base64 variant (64 KiB frame budget after encoding)
BLOCK = os.urandom(CHUNK)
BLOCK_B64 = base64.b64encode(BLOCK).decode()


def make_app() -> WSX:
    app = WSX(max_frame=256 * 1024, conn_rate=None, inflight=256)

    @app.on("bin.put", auth=False)
    async def put(data: Upload = Upload(max=4096 * MB)) -> int:
        n = 0
        async for chunk in data:
            n += len(chunk)
        return n

    @app.on("bin.get", auth=False)
    async def get(mb: int) -> AsyncIterator[bytes]:
        for _ in range(mb * MB // CHUNK):  # whole blocks (the client moves the same amount)
            yield BLOCK

    @app.on("b64.put", auth=False)
    async def b64put(data: str) -> int:
        return len(base64.b64decode(data))

    @app.on("b64.get", auth=False)
    async def b64get(i: int) -> str:
        return BLOCK_B64

    return app
