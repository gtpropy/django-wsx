"""Binary streams vs base64-in-JSON through the Rust gateway (one client, one worker).

    python bench/binary.py [megabytes]

Both sides are Python (the `websockets` library is the client's ceiling), so absolute numbers are
conservative; the ratio is the point. Run from the repo root with the gateway built in release mode.
"""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "python"))
sys.path.insert(0, str(ROOT / "bench"))

import wsx  # noqa: E402
from binary_app import BLOCK, BLOCK_B64, CHUNK  # noqa: E402


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def main(mb: int) -> None:
    port = free_port()
    env = dict(os.environ, PYTHONPATH=f"{ROOT / 'python'}:{ROOT / 'bench'}")
    proc = subprocess.Popen(
        [sys.executable, "-m", "wsx", "run", "binary_app:make_app", "--port", str(port), "--workers", "1", "--transport", "ring"],
        env=env, cwd=ROOT, stdout=subprocess.PIPE,
    )
    assert proc.stdout is not None and proc.stdout.readline().startswith(b"wsx-gateway ready")
    blocks = mb * 1024 * 1024 // CHUNK
    total = blocks * CHUNK  # whole blocks, so every variant moves exactly the same bytes
    try:
        for _ in range(100):  # the gateway answers 1013 until its worker has connected
            try:
                client = wsx.Client(f"ws://127.0.0.1:{port}/", call_timeout=120)
                await client.open()
                break
            except Exception:
                await asyncio.sleep(0.2)
        async with client as c:

            async def timed(label, coro):
                t = time.perf_counter()
                await coro
                dt = time.perf_counter() - t
                print(f"{label:<34}{total / 1048576 / dt:9.0f} MB/s   ({dt:5.2f} s)")
                return dt

            blob = BLOCK * blocks

            async def b64_up():
                sem = asyncio.Semaphore(32)

                async def one():
                    async with sem:
                        await c.call("b64.put", data=BLOCK_B64)

                await asyncio.gather(*(one() for _ in range(blocks)))

            async def b64_down():
                sem = asyncio.Semaphore(32)

                async def one(i):
                    async with sem:
                        await c.call("b64.get", i=i)

                await asyncio.gather(*(one(i) for i in range(blocks)))

            async def bin_down():
                n = 0
                async for part in c.download("bin.get", mb=mb, window=4 * 1024 * 1024):
                    n += len(part)
                assert n == total

            print(f"{mb} MB over one connection, Rust gateway + 1 Python worker (ring transport)\n")
            up_b = await timed("upload   binary frames", c.upload("bin.put", blob))
            up_j = await timed("upload   base64 in JSON calls", b64_up())
            dn_b = await timed("download binary frames", bin_down())
            dn_j = await timed("download base64 in JSON calls", b64_down())
            print(f"\nbinary is {up_j / up_b:.1f}x faster to upload, {dn_j / dn_b:.1f}x faster to download")
    finally:
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=15)


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 256))
