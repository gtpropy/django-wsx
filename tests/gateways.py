"""Run the same app behind either gateway: the pure-Python reference or the Rust binary + Python worker."""

from __future__ import annotations

import asyncio
import os
import secrets
import shutil
import socket
import subprocess
import tempfile
from pathlib import Path

import uvicorn
from wsx.worker import run_worker

ROOT = Path(__file__).resolve().parent.parent
GATEWAY_BIN = ROOT / "target" / "debug" / "wsx-gateway"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def build_rust() -> bool:
    if shutil.which("cargo") is None:
        return False
    r = subprocess.run(["cargo", "build", "-q", "-p", "wsx-gateway"], cwd=ROOT, capture_output=True)
    return r.returncode == 0 and GATEWAY_BIN.exists()


class PythonGateway:
    name = "python"

    def __init__(self, app):
        self.app = app
        port = free_port()
        cfg = uvicorn.Config(app.asgi, host="127.0.0.1", port=port, log_level="error", lifespan="on")
        self.server = uvicorn.Server(cfg)
        self.url = f"ws://127.0.0.1:{port}/"

    async def __aenter__(self):
        self.task = asyncio.create_task(self.server.serve())
        while not self.server.started:
            await asyncio.sleep(0.01)
        return self

    async def __aexit__(self, *exc):
        self.server.should_exit = True
        await self.task


class RustGateway:
    name = "rust"

    def __init__(
        self, app, *, extra_args: list[str] | None = None, worker: bool = True, token: str | None = None,
        transport: str = "uds",
    ):
        self.app = app
        self.transport = transport
        self.extra = extra_args or []
        self.with_worker = worker
        self.worker_token = token
        self.token = secrets.token_hex(16)
        self.dir = tempfile.mkdtemp(prefix="wsx", dir="/tmp")  # short path: unix sockets are limited to ~104 bytes
        self.sock = os.path.join(self.dir, "g.sock")
        self.worker_task: asyncio.Task | None = None

    def args(self) -> list[str]:
        a = self.app
        args = [
            "--listen", "127.0.0.1:0", "--worker-socket", self.sock, "--link-token", self.token,
            "--max-frame", str(a.max_frame), "--auth-timeout", str(a.auth_timeout), "--queue", str(a.queue_size),
            "--conn-rate", a.conn_rate.spec if a.conn_rate else "off",
        ]
        if a.origins is not None:
            args += ["--origins", ",".join(sorted(a.origins))]
        if a.path is not None:
            args += ["--path", a.path]
        if a.require_origin:
            args += ["--require-origin"]
        return args + self.extra

    async def __aenter__(self):
        self.proc = await asyncio.create_subprocess_exec(
            str(GATEWAY_BIN), *self.args(), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        line = (await asyncio.wait_for(self.proc.stdout.readline(), 10)).decode()
        assert line.startswith("wsx-gateway ready"), line
        addr = line.split("ws=")[1].split()[0]
        self.url = f"ws://{addr}/"
        if self.with_worker:
            self.start_worker()
            await asyncio.wait_for(self._wait_worker(), 10)
        return self

    def start_worker(self, token: str | None = None):
        self.worker_task = asyncio.create_task(
            run_worker(self.app, self.sock, token or self.worker_token or self.token, transport=self.transport)
        )

    async def _wait_worker(self):
        while not (hasattr(self.app, "worker_link") and self.app.worker_link.ready.is_set()):
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)  # let the gateway register the worker

    async def stop_worker(self):
        if self.worker_task:
            # Drop the link first: cancelling alone lets the worker's own teardown race a clean CLOSE 1000
            # ahead of the EOF, and a *dead* worker must look like EOF to the gateway.
            wl = getattr(self.app, "worker_link", None)
            if wl and wl._writer:
                wl._writer.transport.abort()
            self.worker_task.cancel()
            try:
                await self.worker_task
            except (asyncio.CancelledError, Exception):
                pass

    async def __aexit__(self, *exc):
        await self.stop_worker()
        if self.proc.returncode is None:
            self.proc.terminate()
            try:
                await asyncio.wait_for(self.proc.wait(), 5)
            except TimeoutError:
                self.proc.kill()
        shutil.rmtree(self.dir, ignore_errors=True)
