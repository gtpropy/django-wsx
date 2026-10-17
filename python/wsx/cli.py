"""``wsx run module:app --workers N``: start the gateway and a pool of workers, keep them alive."""

from __future__ import annotations

import argparse
import importlib
import json
import os
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any


def load_app(spec: str) -> Any:
    """Import ``package.module:attribute`` (attribute defaults to ``app``)."""
    module, _, attr = spec.partition(":")
    sys.path.insert(0, os.getcwd())
    obj = getattr(importlib.import_module(module), attr or "app")
    return obj() if callable(obj) and not hasattr(obj, "include") else obj


def find_gateway(explicit: str | None) -> str:
    here = Path(__file__).resolve().parent
    candidates = [
        explicit,
        os.environ.get("WSX_GATEWAY"),
        shutil.which("wsx-gateway"),
        str(here / "bin" / "wsx-gateway"),
        str(here.parent.parent / "target" / "release" / "wsx-gateway"),
        str(here.parent.parent / "target" / "debug" / "wsx-gateway"),
    ]
    for c in candidates:
        if c and os.path.isfile(c) and os.access(c, os.X_OK):
            return c
    raise SystemExit("wsx-gateway binary not found. Build it (cargo build --release -p wsx-gateway), "
                     "put it on PATH, or pass --gateway / WSX_GATEWAY.")


def gateway_args(app: Any, listen: str, sock: str, extra: list[str]) -> list[str]:
    args = [
        "--listen", listen, "--worker-socket", sock,
        "--max-frame", str(app.max_frame), "--auth-timeout", str(app.auth_timeout),
        "--queue", str(app.queue_size),
        "--conn-rate", app.conn_rate.spec if app.conn_rate else "off",
    ]
    if app.origins is not None:
        args += ["--origins", ",".join(sorted(app.origins))]
    if app.require_origin:
        args.append("--require-origin")
    if getattr(app, "path", None):
        args += ["--path", app.path]
    return args + extra


class Supervisor:
    def __init__(self, ns: argparse.Namespace) -> None:
        self.ns = ns
        self.app = load_app(ns.app)
        # An operator-provided token lets other processes (web servers, Celery) publish into this gateway.
        self.token = os.environ.get("WSX_LINK_TOKEN") or secrets.token_hex(16)
        socket_path = getattr(ns, "socket", None)
        self.dir = None if socket_path else tempfile.mkdtemp(prefix="wsx", dir="/tmp")  # short: unix paths are length-limited
        self.sock = socket_path or os.path.join(self.dir or "", "gateway.sock")
        self.gateway: subprocess.Popen[bytes] | None = None
        self.workers: dict[int, subprocess.Popen[bytes]] = {}
        self.restarts: list[float] = []
        self.stopping = False

    def env(self) -> dict[str, str]:
        e = dict(os.environ)
        e["WSX_LINK_TOKEN"] = self.token  # via the environment, not argv: keeps it out of `ps`
        e["WSX_GATEWAY_SOCKET"] = self.sock
        return e

    def start_gateway(self) -> None:
        extra = list(self.ns.gateway_arg or [])
        if getattr(self.ns, "tls_cert", None) or getattr(self.ns, "tls_key", None):
            extra += ["--tls-cert", self.ns.tls_cert or "", "--tls-key", self.ns.tls_key or ""]
            if getattr(self.ns, "tls_min_13", False):
                extra.append("--tls-min-13")
        if getattr(self.ns, "compress", False):
            extra.append("--compress")
            if getattr(self.ns, "compress_level", None):
                extra += ["--compress-level", str(self.ns.compress_level)]
            if getattr(self.ns, "compress_context_takeover", False):
                extra.append("--compress-context-takeover")
        for flag in ("node", "cluster", "cluster_cert", "cluster_key", "cluster_ca", "cluster_name"):
            value = getattr(self.ns, flag, None)
            if value is not None:
                extra += [f"--{flag.replace('_', '-')}", str(value)]
        if getattr(self.ns, "cluster_token", None):
            extra += ["--cluster-token", self.ns.cluster_token]
        cmd = [find_gateway(self.ns.gateway), *gateway_args(self.app, f"{self.ns.host}:{self.ns.port}", self.sock, extra)]
        self.gateway = subprocess.Popen(cmd, env=self.env(), stdout=subprocess.PIPE)
        assert self.gateway.stdout is not None
        line = self.gateway.stdout.readline().decode().strip()
        if not line.startswith("wsx-gateway ready"):
            self.stop()
            raise SystemExit(f"gateway failed to start: {line or 'no output'}")
        self.ready_line = line

    def spawn_worker(self, index: int) -> None:
        cmd = [sys.executable, "-m", "wsx.worker_main", self.ns.app, "--socket", self.sock,
               "--transport", self.ns.transport, "--id", f"w{index}"]
        if getattr(self.ns, "threads", 1) > 1:
            cmd += ["--threads", str(self.ns.threads)]
        self.workers[index] = subprocess.Popen(cmd, env=self.env(), cwd=os.getcwd())

    def run(self) -> int:
        n = self.ns.workers or os.cpu_count() or 1
        self.start_gateway()
        for i in range(n):
            self.spawn_worker(i)
        print(f"{self.ready_line} workers={n} threads={getattr(self.ns, 'threads', 1)} transport={self.ns.transport}", flush=True)

        def handler(_signum: int, _frame: Any) -> None:
            self.stopping = True

        signal.signal(signal.SIGINT, handler)
        signal.signal(signal.SIGTERM, handler)
        code = 0
        try:
            while not self.stopping:
                if self.gateway is not None and self.gateway.poll() is not None:
                    print("wsx: gateway exited; shutting down", file=sys.stderr, flush=True)
                    code = 1
                    break
                for i, proc in list(self.workers.items()):
                    if proc.poll() is not None and not self.stopping:
                        now = time.monotonic()
                        self.restarts = [t for t in self.restarts if now - t < 10]
                        if len(self.restarts) >= 5 * n:
                            print("wsx: workers are crash-looping; shutting down", file=sys.stderr, flush=True)
                            self.stopping = True
                            code = 1
                            break
                        self.restarts.append(now)
                        print(f"wsx: worker w{i} exited ({proc.returncode}); restarting", file=sys.stderr, flush=True)
                        self.spawn_worker(i)
                time.sleep(0.2)
        finally:
            self.stop()
        return code

    def stop(self) -> None:
        procs = list(self.workers.values())
        for p in procs:
            if p.poll() is None:
                p.terminate()
        deadline = time.monotonic() + 5
        for p in procs:
            try:
                p.wait(max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                p.kill()
        if self.gateway is not None and self.gateway.poll() is None:
            self.gateway.terminate()  # the gateway closes clients with 1001 first
            try:
                self.gateway.wait(5)
            except subprocess.TimeoutExpired:
                self.gateway.kill()
        if self.dir:
            shutil.rmtree(self.dir, ignore_errors=True)


def run_reference(ns: argparse.Namespace) -> int:
    """Single-process pure-Python gateway under uvicorn (development, no Rust needed)."""
    try:
        import uvicorn
    except ImportError:
        raise SystemExit("the reference gateway needs uvicorn: pip install uvicorn") from None
    app = load_app(ns.app)
    uvicorn.run(app.asgi, host=ns.host, port=ns.port, log_level="info")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="wsx")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run an app behind the Rust gateway with a pool of workers")
    r.add_argument("app", help="module:attribute, e.g. chat.ws:app")
    r.add_argument("--host", default="127.0.0.1")
    r.add_argument("--port", type=int, default=8000)
    r.add_argument("--workers", type=int, default=0, help="worker processes (default: CPU count)")
    r.add_argument("--threads", type=int, default=1, help="workers per process, as threads (parallel only on free-threaded Python)")
    r.add_argument("--transport", choices=["ring", "uds"], default="ring")
    r.add_argument("--gateway", help="path to the wsx-gateway binary")
    r.add_argument("--gateway-arg", action="append", help="extra gateway flag (repeatable)")
    r.add_argument("--socket", help="fixed Unix socket path for the worker link (default: a private temp dir)")
    r.add_argument("--tls-cert", help="serve wss:// with this PEM certificate chain (SIGHUP the gateway to reload)")
    r.add_argument("--tls-key", help="the matching PEM private key")
    r.add_argument("--tls-min-13", action="store_true", help="refuse TLS 1.2")
    r.add_argument("--compress", action="store_true", help="negotiate permessage-deflate with clients that offer it")
    r.add_argument("--compress-level", type=int, choices=range(1, 10), metavar="1..9", help="deflate level (default 1)")
    r.add_argument("--compress-context-takeover", action="store_true", help="keep the window between messages (smaller, riskier)")
    r.add_argument("--node", type=int, help="this gateway's id in a multi-host cluster")
    r.add_argument("--cluster", help="comma-separated peer addresses indexed by node id")
    r.add_argument("--cluster-token", help="shared secret between gateways (or env WSX_CLUSTER_TOKEN)")
    r.add_argument("--cluster-cert", help="PEM certificate for peer links")
    r.add_argument("--cluster-key", help="PEM private key for peer links")
    r.add_argument("--cluster-ca", help="CA used to verify peers")
    r.add_argument("--cluster-name", help="name peer certificates must carry (default wsx-cluster)")
    r.add_argument("--reference", action="store_true", help="single-process Python gateway (uvicorn), no Rust")
    i = sub.add_parser("inspect", help="print every method with auth, permissions, rate, params and result")
    i.add_argument("app")
    sc = sub.add_parser("schema", help="print the app's JSON schema (or AsyncAPI 3.0)")
    sc.add_argument("app")
    sc.add_argument("--format", choices=["wsx", "asyncapi"], default="wsx")
    sc.add_argument("-o", "--output")
    cl = sub.add_parser("client", help="generate a typed client")
    cl.add_argument("lang", choices=["ts", "py"])
    cl.add_argument("app")
    cl.add_argument("-o", "--output")
    pg = sub.add_parser("playground", help="serve the web playground")
    pg.add_argument("app")
    pg.add_argument("--url", default="ws://127.0.0.1:8000/", help="WebSocket URL of the running server")
    pg.add_argument("--host", default="127.0.0.1")
    pg.add_argument("--port", type=int, default=8765)
    ns = p.parse_args(argv)
    if ns.cmd == "run":
        return run_reference(ns) if ns.reference else Supervisor(ns).run()
    app = load_app(ns.app)
    if ns.cmd == "inspect":
        from .codegen import inspect_table

        print(inspect_table(app))
        return 0
    if ns.cmd == "schema":
        doc = app.asyncapi() if ns.format == "asyncapi" else app.schema()
        _emit(json.dumps(doc, indent=2), ns.output)
        return 0
    if ns.cmd == "client":
        from .codegen import generate_py, generate_ts

        _emit((generate_ts if ns.lang == "ts" else generate_py)(app.schema()), ns.output)
        return 0
    if ns.cmd == "playground":
        from .playground import serve

        srv = serve(app, ns.url, ns.host, ns.port)
        print(f"wsx playground on http://{ns.host}:{srv.server_address[1]}/  (talks to {ns.url})", flush=True)
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
        return 0
    return 2


def _emit(text: str, output: str | None) -> None:
    if output:
        Path(output).write_text(text if text.endswith("\n") else text + "\n")
    else:
        print(text)


if __name__ == "__main__":
    raise SystemExit(main())
