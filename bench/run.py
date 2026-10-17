"""Run every benchmark configuration against the same load generator and print a table.

    python bench/run.py [--secs 6] [--only wsx-rust-1w,channels]
"""

from __future__ import annotations

import argparse
import os
import platform
import re
import signal
import socket
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = ROOT / ".venv-dev" / "bin" / "python"
BENCH = ROOT / "target" / "release" / "wsx-bench"
GATEWAY = ROOT / "target" / "release" / "wsx-gateway"
APPS = ROOT / "bench" / "apps"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, timeout: float = 20) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} never opened")


class Config:
    def __init__(self, name: str, desc: str):
        self.name, self.desc = name, desc

    def start(self) -> str: ...


class Uvicorn(Config):
    def __init__(self, name, desc, target, *extra):
        super().__init__(name, desc)
        self.target, self.extra = target, extra

    def start(self):
        port = free_port()
        env = dict(os.environ, PYTHONPATH=f"{ROOT / 'python'}:{APPS}")
        self.proc = subprocess.Popen(
            [str(PY), "-m", "uvicorn", self.target, "--port", str(port), "--log-level", "error", "--loop", "uvloop", *self.extra],
            env=env, cwd=APPS, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        wait_port(port)
        return f"ws://127.0.0.1:{port}/"

    def stop(self):
        self.proc.terminate()
        self.proc.wait(10)


class Wsx(Config):
    def __init__(self, name, desc, workers, transport):
        super().__init__(name, desc)
        self.workers, self.transport = workers, transport

    def start(self):
        env = dict(os.environ, PYTHONPATH=f"{ROOT / 'python'}:{APPS}")
        self.proc = subprocess.Popen(
            [str(PY), "-m", "wsx", "run", "wsx_app:app", "--port", "0", "--workers", str(self.workers),
             "--transport", self.transport, "--gateway", str(GATEWAY)],
            env=env, cwd=APPS, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
        )
        line = self.proc.stdout.readline()
        m = re.search(r"ws=(\S+)", line)
        assert m, line
        time.sleep(1.5)  # let every worker connect
        return f"ws://{m.group(1)}/"

    def stop(self):
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait(15)


CONFIGS = [
    Uvicorn("channels-1p", "Django Channels, InMemory layer, uvicorn (uvloop), 1 process", "channels_app:application"),
    Uvicorn("wsx-python-gw", "wsx, pure-Python reference gateway, uvicorn (uvloop), 1 process", "wsx_app:app.asgi"),
    Wsx("wsx-rust-1w-uds", "wsx, Rust gateway + 1 Python worker over a Unix socket", 1, "uds"),
    Wsx("wsx-rust-1w-ring", "wsx, Rust gateway + 1 Python worker over shared-memory rings", 1, "ring"),
    Wsx("wsx-rust-4w-ring", "wsx, Rust gateway + 4 Python workers over rings", 4, "ring"),
]

WORK = ["echo", "--method", "work", "--work", "20000", "--conns", "64", "--depth", "2"]
SCENARIOS = [
    ["echo", "--conns", "64", "--depth", "1"],
    ["echo", "--conns", "256", "--depth", "4"],
    ["fanout", "--subs", "200", "--publishes", "500", "--rate", "500"],
    ["fanout", "--subs", "1000", "--publishes", "200", "--rate", "200"],
]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--secs", default="6")
    ap.add_argument("--only", default="")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--scenarios", default="all", choices=["all", "work"])
    ns = ap.parse_args()
    only = set(filter(None, ns.only.split(",")))
    cpu = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip()
    print(f"# {platform.platform()} | {cpu} | {os.cpu_count()} logical CPUs | python {platform.python_version()}")
    print("# load generator, gateway and workers share this machine\n")
    for cfg in CONFIGS:
        if only and cfg.name not in only:
            continue
        print(f"## {cfg.name}: {cfg.desc}")
        subprocess.run(["pkill", "-f", "wsx-gateway"], capture_output=True)
        time.sleep(0.5)
        url = cfg.start()
        try:
            for sc in ([WORK] if ns.scenarios == "work" else SCENARIOS + [WORK]):
                runs = []
                for _ in range(ns.reps):
                    args = [str(BENCH), *sc, "--url", url] + (["--secs", ns.secs] if sc[0] == "echo" else [])
                    r = subprocess.run(args, capture_output=True, text=True, timeout=180)
                    out = r.stdout.strip()
                    m = re.search(r":\s+(\d+)/s", out)
                    runs.append((int(m.group(1)) if m else 0, out or f"FAILED: {r.stderr.strip()[-200:]}"))
                    time.sleep(1)
                runs.sort()
                rates = [r[0] for r in runs]
                print(f"{runs[len(runs) // 2][1]}   [median of {len(runs)}; range {rates[0]}-{rates[-1]}/s]", flush=True)
        finally:
            cfg.stop()
        print()


if __name__ == "__main__":
    main()
