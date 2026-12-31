"""Entry point of one worker process: ``python -m wsx.worker_main module:app --socket PATH``.

``--threads T`` runs T workers *inside this process*, each with its own thread, event loop, app instance and
link to the gateway. On a free-threaded Python (3.13t/3.14t) they execute Python in parallel and share the
process's memory; on a regular build they still work but take turns on the GIL, so use processes there.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
import threading
from typing import Any

from .cli import load_app
from .worker import run_worker

log = logging.getLogger("wsx.worker")


def _runner() -> asyncio.Runner:
    try:
        import uvloop  # type: ignore[import-not-found]

        return asyncio.Runner(loop_factory=uvloop.new_event_loop)
    except ImportError:
        return asyncio.Runner()


_claimed: set[int] = set()
_claim_lock = threading.Lock()


def _claim(app: Any, spec: str) -> None:
    """Refuse an app object that another worker thread already runs (they would share pub/sub and link state)."""
    with _claim_lock:
        if id(app) in _claimed:
            raise RuntimeError(
                f"'{spec}' returned the same app object to more than one worker thread. Threaded workers need an "
                f"app *factory* (e.g. 'module:create_app', a function that builds and returns a new WSX), because "
                f"every thread must own its app. For Django use 'wsx.contrib.django:build'."
            )
        _claimed.add(id(app))


async def _serve(ns: argparse.Namespace, token: str, worker_id: str, slot: dict[str, Any]) -> None:
    app = load_app(ns.app)  # one app per worker: no shared mutable state between threads
    if ns.threads > 1:
        _claim(app, ns.app)
    eager = getattr(asyncio, "eager_task_factory", None)  # Python 3.12+: short handlers skip the scheduler
    if eager is not None:
        asyncio.get_running_loop().set_task_factory(eager)
    slot["task"] = asyncio.current_task()
    slot["loop"] = asyncio.get_running_loop()
    await run_worker(app, ns.socket, token, worker_id=worker_id, transport=ns.transport)


def _run_one(ns: argparse.Namespace, token: str, worker_id: str, slot: dict[str, Any]) -> None:
    try:
        with _runner() as runner:
            runner.run(_serve(ns, token, worker_id, slot))
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    except Exception:
        log.exception("worker %s crashed", worker_id)
        slot["failed"] = True


def main() -> int:
    p = argparse.ArgumentParser(prog="wsx.worker_main")
    p.add_argument("app")
    p.add_argument("--socket", required=True)
    p.add_argument("--transport", choices=["ring", "uds"], default="ring")
    p.add_argument("--id", default=None)
    p.add_argument("--threads", type=int, default=1)
    ns = p.parse_args()
    token = os.environ.get("WSX_LINK_TOKEN", "")
    if not token:
        raise SystemExit("WSX_LINK_TOKEN is not set")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    base = ns.id or f"py-{os.getpid()}"

    if ns.threads <= 1:
        _run_one(ns, token, base, {})
        return 0

    gil_on = getattr(sys, "_is_gil_enabled", lambda: True)()
    if gil_on:
        log.warning(
            "--threads %d on a Python with the GIL enabled: the threads share one core of Python code. "
            "Use a free-threaded build (3.13t/3.14t) or more worker processes for parallelism.", ns.threads,
        )
    slots: list[dict[str, Any]] = [{} for _ in range(ns.threads)]
    threads = [
        threading.Thread(target=_run_one, args=(ns, token, f"{base}.t{i}", slots[i]), name=f"wsx-worker-{i}", daemon=True)
        for i in range(ns.threads)
    ]
    stop = threading.Event()

    def on_signal(_signum: int, _frame: Any) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    for t in threads:
        t.start()
    while not stop.is_set() and any(t.is_alive() for t in threads):
        stop.wait(0.2)
    for slot in slots:  # ask every loop to cancel its serve task, then wait for the threads to finish
        loop, task = slot.get("loop"), slot.get("task")
        if loop is not None and task is not None:
            loop.call_soon_threadsafe(task.cancel)
    for t in threads:
        t.join(5)
    return 1 if any(s.get("failed") for s in slots) else 0


if __name__ == "__main__":
    raise SystemExit(main())
