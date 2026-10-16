"""Entry point of one worker process: ``python -m wsx.worker_main module:app --socket PATH``."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os

from .cli import load_app
from .worker import run_worker


def main() -> int:
    p = argparse.ArgumentParser(prog="wsx.worker_main")
    p.add_argument("app")
    p.add_argument("--socket", required=True)
    p.add_argument("--transport", choices=["ring", "uds"], default="ring")
    p.add_argument("--id", default=None)
    ns = p.parse_args()
    token = os.environ.get("WSX_LINK_TOKEN", "")
    if not token:
        raise SystemExit("WSX_LINK_TOKEN is not set")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    app = load_app(ns.app)
    try:
        import uvloop  # type: ignore[import-not-found]

        uvloop.install()
    except ImportError:
        pass
    try:
        asyncio.run(run_worker(app, ns.socket, token, worker_id=ns.id, transport=ns.transport))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
