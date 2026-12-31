"""``python manage.py wsx run``: the gateway plus a pool of workers for this Django project."""

from __future__ import annotations

import argparse

from django.core.management.base import BaseCommand

from wsx.cli import Supervisor


class Command(BaseCommand):
    help = "Run the wsx realtime gateway and worker pool"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("action", choices=["run"])
        parser.add_argument("--host", default="127.0.0.1")
        parser.add_argument("--port", type=int, default=8000)
        parser.add_argument("--workers", type=int, default=0, help="worker processes (default: CPU count)")
        parser.add_argument("--threads", type=int, default=1, help="workers per process as threads (free-threaded Python)")
        parser.add_argument("--transport", choices=["ring", "uds"], default="ring")
        parser.add_argument("--gateway", help="path to the wsx-gateway binary")
        parser.add_argument("--socket", help="fixed Unix socket path (lets other processes call wsx.publish)")
        parser.add_argument("--tls-cert", help="serve wss:// with this PEM certificate chain")
        parser.add_argument("--tls-key", help="the matching PEM private key")
        parser.add_argument("--tls-min-13", action="store_true", help="refuse TLS 1.2")
        parser.add_argument("--compress", action="store_true", help="negotiate permessage-deflate with clients that offer it")
        parser.add_argument("--compress-level", type=int, choices=range(1, 10), metavar="1..9", help="deflate level (default 1)")

    def handle(self, *args: object, **o: object) -> None:
        import os

        from django.conf import settings

        # settings.WSX["LINK_TOKEN"/"GATEWAY_SOCKET"] are what Django views publish with; the gateway must agree.
        cfg = getattr(settings, "WSX", None) or {}
        if cfg.get("LINK_TOKEN"):
            os.environ.setdefault("WSX_LINK_TOKEN", cfg["LINK_TOKEN"])
        if not o["socket"] and cfg.get("GATEWAY_SOCKET"):
            o["socket"] = cfg["GATEWAY_SOCKET"]
        ns = argparse.Namespace(
            app="wsx.contrib.django:build", host=o["host"], port=o["port"], workers=o["workers"], threads=o["threads"],
            transport=o["transport"], gateway=o["gateway"], gateway_arg=None, socket=o["socket"],
            tls_cert=o["tls_cert"], tls_key=o["tls_key"], tls_min_13=o["tls_min_13"],
            compress=o["compress"], compress_level=o["compress_level"],
        )
        raise SystemExit(Supervisor(ns).run())
