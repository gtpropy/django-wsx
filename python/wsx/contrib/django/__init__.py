"""Django integration: ORM backend, authentication, settings-driven app, management command."""

from __future__ import annotations

import hashlib
import importlib
import inspect
from typing import Any

from ...publisher import PublishError, apublish, publish
from .auth import DjangoJWT, SessionAuth
from .backend import DjangoBackend
from .executor import DbExecutor, default_executor

__all__ = [
    "DjangoBackend", "DbExecutor", "default_executor", "SessionAuth", "DjangoJWT",
    "build", "publish", "apublish", "PublishError", "install_live_signals",
]


def _auth(entry: Any) -> Any:
    """``"dotted.Class"`` or ``{"class": "dotted.Class", "kwargs": {...}}`` -> an instance."""
    from django.utils.module_loading import import_string

    if isinstance(entry, str):
        return import_string(entry)()
    if isinstance(entry, dict):
        return import_string(entry["class"])(**entry.get("kwargs", {}))
    return entry


def _discover(modules: list[str] | None) -> list[type]:
    from django.apps import apps

    from ...resource import Resource
    from ...views import APIView

    names = modules if modules is not None else [f"{cfg.name}.ws" for cfg in apps.get_app_configs()]
    found: list[type] = []
    for name in names:
        try:
            mod = importlib.import_module(name)
        except ModuleNotFoundError as e:
            if modules is None and e.name == name:
                continue  # an installed app simply has no ws.py
            raise
        for obj in vars(mod).values():
            if (
                inspect.isclass(obj)
                and obj.__module__ == mod.__name__
                and issubclass(obj, (Resource, APIView))
                and obj not in (Resource, APIView)
            ):
                found.append(obj)
    return found


def build() -> Any:
    """Create the ``WSX`` app from ``settings.WSX``. Used by workers: ``wsx run wsx.contrib.django:build``.

    Settings (all optional): ``RESOURCES`` (modules; default: every installed app's ``ws`` module),
    ``AUTH``, ``ORIGINS``, ``REQUIRE_ORIGIN``, ``PATH`` (URL the gateway accepts upgrades on), ``SECRET``, ``DB_LANES``, ``OPTIONS`` (extra ``WSX(...)`` kwargs).
    """
    import django
    from django.conf import settings

    django.setup()
    from ... import WSX

    cfg = getattr(settings, "WSX", None) or {}
    # Cursors are signed; every worker must derive the same key. Default: from SECRET_KEY.
    secret = cfg.get("SECRET") or hashlib.sha256(b"wsx-cursor:" + settings.SECRET_KEY.encode()).digest()
    app = WSX(
        db=DjangoBackend(),
        auth=[_auth(a) for a in cfg.get("AUTH", [])],
        origins=cfg.get("ORIGINS"),
        require_origin=cfg.get("REQUIRE_ORIGIN", False),
        path=cfg.get("PATH"),
        secret=secret,
        **cfg.get("OPTIONS", {}),
    )
    app.include(*_discover(cfg.get("RESOURCES")))
    return app


def install_live_signals(app: Any = None) -> int:
    """Forward ``post_save``/``post_delete`` of live models to the gateway (writes made outside wsx)."""
    from . import signals

    return signals.install(app or build())
