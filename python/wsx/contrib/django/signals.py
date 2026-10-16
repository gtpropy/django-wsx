"""Live events for writes made *outside* wsx actions (admin, scripts, other views).

Writes performed by a wsx action publish themselves (after commit, with full projection). Everything
else fires Django's ``post_save``/``post_delete``; this module forwards those to the gateway.
The payload only contains plain attribute fields: ``@computed`` fields and ``online`` are omitted,
because a signal handler has no request, connection or event loop to evaluate them with.
"""

from __future__ import annotations

import logging
import threading
from typing import Any

from django.db import transaction
from django.db.models.signals import post_delete, post_save

from ... import publisher
from ...db import cursor_val
from ...serializers import get_path

log = logging.getLogger("wsx.signals")

# Set by DjangoBackend around its own writes so they are not published twice.
inside_wsx_write = threading.local()


def project_sync(comp: Any, obj: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for f in comp.out:
        if f.kind != "attr":
            continue
        v = get_path(obj, f.path)
        v = cursor_val(v) if hasattr(type(v), "_meta") else v
        d = out
        for part in f.parts[:-1]:
            d = d.setdefault(part, {})
        d[f.parts[-1]] = v
    return out


def install(app: Any, *, publish: Any = None) -> int:
    """Connect signal handlers for every live resource of ``app``. Returns how many were connected."""
    send = publish or publisher.publish
    connected = 0
    for cls, comp in app._compiled.items():
        if comp.live is None:
            continue
        model = cls.model

        def make(event_for: str, comp: Any = comp, cls: Any = cls) -> Any:
            def handler(sender: Any, instance: Any, created: bool = False, **kw: Any) -> None:
                if getattr(inside_wsx_write, "active", False):
                    return
                event = "created" if (event_for == "save" and created) else "updated" if event_for == "save" else "deleted"
                if comp.live.only and event not in comp.live.only:
                    return
                res = cls.__new__(cls)
                res.app, res.parent_obj = app, None
                try:
                    topic = comp.topic(res, instance)
                    payload = project_sync(comp, instance)
                except Exception:
                    log.exception("cannot build a live event for %s", cls.__name__)
                    return
                name = f"{cls.name}.{event}"

                def go() -> None:
                    try:
                        send(topic, name, payload)
                    except Exception:
                        log.exception("could not publish %s to the gateway", name)

                transaction.on_commit(go)

            return handler

        uid = f"wsx-live-{cls.__module__}.{cls.__qualname__}"
        post_save.connect(make("save"), sender=model, weak=False, dispatch_uid=uid + ":save")
        post_delete.connect(make("delete"), sender=model, weak=False, dispatch_uid=uid + ":delete")
        connected += 1
    return connected
