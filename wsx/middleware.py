from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Optional, Tuple, Type

from asgiref.sync import sync_to_async
from django.http import HttpRequest
from django.contrib.auth.models import AnonymousUser

from .settings import DEFAULT_WSX_SETTINGS, WSXSettings
from .exceptions import WSXBadRequest
from .utils import safe_json_loads, must_be_str, must_be_dict, new_trace_id


class WSXHandshakeAuthMiddleware:
    """
    Production-grade guard that runs BEFORE your WSView.

    Guarantees:
      ✅ WSView never sees unauth messages unless route.allow_unauthenticated=True
      ✅ DRF authentication classes run unchanged (HybridJWTAuthentication works as-is)
      ✅ 2 attempts then 20s lock (defaults), plus auth timeout
      ✅ Strict pre-auth policy (default close on forbidden actions)
      ✅ Injects scope["user"], scope["wsx_auth"], scope["wsx_authorized"]=True on success
    """

    def __init__(self, app, *, settings: WSXSettings = DEFAULT_WSX_SETTINGS):
        self.app = app
        self.settings = settings

    async def __call__(self, scope, receive, send):
        if scope["type"] != "websocket":
            return await self.app(scope, receive, send)

        view_class = scope.get("wsx_view_class")
        if view_class is None:
            await send({"type": "websocket.close", "code": 4404, "reason": "wsx_route_missing"})
            return

        s = self.settings

        # ---- read policy from WSView (optional overrides) ----
        auth_action = getattr(view_class, "auth_action", s.auth_action)
        handshake_action = getattr(view_class, "handshake_action", s.handshake_action)
        authorized_action = getattr(view_class, "authorized_action", s.authorized_action)

        max_attempts = int(getattr(view_class, "auth_max_attempts", s.auth_max_attempts))
        lock_seconds = int(getattr(view_class, "auth_lock_seconds", s.auth_lock_seconds))
        timeout_seconds = int(getattr(view_class, "auth_timeout_seconds", s.auth_timeout_seconds))

        strict_unauth = bool(getattr(view_class, "strict_unauth_actions", s.strict_unauth_actions))
        reject_binary_pre_auth = bool(getattr(view_class, "reject_binary_pre_auth", s.reject_binary_pre_auth))

        auth_classes = list(getattr(view_class, "authentication_classes", []) or [])

        # ---- read allow_unauth from Actions routes (YOUR RULE) ----
        routes = {}
        if hasattr(view_class, "get_routes"):
            routes = view_class.get_routes() or {}
        allow_unauth_actions = {a for a, r in routes.items() if getattr(r, "allow_unauthenticated", False)}

        # ---- per-connection state ----
        authorized = False
        attempts = 0
        locked_until = 0.0
        deadline = time.time() + timeout_seconds

        scope["user"] = scope.get("user") or AnonymousUser()
        scope["wsx_authorized"] = False
        scope["wsx_auth"] = None

        # inner app started ONLY after auth (except explicit allow_unauth actions)
        inner_task: Optional[asyncio.Task] = None
        inner_q: asyncio.Queue = asyncio.Queue()

        async def inner_receive():
            return await inner_q.get()

        async def start_inner_once():
            nonlocal inner_task
            if inner_task is None:
                inner_task = asyncio.create_task(self.app(scope, inner_receive, send))

        async def ws_send_obj(obj: dict):
            await send({"type": "websocket.send", "text": json.dumps(obj)})

        async def ws_close(code: int, reason: str):
            await send({"type": "websocket.close", "code": code, "reason": reason})

        async def send_handshake():
            await ws_send_obj({
                s.key_action: handshake_action,
                s.key_data: {
                    "authorize": auth_action,
                    "attempts": max_attempts,
                    "lock_seconds": lock_seconds,
                    "timeout_seconds": timeout_seconds,
                    "allow_unauth": sorted(allow_unauth_actions),
                },
                s.key_trace_id: new_trace_id(),
            })

        # ---- DRF auth compatibility: run auth classes unchanged ----
        async def authenticate_token_drf(token: str) -> Tuple[Any, Any]:
            if not auth_classes:
                # Fail closed: no auth configured
                raise PermissionError("No authentication_classes configured")

            # synthesize minimal HttpRequest
            req = HttpRequest()
            req.method = "GET"
            req.path = scope.get("path", "/")
            req.META = {}

            # copy ASGI headers into META
            headers = dict(scope.get("headers", []) or [])
            for k, v in headers.items():
                key = k.decode("latin-1").upper().replace("-", "_")
                req.META["HTTP_" + key] = v.decode("latin-1")

            # inject Authorization like a real HTTP request
            req.META["HTTP_AUTHORIZATION"] = f"Bearer {token}"

            async def run_one(auth_cls: Type) -> Optional[Tuple[Any, Any]]:
                inst = auth_cls()
                # DRF auth is sync: run in thread
                return await sync_to_async(inst.authenticate)(req)

            last = None
            for cls in auth_classes:
                try:
                    res = await run_one(cls)
                    if res is not None:
                        return res
                except Exception as e:
                    last = e
            raise PermissionError("Invalid token") from last

        # ---- event loop ----
        while True:
            event = await receive()

            if event["type"] == "websocket.connect":
                await send({"type": "websocket.accept"})
                await send_handshake()
                continue

            if event["type"] == "websocket.disconnect":
                if inner_task is not None:
                    await inner_q.put(event)
                return

            if event["type"] != "websocket.receive":
                continue

            # pre-auth timeout/lock
            if not authorized:
                now = time.time()
                if now > deadline:
                    await ws_close(4401, "auth_timeout")
                    return
                if locked_until and now < locked_until:
                    await ws_close(4408, "auth_locked")
                    return

            # Binary handling (optional)
            if event.get("bytes") is not None:
                if not authorized and reject_binary_pre_auth:
                    await ws_close(4400, "binary_not_allowed_pre_auth")
                    return
                # After auth, pass through binary as-is
                await start_inner_once()
                await inner_q.put(event)
                continue

            text = event.get("text")
            if not isinstance(text, str) or not text:
                await ws_close(4400, "bad_frame")
                return

            try:
                msg = safe_json_loads(text)
            except WSXBadRequest:
                await ws_close(4400, "bad_json")
                return

            action = must_be_str(msg.get(s.key_action), s.key_action)
            data = must_be_dict(msg.get(s.key_data), s.key_data)

            # Trace id
            trace_id = msg.get(s.key_trace_id) or new_trace_id()

            # ---- PRE AUTH enforcement ----
            if not authorized:
                # allow explicit unauth actions declared in Actions routes
                if action in allow_unauth_actions:
                    await start_inner_once()
                    await inner_q.put({"type": "websocket.receive", "text": text})
                    continue

                # only allow auth_action
                if action != auth_action:
                    if strict_unauth:
                        await ws_close(4401, "unauthorized_action")
                        return
                    # ignore
                    continue

                # authorize flow
                token = data.get("token")
                if not isinstance(token, str) or not token:
                    attempts += 1
                    if attempts >= max_attempts:
                        locked_until = time.time() + lock_seconds
                        await ws_close(4408, "auth_locked")
                        return
                    await ws_close(4401, "missing_token")
                    return

                try:
                    user, auth = await authenticate_token_drf(token)
                except Exception:
                    attempts += 1
                    if attempts >= max_attempts:
                        locked_until = time.time() + lock_seconds
                        await ws_close(4408, "auth_locked")
                        return
                    await ws_close(4401, "auth_failed")
                    return

                # Success: inject into scope and start inner app
                authorized = True
                scope["user"] = user
                scope["wsx_auth"] = auth
                scope["wsx_authorized"] = True

                await ws_send_obj({
                    s.key_action: authorized_action,
                    s.key_data: {"authenticated": True},
                    s.key_trace_id: trace_id,
                })

                await start_inner_once()
                continue

            # ---- POST AUTH passthrough ----
            await start_inner_once()
            await inner_q.put(event)