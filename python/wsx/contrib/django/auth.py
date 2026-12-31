"""Django authentication for WebSocket connections."""

from __future__ import annotations

from collections.abc import Mapping
from http.cookies import SimpleCookie
from typing import Any

from ...authentication import JWTAuth
from .executor import DbExecutor, default_executor


class SessionAuth:
    """Authenticate from the Django session cookie sent with the WebSocket handshake.

    Cookie auth is exactly what a malicious page can ride on, so the app must restrict browsers to
    your own origins: ``WSX(origins=[...])`` is mandatory when this backend is used.
    """

    requires_origin_check = True

    def __init__(self, executor: DbExecutor | None = None) -> None:
        self._executor = executor

    @property
    def executor(self) -> DbExecutor:
        return self._executor or default_executor()

    async def from_scope(self, scope: Mapping[str, Any]) -> tuple[Any, Any] | None:
        from django.conf import settings

        raw = b"; ".join(v for k, v in scope.get("headers", []) if k == b"cookie").decode("latin-1")
        if not raw:
            return None
        cookie: SimpleCookie = SimpleCookie()
        try:
            cookie.load(raw)
        except Exception:
            return None
        morsel = cookie.get(settings.SESSION_COOKIE_NAME)
        return await self._load(morsel.value) if morsel else None

    async def authenticate(self, token: str, scope: Mapping[str, Any]) -> tuple[Any, Any] | None:
        """``sys.auth`` with a session key as the token (for clients that cannot send cookies)."""
        return await self._load(token)

    async def _load(self, session_key: str) -> tuple[Any, Any] | None:
        def load() -> tuple[Any, Any] | None:
            from importlib import import_module

            from django.conf import settings
            from django.contrib.auth import get_user
            from django.http import HttpRequest

            engine = import_module(settings.SESSION_ENGINE)
            request = HttpRequest()
            request.session = engine.SessionStore(session_key)  # type: ignore[assignment]
            user = get_user(request)  # also verifies the session auth hash
            if not user.is_authenticated or not user.is_active:
                return None
            return user, session_key

        return await self.executor.run(load)


class DjangoJWT(JWTAuth):
    """HMAC JWTs whose subject is a Django user id (claim ``user_id`` or ``sub``)."""

    def __init__(self, secret: str | bytes, *, executor: DbExecutor | None = None, **kw: Any) -> None:
        super().__init__(secret, load_user=self._load_user, **kw)
        self._executor = executor

    async def _load_user(self, claims: dict[str, Any]) -> Any:
        uid = claims.get("user_id", claims.get("sub"))
        if uid is None:
            return None

        def load() -> Any:
            from django.contrib.auth import get_user_model

            try:
                user = get_user_model()._default_manager.get(pk=uid)
            except Exception:
                return None
            return user if user.is_active else None

        return await (self._executor or default_executor()).run(load)
