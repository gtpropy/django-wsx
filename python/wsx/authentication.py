"""Authentication backends. Tokens arrive in the first frame (``sys.auth``), not the URL."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Protocol

_HASHES = {"HS256": hashlib.sha256, "HS384": hashlib.sha384, "HS512": hashlib.sha512}


class AuthBackend(Protocol):
    async def authenticate(self, token: str, scope: Mapping[str, Any]) -> tuple[Any, Any] | None:
        """Return ``(user, auth)`` or ``None`` if the token is not valid."""


class StaticTokenAuth:
    """Map fixed tokens to users. For tests and internal tools."""

    def __init__(self, tokens: Mapping[str, Any]) -> None:
        self.tokens = dict(tokens)

    async def authenticate(self, token: str, scope: Mapping[str, Any]) -> tuple[Any, Any] | None:
        for known, user in self.tokens.items():
            if hmac.compare_digest(known.encode(), token.encode()):
                return user, known
        return None


def _b64d(s: str) -> bytes:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def _b64e(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def encode_jwt(claims: Mapping[str, Any], secret: str | bytes, alg: str = "HS256") -> str:
    key = secret.encode() if isinstance(secret, str) else secret
    head = _b64e(json.dumps({"alg": alg, "typ": "JWT"}, separators=(",", ":")).encode())
    body = _b64e(json.dumps(claims, separators=(",", ":")).encode())
    sig = hmac.new(key, f"{head}.{body}".encode(), _HASHES[alg]).digest()
    return f"{head}.{body}.{_b64e(sig)}"


class JWTAuth:
    """HMAC-signed JWTs. The algorithm is pinned: ``none`` and algorithm confusion are rejected."""

    def __init__(
        self,
        secret: str | bytes,
        *,
        algorithms: Sequence[str] = ("HS256",),
        leeway: float = 5.0,
        audience: str | None = None,
        issuer: str | None = None,
        load_user: Callable[[dict[str, Any]], Awaitable[Any]] | None = None,
    ) -> None:
        bad = [a for a in algorithms if a not in _HASHES]
        if bad:
            raise ValueError(f"unsupported algorithms: {bad}")
        self.secret = secret.encode() if isinstance(secret, str) else secret
        self.algorithms = tuple(algorithms)
        self.leeway = leeway
        self.audience = audience
        self.issuer = issuer
        self.load_user = load_user

    async def authenticate(self, token: str, scope: Mapping[str, Any]) -> tuple[Any, Any] | None:
        claims = self.verify(token)
        if claims is None:
            return None
        user = await self.load_user(claims) if self.load_user else claims
        if user is None:
            return None
        return user, claims

    def verify(self, token: str) -> dict[str, Any] | None:
        try:
            head_s, body_s, sig_s = token.split(".")
            head = json.loads(_b64d(head_s))
            alg = head.get("alg")
            if alg not in self.algorithms:
                return None
            expected = hmac.new(self.secret, f"{head_s}.{body_s}".encode(), _HASHES[alg]).digest()
            if not hmac.compare_digest(expected, _b64d(sig_s)):
                return None
            claims = json.loads(_b64d(body_s))
            if not isinstance(claims, dict):
                return None
        except (ValueError, TypeError, KeyError):
            return None
        now = time.time()
        exp, nbf = claims.get("exp"), claims.get("nbf")
        if exp is not None and now > float(exp) + self.leeway:
            return None
        if nbf is not None and now < float(nbf) - self.leeway:
            return None
        if self.issuer is not None and claims.get("iss") != self.issuer:
            return None
        if self.audience is not None:
            aud = claims.get("aud")
            if aud != self.audience and not (isinstance(aud, list) and self.audience in aud):
                return None
        return claims
