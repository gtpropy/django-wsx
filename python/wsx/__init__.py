"""wsx: DRF-style realtime for Python (standalone or Django)."""

from __future__ import annotations

from .app import WSX, Group
from .authentication import JWTAuth, StaticTokenAuth, encode_jwt
from .conn import Conn
from .errors import (
    APIError,
    Conflict,
    Forbidden,
    Invalid,
    InvalidRequest,
    MethodNotFound,
    NotFound,
    PayloadTooLarge,
    RateLimited,
    ServerError,
    Unauthenticated,
    ValidationError,
    ValidationFailed,
)
from .inject import Depends, User
from .permissions import Owner, Permission, anyone, authed, owner, perm, staff
from .protocol import Raw, Response
from .request import Request
from .resource import Cursor, Live, Resource, action, computed, validate
from .throttling import Rate
from .views import APIView

__version__ = "0.2.0.dev0"

__all__ = [
    "WSX", "Group", "Resource", "APIView", "Cursor", "Live", "action", "computed", "validate",
    "Conn", "Request", "Response", "Raw", "Depends", "User",
    "Permission", "Owner", "anyone", "authed", "staff", "owner", "perm", "Rate",
    "JWTAuth", "StaticTokenAuth", "encode_jwt",
    "APIError", "Conflict", "Forbidden", "Invalid", "InvalidRequest", "MethodNotFound", "NotFound",
    "PayloadTooLarge", "RateLimited", "ServerError", "Unauthenticated", "ValidationError",
    "ValidationFailed",
]
