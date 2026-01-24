from __future__ import annotations

from dataclasses import dataclass
from typing import FrozenSet


@dataclass(frozen=True, slots=True)
class WSXSettings:
    # Protocol
    handshake_action: str = "socket.handshake"
    authorized_action: str = "socket.authorized"
    auth_action: str = "socket.authorize"

    # Guard policy (defaults, overridable per WSView)
    auth_max_attempts: int = 2
    auth_lock_seconds: int = 20
    auth_timeout_seconds: int = 20

    # Strict means: pre-auth action not allowed -> close immediately
    strict_unauth_actions: bool = True

    # If True, middleware rejects binary frames before auth (you can extend later)
    reject_binary_pre_auth: bool = True

    # Response envelope keys
    key_id: str = "id"
    key_ok: str = "ok"
    key_action: str = "action"
    key_data: str = "data"
    key_error: str = "error"
    key_trace_id: str = "trace_id"


DEFAULT_WSX_SETTINGS = WSXSettings()