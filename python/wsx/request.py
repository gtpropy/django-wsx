from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .app import WSX
    from .conn import Conn


class Request:
    """One call from a client. ``data`` is the decoded ``params`` object."""

    __slots__ = ("app", "conn", "id", "method", "data", "key", "trace", "upload")

    def __init__(
        self,
        app: "WSX",
        conn: "Conn",
        method: str,
        data: dict[str, Any],
        id: Any = None,
        key: str | None = None,
        trace: str | None = None,
    ) -> None:
        self.app = app
        self.conn = conn
        self.method = method
        self.data = data
        self.id = id
        self.key = key
        self.trace = trace
        self.upload: Any = None  # the Upload receiving this call's bytes, if the method takes one

    @property
    def user(self) -> Any:
        return self.conn.user

    @property
    def auth(self) -> Any:
        return self.conn.auth

    @property
    def action(self) -> str:
        return self.method
