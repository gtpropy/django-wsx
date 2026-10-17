"""Client-side view of a server error (no third-party imports, so tests and the client share it)."""

from __future__ import annotations

from typing import Any


class RemoteError(Exception):
    def __init__(self, err: dict[str, Any]) -> None:
        super().__init__(f"{err.get('code')}: {err.get('message')}")
        self.code: str = err.get("code", "")
        self.status: int = err.get("status", 0)
        self.message: str = err.get("message", "")
        self.data: Any = err.get("data")
        self.retry_after: float | None = err.get("retry_after")


class AttrDict(dict):  # type: ignore[type-arg]
    """dict with attribute access, recursively. Keys win over dict methods (``r.items``)."""

    def __getattribute__(self, name: str) -> Any:
        if not name.startswith("_") and dict.__contains__(self, name):
            return wrap(dict.__getitem__(self, name))
        return super().__getattribute__(name)

    def __getitem__(self, key: Any) -> Any:
        return wrap(super().__getitem__(key))


def wrap(v: Any) -> Any:
    if isinstance(v, dict) and not isinstance(v, AttrDict):
        return AttrDict(v)
    if isinstance(v, list):
        return [wrap(i) for i in v]
    return v
