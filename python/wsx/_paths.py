"""Attribute-path access shared by serializers and backends (a leaf module: imports nothing from wsx)."""

from __future__ import annotations

from typing import Any


def get_path(obj: Any, path: str) -> Any:
    """Resolve ``a.b.c`` through attributes or mapping keys. Missing -> None."""
    cur = obj
    for part in path.split("."):
        if cur is None:
            return None
        if isinstance(cur, dict):
            cur = cur.get(part)
        else:
            cur = getattr(cur, part, None)
    return cur
