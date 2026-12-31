from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .throttling import Rate

if TYPE_CHECKING:
    from .request import Request


@dataclass(slots=True)
class Route:
    """One callable method on the wire. ``run`` does injection, permissions and the handler."""

    method: str
    run: Callable[["Request"], Awaitable[Any]]
    auth: bool = True
    rate: Rate | None = None
    lane: str = ""
    idempotent: bool = False
    envelope: bool = True
    upload: Any = None  # an Upload template if the method streams bytes in
    source: Any = None
    doc: str = ""
    meta: dict[str, Any] = field(default_factory=dict)
    schema: Callable[[], dict[str, Any]] | None = None  # lazily describes params/result for docs and clients
