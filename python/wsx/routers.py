"""``Router.register("rooms", RoomViewSet)`` generates the wire methods for a ``ViewSet``."""

from __future__ import annotations

from typing import Any

from .route import Route
from .viewsets import ViewSetMixin


class Router:
    def __init__(self) -> None:
        self.registry: list[tuple[str, type[ViewSetMixin]]] = []

    def register(self, prefix: str, viewset: type[ViewSetMixin], basename: str | None = None) -> None:
        if not prefix.isidentifier() and not all(p.isidentifier() for p in prefix.split(".")):
            raise ValueError(f"invalid prefix {prefix!r}")
        if any(p == prefix for p, _ in self.registry):
            raise ValueError(f"prefix {prefix!r} already registered")
        self.registry.append((prefix, viewset))

    def build(self, app: Any) -> list[Route]:
        routes: list[Route] = []
        for prefix, vs in self.registry:
            routes.extend(vs.build_routes(app, prefix))
        return routes


SimpleRouter = DefaultRouter = Router
