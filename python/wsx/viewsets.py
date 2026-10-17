"""DRF ``ViewSet`` / ``ModelViewSet`` and ``@action``, served as ``<prefix>.<action>`` methods.

    class RoomViewSet(ModelViewSet):
        model = Room
        serializer_class = RoomSerializer

        @action(detail=True)
        async def join(self, request):
            room = await self.get_object()
            ...

    router = Router(); router.register("rooms", RoomViewSet); app.include(router)
    # -> rooms.list rooms.retrieve rooms.create rooms.update rooms.partial_update rooms.destroy rooms.join
"""

from __future__ import annotations

import inspect
from typing import Any, ClassVar

from .generics import GenericBase
from .mixins import (
    CreateModelMixin,
    DestroyModelMixin,
    ListModelMixin,
    RetrieveModelMixin,
    UpdateModelMixin,
)
from .route import Route
from .views import ViewBase

STANDARD_ACTIONS = ("list", "create", "retrieve", "update", "partial_update", "destroy")


class ViewSetMixin:
    basename: ClassVar[str] = ""

    @classmethod
    def build_routes(cls, app: Any, prefix: str) -> list[Route]:
        routes: list[Route] = []
        seen: set[str] = set()
        for klass in cls.__mro__:
            for name, fn in vars(klass).items():
                if name in seen or not inspect.isfunction(fn):
                    continue
                opts = getattr(fn, "_wsx_action", None)
                if name in STANDARD_ACTIONS and name not in ("__init__",):
                    seen.add(name)
                    routes.append(cls.make_route(app, f"{prefix}.{name}", name, fn))  # type: ignore[attr-defined]
                elif opts is not None:
                    seen.add(name)
                    wire = opts.get("name", name)
                    routes.append(cls.make_route(app, f"{prefix}.{wire}", name, fn, dict(opts)))  # type: ignore[attr-defined]
        if not routes:
            raise TypeError(f"{cls.__name__} defines no actions")
        return routes


class ViewSet(ViewSetMixin, ViewBase):
    """No model machinery: write the actions yourself (``list``, ``retrieve``, ``@action`` ...)."""


class GenericViewSet(ViewSetMixin, GenericBase):
    pass


class ReadOnlyModelViewSet(RetrieveModelMixin, ListModelMixin, GenericViewSet):
    pass


class ModelViewSet(
    CreateModelMixin, RetrieveModelMixin, UpdateModelMixin, DestroyModelMixin, ListModelMixin, GenericViewSet
):
    pass
