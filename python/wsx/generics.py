"""DRF ``GenericAPIView`` and the concrete generic views, on top of a backend instead of a QuerySet.

    class RoomList(ListCreateAPIView):
        model = Room
        serializer_class = RoomSerializer
        search_fields = ["name"]

        def get_scope(self):                       # replaces get_queryset(): row-level visibility
            return Q(private=False) | Q(owner_id=self.request.user.pk)

        async def perform_create(self, serializer):
            return await self.create_instance(serializer, owner=self.request.user)
"""

from __future__ import annotations

from typing import Any, ClassVar

from .db import Query, cursor_val
from .errors import NotFound, ValidationFailed
from .listing import (
    LIST_KEYS,
    Cursor,
    apply_to_query,
    finish_page,
    normalize_filters,
    parse_list_params,
)
from .mixins import (
    CreateModelMixin,
    DestroyModelMixin,
    ListModelMixin,
    RetrieveModelMixin,
    UpdateModelMixin,
)
from .permissions import enforce
from .serializers import Serializer
from .views import APIView, ViewBase


class GenericBase(ViewBase):
    """The DRF generic machinery: model, serializer, scope, object lookup, filtering, pagination."""

    model: ClassVar[Any] = None
    serializer_class: ClassVar[type[Serializer] | None] = None
    lookup_field: ClassVar[str] = "pk"
    filterset_fields: ClassVar[dict[str, str | list[str]]] = {}
    search_fields: ClassVar[list[str]] = []
    ordering_fields: ClassVar[list[str] | None] = None
    ordering: ClassVar[list[str] | str | None] = None
    pagination_class: ClassVar[Any] = Cursor  # a Cursor instance or class; None disables pagination

    @property
    def backend(self) -> Any:
        return self.app.backend

    @property
    def paginated(self) -> bool:
        return self.pagination_class is not None

    # ---- hooks you override ----
    def get_scope(self) -> Any:
        """Row-level visibility (backend-specific: a callable for MemoryBackend, a ``Q`` for Django)."""
        return None

    def get_serializer_class(self) -> type[Serializer]:
        if self.serializer_class is None:
            raise TypeError(f"{type(self).__name__} needs serializer_class")
        return self.serializer_class

    def get_serializer(self, instance: Any = None, **kw: Any) -> Serializer:
        kw.setdefault("context", {"app": self.app, "request": self.request, "view": self})
        return self.get_serializer_class()(instance, **kw)

    def _body(self, request: Any) -> dict[str, Any]:
        """Request params minus the lookup key."""
        return {k: v for k, v in request.data.items() if k != self.lookup_field}

    # ---- machinery ----
    def _page(self) -> Cursor | None:
        p = self.pagination_class
        if p is None:
            return None
        return p() if isinstance(p, type) else p

    async def get_object(self) -> Any:
        key = self.kwargs.get(self.lookup_field)
        if key is None:
            raise ValidationFailed({self.lookup_field: ["This field is required."]})
        if isinstance(key, bool) or not isinstance(key, (int, str)):
            raise ValidationFailed({self.lookup_field: ["Expected an id."]})
        obj = await self.backend.get(self.model, key, scope=self.get_scope())
        if obj is None:
            raise NotFound(f"{self.model.__name__} not found")
        await enforce(self.permission(self.action), self.request, self.ctx, obj, object_stage=True)
        return obj

    async def create_instance(self, serializer: Any, **extra: Any) -> Any:
        """Create from validated data plus server-side values (``owner=request.user``)."""
        return await self.backend.create(self.model, {**serializer.validated_data, **extra})

    async def paged_rows(self) -> tuple[list[Any], str | None]:
        data = self.request.data
        unknown = [k for k in data if k not in LIST_KEYS]
        if unknown:
            raise ValidationFailed({k: ["Unknown field."] for k in unknown})
        pk = self.backend.pk_name
        page = self._page() or Cursor(size=1000, max=1000)
        default = self.ordering or pk
        default_list = [default] if isinstance(default, str) else list(default)
        order_allow = set(self.ordering_fields) if self.ordering_fields is not None else set()
        order_allow |= {pk} | {o.lstrip("-") for o in default_list}  # the default ordering is always allowed
        p = parse_list_params(
            data,
            allow_filters=normalize_filters(self.filterset_fields),
            search_fields=self.search_fields,
            order_allow=order_allow,
            default_order=default_list,
            page=page,
            pk_name=pk,
            cursors=self.app.cursors,
        )
        q = apply_to_query(Query(scope=self.get_scope()), p)
        rows = await self.backend.list(self.model, q)
        if self._page() is None:
            return rows[: p.size], None
        return finish_page(rows, p, self.app.cursors)

    @classmethod
    def describe_schema(cls, app: Any, action: str, schema: dict[str, Any]) -> None:
        from .schema import serializer_schema

        if cls.serializer_class is None:
            return
        read = serializer_schema(cls.serializer_class)
        write = serializer_schema(cls.serializer_class, writable=True)
        writes = action in ("create", "update", "partial_update", "post", "put", "patch")
        if writes:
            params = schema["params"]
            params["properties"].update(write.get("properties", {}))
            if action not in ("partial_update", "patch"):
                params.setdefault("required", []).extend(write.get("required", []))
        if action in ("list", "get", "retrieve", "create", "update", "partial_update", "post", "put", "patch"):
            schema["result"] = read if action != "list" else {
                "type": "object",
                "properties": {"items": {"type": "array", "items": read}, "next": {"type": ["string", "null"]}},
            }


class GenericAPIView(GenericBase, APIView):
    """Verb-dispatched generic view: ``get/post/put/patch/delete`` map to the mixin actions."""


def _verbs(**mapping: str) -> dict[str, Any]:
    def make(target: str) -> Any:
        async def handler(self: Any, request: Any) -> Any:
            return await getattr(self, target)(request)

        handler.__name__ = target
        return handler

    return {verb: make(target) for verb, target in mapping.items()}


class CreateAPIView(CreateModelMixin, GenericAPIView):
    post = _verbs(post="create")["post"]


class ListAPIView(ListModelMixin, GenericAPIView):
    get = _verbs(get="list")["get"]


class RetrieveAPIView(RetrieveModelMixin, GenericAPIView):
    get = _verbs(get="retrieve")["get"]


class DestroyAPIView(DestroyModelMixin, GenericAPIView):
    delete = _verbs(delete="destroy")["delete"]


class UpdateAPIView(UpdateModelMixin, GenericAPIView):
    put = _verbs(put="update")["put"]
    patch = _verbs(patch="partial_update")["patch"]


class ListCreateAPIView(ListModelMixin, CreateModelMixin, GenericAPIView):
    get = _verbs(get="list")["get"]
    post = _verbs(post="create")["post"]


class RetrieveUpdateAPIView(RetrieveModelMixin, UpdateModelMixin, GenericAPIView):
    get = _verbs(get="retrieve")["get"]
    put = _verbs(put="update")["put"]
    patch = _verbs(patch="partial_update")["patch"]


class RetrieveDestroyAPIView(RetrieveModelMixin, DestroyModelMixin, GenericAPIView):
    get = _verbs(get="retrieve")["get"]
    delete = _verbs(delete="destroy")["delete"]


class RetrieveUpdateDestroyAPIView(RetrieveModelMixin, UpdateModelMixin, DestroyModelMixin, GenericAPIView):
    get = _verbs(get="retrieve")["get"]
    put = _verbs(put="update")["put"]
    patch = _verbs(patch="partial_update")["patch"]
    delete = _verbs(delete="destroy")["delete"]


__all__ = [
    "GenericBase", "GenericAPIView", "CreateAPIView", "ListAPIView", "RetrieveAPIView", "DestroyAPIView",
    "UpdateAPIView", "ListCreateAPIView", "RetrieveUpdateAPIView", "RetrieveDestroyAPIView",
    "RetrieveUpdateDestroyAPIView", "cursor_val",
]
