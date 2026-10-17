"""DRF model mixins. Each adds one action to a ``GenericAPIView`` / ``GenericViewSet``."""

from __future__ import annotations

from typing import Any

from .db import cursor_val
from .errors import ValidationFailed


class ListModelMixin:
    async def list(self, request: Any) -> Any:
        rows, nxt = await self.paged_rows()  # type: ignore[attr-defined]
        items = self.get_serializer(rows, many=True).data  # type: ignore[attr-defined]
        return {"items": items, "next": nxt} if self.paginated else items  # type: ignore[attr-defined]


class RetrieveModelMixin:
    async def retrieve(self, request: Any) -> Any:
        obj = await self.get_object()  # type: ignore[attr-defined]
        return self.get_serializer(obj).data  # type: ignore[attr-defined]


class CreateModelMixin:
    async def create(self, request: Any) -> Any:
        ser = self.get_serializer(data=request.data)  # type: ignore[attr-defined]
        ser.is_valid(raise_exception=True)
        obj = await self.perform_create(ser)
        return self.get_serializer(obj).data  # type: ignore[attr-defined]

    async def perform_create(self, serializer: Any) -> Any:
        return await self.backend.create(self.model, dict(serializer.validated_data))  # type: ignore[attr-defined]


class UpdateModelMixin:
    async def update(self, request: Any, partial: bool = False) -> Any:
        obj = await self.get_object()  # type: ignore[attr-defined]
        ser = self.get_serializer(obj, data=self._body(request), partial=partial)  # type: ignore[attr-defined]
        ser.is_valid(raise_exception=True)
        obj = await self.perform_update(ser)
        return self.get_serializer(obj).data  # type: ignore[attr-defined]

    async def partial_update(self, request: Any) -> Any:
        return await self.update(request, partial=True)

    async def perform_update(self, serializer: Any) -> Any:
        values = dict(serializer.validated_data)
        if not values:
            raise ValidationFailed({"non_field_errors": ["Nothing to update."]})
        return await self.backend.update(serializer.instance, values)  # type: ignore[attr-defined]


class DestroyModelMixin:
    async def destroy(self, request: Any) -> Any:
        obj = await self.get_object()  # type: ignore[attr-defined]
        pk = cursor_val(obj)
        await self.perform_destroy(obj)
        return {"deleted": pk}

    async def perform_destroy(self, obj: Any) -> None:
        await self.backend.delete(obj)  # type: ignore[attr-defined]
