"""Django ORM backend for ``Resource``."""

from __future__ import annotations

import contextvars
import datetime as _dt
import functools
import operator
import uuid as _uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from django.core.exceptions import ObjectDoesNotExist, ValidationError
from django.db import models, transaction
from django.db.models import Q

from ...db import FieldSpec, Query, order_spec
from .executor import DbExecutor, default_executor
from .signals import inside_wsx_write

_TYPES: dict[str, Any] = {
    "CharField": str, "TextField": str, "SlugField": str, "EmailField": str, "URLField": str,
    "IntegerField": int, "BigIntegerField": int, "SmallIntegerField": int, "PositiveIntegerField": int,
    "PositiveSmallIntegerField": int, "PositiveBigIntegerField": int, "AutoField": int, "BigAutoField": int,
    "SmallAutoField": int, "BooleanField": bool, "FloatField": float, "DecimalField": float,
    "DateTimeField": _dt.datetime, "UUIDField": _uuid.UUID, "JSONField": Any,
}

_hooks: contextvars.ContextVar[list[Callable[[], Awaitable[Any]]] | None] = contextvars.ContextVar(
    "wsx_django_after_commit", default=None
)


def _dj(path: str) -> str:
    return path.replace(".", "__")


class DjangoBackend:
    pk_name = "pk"

    def __init__(self, *, executor: DbExecutor | None = None, using: str = "default") -> None:
        self.executor = executor or default_executor()
        self.using = using

    # ----------------------------------------------------------- introspection
    def is_model(self, tp: Any) -> bool:
        return isinstance(tp, type) and issubclass(tp, models.Model)

    def model_fields(self, model: type[models.Model]) -> dict[str, FieldSpec]:
        out: dict[str, FieldSpec] = {}
        for f in model._meta.concrete_fields:
            kind = f.get_internal_type()
            if f.is_relation:
                tp: Any = int  # foreign keys are written as ids (or instances, e.g. via `stamp`)
            else:
                tp = _TYPES.get(kind, Any)
            read_only = f.primary_key or not f.editable or f.auto_created
            required = not (f.has_default() or f.null or f.blank)
            out[f.name] = FieldSpec(
                f.name, tp, required=required, max_length=getattr(f, "max_length", None), read_only=read_only
            )
        return out

    def value_attr(self, model: type[models.Model], name: str) -> str:
        """Attribute holding a field's plain value: a foreign key's ``<name>_id`` (no row fetch)."""
        f = model._meta.get_field(name)
        return f.attname if f.is_relation else name  # type: ignore[attr-defined]

    def related_pk(self, obj: Any, field: str) -> Any:
        """The foreign key's id without fetching the related row (a lazy fetch would hit the DB from the loop)."""
        return getattr(obj, type(obj)._meta.get_field(field).attname)  # type: ignore[attr-defined]

    @staticmethod
    def _own(fn: Callable[[], Any]) -> Any:
        """Run a write marked as ours: the live-signal forwarder must not publish it a second time."""
        inside_wsx_write.active = True
        try:
            return fn()
        finally:
            inside_wsx_write.active = False

    # ----------------------------------------------------------------- queries
    def _qs(self, model: type[models.Model], scope: Any, select: tuple[str, ...], annotate: dict[str, Any] | None,
            prefetch: tuple[str, ...] = ()) -> models.QuerySet[Any]:
        qs = model._default_manager.using(self.using).all()
        if select:
            qs = qs.select_related(*[_dj(s) for s in select])
        if prefetch:
            qs = qs.prefetch_related(*prefetch)
        if annotate:
            qs = qs.annotate(**annotate)
        if scope is not None:
            qs = qs.filter(scope)
        return qs

    async def get(self, model: Any, pk: Any, scope: Any = None, select: tuple[str, ...] = (),
                  annotate: dict[str, Any] | None = None) -> Any:
        qs = self._qs(model, scope, select, annotate).filter(pk=pk)

        def fetch() -> Any:
            try:
                return next(iter(qs[:1]), None)
            except (ValueError, TypeError, ValidationError, ObjectDoesNotExist):
                return None  # a malformed pk is simply "not found"

        return await self.executor.run(fetch)

    async def list(self, model: Any, q: Query) -> list[Any]:
        qs = self._qs(model, q.scope, q.select, q.annotate or None, q.prefetch)
        for fname, lookup, value in q.filters:
            qs = qs.filter(**{f"{_dj(fname)}__{lookup}": value})
        if q.search:
            fields, term = q.search
            qs = qs.filter(functools.reduce(operator.or_, (Q(**{f"{_dj(f)}__icontains": term}) for f in fields)))
        names, desc = order_spec(q.order, self.pk_name)
        if q.after is not None:
            qs = qs.filter(self._keyset(names, desc, q.after))
        qs = qs.order_by(*[("-" if d else "") + _dj(n) for n, d in zip(names, desc, strict=True)])
        if q.limit is not None:
            qs = qs[: q.limit]
        return await self.executor.run(lambda: list(qs))

    @staticmethod
    def _keyset(names: list[str], desc: list[bool], after: list[Any]) -> Q:
        """Rows strictly after the cursor under the given ordering (lexicographic, per-field direction)."""
        out = Q(pk__in=[])  # empty
        equal: dict[str, Any] = {}
        for n, d, v in zip(names, desc, after, strict=True):
            out |= Q(**equal) & Q(**{f"{_dj(n)}__{'lt' if d else 'gt'}": v})
            equal[_dj(n)] = v
        return out

    # ------------------------------------------------------------------ writes
    def _map(self, model: type[models.Model], values: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in values.items():
            f = model._meta.get_field(k)
            if f.is_relation and not isinstance(v, models.Model):
                out[f.attname] = v  # type: ignore[attr-defined]
            else:
                out[k] = v
        return out

    async def create(self, model: Any, values: dict[str, Any]) -> Any:
        data = self._map(model, values)
        return await self.executor.run(self._own, lambda: model._default_manager.using(self.using).create(**data))

    async def update(self, obj: Any, values: dict[str, Any]) -> Any:
        mapped = self._map(type(obj), values)

        def save() -> Any:
            for k, v in mapped.items():
                setattr(obj, k, v)
            obj.save(using=self.using)
            return obj

        return await self.executor.run(self._own, save)

    async def delete(self, obj: Any) -> None:
        await self.executor.run(self._own, lambda: obj.delete(using=self.using))

    # ------------------------------------------------------------ transactions
    @asynccontextmanager
    async def atomic(self) -> AsyncIterator[None]:
        """A real database transaction spanning ``await``s: the whole block runs on one lane."""
        outermost = _hooks.get() is None
        hooks_token = _hooks.set([]) if outermost else None
        async with self.executor.pin():
            cm = transaction.atomic(using=self.using)
            await self.executor.run(cm.__enter__)
            try:
                yield
            except BaseException as exc:
                await self.executor.run(cm.__exit__, type(exc), exc, exc.__traceback__)
                if hooks_token is not None:
                    _hooks.reset(hooks_token)
                raise
            await self.executor.run(cm.__exit__, None, None, None)
        if hooks_token is not None:
            pending = _hooks.get() or []
            _hooks.reset(hooks_token)
            for fn in pending:  # only after a successful outermost commit
                await fn()

    async def after_commit(self, fn: Callable[[], Awaitable[Any]]) -> None:
        pending = _hooks.get()
        if pending is not None:
            pending.append(fn)
        else:
            await fn()
