"""SQLAlchemy 2.0 (async) backend for ``Resource``.

    from wsx.contrib.sqla import SQLAlchemyBackend

    app = WSX(db=SQLAlchemyBackend("postgresql+asyncpg://user:pw@host/db"))

Models are ordinary declarative classes whose primary key is named ``id`` (pass ``pk_name=`` otherwise).
Row scopes are SQLAlchemy boolean expressions, ``annotate`` values are scalar expressions. Foreign
keys are written through their columns, so objects loaded in another session never get "attached"
twice. Transactions (``backend.atomic()``) hold one session for the whole block; events are published
only after the commit.
"""

from __future__ import annotations

import contextvars
import datetime as _dt
import functools
import operator
import uuid as _uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from sqlalchemy import and_, inspect, or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import RelationshipProperty, joinedload

from ..db import FieldSpec, Query, cursor_val, order_spec
from ..errors import InvalidRequest

_session: contextvars.ContextVar[AsyncSession | None] = contextvars.ContextVar("wsx_sqla_session", default=None)
_hooks: contextvars.ContextVar[list[Callable[[], Awaitable[Any]]] | None] = contextvars.ContextVar(
    "wsx_sqla_after_commit", default=None
)


class SQLAlchemyBackend:
    def __init__(self, engine: AsyncEngine | str, *, pk_name: str = "id", **engine_kw: Any) -> None:
        self.engine = create_async_engine(engine, **engine_kw) if isinstance(engine, str) else engine
        self.pk_name = pk_name
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)

    # ----------------------------------------------------------------- sessions
    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        """The transaction's session inside ``atomic()``, otherwise a short-lived one (committed on exit)."""
        current = _session.get()
        if current is not None:
            yield current
            return
        async with self.sessions() as s:
            try:
                yield s
                await s.commit()
            except BaseException:
                await s.rollback()
                raise

    async def run(self, fn: Callable[[AsyncSession], Awaitable[Any]]) -> Any:
        """Run ``fn(session)`` in the current transaction (or its own). For hooks and custom actions."""
        async with self.session() as s:
            return await fn(s)

    # ------------------------------------------------------------ introspection
    def is_model(self, tp: Any) -> bool:
        return isinstance(tp, type) and hasattr(tp, "__mapper__")

    def model_fields(self, model: type) -> dict[str, FieldSpec]:
        mapper = inspect(model)
        out: dict[str, FieldSpec] = {}
        for col in mapper.columns:
            try:
                py: Any = col.type.python_type
            except NotImplementedError:
                py = Any
            has_default = col.default is not None or col.server_default is not None
            out[col.key] = FieldSpec(
                col.key,
                py,
                required=not (col.nullable or has_default or col.primary_key),
                max_length=getattr(col.type, "length", None),
                read_only=bool(col.primary_key),
            )
        for rel in mapper.relationships:
            out.setdefault(rel.key, FieldSpec(rel.key, Any, required=False, read_only=True))
        return out

    def _rel(self, model: type, name: str) -> RelationshipProperty[Any] | None:
        rels = inspect(model).relationships
        return rels[name] if name in rels else None

    def value_attr(self, model: type, name: str) -> str:
        rel = self._rel(model, name)
        if rel is not None and rel.direction.name == "MANYTOONE":
            return next(iter(rel.local_columns)).key
        return name

    def related_pk(self, obj: Any, field: str) -> Any:
        return getattr(obj, self.value_attr(type(obj), field))

    def _col(self, model: type, name: str) -> Any:
        mapper = inspect(model)
        if name == "pk":
            name = self.pk_name
        if name in mapper.columns:
            return getattr(model, mapper.columns[name].key)
        rel = self._rel(model, name)
        if rel is not None and rel.direction.name == "MANYTOONE":
            return getattr(model, next(iter(rel.local_columns)).key)
        raise InvalidRequest(f"cannot filter or order by {name!r}")

    # ---------------------------------------------------------------- statements
    @staticmethod
    def _coerce(col: Any, value: Any) -> Any:
        """Cursor/filter values arrive as JSON: turn ISO strings back into what the column type needs."""
        try:
            py = col.type.python_type
        except (NotImplementedError, AttributeError):
            return value
        if isinstance(value, str):
            if py is _dt.datetime:
                try:
                    return _dt.datetime.fromisoformat(value)
                except ValueError:
                    raise InvalidRequest("invalid datetime") from None
            if py is _uuid.UUID:
                try:
                    return _uuid.UUID(value)
                except ValueError:
                    raise InvalidRequest("invalid uuid") from None
        return value

    def _loader_options(self, model: type, select_paths: tuple[str, ...]) -> list[Any]:
        opts = []
        for path in select_paths:
            attrs = path.replace(".", "__").split("__")
            cur_model, loader = model, None
            for a in attrs:
                rel = self._rel(cur_model, a)
                if rel is None:
                    loader = None
                    break
                attr = getattr(cur_model, a)
                loader = joinedload(attr) if loader is None else loader.joinedload(attr)
                cur_model = rel.mapper.class_
            if loader is not None:
                opts.append(loader)
        return opts

    def _stmt(self, model: type, scope: Any, select_paths: tuple[str, ...], annotate: dict[str, Any] | None) -> Any:
        cols: list[Any] = [model]
        if annotate:
            cols += [expr.label(name) for name, expr in annotate.items()]
        stmt = select(*cols)
        opts = self._loader_options(model, select_paths)
        if opts:
            stmt = stmt.options(*opts)
        if scope is not None:
            stmt = stmt.where(scope)
        return stmt

    @staticmethod
    def _rows(result: Any, annotate: dict[str, Any] | None) -> list[Any]:
        if not annotate:
            return list(result.unique().scalars())
        out = []
        for row in result.unique():
            obj = row[0]
            for name in annotate:
                setattr(obj, name, getattr(row, name))
            out.append(obj)
        return out

    async def get(self, model: Any, pk: Any, scope: Any = None, select: tuple[str, ...] = (),
                  annotate: dict[str, Any] | None = None) -> Any:
        stmt = self._stmt(model, scope, select, annotate).where(self._col(model, self.pk_name) == pk)
        try:
            async with self.session() as s:
                rows = self._rows(await s.execute(stmt), annotate)
        except (SQLAlchemyError, ValueError, TypeError):
            return None  # a malformed pk is simply "not found"
        return rows[0] if rows else None

    _OPS: dict[str, Callable[[Any, Any], Any]] = {
        "exact": operator.eq, "gt": operator.gt, "gte": operator.ge, "lt": operator.lt, "lte": operator.le,
    }

    def _filter(self, model: type, field: str, lookup: str, value: Any) -> Any:
        col = self._col(model, field)
        if lookup == "in":
            if not isinstance(value, list):
                raise InvalidRequest("'in' needs a list")
            return col.in_([self._coerce(col, v) for v in value])
        if lookup == "isnull":
            return col.is_(None) if value else col.is_not(None)
        if lookup in self._OPS:
            return self._OPS[lookup](col, self._coerce(col, cursor_val(value)))
        text = str(value).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        if lookup == "contains":
            return col.like(f"%{text}%", escape="\\")
        if lookup == "icontains":
            return col.ilike(f"%{text}%", escape="\\")
        if lookup == "startswith":
            return col.like(f"{text}%", escape="\\")
        raise InvalidRequest(f"unsupported lookup {lookup!r}")

    def _keyset(self, model: type, names: list[str], desc: list[bool], after: list[Any]) -> Any:
        clauses, equal = [], []
        for n, d, v in zip(names, desc, after, strict=True):
            col = self._col(model, n)
            v = self._coerce(col, v)
            strictly = col < v if d else col > v
            clauses.append(and_(*equal, strictly) if equal else strictly)
            equal.append(col == v)
        return or_(*clauses)

    async def list(self, model: Any, q: Query) -> list[Any]:
        stmt = self._stmt(model, q.scope, q.select, q.annotate or None)
        for fname, lookup, value in q.filters:
            stmt = stmt.where(self._filter(model, fname, lookup, value))
        if q.search:
            fields, term = q.search
            t = term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            stmt = stmt.where(functools.reduce(or_, (self._col(model, f).ilike(f"%{t}%", escape="\\") for f in fields)))
        names, desc = order_spec(q.order, self.pk_name)
        if q.after is not None:
            if len(q.after) != len(names):
                raise InvalidRequest("invalid cursor")
            stmt = stmt.where(self._keyset(model, names, desc, q.after))
        stmt = stmt.order_by(*[self._col(model, n).desc() if d else self._col(model, n).asc()
                                for n, d in zip(names, desc, strict=True)])
        if q.limit is not None:
            stmt = stmt.limit(q.limit)
        async with self.session() as s:
            return self._rows(await s.execute(stmt), q.annotate or None)

    # ------------------------------------------------------------------- writes
    def _map(self, model: type, values: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in values.items():
            rel = self._rel(model, k)
            if rel is not None and rel.direction.name == "MANYTOONE":
                fk = self.value_attr(model, k)
                out[fk] = v if isinstance(v, (int, str, _uuid.UUID)) or v is None else cursor_val(v)
            else:
                out[k] = v
        return out

    async def create(self, model: Any, values: dict[str, Any]) -> Any:
        obj = model(**self._map(model, values))
        async with self.session() as s:
            s.add(obj)
            await s.flush()
            await s.refresh(obj)
        return obj

    async def update(self, obj: Any, values: dict[str, Any]) -> Any:
        """Apply ``values`` to ``obj`` *in place* (like the other backends) and persist it."""
        for k, v in self._map(type(obj), values).items():
            setattr(obj, k, v)
        async with self.session() as s:
            await s.merge(obj)  # also carries any changes a hook made to `obj` before this call
            await s.flush()
        return obj

    async def delete(self, obj: Any) -> None:
        async with self.session() as s:
            await s.delete(await s.merge(obj))

    # ------------------------------------------------------------- transactions
    @asynccontextmanager
    async def atomic(self) -> AsyncIterator[None]:
        if _session.get() is not None:  # nested: join the outer transaction
            yield
            return
        hooks_token = _hooks.set([])
        s = self.sessions()
        token = _session.set(s)
        try:
            try:
                yield
                await s.commit()
            except BaseException:
                await s.rollback()
                raise
            finally:
                _session.reset(token)
                await s.close()
        except BaseException:
            _hooks.reset(hooks_token)
            raise
        pending = _hooks.get() or []
        _hooks.reset(hooks_token)
        for fn in pending:  # only after a successful commit
            await fn()

    async def after_commit(self, fn: Callable[[], Awaitable[Any]]) -> None:
        pending = _hooks.get()
        if pending is not None:
            pending.append(fn)
        else:
            await fn()
