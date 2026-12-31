"""Permissions with an algebra: ``authed & (owner | staff)``.

Two levels, like DRF:

* ``check``        - action level, runs before any object exists
* ``check_object`` - runs once the target object has been fetched

``static`` permissions depend only on the request (no database), so they run
first and reject early.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from . import inject
from .errors import Forbidden, Unauthenticated

if TYPE_CHECKING:
    from .inject import CallContext
    from .request import Request

log = logging.getLogger("wsx.permissions")


def is_authenticated(user: Any) -> bool:
    if user is None:
        return False
    if isinstance(user, dict):
        return bool(user.get("is_authenticated", True))
    return bool(getattr(user, "is_authenticated", True))


def user_flag(user: Any, name: str) -> bool:
    if user is None:
        return False
    return bool(user.get(name) if isinstance(user, dict) else getattr(user, name, False))


def user_pk(user: Any) -> Any:
    if user is None:
        return None
    if isinstance(user, dict):
        return user.get("pk", user.get("id"))
    return getattr(user, "pk", getattr(user, "id", None))


class Permission:
    static = False
    object_only = False

    async def check(self, request: "Request", ctx: "CallContext") -> bool:
        return True

    async def check_object(self, request: "Request", ctx: "CallContext", obj: Any) -> bool:
        return True

    def __and__(self, other: "Permission") -> "Permission":
        return _And(self, other)

    def __or__(self, other: "Permission") -> "Permission":
        return _Or(self, other)

    def __invert__(self) -> "Permission":
        return _Not(self)


class _And(Permission):
    def __init__(self, a: Permission, b: Permission) -> None:
        self.a, self.b = a, b
        self.static = a.static and b.static

    def __repr__(self) -> str:
        return f"{self.a!r} & {self.b!r}"

    async def check(self, request, ctx):
        return await self.a.check(request, ctx) and await self.b.check(request, ctx)

    async def check_object(self, request, ctx, obj):
        return await self.a.check_object(request, ctx, obj) and await self.b.check_object(request, ctx, obj)


class _Or(Permission):
    def __init__(self, a: Permission, b: Permission) -> None:
        self.a, self.b = a, b
        self.static = a.static and b.static

    def __repr__(self) -> str:
        return f"({self.a!r} | {self.b!r})"

    async def check(self, request, ctx):
        return await self.a.check(request, ctx) or await self.b.check(request, ctx)

    async def check_object(self, request, ctx, obj):
        # An object-level pass by either side is enough; a side that only has an
        # action-level opinion must also be satisfied via its own check().
        return (
            await self.a.check_object(request, ctx, obj) and await self.a.check(request, ctx)
        ) or (await self.b.check_object(request, ctx, obj) and await self.b.check(request, ctx))


class _Not(Permission):
    def __init__(self, a: Permission) -> None:
        self.a = a
        self.static = a.static
        self.object_only = a.object_only

    def __repr__(self) -> str:
        return f"~{self.a!r}"

    async def check(self, request, ctx):
        return True if self.a.object_only else not await self.a.check(request, ctx)

    async def check_object(self, request, ctx, obj):
        return not await self.a.check_object(request, ctx, obj)


class _Anyone(Permission):
    static = True

    def __repr__(self) -> str:
        return "anyone"


class _Authed(Permission):
    static = True

    def __repr__(self) -> str:
        return "authed"

    async def check(self, request, ctx):
        return request.conn.authenticated and is_authenticated(request.user)


class _Staff(Permission):
    static = True

    def __repr__(self) -> str:
        return "staff"

    async def check(self, request, ctx):
        return user_flag(request.user, "is_staff")


class Owner(Permission):
    """Object-level: ``obj.<field>`` must be the current user. Vacuously true without an object."""

    object_only = True

    def __init__(self, field: str | None = None) -> None:
        self.field = field

    def __repr__(self) -> str:
        return f"owner({self.field})" if self.field else "owner"

    async def check_object(self, request, ctx, obj):
        field = self.field or getattr(ctx.resource, "owner_field", "owner")
        pk = user_pk(request.user)
        if pk is None:
            return False
        if isinstance(obj, dict):
            owner = obj.get(field)
        else:
            fk = getattr(obj, f"{field}_id", None)  # ORM models: compare the id, never load the row
            if fk is not None:
                return bool(fk == pk)
            owner = getattr(obj, field, None)
        return owner is not None and (owner == request.user or user_pk(owner) == pk)


anyone = _Anyone()
authed = _Authed()
staff = _Staff()
owner = Owner()


class FuncPermission(Permission):
    """A predicate function whose parameters are injected like handler parameters."""

    def __init__(self, fn: Callable[..., Any]) -> None:
        self.fn = fn
        self._plan: inject.Plan | None = None
        self.__name__ = getattr(fn, "__name__", "perm")

    def __repr__(self) -> str:
        return self.__name__

    async def check(self, request, ctx):
        if self._plan is None:
            self._plan = ctx.app.plan_for(self.fn)
        try:
            result = await inject.call(self._plan, ctx)
        except Exception as exc:  # missing injected value etc: deny, never allow by accident
            log.warning("permission %s denied (%s: %s)", self.__name__, type(exc).__name__, exc)
            return False
        return bool(result)


def perm(fn: Callable[..., Any]) -> Permission:
    """Turn ``async def member(request, room: Room) -> bool`` into a composable permission."""
    return FuncPermission(fn)


async def enforce(
    perm_: Permission | None, request: "Request", ctx: "CallContext", obj: Any = None, *, object_stage: bool = False
) -> None:
    if perm_ is None:
        return
    ok = (
        await perm_.check_object(request, ctx, obj) if object_stage else await perm_.check(request, ctx)
    )
    if not ok:
        if not request.conn.authenticated:
            raise Unauthenticated()
        raise Forbidden()
